package natsx

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go/jetstream"
)

// scriptedWatcher is a native KeyWatcher whose updates the test sends one at a
// time. Its channel is unbuffered, so a completed send proves that forward
// finished handling the previous update.
type scriptedWatcher struct {
	updates chan jetstream.KeyValueEntry
	stops   atomic.Int32
}

func newScriptedWatcher() *scriptedWatcher {
	return &scriptedWatcher{updates: make(chan jetstream.KeyValueEntry)}
}

func (w *scriptedWatcher) Updates() <-chan jetstream.KeyValueEntry { return w.updates }

func (w *scriptedWatcher) Stop() error {
	w.stops.Add(1)
	return nil
}

type scriptedEntry struct {
	jetstream.KeyValueEntry
	key      string
	revision uint64
	delta    uint64
}

func (e scriptedEntry) Bucket() string                  { return "aegis" }
func (e scriptedEntry) Key() string                     { return e.key }
func (e scriptedEntry) Value() []byte                   { return []byte(e.key) }
func (e scriptedEntry) Revision() uint64                { return e.revision }
func (e scriptedEntry) Created() time.Time              { return time.Unix(int64(e.revision), 0) }
func (e scriptedEntry) Delta() uint64                   { return e.delta }
func (e scriptedEntry) Operation() jetstream.KeyValueOp { return jetstream.KeyValuePut }

// statusKV overrides the two KeyValue calls Watch and the status read make;
// every other method is the nil embedded interface and is never called.
type statusKV struct {
	jetstream.KeyValue
	watcher   jetstream.KeyWatcher
	status    jetstream.KeyValueStatus
	statusErr error
}

func (kv *statusKV) WatchAll(context.Context, ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	return kv.watcher, nil
}

func (kv *statusKV) Status(context.Context) (jetstream.KeyValueStatus, error) {
	return kv.status, kv.statusErr
}

// wrongStatus is a KeyValueStatus that is not a *jetstream.KeyValueBucketStatus.
type wrongStatus struct{ jetstream.KeyValueStatus }

var errStatusInjected = errors.New("injected status failure")

type forwardHarness struct {
	native *scriptedWatcher
	watch  *kvWatch
	cancel context.CancelFunc
}

func startForward(t *testing.T, snapshotSubjects, snapshotLastSeq uint64, prefix string, state func(context.Context) (jetstream.StreamState, error)) *forwardHarness {
	t.Helper()
	native := newScriptedWatcher()
	ctx, cancel := context.WithCancel(context.Background())
	watch := &kvWatch{
		native:           native,
		cancel:           cancel,
		out:              make(chan *store.Entry),
		done:             make(chan struct{}),
		snapshotSubjects: snapshotSubjects,
		snapshotLastSeq:  snapshotLastSeq,
		state:            state,
	}
	go watch.forward(ctx, &kvStore{bucket: "aegis"}, prefix)
	t.Cleanup(func() {
		cancel()
		select {
		case <-watch.done:
		case <-time.After(5 * time.Second):
			t.Error("forward did not end within 5s of cancellation")
		}
	})
	return &forwardHarness{native: native, watch: watch, cancel: cancel}
}

func (h *forwardHarness) send(t *testing.T, entry jetstream.KeyValueEntry) {
	t.Helper()
	select {
	case h.native.updates <- entry:
	case <-time.After(5 * time.Second):
		t.Fatalf("forward did not take native update %+v within 5s", entry)
	}
}

func (h *forwardHarness) expect(t *testing.T, key string, revision uint64) {
	t.Helper()
	select {
	case event, ok := <-h.watch.out:
		if !ok {
			t.Fatalf("watch closed, want %s@%d", key, revision)
		}
		if key == "" {
			if event != nil {
				t.Fatalf("event %s@%d, want the initial-sync marker", event.Key, event.Revision)
			}
			return
		}
		if event == nil {
			t.Fatalf("initial-sync marker, want %s@%d", key, revision)
		}
		if event.Key != key || event.Revision != revision {
			t.Fatalf("event %s@%d, want %s@%d", event.Key, event.Revision, key, revision)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("no event within 5s, want %q@%d", key, revision)
	}
}

func failingState(t *testing.T) func(context.Context) (jetstream.StreamState, error) {
	return func(context.Context) (jetstream.StreamState, error) {
		t.Error("status read although the snapshot targets were reached")
		return jetstream.StreamState{}, errStatusInjected
	}
}

func entryAt(key string, revision, delta uint64) jetstream.KeyValueEntry {
	return scriptedEntry{key: key, revision: revision, delta: delta}
}

// TestKVWatchForward drives kvWatch.forward with a scripted native watcher
// and a scripted status read, so every term of the initial-view decision is
// observable on Updates().
func TestKVWatchForward(t *testing.T) {
	t.Run("marker_waits_for_a_delivered_zero_delta_entry", func(t *testing.T) {
		h := startForward(t, 1, 1, "", failingState(t))
		h.send(t, entryAt("link.a", 1, 1))
		h.send(t, entryAt("link.b", 2, 0))
		h.expect(t, "link.a", 1)
		h.expect(t, "link.b", 2)
		h.expect(t, "", 0)
	})

	t.Run("native_marker_after_the_initial_view_is_dropped", func(t *testing.T) {
		h := startForward(t, 1, 1, "", failingState(t))
		h.send(t, entryAt("link.a", 1, 0))
		h.expect(t, "link.a", 1)
		h.expect(t, "", 0)
		h.send(t, nil)
		h.send(t, entryAt("link.a", 2, 0))
		h.expect(t, "link.a", 2)
	})

	t.Run("initial_view_is_coalesced_per_key_in_revision_order", func(t *testing.T) {
		h := startForward(t, 2, 3, "link.", failingState(t))
		h.send(t, entryAt("link.a", 1, 2))
		h.send(t, entryAt("link.b", 2, 1))
		h.send(t, entryAt("link.a", 3, 0))
		h.expect(t, "link.b", 2)
		h.expect(t, "link.a", 3)
		h.expect(t, "", 0)
	})

	t.Run("status_is_read_once_per_new_highest_revision", func(t *testing.T) {
		var calls atomic.Int32
		h := startForward(t, 3, 3, "", func(context.Context) (jetstream.StreamState, error) {
			calls.Add(1)
			return jetstream.StreamState{FirstSeq: 1, LastSeq: 3, NumSubjects: 3}, nil
		})
		h.send(t, entryAt("link.a", 1, 0))
		h.send(t, nil)
		h.send(t, nil)
		h.send(t, entryAt("link.b", 2, 0))
		h.send(t, entryAt("link.c", 3, 0))
		h.expect(t, "link.a", 1)
		h.expect(t, "link.b", 2)
		h.expect(t, "link.c", 3)
		h.expect(t, "", 0)
		if got := calls.Load(); got != 2 {
			t.Fatalf("status reads = %d, want 2 (revisions 1 and 2, none for the repeated markers)", got)
		}
	})

	for _, tc := range []struct {
		name string
		kv   *statusKV
	}{
		{name: "failed_status_keeps_the_view_incomplete", kv: &statusKV{statusErr: errStatusInjected}},
		{name: "wrong_status_type_keeps_the_view_incomplete", kv: &statusKV{status: wrongStatus{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startForward(t, 2, 5, "", func(ctx context.Context) (jetstream.StreamState, error) {
				return bucketState(ctx, tc.kv)
			})
			h.send(t, entryAt("link.a", 1, 0))
			h.send(t, nil)
			h.send(t, entryAt("link.b", 5, 0))
			h.expect(t, "link.a", 1)
			h.expect(t, "link.b", 5)
			h.expect(t, "", 0)
			h.cancel()
			select {
			case _, ok := <-h.watch.out:
				if ok {
					t.Fatal("watch delivered an event after cancellation")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("watch was not closed within 5s of cancellation")
			}
		})
	}
}

func TestKVStoreWatchStatusFailures(t *testing.T) {
	t.Run("status_error", func(t *testing.T) {
		native := newScriptedWatcher()
		s := &kvStore{bucket: "aegis", kv: &statusKV{watcher: native, statusErr: errStatusInjected}}
		_, err := s.Watch(context.Background(), "link.")
		if !errors.Is(err, errStatusInjected) || !strings.HasPrefix(err.Error(), "natsx: watch status aegis: ") {
			t.Fatalf("Watch error = %v, want the wrapped status error", err)
		}
		if got := native.stops.Load(); got != 1 {
			t.Fatalf("native watcher stops = %d, want 1", got)
		}
	})

	t.Run("unexpected_status_type", func(t *testing.T) {
		native := newScriptedWatcher()
		s := &kvStore{bucket: "aegis", kv: &statusKV{watcher: native, status: wrongStatus{}}}
		_, err := s.Watch(context.Background(), "link.")
		if !errors.Is(err, errStatusType) || err.Error() != "natsx: watch aegis: unexpected status type natsx.wrongStatus" {
			t.Fatalf("Watch error = %v, want the unexpected status type", err)
		}
		if got := native.stops.Load(); got != 1 {
			t.Fatalf("native watcher stops = %d, want 1", got)
		}
	})
}

func TestKVWatchNativeFilter(t *testing.T) {
	for _, tc := range []struct {
		prefix      string
		numSubjects uint64
		want        string
	}{
		{prefix: "a.b.", numSubjects: 0, want: "a.b.>"},
		{prefix: "a.b.", numSubjects: 3, want: ""},
		{prefix: "a.b", numSubjects: 0, want: ""},
		{prefix: "", numSubjects: 0, want: ""},
	} {
		if got := nativeFilter(tc.prefix, tc.numSubjects); got != tc.want {
			t.Errorf("nativeFilter(%q, %d) = %q, want %q", tc.prefix, tc.numSubjects, got, tc.want)
		}
	}
}

func TestKVWatchRecordsSnapshot(t *testing.T) {
	c, _, _ := openTest(t)
	for _, key := range []string{"link.snap.a", "link.snap.b", "ticket.snap.c"} {
		if _, err := c.Data().Put(context.Background(), key, []byte("v")); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
	}
	if _, err := c.Data().Put(context.Background(), "link.snap.a", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	before, err := bucketState(ctx, c.data.kv)
	if err != nil {
		t.Fatal(err)
	}
	if before.LastSeq != 4 || before.NumSubjects != 3 {
		t.Fatalf("bucket state = %+v, want last sequence 4 and 3 subjects", before)
	}
	watch, err := c.data.Watch(ctx, "link.snap.")
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Stop()
	native, ok := watch.(*kvWatch)
	if !ok {
		t.Fatalf("Watch returned %T, want *kvWatch", watch)
	}
	if native.snapshotLastSeq != before.LastSeq || native.snapshotSubjects != before.NumSubjects {
		t.Fatalf("snapshot = %d subjects, last sequence %d; want %d, %d", native.snapshotSubjects, native.snapshotLastSeq, before.NumSubjects, before.LastSeq)
	}
}
