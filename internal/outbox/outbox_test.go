package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/outbox"
	"github.com/askripe/aegis/internal/store"
)

const outboxTraceparent = "00-abcdef0123456789abcdef0123456789-0123456789abcdef-01"

func newTestRelay(t *testing.T, entries, data *memoryStore, publisher *fakePublisher, clock *fakeClock) (*outbox.Relay, *lockedBuffer) {
	t.Helper()
	logger, logs := testLogger()
	relay, err := outbox.NewRelay(outbox.RelayConfig{Outbox: entries, Data: data, Publisher: publisher,
		ServerNow: clock.Now, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	return relay, logs
}

// stageRequest is the test-side staging input. The binary stages entries with
// the runner's StoreOutbox (internal/runner/outbox.go); these tests write the
// same durable value directly, since outbox.Stager was removed (F-241).
type stageRequest struct {
	Key     string
	Subject string
	MsgID   string
	Data    json.RawMessage
	Headers map[string]string
	Guard   *outbox.Guard
	Trace   bus.TraceContext
}

// stageEntry creates the staged entry exactly as the runner's StoreOutbox.Stage
// does: the runner computes the millisecond created_at and writes the entry.
func stageEntry(t *testing.T, entries *memoryStore, clock *fakeClock, request stageRequest) {
	t.Helper()
	createdAt := clock.Now().UTC().Truncate(time.Millisecond).Format(outbox.TimestampLayout)
	data := request.Data
	entry := outbox.Entry{Subject: request.Subject, MsgID: request.MsgID, Data: data, Headers: request.Headers,
		Guard: request.Guard, CreatedAt: createdAt, State: outbox.StateStaged,
		Traceparent: request.Trace.Traceparent, Tracestate: request.Trace.Tracestate}
	value, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entries.Create(context.Background(), request.Key, value); err != nil {
		t.Fatal(err)
	}
}

// markReady mirrors the runner's StoreOutbox.MarkReady CAS transition for tests
// that drive the relay's publication semantics (F-242 removed Relay.PostCommit).
func markReady(t *testing.T, entries *memoryStore, key string) {
	t.Helper()
	stored, err := entries.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	var entry outbox.Entry
	if err := json.Unmarshal(stored.Value, &entry); err != nil {
		t.Fatal(err)
	}
	if entry.State == outbox.StateReady {
		return
	}
	if entry.State != outbox.StateStaged {
		t.Fatalf("cannot mark %s entry ready: %s", entry.State, key)
	}
	entry.State = outbox.StateReady
	value, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entries.Update(context.Background(), key, value, stored.Revision); err != nil {
		t.Fatal(err)
	}
}

func readEntry(t *testing.T, entries *memoryStore, key string) (store.Entry, outbox.Entry) {
	t.Helper()
	stored, err := entries.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	var entry outbox.Entry
	if err := json.Unmarshal(stored.Value, &entry); err != nil {
		t.Fatal(err)
	}
	return stored, entry
}

func standardStage(key string) stageRequest {
	return stageRequest{Key: key, Subject: "aegis.ticket.created", MsgID: "event:" + key,
		Data: json.RawMessage(`{"ticket":"T1"}`), Trace: bus.TraceContext{Traceparent: outboxTraceparent, Tracestate: "vendor=state"}}
}

type relayDeleteHookStore struct {
	store.Store
	delete func(context.Context, string, uint64) error
}

func (s *relayDeleteHookStore) Delete(ctx context.Context, key string, revision uint64) error {
	return s.delete(ctx, key, revision)
}

func TestOBX_2_DeleteRaceAfterPublish(t *testing.T) {
	for _, test := range []struct {
		name        string
		replacement bool
	}{
		{name: "Concurrent delete is proven absent"},
		{name: "Newer live replacement remains a conflict", replacement: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			clock := newFakeClock()
			entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
			publisher := newFakePublisher(clock.Now)
			request := standardStage("event.delete_race")
			stageEntry(t, entries, clock, request)
			markReady(t, entries, request.Key)
			stored, _ := readEntry(t, entries, request.Key)
			hooked := &relayDeleteHookStore{Store: entries}
			hooked.delete = func(ctx context.Context, key string, revision uint64) error {
				if key != stored.Key || revision != stored.Revision {
					t.Fatalf("Delete key/revision = %s/%d, want %s/%d", key, revision, stored.Key, stored.Revision)
				}
				current, err := entries.Get(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				if test.replacement {
					_, err = entries.Update(ctx, key, current.Value, current.Revision)
				} else {
					err = entries.Delete(ctx, key, current.Revision)
				}
				if err != nil {
					t.Fatal(err)
				}
				return store.ErrRevision
			}
			logger, logs := testLogger()
			relay, err := outbox.NewRelay(outbox.RelayConfig{Outbox: hooked, Data: data, Publisher: publisher,
				ServerNow: clock.Now, Logger: logger})
			if err != nil {
				t.Fatal(err)
			}
			outcome, err := relay.Process(context.Background(), request.Key)
			if len(publisher.Accepted()) != 1 {
				t.Fatalf("accepted publications = %d, want 1", len(publisher.Accepted()))
			}
			if test.replacement {
				if outcome != outbox.OutcomeAbsent || err == nil || err.Error() != "outbox: delete published entry event.delete_race: store: revision conflict" {
					t.Fatalf("replacement outcome/error = %s/%v, want absent/exact revision conflict", outcome, err)
				}
				current, getErr := entries.Get(context.Background(), request.Key)
				if getErr != nil || current.Revision <= stored.Revision {
					t.Fatalf("newer replacement was not preserved: entry=%+v error=%v", current, getErr)
				}
				if logs.String() != "" {
					t.Fatalf("failed cleanup emitted a false success log: %s", logs.String())
				}
				return
			}
			if outcome != outbox.OutcomePublished || err != nil {
				t.Fatalf("absent-key outcome/error = %s/%v, want published/nil", outcome, err)
			}
			if _, getErr := entries.Get(context.Background(), request.Key); !errors.Is(getErr, store.ErrNotFound) {
				t.Fatalf("deleted entry read error = %v, want ErrNotFound", getErr)
			}
			if strings.Count(logs.String(), `"msg":"outbox published"`) != 1 {
				t.Fatalf("successful cleanup logs = %s, want exactly one published record", logs.String())
			}
		})
	}
}

func TestOBX_2_PublicationWithFixedMessageID(t *testing.T) {
	t.Run("Acknowledgement_lost", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			if call == 1 {
				return true, errInjected // publish reached the stream; PubAck was lost
			}
			return true, nil
		}
		stageEntry(t, entries, clock, standardStage("ticket_created.T1"))
		relay, _ := newTestRelay(t, entries, data, publisher, clock)
		markReady(t, entries, "ticket_created.T1")
		_, _ = relay.Process(context.Background(), "ticket_created.T1")
		if _, err := entries.Get(context.Background(), "ticket_created.T1"); err != nil {
			t.Fatal("lost acknowledgement removed outbox entry")
		}
		if _, err := relay.Process(context.Background(), "ticket_created.T1"); err != nil {
			t.Fatal(err)
		}
		calls := publisher.Calls()
		if len(calls) != 2 || calls[0].Publication.MsgID != calls[1].Publication.MsgID || calls[1].Publication.MsgID != "event:ticket_created.T1" {
			t.Fatalf("retry changed fixed message ID: %+v", calls)
		}
		if _, err := entries.Get(context.Background(), "ticket_created.T1"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("acknowledged retry did not remove entry: %v", err)
		}
	})

	t.Run("Crash_after_commit_before_process_pending_publish", func(t *testing.T) {
		clock := newFakeClock()
		processes := newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		record := map[string]any{"state": "rendering", "foreign": "preserved", "pending": []any{
			map[string]any{"id": "3.0", "kind": "publish", "subject": "aegis.cmd.grafana.render", "msg_id": "cmd:first", "data": map[string]any{"n": 1},
				"headers": map[string]string{"traceparent": outboxTraceparent, "tracestate": "vendor=state", "application": "kept", "Aegis-Hook-At": "12345", "Nats-Msg-Id": "must-not-override", "Nats-Schedule": "later"}},
			map[string]any{"id": "3.1", "subject": "aegis.cmd.grafana.render", "msg_id": "cmd:second", "data": map[string]any{"n": 2}},
		}}
		seed(t, processes, "proc.render.pid", record)
		logger, _ := testLogger()
		if err := outbox.FlushProcessPending(context.Background(), processes, "proc.render.pid", publisher, logger); err != nil {
			t.Fatal(err)
		}
		calls := publisher.Calls()
		if len(calls) != 2 || calls[0].Publication.MsgID != "cmd:first" || calls[1].Publication.MsgID != "cmd:second" {
			t.Fatalf("pending recovery order or IDs changed: %+v", calls)
		}
		if calls[0].Publication.Trace.Traceparent != outboxTraceparent || calls[0].Publication.Trace.Tracestate != "vendor=state" || calls[0].Publication.Headers["application"] != "kept" || calls[0].Publication.Headers["Aegis-Hook-At"] != "12345" {
			t.Fatalf("pending recovery lost persisted headers: %+v", calls[0].Publication)
		}
		if _, exists := calls[0].Publication.Headers["Nats-Msg-Id"]; exists {
			t.Fatal("pending headers could override the fixed command id")
		}
		if _, exists := calls[0].Publication.Headers["Nats-Schedule"]; exists {
			t.Fatal("pending headers introduced delayed delivery")
		}
		if _, exists := calls[0].Publication.Headers["traceparent"]; exists {
			t.Fatal("trace header was passed as an application override instead of Trace")
		}
		stored, _ := processes.Get(context.Background(), "proc.render.pid")
		var got map[string]json.RawMessage
		if err := json.Unmarshal(stored.Value, &got); err != nil {
			t.Fatal(err)
		}
		if string(got["foreign"]) != `"preserved"` || string(got["pending"]) != "[]" {
			t.Fatalf("pending removal lost process data: %s", stored.Value)
		}
	})

	t.Run("Partial_publish_crash_removes_only_acknowledged_prefix", func(t *testing.T) {
		clock := newFakeClock()
		processes := newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			if call == 2 {
				return false, errInjected
			}
			return true, nil
		}
		seed(t, processes, "proc.render.pid", map[string]any{"pending": []any{
			map[string]any{"id": "3.0", "subject": "aegis.cmd.x", "msg_id": "cmd:first", "data": map[string]any{}},
			map[string]any{"id": "3.1", "subject": "aegis.cmd.x", "msg_id": "cmd:second", "data": map[string]any{}},
		}})
		if err := outbox.FlushProcessPending(context.Background(), processes, "proc.render.pid", publisher, nil); err == nil {
			t.Fatal("expected second publication failure")
		}
		stored, _ := processes.Get(context.Background(), "proc.render.pid")
		var got struct {
			Pending []outbox.PendingPublication `json:"pending"`
		}
		if err := json.Unmarshal(stored.Value, &got); err != nil {
			t.Fatal(err)
		}
		if len(got.Pending) != 1 || got.Pending[0].ID != "3.1" {
			t.Fatalf("wrong pending remainder after partial crash: %+v", got.Pending)
		}
	})

	t.Run("Concurrent_pending_flushes_remove_each_id_once", func(t *testing.T) {
		clock := newFakeClock()
		processes := newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		key := "proc.render.concurrent"
		seed(t, processes, key, map[string]any{"state": "rendering", "pending": []any{
			map[string]any{"id": "3.0", "subject": "aegis.cmd.grafana.render", "msg_id": "cmd:first", "data": map[string]any{"n": 1}},
			map[string]any{"id": "3.1", "subject": "aegis.cmd.grafana.render", "msg_id": "cmd:second", "data": map[string]any{"n": 2}},
		}})
		arrived := make(chan struct{}, 16)
		release := make(chan struct{})
		processes.after = func(op, key string) {
			if op == "get" {
				arrived <- struct{}{}
				<-release
			}
		}
		errs := make(chan error, 2)
		for i := 0; i < 2; i++ {
			go func() { errs <- outbox.FlushProcessPending(context.Background(), processes, key, publisher, nil) }()
		}
		for i := 0; i < 2; i++ {
			select {
			case <-arrived:
			case <-time.After(2 * time.Second):
				t.Fatal("both pending flushes did not read the initial process revision")
			}
		}
		close(release)
		for i := 0; i < 2; i++ {
			select {
			case err := <-errs:
				if err != nil {
					t.Fatalf("concurrent pending flush: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("concurrent pending flush did not finish")
			}
		}
		accepted := publisher.Accepted()
		counts := make(map[string]int)
		for _, publication := range accepted {
			counts[publication.MsgID]++
		}
		if counts["cmd:first"] != 1 || counts["cmd:second"] != 1 || len(accepted) != 2 {
			t.Fatalf("concurrent flush repeated a stream effect: %+v", accepted)
		}
		stored, err := processes.Get(context.Background(), key)
		if err != nil {
			t.Fatal(err)
		}
		var record struct {
			State   string                      `json:"state"`
			Pending []outbox.PendingPublication `json:"pending"`
		}
		if err := json.Unmarshal(stored.Value, &record); err != nil {
			t.Fatal(err)
		}
		if record.State != "rendering" || len(record.Pending) != 0 {
			t.Fatalf("concurrent exact-ID removal damaged the process: %s", stored.Value)
		}
	})
}

func TestOBX_3_GuardEvaluationAndOrphaning(t *testing.T) {
	t.Run("Issue_never_attached", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		request := standardStage("ticket_created.T1")
		request.Guard = &outbox.Guard{Store: "data", Key: "link.H", Member: "ticket", Equals: "T1"}
		stageEntry(t, entries, clock, request)
		clock.Advance(901 * time.Second)
		relay, _ := newTestRelay(t, entries, data, publisher, clock)
		outcome, err := relay.Process(context.Background(), request.Key)
		if err != nil || outcome != outbox.OutcomeOrphaned {
			t.Fatalf("old false guard outcome = %s, %v", outcome, err)
		}
		_, entry := readEntry(t, entries, request.Key)
		if entry.State != outbox.StateOrphaned || len(publisher.Calls()) != 0 {
			t.Fatalf("orphan state/publication = %+v calls=%d", entry, len(publisher.Calls()))
		}
	})

	t.Run("Link_reticketed_before_relay_runs", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		request := standardStage("ticket_created.T1")
		request.Guard = &outbox.Guard{Store: "data", Key: "link.H", Member: "ticket", Equals: "T1"}
		stageEntry(t, entries, clock, request)
		seed(t, data, "link.H", map[string]any{"ticket": "T2"})
		data.gets["link.H"] = 0       // discard the fixture's own read
		clock.Advance(24 * time.Hour) // ready entries are never orphaned at any age
		relay, _ := newTestRelay(t, entries, data, publisher, clock)
		markReady(t, entries, request.Key)
		if _, err := relay.Process(context.Background(), request.Key); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Accepted()) != 1 {
			t.Fatal("ready T1 event was suppressed by re-ticketed link")
		}
		if data.gets["link.H"] != 0 {
			t.Fatal("ready entry re-evaluated its guard")
		}
	})

	t.Run("Null_guard_age_boundary_and_true_guard", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		stageEntry(t, entries, clock, standardStage("event.null"))
		relay, _ := newTestRelay(t, entries, data, publisher, clock)
		clock.Advance(900 * time.Second)
		if outcome, err := relay.Process(context.Background(), "event.null"); err != nil || outcome != outbox.OutcomeDeferred {
			t.Fatalf("entry at exact orphan age = %s %v, want retry", outcome, err)
		}
		clock.Advance(time.Nanosecond)
		if outcome, err := relay.Process(context.Background(), "event.null"); err != nil || outcome != outbox.OutcomeOrphaned {
			t.Fatalf("entry past orphan age = %s %v, want orphan", outcome, err)
		}
		request := standardStage("event.true")
		request.Guard = &outbox.Guard{Store: "data", Key: "link.H", Member: "ticket", Equals: "T1"}
		stageEntry(t, entries, clock, request)
		seed(t, data, "link.H", map[string]any{"ticket": "T1"})
		if outcome, err := relay.Process(context.Background(), request.Key); err != nil || outcome != outbox.OutcomePublished {
			t.Fatalf("true staged guard did not publish: %s %v", outcome, err)
		}
	})
	t.Run("Orphan_cas_conflict_never_publishes", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		stageEntry(t, entries, clock, standardStage("event.old"))
		clock.Advance(901 * time.Second)
		entries.before = func(op, key string, revision uint64) error {
			if op == "update" && key == "event.old" {
				return store.ErrRevision
			}
			return nil
		}
		relay, _ := newTestRelay(t, entries, data, publisher, clock)
		if _, err := relay.Process(context.Background(), "event.old"); !errors.Is(err, store.ErrRevision) {
			t.Fatalf("orphan CAS conflict = %v, want ErrRevision", err)
		}
		_, entry := readEntry(t, entries, "event.old")
		if entry.State != outbox.StateStaged || len(publisher.Calls()) != 0 {
			t.Fatal("CAS-losing orphan attempt changed state or published")
		}
	})

	t.Run("Orphan_after_minimum_and_guard_reread", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		if _, err := outbox.NewRelay(outbox.RelayConfig{Outbox: entries, Data: data, Publisher: publisher, OrphanAfter: 599 * time.Second, ServerNow: clock.Now}); err == nil {
			t.Fatal("orphan_after below 600 seconds was accepted")
		}
		if _, err := outbox.NewRelay(outbox.RelayConfig{Outbox: entries, Data: data, Publisher: publisher, OrphanAfter: 600 * time.Second, ServerNow: clock.Now}); err != nil {
			t.Fatal(err)
		}
		request := standardStage("event.guard")
		request.Guard = &outbox.Guard{Store: "data", Key: "link.H", Member: "ticket", Equals: "T1"}
		stageEntry(t, entries, clock, request)
		seed(t, data, "link.H", map[string]any{"ticket": "T1"})
		publisher.hook = func(call int, publication bus.Publication) (bool, error) { return false, errInjected }
		relay, _ := newTestRelay(t, entries, data, publisher, clock)
		if _, err := relay.Process(context.Background(), request.Key); err == nil {
			t.Fatal("expected first publication failure")
		}
		seed(t, data, "link.H", map[string]any{"ticket": "T2"})
		publisher.hook = nil
		if outcome, err := relay.Process(context.Background(), request.Key); err != nil || outcome != outbox.OutcomeDeferred {
			t.Fatalf("second attempt did not re-read changed guard: %s %v", outcome, err)
		}
		if len(publisher.Calls()) != 1 {
			t.Fatal("changed false guard published on retry")
		}
	})
}

func TestOBX_5_Sweep(t *testing.T) {
	t.Run("Server_revision_clock_is_mandatory", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		if _, err := outbox.NewRelay(outbox.RelayConfig{Outbox: entries, Data: data, Publisher: publisher}); err == nil {
			t.Fatal("relay silently fell back to the host wall clock for orphan aging")
		}
	})

	t.Run("Sweep_handover", func(t *testing.T) {
		clock := newFakeClock()
		entries, data, locks := newMemoryStore(clock.Now), newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		stageEntry(t, entries, clock, standardStage("ticket_created.T1"))
		hostA, err := outbox.NewSweeper(outbox.SweeperConfig{Outbox: entries, Data: data, Locks: locks, Publisher: publisher,
			Holder: "host-a", Now: clock.Now, ServerNow: clock.Now})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := hostA.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := hostA.Lease().Release(context.Background()); err != nil {
			t.Fatal(err)
		}
		stored, ready := readEntry(t, entries, "ticket_created.T1")
		ready.State = outbox.StateReady
		readyValue, err := json.Marshal(ready)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entries.Update(context.Background(), "ticket_created.T1", readyValue, stored.Revision); err != nil {
			t.Fatal(err)
		}
		hostB, err := outbox.NewSweeper(outbox.SweeperConfig{Outbox: entries, Data: data, Locks: locks, Publisher: publisher,
			Holder: "host-b", Now: clock.Now, ServerNow: clock.Now})
		if err != nil {
			t.Fatal(err)
		}
		if acquired, err := hostB.Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("host B did not sweep after handover: %v %v", acquired, err)
		}
		if len(publisher.Accepted()) != 1 {
			t.Fatal("ready entry was not published exactly once by host B's first sweep")
		}
		if err := hostB.SweepOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Accepted()) != 1 {
			t.Fatal("ready entry was not published exactly once after handover")
		}
	})

	t.Run("Two_hosts_sweep_the_same_ready_revision", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		request := standardStage("ticket_created.handover")
		stageEntry(t, entries, clock, request)
		stored, ready := readEntry(t, entries, request.Key)
		ready.State = outbox.StateReady
		value, err := json.Marshal(ready)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entries.Update(context.Background(), request.Key, value, stored.Revision); err != nil {
			t.Fatal(err)
		}
		relayA, _ := newTestRelay(t, entries, data, publisher, clock)
		relayB, _ := newTestRelay(t, entries, data, publisher, clock)
		arrived := make(chan struct{}, 2)
		release := make(chan struct{})
		entries.after = func(op, key string) {
			if op == "get" && key == request.Key {
				arrived <- struct{}{}
				<-release
			}
		}
		errs := make(chan error, 2)
		for _, relay := range []*outbox.Relay{relayA, relayB} {
			go func(relay *outbox.Relay) {
				_, err := relay.Process(context.Background(), request.Key)
				errs <- err
			}(relay)
		}
		for i := 0; i < 2; i++ {
			select {
			case <-arrived:
			case <-time.After(2 * time.Second):
				t.Fatal("both hosts did not read the same ready revision")
			}
		}
		entries.after = nil
		close(release)
		for i := 0; i < 2; i++ {
			select {
			case err := <-errs:
				if err != nil && !errors.Is(err, store.ErrRevision) {
					t.Fatalf("handover sweep error = %v, want nil or a safe CAS conflict", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("handover sweep did not finish")
			}
		}
		calls := publisher.Calls()
		if len(calls) != 2 || calls[0].Publication.MsgID != calls[1].Publication.MsgID || len(publisher.Accepted()) != 1 {
			t.Fatalf("two-host publication was not fixed-ID deduplicated: %+v", calls)
		}
		if _, err := entries.Get(context.Background(), request.Key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("ready entry survived both revision-conditioned deletes: %v", err)
		}
	})

	t.Run("Skewed_host_clock_and_orphan_age", func(t *testing.T) {
		serverClock := newFakeClock()
		writerClock := newFakeClock()
		writerClock.Advance(20 * time.Minute)
		entries, data := newMemoryStore(serverClock.Now), newMemoryStore(serverClock.Now)
		publisher := newFakePublisher(serverClock.Now)
		request := standardStage("ticket_created.T1")
		request.Guard = &outbox.Guard{Store: "data", Key: "link.H", Member: "ticket", Equals: "T1"}
		stageEntry(t, entries, writerClock, request)
		serverClock.Advance(5 * time.Minute)
		relay, _ := newTestRelay(t, entries, data, publisher, serverClock)
		if outcome, err := relay.Process(context.Background(), request.Key); err != nil || outcome != outbox.OutcomeDeferred {
			t.Fatalf("five-minute server-age entry = %s %v, want retry", outcome, err)
		}
		_, entry := readEntry(t, entries, request.Key)
		if entry.State != outbox.StateStaged || entry.CreatedAt != "2026-01-02T03:20:00.000Z" {
			t.Fatalf("writer clock affected orphan decision or fixture: %+v", entry)
		}
	})

	t.Run("Process_idle_after_crash", func(t *testing.T) {
		clock := newFakeClock()
		processes := newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		seed(t, processes, "proc.ticket.pid", map[string]any{"pending": []any{
			map[string]any{"id": "5.0", "subject": "aegis.cmd.youtrack.comment", "msg_id": "cmd:C", "data": map[string]any{}},
		}})
		clock.Advance(60 * time.Second)
		// V2 leaves this recovery with the delivery host and does not require the
		// outbox-sweep lease; no subsequent transition is applied before the flush.
		if err := outbox.FlushProcessPending(context.Background(), processes, "proc.ticket.pid", publisher, nil); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Accepted()) != 1 || publisher.Accepted()[0].MsgID != "cmd:C" {
			t.Fatal("idle process pending command was not recovered")
		}
	})

	t.Run("Sweep_races_a_worker", func(t *testing.T) {
		clock := newFakeClock()
		processes := newMemoryStore(clock.Now)
		for i := 0; i < 8; i++ {
			seed(t, processes, "proc.seed."+string(rune('a'+i)), map[string]any{"pending": []any{}})
		}
		seed(t, processes, "proc.ticket.P", map[string]any{"state": "working", "pending": []any{
			map[string]any{"id": "5.0", "subject": "s", "msg_id": "m", "data": map[string]any{}},
			map[string]any{"id": "5.1", "subject": "s", "msg_id": "m2", "data": map[string]any{}},
		}})
		entry, _ := processes.Get(context.Background(), "proc.ticket.P")
		if entry.Revision != 9 {
			t.Fatalf("fixture revision = %d, want 9", entry.Revision)
		}
		injected := false
		processes.before = func(op, key string, revision uint64) error {
			if op != "update" || key != "proc.ticket.P" || revision != 9 || injected {
				return nil
			}
			injected = true
			processes.before = nil
			worker := map[string]any{"state": "working", "pending": []any{
				map[string]any{"id": "5.0", "subject": "s", "msg_id": "m", "data": map[string]any{}},
				map[string]any{"id": "5.1", "subject": "s", "msg_id": "m2", "data": map[string]any{}},
				map[string]any{"id": "4.0", "subject": "s", "msg_id": "m4", "data": map[string]any{}},
			}}
			value, _ := json.Marshal(worker)
			if _, err := processes.Update(context.Background(), key, value, 9); err != nil {
				t.Fatal(err)
			}
			processes.before = func(op, key string, revision uint64) error { return nil }
			return nil
		}
		if err := outbox.RemovePending(context.Background(), processes, "proc.ticket.P", []string{"5.0"}); err != nil {
			t.Fatal(err)
		}
		stored, _ := processes.Get(context.Background(), "proc.ticket.P")
		var got struct {
			Pending []outbox.PendingPublication `json:"pending"`
		}
		if err := json.Unmarshal(stored.Value, &got); err != nil {
			t.Fatal(err)
		}
		if !injected || stored.Revision != 11 || len(got.Pending) != 2 || got.Pending[0].ID != "5.1" || got.Pending[1].ID != "4.0" {
			t.Fatalf("CAS retry removed wrong pending items: rev=%d injected=%v pending=%+v", stored.Revision, injected, got.Pending)
		}
	})

	t.Run("Run_periodically_sweeps_and_releases_lease", func(t *testing.T) {
		clock := newFakeClock()
		entries, data, locks := newMemoryStore(clock.Now), newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		ready := func(key string) outbox.Entry {
			return outbox.Entry{Subject: "aegis.ticket.created", MsgID: "event:" + key, Data: json.RawMessage(`{"created_at":"2026-01-02T03:00:00.000Z"}`),
				CreatedAt: "2026-01-02T03:00:00.000Z", State: outbox.StateReady}
		}
		seed(t, entries, "event.first", ready("first"))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			if call == 1 {
				seed(t, entries, "event.second", ready("second"))
			}
			if call == 2 {
				cancel()
			}
			return true, nil
		}
		sweeper, err := outbox.NewSweeper(outbox.SweeperConfig{Outbox: entries, Data: data, Locks: locks, Publisher: publisher,
			Holder: "host-a", Now: clock.Now, ServerNow: clock.Now, Interval: 5 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		if err := sweeper.Run(ctx); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Accepted()) != 2 {
			t.Fatalf("periodic sweep publications = %d, want initial and later entry", len(publisher.Accepted()))
		}
		if _, err := locks.Get(context.Background(), "outbox-sweep"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("stopped sweep did not release its lease: %v", err)
		}
	})

	t.Run("Initial_sweep_failure_releases_lease", func(t *testing.T) {
		clock := newFakeClock()
		entries, data, locks := newMemoryStore(clock.Now), newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			return false, errInjected
		}
		request := standardStage("ticket_created.T1")
		stageEntry(t, entries, clock, request)
		stored, ready := readEntry(t, entries, request.Key)
		ready.State = outbox.StateReady
		value, err := json.Marshal(ready)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entries.Update(context.Background(), request.Key, value, stored.Revision); err != nil {
			t.Fatal(err)
		}
		sweeper, err := outbox.NewSweeper(outbox.SweeperConfig{Outbox: entries, Data: data, Locks: locks, Publisher: publisher,
			Holder: "host-a", Now: clock.Now, ServerNow: clock.Now})
		if err != nil {
			t.Fatal(err)
		}
		if err := sweeper.Run(context.Background()); !errors.Is(err, errInjected) {
			t.Fatalf("initial sweep failure = %v, want injected publication error", err)
		}
		if _, err := locks.Get(context.Background(), "outbox-sweep"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("sweeper stopped after initial failure without releasing its lease: %v", err)
		}
	})

	t.Run("Sweep_self_fence_boundary", func(t *testing.T) {
		clock := newFakeClock()
		entries, data, locks := newMemoryStore(clock.Now), newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		sweeper, err := outbox.NewSweeper(outbox.SweeperConfig{Outbox: entries, Data: data, Locks: locks, Publisher: publisher,
			Holder: "host-a", Now: clock.Now, ServerNow: clock.Now})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sweeper.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		clock.Advance(30 * time.Second)
		if !sweeper.Lease().Held() {
			t.Fatal("sweep self-fenced at exactly 30 seconds")
		}
		clock.Advance(time.Nanosecond)
		if sweeper.Lease().Held() {
			t.Fatal("sweep remained active beyond 30 seconds without renewal")
		}
	})
}

func TestOBX_6_DeliverySemantics(t *testing.T) {
	t.Run("Republication_after_the_window", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		stageEntry(t, entries, clock, standardStage("ticket_created.T1"))
		relay, _ := newTestRelay(t, entries, data, publisher, clock)
		entries.before = func(op, key string, revision uint64) error {
			if op == "delete" {
				return errInjected // retain the ready entry for the required repeat
			}
			return nil
		}
		markReady(t, entries, "ticket_created.T1")
		_, _ = relay.Process(context.Background(), "ticket_created.T1")
		clock.Advance(3 * time.Minute)
		if _, err := relay.Process(context.Background(), "ticket_created.T1"); err == nil {
			t.Fatal("expected retained-entry deletion failure")
		}
		accepted := publisher.Accepted()
		if len(accepted) != 2 || accepted[0].MsgID != accepted[1].MsgID {
			t.Fatalf("post-window repeat did not create a second stream message: %+v", accepted)
		}
		// Consumer idempotency, rather than stream dedup, suppresses the effect.
		var mu sync.Mutex
		seen := make(map[string]bool)
		effects := 0
		for _, publication := range accepted {
			mu.Lock()
			if !seen[publication.MsgID] {
				seen[publication.MsgID] = true
				effects++
			}
			mu.Unlock()
		}
		if effects != 1 {
			t.Fatalf("consumer repeated effect %d times after duplicate window", effects)
		}
	})
}

func TestOBX_8_OutboxOutcomeRecords(t *testing.T) {
	t.Run("Orphan_is_logged", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		stageEntry(t, entries, clock, standardStage("ticket_created.T1"))
		clock.Advance(901 * time.Second)
		relay, logs := newTestRelay(t, entries, data, publisher, clock)
		if _, err := relay.Process(context.Background(), "ticket_created.T1"); err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
		if len(lines) != 1 {
			t.Fatalf("orphan emitted %d log records, want one: %s", len(lines), logs.String())
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
			t.Fatal(err)
		}
		if record["level"] != "WARN" || record["msg"] != "outbox orphaned" || record["key"] != "ticket_created.T1" || record["age_s"] != float64(901) {
			t.Fatalf("wrong orphan log: %#v", record)
		}
	})

	t.Run("Published_and_deferred_log_fields", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		stageEntry(t, entries, clock, standardStage("ticket_created.T1"))
		relay, logs := newTestRelay(t, entries, data, publisher, clock)
		markReady(t, entries, "ticket_created.T1")
		if _, err := relay.Process(context.Background(), "ticket_created.T1"); err != nil {
			t.Fatal(err)
		}
		var published bool
		for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatal(err)
			}
			if record["msg"] == "outbox published" {
				published = record["key"] == "ticket_created.T1" && record["subject"] == "aegis.ticket.created" && record["msg_id"] == "event:ticket_created.T1" && record["level"] == "INFO"
			}
		}
		if !published {
			t.Fatalf("missing required published outcome record: logs=%s", logs.String())
		}
	})

	t.Run("Payload_secrets_never_reach_outcome_logs", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		request := standardStage("ticket_created.secret")
		request.Data = json.RawMessage(`{"token":"SECRET-DO-NOT-LOG","comment":"PRIVATE-COMMENT"}`)
		stageEntry(t, entries, clock, request)
		publisher.hook = func(call int, publication bus.Publication) (bool, error) { return false, errInjected }
		relay, logs := newTestRelay(t, entries, data, publisher, clock)
		markReady(t, entries, request.Key)
		_, _ = relay.Process(context.Background(), request.Key)
		if strings.Contains(logs.String(), "SECRET-DO-NOT-LOG") || strings.Contains(logs.String(), "PRIVATE-COMMENT") {
			t.Fatalf("outbox logged secret payload material: %s", logs.String())
		}
	})
}

func TestOBX_9_TraceContextKeptInEntries(t *testing.T) {
	t.Run("Sweep_publishes_on_another_host", func(t *testing.T) {
		clock := newFakeClock()
		entries, data, locks := newMemoryStore(clock.Now), newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisherA := newFakePublisher(clock.Now)
		publisherA.hook = func(call int, publication bus.Publication) (bool, error) { return false, errInjected }
		request := standardStage("ticket_created.T1")
		request.Headers = map[string]string{"Aegis-Hook-At": "12345", "Nats-Msg-Id": "must-not-override", "Nats-Msg-TTL": "1h"}
		stageEntry(t, entries, clock, request)
		hostA, _ := newTestRelay(t, entries, data, publisherA, clock)
		markReady(t, entries, "ticket_created.T1")
		_, _ = hostA.Process(context.Background(), "ticket_created.T1")
		publisherB := newFakePublisher(clock.Now)
		hostB, err := outbox.NewSweeper(outbox.SweeperConfig{Outbox: entries, Data: data, Locks: locks, Publisher: publisherB,
			Holder: "host-b", Now: clock.Now, ServerNow: clock.Now})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := hostB.Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		accepted := publisherB.Accepted()
		if len(accepted) != 1 || accepted[0].Trace.TraceID() != "abcdef0123456789abcdef0123456789" || accepted[0].Trace.Traceparent != outboxTraceparent || accepted[0].Trace.Tracestate != "vendor=state" {
			t.Fatalf("late host lost staging trace: %+v", accepted)
		}
		if accepted[0].Headers["Aegis-Hook-At"] != "12345" {
			t.Fatalf("late host lost deferred hook timing: %+v", accepted[0].Headers)
		}
		if _, exists := accepted[0].Headers["Nats-Msg-Id"]; exists {
			t.Fatal("stored application headers could override the fixed outbox message id")
		}
		if _, exists := accepted[0].Headers["Nats-Msg-TTL"]; exists {
			t.Fatal("stored application headers introduced delayed delivery")
		}
	})

	t.Run("Every_retry_and_postcommit_uses_stored_trace", func(t *testing.T) {
		clock := newFakeClock()
		entries, data := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			if call == 1 {
				return true, errInjected
			}
			return true, nil
		}
		stageEntry(t, entries, clock, standardStage("ticket_created.T1"))
		relay, _ := newTestRelay(t, entries, data, publisher, clock)
		markReady(t, entries, "ticket_created.T1")
		_, _ = relay.Process(context.Background(), "ticket_created.T1")
		if _, err := relay.Process(context.Background(), "ticket_created.T1"); err != nil {
			t.Fatal(err)
		}
		calls := publisher.Calls()
		if len(calls) != 2 {
			t.Fatal("expected the failed attempt and its retry")
		}
		for _, call := range calls {
			if call.Publication.Trace.Traceparent != outboxTraceparent || call.Publication.Trace.Tracestate != "vendor=state" {
				t.Fatalf("retry replaced stored trace: %+v", call.Publication.Trace)
			}
		}
	})
}
