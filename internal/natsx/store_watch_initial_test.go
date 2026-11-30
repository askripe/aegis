package natsx

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

func requireListedKeys(t *testing.T, entries []store.Entry, keys []string) {
	t.Helper()
	got := make(map[string]bool, len(entries))
	for _, entry := range entries {
		got[entry.Key] = true
	}
	for _, key := range keys {
		if !got[key] {
			t.Fatalf("initial listing is missing %s; got %+v", key, entries)
		}
	}
}

func listWithTimeout(t *testing.T, data store.Store, prefix string) []store.Entry {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entries, err := store.List(ctx, data, prefix)
	if err != nil {
		t.Fatalf("List(%q): %v", prefix, err)
	}
	return entries
}

func startConcurrentWriter(t *testing.T, data store.Store, keys []string) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var writeErr error
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-ctx.Done():
				return
			default:
			}
			key := keys[i%len(keys)]
			if _, err := data.Put(ctx, key, []byte(fmt.Sprintf("write-%d", i))); err != nil {
				if ctx.Err() == nil {
					writeErr = err
				}
				return
			}
		}
	}()
	return func() {
		cancel()
		select {
		case <-done:
			if writeErr != nil {
				t.Errorf("concurrent writer: %v", writeErr)
			}
		case <-time.After(5 * time.Second):
			t.Error("concurrent writer did not stop within 5s")
		}
	}
}

func nextWatchEvent(t *testing.T, ctx context.Context, watch store.Watch) *store.Entry {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		t.Fatalf("watch context ended: %v", context.Cause(ctx))
	case <-timer.C:
		t.Fatal("watch event was not delivered within 5s")
	case event, ok := <-watch.Updates():
		if !ok {
			t.Fatal("watch closed before the expected event")
		}
		return event
	}
	return nil
}

func TestStoreWatchInitialSyncUnderConcurrentWrites(t *testing.T) {
	t.Run("writes_inside_prefix", func(t *testing.T) {
		c, _, _ := openTest(t)
		data := c.Data()
		prefix := "link.initial."
		keys := []string{prefix + "a", prefix + "b", prefix + "c", prefix + "d"}
		for _, key := range keys {
			if _, err := data.Put(context.Background(), key, []byte("initial")); err != nil {
				t.Fatalf("Put(%s): %v", key, err)
			}
		}
		stopWriter := startConcurrentWriter(t, data, keys)
		defer stopWriter()

		for range 300 {
			requireListedKeys(t, listWithTimeout(t, data, prefix), keys)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		watch, err := store.StartWatch(ctx, data, prefix)
		if err != nil {
			t.Fatalf("Watch(%q): %v", prefix, err)
		}
		defer watch.Stop()
		// Every event before the marker comes from the initial view: one entry
		// per key, the latest one, emitted in ascending revision order.
		seen := make(map[string]bool)
		lastRevision := uint64(0)
		for {
			event := nextWatchEvent(t, ctx, watch)
			if event == nil {
				break
			}
			if seen[event.Key] {
				t.Errorf("initial watch repeats %s at revision %d", event.Key, event.Revision)
			}
			if event.Revision <= lastRevision {
				t.Errorf("initial watch revision %d of %s follows revision %d", event.Revision, event.Key, lastRevision)
			}
			lastRevision = event.Revision
			seen[event.Key] = true
		}
		for _, key := range keys {
			if !seen[key] {
				t.Errorf("initial watch is missing %s; got %v", key, seen)
			}
		}

		stopWriter()
		revision, err := data.Put(context.Background(), keys[0], []byte("after-initial"))
		if err != nil {
			t.Fatalf("live Put: %v", err)
		}
		for {
			event := nextWatchEvent(t, ctx, watch)
			if event == nil {
				t.Fatal("watch emitted a second initial-sync marker")
			}
			if event.Key == keys[0] && event.Revision == revision {
				break
			}
		}
	})

	t.Run("writes_outside_quiet_prefix", func(t *testing.T) {
		c, _, _ := openTest(t)
		data := c.Data()
		prefix := "link.quiet."
		keys := []string{prefix + "a", prefix + "b", prefix + "c", prefix + "d"}
		for _, key := range keys {
			if _, err := data.Put(context.Background(), key, []byte("initial")); err != nil {
				t.Fatalf("Put(%s): %v", key, err)
			}
		}
		stopWriter := startConcurrentWriter(t, data, []string{"ticket.noisy"})
		defer stopWriter()
		for range 300 {
			entries := listWithTimeout(t, data, prefix)
			requireListedKeys(t, entries, keys)
			if len(entries) != len(keys) {
				t.Fatalf("quiet listing has %d entries, want %d: %+v", len(entries), len(keys), entries)
			}
		}
	})
}

func TestStoreWatchInitialSyncControls(t *testing.T) {
	t.Run("quiescent", func(t *testing.T) {
		c, _, _ := openTest(t)
		data := c.Data()
		prefix := "link.control."
		keys := []string{prefix + "a", prefix + "b"}
		for _, key := range keys {
			if _, err := data.Put(context.Background(), key, []byte("initial")); err != nil {
				t.Fatalf("Put(%s): %v", key, err)
			}
		}
		for range 50 {
			requireListedKeys(t, listWithTimeout(t, data, prefix), keys)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		watch, err := store.StartWatch(ctx, data, prefix)
		if err != nil {
			t.Fatal(err)
		}
		defer watch.Stop()
		seen := make(map[string]bool)
		for {
			event := nextWatchEvent(t, ctx, watch)
			if event == nil {
				break
			}
			seen[event.Key] = true
		}
		for _, key := range keys {
			if !seen[key] {
				t.Errorf("quiescent initial watch is missing %s", key)
			}
		}
	})

	t.Run("live_write_outside_prefix_is_filtered", func(t *testing.T) {
		c, _, _ := openTest(t)
		data := c.Data()
		prefix := "link.control."
		for _, key := range []string{prefix + "a", prefix + "b"} {
			if _, err := data.Put(context.Background(), key, []byte("initial")); err != nil {
				t.Fatalf("Put(%s): %v", key, err)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		watch, err := store.StartWatch(ctx, data, prefix)
		if err != nil {
			t.Fatal(err)
		}
		defer watch.Stop()
		for nextWatchEvent(t, ctx, watch) != nil {
		}
		if _, err := data.Put(context.Background(), "ticket.outside.1", []byte("outside")); err != nil {
			t.Fatal(err)
		}
		revision, err := data.Put(context.Background(), prefix+"a", []byte("live"))
		if err != nil {
			t.Fatal(err)
		}
		liveCtx, liveCancel := context.WithTimeout(ctx, 5*time.Second)
		defer liveCancel()
		for {
			event := nextWatchEvent(t, liveCtx, watch)
			if event == nil {
				t.Fatal("watch emitted a second initial-sync marker")
			}
			if event.Key != prefix+"a" && event.Key != prefix+"b" {
				t.Fatalf("live event outside the prefix: %+v", event)
			}
			if event.Key == prefix+"a" && event.Revision == revision {
				break
			}
		}
	})

	for _, prefix := range []string{"", "link.empty.", "link.empty"} {
		t.Run(fmt.Sprintf("empty_prefix_%q", prefix), func(t *testing.T) {
			c, _, _ := openTest(t)
			data := c.Data()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			watch, err := store.StartWatch(ctx, data, prefix)
			if err != nil {
				t.Fatal(err)
			}
			defer watch.Stop()
			if event := nextWatchEvent(t, ctx, watch); event != nil {
				t.Fatalf("empty initial watch = %+v, want nil marker", event)
			}
			revision, err := data.Put(context.Background(), "link.empty.live", []byte("live"))
			if err != nil {
				t.Fatal(err)
			}
			event := nextWatchEvent(t, ctx, watch)
			if event == nil || event.Key != "link.empty.live" || event.Revision != revision {
				t.Fatalf("live event after empty marker = %+v, want revision %d", event, revision)
			}
		})
	}
}
