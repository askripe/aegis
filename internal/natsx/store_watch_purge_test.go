package natsx

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go/jetstream"
)

// readInitialView waits, bounded, for the initial entries and their marker.
func readInitialView(t *testing.T, ctx context.Context, watch store.Watch) map[string]bool {
	t.Helper()
	seen := make(map[string]bool)
	for {
		event := nextWatchEvent(t, ctx, watch)
		if event == nil {
			return seen
		}
		seen[event.Key] = true
	}
}

// TestStoreWatchInitialSyncSurvivesPurgedKeys covers keys whose messages are
// removed while the watcher starts: the initial view must still end with its
// marker and carry every key that exists.
func TestStoreWatchInitialSyncSurvivesPurgedKeys(t *testing.T) {
	cases := []struct {
		name  string
		purge func(keys []string) []string
	}{
		{name: "newest_keys", purge: func(keys []string) []string { return keys[len(keys)-len(keys)/10:] }},
		{name: "older_keys_in_the_middle", purge: func(keys []string) []string { return keys[len(keys)/2 : len(keys)/2+len(keys)/10] }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _, _ := openTest(t)
			data := c.Data()
			raw := data.(*kvStore).kv
			const rounds, keysPerRound = 5, 2000
			for round := range rounds {
				prefix := fmt.Sprintf("link.purge%d.", round)
				keys := make([]string, 0, keysPerRound)
				for i := range keysPerRound {
					key := fmt.Sprintf("%s%04d", prefix, i)
					if _, err := data.Put(context.Background(), key, []byte("initial")); err != nil {
						t.Fatalf("Put(%s): %v", key, err)
					}
					keys = append(keys, key)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				watch, err := store.StartWatch(ctx, data, prefix)
				if err != nil {
					cancel()
					t.Fatalf("Watch(%q): %v", prefix, err)
				}
				purged := make(map[string]bool)
				for _, key := range tc.purge(keys) {
					if err := raw.Purge(context.Background(), key); err != nil {
						cancel()
						t.Fatalf("Purge(%s): %v", key, err)
					}
					purged[key] = true
				}
				seen := readInitialView(t, ctx, watch)
				for _, key := range keys {
					if !purged[key] && !seen[key] {
						t.Errorf("round %d: initial view is missing %s", round, key)
					}
				}
				if err := watch.Stop(); err != nil {
					t.Fatalf("round %d: stop watch: %v", round, err)
				}
				cancel()
			}
		})
	}
}

// TestStoreWatchInitialSyncOnBucketEmptiedByTTL covers a bucket whose keys all
// expired before the watcher started: the server keeps the stream's historical
// last sequence, so the initial view must not wait for a message that no
// longer exists.
func TestStoreWatchInitialSyncOnBucketEmptiedByTTL(t *testing.T) {
	c, _, _ := openTest(t)
	js := c.JetStream()
	ctx := context.Background()
	const bucket = "emptied-by-ttl"
	_ = js.DeleteKeyValue(ctx, bucket)
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: bucket, TTL: time.Second, History: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if _, err := kv.Put(ctx, fmt.Sprintf("expired.%02d", i), []byte("value")); err != nil {
			t.Fatalf("Put(%d): %v", i, err)
		}
	}
	// The server removes expired messages in a sweep, not at read time: wait
	// for the observable state.
	deadline := time.Now().Add(15 * time.Second)
	for {
		status, err := kv.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		state := status.(*jetstream.KeyValueBucketStatus).StreamInfo().State
		if state.NumSubjects == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expired keys were not removed within 15s: %+v", state)
		}
		time.Sleep(20 * time.Millisecond)
	}
	data := &kvStore{bucket: bucket, kv: kv, clock: c.clock}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	watch, err := store.StartWatch(wctx, data, "")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	// A view that never ends fails in readInitialView after its bounded wait.
	if seen := readInitialView(t, wctx, watch); len(seen) != 0 {
		t.Fatalf("emptied bucket delivered expired keys: %v", seen)
	}
	if err := watch.Stop(); err != nil {
		t.Fatal(err)
	}
	listCtx, listCancel := context.WithTimeout(ctx, 5*time.Second)
	defer listCancel()
	entries, err := store.List(listCtx, data, "")
	if err != nil {
		t.Fatalf("List on an emptied bucket: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("List on an emptied bucket returned %+v", entries)
	}
}
