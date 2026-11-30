package limiter

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func TestRLM_12_StoreInventory(t *testing.T) {
	// The inventory the binary enforces is the store key policy every
	// foundation adapter applies before a write (store.PolicyForKind and
	// KeyPolicy.CheckKey); the limiter adds its own key grammar before every
	// rate-record write (policyFor).
	t.Run("Unlisted prefix", func(t *testing.T) {
		effects := requireKeyPolicy(t, store.KindEffects)
		if err := effects.CheckKey("tmp.c1"); !errors.Is(err, store.ErrKeyNotAllowed) {
			t.Fatalf("tmp.c1 error = %v, want ErrKeyNotAllowed", err)
		}
		rate := requireKeyPolicy(t, store.KindRate)
		if err := rate.CheckKey("other.youtrack.write"); !errors.Is(err, store.ErrKeyNotAllowed) {
			t.Fatalf("unlisted rate prefix error = %v", err)
		}
		if err := rate.CheckKey("rl."); !errors.Is(err, store.ErrKeyNotAllowed) {
			t.Fatalf("bare rate prefix error = %v", err)
		}
		if _, ok := store.PolicyForKind("unknown"); ok {
			t.Fatal("unknown store kind has a key policy")
		}
	})

	t.Run("Exact inventory and retention", func(t *testing.T) {
		if got := requireKeyPolicy(t, store.KindRate); !reflect.DeepEqual(got.Prefixes, []string{"rl."}) || len(got.Exact) != 0 || got.AnyWithDot {
			t.Fatalf("rate inventory = %+v", got)
		}
		wantEffects := []string{"done.", "sent.", "mark.", "defer.", "pre.", "cancel.", "bridge."}
		effects := requireKeyPolicy(t, store.KindEffects)
		if !reflect.DeepEqual(effects.Prefixes, wantEffects) || len(effects.Exact) != 0 || effects.AnyWithDot {
			t.Fatalf("effects inventory = %+v", effects)
		}
		locks := requireKeyPolicy(t, store.KindLocks)
		if !reflect.DeepEqual(locks.Prefixes, []string{"yt.", "ytc."}) {
			t.Fatalf("lock inventory = %+v", locks)
		}
		for _, key := range wantEffects {
			if err := effects.CheckKey(key + "c1"); err != nil {
				t.Errorf("listed effects prefix %q rejected: %v", key, err)
			}
		}
		for _, key := range []string{"yt.iti-42", "ytc.0123456789abcdef"} {
			if err := locks.CheckKey(key); err != nil {
				t.Errorf("listed lock key %q rejected: %v", key, err)
			}
		}
		if RateRecordPrefix != "rl." || DeferRecordPrefix != "defer." {
			t.Fatalf("limiter prefixes = %q %q", RateRecordPrefix, DeferRecordPrefix)
		}
		if natsx.RateTTL != 24*time.Hour || natsx.ServiceTTL != 7*24*time.Hour || natsx.LocksTTL != time.Minute {
			t.Fatalf("foundation TTLs: rate=%s effects=%s locks=%s", natsx.RateTTL, natsx.ServiceTTL, natsx.LocksTTL)
		}
	})

	t.Run("Malformed rate keys are rejected before any write", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(MustPolicy("youtrack.issue.<sub>", 2, 4)))
		for _, key := range []string{"youtrack.issue.ITI-42", "other.youtrack.write", "youtrack.issue.has.dot"} {
			result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "malformed", KeyRequest{Key: key}))
			if err == nil || result.Grant != nil {
				t.Errorf("malformed key %q = %+v, %v", key, result, err)
			}
		}
		if len(rate.entries) != 0 {
			t.Fatalf("malformed keys wrote rate records: %v", rate.entries)
		}
		result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "canonical", KeyRequest{Key: "youtrack.issue.iti-42"}))
		if err != nil || result.Grant == nil {
			t.Fatalf("canonical issue key = %+v, %v", result, err)
		}
		if rate.absent("rl.youtrack.issue.iti-42") {
			t.Fatal("canonical issue key wrote no rl.youtrack.issue.iti-42 record")
		}
	})

	t.Run("Foundation adapter rejects unlisted writes", func(t *testing.T) {
		server := testnats.Start(t)
		conn, err := natsx.OpenRole(context.Background(), natsx.Config{URL: server.URL(), User: testnats.User, Password: testnats.Password, Replicas: 1}, natsx.RoleEffector)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(conn.Close)
		effects, err := conn.Store(store.KindEffects)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := effects.Create(context.Background(), "tmp.c1", []byte(`{"v":1}`)); !errors.Is(err, store.ErrKeyNotAllowed) {
			t.Fatalf("adapter tmp.c1 error = %v", err)
		}
		if _, err := effects.Create(context.Background(), "defer.c1", []byte(`{"v":1,"count":0,"lock_count":0,"reconcile_count":0,"signals":0,"last_expected_start":null,"reservations":[]}`)); err != nil {
			t.Fatalf("adapter rejected listed defer key: %v", err)
		}
		if _, err := effects.Create(context.Background(), "bridge.c1.1", []byte(`{"v":1}`)); err != nil {
			t.Fatalf("adapter rejected D-4 bridge key: %v", err)
		}
		rate, err := conn.Store(store.KindRate)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rate.Create(context.Background(), "tmp.youtrack.write", []byte(`{}`)); !errors.Is(err, store.ErrKeyNotAllowed) {
			t.Fatalf("adapter rate tmp prefix error = %v", err)
		}
	})

	t.Run("Limiter writes stay inside its two owned prefixes", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, rate, effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "inventory", KeyRequest{Key: "youtrack.write"}))
		if err != nil || result.Grant == nil {
			t.Fatal(err)
		}
		if _, err := l.RecordReconcile(context.Background(), "inventory"); err != nil {
			t.Fatal(err)
		}
		rate.mu.Lock()
		rateKeys := sortedKeys(rate.entries)
		rate.mu.Unlock()
		effects.mu.Lock()
		effectKeys := sortedKeys(effects.entries)
		effects.mu.Unlock()
		if !reflect.DeepEqual(rateKeys, []string{"rl.youtrack.write"}) || !reflect.DeepEqual(effectKeys, []string{"defer.inventory"}) {
			t.Fatalf("limiter writes: rate %v, effects %v", rateKeys, effectKeys)
		}
		ratePolicy := requireKeyPolicy(t, store.KindRate)
		effectsPolicy := requireKeyPolicy(t, store.KindEffects)
		for _, key := range rateKeys {
			if err := ratePolicy.CheckKey(key); err != nil {
				t.Errorf("limiter rate write %q: %v", key, err)
			}
		}
		for _, key := range effectKeys {
			if err := effectsPolicy.CheckKey(key); err != nil {
				t.Errorf("limiter effects write %q: %v", key, err)
			}
		}
	})
}

func requireKeyPolicy(t *testing.T, kind string) store.KeyPolicy {
	t.Helper()
	policy, ok := store.PolicyForKind(kind)
	if !ok {
		t.Fatalf("store kind %q has no key policy", kind)
	}
	return policy
}

func sortedKeys[V any](entries map[string]V) []string {
	keys := make([]string, 0, len(entries))
	for key := range entries {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
