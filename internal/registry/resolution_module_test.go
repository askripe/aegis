package registry

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

type blockingReconnectStore struct {
	*memoryStore
	watches int
	unblock chan struct{}
}

func (s *blockingReconnectStore) Watch(ctx context.Context, prefix string) (store.Watch, error) {
	s.watches++
	if s.watches > 1 {
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-s.unblock:
		}
	}
	return s.memoryStore.Watch(ctx, prefix)
}

func TestREG6TargetResolution(t *testing.T) {
	t.Run("Operation not yet shipped", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		manifest := testManifest("youtrack", "eff-a", "1.0.0")
		observeCatalogManifest(view, manifest, testStarted, 1)
		observeManifest(view, manifest, testStarted, 2)
		if got := view.Resolve("youtrack.link_issues"); got.State != Unknown || got.LiveInstances != 0 {
			t.Fatalf("unshipped operation = %+v", got)
		}
	})

	t.Run("Mixed versions", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		a := simpleManifest("youtrack", "eff-a", "create_issue", ClassWriteNonidempotent,
			schema(`{"type":"object","properties":{"project":{"type":"string"}},"required":["project"],"additionalProperties":false}`))
		b := simpleManifest("youtrack", "eff-b", "create_issue", ClassWriteNonidempotent,
			schema(`{"type":"object","properties":{"project":{"type":"string"},"marker":{"type":"string"}},"required":["project"],"additionalProperties":false}`))
		a.Version, b.Version = "2.0.3", "2.1.0"
		observeManifest(view, a, testStarted, 1)
		observeManifest(view, b, testStarted, 2)
		resolution := view.Resolve("youtrack.create_issue")
		if resolution.State != Available || !resolution.Skew || resolution.LiveInstances != 2 {
			t.Fatalf("mixed resolution = %+v", resolution)
		}
		if err := resolution.ValidateArgs(json.RawMessage(`{"marker":"v2:x"}`)); err == nil {
			t.Fatal("call without project was accepted under every live schema")
		}
		requireNoError(t, resolution.ValidateArgs(json.RawMessage(`{"project":"ITI"}`)))
		if err := resolution.ValidateArgs(json.RawMessage(`{"project":"ITI","marker":"v2:x"}`)); err == nil {
			t.Fatal("intersection ignored the older closed schema")
		}
	})

	t.Run("Class reported", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		observeManifest(view, testManifest("youtrack", "eff-a", "2.1.0"), testStarted, 1)
		resolution := view.Resolve("youtrack.comment")
		if resolution.State != Available || resolution.Class != ClassWriteNonidempotent {
			t.Fatalf("class resolution = %+v", resolution)
		}
	})

	t.Run("Most careful class wins during skew", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		args := schema(`{"type":"object"}`)
		for index, class := range []Class{ClassRead, ClassWriteIdempotent, ClassWriteNonidempotent} {
			manifest := simpleManifest("youtrack", "eff-"+string(rune('a'+index)), "mutate", class, args)
			observeManifest(view, manifest, testStarted, uint64(index+1))
		}
		resolution := view.Resolve("youtrack.mutate")
		if resolution.Class != ClassWriteNonidempotent || !resolution.Skew || resolution.LiveInstances != 3 {
			t.Fatalf("class skew = %+v", resolution)
		}
	})

	t.Run("Keyed module target resolved", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		module := testModule("host-a", "aggregate", true, true)
		observeCatalogModule(view, module, testStarted, 1)
		observeModule(view, module, testStarted, 2)
		resolution := view.Resolve("aggregate")
		if resolution.State != Available || !resolution.Keyed {
			t.Fatalf("aggregate resolution = %+v", resolution)
		}
		controller := NewLoadController(view, LoadHooks{})
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "caller", Targets: []string{"aggregate"}}))
		if !controller.Running("caller") || len(controller.Blocked()) != 0 {
			t.Fatalf("keyed module blocked caller: %+v", controller.Blocked())
		}
	})

	t.Run("Operation retry comes from catalog and live manifests", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		manifest := testManifest("youtrack", "eff-a", "2.1.0")
		operation := manifest.Ops["comment"]
		operation.Limits.MaxAttempts = 7
		operation.Limits.Backoff = NewDuration(3 * time.Second)
		operation.Limits.BackoffMax = NewDuration(90 * time.Second)
		manifest.Ops["comment"] = operation
		want := OperationRetry{MaxAttempts: 7, Backoff: 3 * time.Second, BackoffMax: 90 * time.Second}
		observeCatalogManifest(view, manifest, testStarted, 1)
		if resolution := view.Resolve("youtrack.comment"); resolution.State != Unavailable || resolution.Retry != want {
			t.Fatalf("catalog retry resolution = %+v, want %+v", resolution, want)
		}
		observeManifest(view, manifest, testStarted, 2)
		if resolution := view.Resolve("youtrack.comment"); resolution.State != Available || resolution.Retry != want {
			t.Fatalf("live retry resolution = %+v, want %+v", resolution, want)
		}
	})

	t.Run("Core target resolved", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		for _, manifest := range CoreManifests("host-a", "2.1.0", testStarted) {
			observeManifest(view, manifest, testStarted, 1)
		}
		resolution := view.Resolve("store.scan")
		if resolution.State != Available || resolution.Class != ClassRead {
			t.Fatalf("core resolution = %+v", resolution)
		}
	})

	t.Run("Watch resynchronization forgets deleted catalog entries", func(t *testing.T) {
		registryStore := newMemoryStore()
		catalogStore := &blockingReconnectStore{memoryStore: newMemoryStore(), unblock: make(chan struct{})}
		manifest := testManifest("youtrack", "catalog-instance", "2.1.0")
		data, err := json.Marshal(manifest)
		requireNoError(t, err)
		_, err = catalogStore.Create(context.Background(), "manifest.youtrack", data)
		requireNoError(t, err)
		view, err := NewView(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		unblocked := false
		t.Cleanup(func() {
			if !unblocked {
				close(catalogStore.unblock)
			}
			view.Close()
		})
		requireNoError(t, view.Start(context.Background()))
		if got := view.Resolve("youtrack.comment"); got.State != Unavailable {
			t.Fatalf("initial catalog resolution = %+v", got)
		}
		catalogStore.mu.Lock()
		if len(catalogStore.watchers) != 1 {
			catalogStore.mu.Unlock()
			t.Fatalf("catalog watchers = %d, want 1", len(catalogStore.watchers))
		}
		var watcher *memoryWatch
		for _, candidate := range catalogStore.watchers {
			watcher = candidate
		}
		catalogStore.mu.Unlock()
		requireNoError(t, watcher.Stop())
		entry, err := catalogStore.Get(context.Background(), "manifest.youtrack")
		requireNoError(t, err)
		requireNoError(t, catalogStore.Delete(context.Background(), entry.Key, entry.Revision))
		close(catalogStore.unblock)
		unblocked = true
		deadline := time.Now().Add(2 * time.Second)
		for view.Resolve("youtrack.comment").State != Unknown {
			if time.Now().After(deadline) {
				t.Fatalf("forgotten catalog survived watch resynchronization: %+v", view.Resolve("youtrack.comment"))
			}
			time.Sleep(5 * time.Millisecond)
		}
	})

	t.Run("Catalog fallback and sorted live instances", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		manifest := testManifest("youtrack", "catalog-instance", "2.1.0")
		observeCatalogManifest(view, manifest, testStarted, 1)
		unavailable := view.Resolve("youtrack.comment")
		if unavailable.State != Unavailable || unavailable.Class != ClassWriteNonidempotent || unavailable.LiveInstances != 0 {
			t.Fatalf("catalog fallback = %+v", unavailable)
		}
		requireNoError(t, unavailable.ValidateArgs(json.RawMessage(`{"issue":"ITI-1","text":"x"}`)))
		for _, instance := range []string{"eff-c", "eff-a", "eff-b"} {
			observeManifest(view, testManifest("youtrack", instance, "2.1.0"), testStarted, 2)
		}
		available := view.Resolve("youtrack.comment")
		if len(available.InstanceIDs) != 3 || available.InstanceIDs[0] != "eff-a" || available.InstanceIDs[2] != "eff-c" {
			t.Fatalf("live instance ids = %v", available.InstanceIDs)
		}
	})
}

func TestREG7ModuleRegistration(t *testing.T) {
	t.Run("New module on a dedicated host", func(t *testing.T) {
		view, registryStore, catalogStore := newUnitView(newTestClock(testStarted))
		controller := NewLoadController(view, LoadHooks{})
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "caller", Targets: []string{"lost_check"}}))
		if controller.Running("caller") {
			t.Fatal("caller started before module was known")
		}
		agent, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		module := testModule("dedicated-host", "lost_check", true, false)
		requireNoError(t, agent.RegisterModules(context.Background(), []Module{module}))
		liveEntry, err := registryStore.Get(context.Background(), "mod.lost_check.dedicated-host")
		requireNoError(t, err)
		catalogEntry, err := catalogStore.Get(context.Background(), "module.lost_check")
		requireNoError(t, err)
		view.ObserveRegistry(liveEntry)
		view.ObserveCatalog(catalogEntry)
		requireNoError(t, controller.Recheck(context.Background()))
		if got := view.Resolve("lost_check"); got.State != Available || !controller.Running("caller") {
			t.Fatalf("module/caller after first heartbeat = %+v blocked=%+v", got, controller.Blocked())
		}
		requireNoError(t, agent.Close(context.Background()))
	})

	t.Run("Two hosts heartbeat without catalog churn", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		moduleA := testModule("host-a", "closure", true, false)
		moduleB := testModule("host-b", "closure", true, false)
		agentA, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		agentB, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		requireNoError(t, agentA.RegisterModules(context.Background(), []Module{moduleA}))
		requireNoError(t, agentB.RegisterModules(context.Background(), []Module{moduleB}))
		before, err := catalogStore.Get(context.Background(), "module.closure")
		requireNoError(t, err)
		for range 3 {
			requireNoError(t, agentA.Heartbeat(context.Background()))
			requireNoError(t, agentB.Heartbeat(context.Background()))
		}
		after, err := catalogStore.Get(context.Background(), "module.closure")
		requireNoError(t, err)
		if after.Revision != before.Revision {
			t.Fatalf("catalog revision churned from %d to %d", before.Revision, after.Revision)
		}
		requireNoError(t, agentA.Close(context.Background()))
		requireNoError(t, agentB.Close(context.Background()))
	})

	t.Run("Last startup definition revision is the authority", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		first := testModule("host-a", "closure", true, false)
		second := testModule("host-b", "closure", true, true)
		second.DefRev = "0f1e2d3c4b5a6978"
		agentA, _ := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		agentB, _ := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, agentA.RegisterModules(context.Background(), []Module{first}))
		requireNoError(t, agentB.RegisterModules(context.Background(), []Module{second}))
		entry, err := catalogStore.Get(context.Background(), "module.closure")
		requireNoError(t, err)
		var catalog CatalogModule
		requireNoError(t, decodeStrict(entry.Value, &catalog))
		if catalog.DefRev != second.DefRev || !catalog.Keyed {
			t.Fatalf("catalog authority = %+v", catalog)
		}
		var raw map[string]json.RawMessage
		requireNoError(t, json.Unmarshal(entry.Value, &raw))
		if _, present := raw["instance"]; present {
			t.Fatal("module catalog contains instance")
		}
		if _, present := raw["settings_revision"]; present {
			t.Fatal("module catalog contains settings_revision")
		}
		requireNoError(t, agentA.Close(context.Background()))
		requireNoError(t, agentB.Close(context.Background()))
	})

	t.Run("Root process type is visible but not callable", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		root := testModule("host-a", "ticket", false, false)
		observeCatalogModule(view, root, testStarted, 1)
		observeModule(view, root, testStarted, 2)
		if got := view.Resolve("ticket"); got.State != Unknown {
			t.Fatalf("root module resolved as a call target: %+v", got)
		}
	})

	t.Run("Definition revision boundary", func(t *testing.T) {
		// The value itself is computed by the definition loader
		// (internal/effectrt.TestREG7CanonicalDefinitionRevision asserts it);
		// the registry accepts exactly 16 lowercase hexadecimal characters.
		module := testModule("host-a", "optional_schemas", true, false)
		module.ArgsSchema, module.OutputSchema = nil, nil
		requireNoError(t, ValidateModule(module))
		for _, invalid := range []string{"", "6d44e4194c1e02a", "6d44e4194c1e02a80", "6D44E4194C1E02A8", "6d44e4194c1e02ag"} {
			rejected := testModule("host-a", "optional_schemas", true, false)
			rejected.DefRev = invalid
			if err := ValidateModule(rejected); !errors.Is(err, ErrManifestInvalid) {
				t.Fatalf("def_rev %q accepted: %v", invalid, err)
			}
		}
	})
}
