package registry

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

type registryDeleteHookStore struct {
	store.Store
	delete func(context.Context, string, uint64) error
}

func (s *registryDeleteHookStore) Delete(ctx context.Context, key string, revision uint64) error {
	if s.delete == nil {
		return s.Store.Delete(ctx, key, revision)
	}
	return s.delete(ctx, key, revision)
}

func newRegistryDeleteHookAgent(t *testing.T) (*Agent, *memoryStore, *registryDeleteHookStore, *lockedBuffer) {
	t.Helper()
	registryStore := newMemoryStore()
	hooked := &registryDeleteHookStore{Store: registryStore}
	logger, logs := testLogger()
	cfg := testConfig(newTestClock(testStarted))
	cfg.Logger = logger
	agent, err := NewAgent(hooked, newMemoryStore(), cfg)
	requireNoError(t, err)
	return agent, registryStore, hooked, logs
}

func TestREG7RemoveModuleDeleteRaces(t *testing.T) {
	for _, test := range []struct {
		name        string
		replacement bool
	}{
		{name: "Concurrent delete is proven absent"},
		{name: "Newer live replacement remains a conflict", replacement: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			agent, registryStore, hooked, logs := newRegistryDeleteHookAgent(t)
			module := testModule("host-a", "closure", true, false)
			requireNoError(t, agent.RegisterModules(context.Background(), []Module{module}))
			key := "mod.closure.host-a"
			stored, err := registryStore.Get(context.Background(), key)
			requireNoError(t, err)
			hooked.delete = func(ctx context.Context, gotKey string, revision uint64) error {
				if gotKey != key || revision != stored.Revision {
					t.Fatalf("Delete key/revision = %s/%d, want %s/%d", gotKey, revision, key, stored.Revision)
				}
				current, getErr := registryStore.Get(ctx, gotKey)
				requireNoError(t, getErr)
				if test.replacement {
					_, err = registryStore.Update(ctx, gotKey, current.Value, current.Revision)
				} else {
					err = registryStore.Delete(ctx, gotKey, current.Revision)
				}
				requireNoError(t, err)
				return store.ErrRevision
			}
			err = agent.RemoveModule(context.Background(), module.Type, module.Instance)
			if test.replacement {
				if err != store.ErrRevision {
					t.Fatalf("RemoveModule error = %v, want exact ErrRevision", err)
				}
				current, getErr := registryStore.Get(context.Background(), key)
				requireNoError(t, getErr)
				if current.Revision <= stored.Revision {
					t.Fatalf("replacement revision = %d, want newer than %d", current.Revision, stored.Revision)
				}
				if strings.Contains(logs.String(), `"msg":"deregistered"`) {
					t.Fatalf("failed deregistration emitted a success log: %s", logs.String())
				}
			} else {
				requireNoError(t, err)
				if _, getErr := registryStore.Get(context.Background(), key); !errors.Is(getErr, store.ErrNotFound) {
					t.Fatalf("deregistered module read error = %v, want ErrNotFound", getErr)
				}
				if strings.Count(logs.String(), `"msg":"deregistered"`) != 1 {
					t.Fatalf("successful deregistration logs = %s, want exactly one record", logs.String())
				}
			}
			requireNoError(t, agent.Close(context.Background()))
		})
	}
}

func TestREG4CloseDeleteRacesAndErrorJoining(t *testing.T) {
	for _, test := range []struct {
		name        string
		replacement bool
	}{
		{name: "Concurrent delete is proven absent"},
		{name: "Newer live replacement remains a conflict", replacement: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			agent, registryStore, hooked, logs := newRegistryDeleteHookAgent(t)
			manifest := testManifest("youtrack", "eff-close-race", "2.1.0")
			requireNoError(t, agent.RegisterEffector(context.Background(), manifest))
			key := "eff.youtrack.eff-close-race"
			stored, err := registryStore.Get(context.Background(), key)
			requireNoError(t, err)
			hooked.delete = func(ctx context.Context, gotKey string, revision uint64) error {
				if gotKey != key || revision != stored.Revision {
					t.Fatalf("Delete key/revision = %s/%d, want %s/%d", gotKey, revision, key, stored.Revision)
				}
				current, getErr := registryStore.Get(ctx, gotKey)
				requireNoError(t, getErr)
				if test.replacement {
					_, err = registryStore.Update(ctx, gotKey, current.Value, current.Revision)
				} else {
					err = registryStore.Delete(ctx, gotKey, current.Revision)
				}
				requireNoError(t, err)
				return store.ErrRevision
			}
			err = agent.Close(context.Background())
			if test.replacement {
				if !errors.Is(err, store.ErrRevision) || err.Error() != store.ErrRevision.Error() {
					t.Fatalf("Close error = %v, want only ErrRevision", err)
				}
				current, getErr := registryStore.Get(context.Background(), key)
				requireNoError(t, getErr)
				if current.Revision <= stored.Revision {
					t.Fatalf("replacement revision = %d, want newer than %d", current.Revision, stored.Revision)
				}
				if strings.Contains(logs.String(), `"msg":"deregistered"`) {
					t.Fatalf("failed close emitted a success log: %s", logs.String())
				}
				return
			}
			requireNoError(t, err)
			if _, getErr := registryStore.Get(context.Background(), key); !errors.Is(getErr, store.ErrNotFound) {
				t.Fatalf("closed registration read error = %v, want ErrNotFound", getErr)
			}
			if strings.Count(logs.String(), `"msg":"deregistered"`) != 1 {
				t.Fatalf("successful close logs = %s, want exactly one deregistered record", logs.String())
			}
		})
	}

	t.Run("All deletion failures are joined", func(t *testing.T) {
		agent, registryStore, hooked, logs := newRegistryDeleteHookAgent(t)
		modules := []Module{
			testModule("host-a", "first", true, false),
			testModule("host-a", "second", true, false),
		}
		requireNoError(t, agent.RegisterModules(context.Background(), modules))
		firstFailure := errors.New("first close failure")
		secondFailure := errors.New("second close failure")
		deleteCalls := make(map[string]int)
		hooked.delete = func(_ context.Context, key string, _ uint64) error {
			deleteCalls[key]++
			if key == "mod.first.host-a" {
				return firstFailure
			}
			if key == "mod.second.host-a" {
				return secondFailure
			}
			t.Fatalf("unexpected Close delete key %q", key)
			return nil
		}
		err := agent.Close(context.Background())
		if !errors.Is(err, firstFailure) || !errors.Is(err, secondFailure) {
			t.Fatalf("Close error = %v, want both injected failures", err)
		}
		if deleteCalls["mod.first.host-a"] != 1 || deleteCalls["mod.second.host-a"] != 1 || len(deleteCalls) != 2 {
			t.Fatalf("Close delete calls = %+v, want one for each registration", deleteCalls)
		}
		for _, key := range []string{"mod.first.host-a", "mod.second.host-a"} {
			if _, getErr := registryStore.Get(context.Background(), key); getErr != nil {
				t.Fatalf("failed Close removed %s: %v", key, getErr)
			}
		}
		if strings.Contains(logs.String(), `"msg":"deregistered"`) {
			t.Fatalf("failed Close emitted a success log: %s", logs.String())
		}
	})
}

func TestREG4CatalogUpdateByVersion(t *testing.T) {
	t.Run("Old instance during a rolling update", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		newer := testManifest("youtrack", "new-instance", "2.1.0")
		catalogData, _ := json.Marshal(newer)
		_, err := catalogStore.Create(context.Background(), "manifest.youtrack", catalogData)
		requireNoError(t, err)
		logger, logs := testLogger()
		cfg := testConfig(newTestClock(testStarted))
		cfg.Logger = logger
		agent, err := NewAgent(registryStore, catalogStore, cfg)
		requireNoError(t, err)
		older := testManifest("youtrack", "old-instance", "2.0.3")
		requireNoError(t, agent.RegisterEffector(context.Background(), older))
		catalogEntry, err := catalogStore.Get(context.Background(), "manifest.youtrack")
		requireNoError(t, err)
		stored, err := DecodeManifest(catalogEntry.Value)
		requireNoError(t, err)
		if stored.Version != "2.1.0" {
			t.Fatalf("catalog regressed to %s", stored.Version)
		}
		liveEntry, err := registryStore.Get(context.Background(), "eff.youtrack.old-instance")
		requireNoError(t, err)
		live, err := decodeLiveManifest(liveEntry.Value)
		requireNoError(t, err)
		if live.Version != "2.0.3" || live.HeartbeatSeq != 1 {
			t.Fatalf("old instance heartbeat = %+v", live.Manifest)
		}
		assertContains(t, logs.String(), "manifest older than catalog")
		requireNoError(t, agent.Close(context.Background()))
		if _, err := catalogStore.Get(context.Background(), "manifest.youtrack"); err != nil {
			t.Fatalf("effector close deleted catalog: %v", err)
		}
	})

	t.Run("Equal version updates by revision", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		first := testManifest("youtrack", "first-instance", "2.1.0")
		data, _ := json.Marshal(first)
		before, err := catalogStore.Create(context.Background(), "manifest.youtrack", data)
		requireNoError(t, err)
		agent, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		second := testManifest("youtrack", "second-instance", "2.1.0")
		requireNoError(t, agent.RegisterEffector(context.Background(), second))
		entry, err := catalogStore.Get(context.Background(), "manifest.youtrack")
		requireNoError(t, err)
		stored, err := DecodeManifest(entry.Value)
		requireNoError(t, err)
		if entry.Revision <= before || stored.Instance != "second-instance" {
			t.Fatalf("equal version did not update catalog: revision=%d instance=%s", entry.Revision, stored.Instance)
		}
		requireNoError(t, agent.Close(context.Background()))
	})

	t.Run("Concurrent rolling versions never regress catalog", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		olderAgent, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		newerAgent, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for _, registration := range []struct {
			agent    *Agent
			manifest Manifest
		}{
			{olderAgent, testManifest("youtrack", "old-instance", "2.0.3")},
			{newerAgent, testManifest("youtrack", "new-instance", "2.1.0")},
		} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs <- registration.agent.RegisterEffector(context.Background(), registration.manifest)
			}()
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			requireNoError(t, err)
		}
		entry, err := catalogStore.Get(context.Background(), "manifest.youtrack")
		requireNoError(t, err)
		stored, err := DecodeManifest(entry.Value)
		requireNoError(t, err)
		if stored.Version != "2.1.0" {
			t.Fatalf("concurrent catalog version = %s", stored.Version)
		}
		for _, instance := range []string{"old-instance", "new-instance"} {
			if _, err := registryStore.Get(context.Background(), "eff.youtrack."+instance); err != nil {
				t.Fatalf("%s did not heartbeat: %v", instance, err)
			}
		}
		requireNoError(t, olderAgent.Close(context.Background()))
		requireNoError(t, newerAgent.Close(context.Background()))
	})

	t.Run("Semantic version precedence boundaries", func(t *testing.T) {
		for _, test := range []struct {
			left, right string
			want        int
		}{
			{"2.0.3", "2.1.0", -1}, {"2.1.0", "2.1.0+build.7", 0},
			{"2.0.0-alpha", "2.0.0", -1}, {"1.0.0-alpha.10", "1.0.0-alpha.2", 1},
			{"1.0.0-beta", "1.0.0-alpha.11", 1},
		} {
			got, err := CompareVersions(test.left, test.right)
			requireNoError(t, err)
			if got != test.want {
				t.Fatalf("CompareVersions(%s,%s) = %d, want %d", test.left, test.right, got, test.want)
			}
		}
		if _, err := ParseVersion("2.0"); err == nil {
			t.Fatal("non-semantic catalog version accepted")
		}
	})
}

func TestREG5HeartbeatAndLiveness(t *testing.T) {
	t.Run("Effector killed", func(t *testing.T) {
		clock := newTestClock(testStarted)
		view, _, _ := newUnitView(clock)
		manifest := testManifest("youtrack", "only-instance", "2.1.0")
		observeCatalogManifest(view, manifest, testStarted, 1)
		observeManifest(view, manifest, testStarted, 2)
		clock.Advance(29 * time.Second)
		if got := view.Resolve("youtrack.comment"); got.State != Available {
			t.Fatalf("entry died before TTL: %+v", got)
		}
		clock.Advance(time.Second)
		got := view.Resolve("youtrack.comment")
		if got.State != Unavailable || got.LiveInstances != 0 || got.Class != ClassWriteNonidempotent {
			t.Fatalf("expired target resolution = %+v", got)
		}
		if _, known := view.CatalogManifest("youtrack"); !known {
			t.Fatal("expired liveness removed durable manifest")
		}
	})

	t.Run("Entry heartbeat and configuration boundaries", func(t *testing.T) {
		clock := newTestClock(testStarted)
		view, _, _ := newUnitView(clock)
		manifest := testManifest("youtrack", "slow-heartbeat", "2.1.0")
		observeCatalogManifest(view, manifest, testStarted, 1)
		data, err := json.Marshal(LiveManifest{Manifest: manifest, HeartbeatSeq: 1, Heartbeat: 30000})
		requireNoError(t, err)
		view.ObserveRegistry(store.Entry{Key: "eff.youtrack.slow-heartbeat", Value: data, Created: testStarted, Revision: 2, Operation: store.OperationPut})
		clock.Advance(40 * time.Second)
		if got := view.Resolve("youtrack.comment"); got.State != Available {
			t.Fatalf("entry heartbeat did not extend reader TTL: %+v", got)
		}
		clock.Advance(50 * time.Second)
		if got := view.Resolve("youtrack.comment"); got.State != Unavailable {
			t.Fatalf("entry remained live after three heartbeats: %+v", got)
		}
		for _, cfg := range []Config{
			{Heartbeat: time.Second, TTL: 30 * time.Second},
			{Heartbeat: 31 * time.Second, TTL: 93 * time.Second},
			{Heartbeat: 10 * time.Second, TTL: 29 * time.Second},
		} {
			if err := cfg.defaults(); err == nil {
				t.Fatalf("invalid registry config accepted: %+v", cfg)
			}
		}
		boundary := Config{Heartbeat: 2 * time.Second, TTL: 6 * time.Second}
		requireNoError(t, boundary.defaults())
	})

	t.Run("Quiet watch still expires entries", func(t *testing.T) {
		clock := newTestClock(testStarted)
		view, _, _ := newUnitView(clock)
		manifest := testManifest("youtrack", "quiet-instance", "2.1.0")
		observeCatalogManifest(view, manifest, testStarted, 1)
		observeManifest(view, manifest, testStarted, 2)
		clock.Advance(40 * time.Second)
		if !clock.Now().Equal(testStarted.Add(40 * time.Second)) {
			t.Fatalf("server estimate = %s", clock.Now())
		}
		if got := view.Resolve("youtrack.comment"); got.State != Unavailable {
			t.Fatalf("quiet watch resolution = %+v", got)
		}
	})

	t.Run("No heartbeat on the stream", func(t *testing.T) {
		server, conn := openRegistryNATS(t)
		agent, err := NewAgentFromNATS(conn, testConfig(nil))
		requireNoError(t, err)
		manifest := testManifest("youtrack", "heartbeat-instance", "2.1.0")
		requireNoError(t, agent.RegisterEffector(context.Background(), manifest))
		requireNoError(t, agent.Heartbeat(context.Background()))
		requireNoError(t, agent.Heartbeat(context.Background()))
		registryStore, _, err := StoresFromNATS(conn)
		requireNoError(t, err)
		entry, err := registryStore.Get(context.Background(), "eff.youtrack.heartbeat-instance")
		requireNoError(t, err)
		live, err := decodeLiveManifest(entry.Value)
		requireNoError(t, err)
		if live.HeartbeatSeq != 3 || live.Heartbeat != 10000 {
			t.Fatalf("heartbeat entry seq=%d interval=%d", live.HeartbeatSeq, live.Heartbeat)
		}
		view, err := NewViewFromNATS(conn, testConfig(nil))
		requireNoError(t, err)
		requireNoError(t, view.Start(context.Background()))
		if got := view.Resolve("youtrack.comment"); got.State != Available {
			t.Fatalf("watched live target = %+v", got)
		}
		view.Close()
		var info testnats.StreamInfo
		requireNoError(t, server.JS("STREAM.INFO.AEGIS", nil, &info))
		if info.State.Msgs != 0 {
			t.Fatalf("heartbeat published %d stream messages", info.State.Msgs)
		}
		requireNoError(t, agent.Close(context.Background()))
		if _, err := registryStore.Get(context.Background(), "eff.youtrack.heartbeat-instance"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("stopping instance left live key: %v", err)
		}
	})

	t.Run("Heartbeat failure stops and recovery resumes fetching", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		logger, logs := testLogger()
		cfg := testConfig(newTestClock(testStarted))
		cfg.Logger = logger
		agent, err := NewAgent(registryStore, catalogStore, cfg)
		requireNoError(t, err)
		manifest := testManifest("youtrack", "failing-heartbeat", "2.1.0")
		now := testStarted
		agent.now = func() time.Time { return now }
		requireNoError(t, agent.RegisterEffector(context.Background(), manifest))
		registryStore.failUpdate = errors.New("loopback KV failure")
		now = now.Add(31 * time.Second)
		if err := agent.Heartbeat(context.Background()); err == nil {
			t.Fatal("failed heartbeat was not reported")
		}
		if agent.CanFetch() {
			t.Fatal("fetching remained enabled after one TTL without heartbeat")
		}
		assertContains(t, logs.String(), "heartbeat failed")
		registryStore.failUpdate = nil
		requireNoError(t, agent.Heartbeat(context.Background()))
		if !agent.CanFetch() {
			t.Fatal("successful heartbeat did not resume fetching")
		}
		requireNoError(t, agent.Close(context.Background()))
	})

	t.Run("Heartbeat milliseconds cannot overflow into the valid range", func(t *testing.T) {
		clock := newTestClock(testStarted)
		view, _, _ := newUnitView(clock)
		manifest := testManifest("youtrack", "overflow-heartbeat", "2.1.0")
		observeCatalogManifest(view, manifest, testStarted, 1)
		data, err := json.Marshal(LiveManifest{Manifest: manifest, HeartbeatSeq: 1, Heartbeat: 8935141660703074064})
		requireNoError(t, err)
		view.ObserveRegistry(store.Entry{Key: "eff.youtrack.overflow-heartbeat", Value: data, Created: testStarted, Revision: 2, Operation: store.OperationPut})
		if got := view.Resolve("youtrack.comment"); got.State != Unavailable || got.LiveInstances != 0 {
			t.Fatalf("overflowing heartbeat was treated as valid: %+v", got)
		}
	})
}
