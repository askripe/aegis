package registry

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestREG11RegistryInspection(t *testing.T) {
	t.Run("Operator checks a target", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		manifest := simpleManifest("youtrack", "eff-a", "create_issue", ClassWriteNonidempotent, schema(`{"type":"object"}`))
		manifest.Version = "2.1.0"
		observeManifest(view, manifest, testStarted, 1)
		blocked := map[string]BlockInfo{"enrich": {Type: "enrich", Reason: "target_unknown", Targets: []string{"grafana.render_panel"}}}
		// The binary serves the shared Snapshot through
		// host.RegistryFacade.RegistryHandler (F-275 removed the unused
		// View.Handler); the projection itself is shared.
		body, err := json.Marshal(view.Snapshot(blocked))
		requireNoError(t, err)
		var inspection Inspection
		requireNoError(t, json.Unmarshal(body, &inspection))
		target, present := inspection.Targets["youtrack.create_issue"]
		if !present || target.State != Available || target.LiveInstances != 1 || len(target.InstanceIDs) != 1 || target.InstanceIDs[0] != "eff-a" || len(target.Versions) != 1 || target.Versions[0] != "2.1.0" {
			t.Fatalf("inspection target = %+v", target)
		}
		if inspection.Blocked["enrich"].Reason != "target_unknown" {
			t.Fatalf("inspection blocked types = %+v", inspection.Blocked)
		}
		for _, forbidden := range []string{"aegis-bot", "args_schema", "output_schema", "properties", "identity", "gates"} {
			if strings.Contains(string(body), forbidden) {
				t.Fatalf("inspection exposed %s: %s", forbidden, body)
			}
		}
	})

	t.Run("Skew view", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		a := simpleManifest("youtrack", "eff-a", "create_issue", ClassWriteNonidempotent, schema(`{"type":"object","required":["project"]}`))
		b := simpleManifest("youtrack", "eff-b", "create_issue", ClassWriteIdempotent, schema(`{"type":"object"}`))
		observeManifest(view, a, testStarted, 1)
		observeManifest(view, b, testStarted, 2)
		snapshot := view.Snapshot(nil)
		if target := snapshot.Targets["youtrack.create_issue"]; !target.Skew || target.Class != ClassWriteNonidempotent || target.LiveInstances != 2 {
			t.Fatalf("inspection skew = %+v", target)
		}
	})
}

func TestREG12RegistryOutcomeRecords(t *testing.T) {
	t.Run("Effector lost", func(t *testing.T) {
		clock := newTestClock(testStarted)
		view, _, _ := newUnitView(clock)
		manifest := testManifest("youtrack", "eff-a", "2.1.0")
		observeCatalogManifest(view, manifest, testStarted, 1)
		observeManifest(view, manifest, testStarted, 2)
		logger, logs := testLogger()
		controller := NewLoadController(view, LoadHooks{Logger: logger})
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "ticket", Targets: []string{"youtrack.comment"}}))
		if strings.Count(logs.String(), `"msg":"target available"`) != 1 {
			t.Fatalf("available outcome records = %s", logs.String())
		}
		clock.Advance(30 * time.Second)
		requireNoError(t, controller.Recheck(context.Background()))
		requireNoError(t, controller.Recheck(context.Background()))
		if strings.Count(logs.String(), `"msg":"target unavailable"`) != 1 {
			t.Fatalf("unavailable outcome records = %s", logs.String())
		}
		for _, forbidden := range []string{"args_schema", "properties", "aegis-bot"} {
			if strings.Contains(logs.String(), forbidden) {
				t.Fatalf("outcome record exposed schema/identity %s", forbidden)
			}
		}
	})

	t.Run("Registered and deregistered records are schema free", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		logger, logs := testLogger()
		cfg := testConfig(newTestClock(testStarted))
		cfg.Logger = logger
		agent, err := NewAgent(registryStore, catalogStore, cfg)
		requireNoError(t, err)
		requireNoError(t, agent.RegisterEffector(context.Background(), testManifest("youtrack", "eff-a", "2.1.0")))
		requireNoError(t, agent.Close(context.Background()))
		for _, expected := range []string{`"msg":"registered"`, `"msg":"deregistered"`, `"instance":"eff-a"`, `"target":"youtrack"`, `"version":"2.1.0"`} {
			assertContains(t, logs.String(), expected)
		}
		for _, forbidden := range []string{"args_schema", "properties", "aegis-bot"} {
			if strings.Contains(logs.String(), forbidden) {
				t.Fatalf("registration record exposed %s", forbidden)
			}
		}
		moduleAgent, err := NewAgent(registryStore, catalogStore, cfg)
		requireNoError(t, err)
		requireNoError(t, moduleAgent.RegisterModules(context.Background(), []Module{testModule("host-a", "closure", true, false)}))
		requireNoError(t, moduleAgent.Close(context.Background()))
		assertContains(t, logs.String(), `"type":"closure"`)
		assertContains(t, logs.String(), `"instance":"host-a"`)
	})
}

func TestREG13TimeBase(t *testing.T) {
	t.Run("Skewed host clock", func(t *testing.T) {
		localWall := testStarted.Add(90 * time.Second)
		clock := newTestClock(localWall)
		view, _, _ := newUnitView(clock)
		manifest := testManifest("youtrack", "eff-a", "2.1.0")
		manifest.StartedAt = testStarted.Add(90 * time.Second)
		observeCatalogManifest(view, manifest, testStarted, 1)
		observeManifest(view, manifest, testStarted, 2)
		clock.Advance(20 * time.Second)
		if !clock.Now().Equal(testStarted.Add(20 * time.Second)) {
			t.Fatalf("server estimate followed host wall clock: %s", clock.Now())
		}
		if got := view.Resolve("youtrack.comment"); got.State != Available {
			t.Fatalf("20-second-old entry rejected by skewed host: %+v", got)
		}
		clock.Advance(10 * time.Second)
		if got := view.Resolve("youtrack.comment"); got.State != Unavailable {
			t.Fatalf("TTL boundary did not use server time: %+v", got)
		}
	})
}
