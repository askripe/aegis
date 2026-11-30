package host

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestREG8OneRecordPerTransitionWithController checks F-964 on the real
// registry facade and load controller: a type blocked on an unknown target
// yields exactly one ERROR `process blocked` (the controller's, with its
// reason), not a second one from the host; when its target later becomes
// unavailable, exactly one WARN `target unavailable` is written.
func TestREG8OneRecordPerTransitionWithController(t *testing.T) {
	server := testnats.Start(t)
	conn := openIntegrationHost(t, server.URL(), 1)
	effectorConn := openIntegrationHost(t, server.URL(), 1)
	var output lockedBuffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	enrich := testType("enrich")
	enrich.Targets = []string{"grafana.render_panel"}
	halts := effectrt.NewHaltSet()
	facade, err := NewRegistryFacade(conn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: 100 * time.Millisecond, Logger: logger,
	}, "host-a", "2.0.0", time.Now().UTC(), halts, []Type{enrich})
	if err != nil {
		t.Fatal(err)
	}
	log := &eventLog{}
	driver := newFakeDriver(log)
	service, err := NewService(Options{
		Instance: "host-a", Host: config.HostConfig{Enable: []string{"*"}, Drain: time.Second, RegistryLoadGrace: 100 * time.Millisecond},
		Registry: facade, Driver: driver, Publisher: conn.BusV2(), Types: []Type{enrich},
		Ingest: &Consumer{Spec: ConsumerSpec{Subjects: []string{"aegis.in.alertmanager.notification"}}, Handler: noopHandler},
		Bridge: &fakeComponent{name: "bridge", log: log, failures: make(chan error)}, Scheduler: &fakeComponent{name: "scheduler", log: log, failures: make(chan error)},
		Sweep: &fakeComponent{name: "sweep", log: log, failures: make(chan error)}, Failures: conn.Failed(),
		Logger: logger, RetryInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := service.Activate(); err != nil {
		t.Fatal(err)
	}
	defer stopService(t, service)
	waitCondition(t, 5*time.Second, func() bool { return len(logcheck.Find(output.String(), "process blocked")) >= 1 }, "no process blocked record: "+output.String())
	// Several registry updates (one per second) re-evaluate the same view.
	time.Sleep(2500 * time.Millisecond)
	blocked := logcheck.Find(output.String(), "process blocked")
	if len(blocked) != 1 || blocked[0].String("reason") != "target_unknown" {
		t.Fatalf("process blocked records = %v, want exactly the controller's one with its reason", blocked)
	}

	agent, err := registry.NewAgentFromNATS(effectorConn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, Clock: store.NewServerClock(), Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.RegisterEffector(context.Background(), grafanaRenderManifest("eff-g")); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 10*time.Second, func() bool {
		_, ok := driver.consumer("proc-enrich")
		return ok
	}, "the type did not start once its target was available: "+output.String())
	// The controller may already have logged a transient unavailable state
	// while the manifest arrived; only the records after the loss count.
	time.Sleep(1500 * time.Millisecond)
	before := len(logcheck.Find(output.String(), "target unavailable"))
	if err := agent.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 10*time.Second, func() bool { return len(logcheck.Find(output.String(), "target unavailable")) > before }, "no target unavailable record: "+output.String())
	time.Sleep(2500 * time.Millisecond)
	if got := len(logcheck.Find(output.String(), "target unavailable")) - before; got != 1 {
		t.Fatalf("target unavailable records after the loss = %d, want one: %s", got, output.String())
	}
}

func grafanaRenderManifest(instance string) registry.Manifest {
	return registry.Manifest{
		V: 1, Target: "grafana", Version: "2.0.0", Instance: instance, StartedAt: time.Now().UTC(),
		ReplicasMax: 3, Identity: registry.Identity{"kind": "grafana"}, Gates: map[string]string{},
		Ops: map[string]registry.Operation{
			"render_panel": {
				Class:        registry.ClassRead,
				ArgsSchema:   json.RawMessage(`{"type":"object"}`),
				OutputSchema: json.RawMessage(`{"type":"object"}`),
				Outcomes:     []string{"ok"},
				Errors:       []registry.ErrorDeclaration{},
				Limits: registry.Limits{Concurrency: 4, MaxInFlight: 32, AttemptTimeout: registry.NewDuration(20 * time.Second),
					MaxAttempts: 5, Backoff: registry.NewDuration(2 * time.Second), BackoffMax: registry.NewDuration(60 * time.Second),
					DeferMax: 3, RateKeys: []string{}},
			},
		},
	}
}
