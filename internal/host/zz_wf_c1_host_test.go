package host

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// This file pins the host-startup requirements EFR-2 (F-183: the NATS 2.10
// floor is checked against the connected server's version before any process
// consumer is created) and EFR-22 (F-185: two hosts, invalid enrich settings on
// one) on the production host path: the loader, the real registry facade and
// agent, and the consumer driver contract.

func TestWFEFR2StartupChecksNATSVersion(t *testing.T) {
	t.Run("Old_server_fails_startup_naming_the_version", func(t *testing.T) {
		fixture := newServiceFixture(t, nil)
		fixture.opts.ServerVersion = func() string { return "2.9.25" }
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		err = service.Start(context.Background())
		if err == nil {
			t.Fatal("startup succeeded on a 2.9.25 server")
		}
		var startErr *StartError
		if !errors.As(err, &startErr) {
			t.Fatalf("error = %v, want a start error", err)
		}
		if !strings.Contains(err.Error(), "2.9.25") {
			t.Fatalf("startup error does not name the server version: %v", err)
		}
		for _, event := range fixture.log.snapshot() {
			if strings.HasPrefix(event, "consumer.") {
				t.Fatalf("consumer %q was created before the version gate", event)
			}
		}
		if service.Ready() {
			t.Fatal("the failed host reported ready")
		}
	})

	t.Run("Server_at_the_floor_starts_and_creates_consumers", func(t *testing.T) {
		fixture := newServiceFixture(t, nil)
		fixture.opts.ServerVersion = func() string { return "2.10.0" }
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatalf("startup failed at the 2.10 floor: %v", err)
		}
		defer stopService(t, service)
		found := false
		for _, event := range fixture.log.snapshot() {
			if event == "consumer.ensure.proc-closure" {
				found = true
			}
		}
		if !found {
			t.Fatalf("process consumer was not ensured: %v", fixture.log.snapshot())
		}
	})

	t.Run("Host_without_an_enabled_process_type_skips_the_gate", func(t *testing.T) {
		fixture := newServiceFixture(t, []Type{{Name: "blocked", DefinitionRev: "0123456789abcdef",
			SettingsRevision: "settings-r1", SettingsError: errors.New("settings: rejected"), Handler: noopHandler}})
		fixture.opts.ServerVersion = func() string { return "2.9.25" }
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatalf("a host with only settings-disabled types must start: %v", err)
		}
		defer stopService(t, service)
		for _, event := range fixture.log.snapshot() {
			if strings.HasPrefix(event, "consumer.ensure.") && strings.Contains(event, "proc-blocked") {
				t.Fatalf("settings-disabled type created a consumer: %s", event)
			}
		}
	})
}

// wfc1OpenHostConn opens one host-role connection over the shared embedded
// server. Test mechanics only: the test creates two host connections over one
// embedded server, and the server sizes JetStream storage from the free disk of
// the host running the tests. On a nearly full disk the reserved IF-14 capacity
// table can exceed the free space and the ensure fails with "bucket not found",
// so the connections reserve at most 1 MiB per store instead of the IF-14
// defaults; the behaviour under test does not depend on the capacities.
func wfc1OpenHostConn(t *testing.T, server *testnats.Server) *natsx.Conn {
	t.Helper()
	cfg := natsx.Config{
		URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records",
		Replicas: 1, DuplicateWindow: 10 * time.Minute, Logger: slog.New(slog.DiscardHandler),
	}
	cfg.MaxBytes = map[string]int64{}
	for _, kind := range []string{
		store.KindStream, store.KindData, store.KindRecords, store.KindProc,
		store.KindEffects, store.KindOutbox, store.KindTimers, store.KindLocks,
		store.KindRate, store.KindRegistry, store.KindCatalog, store.KindBlobs,
	} {
		cfg.MaxBytes[kind] = 1 << 20
	}
	conn, err := natsx.OpenRole(context.Background(), cfg, natsx.RoleHost)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	return conn
}

// wfc1ProceduresRoot writes a procedures root whose enrich type is a callable
// module with settings and whose ticketing root has none. With valid=false the
// enrichment settings fail the declared JSON Schema.
func wfc1ProceduresRoot(t *testing.T, valid bool) string {
	t.Helper()
	root := t.TempDir()
	enrich := `kind: process
name: enrich
callable: true
initial: idle
targets: [grafana.render_panel]
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
settings: {file: enrichment.yaml, schema: enrichment.schema.json}
states:
  idle: {}
  working: {}
  done: {terminal: true}
transitions:
  start: '{"state":"working"}'
  result: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'
`
	ticketing := `kind: process
name: ticketing
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
signals:
  - {subject: aegis.ticket, key: 'data.ticket'}
targets: []
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
states:
  idle: {}
  done: {terminal: true}
transitions:
  start: '{"state":"idle"}'
`
	if err := os.MkdirAll(filepath.Join(root, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "settings"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{"processes/enrich.yaml", enrich}, {"processes/ticketing.yaml", ticketing}} {
		if err := os.WriteFile(filepath.Join(root, pair[0]), []byte(pair[1]), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	value := "window: 10\n"
	if !valid {
		value = "window: wrong\n"
	}
	if err := os.WriteFile(filepath.Join(root, "settings", "enrichment.yaml"), []byte(value), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "settings", "enrichment.schema.json"),
		[]byte(`{"type":"object","properties":{"window":{"type":"integer"}},"required":["window"],"additionalProperties":false}`), 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestWFEFR22InvalidEnrichSettingsOnOneHost(t *testing.T) {
	// Keep the type's load free of any domain validator another test registered.
	effectrt.RegisterSettingsValidator("enrich", nil)
	const version = "1.0.0"
	server := testnats.Start(t)
	connA := wfc1OpenHostConn(t, server)
	connB := wfc1OpenHostConn(t, server)
	// The enrich target's effector never runs in this harness; its catalog
	// manifest keeps the declared target known-but-unavailable, so host B's
	// enrich type is admitted instead of blocked as target_unknown.
	catalogSeed, err := connB.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	manifest := registry.Manifest{
		V: 1, Target: "grafana", Version: version, Instance: "grafana-catalog",
		StartedAt: time.Now().UTC(), ReplicasMax: 1, Gates: map[string]string{},
		Ops: map[string]registry.Operation{
			"render_panel": {
				Class:        registry.ClassRead,
				ArgsSchema:   json.RawMessage(`{"type":"object"}`),
				OutputSchema: json.RawMessage(`{"type":"object"}`),
				Outcomes:     []string{"ok", "empty"},
				Errors:       []registry.ErrorDeclaration{},
				Limits: registry.Limits{Concurrency: 4, MaxInFlight: 32,
					AttemptTimeout: registry.NewDuration(20 * time.Second), MaxAttempts: 5,
					Backoff: registry.NewDuration(2 * time.Second), BackoffMax: registry.NewDuration(60 * time.Second),
					DeferMax: 3, RateKeys: []string{}},
			},
		},
	}
	manifestData, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalogSeed.Create(context.Background(), "manifest.grafana", manifestData); err != nil && !errors.Is(err, store.ErrExists) {
		t.Fatal(err)
	}

	loadedA, err := effectrt.LoadDefinitions(wfc1ProceduresRoot(t, false), effectrt.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	loadedB, err := effectrt.LoadDefinitions(wfc1ProceduresRoot(t, true), effectrt.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if reason, disabled := loadedA.Disabled["enrich"]; !disabled || !strings.HasPrefix(reason, "settings:") {
		t.Fatalf("host A must disable enrich over its settings: %q", reason)
	}
	if _, disabled := loadedB.Disabled["enrich"]; disabled {
		t.Fatal("host B must load enrich")
	}

	logsA := &lockedBuffer{}
	logsB := &lockedBuffer{}
	newOptions := func(t *testing.T, conn *natsx.Conn, instance string, loaded *effectrt.LoadResult, logs *lockedBuffer) Options {
		t.Helper()
		definitions := RegistryTypes(loaded)
		for index := range definitions {
			definitions[index].Handler = noopHandler
		}
		halts := effectrt.NewHaltSet()
		facade, err := NewRegistryFacade(conn, registry.Config{
			Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: time.Second,
			Logger: slog.New(slog.NewTextHandler(logs, nil)),
		}, instance, version, time.Now().UTC(), halts, definitions)
		if err != nil {
			t.Fatal(err)
		}
		log := &eventLog{}
		catalog, err := conn.Store(store.KindCatalog)
		if err != nil {
			t.Fatal(err)
		}
		registryStore, err := conn.Store(store.KindRegistry)
		if err != nil {
			t.Fatal(err)
		}
		return Options{
			Instance: instance, Host: config.HostConfig{Enable: []string{"*"}, Drain: time.Second, RegistryLoadGrace: time.Second},
			Registry: facade, Driver: newFakeDriver(log), Publisher: newFakePublisher(), Types: definitions,
			Ingest:    &Consumer{Spec: ConsumerSpec{Subjects: []string{"aegis.in.alertmanager.notification"}}, Handler: noopHandler},
			Bridge:    &fakeComponent{name: "bridge", log: log, failures: make(chan error)},
			Scheduler: &fakeComponent{name: "scheduler", log: log, failures: make(chan error)},
			Sweep:     &fakeComponent{name: "sweep", log: log, failures: make(chan error)},
			Failures:  conn.Failed(), Logger: slog.New(slog.NewTextHandler(logs, nil)), RetryInterval: time.Millisecond,
			Registrations:        RegistrationsOf(loaded),
			RegistrationCatalog:  catalog,
			RegistrationRegistry: registryStore,
			RegistrationVersion:  version,
		}
	}
	optionsA := newOptions(t, connA, "host-a", loadedA, logsA)
	optionsB := newOptions(t, connB, "host-b", loadedB, logsB)

	serviceA, err := NewService(optionsA)
	if err != nil {
		t.Fatal(err)
	}
	if err := serviceA.Start(context.Background()); err != nil {
		t.Fatalf("invalid enrich settings must not stop host A: %v", err)
	}
	defer stopService(t, serviceA)
	serviceB, err := NewService(optionsB)
	if err != nil {
		t.Fatal(err)
	}
	if err := serviceB.Start(context.Background()); err != nil {
		t.Fatalf("host B start: %v", err)
	}
	defer stopService(t, serviceB)

	// The rejection is visible on host A.
	if !strings.Contains(logsA.String(), "process settings rejected") || !strings.Contains(logsA.String(), "enrich") {
		t.Fatalf("host A did not log the settings rejection: %s", logsA.String())
	}
	// Only B creates and starts proc-enrich; A keeps serving ticketing.
	driverA := optionsA.Driver.(*fakeDriver)
	driverB := optionsB.Driver.(*fakeDriver)
	for _, event := range driverA.log.snapshot() {
		if strings.Contains(event, "proc-enrich") {
			t.Fatalf("host A created a proc-enrich consumer: %s", event)
		}
	}
	waitCondition(t, 5*time.Second, func() bool {
		_, ok := driverB.consumer("proc-enrich")
		return ok
	}, "host B did not start the proc-enrich consumer")
	waitCondition(t, 5*time.Second, func() bool {
		_, ok := driverA.consumer("proc-ticketing")
		return ok
	}, "host A did not continue startup with ticketing")

	// No mod.enrich.host-a is published; host B's entry is live.
	registryStore, err := connB.Store(store.KindRegistry)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := registryStore.Get(ctx, "mod.enrich.host-a"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("host A published a mod.enrich entry: %v", err)
	}
	waitCondition(t, 5*time.Second, func() bool {
		_, err := registryStore.Get(ctx, "mod.enrich.host-b")
		return err == nil
	}, "host B did not publish mod.enrich.host-b")

	// enrich resolves available through B — including from host A's resolver.
	facadeA := optionsA.Registry.(*RegistryFacade)
	facadeB := optionsB.Registry.(*RegistryFacade)
	waitCondition(t, 5*time.Second, func() bool {
		return facadeA.RuntimeView().Resolve("enrich").State == registry.Available &&
			facadeB.RuntimeView().Resolve("enrich").State == registry.Available
	}, "enrich did not resolve available through host B")
	resolution := facadeA.RuntimeView().Resolve("enrich")
	if len(resolution.InstanceIDs) != 1 || resolution.InstanceIDs[0] != "host-b" {
		t.Fatalf("enrich instances = %v, want only host-b", resolution.InstanceIDs)
	}
}
