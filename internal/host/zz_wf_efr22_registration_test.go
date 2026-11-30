package host

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// This file drives EFR-22 "rejected by a registration (EFC-15) SHALL disable
// that type on that host" (F-568) through the production loader, the
// production registry facade and host.BuildRuntime over a loopback NATS: a
// type whose registration builder fails at load, and a type whose written
// registration a live effector of the current version reports rejected, are
// both disabled like a settings rejection — no consumer, no mod.<type> entry,
// dependents blocked target_disabled, startup continues.

const efr22RegVersion = "1.0.0"

// efr22RegProcedures writes a procedures root with a callable type <lookup>
// that declares settings and one metrics registration and calls the host core
// target store.get, a root type
// <lookup>_caller declaring <lookup> as its static target, and an independent
// root type ticketing.
func efr22RegProcedures(t *testing.T, lookup string) string {
	t.Helper()
	root := t.TempDir()
	writeFileT(t, root, "processes/"+lookup+".yaml", `kind: process
name: `+lookup+`
callable: true
initial: idle
targets: [store.get]
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
settings: {file: lookup.yaml, schema: lookup.schema.json}
registrations:
  - target: metrics
    entries: '`+efr22RegEntries(lookup)+`'
states:
  idle: {}
  working: {}
  done: {terminal: true}
transitions:
  start: '{"state":"working"}'
  result: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'
`)
	writeFileT(t, root, "processes/"+lookup+"_caller.yaml", `kind: process
name: `+lookup+`_caller
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
targets: [`+lookup+`]
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
states:
  idle: {}
  done: {terminal: true}
transitions:
  start: '{"state":"idle"}'
`)
	writeFileT(t, root, "processes/ticketing.yaml", `kind: process
name: ticketing
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
targets: []
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
states:
  idle: {}
  done: {terminal: true}
transitions:
  start: '{"state":"idle"}'
`)
	writeFileT(t, root, "settings/lookup.yaml", "window: 10\n")
	writeFileT(t, root, "settings/lookup.schema.json", `{"type":"object","required":["window"],"properties":{"window":{"type":"integer"}},"additionalProperties":false}`)
	return root
}

// efr22RegHost is one host assembled like cmd/aegis does: the facade gets
// host.RegistryTypes, the service gets host.BuildRuntime's types.
type efr22RegHost struct {
	loaded   *effectrt.LoadResult
	runtime  *RuntimeSet
	options  Options
	facade   *RegistryFacade
	driver   *fakeDriver
	registry store.Store
	catalog  store.Store
	logs     *lockedBuffer
}

func newEFR22RegHost(t *testing.T, conn *natsx.Conn, root string) *efr22RegHost {
	t.Helper()
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	halts := effectrt.NewHaltSet()
	facade, err := NewRegistryFacade(conn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: time.Second, Logger: logger,
	}, "host-a", efr22RegVersion, time.Now().UTC(), halts, RegistryTypes(loaded))
	if err != nil {
		t.Fatal(err)
	}
	proc, err := conn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	registryStore, err := conn.Store(store.KindRegistry)
	if err != nil {
		t.Fatal(err)
	}
	runtimeSet, err := BuildRuntime(loaded, RuntimeEnvironment{
		ProceduresDir: root, Proc: proc, Data: conn.Data(), Catalog: catalog, Bus: conn.BusV2(),
		Scheduler: SchedulerFuncs{
			ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
			CancelFunc: func(context.Context, string) error { return nil },
		},
		Registry: facade.RuntimeView(), Halts: halts, Logger: logger, Instance: "host-a",
	})
	if err != nil {
		t.Fatalf("BuildRuntime: %v", err)
	}
	log := &eventLog{}
	driver := newFakeDriver(log)
	options := Options{
		Instance: "host-a", Host: config.HostConfig{Enable: []string{"*"}, Drain: time.Second, RegistryLoadGrace: time.Second},
		Registry: facade, Driver: driver, Publisher: newFakePublisher(), Types: runtimeSet.Types,
		Ingest:    &Consumer{Spec: ConsumerSpec{Subjects: []string{"aegis.in.alertmanager.notification"}}, Handler: noopHandler},
		Bridge:    &fakeComponent{name: "bridge", log: log, failures: make(chan error)},
		Scheduler: &fakeComponent{name: "scheduler", log: log, failures: make(chan error)},
		Sweep:     &fakeComponent{name: "sweep", log: log, failures: make(chan error)},
		Failures:  conn.Failed(), Logger: logger, RetryInterval: time.Millisecond,
		Registrations:        RegistrationsOf(loaded),
		RegistrationCatalog:  catalog,
		RegistrationRegistry: registryStore,
		RegistrationVersion:  efr22RegVersion,
	}
	return &efr22RegHost{
		loaded: loaded, runtime: runtimeSet, options: options, facade: facade, driver: driver,
		registry: registryStore, catalog: catalog, logs: logs,
	}
}

func (h *efr22RegHost) start(t *testing.T) *Service {
	t.Helper()
	service, err := NewService(h.options)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Start(context.Background()); err != nil {
		t.Fatalf("host start: %v", err)
	}
	if err := service.Activate(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopService(t, service) })
	return service
}

// ensured reports whether the host created the named durable consumer.
func (h *efr22RegHost) ensured(name string) bool {
	for _, spec := range h.driver.ensuredSpecs() {
		if spec.Name == name {
			return true
		}
	}
	return false
}

func (h *efr22RegHost) modEntry(t *testing.T, processType string) bool {
	t.Helper()
	_, err := h.registry.Get(context.Background(), "mod."+processType+".host-a")
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	return err == nil
}

func (h *efr22RegHost) blocked(t *testing.T, processType string) registry.BlockInfo {
	t.Helper()
	inspection, ok := h.facade.View().Snapshot.(registry.Inspection)
	if !ok {
		t.Fatalf("registry snapshot is %T", h.facade.View().Snapshot)
	}
	return inspection.Blocked[processType]
}

// efr22RegEffector registers a live metrics effector instance of the host's
// version whose heartbeat carries the given EFC-15 report for processType.
// The returned function stops the instance and deletes its registry key.
func efr22RegEffector(t *testing.T, conn *natsx.Conn, instance, processType string, status registry.RegistrationStatus) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	agent, err := registry.NewAgentFromNATS(conn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, Clock: store.NewServerClock(), Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	manifest := registry.Manifest{
		V: 1, Target: "metrics", Version: efr22RegVersion, Instance: instance,
		StartedAt: time.Now().UTC(), ReplicasMax: 3, Gates: map[string]string{},
		Ops: map[string]registry.Operation{
			"query": {
				Class:        registry.ClassRead,
				ArgsSchema:   json.RawMessage(`{"type":"object"}`),
				OutputSchema: json.RawMessage(`{"type":"object"}`),
				Outcomes:     []string{"ok", "empty"},
				Errors:       []registry.ErrorDeclaration{},
				Limits: registry.Limits{Concurrency: 4, MaxInFlight: 32, AttemptTimeout: registry.NewDuration(20 * time.Second),
					MaxAttempts: 5, Backoff: registry.NewDuration(2 * time.Second), BackoffMax: registry.NewDuration(60 * time.Second),
					DeferMax: 3, RateKeys: []string{}},
			},
		},
	}
	if err := agent.RegisterEffector(ctx, manifest); err != nil {
		cancel()
		t.Fatal(err)
	}
	agent.SetRegistrations("metrics", instance, map[string]registry.RegistrationStatus{processType: status})
	if err := agent.Heartbeat(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			cleanupCtx, done := context.WithTimeout(context.Background(), time.Second)
			defer done()
			_ = agent.Close(cleanupCtx)
		})
	}
	t.Cleanup(stop)
	return stop
}

func TestWFEFR22RegistrationRejectionDisablesType(t *testing.T) {
	t.Run("registration entries failure disables the type like a settings rejection", func(t *testing.T) {
		server := testnats.Start(t)
		conn := openIntegrationHost(t, server.URL(), 1)
		h := newEFR22RegHost(t, conn, efr22RegProcedures(t, "regfail"))
		if reason := h.loaded.Disabled["regfail"]; !strings.HasPrefix(reason, "registrations:") {
			t.Fatalf("the loader must disable regfail with a registrations: reason, got %q", reason)
		}
		// Both projections the binary builds treat it as a settings rejection.
		for _, projection := range RegistryTypes(h.loaded) {
			if projection.Name == "regfail" && projection.SettingsError == nil {
				t.Fatal("RegistryTypes must mark the registration rejection as a settings rejection")
			}
		}
		if _, ok := h.runtime.Consumers["regfail"]; ok {
			t.Fatal("BuildRuntime must build no engine for a registration-rejected type")
		}
		h.start(t)

		// The host logs the rejection and continues startup with ticketing.
		if !strings.Contains(h.logs.String(), `msg="process settings rejected" type=regfail`) {
			t.Fatalf("no process settings rejected record for regfail: %s", h.logs.String())
		}
		waitCondition(t, 5*time.Second, func() bool {
			_, ok := h.driver.consumer("proc-ticketing")
			return ok
		}, "ticketing did not start")
		// No consumer, no mod entry and no hand-over for the disabled type.
		if h.ensured("proc-regfail") {
			t.Fatal("a registration-rejected type must create no consumer")
		}
		if _, ok := h.driver.consumer("proc-regfail"); ok {
			t.Fatal("a registration-rejected type must not fetch")
		}
		if h.modEntry(t, "regfail") {
			t.Fatal("a registration-rejected type must publish no mod.regfail entry")
		}
		if _, err := h.catalog.Get(context.Background(), "reg.metrics.regfail"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("a registration-rejected type must write no reg.metrics.regfail: %v", err)
		}
		// The dependent is blocked target_disabled, visible in the registry.
		if _, ok := h.driver.consumer("proc-regfail_caller"); ok {
			t.Fatal("the dependent of a registration-rejected type must not fetch")
		}
		if admission := h.facade.Admission("regfail_caller"); !strings.Contains(strings.Join(admission.UnknownTargets, ","), "target_disabled:regfail") {
			t.Fatalf("dependent admission = %#v, want target_disabled:regfail", admission)
		}
		if block := h.blocked(t, "regfail_caller"); block.Reason != "target_disabled" || len(block.Targets) != 1 || block.Targets[0] != "regfail" {
			t.Fatalf("dependent block = %#v, want target_disabled on regfail", block)
		}
		if block := h.blocked(t, "regfail"); block.Reason != "settings_rejected" {
			t.Fatalf("regfail block = %#v, want settings_rejected", block)
		}
	})

	t.Run("effector rejection before acceptance publishes no mod entry and creates no consumer", func(t *testing.T) {
		server := testnats.Start(t)
		conn := openIntegrationHost(t, server.URL(), 1)
		h := newEFR22RegHost(t, conn, efr22RegProcedures(t, "regrej"))
		if reason, disabled := h.loaded.Disabled["regrej"]; disabled {
			t.Fatalf("regrej must load: %s", reason)
		}
		efr22RegEffector(t, conn, "metrics-1", "regrej", registry.RegistrationStatus{
			SettingsRevision: h.loaded.Definitions["regrej"].SettingsRevision, Status: "rejected", Path: "entries.p1.q1.template",
		})
		h.start(t)
		// The hand-over was written, the deciding report rejected it.
		if _, err := h.catalog.Get(context.Background(), "reg.metrics.regrej"); err != nil {
			t.Fatalf("reg.metrics.regrej absent: %v", err)
		}
		waitCondition(t, 10*time.Second, func() bool {
			return h.blocked(t, "regrej").Reason == "settings_rejected"
		}, "the rejected type is not reported settings_rejected")
		if !strings.Contains(h.logs.String(), `msg="process settings rejected" type=regrej path=entries.p1.q1.template`) {
			t.Fatalf("no process settings rejected record naming the path: %s", h.logs.String())
		}
		if h.ensured("proc-regrej") {
			t.Fatal("a registration-rejected type must create no consumer")
		}
		if _, ok := h.driver.consumer("proc-regrej"); ok {
			t.Fatal("a registration-rejected type must not fetch")
		}
		if h.modEntry(t, "regrej") {
			t.Fatal("a registration-rejected type must publish no mod.regrej entry")
		}
		waitCondition(t, 5*time.Second, func() bool {
			block := h.blocked(t, "regrej_caller")
			return block.Reason == "target_disabled" && len(block.Targets) == 1 && block.Targets[0] == "regrej"
		}, "the dependent is not blocked target_disabled")
		if admission := h.facade.Admission("regrej_caller"); !strings.Contains(strings.Join(admission.UnknownTargets, ","), "target_disabled:regrej") {
			t.Fatalf("dependent admission = %#v, want target_disabled:regrej", admission)
		}
		if _, ok := h.driver.consumer("proc-regrej_caller"); ok {
			t.Fatal("the dependent of a registration-rejected type must not fetch")
		}
		waitCondition(t, 5*time.Second, func() bool {
			_, ok := h.driver.consumer("proc-ticketing")
			return ok
		}, "ticketing did not start")
		// The disablement holds: later registry rounds do not register it.
		time.Sleep(2500 * time.Millisecond)
		if h.ensured("proc-regrej") || h.modEntry(t, "regrej") {
			t.Fatal("the rejected type was activated later")
		}
		if count := strings.Count(h.logs.String(), `msg="process settings rejected" type=regrej`); count != 1 {
			t.Fatalf("process settings rejected logged %d times, want once", count)
		}
	})

	t.Run("pending gate publishes no mod entry and creates no consumer until accepted", func(t *testing.T) {
		server := testnats.Start(t)
		conn := openIntegrationHost(t, server.URL(), 1)
		h := newEFR22RegHost(t, conn, efr22RegProcedures(t, "regpend"))
		service := h.start(t)
		time.Sleep(1500 * time.Millisecond)
		if h.ensured("proc-regpend") || h.modEntry(t, "regpend") {
			t.Fatal("a type whose registration is not accepted yet must have no consumer and no mod entry")
		}
		if !service.Ready() {
			t.Fatal("a pending registration must not break readiness")
		}
		efr22RegEffector(t, conn, "metrics-1", "regpend", registry.RegistrationStatus{
			SettingsRevision: h.loaded.Definitions["regpend"].SettingsRevision, Status: "accepted",
		})
		waitCondition(t, 10*time.Second, func() bool {
			_, ok := h.driver.consumer("proc-regpend")
			return ok
		}, "the accepted type did not start fetching")
		if !h.ensured("proc-regpend") || !h.modEntry(t, "regpend") {
			t.Fatal("the accepted type must have its consumer and mod.regpend entry")
		}
		// With its target registered the dependent starts as well (REG-8).
		waitCondition(t, 10*time.Second, func() bool {
			_, ok := h.driver.consumer("proc-regpend_caller")
			return ok
		}, "the dependent did not start once its target was accepted")
	})

	t.Run("rejection after acceptance stops the type, removes its mod entry and blocks dependents", func(t *testing.T) {
		server := testnats.Start(t)
		conn := openIntegrationHost(t, server.URL(), 1)
		h := newEFR22RegHost(t, conn, efr22RegProcedures(t, "reglate"))
		revision := h.loaded.Definitions["reglate"].SettingsRevision
		efr22RegEffector(t, conn, "metrics-1", "reglate", registry.RegistrationStatus{SettingsRevision: revision, Status: "accepted"})
		h.start(t)
		var typeConsumer, callerConsumer startedConsumer
		waitCondition(t, 10*time.Second, func() bool {
			var ok1, ok2 bool
			typeConsumer, ok1 = h.driver.consumer("proc-reglate")
			callerConsumer, ok2 = h.driver.consumer("proc-reglate_caller")
			return ok1 && ok2
		}, "the accepted type and its dependent did not start")
		if !h.modEntry(t, "reglate") {
			t.Fatal("the accepted type must publish mod.reglate.host-a")
		}
		// A second live instance of the current version rejects the entry.
		efr22RegEffector(t, conn, "metrics-2", "reglate", registry.RegistrationStatus{
			SettingsRevision: revision, Status: "rejected", Path: "entries.p1.q1.template",
		})
		waitCondition(t, 10*time.Second, func() bool {
			return typeConsumer.ctx.Err() != nil && callerConsumer.ctx.Err() != nil
		}, "the rejection did not stop the type and its dependent")
		waitCondition(t, 5*time.Second, func() bool { return !h.modEntry(t, "reglate") },
			"the rejection did not remove mod.reglate.host-a")
		if block := h.blocked(t, "reglate"); block.Reason != "settings_rejected" {
			t.Fatalf("reglate block = %#v, want settings_rejected", block)
		}
		if block := h.blocked(t, "reglate_caller"); block.Reason != "target_disabled" {
			t.Fatalf("dependent block = %#v, want target_disabled", block)
		}
		// Heartbeats do not bring the entry back, and nothing restarts.
		time.Sleep(4500 * time.Millisecond)
		if h.modEntry(t, "reglate") {
			t.Fatal("a heartbeat re-published mod.reglate.host-a after the rejection")
		}
		for _, name := range []string{"proc-reglate", "proc-reglate_caller"} {
			if count := h.driver.startCount(name); count != 1 {
				t.Fatalf("%s started %d times, want once", name, count)
			}
		}
		if !strings.Contains(h.logs.String(), `msg=deregistered instance=host-a type=reglate`) {
			t.Fatalf("no deregistered record for the removed entry: %s", h.logs.String())
		}
	})

	t.Run("halt stops a running gated type whose gate fell back to pending", func(t *testing.T) {
		server := testnats.Start(t)
		conn := openIntegrationHost(t, server.URL(), 1)
		h := newEFR22RegHost(t, conn, efr22RegProcedures(t, "reghalt"))
		revision := h.loaded.Definitions["reghalt"].SettingsRevision
		stopEffector := efr22RegEffector(t, conn, "metrics-1", "reghalt", registry.RegistrationStatus{SettingsRevision: revision, Status: "accepted"})
		service := h.start(t)
		var typeConsumer startedConsumer
		waitCondition(t, 10*time.Second, func() bool {
			var ok bool
			typeConsumer, ok = h.driver.consumer("proc-reghalt")
			return ok
		}, "the accepted type did not start")
		// The only reporting effector stops: the EFC-15 decision is pending
		// again while the type keeps its consumer.
		stopEffector()
		waitCondition(t, 10*time.Second, func() bool {
			entries, err := store.List(context.Background(), h.registry, "eff.metrics.")
			return err == nil && len(entries) == 0
		}, "the effector key was not deleted")
		time.Sleep(1500 * time.Millisecond)
		if typeConsumer.ctx.Err() != nil {
			t.Fatal("a pending gate alone must not stop an activated type")
		}
		// EFR-29: the type is halted; the host must stop fetching it.
		if _, err := h.catalog.Create(context.Background(), "halt.reghalt",
			[]byte(`{"failures":3,"halted":true,"last_op":"grp:test"}`)); err != nil {
			t.Fatal(err)
		}
		waitCondition(t, 10*time.Second, func() bool { return typeConsumer.ctx.Err() != nil },
			"a halted type with a pending gate kept fetching")
		if !service.Ready() {
			t.Fatal("a halt must not break readiness")
		}
		if count := h.driver.startCount("proc-reghalt"); count != 1 {
			t.Fatalf("proc-reghalt started %d times, want once", count)
		}
	})
}

// efr22RegEntries is the EFC-15 entries expression of the registration type:
// one entry p1.q1, or for regfail an expression whose evaluation fails
// (integer division by zero), which disables the type at load.
func efr22RegEntries(lookup string) string {
	if lookup == "regfail" {
		return `{"p1.q1": {"template": "up", "n": settings.window / 0}}`
	}
	return `{"p1.q1": {"template": "up"}}`
}
