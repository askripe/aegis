package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/grafanalib"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// This file drives the host side of EFC-15 over a loopback NATS with the
// production pieces: the loader with grafanalib's enrich checks and the
// shipped CEL registration entries, the production registry facade, the production
// registration writer and manager, and the production template registry of
// the metrics effector.

const efc15Version = "1.0.0"

// efc15RegistrationsMember returns the registrations member of the shipped
// enrich definition verbatim: the generated CEL entries expressions over
// settings and imports (owner answer E-50, F-1009).
func efc15RegistrationsMember(t *testing.T) string {
	t.Helper()
	shipped := readShipped(t, "../../procedures/processes/enrich.yaml")
	start := strings.Index(shipped, "\nregistrations:\n")
	end := strings.Index(shipped, "\nlifetime: open\n")
	if start < 0 || end < start {
		t.Fatal("the shipped enrich definition has no registrations member")
	}
	return shipped[start+1 : end+1]
}

// efc15Procedures writes a procedures root whose enrich process declares the
// shipped registrations member over the (shipped-based) settings.
func efc15Procedures(t *testing.T, settings string) string {
	t.Helper()
	root := t.TempDir()
	enrich := `kind: process
name: enrich
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
signals:
  - {subject: aegis.ticket, key: 'data.ticket'}
targets: []
import: [grafana]
settings: {file: enrichment.yaml, schema: enrichment.schema.json}
` + efc15RegistrationsMember(t) + `states:
  idle: {}
  done: {terminal: true}
transitions:
  start: '{"state":"idle"}'
max_lifetime: 1h
max_slots: 8
`
	writeFileT(t, root, "processes/enrich.yaml", enrich)
	ticketing := `kind: process
name: ticketing
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
targets: []
settings: {file: ticketing.yaml, schema: ticketing.schema.json}
states:
  idle: {}
  done: {terminal: true}
transitions:
  start: '{"state":"idle"}'
max_lifetime: 1h
max_slots: 8
`
	writeFileT(t, root, "processes/ticketing.yaml", ticketing)
	writeFileT(t, root, "settings/enrichment.yaml", settings)
	writeFileT(t, root, "variables/grafana.yaml", readShipped(t, "../../procedures/variables/grafana.yaml"))
	writeFileT(t, root, "settings/enrichment.schema.json", readShipped(t, "../../procedures/settings/enrichment.schema.json"))
	writeFileT(t, root, "settings/ticketing.yaml", "window: 10\n")
	writeFileT(t, root, "settings/ticketing.schema.json", `{"type":"object","required":["window"],"properties":{"window":{"type":"integer"}},"additionalProperties":false}`)
	return root
}

func writeFileT(t *testing.T, root, relative, content string) {
	t.Helper()
	path := filepath.Join(root, relative)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func readShipped(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// efc15TemplateValidator replicates the production entry validator of the
// Grafana-family effectors (cmd/aegis templateRegistrationValidator): the
// production template registry decides.
func efc15TemplateValidator(templates *primitive.TemplateRegistry) effector.EntryValidator {
	return func(fullID string, raw json.RawMessage) (string, error) {
		local := fullID
		if _, after, ok := strings.Cut(fullID, "."); ok {
			local = after
		}
		path := "entries." + local + ".template"
		var entry struct {
			ID         string `json:"id"`
			Kind       string `json:"kind"`
			Datasource string `json:"datasource"`
			Template   string `json:"template"`
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&entry); err != nil {
			return path, err
		}
		if entry.ID != "" && entry.ID != fullID {
			return path, errMismatchedTemplateID
		}
		return path, templates.Register(primitive.Template{
			ID: fullID, Kind: entry.Kind, Datasource: entry.Datasource, Text: entry.Template,
		})
	}
}

var errMismatchedTemplateID = &staticError{"template id does not match registration key"}

type staticError struct{ message string }

func (e *staticError) Error() string { return e.message }

// startEFC15Metrics brings up the effector side: the manifest, the production
// template registry, the registration manager watching reg.metrics.*, and the
// registry agent whose heartbeat carries the registration reports.
func startEFC15Metrics(t *testing.T, conn *natsx.Conn, aliases map[string]string, logger *slog.Logger) (*effector.RegistrationManager, *primitive.TemplateRegistry, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	templates := primitive.NewTemplateRegistry(aliases)
	manager := effector.NewRegistrationManager("metrics", catalog, efc15TemplateValidator(templates))
	manager.Log = logger
	agent, err := registry.NewAgentFromNATS(conn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, Clock: store.NewServerClock(), Logger: logger,
	})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	manager.Report = func(reportCtx context.Context, _ string, _ effector.RegistrationStatus) {
		statuses := manager.Statuses()
		converted := make(map[string]registry.RegistrationStatus, len(statuses))
		for processType, status := range statuses {
			converted[processType] = registry.RegistrationStatus{
				SettingsRevision: status.SettingsRevision, Status: status.Status, Path: status.Path,
			}
		}
		agent.SetRegistrations("metrics", "metrics-1", converted)
		_ = agent.Heartbeat(reportCtx)
	}
	if err := manager.Start(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	manifest := registry.Manifest{
		V: 1, Target: "metrics", Version: efc15Version, Instance: "metrics-1",
		StartedAt: time.Now().UTC(), ReplicasMax: 3, Gates: map[string]string{},
		Ops: map[string]registry.Operation{
			"query": {
				Class:        registry.ClassRead,
				ArgsSchema:   json.RawMessage(`{"type":"object"}`),
				OutputSchema: json.RawMessage(`{"type":"object"}`),
				Outcomes:     []string{"ok", "empty"},
				Errors:       []registry.ErrorDeclaration{},
				Limits:       registry.Limits{Concurrency: 4, MaxInFlight: 32, AttemptTimeout: registry.NewDuration(20 * time.Second), MaxAttempts: 5, Backoff: registry.NewDuration(2 * time.Second), BackoffMax: registry.NewDuration(60 * time.Second), DeferMax: 3, RateKeys: []string{}},
			},
		},
	}
	if err := agent.RegisterEffector(ctx, manifest); err != nil {
		cancel()
		if unwrapped := errors.Unwrap(err); unwrapped != nil {
			t.Fatalf("register effector: %v: %v", err, unwrapped)
		}
		t.Fatal(err)
	}
	return manager, templates, func() {
		cancel()
		manager.Stop()
		cleanupCtx, done := context.WithTimeout(context.Background(), time.Second)
		defer done()
		_ = agent.Close(cleanupCtx)
	}
}

func TestWFEFC15StartupRegistrationGate(t *testing.T) {
	shipped := readShipped(t, "../../procedures/settings/enrichment.yaml")
	// efc15Harness loads the definitions through the production path and
	// assembles the host service exactly like the composition root does.
	newHarness := func(t *testing.T, settings string, logs *lockedBuffer) (Options, *effectrt.LoadResult, *natsx.Conn) {
		server := testnats.Start(t)
		conn := openIntegrationHost(t, server.URL(), 1)
		opts := grafanalib.LoadOptions{
			Datasources:    map[string]string{"vm": "vm-uid-1"},
			GrafanaBaseURL: "https://grafana.example",
		}
		effectrt.RegisterSettingsValidator("enrich", effectrt.DomainSettingsValidator(grafanalib.EnrichSettingsValidator(opts)))
		loaded, err := effectrt.LoadDefinitions(efc15Procedures(t, settings), effectrt.LoadOptions{})
		if err != nil {
			t.Fatalf("LoadDefinitions: %v", err)
		}
		logger := slog.New(slog.NewTextHandler(logs, nil))
		definitions := RegistryTypes(loaded)
		for index := range definitions {
			// No event is delivered in this harness; the handler only has to
			// exist for the consumer contract.
			definitions[index].Handler = noopHandler
		}
		halts := effectrt.NewHaltSet()
		facade, err := NewRegistryFacade(conn, registry.Config{
			Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: time.Second, Logger: logger,
		}, "host-a", efc15Version, time.Now().UTC(), halts, definitions)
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
		options := Options{
			Instance: "host-a", Host: config.HostConfig{Enable: []string{"*"}, Drain: time.Second, RegistryLoadGrace: time.Second},
			Registry: facade, Driver: newFakeDriver(log), Publisher: conn.BusV2(), Types: definitions,
			Ingest:    &Consumer{Spec: ConsumerSpec{Subjects: []string{"aegis.in.alertmanager.notification"}}, Handler: noopHandler},
			Bridge:    &fakeComponent{name: "bridge", log: log, failures: make(chan error)},
			Scheduler: &fakeComponent{name: "scheduler", log: log, failures: make(chan error)},
			Sweep:     &fakeComponent{name: "sweep", log: log, failures: make(chan error)},
			Failures:  conn.Failed(), Logger: logger, RetryInterval: time.Millisecond,
			Registrations:        RegistrationsOf(loaded),
			RegistrationCatalog:  catalog,
			RegistrationRegistry: registryStore,
			RegistrationVersion:  efc15Version,
		}
		return options, loaded, conn
	}

	t.Run("accepted hand-over starts the consumer after the report", func(t *testing.T) {
		logs := &lockedBuffer{}
		options, loaded, conn := newHarness(t, shipped, logs)
		if reason, disabled := loaded.Disabled["enrich"]; disabled {
			t.Fatalf("enrich disabled at load: %s", reason)
		}
		_, templates, stopMetrics := startEFC15Metrics(t, conn, map[string]string{"vm": "vm-uid-1"}, slog.New(slog.DiscardHandler))
		defer stopMetrics()
		service, err := NewService(options)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatalf("host start: %v", err)
		}
		defer stopService(t, service)
		// The host wrote reg.metrics.enrich through the production CAS writer.
		entry, err := options.RegistrationCatalog.Get(context.Background(), "reg.metrics.enrich")
		if err != nil {
			t.Fatalf("reg.metrics.enrich absent: %v", err)
		}
		var record effector.RegistrationRecord
		if err := json.Unmarshal(entry.Value, &record); err != nil {
			t.Fatal(err)
		}
		if record.Type != "enrich" || record.SettingsRevision != loaded.Definitions["enrich"].SettingsRevision {
			t.Fatalf("record %#v", record)
		}
		if len(record.Entries) != len(loaded.RegistrationEntries["enrich"]["metrics"]) {
			t.Fatalf("record holds %d entries, want %d", len(record.Entries), len(loaded.RegistrationEntries["enrich"]["metrics"]))
		}
		// The production template registry of the metrics effector accepted
		// the expanded templates under their full ids (PRIM-24 / GRL-18). The
		// registration manager applies the record asynchronously from its
		// catalog watch, so the read waits, bounded, for the registry (F-1228).
		var template primitive.Template
		var ok bool
		waitCondition(t, 10*time.Second, func() bool {
			template, ok = templates.Lookup("enrich.cb-rt-order-exec-latency.q-latency")
			return ok
		}, "metrics registry did not accept the enrich templates")
		if !strings.HasPrefix(template.Text, "cbridge:rt_order_execution_duration_ms:mean5m") {
			t.Fatalf("template lookup: %v %#v", ok, template)
		}
		// The consumer starts only after the accepted report arrives.
		driver := options.Driver.(*fakeDriver)
		waitCondition(t, 10*time.Second, func() bool {
			_, ok := driver.consumer("proc-enrich")
			return ok
		}, "proc-enrich consumer did not start after the accepted registration report")
		if !strings.Contains(logs.String(), "process registration written") {
			t.Fatalf("no registration record: %s", logs.String())
		}
	})

	// F-1031, owner answer E-66 (option (b), P-126): the shipped enrich
	// definition declares metrics and logs; the shipped settings have no
	// logs_range item, so the logs entries are empty: reg.logs.enrich is not
	// written and the start does not wait for a logs effector.
	t.Run("an empty logs target is neither written nor waited for", func(t *testing.T) {
		logs := &lockedBuffer{}
		options, loaded, conn := newHarness(t, shipped, logs)
		if reason, disabled := loaded.Disabled["enrich"]; disabled {
			t.Fatalf("enrich disabled at load: %s", reason)
		}
		if entries, declared := loaded.RegistrationEntries["enrich"]["logs"]; !declared || len(entries) != 0 {
			t.Fatalf("logs entries = %#v (declared %v), want the declared empty map", entries, declared)
		}
		if targets := options.Registrations["enrich"].Targets; len(targets) != 1 || targets[0] != "metrics" {
			t.Fatalf("host registration targets = %v, want [metrics]", targets)
		}
		_, _, stopMetrics := startEFC15Metrics(t, conn, map[string]string{"vm": "vm-uid-1"}, slog.New(slog.DiscardHandler))
		defer stopMetrics()
		service, err := NewService(options)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatalf("host start: %v", err)
		}
		defer stopService(t, service)
		driver := options.Driver.(*fakeDriver)
		waitCondition(t, 10*time.Second, func() bool {
			_, ok := driver.consumer("proc-enrich")
			return ok
		}, "proc-enrich consumer did not start with only the metrics effector running")
		if _, err := options.RegistrationCatalog.Get(context.Background(), "reg.logs.enrich"); err == nil {
			t.Fatal("reg.logs.enrich was written for an empty target")
		}
		if _, err := options.RegistrationCatalog.Get(context.Background(), "reg.metrics.enrich"); err != nil {
			t.Fatalf("reg.metrics.enrich absent: %v", err)
		}
	})

	t.Run("effector rejection blocks the type with an error record", func(t *testing.T) {
		logs := &lockedBuffer{}
		options, loaded, conn := newHarness(t, shipped, logs)
		if reason, disabled := loaded.Disabled["enrich"]; disabled {
			t.Fatalf("enrich disabled at load: %s", reason)
		}
		// The effector's template registry does not know the datasource alias
		// the host validated with: the loader-side grammar passes, the
		// effector-side registration is rejected.
		_, _, stopMetrics := startEFC15Metrics(t, conn, map[string]string{}, slog.New(slog.DiscardHandler))
		defer stopMetrics()
		service, err := NewService(options)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatalf("host start: %v", err)
		}
		defer stopService(t, service)
		waitCondition(t, 10*time.Second, func() bool {
			return strings.Contains(logs.String(), "process blocked")
		}, "the rejection did not produce the process blocked record")
		if !strings.Contains(logs.String(), "registration_rejected") || !strings.Contains(logs.String(), "process settings rejected") {
			t.Fatalf("blocked record lacks the rejection details: %s", logs.String())
		}
		driver := options.Driver.(*fakeDriver)
		if _, ok := driver.consumer("proc-enrich"); ok {
			t.Fatal("a rejected registration must not start the proc-enrich consumer")
		}
		if _, ok := driver.consumer("proc-ticketing"); !ok {
			t.Fatal("the rejection must not block the ticketing type")
		}
	})

	t.Run("no effector report leaves the consumer waiting", func(t *testing.T) {
		logs := &lockedBuffer{}
		options, loaded, _ := newHarness(t, shipped, logs)
		if reason, disabled := loaded.Disabled["enrich"]; disabled {
			t.Fatalf("enrich disabled at load: %s", reason)
		}
		// No metrics effector runs: the registration is written, but without
		// an accepted report the consumer must not start.
		service, err := NewService(options)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatalf("host start: %v", err)
		}
		if err := service.Activate(); err != nil {
			t.Fatal(err)
		}
		defer stopService(t, service)
		if _, err := options.RegistrationCatalog.Get(context.Background(), "reg.metrics.enrich"); err != nil {
			t.Fatalf("the hand-over must be written even while pending: %v", err)
		}
		time.Sleep(2 * time.Second)
		driver := options.Driver.(*fakeDriver)
		if _, ok := driver.consumer("proc-enrich"); ok {
			t.Fatal("the consumer started without an accepted registration report")
		}
		if !service.Ready() {
			t.Fatal("a pending registration must not break host readiness")
		}
	})

	t.Run("invalid settings leave ticketing running with no proc-enrich consumer", func(t *testing.T) {
		logs := &lockedBuffer{}
		broken := strings.Replace(shipped, "enabled: true", "enabeled: true", 1)
		options, loaded, conn := newHarness(t, broken, logs)
		if reason, disabled := loaded.Disabled["enrich"]; !disabled || !strings.Contains(reason, "enabeled") {
			t.Fatalf("enrich must be disabled by the settings rejection: %q", reason)
		}
		if reason, disabled := loaded.Disabled["ticketing"]; disabled {
			t.Fatalf("ticketing must not be disabled: %q", reason)
		}
		_, _, stopMetrics := startEFC15Metrics(t, conn, map[string]string{"vm": "vm-uid-1"}, slog.New(slog.DiscardHandler))
		defer stopMetrics()
		service, err := NewService(options)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatalf("host start: %v", err)
		}
		defer stopService(t, service)
		driver := options.Driver.(*fakeDriver)
		if _, ok := driver.consumer("proc-enrich"); ok {
			t.Fatal("invalid enrich settings must not create the proc-enrich consumer")
		}
		waitCondition(t, 5*time.Second, func() bool {
			_, ok := driver.consumer("proc-ticketing")
			return ok
		}, "ticketing consumer did not start")
		if _, err := options.RegistrationCatalog.Get(context.Background(), "reg.metrics.enrich"); err == nil {
			t.Fatal("a settings-disabled type must not write a registration")
		}
	})
}

type lockedBuffer struct {
	mu      sync.Mutex
	written bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.written.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.written.String()
}
