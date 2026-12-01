package host

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/askripe/aegis/internal/modules/reconcile"
	_ "github.com/askripe/aegis/internal/modules/ticket"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/grafanalib"
	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// This file runs the HST-1 scenario on the production runtime: the shipped
// enrich and closure definitions (with the whole shipped process set they
// depend on) through host.BuildRuntime over a loopback NATS, fetched by the
// real effect consumer driver, with the metrics registration effector of
// EFC-15 and a store manifest so the closure type can call out. The outbound
// guard fails the test on any HTTP request or name resolution the process
// attempts: the host role makes no external call, and its only outward
// effects are commands on the bus (F-235).

// outboundGuard records every HTTP request and every DNS resolution attempted
// by the test process. The loopback NATS is an IP literal that needs neither,
// so any recorded hit is an outbound connection the host scenario forbids.
type outboundGuard struct {
	mu         sync.Mutex
	violations []string
}

func newOutboundGuard(t *testing.T) *outboundGuard {
	t.Helper()
	guard := &outboundGuard{}
	originalTransport := http.DefaultTransport
	http.DefaultTransport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		guard.record("http " + request.URL.Host)
		return nil, errors.New("forbidden host upstream call: " + request.URL.String())
	})
	originalResolver := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(_ context.Context, network, address string) (net.Conn, error) {
			guard.record("dns " + address)
			return nil, fmt.Errorf("forbidden host name resolution: %s", address)
		},
	}
	t.Cleanup(func() {
		http.DefaultTransport = originalTransport
		net.DefaultResolver = originalResolver
	})
	return guard
}

func (g *outboundGuard) record(where string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.violations = append(g.violations, where)
}

func (g *outboundGuard) hits() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.violations...)
}

// hst1ShippedProcedures copies the whole shipped process set and its settings
// into a procedures directory the loader reads.
func hst1ShippedProcedures(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "processes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "settings"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "variables"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"processes", "settings", "variables"} {
		entries, err := os.ReadDir(filepath.Join("..", "..", "procedures", dir))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			data, err := os.ReadFile(filepath.Join("..", "..", "procedures", dir, entry.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, dir, entry.Name()), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	return root
}

// TestHST1ShippedRuntimeMakesNoOutboundCall runs the HST-1 scenario with the
// shipped enrich and closure definitions through host.BuildRuntime: real
// engines over the loopback NATS, the real consumer driver, the production
// registry facade and the EFC-15 metrics registration effector. The host
// commits transitions for both types, its only outward effects are commands
// on the bus, the admin handler serves no hook route, and the outbound guard
// records no HTTP or DNS attempt.
func TestHST1ShippedRuntimeMakesNoOutboundCall(t *testing.T) {
	guard := newOutboundGuard(t)
	server := testnats.Start(t)
	conn := openIntegrationHost(t, server.URL(), 1)
	logs := &lockedBuffer{}
	observerLogger := slog.New(slog.NewTextHandler(logs, nil))

	root := hst1ShippedProcedures(t)
	opts := grafanalib.LoadOptions{
		Datasources:    map[string]string{"vm": "vm-uid-1"},
		GrafanaBaseURL: "https://grafana.example",
	}
	effectrt.RegisterSettingsValidator("enrich", effectrt.DomainSettingsValidator(grafanalib.EnrichSettingsValidator(opts)))
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	for _, name := range []string{"enrich", "closure"} {
		if reason, disabled := loaded.Disabled[name]; disabled {
			t.Fatalf("shipped %s disabled at load: %s", name, reason)
		}
	}

	procStore, err := conn.Store(store.KindProc)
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
	halts := effectrt.NewHaltSet()
	definitions := RegistryTypes(loaded)
	facade, err := NewRegistryFacade(conn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: time.Second, Logger: observerLogger,
	}, "host-a", "2.0.0", time.Now().UTC(), halts, definitions)
	if err != nil {
		t.Fatal(err)
	}
	runtimeSet, err := BuildRuntime(loaded, RuntimeEnvironment{
		ProceduresDir: root, Proc: procStore, Data: conn.Data(), Catalog: catalog, Bus: conn.BusV2(),
		Scheduler: SchedulerFuncs{
			ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
			CancelFunc: func(context.Context, string) error { return nil },
		},
		Registry: facade.RuntimeView(), Halts: halts, Logger: observerLogger, Instance: "host-a",
	})
	if err != nil {
		t.Fatalf("BuildRuntime: %v", err)
	}

	// The effector side of the scenario: the metrics registration effector
	// that accepts the shipped enrich registrations (EFC-15). The store
	// target closure calls is a reserved target served by the host core the
	// facade itself registers.
	_, _, stopMetrics := startEFC15Metrics(t, conn, map[string]string{"vm": "vm-uid-1"}, observerLogger)
	defer stopMetrics()

	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	manager, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	driver := NewEffectConsumerDriver(manager, "AEGIS", conn.Bus(), runtimeSet.Consumers, observerLogger)
	defer driver.Close()

	commands := make(chan bus.Message, 64)
	if err := conn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "hst1-command-observer", Subject: "aegis.cmd.>", Concurrency: 4, MaxAckPending: 16}, func(_ context.Context, message bus.Message) error {
		select {
		case commands <- message:
		default:
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	service, err := NewService(Options{
		Instance: "host-a", Host: config.HostConfig{Enable: []string{"*"}, Drain: time.Second, RegistryLoadGrace: time.Second},
		Registry: facade, Driver: driver, Publisher: conn.BusV2(), Types: runtimeSet.Types,
		Ingest:    &Consumer{Spec: ConsumerSpec{Subjects: []string{"aegis.in.alertmanager.notification"}, AckWait: 30 * time.Second, MaxDeliver: -1, MaxAckPending: 32}, Handler: noopHandler},
		Bridge:    &fakeComponent{name: "bridge", log: &eventLog{}, failures: make(chan error)},
		Scheduler: &fakeComponent{name: "scheduler", log: &eventLog{}, failures: make(chan error)},
		Sweep:     &fakeComponent{name: "sweep", log: &eventLog{}, failures: make(chan error)},
		Failures:  conn.Failed(), Logger: observerLogger, RetryInterval: time.Millisecond,
		Registrations:        RegistrationsOf(loaded),
		RegistrationCatalog:  catalog,
		RegistrationRegistry: registryStore,
		RegistrationVersion:  "1.0.0",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := service.Start(ctx); err != nil {
		t.Fatalf("host start: %v; logs=%s", err, logs.String())
	}
	if err := service.Activate(); err != nil {
		t.Fatalf("host activate: %v", err)
	}
	defer stopService(t, service)
	if !service.Ready() {
		t.Fatal("the shipped host did not become ready")
	}

	// enrich declares registrations: its consumer is created only once the
	// metrics effector accepted them (EFC-15, EFR-22). Publish after both
	// durable consumers exist so the DeliverNew consumers see the event.
	waitCondition(t, 15*time.Second, func() bool {
		for _, name := range []string{"proc-enrich", "proc-closure"} {
			if _, err := manager.Consumer(ctx, "AEGIS", name); err != nil {
				return false
			}
		}
		return true
	}, "the shipped enrich and closure consumers were not created")

	// One ticket event on the declared start subject of both shipped types.
	event := `{"schema_version":1,"ticket":"HST1-1","link":"link.hst1","episode":"1",` +
		`"alertname":"ExampleRouterOrderExecutionLatencyMajor","labels":{"team":"example","severity":"warning","instance":"a","client_id":"acme"},` +
		`"starts_at":"2026-11-24T00:00:00.000Z","runbook_url":"https://runbooks.example/example-availability",` +
		`"created_at":"2026-11-24T00:00:01.000Z"}`
	if _, err := conn.BusV2().PublishMessage(ctx, bus.Publication{Subject: "aegis.ticket", MsgID: "hst1-ticket-1", Data: []byte(event)}); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 15*time.Second, func() bool {
		_, enrichErr := procStore.Get(ctx, "proc.enrich."+effectrt.ProcessID("enrich", "HST1-1"))
		_, closureErr := procStore.Get(ctx, "proc.closure."+effectrt.ProcessID("closure", "HST1-1"))
		return enrichErr == nil && closureErr == nil
	}, "the shipped enrich and closure definitions did not commit their records")

	// Command-only effects: the host's outward work reached the effect
	// targets as commands on the bus. The commands are pending items applied
	// after the record commit (EFR-8), so the test waits for the first one to
	// reach the observer instead of reading the channel once (F-304).
	checkCommand := func(message bus.Message) {
		if !strings.HasPrefix(message.Subject(), "aegis.cmd.") {
			t.Fatalf("non-command outward publication: %s", message.Subject())
		}
	}
	sawCommand := false
	deadline := time.After(15 * time.Second)
	for !sawCommand {
		select {
		case message := <-commands:
			checkCommand(message)
			sawCommand = true
		case <-deadline:
			t.Fatalf("the host published no effect command; logs=%s", logs.String())
		}
	}
	for drained := false; !drained; {
		select {
		case message := <-commands:
			checkCommand(message)
		default:
			drained = true
		}
	}

	// No outbound connection: the guard saw no HTTP request and no name
	// resolution beyond the loopback NATS (which needs neither).
	if hits := guard.hits(); len(hits) != 0 {
		t.Fatalf("the host runtime made outbound connections: %v", hits)
	}

	// The host serves no hook route: the admin router a host role process
	// serves (metrics.NewAdminHandler with the host registry view, as
	// cmd/aegis buildV2Admin composes it) answers 404 on every hook path.
	metricRegistry, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "host", Version: "2.0.0"}}})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := metrics.NewAdminHandler(metrics.AdminOptions{
		Registry: metricRegistry, Ready: service.Ready, Live: service.Live, RegistryHandler: facade.RegistryHandler(),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/alertmanager", "/v1/youtrack", "/v1/youtrack/comment"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, nil))
		if response.Code != http.StatusNotFound {
			t.Fatalf("host served the hook route %s: %d", path, response.Code)
		}
	}
}
