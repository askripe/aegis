package host

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func TestRegistryModuleTwoHosts(t *testing.T) {
	server := testnats.Start(t)
	type runningHost struct {
		service *Service
		facade  *RegistryFacade
		driver  *fakeDriver
	}
	startHost := func(instance string) runningHost {
		conn := openIntegrationHost(t, server.URL(), 1)
		log := &eventLog{}
		driver := newFakeDriver(log)
		definition := testType("closure")
		definition.Callable = true
		halts := effectrt.NewHaltSet()
		facade, err := NewRegistryFacade(conn, registry.Config{
			Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: time.Second,
			Logger: slog.New(slog.DiscardHandler),
		}, instance, "2.0.0", time.Now().UTC(), halts, []Type{definition})
		if err != nil {
			t.Fatal(err)
		}
		bridge := &fakeComponent{name: "bridge", log: log, failures: make(chan error)}
		scheduler := &fakeComponent{name: "scheduler", log: log, failures: make(chan error)}
		sweep := &fakeComponent{name: "sweep", log: log, failures: make(chan error)}
		service, err := NewService(Options{
			Instance: instance, Host: config.HostConfig{Enable: []string{"*"}, Drain: time.Second, RegistryLoadGrace: time.Second},
			Registry: facade, Driver: driver, Publisher: conn.BusV2(), Types: []Type{definition},
			Ingest: &Consumer{Spec: ConsumerSpec{Subjects: []string{"aegis.in.alertmanager.notification"}}, Handler: noopHandler},
			Bridge: bridge, Scheduler: scheduler, Sweep: sweep, Failures: conn.Failed(),
			Logger: slog.New(slog.DiscardHandler), RetryInterval: time.Millisecond,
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
		if !service.Ready() {
			t.Fatal("host not ready with real registry")
		}
		return runningHost{service: service, facade: facade, driver: driver}
	}
	first := startHost("host-a")
	second := startHost("host-b")
	waitCondition(t, 3*time.Second, func() bool {
		return first.facade.view.Resolve("closure").LiveInstances == 2 && second.facade.view.Resolve("closure").LiveInstances == 2
	}, "both module heartbeats were not visible")
	if got := first.facade.view.Resolve("closure").State; got != registry.Available {
		t.Fatalf("module resolution = %s, want available", got)
	}
	if _, ok := first.driver.consumer("proc-closure"); !ok {
		t.Fatal("first host did not fetch")
	}
	if _, ok := second.driver.consumer("proc-closure"); !ok {
		t.Fatal("second host did not fetch")
	}
	observerConn := openIntegrationHost(t, server.URL(), 1)
	observer, err := registry.NewViewFromNATS(observerConn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: 100 * time.Millisecond,
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	stopService(t, first.service)
	waitCondition(t, 3*time.Second, func() bool { return second.facade.view.Resolve("closure").LiveInstances == 1 }, "stopped host registry key was not deleted")
	if !second.service.Ready() {
		t.Fatal("surviving host lost readiness")
	}
	if _, ok := second.driver.consumer("proc-closure"); !ok {
		t.Fatal("surviving host stopped fetching")
	}
	stopService(t, second.service)
	waitCondition(t, 3*time.Second, func() bool { return observer.Resolve("closure").State == registry.Unavailable }, "last live module did not become unavailable")
}

// reg11YouTrackManifest builds one valid youtrack manifest whose identity and
// schema bodies must never reach the inspection response. Two instances with
// differing args schemas produce the skewed target of the scenario.
func reg11YouTrackManifest(instance, version, argsSchema string) registry.Manifest {
	return registry.Manifest{
		V: 1, Target: "youtrack", Version: version, Instance: instance, StartedAt: time.Now().UTC(),
		ReplicasMax: 3, Identity: registry.Identity{"kind": "youtrack", "login": "aegis-bot"}, Gates: map[string]string{},
		Ops: map[string]registry.Operation{
			"create_issue": {
				Class:        registry.ClassWriteNonidempotent,
				ArgsSchema:   json.RawMessage(argsSchema),
				OutputSchema: json.RawMessage(`{"type":"object"}`),
				Outcomes:     []string{"ok"},
				Errors:       []registry.ErrorDeclaration{},
				Limits: registry.Limits{Concurrency: 4, MaxInFlight: 32, AttemptTimeout: registry.NewDuration(20 * time.Second),
					MaxAttempts: 5, Backoff: registry.NewDuration(2 * time.Second), BackoffMax: registry.NewDuration(60 * time.Second),
					DeferMax: 3, RateKeys: []string{}},
				Reconcile: &registry.Reconcile{Grace: registry.NewDuration(30 * time.Second)},
			},
		},
	}
}

// TestREG11FacadeRegistryHandler asserts the REG-11 inspection scenario on the
// handler the binary actually serves (host.RegistryFacade.RegistryHandler, the
// handler cmd/aegis wires into the admin listener), with a real view over a
// loopback NATS: state, live ids, versions and skew of a target, the blocked
// types with their reason, GET-only exact routing, and no identity, gates or
// schema bodies in the response (F-275).
func TestREG11FacadeRegistryHandler(t *testing.T) {
	server := testnats.Start(t)
	conn := openIntegrationHost(t, server.URL(), 1)
	effectorConn := openIntegrationHost(t, server.URL(), 1)
	halts := effectrt.NewHaltSet()
	enrich := testType("enrich")
	enrich.Targets = []string{"grafana.render_panel"}
	closure := testType("closure")
	facade, err := NewRegistryFacade(conn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: 100 * time.Millisecond,
		Logger: slog.New(slog.DiscardHandler),
	}, "host-a", "2.0.0", time.Now().UTC(), halts, []Type{enrich, closure})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := facade.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer facade.DeleteInstance(context.Background())
	if err := facade.EnsureType(ctx, enrich); err != nil {
		t.Fatal(err)
	}
	if err := facade.EnsureType(ctx, closure); err != nil {
		t.Fatal(err)
	}
	if err := facade.Recheck(ctx); err != nil {
		t.Fatal(err)
	}
	agent, err := registry.NewAgentFromNATS(effectorConn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, Clock: store.NewServerClock(), Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.RegisterEffector(ctx, reg11YouTrackManifest("eff-a", "2.1.0", `{"type":"object","required":["project","summary"],"properties":{"project":{"type":"string"},"summary":{"type":"string"}}}`)); err != nil {
		t.Fatal(err)
	}
	if err := agent.RegisterEffector(ctx, reg11YouTrackManifest("eff-b", "2.0.0", `{"type":"object"}`)); err != nil {
		t.Fatal(err)
	}
	defer agent.Close(context.Background())
	waitCondition(t, 5*time.Second, func() bool {
		resolution := facade.RuntimeView().Resolve("youtrack.create_issue")
		return resolution.LiveInstances == 2 && resolution.Skew
	}, "the skewed youtrack target did not become visible")

	handler := facade.RegistryHandler()
	request := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/v1/registry", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("inspection response = %d %s", response.Code, response.Header())
	}
	body := response.Body.String()
	var inspection registry.Inspection
	if err := json.Unmarshal(response.Body.Bytes(), &inspection); err != nil {
		t.Fatalf("inspection body: %v: %s", err, body)
	}
	target, present := inspection.Targets["youtrack.create_issue"]
	if !present || target.State != registry.Available || target.LiveInstances != 2 || target.Skew != true {
		t.Fatalf("inspection target = %+v", target)
	}
	if len(target.InstanceIDs) != 2 || target.InstanceIDs[0] == target.InstanceIDs[1] {
		t.Fatalf("inspection live ids = %v", target.InstanceIDs)
	}
	if len(target.Versions) != 2 {
		t.Fatalf("inspection versions = %v", target.Versions)
	}
	blocked := inspection.Blocked["enrich"]
	if blocked.Reason != "target_unknown" || len(blocked.Targets) == 0 || blocked.Targets[0] != "grafana.render_panel" {
		t.Fatalf("inspection blocked types = %+v", inspection.Blocked)
	}
	for _, forbidden := range []string{"aegis-bot", "args_schema", "output_schema", "properties", "identity", "gates"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("inspection exposed %s: %s", forbidden, body)
		}
	}

	post := httptest.NewRecorder()
	handler.ServeHTTP(post, httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/registry", nil))
	if post.Code != http.StatusMethodNotAllowed || post.Header().Get("Allow") != http.MethodGet {
		t.Fatalf("POST inspection = %d Allow=%s", post.Code, post.Header().Get("Allow"))
	}
	missing := httptest.NewRecorder()
	handler.ServeHTTP(missing, httptest.NewRequest(http.MethodGet, "http://127.0.0.1/v1/registry/", nil))
	if missing.Code != http.StatusNotFound {
		t.Fatalf("non-exact inspection path = %d", missing.Code)
	}
}
