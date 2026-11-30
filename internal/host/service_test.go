package host

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/metrics"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func TestHST1HostRole(t *testing.T) {
	t.Run("host_makes_no_external_call", func(t *testing.T) {
		var upstreamCalls atomic.Int64
		upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			upstreamCalls.Add(1)
		}))
		defer upstream.Close()
		originalTransport := http.DefaultTransport
		http.DefaultTransport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
			upstreamCalls.Add(1)
			return nil, errors.New("forbidden host upstream call")
		})
		defer func() { http.DefaultTransport = originalTransport }()
		fixture := newServiceFixture(t, []Type{testType("enrich"), testType("closure")})
		fixture.opts.Types[0].Handler = func(ctx context.Context, _ bus.Message) error {
			_, err := fixture.publisher.PublishMessage(ctx, bus.Publication{Subject: "aegis.cmd.youtrack.comment", MsgID: "cmd:enrich", Data: []byte(`{}`)})
			return err
		}
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := service.Activate(); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"proc-enrich", "proc-closure"} {
			consumer, _ := fixture.driver.consumer(name)
			if err := consumer.handler(consumer.ctx, fakeMessage{subject: "aegis.alert"}); err != nil {
				t.Fatal(err)
			}
		}
		if got := upstreamCalls.Load(); got != 0 {
			t.Fatalf("host made %d external HTTP calls", got)
		}
		metricRegistry, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "host", Version: "2.0.0"}}})
		if err != nil {
			t.Fatal(err)
		}
		handler, err := metrics.NewAdminHandler(metrics.AdminOptions{Registry: metricRegistry, Ready: service.Ready, Live: service.Live})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/v1/alertmanager", nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusNotFound {
			t.Fatalf("host served a hook route: %d", response.Code)
		}
		stopService(t, service)
	})
}

func TestIF15StartupOrder(t *testing.T) {
	t.Run("successful_startup", func(t *testing.T) {
		fixture := newServiceFixture(t, nil)
		fixture.opts.Procedures = []Consumer{{Spec: ConsumerSpec{Name: "linking", Subjects: []string{"aegis.alert"}}, Handler: noopHandler}}
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if service.Ready() {
			t.Fatal("ready before startup")
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if service.Ready() {
			t.Fatal("ready before Activate/admin listener")
		}
		wantPrefix := []string{
			"registry.start", "registry.register.closure", "bridge.start", "scheduler.start", "sweep.start",
			"consumer.start.stage-ingest", "consumer.ensure.proc-closure", "consumer.start.proc-closure", "consumer.start.linking",
		}
		if got := fixture.log.snapshot(); !slices.Equal(got, wantPrefix) {
			t.Fatalf("startup order = %v, want %v", got, wantPrefix)
		}
		if err := service.Activate(); err != nil {
			t.Fatal(err)
		}
		if !service.Ready() {
			t.Fatal("not ready after all startup steps")
		}
		stopService(t, service)
	})

	t.Run("host_before_effectors", func(t *testing.T) {
		fixture := newServiceFixture(t, []Type{testType("enrich"), testType("link")})
		fixture.registry.setAdmission("enrich", Admission{UnknownTargets: []string{"grafana.render_panel"}})
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, ok := fixture.driver.consumer("proc-enrich"); ok {
			t.Fatal("blocked enrich is fetching")
		}
		if _, ok := fixture.driver.consumer("proc-link"); !ok {
			t.Fatal("independent link type did not start")
		}
		if err := service.Activate(); err != nil {
			t.Fatal(err)
		}
		if !service.Ready() {
			t.Fatal("host waits globally for an effector")
		}
		fixture.registry.setAdmission("enrich", Admission{})
		fixture.registry.changed()
		waitCondition(t, time.Second, func() bool {
			_, ok := fixture.driver.consumer("proc-enrich")
			return ok
		}, "enrich did not start after registration")
		if got := fixture.driver.startCount("proc-enrich"); got != 1 {
			t.Fatalf("enrich start count = %d", got)
		}
		stopService(t, service)
	})

	t.Run("startup_failure_does_not_report_ready", func(t *testing.T) {
		fixture := newServiceFixture(t, nil)
		fixture.registry.startErr = errors.New("initial watch failed")
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		err = service.Start(context.Background())
		var startErr *StartError
		if !errors.As(err, &startErr) || service.Ready() {
			t.Fatalf("Start error=%T %v ready=%v", err, err, service.Ready())
		}
		if got := fixture.driver.startCount("proc-closure"); got != 0 {
			t.Fatalf("consumer starts after registry failure = %d", got)
		}
	})
}

func TestHST6ReadinessAndGracefulStop(t *testing.T) {
	t.Run("host_start_event_retries_without_changing_readiness", func(t *testing.T) {
		fixture := newServiceFixture(t, nil)
		fixture.publisher.failures = []error{errors.New("temporary publish failure"), nil}
		service, err := NewService(fixture.opts)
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
			t.Fatal("publication failure changed readiness")
		}
		waitCondition(t, time.Second, func() bool {
			published, calls := fixture.publisher.snapshot()
			return len(published) == 1 && calls == 2
		}, "host.started was not retried to acknowledgement")
		published, calls := fixture.publisher.snapshot()
		if calls != 2 || len(published) != 1 {
			t.Fatalf("publications=%d calls=%d", len(published), calls)
		}
		publication := published[0].publication
		if publication.Subject != "aegis.host.started" || publication.MsgID != "host-started:host-a" {
			t.Fatalf("publication = %+v", publication)
		}
		body := decodePublication(t, published[0])
		if body["v"] != float64(1) || body["instance"] != "host-a" || body["at"] != "2026-11-24T00:02:03.456Z" {
			t.Fatalf("host.started body = %#v", body)
		}
		stopService(t, service)
	})

	t.Run("three_hosts_start_together", func(t *testing.T) {
		ids := make(map[string]bool)
		for _, instance := range []string{"host-a", "host-b", "host-c"} {
			fixture := newServiceFixture(t, nil)
			fixture.opts.Instance = instance
			service, err := NewService(fixture.opts)
			if err != nil {
				t.Fatal(err)
			}
			if err := service.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := service.Activate(); err != nil {
				t.Fatal(err)
			}
			waitCondition(t, time.Second, func() bool {
				published, _ := fixture.publisher.snapshot()
				return len(published) == 1
			}, "missing host start publication")
			published, calls := fixture.publisher.snapshot()
			if calls != 1 || len(published) != 1 {
				t.Fatalf("%s calls=%d publications=%d", instance, calls, len(published))
			}
			ids[published[0].publication.MsgID] = true
			stopService(t, service)
		}
		for _, id := range []string{"host-started:host-a", "host-started:host-b", "host-started:host-c"} {
			if !ids[id] {
				t.Errorf("missing %s from %v", id, ids)
			}
		}
		assertThreeHostStartGate(t)
	})

	t.Run("registry_update_after_stop_does_not_restart_type", func(t *testing.T) {
		fixture := newServiceFixture(t, nil)
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := service.Activate(); err != nil {
			t.Fatal(err)
		}
		stopService(t, service)
		fixture.registry.setAdmission("closure", Admission{})
		fixture.registry.changed()
		time.Sleep(10 * time.Millisecond)
		if got := fixture.driver.startCount("proc-closure"); got != 1 {
			t.Fatalf("consumer restarted after drain: starts=%d", got)
		}
	})

	t.Run("leader_host_stops_and_releases_before_registry_delete", func(t *testing.T) {
		fixture := newServiceFixture(t, nil)
		fixture.opts.Pending = []PendingFlusher{fakeFlush{log: fixture.log}}
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := service.Activate(); err != nil {
			t.Fatal(err)
		}
		stopService(t, service)
		events := fixture.log.snapshot()
		wantOrder := []string{"pending.flush", "sweep.stop", "scheduler.stop", "bridge.stop", "registry.delete"}
		last := -1
		for _, want := range wantOrder {
			index := slices.Index(events, want)
			if index <= last {
				t.Fatalf("stop order %v does not contain ordered %v", events, wantOrder)
			}
			last = index
		}
		if service.Ready() || service.Live() {
			t.Fatal("stopped service remains ready or live")
		}
	})

	t.Run("in_flight_delivery_finishes_before_lease_release", func(t *testing.T) {
		entered := make(chan struct{})
		finished := make(chan struct{})
		definition := testType("closure")
		definition.Handler = func(ctx context.Context, _ bus.Message) error {
			close(entered)
			<-ctx.Done()
			close(finished)
			return nil
		}
		fixture := newServiceFixture(t, []Type{definition})
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		consumer, _ := fixture.driver.consumer("proc-closure")
		go func() { _ = consumer.handler(consumer.ctx, fakeMessage{subject: "aegis.start.closure"}) }()
		<-entered
		stopService(t, service)
		select {
		case <-finished:
		default:
			t.Fatal("lease released before in-flight delivery finished")
		}
	})
}

func TestHST4DefinitionSetAndRolloutSkew(t *testing.T) {
	t.Run("rolling_update_logs_once_and_keeps_processing", func(t *testing.T) {
		for _, tc := range []struct{ local, remote string }{{"r1", "r2"}, {"r2", "r1"}} {
			var output bytes.Buffer
			fixture := newServiceFixture(t, []Type{testType("closure")})
			fixture.opts.Logger = slog.New(slog.NewJSONHandler(&output, nil))
			fixture.opts.Types[0].DefinitionRev = tc.local
			fixture.registry.setModules([]ModuleHeartbeat{{Type: "closure", Instance: "other", DefinitionRev: tc.remote, Live: true}})
			service, err := NewService(fixture.opts)
			if err != nil {
				t.Fatal(err)
			}
			if err := service.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				fixture.registry.changed()
			}
			if err := service.Activate(); err != nil {
				t.Fatal(err)
			}
			waitCondition(t, time.Second, func() bool { return strings.Count(output.String(), `"msg":"definition skew"`) == 1 }, "skew was not logged exactly once")
			if !strings.Contains(output.String(), tc.local) || !strings.Contains(output.String(), tc.remote) {
				t.Fatalf("skew log %s omits revisions %s and %s", output.String(), tc.local, tc.remote)
			}
			if _, ok := fixture.driver.consumer("proc-closure"); !ok {
				t.Fatal("definition skew stopped processing")
			}
			stopService(t, service)
		}
	})

	t.Run("settings_change_without_restart", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "closure.yaml")
		if err := os.WriteFile(path, []byte("close_wait: 10m\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		fixture := newServiceFixture(t, nil)
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		before := service.types["closure"].definition.SettingsRevision
		if err := os.WriteFile(path, []byte("close_wait: 60m\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		fixture.opts.Types[0].SettingsRevision = "changed-on-disk"
		fixture.registry.changed()
		time.Sleep(10 * time.Millisecond)
		if after := service.types["closure"].definition.SettingsRevision; after != before {
			t.Fatalf("settings revision changed from %s to %s without restart", before, after)
		}
		stopService(t, service)
	})
}

func TestHST5TriggerRule(t *testing.T) {
	t.Run("registry_change_only_admits_consumer_and_never_runs_a_transition", func(t *testing.T) {
		var transitions atomic.Int64
		definition := testType("enrich")
		definition.Handler = func(context.Context, bus.Message) error {
			transitions.Add(1)
			return nil
		}
		fixture := newServiceFixture(t, []Type{definition})
		fixture.registry.setAdmission("enrich", Admission{UnknownTargets: []string{"grafana.render_panel"}})
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := service.Activate(); err != nil {
			t.Fatal(err)
		}
		fixture.registry.setAdmission("enrich", Admission{})
		fixture.registry.changed()
		waitCondition(t, time.Second, func() bool {
			_, ok := fixture.driver.consumer("proc-enrich")
			return ok
		}, "consumer not admitted")
		if got := transitions.Load(); got != 0 {
			t.Fatalf("registry change executed %d transitions", got)
		}
		consumer, _ := fixture.driver.consumer("proc-enrich")
		if err := consumer.handler(consumer.ctx, fakeMessage{subject: "aegis.start.enrich"}); err != nil {
			t.Fatal(err)
		}
		if got := transitions.Load(); got != 1 {
			t.Fatalf("stream delivery ran %d transitions, want 1", got)
		}
		stopService(t, service)
	})

	// The no-publication half of the HST-5 trigger rule runs on the shipped
	// link and ticket definitions over a real NATS in
	// TestHST5KVWriteWithoutPublicationRunsNoTransition: a raw data-bucket
	// write behind the engine's back must not invoke a transition, and the
	// control publications prove the same host does run transitions.

	t.Run("reconciliation_enters_only_on_declared_stream_subjects", func(t *testing.T) {
		var transitions atomic.Int64
		definition := testType("reconcile_gate")
		definition.Handler = func(context.Context, bus.Message) error { transitions.Add(1); return nil }
		fixture := newServiceFixture(t, []Type{definition})
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := service.Activate(); err != nil {
			t.Fatal(err)
		}
		consumer, _ := fixture.driver.consumer("proc-reconcile_gate")
		for _, subject := range []string{"aegis.reconcile.request", "aegis.timer.reconcile_gate", "aegis.host.started"} {
			if err := consumer.handler(consumer.ctx, fakeMessage{subject: subject}); err != nil {
				t.Fatal(err)
			}
		}
		if got := transitions.Load(); got != 3 {
			t.Fatalf("declared reconciliation messages ran %d transitions, want 3", got)
		}
		stopService(t, service)
	})
}

func TestREG8OneBlockedTypeOneErrorRecord(t *testing.T) {
	// One blocked process type yields exactly one "process blocked" ERROR
	// record however often the registry pushes the same view, and its consumer
	// is created without being fetched (REG-8; F-273).
	var output bytes.Buffer
	fixture := newServiceFixture(t, []Type{testType("enrich"), testType("closure")})
	fixture.opts.Logger = slog.New(slog.NewJSONHandler(&output, nil))
	fixture.registry.setAdmission("enrich", Admission{UnknownTargets: []string{"grafana.render_panel"}})
	service, err := NewService(fixture.opts)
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
	waitCondition(t, time.Second, func() bool {
		return strings.Count(output.String(), `"msg":"process blocked"`) == 1
	}, "the blocked type did not produce its single process blocked record")
	for range 3 {
		fixture.registry.changed()
	}
	time.Sleep(50 * time.Millisecond)
	if got := strings.Count(output.String(), `"msg":"process blocked"`); got != 1 {
		t.Fatalf("one blocked type produced %d process blocked records, want exactly one: %s", got, output.String())
	}
	if !strings.Contains(output.String(), `"targets":"grafana.render_panel"`) {
		t.Fatalf("the blocked record must name the unknown target: %s", output.String())
	}
	// The consumer exists (ensured) but is not fetched while blocked.
	ensured := false
	for _, spec := range fixture.driver.ensuredSpecs() {
		if spec.Name == "proc-enrich" {
			ensured = true
		}
	}
	if !ensured {
		t.Fatal("the blocked type has no consumer")
	}
	if _, ok := fixture.driver.consumer("proc-enrich"); ok {
		t.Fatal("the blocked type is fetching")
	}
	if _, ok := fixture.driver.consumer("proc-closure"); !ok {
		t.Fatal("the independent type did not start")
	}
	if got := fixture.driver.startCount("proc-enrich"); got != 0 {
		t.Fatalf("blocked consumer start count = %d", got)
	}
}

func TestIF21ProcessExitAndGracefulStop(t *testing.T) {
	t.Run("signal_during_startup", func(t *testing.T) {
		fixture := newServiceFixture(t, nil)
		fixture.registry.startErr = context.Canceled
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(errors.New("SIGTERM"))
		if err := service.Start(ctx); !errors.Is(err, ErrStoppedBeforeStart) {
			t.Fatalf("Start error = %v, want ErrStoppedBeforeStart", err)
		}
	})
}

func TestIF22TerminalRuntimeFailure(t *testing.T) {
	t.Run("scheduler_ends_unexpectedly_after_readiness", func(t *testing.T) {
		fixture := newServiceFixture(t, nil)
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { result <- service.Run(context.Background()) }()
		waitCondition(t, time.Second, service.Ready, "host did not become ready")
		fixture.scheduler.failures <- errors.New("scheduler iterator ended")
		select {
		case err := <-result:
			var runErr *RunError
			if !errors.As(err, &runErr) || !strings.Contains(err.Error(), "scheduler iterator ended") {
				t.Fatalf("Run error = %T %v", err, err)
			}
		case <-time.After(time.Second):
			t.Fatal("terminal scheduler failure did not stop Run")
		}
		if service.Ready() {
			t.Fatal("host remains ready after terminal failure")
		}
	})
}
