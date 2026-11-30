package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/outbox"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
)

type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(event string) {
	l.mu.Lock()
	l.events = append(l.events, event)
	l.mu.Unlock()
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

func waitCondition(t *testing.T, timeout time.Duration, condition func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal(message)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitProcessExit(t *testing.T, code <-chan int, timeout time.Duration, output *lockedBuf) int {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case got := <-code:
			return got
		case <-ticker.C:
		case <-timer.C:
			t.Fatalf("the host kept running after a terminal component failure: %s", output.String())
		}
	}
}

func assertComponentExit(t *testing.T, output *lockedBuf, code int, component string) {
	t.Helper()
	if code != 1 {
		t.Fatalf("exit status = %d, want 1; output=%s", code, output.String())
	}
	final := logcheck.Find(output.String(), "stopped on error")
	if len(final) != 1 || !strings.Contains(final[0].String("error"), component) {
		t.Fatalf("final records = %v, want one \"stopped on error\" naming %s; output=%s", final, component, output.String())
	}
	if len(logcheck.Find(output.String(), "stopped")) != 0 {
		t.Fatalf("a terminal component failure logged \"stopped\": %s", output.String())
	}
}

type fakeRole struct {
	name     string
	log      *eventLog
	ready    atomic.Bool
	live     atomic.Bool
	errors   chan error
	startErr error
}

func newFakeRole(name string, log *eventLog) *fakeRole {
	return &fakeRole{name: name, log: log, errors: make(chan error)}
}

func (r *fakeRole) Start(context.Context) error {
	r.log.add(r.name + ".start")
	if r.startErr != nil {
		return r.startErr
	}
	r.live.Store(true)
	return nil
}
func (r *fakeRole) Activate() error {
	r.log.add(r.name + ".activate")
	r.ready.Store(true)
	return nil
}
func (r *fakeRole) Ready() bool          { return r.ready.Load() }
func (r *fakeRole) Live() bool           { return r.live.Load() }
func (r *fakeRole) Errors() <-chan error { return r.errors }
func (r *fakeRole) Stop(context.Context) error {
	r.log.add(r.name + ".stop")
	r.ready.Store(false)
	r.live.Store(false)
	return nil
}

func TestIF15RoleStartupOrder(t *testing.T) {
	t.Run("successful_startup_consumers_before_listeners_and_ready", func(t *testing.T) {
		log := &eventLog{}
		role := newFakeRole("host", log)
		admin := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.EscapedPath() == "/readyz" && !role.Ready() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		ctx, cancel := context.WithCancelCause(context.Background())
		addresses := make(chan string, 1)
		process := newRoleProcess(roleProcessOptions{
			AdminListen: "127.0.0.1:0", Admin: admin, Roles: []roleService{role}, Logger: slog.New(slog.DiscardHandler),
			Listen: func(network, _ string) (net.Listener, error) {
				log.add("listen")
				listener, err := net.Listen(network, "127.0.0.1:0")
				if err == nil {
					addresses <- listener.Addr().String()
				}
				return listener, err
			},
		})
		result := make(chan error, 1)
		go func() { result <- process.Run(ctx) }()
		address := <-addresses
		waitCondition(t, time.Second, process.Ready, "role process not ready")
		events := log.snapshot()
		if len(events) < 3 || events[0] != "host.start" || events[1] != "listen" || events[2] != "host.activate" {
			t.Fatalf("startup order = %v", events)
		}
		response, err := http.Get("http://" + address + "/readyz")
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("ready status = %d", response.StatusCode)
		}
		cancel(core.Stop{Signal: "SIGTERM"})
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("startup_failure_opens_no_listener", func(t *testing.T) {
		log := &eventLog{}
		role := newFakeRole("host", log)
		role.startErr = errors.New("consumer create failed")
		process := newRoleProcess(roleProcessOptions{Roles: []roleService{role}, Logger: slog.New(slog.DiscardHandler), Listen: func(string, string) (net.Listener, error) {
			t.Fatal("listener opened after role startup failure")
			return nil, nil
		}})
		var startErr *host.StartError
		if err := process.Run(context.Background()); !errors.As(err, &startErr) {
			t.Fatalf("error = %T %v", err, err)
		}
	})
}

// TestIF19RoleHTTPListeners runs the composition root of the binary
// (runV2Roles) for a combined ingress and host process over a loopback NATS
// and sends requests to the two listeners it opens: the admin router built by
// buildV2Admin on admin.listen and the ingress server on http.listen.
func TestIF19RoleHTTPListeners(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), writeRoleProcess(t))
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.RoleIngress, config.RoleHost}, logger) }()
	hookAddress := waitAdminAddress(t, &output, "ingress", result)
	adminAddress := waitAdminAddress(t, &output, "admin", result)
	readyResponse := getEventually(t, "http://"+adminAddress+"/readyz")
	readyResponse.Body.Close()
	client := &http.Client{Timeout: 5 * time.Second}
	send := func(t *testing.T, method, address, path, body string) (int, http.Header, string) {
		t.Helper()
		request, err := http.NewRequest(method, "http://"+address+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if body != "" {
			request.Header.Set("Content-Type", "application/json")
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		data, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, response.Header, string(data)
	}

	t.Run("ingress_metrics_on_the_admin_listener", func(t *testing.T) {
		code, _, body := send(t, http.MethodGet, adminAddress, "/metrics", "")
		if code != http.StatusOK {
			t.Fatalf("admin GET /metrics = %d, want 200", code)
		}
		for _, series := range []string{`aegis_build_info{kind="ingress",version="2.0.0"} 1`, `aegis_build_info{kind="host",version="2.0.0"} 1`} {
			if !strings.Contains(body, series) {
				t.Errorf("admin /metrics lacks %s", series)
			}
		}
		if code, _, body := send(t, http.MethodGet, hookAddress, "/metrics", ""); code != http.StatusNotFound || strings.Contains(body, "aegis_build_info") {
			t.Fatalf("hook GET /metrics = %d %q, want 404 without metrics", code, body)
		}
	})

	t.Run("hook_sent_to_a_host", func(t *testing.T) {
		for _, path := range []string{"/v1/alertmanager", "/v1/youtrack", "/v1/youtrack/comment"} {
			if code, _, _ := send(t, http.MethodPost, adminAddress, path, `{"alerts":[]}`); code != http.StatusNotFound {
				t.Errorf("admin POST %s = %d, want 404", path, code)
			}
		}
		if code, _, _ := send(t, http.MethodPost, hookAddress, "/v1/alertmanager", `{"alerts":[]}`); code != http.StatusOK {
			t.Fatalf("hook POST /v1/alertmanager = %d, want 200", code)
		}
		if code, header, _ := send(t, http.MethodGet, hookAddress, "/v1/alertmanager", ""); code != http.StatusMethodNotAllowed || header.Get("Allow") != http.MethodPost {
			t.Fatalf("hook GET /v1/alertmanager = %d Allow %q, want 405 Allow POST", code, header.Get("Allow"))
		}
	})

	t.Run("admin_routes_are_get_only_and_host_registry_is_served", func(t *testing.T) {
		for _, path := range []string{"/readyz", "/livez", "/metrics", "/v1/registry"} {
			if code, _, _ := send(t, http.MethodGet, adminAddress, path, ""); code != http.StatusOK {
				t.Errorf("admin GET %s = %d, want 200", path, code)
			}
			if code, header, _ := send(t, http.MethodPost, adminAddress, path, ""); code != http.StatusMethodNotAllowed || header.Get("Allow") != http.MethodGet {
				t.Errorf("admin POST %s = %d Allow %q, want 405 Allow GET", path, code, header.Get("Allow"))
			}
		}
	})

	t.Run("unclean_path", func(t *testing.T) {
		for _, path := range []string{"//readyz", "/readyz/", "/%72eadyz", "/x/../metrics", "/v1//registry"} {
			if code, _, _ := send(t, http.MethodGet, adminAddress, path, ""); code != http.StatusNotFound {
				t.Errorf("admin GET %s = %d, want 404", path, code)
			}
		}
		for _, path := range []string{"//v1/alertmanager", "/v1/alertmanager/", "/v1/%61lertmanager"} {
			if code, _, _ := send(t, http.MethodPost, hookAddress, path, `{"alerts":[]}`); code != http.StatusNotFound {
				t.Errorf("hook POST %s = %d, want 404", path, code)
			}
		}
	})

	t.Run("ingress_and_effector_admin_has_no_registry_route", func(t *testing.T) {
		registry, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "ingress", Version: buildVersion}}})
		if err != nil {
			t.Fatal(err)
		}
		admin, err := buildV2Admin(registry, func() bool { return true }, func() bool { return true }, nil)
		if err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		admin.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/registry", nil))
		if response.Code != http.StatusNotFound {
			t.Fatalf("GET /v1/registry without a host role = %d, want 404", response.Code)
		}
	})

	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestHST8CombinedRoleForDevelopment(t *testing.T) {
	t.Run("local_run_keeps_independent_role_lifecycles", func(t *testing.T) {
		log := &eventLog{}
		roles := []roleService{newFakeRole("ingress", log), newFakeRole("host", log), newFakeRole("effector:youtrack", log)}
		ctx, cancel := context.WithCancelCause(context.Background())
		process := newRoleProcess(roleProcessOptions{Roles: roles, Logger: slog.New(slog.DiscardHandler)})
		result := make(chan error, 1)
		go func() { result <- process.Run(ctx) }()
		waitCondition(t, time.Second, process.Ready, "combined roles not ready")
		for _, event := range []string{"ingress.start", "host.start", "effector:youtrack.start", "ingress.activate", "host.activate", "effector:youtrack.activate"} {
			if !containsEvent(log.snapshot(), event) {
				t.Errorf("missing lifecycle event %s in %v", event, log.snapshot())
			}
		}
		cancel(core.Stop{Signal: "SIGTERM"})
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		for _, event := range []string{"ingress.stop", "host.stop", "effector:youtrack.stop"} {
			if !containsEvent(log.snapshot(), event) {
				t.Errorf("missing drain event %s", event)
			}
		}
	})
}

func containsEvent(events []string, wanted string) bool {
	for _, event := range events {
		if event == wanted {
			return true
		}
	}
	return false
}

func TestIF21RoleProcessExit(t *testing.T) {
	t.Run("signal_drains_roles_before_connections_close", func(t *testing.T) {
		log := &eventLog{}
		role := newFakeRole("host", log)
		ctx, cancel := context.WithCancelCause(context.Background())
		process := newRoleProcess(roleProcessOptions{Roles: []roleService{role}, Closers: []func(){func() { log.add("nats.close") }}, Logger: slog.New(slog.DiscardHandler)})
		result := make(chan error, 1)
		go func() { result <- process.Run(ctx) }()
		waitCondition(t, time.Second, process.Ready, "host not ready")
		cancel(core.Stop{Signal: "SIGTERM"})
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		events := log.snapshot()
		if len(events) < 2 || events[len(events)-2] != "host.stop" || events[len(events)-1] != "nats.close" {
			t.Fatalf("stop order = %v", events)
		}
	})

	t.Run("signal_during_startup", func(t *testing.T) {
		log := &eventLog{}
		role := newFakeRole("host", log)
		role.startErr = context.Canceled
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(core.Stop{Signal: "SIGINT"})
		process := newRoleProcess(roleProcessOptions{Roles: []roleService{role}, Logger: slog.New(slog.DiscardHandler)})
		if err := process.Run(ctx); !errors.Is(err, host.ErrStoppedBeforeStart) {
			t.Fatalf("error = %v", err)
		}
	})
}

func TestIF22RoleTerminalFailure(t *testing.T) {
	t.Run("http_serve_loop_ends_unexpectedly", func(t *testing.T) {
		log := &eventLog{}
		role := newFakeRole("host", log)
		address := make(chan string, 1)
		process := newRoleProcess(roleProcessOptions{
			AdminListen: "127.0.0.1:0", Admin: http.NotFoundHandler(), Roles: []roleService{role}, Logger: slog.New(slog.DiscardHandler),
			Listen: func(network, _ string) (net.Listener, error) {
				listener, err := net.Listen(network, "127.0.0.1:0")
				if err != nil {
					return nil, err
				}
				address <- listener.Addr().String()
				return breakingListener{listener}, nil
			},
		})
		result := make(chan error, 1)
		go func() { result <- process.Run(context.Background()) }()
		waitCondition(t, time.Second, process.Ready, "process not ready")
		conn, err := net.DialTimeout("tcp", <-address, time.Second)
		if err == nil {
			_ = conn.Close()
		}
		var runErr *host.RunError
		if err := <-result; !errors.As(err, &runErr) {
			t.Fatalf("error = %T %v", err, err)
		}
	})

	t.Run("component_failure_after_readiness", func(t *testing.T) {
		log := &eventLog{}
		role := newFakeRole("host", log)
		process := newRoleProcess(roleProcessOptions{Roles: []roleService{role}, Logger: slog.New(slog.DiscardHandler)})
		result := make(chan error, 1)
		go func() { result <- process.Run(context.Background()) }()
		waitCondition(t, time.Second, process.Ready, "process not ready")
		role.errors <- errors.New("relay ended")
		var runErr *host.RunError
		if err := <-result; !errors.As(err, &runErr) || !strings.Contains(err.Error(), "relay ended") {
			t.Fatalf("error = %T %v", err, err)
		}
	})

	// IF-22 "Relay ends unexpectedly" on the production host composition: a
	// ready host's real outbox relay (the "outbox sweep" component running
	// outbox.Sweeper.Run) ends without a stop request because its outbox
	// bucket is gone, and the process exits 1 with the final record
	// "stopped on error" naming the outbox sweep. The relay notices on its
	// next scan, so this subtest waits one outbox.SweepInterval (30 s).
	t.Run("host_outbox_relay_ends_unexpectedly", func(t *testing.T) {
		server := testnats.Start(t)
		cfg := roleTestConfig(t, server.URL(), writeRoleProcess(t))
		var output lockedBuf
		logger := slog.New(slog.NewJSONHandler(&output, nil))
		code := make(chan int, 1)
		go func() { code <- runV2RolesWithSignals(cfg, []config.Role{config.RoleHost}, logger) }()
		admin := waitAdminAddress(t, &output, "admin")
		response := getEventually(t, "http://"+admin+"/readyz")
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("readyz = %d before the relay ended", response.StatusCode)
		}
		if err := server.JS("STREAM.DELETE.KV_aegis_outbox", nil, nil); err != nil {
			t.Fatalf("delete the outbox bucket: %v", err)
		}
		select {
		case got := <-code:
			if got != 1 {
				t.Fatalf("exit status = %d, want 1; output=%s", got, output.String())
			}
		case <-time.After(outbox.SweepInterval + 30*time.Second):
			t.Fatalf("the host kept running after its outbox relay ended: %s", output.String())
		}
		final := logcheck.Find(output.String(), "stopped on error")
		if len(final) != 1 || !strings.Contains(final[0].String("error"), "outbox sweep") {
			t.Fatalf("final records = %v, want one \"stopped on error\" naming the outbox sweep; output=%s", final, output.String())
		}
		if len(logcheck.Find(output.String(), "stopped")) != 0 {
			t.Fatalf("a terminal relay failure logged \"stopped\": %s", output.String())
		}
	})

	// A malformed max-delivery advisory makes the real scheduler bridge's
	// HandleData return a decode error. The advisorySource subscription then
	// ends, and componentSequence.Failures carries that unexpected end to the
	// role process without any test-only production hook.
	t.Run("host_advisory_bridge_ends_unexpectedly", func(t *testing.T) {
		server := testnats.Start(t)
		cfg := roleTestConfig(t, server.URL(), writeRoleProcess(t))
		var output lockedBuf
		logger := slog.New(slog.NewJSONHandler(&output, nil))
		code := make(chan int, 1)
		go func() { code <- runV2RolesWithSignals(cfg, []config.Role{config.RoleHost}, logger) }()
		admin := waitAdminAddress(t, &output, "admin")
		response := getEventually(t, "http://"+admin+"/readyz")
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("readyz = %d before the advisory bridge ended", response.StatusCode)
		}
		conn, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		subject := "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.AEGIS.store-get"
		if err := conn.Publish(subject, []byte(`{"stream":`)); err != nil {
			t.Fatalf("publish malformed advisory: %v", err)
		}
		if err := conn.FlushTimeout(5 * time.Second); err != nil {
			t.Fatalf("flush malformed advisory: %v", err)
		}
		assertComponentExit(t, &output, waitProcessExit(t, code, 30*time.Second, &output), "advisory bridge")
	})

	// Deleting one real durable core consumer ends its loop. coreService.Wait
	// returns the error so the host exits through the same componentSequence as
	// the bridge; a separate control below proves transient pulls still retry.
	t.Run("host_core_targets_end_unexpectedly", func(t *testing.T) {
		server := testnats.Start(t)
		cfg := roleTestConfig(t, server.URL(), writeRoleProcess(t))
		var output lockedBuf
		logger := slog.New(slog.NewJSONHandler(&output, nil))
		code := make(chan int, 1)
		go func() { code <- runV2RolesWithSignals(cfg, []config.Role{config.RoleHost}, logger) }()
		admin := waitAdminAddress(t, &output, "admin")
		response := getEventually(t, "http://"+admin+"/readyz")
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("readyz = %d before the core consumer failure", response.StatusCode)
		}
		consumerName := ""
		for _, registered := range registry.CoreManifests("host-1", buildVersion, time.Now()) {
			if registered.Target == "store" {
				manifest := effectorCoreManifest(registered)
				consumerName = coreOperationSpec("store", "get", manifest.Ops["get"]).Name
			}
		}
		if consumerName == "" {
			t.Fatal("store.get core consumer name not found")
		}

		deleteDeadline := time.Now().Add(10 * time.Second)
		for {
			err := server.DeleteConsumer("AEGIS", consumerName)
			if err == nil {
				break
			}
			select {
			case got := <-code:
				t.Fatalf("host exited before core consumer deletion with status %d: %s", got, output.String())
			default:
			}
			if time.Now().After(deleteDeadline) {
				t.Fatalf("delete core consumer %s: %v", consumerName, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
		assertComponentExit(t, &output, waitProcessExit(t, code, 30*time.Second, &output), "core targets")
	})

	t.Run("core_targets_retry_transient_receive_errors_and_cancel_cleanly", func(t *testing.T) {
		server := testnats.Start(t)
		ctx, cancel := context.WithCancel(context.Background())
		conn, err := natsx.Open(ctx, natsx.Config{URL: server.URL(), User: testnats.User, Password: testnats.Password,
			Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records", Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		var spec effector.ConsumerSpec
		for _, registered := range registry.CoreManifests("host-1", buildVersion, time.Now()) {
			if registered.Target == "store" {
				manifest := effectorCoreManifest(registered)
				spec = coreOperationSpec("store", "get", manifest.Ops["get"])
			}
		}
		if spec.Name == "" {
			t.Fatal("store.get core consumer spec not found")
		}
		if err := ensureEffectorConsumer(ctx, conn.JetStream(), "AEGIS", spec, false); err != nil {
			t.Fatal(err)
		}
		registryMetrics, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "host", Version: buildVersion}}})
		if err != nil {
			t.Fatal(err)
		}
		if err := registryMetrics.AllowOperation("store", "get"); err != nil {
			t.Fatal(err)
		}
		_ = registryMetrics.Allow("consumer", spec.Name)
		var output lockedBuf
		logger := slog.New(slog.NewJSONHandler(&output, nil))
		service := &coreTargetService{
			conn: conn, stream: "AEGIS", logger: logger, workers: make(map[string]context.CancelFunc),
			workerErrors: make(chan error, 1), metrics: registryMetrics.Role("host"),
		}
		release := make(chan struct{})
		close(release)
		if err := service.startConsumer(ctx, spec, &blockingCoreHandler{release: release}); err != nil {
			cancel()
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { result <- service.Wait(ctx) }()
		defer func() {
			cancel()
			service.Stop()
		}()

		server.Restart()
		waitCondition(t, 15*time.Second, func() bool {
			select {
			case err := <-result:
				t.Fatalf("transient receive failure ended core targets: %v", err)
			default:
			}
			return len(logcheck.Find(output.String(), "core consumer pull failed")) > 0
		}, "the real server restart produced no transient core receive failure: "+output.String())

		quiet := time.NewTimer(300 * time.Millisecond)
		ticker := time.NewTicker(10 * time.Millisecond)
		for running := true; running; {
			select {
			case err := <-result:
				quiet.Stop()
				ticker.Stop()
				t.Fatalf("core targets returned after a transient receive failure: %v", err)
			case <-ticker.C:
			case <-quiet.C:
				ticker.Stop()
				running = false
			}
		}

		cancel()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		ticker = time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case err := <-result:
				if err != nil {
					t.Fatalf("clean core-target cancellation returned %v", err)
				}
				return
			case <-ticker.C:
			case <-timer.C:
				t.Fatal("core targets did not stop after cancellation")
			}
		}
	})
}

func TestV2SignalName(t *testing.T) {
	if got := signalName(syscall.SIGTERM); got != "SIGTERM" {
		t.Fatalf("signalName = %s", got)
	}
}
