package host

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
)

// TestHST6DeferredProcessStart checks HST-6 as amended by P-62 (owner answer
// E-49, F-995 (b)): at startup a consumer whose first pull is not held fails
// the start; for a type that becomes eligible while the host runs it is logged
// WARN `process start deferred` (type, consumer, error), the host stays ready
// and running, and the start is retried at the next registry update.
func TestHST6DeferredProcessStart(t *testing.T) {
	t.Run("startup_fails", func(t *testing.T) {
		fixture := newServiceFixture(t, nil)
		fixture.driver.setStartErr("proc-closure", &FirstFetchError{})
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		err = service.Start(context.Background())
		var startErr *StartError
		var fetchErr *FirstFetchError
		if !errors.As(err, &startErr) || !errors.As(err, &fetchErr) {
			t.Fatalf("Start = %T %v, want a StartError wrapping the first fetch error", err, err)
		}
	})

	t.Run("running_host_defers_and_retries", func(t *testing.T) {
		var output lockedBuffer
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
		fixture.driver.setStartErr("proc-enrich", &FirstFetchError{})
		fixture.registry.setAdmission("enrich", Admission{})
		fixture.registry.changed()
		waitCondition(t, 5*time.Second, func() bool {
			return len(logcheck.Find(output.String(), "process start deferred")) == 1
		}, "no process start deferred record: "+output.String())
		line := logcheck.Find(output.String(), "process start deferred")[0]
		if line.Level != "WARN" || line.String("type") != "enrich" || line.String("consumer") != "proc-enrich" ||
			line.String("error") != "host: start consumer proc-enrich: host: first process fetch was not held by the server" {
			t.Fatalf("deferred record = %v", line.Fields)
		}
		select {
		case err := <-service.Errors():
			t.Fatalf("a deferred start ended the host: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		if !service.Ready() || !service.Live() {
			t.Fatal("a deferred start changed readiness or liveness")
		}
		if _, ok := fixture.driver.consumer("proc-closure"); !ok {
			t.Fatal("the running type was stopped")
		}
		fixture.driver.setStartErr("proc-enrich", nil)
		fixture.registry.changed()
		waitCondition(t, 5*time.Second, func() bool {
			_, ok := fixture.driver.consumer("proc-enrich")
			return ok
		}, "the deferred type was not started at the next registry update")
	})

	t.Run("other_start_failure_still_ends_the_host", func(t *testing.T) {
		fixture := newServiceFixture(t, []Type{testType("enrich")})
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
		fixture.driver.setStartErr("proc-enrich", errors.New("consumer create refused"))
		fixture.registry.setAdmission("enrich", Admission{})
		fixture.registry.changed()
		select {
		case err := <-service.Errors():
			if !strings.Contains(err.Error(), "consumer create refused") {
				t.Fatalf("terminal error = %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a non-fetch start failure did not end the host")
		}
	})
}

// TestHST6DrainLetsHandlersFinish checks the host side of HST-6 as amended by
// P-117 (owner answer E-59, F-749 (c)): Stop ends the fetching first, the
// handlers of fetched deliveries keep their work context until they are done
// or host.drain ends, and only then are leases released; a handler still
// running at the end of the drain sees its work context cancelled.
func TestHST6DrainLetsHandlersFinish(t *testing.T) {
	start := func(t *testing.T, drain time.Duration, handler bus.Handler) (serviceFixture, *Service) {
		t.Helper()
		definition := testType("closure")
		definition.Handler = handler
		fixture := newServiceFixture(t, []Type{definition})
		fixture.opts.Host.Drain = drain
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
		return fixture, service
	}

	t.Run("handler_finishes_after_fetching_stopped", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		finished := make(chan error, 1)
		fixture, service := start(t, 5*time.Second, func(ctx context.Context, _ bus.Message) error {
			close(entered)
			<-release
			finished <- ctx.Err()
			return nil
		})
		consumer, _ := fixture.driver.consumer("proc-closure")
		go func() {
			handlerCtx, cancel := bus.HandlerContext(consumer.ctx)
			defer cancel()
			_ = consumer.handler(handlerCtx, fakeMessage{subject: "aegis.start.closure"})
		}()
		<-entered
		stopped := make(chan struct{})
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = service.Stop(ctx)
			close(stopped)
		}()
		waitCondition(t, time.Second, func() bool { return consumer.ctx.Err() != nil }, "Stop did not end the fetching")
		select {
		case <-stopped:
			t.Fatal("Stop returned while a handler was in flight")
		case <-time.After(100 * time.Millisecond):
		}
		for _, event := range fixture.log.snapshot() {
			if event == "registry.delete" || strings.HasSuffix(event, ".stop") {
				t.Fatalf("%s before the in-flight handler finished: %v", event, fixture.log.snapshot())
			}
		}
		close(release)
		if err := <-finished; err != nil {
			t.Fatalf("the handler's context ended before the drain: %v", err)
		}
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatal("Stop did not return after the handler finished")
		}
	})

	t.Run("drain_end_cancels_the_handler", func(t *testing.T) {
		entered := make(chan struct{})
		cause := make(chan error, 1)
		fixture, service := start(t, 200*time.Millisecond, func(ctx context.Context, _ bus.Message) error {
			close(entered)
			<-ctx.Done()
			cause <- context.Cause(ctx)
			return ctx.Err()
		})
		consumer, _ := fixture.driver.consumer("proc-closure")
		go func() {
			handlerCtx, cancel := bus.HandlerContext(consumer.ctx)
			defer cancel()
			_ = consumer.handler(handlerCtx, fakeMessage{subject: "aegis.start.closure"})
		}()
		<-entered
		began := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_ = service.Stop(ctx)
		select {
		case err := <-cause:
			if !errors.Is(err, errDrainEnded) {
				t.Fatalf("handler cancellation cause = %v, want the end of the drain", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the end of the drain did not cancel the handler")
		}
		if elapsed := time.Since(began); elapsed < 150*time.Millisecond {
			t.Fatalf("the handler was cancelled after %s, before host.drain", elapsed)
		}
	})
}

// TestHST6ReadinessWaitsForInitialView checks the first two sentences of
// HST-6 (F-966, F-967): a host whose registry watch has not delivered the
// initial view starts and activates, but is not ready and publishes no
// aegis.host.started; once the view is delivered it becomes ready and
// publishes the event exactly once.
func TestHST6ReadinessWaitsForInitialView(t *testing.T) {
	fixture := newServiceFixture(t, nil)
	fixture.registry.initial = make(chan struct{})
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
	if _, ok := fixture.driver.consumer("proc-closure"); !ok {
		t.Fatal("the type did not start before the initial view was delivered (REG-8)")
	}
	time.Sleep(50 * time.Millisecond)
	if service.Ready() {
		t.Fatal("ready before the initial view was delivered")
	}
	if published, calls := fixture.publisher.snapshot(); calls != 0 || len(published) != 0 {
		t.Fatalf("host.started published before the initial view: calls=%d", calls)
	}
	close(fixture.registry.initial)
	waitCondition(t, time.Second, service.Ready, "not ready after the initial view was delivered")
	waitCondition(t, time.Second, func() bool {
		published, _ := fixture.publisher.snapshot()
		return len(published) == 1
	}, "host.started was not published after the initial view")
	if err := service.Activate(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if published, calls := fixture.publisher.snapshot(); calls != 1 || len(published) != 1 || published[0].publication.Subject != "aegis.host.started" {
		t.Fatalf("host.started publications = %d (calls %d), want one", len(published), calls)
	}
}

// TestHST6StopBeforeInitialViewPublishesNothing: a host stopped before its
// initial view arrives never reports ready and never publishes host.started.
func TestHST6StopBeforeInitialViewPublishesNothing(t *testing.T) {
	fixture := newServiceFixture(t, nil)
	fixture.registry.initial = make(chan struct{})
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
	close(fixture.registry.initial)
	time.Sleep(20 * time.Millisecond)
	if service.Ready() {
		t.Fatal("a stopped host became ready")
	}
	if _, calls := fixture.publisher.snapshot(); calls != 0 {
		t.Fatalf("a host stopped before its initial view published host.started (%d calls)", calls)
	}
}
