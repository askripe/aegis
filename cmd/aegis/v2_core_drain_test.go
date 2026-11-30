package main

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/testnats"
)

// causeCoreHandler blocks every delivery until release is closed or its
// context ends, then acknowledges it (released) or returns the context error.
type causeCoreHandler struct {
	started atomic.Int64
	acked   atomic.Int64
	release chan struct{}
	ended   chan error
}

func (h *causeCoreHandler) Handle(ctx context.Context, delivery effector.Delivery) error {
	h.started.Add(1)
	select {
	case <-h.release:
	case <-ctx.Done():
		h.ended <- context.Cause(ctx)
		return ctx.Err()
	}
	if err := delivery.Ack(ctx); err != nil {
		return err
	}
	h.acked.Add(1)
	h.ended <- nil
	return nil
}

// coreDrainSetup starts a NATS server and creates the store.get core
// consumer of the host; it returns the connection, the spec and the metrics.
func coreDrainSetup(t *testing.T) (*natsx.Conn, effector.ConsumerSpec, *metrics.Registry) {
	t.Helper()
	server := testnats.Start(t)
	conn, err := natsx.Open(context.Background(), natsx.Config{URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records", Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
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
	return conn, spec, registryMetrics
}

// TestF1069CoreTargetsDrainWithHost checks HST-6 as amended by P-117 for the
// core-target consumers served inside the host (F-1069): when the host stop
// begins, StopFetching ends the fetch loop before the drain, so a command
// published afterwards stays pending; a delivery whose handler is still
// running keeps its context, is counted by InFlight and is acknowledged once
// it finishes within host.drain; a handler still running when the drain ends
// sees its context cancelled with the drain's cause and is not logged as a
// settlement failure.
func TestF1069CoreTargetsDrainWithHost(t *testing.T) {
	setup := coreDrainSetup
	errDrain := errors.New("test: drain ended")

	t.Run("in_flight_handler_finishes_and_no_fetch_after_stop_began", func(t *testing.T) {
		conn, spec, registryMetrics := setup(t)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		work, workCancel := context.WithCancelCause(context.Background())
		service := &coreTargetService{conn: conn, stream: "AEGIS", logger: slog.New(slog.DiscardHandler),
			workers: make(map[string]context.CancelFunc), metrics: registryMetrics.Role("host")}
		service.SetWork(work)
		handler := &causeCoreHandler{release: make(chan struct{}), ended: make(chan error, 4)}
		defer service.Stop()
		// F-1129, F-1130: registered after service.Stop, so it runs first and
		// releases a still running handler before Stop waits for it.
		defer workCancel(nil)
		if err := service.startConsumer(ctx, spec, handler); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.JetStream().Publish(ctx, spec.FilterSubject, []byte(`{"n":1}`)); err != nil {
			t.Fatal(err)
		}
		waitCondition(t, 5*time.Second, func() bool { return handler.started.Load() == 1 }, "the first delivery did not start")

		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		service.StopFetching(stopCtx)
		if stopCtx.Err() != nil {
			t.Fatal("StopFetching did not return before its deadline")
		}
		if got := service.InFlight(); got != 1 {
			t.Fatalf("InFlight after StopFetching = %d, want 1", got)
		}
		if _, err := conn.JetStream().Publish(ctx, spec.FilterSubject, []byte(`{"n":2}`)); err != nil {
			t.Fatal(err)
		}
		consumer, err := conn.JetStream().Consumer(ctx, "AEGIS", spec.Name)
		if err != nil {
			t.Fatal(err)
		}
		// Three fetch wait windows (100 ms each) pass without a fetch.
		deadline := time.Now().Add(300 * time.Millisecond)
		for time.Now().Before(deadline) {
			info, err := consumer.Info(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if info.NumPending != 1 || info.NumAckPending != 1 || handler.started.Load() != 1 {
				t.Fatalf("after StopFetching pending=%d ack pending=%d started=%d; want 1, 1, 1 (no fetch after the stop began)",
					info.NumPending, info.NumAckPending, handler.started.Load())
			}
			time.Sleep(20 * time.Millisecond)
		}
		close(handler.release)
		select {
		case cause := <-handler.ended:
			if cause != nil {
				t.Fatalf("the in-flight handler lost its context after the fetching stopped: %v", cause)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the in-flight handler did not finish")
		}
		waitCondition(t, 5*time.Second, func() bool { return service.InFlight() == 0 }, "InFlight did not return to 0")
		if ackPending, pending := waitConsumerCounts(t, ctx, consumer, 0, 1); ackPending != 0 || pending != 1 {
			t.Fatalf("after the drain ack pending %d, pending %d; want 0 (acknowledged) and 1 (not fetched)", ackPending, pending)
		}
		if handler.acked.Load() != 1 || handler.started.Load() != 1 {
			t.Fatalf("acked %d, started %d; want 1 and 1", handler.acked.Load(), handler.started.Load())
		}
	})

	t.Run("terminal_consumer_error_is_reported_at_once_and_the_handler_drains", func(t *testing.T) {
		conn, spec, registryMetrics := setup(t)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		work, workCancel := context.WithCancelCause(context.Background())
		service := &coreTargetService{conn: conn, stream: "AEGIS", logger: slog.New(slog.DiscardHandler),
			workers: make(map[string]context.CancelFunc), workerErrors: make(chan error, 1), metrics: registryMetrics.Role("host")}
		service.SetWork(work)
		handler := &causeCoreHandler{release: make(chan struct{}), ended: make(chan error, 4)}
		defer service.Stop()
		// F-1129, F-1130: registered after service.Stop, so it runs first and
		// releases a still running handler before Stop waits for it.
		defer workCancel(nil)
		if err := service.startConsumer(ctx, spec, handler); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.JetStream().Publish(ctx, spec.FilterSubject, []byte(`{"n":1}`)); err != nil {
			t.Fatal(err)
		}
		waitCondition(t, 5*time.Second, func() bool { return handler.started.Load() == 1 }, "the delivery did not start")
		result := make(chan error, 1)
		runCtx, runCancel := context.WithCancel(context.Background())
		defer runCancel()
		go func() { result <- service.Wait(runCtx) }()
		if err := conn.JetStream().DeleteConsumer(ctx, "AEGIS", spec.Name); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-result:
			if err == nil {
				t.Fatal("Wait returned no error after the consumer was deleted")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the terminal consumer error was not reported while a handler was in flight")
		}
		select {
		case cause := <-handler.ended:
			t.Fatalf("the in-flight handler ended with the terminal error instead of the drain: %v", cause)
		case <-time.After(100 * time.Millisecond):
		}
		if got := service.InFlight(); got != 1 {
			t.Fatalf("InFlight after the terminal error = %d, want 1", got)
		}
		workCancel(errDrain)
		select {
		case cause := <-handler.ended:
			if !errors.Is(cause, errDrain) {
				t.Fatalf("handler cancellation cause = %v, want the end of the drain", cause)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the end of the drain did not cancel the handler")
		}
	})

	t.Run("drain_end_cancels_the_handler_without_a_failure_record", func(t *testing.T) {
		conn, spec, registryMetrics := setup(t)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		work, workCancel := context.WithCancelCause(context.Background())
		defer workCancel(nil)
		var output lockedBuf
		service := &coreTargetService{conn: conn, stream: "AEGIS", logger: slog.New(slog.NewJSONHandler(&output, nil)),
			workers: make(map[string]context.CancelFunc), metrics: registryMetrics.Role("host")}
		service.SetWork(work)
		handler := &causeCoreHandler{release: make(chan struct{}), ended: make(chan error, 4)}
		defer service.Stop()
		if err := service.startConsumer(ctx, spec, handler); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.JetStream().Publish(ctx, spec.FilterSubject, []byte(`{"n":1}`)); err != nil {
			t.Fatal(err)
		}
		waitCondition(t, 5*time.Second, func() bool { return handler.started.Load() == 1 }, "the delivery did not start")
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		service.StopFetching(stopCtx)
		select {
		case cause := <-handler.ended:
			t.Fatalf("the handler ended when the fetching stopped: %v", cause)
		case <-time.After(100 * time.Millisecond):
		}
		workCancel(errDrain)
		select {
		case cause := <-handler.ended:
			if !errors.Is(cause, errDrain) {
				t.Fatalf("handler cancellation cause = %v, want the end of the drain", cause)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the end of the drain did not cancel the handler")
		}
		waitCondition(t, 5*time.Second, func() bool { return service.InFlight() == 0 }, "InFlight did not return to 0")
		if records := logcheck.Find(output.String(), "core effect settlement failed"); len(records) != 0 {
			t.Fatalf("a handler ended by the drain was logged as a failure: %v", records)
		}
	})
}
