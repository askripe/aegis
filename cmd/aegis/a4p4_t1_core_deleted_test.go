package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestF1129CoreConsumerDeletedWhileNoPullIsOutstanding proves the cause of
// the late terminal error of F-1129: when a core consumer is deleted while
// its fetch loop has no pull request outstanding (every slot is held by a
// running handler), the server sends no "409 Consumer Deleted"; the next pull
// is answered "503 No Responders". The loop now confirms the consumer's
// absence and reports the terminal error at once (IF-22) instead of retrying
// the pull as a transient failure.
func TestF1129CoreConsumerDeletedWhileNoPullIsOutstanding(t *testing.T) {
	conn, spec, registryMetrics := coreDrainSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	work, workCancel := context.WithCancelCause(context.Background())
	service := &coreTargetService{conn: conn, stream: "AEGIS", logger: slog.New(slog.DiscardHandler),
		workers: make(map[string]context.CancelFunc), workerErrors: make(chan error, 1), metrics: registryMetrics.Role("host")}
	service.SetWork(work)
	handler := &causeCoreHandler{release: make(chan struct{}), ended: make(chan error, 8)}
	defer service.Stop()
	defer workCancel(nil)
	if spec.Concurrency < 1 {
		t.Fatalf("store.get concurrency = %d", spec.Concurrency)
	}
	if err := service.startConsumer(ctx, spec, handler); err != nil {
		t.Fatal(err)
	}
	for n := 0; n < spec.Concurrency; n++ {
		if _, err := conn.JetStream().Publish(ctx, spec.FilterSubject, []byte(fmt.Sprintf(`{"n":%d}`, n))); err != nil {
			t.Fatal(err)
		}
	}
	waitCondition(t, 5*time.Second, func() bool { return handler.started.Load() == int64(spec.Concurrency) },
		"not every slot got a running handler")
	result := make(chan error, 1)
	runCtx, runCancel := context.WithCancel(context.Background())
	defer runCancel()
	go func() { result <- service.Wait(runCtx) }()
	if err := conn.JetStream().DeleteConsumer(ctx, "AEGIS", spec.Name); err != nil {
		t.Fatal(err)
	}
	close(handler.release)
	select {
	case err := <-result:
		if !errors.Is(err, jetstream.ErrConsumerNotFound) {
			t.Fatalf("Wait = %v, want the consumer-not-found terminal error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the deletion of a consumer with no pull outstanding was not reported as a terminal error")
	}
}
