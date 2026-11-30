package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/host"
	"github.com/nats-io/nats.go/jetstream"
)

var errInjectedLeadershipChange = errors.New("nats: leadership change")

// syntheticPullError, when set, is the text of the error a faultyConsumer
// returns while failAll is set.
var syntheticPullError atomic.Value

// faultyConsumer wraps a real JetStream consumer. The first batch that
// carries a message ends with errInjectedLeadershipChange after its messages
// (as a 409 status after some messages does); while failAll is set every
// Fetch fails at once.
type faultyConsumer struct {
	jetstream.Consumer
	injected *atomic.Bool
	failAll  *atomic.Bool
}

func (c faultyConsumer) Fetch(batch int, opts ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	if c.failAll.Load() {
		text, _ := syntheticPullError.Load().(string)
		if text == "" {
			text = "nats: synthetic pull failure"
		}
		return nil, errors.New(text)
	}
	inner, err := c.Consumer.Fetch(batch, opts...)
	if err != nil {
		return nil, err
	}
	out := &faultyBatch{inner: inner, messages: make(chan jetstream.Msg), injected: c.injected}
	go func() {
		defer close(out.messages)
		for message := range inner.Messages() {
			out.count++
			out.messages <- message
		}
	}()
	return out, nil
}

type faultyBatch struct {
	inner    jetstream.MessageBatch
	messages chan jetstream.Msg
	count    int
	injected *atomic.Bool
}

func (b *faultyBatch) Messages() <-chan jetstream.Msg { return b.messages }

func (b *faultyBatch) Error() error {
	if b.count > 0 && b.injected.CompareAndSwap(false, true) {
		return errInjectedLeadershipChange
	}
	return b.inner.Error()
}

// installFaultyConsumers makes every delivery source of the test pull through
// a faultyConsumer and returns its switches.
func installFaultyConsumers(t *testing.T) (injected, failAll *atomic.Bool) {
	t.Helper()
	injected, failAll = &atomic.Bool{}, &atomic.Bool{}
	previous := sourceConsumerHook
	sourceConsumerHook = func(consumer jetstream.Consumer) jetstream.Consumer {
		return faultyConsumer{Consumer: consumer, injected: injected, failAll: failAll}
	}
	t.Cleanup(func() { sourceConsumerHook = previous })
	return injected, failAll
}

// gateHandler acknowledges the first delivery at once and holds every later
// one until gate is closed.
type gateHandler struct {
	started atomic.Int64
	acked   atomic.Int64
	gate    chan struct{}
}

func (h *gateHandler) Handle(ctx context.Context, delivery effector.Delivery) error {
	if h.started.Add(1) > 1 {
		select {
		case <-h.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := delivery.Ack(context.WithoutCancel(ctx)); err != nil {
		return err
	}
	h.acked.Add(1)
	return nil
}

// TestF1140CoreDeliveriesReturnedWithFetchErrorStart proves PRIM-13 for the
// core-target loop (F-1140): a delivery that Receive returns together with an
// error is handled and settled, and its slot is returned, so afterwards the
// full configured concurrency runs at once.
func TestF1140CoreDeliveriesReturnedWithFetchErrorStart(t *testing.T) {
	injected, _ := installFaultyConsumers(t)
	conn, spec, registryMetrics := coreDrainSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	work, workCancel := context.WithCancelCause(context.Background())
	service := &coreTargetService{conn: conn, stream: "AEGIS", logger: slog.New(slog.DiscardHandler),
		workers: make(map[string]context.CancelFunc), workerErrors: make(chan error, 1), metrics: registryMetrics.Role("host")}
	service.SetWork(work)
	handler := &gateHandler{gate: make(chan struct{})}
	defer service.Stop()
	defer workCancel(nil)
	defer close(handler.gate)
	if err := service.startConsumer(ctx, spec, handler); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.JetStream().Publish(ctx, spec.FilterSubject, []byte(`{"n":0}`)); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 5*time.Second, func() bool { return handler.acked.Load() == 1 },
		"the delivery returned together with a fetch error was not handled and settled")
	if !injected.Load() {
		t.Fatal("no fetch ended with the injected error")
	}
	for n := 1; n <= spec.Concurrency; n++ {
		if _, err := conn.JetStream().Publish(ctx, spec.FilterSubject, []byte(fmt.Sprintf(`{"n":%d}`, n))); err != nil {
			t.Fatal(err)
		}
	}
	waitCondition(t, 5*time.Second, func() bool { return handler.started.Load() == int64(1+spec.Concurrency) },
		"a slot stayed lost after the delivery returned with a fetch error")
}

// TestF1139EffectorDeliveriesReturnedWithFetchErrorStart proves PRIM-13 for
// the effector consume loop (F-1139) on the production youtrack effector
// role: a delivery that Receive returns together with an error is handled and
// settled, and its slot is returned, so afterwards the full configured
// concurrency of the operation runs at once.
func TestF1139EffectorDeliveriesReturnedWithFetchErrorStart(t *testing.T) {
	injected, _ := installFaultyConsumers(t)
	handler := &gateHandler{gate: make(chan struct{})}
	rig, runDone := runEffectorProcess(t, handler, 500*time.Millisecond, nil)
	defer close(handler.gate)
	rig.publish("f1139-0")
	waitCondition(t, 5*time.Second, func() bool { return handler.acked.Load() == 1 },
		"the delivery returned together with a fetch error was not handled and settled")
	if !injected.Load() {
		t.Fatal("no fetch ended with the injected error")
	}
	spec := effector.OperationConsumerSpec("youtrack", "get_issue", rig.role.implementation.Manifest().Ops["get_issue"])
	slots := rig.role.effectorCfg.Concurrency("get_issue", spec.Concurrency)
	for n := 1; n <= slots; n++ {
		rig.publish(fmt.Sprintf("f1139-%d", n))
	}
	waitCondition(t, 5*time.Second, func() bool { return handler.started.Load() == int64(1+slots) },
		"a slot stayed lost after the delivery returned with a fetch error")
	select {
	case err := <-runDone:
		t.Fatalf("the process stopped: %v", err)
	default:
	}
}

// recordingHandler keeps every log record.
type recordingHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *recordingHandler) Handle(_ context.Context, record slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, record.Clone())
	return nil
}
func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

// pullFailures counts WARN `effector consumer pull failed` per consumer.
func (h *recordingHandler) pullFailures() map[string]int {
	h.mu.Lock()
	defer h.mu.Unlock()
	counts := map[string]int{}
	for _, record := range h.records {
		if record.Message != "effector consumer pull failed" || record.Level != slog.LevelWarn {
			continue
		}
		consumer := ""
		record.Attrs(func(attr slog.Attr) bool {
			if attr.Key == "consumer" {
				consumer = attr.Value.String()
			}
			return true
		})
		counts[consumer]++
	}
	return counts
}

// TestF1144EffectorPullFailureRateLimited checks P-152 (owner answer E-72
// (a) to blocker F-1143, D-232) on the production youtrack effector role: while
// every pull fails with the same error, each operation consumer logs WARN
// `effector consumer pull failed` with its `consumer` once, not on every
// 100 ms retry; a changed error and the first failure after a pull
// that returned a delivery are logged at once (F-1149).
func TestF1144EffectorPullFailureRateLimited(t *testing.T) {
	_, failAll := installFaultyConsumers(t)
	syntheticPullError.Store("")
	t.Cleanup(func() { syntheticPullError.Store("") })
	logs := &recordingHandler{}
	var acked atomic.Int64
	rig, runDone := runEffectorProcess(t, funcHandler(func(ctx context.Context, delivery effector.Delivery) error {
		if err := delivery.Ack(ctx); err != nil {
			return err
		}
		acked.Add(1)
		return nil
	}), 500*time.Millisecond, slog.New(logs))
	failAll.Store(true)
	const consumerName = "eff-youtrack-get_issue"
	waitCondition(t, 5*time.Second, func() bool { return logs.pullFailures()[consumerName] >= 1 },
		"the failing pull of "+consumerName+" was not logged")
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		for consumer, count := range logs.pullFailures() {
			if consumer == "" {
				t.Fatal("effector consumer pull failed carries no consumer attribute")
			}
			if count > 1 {
				t.Fatalf("consumer %s logged %d pull failures for one steady error, want 1", consumer, count)
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	// A changed error is logged at once (F-1149).
	syntheticPullError.Store("nats: synthetic pull failure, changed")
	waitCondition(t, time.Second, func() bool { return logs.pullFailures()[consumerName] == 2 },
		"the changed pull error of "+consumerName+" was not logged at once")
	// After a pull that returned a delivery the next failure, with the same
	// text as the last logged one, is logged at once (F-1149).
	failAll.Store(false)
	rig.publish("f1149-0")
	waitCondition(t, 5*time.Second, func() bool { return acked.Load() == 1 },
		"the command published after the failures was not acknowledged")
	failAll.Store(true)
	waitCondition(t, 2*time.Second, func() bool { return logs.pullFailures()[consumerName] == 3 },
		"the pull failure after a delivering pull of "+consumerName+" was not logged at once")
	failAll.Store(false)
	select {
	case err := <-runDone:
		t.Fatalf("the process stopped: %v", err)
	default:
	}
}

// TestF1145EffectorFailureStopDoesNotWaitForBackgroundLoops proves EFC-16 on
// a failure stop (F-1145) with the default effectorSettlementGrace: after a
// terminal consumer failure with no attempt in flight, Run returns
// *host.RunError well within the stop drain, and the registry key is deleted.
func TestF1145EffectorFailureStopDoesNotWaitForBackgroundLoops(t *testing.T) {
	const consumerName = "eff-youtrack-get_issue"
	rig, runDone := runEffectorProcess(t, funcHandler(func(ctx context.Context, delivery effector.Delivery) error {
		return delivery.Ack(ctx)
	}), 5*time.Second, nil)
	consumer, err := rig.checkConn.JetStream().Consumer(context.Background(), "AEGIS", consumerName)
	if err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 5*time.Second, func() bool {
		info, err := consumer.Info(context.Background())
		return err == nil && info.NumWaiting > 0
	}, "the idle consume loop had no pull outstanding")
	deleted := time.Now()
	if err := rig.checkConn.JetStream().DeleteConsumer(context.Background(), "AEGIS", consumerName); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-runDone:
		if elapsed := time.Since(deleted); elapsed > 2*time.Second {
			t.Fatalf("Run returned %s after the deletion, want under 2 s with a 5 s drain", elapsed)
		}
		var runErr *host.RunError
		if !errors.As(err, &runErr) || !strings.Contains(err.Error(), consumerName) {
			t.Fatalf("Run = %v, want *host.RunError naming %s", err, consumerName)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Run did not return after the terminal consumer failure")
	}
	if got := rig.registryKeys(); got != 0 {
		t.Fatalf("%d registry keys left after the failure stop, want 0", got)
	}
}

// runEffectorProcess runs the production youtrack effector role in the real
// roleProcess with the given drain and, when logger is not nil, that role
// logger; it returns once the process is ready.
func runEffectorProcess(t *testing.T, handler deliveryHandler, drain time.Duration, logger *slog.Logger) (*stopRig, chan error) {
	t.Helper()
	rig, closers := buildStopRig(t, handler, false)
	if logger != nil {
		rig.role.logger = logger
	}
	process := newRoleProcess(roleProcessOptions{
		Roles: []roleService{rig.role}, Closers: closers,
		Drain: drain, Logger: slog.New(slog.DiscardHandler),
	})
	runCtx, stop := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		runDone <- process.Run(runCtx)
		close(finished)
	}()
	t.Cleanup(func() {
		stop()
		select {
		case <-finished:
		case <-time.After(30 * time.Second):
		}
	})
	waitCondition(t, 10*time.Second, func() bool { return rig.registryKeys() == 1 }, "the youtrack effector did not register")
	waitCondition(t, 10*time.Second, process.Ready, "the process did not become ready")
	return rig, runDone
}
