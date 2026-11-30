package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/host"
	"github.com/nats-io/nats.go/jetstream"
)

// TestF1135EffectorConsumerDeletedStopsTheProcess proves IF-22 for the
// effector consume loop (F-1135) on the production youtrack effector role run
// by the real roleProcess: when an operation consumer is deleted after
// readiness, the role reports a terminal error naming the consumer and Run
// returns *host.RunError (exit 1 and `stopped on error` in main) within a
// bounded wait, both when a pull is outstanding at the deletion ("409
// Consumer Deleted") and when every slot holds an attempt, so no pull is
// outstanding and the next pull is answered "503 No Responders".
func TestF1135EffectorConsumerDeletedStopsTheProcess(t *testing.T) {
	const consumerName = "eff-youtrack-get_issue"
	run := func(t *testing.T, handler deliveryHandler) (*stopRig, chan error) {
		t.Helper()
		rig, closers := buildStopRig(t, handler, false)
		process := newRoleProcess(roleProcessOptions{
			Roles: []roleService{rig.role}, Closers: closers,
			Drain: 500 * time.Millisecond, Logger: slog.New(slog.DiscardHandler),
		})
		runCtx, stop := context.WithCancel(context.Background())
		t.Cleanup(stop)
		runDone := make(chan error, 1)
		go func() { runDone <- process.Run(runCtx) }()
		waitCondition(t, 10*time.Second, func() bool { return rig.registryKeys() == 1 }, "the youtrack effector did not register")
		waitCondition(t, 10*time.Second, process.Ready, "the process did not become ready")
		return rig, runDone
	}
	expectRunError := func(t *testing.T, runDone chan error) {
		t.Helper()
		select {
		case err := <-runDone:
			var runErr *host.RunError
			if !errors.As(err, &runErr) {
				t.Fatalf("Run = %v, want *host.RunError", err)
			}
			if !strings.Contains(err.Error(), consumerName) {
				t.Fatalf("Run = %v, want the error to name %s", err, consumerName)
			}
			if !errors.Is(err, jetstream.ErrConsumerDeleted) && !errors.Is(err, jetstream.ErrConsumerNotFound) {
				t.Fatalf("Run = %v, want the consumer-deleted or consumer-not-found terminal error", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the deletion of the effector consumer was not reported as a terminal error")
		}
	}

	t.Run("pull_outstanding", func(t *testing.T) {
		rig, runDone := run(t, funcHandler(func(ctx context.Context, delivery effector.Delivery) error {
			return delivery.Ack(ctx)
		}))
		consumer, err := rig.checkConn.JetStream().Consumer(context.Background(), "AEGIS", consumerName)
		if err != nil {
			t.Fatal(err)
		}
		waitCondition(t, 5*time.Second, func() bool {
			info, err := consumer.Info(context.Background())
			return err == nil && info.NumWaiting > 0
		}, "the idle consume loop had no pull outstanding")
		if err := rig.checkConn.JetStream().DeleteConsumer(context.Background(), "AEGIS", consumerName); err != nil {
			t.Fatal(err)
		}
		expectRunError(t, runDone)
	})

	t.Run("every_slot_holds_an_attempt", func(t *testing.T) {
		release := make(chan struct{})
		var started atomic.Int64
		rig, runDone := run(t, funcHandler(func(ctx context.Context, delivery effector.Delivery) error {
			started.Add(1)
			<-release
			return delivery.Ack(context.WithoutCancel(ctx))
		}))
		spec := effector.OperationConsumerSpec("youtrack", "get_issue", rig.role.implementation.Manifest().Ops["get_issue"])
		slots := rig.role.effectorCfg.Concurrency("get_issue", spec.Concurrency)
		if slots < 1 {
			t.Fatalf("get_issue concurrency = %d", slots)
		}
		for n := 0; n < slots; n++ {
			rig.publish(fmt.Sprintf("f1135-slot-%d", n))
		}
		waitCondition(t, 10*time.Second, func() bool { return started.Load() == int64(slots) }, "not every slot got a running attempt")
		consumer, err := rig.checkConn.JetStream().Consumer(context.Background(), "AEGIS", consumerName)
		if err != nil {
			t.Fatal(err)
		}
		// Every slot is held, so the consume loop waits for a free slot and
		// has no pull outstanding once the last one expired (100 ms).
		waitCondition(t, 5*time.Second, func() bool {
			info, err := consumer.Info(context.Background())
			return err == nil && info.NumWaiting == 0
		}, "a pull stayed outstanding while every slot held an attempt")
		if err := rig.checkConn.JetStream().DeleteConsumer(context.Background(), "AEGIS", consumerName); err != nil {
			t.Fatal(err)
		}
		close(release)
		expectRunError(t, runDone)
	})
}
