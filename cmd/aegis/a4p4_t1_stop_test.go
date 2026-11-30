package main

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
)

// TestF1126ProcessWaitsForTheEffectorSettlement proves EFC-16 on the real
// roleProcess (F-1126, P-155, owner answer E-73 to blocker F-1125, D-227): an attempt
// that ignores cancellation past the process drain is still negatively
// acknowledged (redelivered at once) and the effector's registry key is gone
// before the process runs its closers and before Run returns. Durations are
// scaled down: a 300 ms drain stands for the 25 s default.
func TestF1126ProcessWaitsForTheEffectorSettlement(t *testing.T) {
	started := make(chan struct{}, 1)
	var settled atomic.Bool
	handler := funcHandler(func(ctx context.Context, delivery effector.Delivery) error {
		started <- struct{}{}
		<-ctx.Done()
		ignored := time.NewTimer(500 * time.Millisecond)
		<-ignored.C
		settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		err := delivery.Nak(settleCtx, 0)
		settled.Store(err == nil)
		return err
	})
	rig, closers := buildStopRig(t, handler, false)
	var closedOnce sync.Once
	var atClose struct {
		settled bool
		keys    int
		ran     bool
	}
	record := func() {
		closedOnce.Do(func() {
			atClose.settled = settled.Load()
			atClose.keys = rig.registryKeys()
			atClose.ran = true
		})
	}
	// Closers run in reverse order: record runs before every role closer.
	// F-1134 (P-157, owner answer E-73 to blocker F-1133, D-229): the process log
	// goes to a buffer, so the record written after the drain is checked.
	sink := &lockedBuffer{}
	process := newRoleProcess(roleProcessOptions{
		Roles: []roleService{rig.role}, Closers: append(append([]func(){}, closers...), record),
		Drain: 300 * time.Millisecond, Logger: slog.New(slog.NewJSONHandler(sink, nil)),
	})
	runCtx, stop := context.WithCancel(context.Background())
	defer stop()
	runDone := make(chan error, 1)
	go func() { runDone <- process.Run(runCtx) }()
	waitCondition(t, 10*time.Second, func() bool { return rig.registryKeys() == 1 }, "the youtrack effector did not register")
	rig.publish("f1126-first")
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the attempt never started")
	}
	began := time.Now()
	stop()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run = %v, want nil after a stop signal", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not return")
	}
	elapsed := time.Since(began)
	if !atClose.ran {
		t.Fatal("the closers did not run")
	}
	if !atClose.settled {
		t.Fatalf("the closers ran %s after the stop before the cancelled attempt was negatively acknowledged", elapsed)
	}
	if atClose.keys != 0 {
		t.Fatalf("registry keys when the closers ran = %d, want 0", atClose.keys)
	}
	if elapsed < 500*time.Millisecond {
		t.Fatalf("Run returned after %s, before the attempt's 500 ms", elapsed)
	}
	requireSettlingRecord(t, sink, 1)
	rig.redeliveredAtOnce()
}

// postDrainRole is a role whose Stop keeps working after its context ended,
// as the host does on its post-drain grace, and records when it finished.
type postDrainRole struct {
	work     time.Duration
	finished atomic.Bool
}

func (r *postDrainRole) Start(context.Context) error { return nil }
func (r *postDrainRole) Activate() error             { return nil }
func (r *postDrainRole) Ready() bool                 { return true }
func (r *postDrainRole) Live() bool                  { return true }
func (r *postDrainRole) Errors() <-chan error        { return nil }
func (r *postDrainRole) Stop(ctx context.Context) error {
	<-ctx.Done()
	postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.work)
	defer cancel()
	<-postCtx.Done()
	r.finished.Store(true)
	return context.Cause(ctx)
}

// TestF1128ProcessWaitsForTheHostPostDrainSteps proves the process side of
// F-1128 (P-156, owner answer E-73 to blocker F-1127, D-228): when a role's Stop
// keeps working after the stop context ended (the host's pending flush,
// lease release and registry deletion on its post-drain grace), the process
// runs its closers, which close the NATS connections, only after that Stop
// returned.
func TestF1128ProcessWaitsForTheHostPostDrainSteps(t *testing.T) {
	role := &postDrainRole{work: 400 * time.Millisecond}
	var finishedAtClose atomic.Bool
	var closed atomic.Bool
	process := newRoleProcess(roleProcessOptions{
		Roles: []roleService{role},
		Closers: []func(){func() {
			finishedAtClose.Store(role.finished.Load())
			closed.Store(true)
		}},
		Drain: 200 * time.Millisecond, Logger: slog.New(slog.DiscardHandler),
	})
	runCtx, stop := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- process.Run(runCtx) }()
	waitCondition(t, 5*time.Second, process.Ready, "the process did not become ready")
	began := time.Now()
	stop()
	select {
	case <-runDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	elapsed := time.Since(began)
	if !closed.Load() || !finishedAtClose.Load() {
		t.Fatalf("closers ran=%v, role post-drain work finished when they ran=%v; want true, true", closed.Load(), finishedAtClose.Load())
	}
	if elapsed < 600*time.Millisecond || elapsed > 5*time.Second {
		t.Fatalf("Run took %s, want the 200 ms drain plus the 400 ms post-drain work", elapsed)
	}
}
