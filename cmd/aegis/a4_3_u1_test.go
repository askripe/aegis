package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

// stopRig is one youtrack effector role built as the process builds it, with
// the get_issue handler replaced by a test handler, and a second connection
// to publish commands and read the registry.
type stopRig struct {
	t         *testing.T
	server    *testnats.Server
	role      *effectorRole
	checkConn *natsx.Conn
	registry  store.Store
	parent    context.Context
	cancel    context.CancelFunc
}

func newStopRig(t *testing.T, handler deliveryHandler) *stopRig {
	t.Helper()
	rig, _ := buildStopRig(t, handler, true)
	if err := rig.role.Start(rig.parent); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 10*time.Second, func() bool { return rig.registryKeys() == 1 }, "the youtrack effector did not register")
	return rig
}

// buildStopRig builds the rig without starting the role. With ownClosers the
// role's closers run at the test's cleanup; otherwise they are returned for
// the caller (a roleProcess) to run.
func buildStopRig(t *testing.T, handler deliveryHandler, ownClosers bool) (*stopRig, []func()) {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case "/api/admin/projects/OPS/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Aegis ID"}}]`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	service, closers, err := buildV2Effector(context.Background(), cfg, config.EffectorRole("youtrack"), "yt-a43", slog.New(slog.DiscardHandler), zzObservability(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	if ownClosers {
		t.Cleanup(func() {
			for _, closeFn := range closers {
				closeFn()
			}
		})
	}
	role := service.(*effectorRole)
	role.handlers = map[string]deliveryHandler{"get_issue": handler}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(checkConn.Close)
	registry, err := checkConn.Store(store.KindRegistry)
	if err != nil {
		t.Fatal(err)
	}
	parent, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &stopRig{t: t, server: server, role: role, checkConn: checkConn, registry: registry, parent: parent, cancel: cancel}, closers
}

func (r *stopRig) registryKeys() int {
	entries, err := store.List(context.Background(), r.registry, "eff.youtrack.")
	if err != nil {
		return -1
	}
	return len(entries)
}

func (r *stopRig) publish(cmdID string) {
	r.t.Helper()
	now := time.Now().UTC()
	command := effector.Command{V: 1, Kind: "command", CmdID: cmdID, EffectKey: cmdID + "-effect", Corr: cmdID + "-corr",
		Target: "youtrack", Op: "get_issue", Caller: effector.Caller{Type: "ticket", PID: "a43-pid", Slot: "read", Gen: 1},
		ReplyTo: "aegis.res.ticket", Args: map[string]any{"issue": "OPS-1"},
		IssuedAt: now, NotAfter: now.Add(time.Hour), Retry: effector.Retry{MaxAttempts: 2, Backoff: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond}}
	encoded, err := effector.EncodeCommand(command)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.cmd.youtrack.get_issue", MsgID: "cmd:" + cmdID, Data: encoded}); err != nil {
		r.t.Fatal(err)
	}
}

// redeliveredAtOnce proves that the one delivery of the get_issue consumer
// was negatively acknowledged: it fetches it again on the check connection
// within 3 s, far below the consumer's AckWait, and finds it on its second
// delivery. Without a NAK the server would redeliver it only after AckWait.
func (r *stopRig) redeliveredAtOnce() {
	r.t.Helper()
	var info struct {
		Config struct {
			AckWait time.Duration `json:"ack_wait"`
		} `json:"config"`
	}
	if err := r.server.JS("CONSUMER.INFO.AEGIS.eff-youtrack-get_issue", nil, &info); err != nil {
		r.t.Fatal(err)
	}
	if info.Config.AckWait < 10*time.Second {
		r.t.Fatalf("consumer AckWait = %s, want at least 10 s for this check", info.Config.AckWait)
	}
	consumer, err := r.checkConn.JetStream().Consumer(context.Background(), "AEGIS", "eff-youtrack-get_issue")
	if err != nil {
		r.t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(300*time.Millisecond))
		if err != nil {
			r.t.Fatal(err)
		}
		for message := range batch.Messages() {
			metadata, err := message.Metadata()
			if err != nil {
				r.t.Fatal(err)
			}
			_ = message.Ack()
			if metadata.NumDelivered != 2 {
				r.t.Fatalf("redelivery NumDelivered = %d, want 2", metadata.NumDelivered)
			}
			return
		}
	}
	r.t.Fatal("the delivery was not redelivered at once: it was not negatively acknowledged")
}

// funcHandler adapts a function to deliveryHandler.
type funcHandler func(context.Context, effector.Delivery) error

func (f funcHandler) Handle(ctx context.Context, delivery effector.Delivery) error {
	return f(ctx, delivery)
}

// TestF1119EffectorStopSettlesAfterTheStopContextEnds proves EFC-16 for an
// effector-only process whose stop context (the 25 s default drain) ends
// before an attempt settles (F-1119): Stop still cancels the attempt, waits
// for its negative acknowledgement within the settlement grace and deletes
// the registry key on a context that ignores the ended stop context; it
// returns the stop context's cause. Durations are scaled down: a 300 ms stop
// context stands for the 25 s drain.
func TestF1119EffectorStopSettlesAfterTheStopContextEnds(t *testing.T) {
	t.Run("attempt_that_ignores_cancellation_for_a_while_is_naked_before_stop_returns", func(t *testing.T) {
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
		rig := newStopRig(t, handler)
		rig.publish("f1119-first")
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatal("the attempt never started")
		}
		rig.cancel()
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancelStop()
		began := time.Now()
		err := rig.role.Stop(stopCtx)
		elapsed := time.Since(began)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Stop = %v, want the stop context's cause", err)
		}
		if !settled.Load() {
			t.Fatalf("Stop returned after %s before the cancelled attempt settled", elapsed)
		}
		if keys := rig.registryKeys(); keys != 0 {
			t.Fatalf("registry keys after Stop = %d, want 0", keys)
		}
		if elapsed < 500*time.Millisecond || elapsed > 5*time.Second {
			t.Fatalf("Stop took %s, want the attempt's 500 ms plus little", elapsed)
		}
		rig.redeliveredAtOnce()
	})
	t.Run("attempt_that_never_returns_is_bounded_by_the_settlement_grace", func(t *testing.T) {
		previous := effectorSettlementGrace
		effectorSettlementGrace = 400 * time.Millisecond
		t.Cleanup(func() { effectorSettlementGrace = previous })
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		handler := funcHandler(func(ctx context.Context, delivery effector.Delivery) error {
			started <- struct{}{}
			<-release
			return delivery.Nak(context.WithoutCancel(ctx), 0)
		})
		rig := newStopRig(t, handler)
		defer close(release)
		rig.publish("f1119-stuck")
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatal("the attempt never started")
		}
		rig.cancel()
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancelStop()
		began := time.Now()
		err := rig.role.Stop(stopCtx)
		elapsed := time.Since(began)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Stop = %v, want the stop context's cause", err)
		}
		if elapsed < 700*time.Millisecond || elapsed > 5*time.Second {
			t.Fatalf("Stop took %s, want the 300 ms stop context plus the 400 ms settlement grace", elapsed)
		}
		if keys := rig.registryKeys(); keys != 0 {
			t.Fatalf("registry keys after Stop = %d, want 0 (deregistration on its own grace)", keys)
		}
	})
}

// TestF1096EffectorStopWaitsForTheConsumeLoops proves that Stop counts the
// attempts only after the consume loops have returned (F-1096): a batch whose
// fetch returns after the stop began starts no attempt and is negatively
// acknowledged before Stop returns, and a batch that passed the stop check
// just before the fetch was cancelled runs its attempt on a live attempt
// context and settles before Stop returns and the registry key is deleted.
func TestF1096EffectorStopWaitsForTheConsumeLoops(t *testing.T) {
	// setHook holds the first non-empty batch at stage until the fetch
	// context ends; with cancelled and hold set it then reports that and
	// keeps the batch until hold is closed.
	setHook := func(t *testing.T, stage string, reached, cancelled chan<- struct{}, hold <-chan struct{}) {
		var once sync.Once
		previous := effectorBatchHook
		effectorBatchHook = func(ctx context.Context, at string, size int) {
			if at != stage || size == 0 {
				return
			}
			once.Do(func() {
				reached <- struct{}{}
				<-ctx.Done()
				if cancelled != nil {
					cancelled <- struct{}{}
					<-hold
				}
			})
		}
		t.Cleanup(func() { effectorBatchHook = previous })
	}
	t.Run("batch_returned_after_the_stop_began_starts_no_attempt", func(t *testing.T) {
		reached := make(chan struct{}, 1)
		cancelled := make(chan struct{}, 1)
		hold := make(chan struct{})
		setHook(t, effectorBatchReceived, reached, cancelled, hold)
		var attempts atomic.Int64
		rig := newStopRig(t, funcHandler(func(ctx context.Context, delivery effector.Delivery) error {
			attempts.Add(1)
			return delivery.Ack(ctx)
		}))
		rig.publish("f1096-late")
		select {
		case <-reached:
		case <-time.After(10 * time.Second):
			t.Fatal("the batch never reached the consume loop")
		}
		stopDone := make(chan error, 1)
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelStop()
		go func() { stopDone <- rig.role.Stop(stopCtx) }()
		select {
		case <-cancelled:
		case <-time.After(10 * time.Second):
			t.Fatal("Stop did not cancel the fetch")
		}
		rig.cancel()
		select {
		case err := <-stopDone:
			t.Fatalf("Stop returned %v while a consume loop still held a fetched batch", err)
		case <-time.After(300 * time.Millisecond):
		}
		close(hold)
		select {
		case err := <-stopDone:
			if err != nil {
				t.Fatalf("Stop = %v, want nil", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Stop did not return")
		}
		if attempts.Load() != 0 {
			t.Fatalf("attempts = %d, want 0 for a batch fetched after the stop began", attempts.Load())
		}
		if keys := rig.registryKeys(); keys != 0 {
			t.Fatalf("registry keys after Stop = %d, want 0", keys)
		}
		rig.redeliveredAtOnce()
	})
	t.Run("batch_accepted_before_the_stop_settles_before_stop_returns", func(t *testing.T) {
		reached := make(chan struct{}, 1)
		setHook(t, effectorBatchAccepted, reached, nil, nil)
		attemptStarted := make(chan bool, 1)
		release := make(chan struct{})
		var finished atomic.Bool
		rig := newStopRig(t, funcHandler(func(ctx context.Context, delivery effector.Delivery) error {
			attemptStarted <- ctx.Err() == nil
			<-release
			err := delivery.Ack(ctx)
			finished.Store(true)
			return err
		}))
		rig.publish("f1096-accepted")
		select {
		case <-reached:
		case <-time.After(10 * time.Second):
			t.Fatal("the batch never passed the stop check")
		}
		stopDone := make(chan error, 1)
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelStop()
		go func() { stopDone <- rig.role.Stop(stopCtx) }()
		select {
		case live := <-attemptStarted:
			if !live {
				t.Fatal("the attempt started on a cancelled attempt context")
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the accepted attempt never started")
		}
		select {
		case err := <-stopDone:
			t.Fatalf("Stop returned %v while the accepted attempt was still running", err)
		default:
		}
		if keys := rig.registryKeys(); keys != 1 {
			t.Fatalf("registry keys while the attempt runs = %d, want 1", keys)
		}
		close(release)
		rig.cancel()
		select {
		case err := <-stopDone:
			if err != nil {
				t.Fatalf("Stop = %v, want nil", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Stop did not return")
		}
		if !finished.Load() {
			t.Fatal("Stop returned before the accepted attempt settled")
		}
		if keys := rig.registryKeys(); keys != 0 {
			t.Fatalf("registry keys after Stop = %d, want 0", keys)
		}
	})
}
