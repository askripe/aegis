package limiter

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestRLM_8_WaitingSignalWhen(t *testing.T) {
	t.Run("Deferral produces one signal before settlement", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("grafana.render_panel", 0.5, 2)))
		request := testAcquireRequest(clock, "render", KeyRequest{Key: "grafana.render_panel"})
		refusal := Refusal{Key: "grafana.render_panel", Keys: []string{"grafana.render_panel"}, Reason: ReasonLocalLimit, Wait: 9 * time.Second, ExpectedStart: clock.Now().Add(9 * time.Second), Policy: MustPolicy("grafana.render_panel", 0.5, 2)}
		waiting := testWaitingInput(clock, "render")
		result, err := l.HandleRefusal(context.Background(), request, AcquireResult{Refusal: &refusal, Decision: Decide(request, NewDeferRecord(), refusal, clock.Now()), Accounting: NewDeferRecord()}, &waiting)
		if err != nil || result.Decision.Kind != DecisionDefer {
			t.Fatalf("defer result = %+v, %v", result, err)
		}
		messages := publisher.Messages()
		if len(messages) != 1 || messages[0].id != "wait:render:1" {
			t.Fatalf("signals = %+v", messages)
		}
		var frame WaitingFrame
		if err := json.Unmarshal(messages[0].data, &frame); err != nil {
			t.Fatal(err)
		}
		if frame.Seq != 1 || frame.Deferrals != 1 {
			t.Fatalf("signal sequence/deferrals = %+v", frame)
		}
		record, _, err := l.LoadDefer(context.Background(), "render")
		if err != nil || record.Signals != 1 || record.Count != 1 {
			t.Fatalf("signal state = %+v, %v", record, err)
		}
	})

	t.Run("No signal for a short hold", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 1, 1, 0)
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 200, TSMS: clock.Now().UnixMilli(), RateMilli: 1000, Burst: 1, Writer: "seed"}, clock.Now())
		l, publisher, _ := newTestLimiter(t, rate, effects, clock, testManifest(policy))
		waiting := testWaitingInput(clock, "short")
		result, err := l.AcquireHeld(context.Background(), testAcquireRequest(clock, "short", KeyRequest{Key: "grafana.render_panel"}), nil, &waiting)
		if err != nil || result.Grant == nil {
			t.Fatalf("short hold = %+v, %v", result, err)
		}
		if len(publisher.Messages()) != 0 {
			t.Fatal("800ms hold emitted a signal with 2s threshold")
		}
	})

	t.Run("Not during reconciliation or after sent or done", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		for _, test := range []struct {
			name      string
			commandID string
			marker    string
			reconcile bool
			hadSent   bool
		}{
			{name: "reconcile grace", commandID: "c1", marker: "sent.c1", reconcile: true},
			{name: "sent exists", commandID: "c2", marker: "sent.c2"},
			{name: "done exists", commandID: "c3", marker: "done.c3"},
			{name: "sent deleted after 429", commandID: "c4", hadSent: true},
		} {
			t.Run(test.name, func(t *testing.T) {
				if test.marker != "" {
					effects.seed(t, test.marker, map[string]any{"v": 1}, clock.Now())
				}
				input := testWaitingInput(clock, test.commandID)
				input.Reason = ReasonUpstreamPause
				input.LimiterKeys = []string{"youtrack.write"}
				input.Policy = MustPolicy("youtrack.write", 2, 4)
				input.ExpectedStart = clock.Now().Add(30 * time.Second)
				input.Reconcile = test.reconcile
				input.HadSent = test.hadSent
				if l.EmitWaiting(context.Background(), input) {
					t.Fatal("forbidden waiting signal published")
				}
			})
		}
		if len(publisher.Messages()) != 0 {
			t.Fatalf("forbidden signals = %+v", publisher.Messages())
		}
	})

	t.Run("Five-second spacing and four-signal cap", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		first := clock.Now().Add(9 * time.Second)
		for i := 0; i < 6; i++ {
			input := testWaitingInput(clock, "spacing")
			input.NumDelivered = uint64(i + 1)
			input.Reason = ReasonUpstreamPause
			input.LimiterKeys = []string{"youtrack.write"}
			input.Policy = MustPolicy("youtrack.write", 2, 4)
			input.ExpectedStart = first.Add(time.Duration(i) * 6 * time.Second)
			if !l.EmitWaiting(context.Background(), input) && i < 4 {
				t.Fatalf("signal %d was suppressed", i+1)
			}
		}
		messages := publisher.Messages()
		if len(messages) != 4 {
			t.Fatalf("published %d signals, want cap 4", len(messages))
		}
		for i, message := range messages {
			if message.id != "wait:spacing:"+string(rune('1'+i)) {
				t.Fatalf("message %d id = %s", i, message.id)
			}
		}
		record, _, err := l.LoadDefer(context.Background(), "spacing")
		if err != nil || record.Signals != 4 {
			t.Fatalf("signal count = %+v, %v", record, err)
		}
	})

	t.Run("Spacing boundary is exactly five seconds", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		base := clock.Now().Add(10 * time.Second)
		for i, delta := range []time.Duration{0, 4999 * time.Millisecond, 5 * time.Second} {
			input := testWaitingInput(clock, "boundary")
			input.NumDelivered = uint64(i + 1)
			input.Reason = ReasonLocalLimit
			input.LimiterKeys = []string{"youtrack.write"}
			input.Policy = MustPolicy("youtrack.write", 2, 4)
			input.ExpectedStart = base.Add(delta)
			l.EmitWaiting(context.Background(), input)
		}
		if got := len(publisher.Messages()); got != 2 {
			t.Fatalf("spacing boundary publications = %d, want 2", got)
		}
	})

	t.Run("At most one attempt per delivery including delivery zero", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		input := testWaitingInput(clock, "once")
		input.NumDelivered = 0
		input.Reason = ReasonContention
		input.LimiterKeys = []string{"youtrack.write"}
		input.Policy = MustPolicy("youtrack.write", 2, 4)
		input.ExpectedStart = clock.Now().Add(9 * time.Second)
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatal("first delivery-zero signal was suppressed")
		}
		input.ExpectedStart = input.ExpectedStart.Add(20 * time.Second)
		if l.EmitWaiting(context.Background(), input) {
			t.Fatal("same delivery emitted twice")
		}
		if len(publisher.Messages()) != 1 {
			t.Fatalf("publications = %d", len(publisher.Messages()))
		}
	})

	t.Run("Command threshold precedence and zero disable", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		operation := 2 * time.Second
		option := 500
		input := testWaitingInput(clock, "threshold")
		input.OperationWaitSignalAfter = &operation
		input.WaitSignalAfterMS = &option
		input.Reason = ReasonLocalLimit
		input.LimiterKeys = []string{"youtrack.write"}
		input.Policy = MustPolicy("youtrack.write", 2, 4)
		input.ExpectedStart = clock.Now().Add(1200 * time.Millisecond)
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatal("500ms command option did not override 2s operation default")
		}
		zero := 0
		input.CommandID = "disabled"
		input.WaitSignalAfterMS = &zero
		input.ExpectedStart = clock.Now().Add(time.Minute)
		if l.EmitWaiting(context.Background(), input) || len(publisher.Messages()) != 1 {
			t.Fatal("zero command option did not disable waiting")
		}
	})

	t.Run("Signal state and publication failures do not change handling", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, logs := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		publisher.err = errors.New("loopback publish failure")
		request := testAcquireRequest(clock, "publish-failed", KeyRequest{Key: "youtrack.write"})
		refusal := Refusal{Key: "youtrack.write", Keys: []string{"youtrack.write"}, Reason: ReasonUpstreamPause, Wait: 9 * time.Second, ExpectedStart: clock.Now().Add(9 * time.Second), Policy: MustPolicy("youtrack.write", 2, 4)}
		waiting := testWaitingInput(clock, "publish-failed")
		result, err := l.HandleRefusal(context.Background(), request, AcquireResult{Refusal: &refusal, Decision: Decide(request, NewDeferRecord(), refusal, clock.Now()), Accounting: NewDeferRecord()}, &waiting)
		if err != nil || result.Decision.Kind != DecisionDefer || result.Decision.Deferral == nil || result.Decision.Deferral.Count != 1 {
			t.Fatalf("publish failure changed handling: %+v, %v", result, err)
		}
		if len(publisher.Messages()) != 0 || !strings.Contains(logs.String(), "rate_waiting_signal_publish_failed") {
			t.Fatalf("publish failure was not logged safely: %s", logs.String())
		}

		effects.seed(t, "defer.cas-failed", NewDeferRecord(), clock.Now())
		effects.queueUpdateError("defer.cas-failed", errors.New("loopback CAS write unavailable"))
		input := testWaitingInput(clock, "cas-failed")
		input.Reason = ReasonLocalLimit
		input.LimiterKeys = []string{"youtrack.write"}
		input.ExpectedStart = clock.Now().Add(9 * time.Second)
		if l.EmitWaiting(context.Background(), input) {
			t.Fatal("signal published after failed state CAS")
		}
	})

	t.Run("Upstream pause and local slot wait emit", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		manifest := RateManifest{Policies: youtrackTestPolicies(), PauseGroup: []string{"youtrack.read", "youtrack.write"}}
		l, publisher, _ := newTestLimiter(t, rate, effects, clock, manifest)
		waiting := testWaitingInput(clock, "pause-signal")
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"youtrack.write"}, StatusCode: 429, RetryAfter: "35", Waiting: &waiting}); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Messages()) != 1 {
			t.Fatalf("pause signals = %d", len(publisher.Messages()))
		}
		input := testWaitingInput(clock, "slot-signal")
		input.Reason = ReasonConcurrency
		input.LimiterKeys = []string{"youtrack.write"}
		input.Policy = MustPolicy("youtrack.write", 2, 4)
		input.SlotWait = 2500 * time.Millisecond
		input.ExpectedStart = clock.Now()
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatal("local execution-slot wait did not emit")
		}
	})

	t.Run("Concurrency signals still require canonical limiter keys", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		input := testWaitingInput(clock, "raw-slot-key")
		input.Reason = ReasonConcurrency
		input.LimiterKeys = []string{"ITI-42"}
		input.Policy = MustPolicy("youtrack.write", 2, 4)
		input.SlotWait = 3 * time.Second
		input.ExpectedStart = clock.Now()
		if l.EmitWaiting(context.Background(), input) {
			t.Fatal("concurrency signal bypassed limiter-key validation")
		}
		if len(publisher.Messages()) != 0 || !effects.absent("defer.raw-slot-key") {
			t.Fatal("invalid concurrency signal changed publication or signal state")
		}
	})

	t.Run("Granted and unknown decisions are not waiting causes", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		for _, kind := range []DecisionKind{DecisionGranted, DecisionKind("unknown")} {
			input := testWaitingInput(clock, "kind-"+string(kind))
			input.Kind = kind
			input.Reason = ReasonLocalLimit
			input.LimiterKeys = []string{"youtrack.write"}
			input.Policy = MustPolicy("youtrack.write", 2, 4)
			input.ExpectedStart = clock.Now().Add(9 * time.Second)
			if l.EmitWaiting(context.Background(), input) {
				t.Fatalf("decision %q emitted waiting", kind)
			}
		}
		if len(publisher.Messages()) != 0 {
			t.Fatal("non-waiting decision published")
		}
	})

	t.Run("Command taken after not_after is suppressed", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		input := testWaitingInput(clock, "late")
		input.Reason = ReasonLocalLimit
		input.LimiterKeys = []string{"youtrack.write"}
		input.ExpectedStart = clock.Now().Add(time.Minute)
		input.NotAfter = clock.Now().Add(-time.Second)
		input.TakenAt = clock.Now()
		if l.EmitWaiting(context.Background(), input) || len(publisher.Messages()) != 0 {
			t.Fatal("late command emitted waiting")
		}
	})
}
