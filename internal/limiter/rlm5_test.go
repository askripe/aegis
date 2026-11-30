package limiter

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestRLM_5_HoldDeferOrRefuse(t *testing.T) {
	t.Run("Short wait is held", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 1, 1, 0)
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 300, TSMS: clock.Now().UnixMilli(), RateMilli: 1000, Burst: 1, Writer: "seed"}, clock.Now())
		l, publisher, _ := newTestLimiter(t, rate, effects, clock, testManifest(policy))
		request := testAcquireRequest(clock, "held", KeyRequest{Key: "grafana.render_panel"})
		progress := 0
		waiting := testWaitingInput(clock, "held")
		result, err := l.AcquireHeld(context.Background(), request, func(context.Context) error {
			progress++
			return nil
		}, &waiting)
		if err != nil || result.Grant == nil {
			t.Fatalf("held acquire = %+v, %v", result, err)
		}
		if progress != 1 {
			t.Fatalf("InProgress calls = %d, want 1", progress)
		}
		sleeps := clock.Sleeps()
		if len(sleeps) != 1 || sleeps[0] != 700*time.Millisecond {
			t.Fatalf("hold sleeps = %v", sleeps)
		}
		if !effects.absent("defer.held") || !effects.absent("sent.held") {
			t.Fatal("hold created defer or sent record")
		}
		if len(publisher.Messages()) != 0 {
			t.Fatal("700ms hold below 2s threshold emitted waiting")
		}
		if got := l.Metrics().Counter(MetricHolds, "grafana.render_panel", ""); got != 1 {
			t.Fatalf("hold metric = %v", got)
		}
	})

	t.Run("Long wait is deferred", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		reason := "http_429"
		rate.seed(t, "rl.youtrack.write", BucketRecord{V: 1, TokensMilli: 0, TSMS: clock.Now().UnixMilli(), BlockUntilMS: clock.Now().Add(40 * time.Second).UnixMilli(), BlockReason: &reason, RateMilli: 2000, Burst: 4, Writer: "seed"}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, effects, clock, testManifest(policy))
		l.deferJitter = func(time.Duration) time.Duration { return 2 * time.Second }
		request := testAcquireRequest(clock, "comment", KeyRequest{Key: "youtrack.write"})
		result, err := l.AcquireHeld(context.Background(), request, nil, nil)
		if err != nil || result.Decision.Kind != DecisionDefer {
			t.Fatalf("long-wait decision = %+v, %v", result, err)
		}
		if result.Decision.Delay < 40*time.Second || result.Decision.Delay > 42*time.Second {
			t.Fatalf("NakDelay = %s outside 40..42s", result.Decision.Delay)
		}
		if result.Grant != nil || !effects.absent("sent.comment") {
			t.Fatal("deferred delivery sent upstream or created sent")
		}
		record, _, err := l.LoadDefer(context.Background(), "comment")
		if err != nil || record.Count != 1 || len(record.Reservations) != 0 {
			t.Fatalf("upstream pause must defer without local reservation: %+v, %v", record, err)
		}
	})

	t.Run("Wait beyond the deadline", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		request := testAcquireRequest(clock, "expired", KeyRequest{Key: "youtrack.write"})
		request.NotAfter = clock.Now().Add(40 * time.Second)
		refusal := Refusal{Key: "youtrack.write", Keys: []string{"youtrack.write"}, Reason: ReasonUpstreamPause, Wait: 600 * time.Second, ExpectedStart: clock.Now().Add(600 * time.Second), Policy: MustPolicy("youtrack.write", 2, 4)}
		result := AcquireResult{Refusal: &refusal, Decision: Decide(request, NewDeferRecord(), refusal, clock.Now()), Accounting: NewDeferRecord()}
		waiting := testWaitingInput(clock, "expired")
		waiting.NotAfter = request.NotAfter
		result, err := l.HandleRefusal(context.Background(), request, result, &waiting)
		if err != nil {
			t.Fatal(err)
		}
		if result.Decision.Kind != DecisionExpired || result.Decision.Status != "expired" || result.Decision.Class != "expired" || result.Decision.Code != "wait_exceeds_deadline" || result.Decision.Delay != 0 {
			t.Fatalf("deadline decision = %+v", result.Decision)
		}
		messages := publisher.Messages()
		if len(messages) != 1 {
			t.Fatalf("waiting signals = %d, want 1", len(messages))
		}
		var frame WaitingFrame
		if err := json.Unmarshal(messages[0].data, &frame); err != nil {
			t.Fatal(err)
		}
		expected, _ := time.Parse(time.RFC3339Nano, frame.ExpectedStart)
		if !expected.After(request.NotAfter) {
			t.Fatalf("expected_start %s does not pass not_after %s", expected, request.NotAfter)
		}
		if !effects.absent("sent.expired") || !effects.absent("done.expired") {
			t.Fatal("limiter created sent/done for expiration decision")
		}
	})

	t.Run("Attempt room and deadline boundaries", func(t *testing.T) {
		clock := newFakeClock()
		refusal := Refusal{Key: "grafana.read", Reason: ReasonLocalLimit, Wait: 700 * time.Millisecond, ExpectedStart: clock.Now().Add(700 * time.Millisecond)}
		request := testAcquireRequest(clock, "boundary", KeyRequest{Key: "grafana.read"})
		request.Limits.CallBound = 300 * time.Millisecond
		request.AttemptDeadline = clock.Now().Add(time.Second)
		if got := Decide(request, NewDeferRecord(), refusal, clock.Now()).Kind; got != DecisionHold {
			t.Fatalf("exact wait+call bound = %s, want hold", got)
		}
		request.AttemptDeadline = request.AttemptDeadline.Add(-time.Nanosecond)
		if got := Decide(request, NewDeferRecord(), refusal, clock.Now()).Kind; got != DecisionDefer {
			t.Fatalf("insufficient attempt room = %s, want defer", got)
		}
		request.AttemptDeadline = clock.Now().Add(time.Second)
		request.NotAfter = refusal.ExpectedStart
		if got := Decide(request, NewDeferRecord(), refusal, clock.Now()).Kind; got != DecisionHold {
			t.Fatalf("deadline equality should not expire before hold evaluation: %s", got)
		}
		request.Limits.HoldMax = 0
		if got := Decide(request, NewDeferRecord(), refusal, clock.Now()).Kind; got != DecisionDefer {
			t.Fatalf("deadline equality with no hold = %s, want defer", got)
		}
	})

	t.Run("Exhausted deferrals use capped EFC-8 retry then final failure", func(t *testing.T) {
		clock := newFakeClock()
		record := NewDeferRecord()
		record.Count = 3
		request := testAcquireRequest(clock, "retry", KeyRequest{Key: "youtrack.write"})
		request.NumDelivered = 6
		request.Limits.HoldMax = 0
		request.NotAfter = clock.Now().Add(5 * time.Second)
		refusal := Refusal{Key: "youtrack.write", Reason: ReasonUpstreamPause, Wait: time.Second, ExpectedStart: clock.Now().Add(time.Second)}
		decision := Decide(request, record, refusal, clock.Now())
		if decision.Kind != DecisionRetry || decision.Class != "transient" || decision.Code != "rate_limited" || decision.Delay != 5*time.Second || decision.Attempt != 3 {
			t.Fatalf("retry decision = %+v", decision)
		}
		request.NumDelivered = 8
		decision = Decide(request, record, refusal, clock.Now())
		if decision.Kind != DecisionFailed || decision.Status != "failed" || decision.Class != "transient" || decision.Code != "rate_limited" || decision.Attempt != 5 {
			t.Fatalf("final decision = %+v", decision)
		}
	})

	t.Run("Defer jitter is bounded", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		l.deferJitter = func(time.Duration) time.Duration { return time.Hour }
		request := testAcquireRequest(clock, "jitter", KeyRequest{Key: "youtrack.write"})
		refusal := Refusal{Key: "youtrack.write", Keys: []string{"youtrack.write"}, Reason: ReasonUpstreamPause, Wait: 40 * time.Second, ExpectedStart: clock.Now().Add(40 * time.Second), Policy: MustPolicy("youtrack.write", 2, 4)}
		result, err := l.HandleRefusal(context.Background(), request, AcquireResult{Refusal: &refusal, Decision: Decide(request, NewDeferRecord(), refusal, clock.Now()), Accounting: NewDeferRecord()}, nil)
		if err != nil || result.Decision.Delay != 42*time.Second {
			t.Fatalf("clamped jitter delay = %+v, %v", result.Decision, err)
		}
	})

	t.Run("Production jitter stays inside exact ranges", func(t *testing.T) {
		for i := 0; i < 100; i++ {
			if got := randomCASJitter(3); got < 0 || got > 15*time.Millisecond {
				t.Fatalf("CAS jitter = %s outside 0..15ms", got)
			}
			if got := randomDeferJitter(40 * time.Second); got < 0 || got > 2*time.Second {
				t.Fatalf("long defer jitter = %s outside 0..2s", got)
			}
			if got := randomDeferJitter(time.Second); got < 0 || got > 100*time.Millisecond {
				t.Fatalf("short defer jitter = %s outside 0..100ms", got)
			}
		}
		if got := randomDeferJitter(0); got != 0 {
			t.Fatalf("zero-wait jitter = %s", got)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := sleepContext(ctx, 0); err == nil {
			t.Fatal("canceled hold sleep returned success")
		}
	})

	t.Run("Long holds heartbeat every AckWait third", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 0.05, 1, 0)
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 0, TSMS: clock.Now().UnixMilli(), RateMilli: 50, Burst: 1, Writer: "seed"}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		request := testAcquireRequest(clock, "heartbeat", KeyRequest{Key: "grafana.render_panel"})
		request.Limits.HoldMax = 25 * time.Second
		request.Limits.AttemptTimeout = 20 * time.Second
		request.Limits.CallBound = time.Second
		request.AttemptDeadline = clock.Now().Add(21 * time.Second)
		progress := 0
		result, err := l.AcquireHeld(context.Background(), request, func(context.Context) error {
			progress++
			return nil
		}, nil)
		if err != nil || result.Grant == nil {
			t.Fatalf("long heartbeat hold = %+v, %v", result, err)
		}
		if progress != 2 {
			t.Fatalf("InProgress calls = %d, want initial and 10s heartbeat", progress)
		}
		sleeps := clock.Sleeps()
		if len(sleeps) != 2 || sleeps[0] != 10*time.Second || sleeps[1] != 10*time.Second {
			t.Fatalf("heartbeat sleep slices = %v", sleeps)
		}
	})
}
