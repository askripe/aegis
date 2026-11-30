package limiter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

func TestRLM_3_AcquireByCompareAndSet(t *testing.T) {
	t.Run("Two instances race for the last token", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		rate.mu.Lock()
		rate.revision = 40
		rate.mu.Unlock()
		policy := MustPolicy("grafana.render_panel", 0.5, 2, 0)
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 1000, TSMS: clock.Now().UnixMilli(), RateMilli: 500, Burst: 2, Writer: "seed"}, clock.Now())
		a, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		b, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		b.instance = "instance-b"
		var barrier sync.WaitGroup
		barrier.Add(2)
		var updateCalls atomic.Int32
		rate.beforeUpdate = func(string, uint64) {
			if updateCalls.Add(1) <= 2 {
				barrier.Done()
				barrier.Wait()
			}
		}
		type outcome struct {
			result AcquireResult
			err    error
		}
		outcomes := make(chan outcome, 2)
		for _, l := range []*Limiter{a, b} {
			go func(l *Limiter) {
				request := testAcquireRequest(clock, "last", KeyRequest{Key: "grafana.render_panel"})
				request.Limits.HoldMax = 0
				request.Limits.DeferMax = 0
				result, err := l.Acquire(context.Background(), request)
				outcomes <- outcome{result: result, err: err}
			}(l)
		}
		var granted, refused int
		for i := 0; i < 2; i++ {
			outcome := <-outcomes
			if outcome.err != nil {
				t.Fatal(outcome.err)
			}
			if outcome.result.Grant != nil {
				granted++
			}
			if outcome.result.Refusal != nil {
				refused++
				if outcome.result.Refusal.Reason != ReasonLocalLimit || outcome.result.Refusal.Wait != 2*time.Second {
					t.Fatalf("loser refusal = %+v", outcome.result.Refusal)
				}
			}
		}
		if granted != 1 || refused != 1 {
			t.Fatalf("granted=%d refused=%d", granted, refused)
		}
		entry := rate.read(t, "rl.grafana.render_panel")
		if entry.Revision != 42 {
			t.Fatalf("winning revision = %d, want 42", entry.Revision)
		}
		if got := decodeBucketForTest(t, entry).TokensMilli; got != 0 {
			t.Fatalf("tokens = %d", got)
		}
	})

	t.Run("Deferred command keeps its place", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 0.5, 2, 2)
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 0, TSMS: clock.Now().UnixMilli(), RateMilli: 500, Burst: 2, Writer: "seed"}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, effects, clock, testManifest(policy))
		request := testAcquireRequest(clock, "r6", KeyRequest{Key: "grafana.render_panel"})
		request.Limits.HoldMax = 0
		result, err := l.AcquireHeld(context.Background(), request, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if result.Decision.Kind != DecisionDefer || result.Decision.Delay != 2*time.Second {
			t.Fatalf("defer decision = %+v", result.Decision)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.render_panel")).TokensMilli; got != -1000 {
			t.Fatalf("reserved tokens = %d, want -1000", got)
		}
		deferEntry := effects.read(t, "defer.r6")
		deferRecord := decodeDeferForTest(t, deferEntry)
		if deferRecord.Count != 1 || len(deferRecord.Reservations) != 1 || deferRecord.Reservations[0].ReadyAtMS != clock.Now().Add(2*time.Second).UnixMilli() {
			t.Fatalf("defer record = %+v", deferRecord)
		}
		if !effects.absent("sent.r6") {
			t.Fatal("deferred delivery created sent.r6")
		}

		newer := testAcquireRequest(clock, "newer", KeyRequest{Key: "grafana.render_panel"})
		newer.Limits.HoldMax = 0
		newer.Limits.DeferMax = 0
		newerResult, err := l.Acquire(context.Background(), newer)
		if err != nil || newerResult.Refusal == nil || newerResult.Refusal.Wait != 4*time.Second {
			t.Fatalf("newer command jumped reservation: %+v, %v", newerResult, err)
		}
		clock.Advance(2 * time.Second)
		request.NumDelivered = 2
		request.AttemptDeadline = clock.Now().Add(30 * time.Second)
		redelivery, err := l.AcquireHeld(context.Background(), request, nil, nil)
		if err != nil || redelivery.Grant == nil || len(redelivery.Grant.Tokens) != 1 || !redelivery.Grant.Tokens[0].Reservation {
			t.Fatalf("reserved redelivery = %+v, %v", redelivery, err)
		}
		stored, _, err := l.LoadDefer(context.Background(), "r6")
		if err != nil {
			t.Fatal(err)
		}
		if stored.Count != 1 || len(stored.Reservations) != 0 {
			t.Fatalf("used reservation was not removed once: %+v", stored)
		}
	})

	t.Run("Concurrent redemption has one winner", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 0.5, 2, 2)
		// One unreserved token remains available. A loser of the redemption CAS
		// must not silently turn into an ordinary acquire and consume it.
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 1000, TSMS: clock.Now().UnixMilli(), RateMilli: 500, Burst: 2, Writer: "seed"}, clock.Now())
		effects.seed(t, "defer.r6", DeferRecord{V: 1, Count: 1, Reservations: []Reservation{{Key: "grafana.render_panel", N: 1, ReadyAtMS: clock.Now().UnixMilli()}}}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, effects, clock, testManifest(policy))
		var barrier sync.WaitGroup
		barrier.Add(2)
		var updates atomic.Int32
		effects.beforeUpdate = func(key string, _ uint64) {
			if key == "defer.r6" && updates.Add(1) <= 2 {
				barrier.Done()
				barrier.Wait()
			}
		}
		var wg sync.WaitGroup
		grants := make(chan *Grant, 2)
		refusals := make(chan *Refusal, 2)
		errs := make(chan error, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				request := testAcquireRequest(clock, "r6", KeyRequest{Key: "grafana.render_panel"})
				request.Limits.HoldMax = 0
				request.Limits.DeferMax = 0
				result, err := l.Acquire(context.Background(), request)
				if result.Grant != nil {
					grants <- result.Grant
				}
				if result.Refusal != nil {
					refusals <- result.Refusal
				}
				errs <- err
			}()
		}
		wg.Wait()
		close(grants)
		close(refusals)
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		if len(grants) != 1 {
			t.Fatalf("reservation grants = %d, want exactly one", len(grants))
		}
		if grant := <-grants; len(grant.Tokens) != 1 || !grant.Tokens[0].Reservation {
			t.Fatalf("ordinary acquire replaced reservation redemption: %+v", grant)
		}
		if len(refusals) != 1 {
			t.Fatalf("redemption refusals = %d, want one", len(refusals))
		}
		if refusal := <-refusals; refusal.Reason != ReasonContention || refusal.Wait != 50*time.Millisecond {
			t.Fatalf("redemption loser = %+v, want 50ms contention", refusal)
		}
		stored, _, err := l.LoadDefer(context.Background(), "r6")
		if err != nil || len(stored.Reservations) != 0 {
			t.Fatalf("reservations = %+v, %v", stored.Reservations, err)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.render_panel")).TokensMilli; got != 1000 {
			t.Fatalf("redemption loser consumed the unreserved token: %d", got)
		}
	})

	t.Run("Reservation waits for readiness and survives an upstream pause", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 0.5, 2, 2)
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: -1000, TSMS: clock.Now().UnixMilli(), RateMilli: 500, Burst: 2, Writer: "seed"}, clock.Now())
		effects.seed(t, "defer.waiting", DeferRecord{V: 1, Count: 1, Reservations: []Reservation{{Key: "grafana.render_panel", N: 1, ReadyAtMS: clock.Now().Add(2 * time.Second).UnixMilli()}}}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, effects, clock, testManifest(policy))
		request := testAcquireRequest(clock, "waiting", KeyRequest{Key: "grafana.render_panel"})
		request.Limits.HoldMax = 0
		request.Limits.DeferMax = 0
		result, err := l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil || result.Refusal.Reason != ReasonLocalLimit || result.Refusal.Wait != 2*time.Second {
			t.Fatalf("early reservation = %+v, %v", result, err)
		}
		clock.Advance(2 * time.Second)
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"grafana.render_panel"}, StatusCode: 429, RetryAfter: "5"}); err != nil {
			t.Fatal(err)
		}
		result, err = l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil || result.Refusal.Reason != ReasonUpstreamPause || result.Refusal.Wait != 5*time.Second {
			t.Fatalf("paused reservation = %+v, %v", result, err)
		}
		record, _, err := l.LoadDefer(context.Background(), "waiting")
		if err != nil || len(record.Reservations) != 1 {
			t.Fatalf("pause consumed reservation: %+v, %v", record, err)
		}
		clock.Advance(5 * time.Second)
		result, err = l.Acquire(context.Background(), request)
		if err != nil || result.Grant == nil || !result.Grant.Tokens[0].Reservation {
			t.Fatalf("post-pause reservation = %+v, %v", result, err)
		}
	})

	t.Run("Token return retries CAS and caps at burst", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.read", 10, 20)
		rate.seed(t, "rl.grafana.read", BucketRecord{V: 1, TokensMilli: 19000, TSMS: clock.Now().UnixMilli(), RateMilli: 10000, Burst: 20, Writer: "seed"}, clock.Now())
		rate.queueUpdateError("rl.grafana.read", store.ErrRevision)
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		if err := l.Return(context.Background(), &Grant{Tokens: []Token{{Key: "grafana.read", N: 5}}}); err != nil {
			t.Fatal(err)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.read")).TokensMilli; got != 20000 {
			t.Fatalf("returned tokens = %d, want burst cap 20000", got)
		}
		_, _, updates := rate.calls("rl.grafana.read")
		if updates != 2 {
			t.Fatalf("return CAS updates = %d, want conflict plus retry", updates)
		}
		if err := l.Return(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
		if err := l.Return(context.Background(), &Grant{Tokens: []Token{{Key: "unknown.write", N: 1}}}); !errors.Is(err, ErrUnknownKey) {
			t.Fatalf("unknown return key error = %v", err)
		}
	})

	t.Run("Second key refused returns the first token", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		manifest := testManifest(MustPolicy("grafana.read", 10, 20), MustPolicy("grafana.render_panel", 0.5, 2, 0))
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 0, TSMS: clock.Now().UnixMilli(), RateMilli: 500, Burst: 2, Writer: "seed"}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, effects, clock, manifest)
		request := testAcquireRequest(clock, "render", KeyRequest{Key: "grafana.read"}, KeyRequest{Key: "grafana.render_panel"})
		request.Limits.HoldMax = 0
		request.Limits.DeferMax = 0
		result, err := l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil || result.Refusal.Wait != 2*time.Second || result.Grant != nil {
			t.Fatalf("second-key result = %+v, %v", result, err)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.read")).TokensMilli; got != 20000 {
			t.Fatalf("first key was not returned to burst: %d", got)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.render_panel")).TokensMilli; got != 0 {
			t.Fatalf("refusing key changed: %d", got)
		}
		if !effects.absent("sent.render") {
			t.Fatal("sent record exists after refusal")
		}
	})

	t.Run("Eighth conflict returns contention without mutation", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 0.5, 2)
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 1000, TSMS: clock.Now().UnixMilli(), RateMilli: 500, Burst: 2, Writer: "seed"}, clock.Now())
		for i := 0; i < MaxAcquireTries; i++ {
			rate.queueUpdateError("rl.grafana.render_panel", store.ErrRevision)
		}
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		l.casJitter = func(try int) time.Duration { return time.Duration(try) * time.Millisecond }
		request := testAcquireRequest(clock, "contended", KeyRequest{Key: "grafana.render_panel"})
		request.Limits.DeferMax = 0
		result, err := l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil || result.Refusal.Reason != ReasonContention || result.Refusal.Wait != 50*time.Millisecond {
			t.Fatalf("contention result = %+v, %v", result, err)
		}
		_, _, updates := rate.calls("rl.grafana.render_panel")
		if updates != 8 {
			t.Fatalf("CAS attempts = %d", updates)
		}
		if got := len(clock.Sleeps()); got != 7 {
			t.Fatalf("jitter sleeps = %d", got)
		}
		if got := l.Metrics().Counter(MetricCASConflicts, "grafana.render_panel", ""); got != 8 {
			t.Fatalf("conflict metric = %v", got)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.render_panel")).TokensMilli; got != 1000 {
			t.Fatalf("contended record changed: %d", got)
		}
	})

	t.Run("Reservation bounds and wait rounding", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 0.3, 2, 0)
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 0, TSMS: clock.Now().UnixMilli(), RateMilli: 300, Burst: 2, Writer: "seed"}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, effects, clock, testManifest(policy))
		request := testAcquireRequest(clock, "no-reserve", KeyRequest{Key: "grafana.render_panel"})
		request.Limits.HoldMax = 0
		result, err := l.AcquireHeld(context.Background(), request, nil, nil)
		if err != nil || result.Refusal == nil || result.Refusal.Wait != 3334*time.Millisecond || result.Decision.Kind != DecisionDefer {
			t.Fatalf("zero-reserve result = %+v, %v", result, err)
		}
		if result.Refusal.Reservation != nil {
			t.Fatalf("unexpected reservation: %+v", result.Refusal.Reservation)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.render_panel")).TokensMilli; got != 0 {
			t.Fatalf("bucket changed beyond reserve_max: %d", got)
		}
		if result.Decision.Deferral == nil || result.Decision.Deferral.Count != 1 || len(result.Decision.Deferral.Reservations) != 0 {
			t.Fatalf("defer accounting = %+v", result.Decision.Deferral)
		}
	})
}
