package limiter

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

func TestRLM_10_DegradedModeWithoutSharedStore(t *testing.T) {
	t.Run("KV unavailable uses rate divided by live instances and still signals", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		manifest := RateManifest{Policies: youtrackTestPolicies(), PauseGroup: []string{"youtrack.read", "youtrack.write"}}
		l, publisher, logs := newTestLimiter(t, rate, effects, clock, manifest)
		l.registry = RegistryViewFunc(func(string) (int, time.Time, bool) { return 3, clock.Now(), true })

		// Prime last-shared snapshots before the outage.
		for _, key := range []string{"youtrack.write", "youtrack.read"} {
			result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "prime-"+key, KeyRequest{Key: key}))
			if err != nil || result.Grant == nil {
				t.Fatalf("prime %s = %+v, %v", key, result, err)
			}
		}
		for i := 0; i < 20; i++ {
			rate.queueGetError("rl.youtrack.write", errors.New("loopback KV unavailable"))
			rate.queueGetError("rl.youtrack.read", errors.New("loopback KV unavailable"))
		}
		for _, key := range []string{"youtrack.write", "youtrack.read"} {
			result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "local-"+key, KeyRequest{Key: key}))
			if err != nil || result.Grant == nil || !result.Grant.Degraded {
				t.Fatalf("degraded %s grant = %+v, %v", key, result, err)
			}
		}
		writeState := l.stateFor("youtrack.write")
		writeState.mu.Lock()
		if writeState.local.rateMilli != 2000.0/3.0 || writeState.local.burst != 1 {
			t.Fatalf("write local policy rate=%v burst=%d", writeState.local.rateMilli, writeState.local.burst)
		}
		writeState.mu.Unlock()
		readState := l.stateFor("youtrack.read")
		readState.mu.Lock()
		if readState.local.rateMilli != 5000.0/3.0 || readState.local.burst != 3 {
			t.Fatalf("read local policy rate=%v burst=%d", readState.local.rateMilli, readState.local.burst)
		}
		readState.mu.Unlock()
		if got := l.Metrics().Gauge(MetricDegraded, "youtrack.write"); got != 1 {
			t.Fatalf("degraded metric = %v", got)
		}

		request := testAcquireRequest(clock, "waiting-degraded", KeyRequest{Key: "youtrack.write"})
		request.Limits.HoldMax = 0
		request.Limits.DeferMax = 0
		waiting := testWaitingInput(clock, "waiting-degraded")
		threshold := 500
		waiting.WaitSignalAfterMS = &threshold
		result, err := l.AcquireHeld(context.Background(), request, nil, &waiting)
		if err != nil || result.Refusal == nil || result.Decision.Kind != DecisionRetry {
			t.Fatalf("degraded refusal = %+v, %v", result, err)
		}
		if len(publisher.Messages()) != 1 {
			t.Fatalf("degraded waiting signals = %d", len(publisher.Messages()))
		}
		if strings.Count(logs.String(), "rate_degraded") != 2 {
			t.Fatalf("degraded logs should be once for each of two keys: %s", logs.String())
		}
	})

	t.Run("No prior shared read starts empty", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.queueGetError("rl.youtrack.write", errors.New("loopback KV unavailable"))
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		request := testAcquireRequest(clock, "empty", KeyRequest{Key: "youtrack.write"})
		request.Limits.HoldMax = 0
		request.Limits.DeferMax = 0
		result, err := l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil || result.Refusal.Reason != ReasonLocalLimit || !result.Refusal.Degraded {
			t.Fatalf("empty degraded bucket = %+v, %v", result, err)
		}
		if got := l.Metrics().Counter(MetricTokensGranted, "youtrack.write", ""); got != 0 {
			t.Fatalf("empty degraded bucket granted %v tokens", got)
		}
	})

	t.Run("Three consecutive reads recover without merging local state", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.seed(t, "rl.youtrack.write", BucketRecord{V: 1, TokensMilli: 3000, TSMS: clock.Now().UnixMilli(), RateMilli: 2000, Burst: 4, Writer: "seed"}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		if _, _, err := l.readShared(context.Background(), "youtrack.write", policy); err != nil {
			t.Fatal(err)
		}
		rate.queueGetError("rl.youtrack.write", errors.New("loopback KV unavailable"))
		result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "local", KeyRequest{Key: "youtrack.write"}))
		if err != nil || result.Grant == nil {
			t.Fatalf("degraded seed = %+v, %v", result, err)
		}
		// Local consumption is never written into the shared record.
		if got := decodeBucketForTest(t, rate.read(t, "rl.youtrack.write")).TokensMilli; got != 3000 {
			t.Fatalf("local state merged into shared: %d", got)
		}
		for i := 1; i <= 3; i++ {
			_, degraded, err := l.readShared(context.Background(), "youtrack.write", policy)
			if err != nil {
				t.Fatal(err)
			}
			if degraded != (i < 3) {
				t.Fatalf("recovery read %d degraded=%v", i, degraded)
			}
		}
		if got := l.Metrics().Gauge(MetricDegraded, "youtrack.write"); got != 0 {
			t.Fatalf("degraded gauge after recovery = %v", got)
		}
		shared, err := l.Acquire(context.Background(), testAcquireRequest(clock, "shared", KeyRequest{Key: "youtrack.write"}))
		if err != nil || shared.Grant == nil || shared.Grant.Degraded {
			t.Fatalf("shared acquire after recovery = %+v, %v", shared, err)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.youtrack.write")).TokensMilli; got != 2000 {
			t.Fatalf("shared tokens after recovery = %d, want 2000", got)
		}
	})

	t.Run("Failed recovery read resets consecutive count", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.queueGetError("rl.youtrack.write", errors.New("initial outage"))
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		if _, degraded, err := l.readShared(context.Background(), "youtrack.write", policy); err != nil || !degraded {
			t.Fatalf("initial degraded read = %v, %v", degraded, err)
		}
		if _, degraded, _ := l.readShared(context.Background(), "youtrack.write", policy); !degraded {
			t.Fatal("first successful recovery read returned to shared")
		}
		rate.queueGetError("rl.youtrack.write", errors.New("second outage"))
		if _, degraded, _ := l.readShared(context.Background(), "youtrack.write", policy); !degraded {
			t.Fatal("failed read recovered shared state")
		}
		for i := 0; i < 2; i++ {
			if _, degraded, _ := l.readShared(context.Background(), "youtrack.write", policy); !degraded {
				t.Fatalf("recovered after only %d consecutive reads", i+1)
			}
		}
		if _, degraded, _ := l.readShared(context.Background(), "youtrack.write", policy); degraded {
			t.Fatal("third new consecutive read did not recover")
		}
	})

	t.Run("Stale registry uses replicas_max and burst below N floors at one", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.queueGetError("rl.youtrack.write", errors.New("loopback KV unavailable"))
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		l.replicasMax = 3
		l.registry = RegistryViewFunc(func(string) (int, time.Time, bool) { return 10, clock.Now().Add(-61 * time.Second), true })
		l.enterDegraded("youtrack.write", policy, clock.Now())
		state := l.stateFor("youtrack.write")
		state.mu.Lock()
		if state.local.rateMilli != 2000.0/3.0 || state.local.burst != 1 {
			t.Fatalf("stale registry local policy = %+v", state.local)
		}
		state.mu.Unlock()
		l.registry = RegistryViewFunc(func(string) (int, time.Time, bool) { return 10, clock.Now(), true })
		l.enterDegraded("youtrack.write", policy, clock.Now())
		request := testAcquireRequest(clock, "stale", KeyRequest{Key: "youtrack.write"})
		request.Limits.DeferMax = 0
		_, _ = l.Acquire(context.Background(), request)
		state.mu.Lock()
		if state.local.rateMilli != 200 || state.local.burst != 1 {
			t.Fatalf("fresh N=10 local policy = %+v", state.local)
		}
		state.mu.Unlock()
	})

	t.Run("Later degradation starts from last shared record not full", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.seed(t, "rl.youtrack.write", BucketRecord{V: 1, TokensMilli: 0, TSMS: clock.Now().UnixMilli(), RateMilli: 2000, Burst: 4, Writer: "seed"}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		l.enterDegraded("youtrack.write", policy, clock.Now())
		for i := 0; i < 3; i++ {
			if _, _, err := l.readShared(context.Background(), "youtrack.write", policy); err != nil {
				t.Fatal(err)
			}
		}
		rate.queueGetError("rl.youtrack.write", errors.New("second outage"))
		request := testAcquireRequest(clock, "second", KeyRequest{Key: "youtrack.write"})
		request.Limits.HoldMax = 0
		request.Limits.DeferMax = 0
		result, err := l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil || result.Grant != nil {
			t.Fatalf("second outage incorrectly started full: %+v, %v", result, err)
		}
	})

	t.Run("Degraded log is once per key per minute", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		l, _, logs := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		l.enterDegraded("youtrack.write", policy, clock.Now())
		l.enterDegraded("youtrack.write", policy, clock.Now())
		if got := strings.Count(logs.String(), "rate_degraded"); got != 1 {
			t.Fatalf("degraded logs = %d", got)
		}
		clock.Advance(time.Minute)
		l.enterDegraded("youtrack.write", policy, clock.Now())
		if got := strings.Count(logs.String(), "rate_degraded"); got != 2 {
			t.Fatalf("degraded logs after minute = %d", got)
		}
	})

	t.Run("Concurrent local acquire cannot exceed degraded burst", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 0.001, 4)
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		state := l.stateFor("youtrack.write")
		state.mu.Lock()
		state.degraded = true
		state.local = localBucket{initialized: true, tokensMilli: 1000, tsMS: clock.Now().UnixMilli(), rateMilli: 1.0 / 3.0, burst: 1}
		state.mu.Unlock()
		for i := 0; i < 30; i++ {
			rate.queueGetError("rl.youtrack.write", errors.New("loopback KV unavailable"))
		}
		const workers = 20
		var wg sync.WaitGroup
		grants := make(chan *Grant, workers)
		errs := make(chan error, workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				request := testAcquireRequest(clock, "concurrent", KeyRequest{Key: "youtrack.write"})
				request.Limits.HoldMax = 0
				request.Limits.DeferMax = 0
				result, err := l.Acquire(context.Background(), request)
				if result.Grant != nil {
					grants <- result.Grant
				}
				errs <- err
			}()
		}
		wg.Wait()
		close(grants)
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		if len(grants) != 1 {
			t.Fatalf("concurrent degraded grants = %d, want 1", len(grants))
		}
	})

	t.Run("Degraded deferral reserves and redeems locally", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		effects := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		for i := 0; i < 10; i++ {
			rate.queueGetError("rl.youtrack.write", errors.New("loopback KV unavailable"))
		}
		l, _, _ := newTestLimiter(t, rate, effects, clock, testManifest(policy))
		l.registry = RegistryViewFunc(func(string) (int, time.Time, bool) { return 3, clock.Now(), true })
		request := testAcquireRequest(clock, "local-reservation", KeyRequest{Key: "youtrack.write"})
		request.Limits.HoldMax = 0
		result, err := l.AcquireHeld(context.Background(), request, nil, nil)
		if err != nil || result.Decision.Kind != DecisionDefer || result.Decision.Delay != 1500*time.Millisecond {
			t.Fatalf("degraded reservation refusal=%+v decision=%+v result=%+v err=%v", result.Refusal, result.Decision, result, err)
		}
		record, _, err := l.LoadDefer(context.Background(), "local-reservation")
		if err != nil || len(record.Reservations) != 1 || record.Reservations[0].ReadyAtMS != clock.Now().Add(1500*time.Millisecond).UnixMilli() {
			t.Fatalf("local reservation record = %+v, %v", record, err)
		}
		clock.Advance(1500 * time.Millisecond)
		request.NumDelivered = 2
		result, err = l.AcquireHeld(context.Background(), request, nil, nil)
		if err != nil || result.Grant == nil || !result.Grant.Degraded || !result.Grant.Tokens[0].Reservation {
			t.Fatalf("degraded redemption = %+v, %v", result, err)
		}
		record, _, err = l.LoadDefer(context.Background(), "local-reservation")
		if err != nil || len(record.Reservations) != 0 {
			t.Fatalf("local reservation was not consumed once: %+v, %v", record, err)
		}
	})

	t.Run("Local token return never merges during recovery", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.seed(t, "rl.youtrack.write", BucketRecord{V: 1, TokensMilli: 3000, TSMS: clock.Now().UnixMilli(), RateMilli: 2000, Burst: 4, Writer: "seed"}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		if _, _, err := l.readShared(context.Background(), "youtrack.write", policy); err != nil {
			t.Fatal(err)
		}
		rate.queueGetError("rl.youtrack.write", errors.New("loopback KV unavailable"))
		result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "local-return", KeyRequest{Key: "youtrack.write"}))
		if err != nil || result.Grant == nil || !result.Grant.Degraded {
			t.Fatalf("degraded grant = %+v, %v", result, err)
		}
		for i := 0; i < 2; i++ {
			_, degraded, err := l.readShared(context.Background(), "youtrack.write", policy)
			if err != nil || !degraded {
				t.Fatalf("recovery read %d = degraded %v, %v", i+1, degraded, err)
			}
		}
		if err := l.Return(context.Background(), result.Grant); err != nil {
			t.Fatal(err)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.youtrack.write")).TokensMilli; got != 3000 {
			t.Fatalf("local return merged into shared record: %d", got)
		}
		if got := l.Metrics().Gauge(MetricDegraded, "youtrack.write"); got != 1 {
			t.Fatalf("return counted as third recovery read: degraded gauge %v", got)
		}
		_, degraded, err := l.readShared(context.Background(), "youtrack.write", policy)
		if err != nil || degraded {
			t.Fatalf("independent third recovery read = degraded %v, %v", degraded, err)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.youtrack.write")).TokensMilli; got != 3000 {
			t.Fatalf("recovery itself changed shared tokens: %d", got)
		}
	})

	t.Run("Caller cancellation is not a degraded-store grant", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.seed(t, "rl.youtrack.write", BucketRecord{V: 1, TokensMilli: 3000, TSMS: clock.Now().UnixMilli(), RateMilli: 2000, Burst: 4, Writer: "seed"}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		if _, _, err := l.readShared(context.Background(), "youtrack.write", policy); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		result, err := l.Acquire(ctx, testAcquireRequest(clock, "cancelled", KeyRequest{Key: "youtrack.write"}))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled acquire error = %v, result = %+v", err, result)
		}
		if result.Grant != nil || result.Refusal != nil {
			t.Fatalf("cancelled delivery acquired local state: %+v", result)
		}
		if got := l.Metrics().Counter(MetricTokensGranted, "youtrack.write", ""); got != 0 {
			t.Fatalf("cancelled delivery granted %v tokens", got)
		}
	})

	t.Run("Store calls have a 500ms deadline", func(t *testing.T) {
		clock := newFakeClock()
		blocking := &blockingGetStore{memoryStore: newMemoryStore(clock.Now)}
		l, _, _ := newTestLimiter(t, blocking, nil, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		start := time.Now()
		request := testAcquireRequest(clock, "timeout", KeyRequest{Key: "youtrack.write"})
		request.Limits.HoldMax = 0
		request.Limits.DeferMax = 0
		result, err := l.Acquire(context.Background(), request)
		elapsed := time.Since(start)
		if err != nil || result.Refusal == nil || !result.Refusal.Degraded {
			t.Fatalf("timeout result = %+v, %v", result, err)
		}
		if elapsed < 450*time.Millisecond || elapsed > time.Second {
			t.Fatalf("store timeout elapsed = %s", elapsed)
		}
	})
}

type blockingGetStore struct {
	*memoryStore
}

func (s *blockingGetStore) Get(ctx context.Context, key string) (store.Entry, error) {
	<-ctx.Done()
	return store.Entry{}, ctx.Err()
}
