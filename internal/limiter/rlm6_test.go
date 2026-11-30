package limiter

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestRLM_6_DeferralsAreNotAttempts(t *testing.T) {
	t.Run("Three deferrals and five attempts", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		for i := 0; i < 3; i++ {
			if _, err := l.RecordLimiterDeferral(context.Background(), "c1", 3, nil); err != nil {
				t.Fatal(err)
			}
		}
		record, _, err := l.LoadDefer(context.Background(), "c1")
		if err != nil {
			t.Fatal(err)
		}
		if got := EffectiveAttempt(4, record); got != 1 {
			t.Fatalf("fourth raw delivery is attempt %d, want 1", got)
		}
		request := testAcquireRequest(clock, "c1", KeyRequest{Key: "youtrack.write"})
		request.NumDelivered = 4
		if attempt := EffectiveAttempt(request.NumDelivered, record); attempt > request.Limits.MaxAttempts {
			t.Fatalf("attempt %d exceeds max_attempts", attempt)
		}
		if _, err := l.RecordLimiterDeferral(context.Background(), "c1", 3, nil); err == nil {
			t.Fatal("fourth limiter deferral exceeded defer_max")
		}
	})

	t.Run("Delivery bound of a YouTrack comment", func(t *testing.T) {
		// lock_max 30 and the MaxDeliver 50 bound are asserted on the production
		// YouTrack comment manifest and its consumer spec
		// (internal/effectors/youtrack TestYTE_1_OperationSetAndClasses, subtest
		// Comment limits match the RLM-6 delivery bound; F-276, F-404).
		record := DeferRecord{V: 1, Count: 2, LockCount: 1, ReconcileCount: 1, Reservations: []Reservation{}}
		if got := EffectiveAttempt(9, record); got != 5 {
			t.Fatalf("ninth delivery is attempt %d, want 5", got)
		}
		if got := EffectiveAttempt(1, DeferRecord{Count: 2, LockCount: 1}); got != 0 {
			t.Fatalf("negative attempt was not clamped: %d", got)
		}
		if got := EffectiveAttempt(^uint64(0), NewDeferRecord()); got != int(^uint(0)>>1) {
			t.Fatalf("maximum delivery number overflowed attempt accounting: %d", got)
		}
	})

	t.Run("Exact defer record and reconciliation counts", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		reservation := &Reservation{Key: "youtrack.write", N: 1, ReadyAtMS: clock.Now().Add(2 * time.Second).UnixMilli()}
		if _, err := l.RecordLimiterDeferral(context.Background(), "exact", 3, reservation); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			if _, err := l.RecordLockDeferral(context.Background(), "exact"); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := l.RecordReconcile(context.Background(), "exact"); err != nil {
			t.Fatal(err)
		}
		entry := effects.read(t, "defer.exact")
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(entry.Value, &fields); err != nil {
			t.Fatal(err)
		}
		if len(fields) != 7 {
			t.Fatalf("defer fields = %s", entry.Value)
		}
		record := decodeDeferForTest(t, entry)
		if record.Count != 1 || record.LockCount != 2 || record.ReconcileCount != 1 || record.Signals != 0 || record.LastExpectedStart != nil || len(record.Reservations) != 1 {
			t.Fatalf("defer record = %+v", record)
		}
		if got := EffectiveAttempt(10, record); got != 6 {
			t.Fatalf("effective attempt = %d, want 6", got)
		}
	})

	t.Run("Failed limiter accounting consumes an attempt", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		effects.seed(t, "defer.failed", NewDeferRecord(), clock.Now())
		effects.queueUpdateError("defer.failed", errors.New("loopback store unavailable"))
		l, _, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		request := testAcquireRequest(clock, "failed", KeyRequest{Key: "youtrack.write"})
		request.NumDelivered = 1
		refusal := Refusal{Key: "youtrack.write", Reason: ReasonUpstreamPause, Wait: 9 * time.Second, ExpectedStart: clock.Now().Add(9 * time.Second)}
		result, err := l.HandleRefusal(context.Background(), request, AcquireResult{Refusal: &refusal, Decision: Decide(request, NewDeferRecord(), refusal, clock.Now()), Accounting: NewDeferRecord()}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if result.Decision.Kind != DecisionRetry || !result.Decision.AccountingFailed || result.Decision.Class != "transient" || result.Decision.Code != "rate_limited" || result.Decision.Attempt != 1 {
			t.Fatalf("failed accounting decision = %+v", result.Decision)
		}
		stored := decodeDeferForTest(t, effects.read(t, "defer.failed"))
		if stored.Count != 0 {
			t.Fatalf("failed write incremented count: %+v", stored)
		}
	})

	t.Run("Failed lock accounting is lock_busy", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		effects.seed(t, "defer.lock", NewDeferRecord(), clock.Now())
		effects.queueUpdateError("defer.lock", errors.New("loopback store unavailable"))
		l, _, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		request := testAcquireRequest(clock, "lock", KeyRequest{Key: "youtrack.write"})
		decision := l.DeferLock(context.Background(), request, NewDeferRecord())
		if decision.Kind != DecisionRetry || !decision.AccountingFailed || decision.Code != "lock_busy" || decision.Class != "transient" || decision.Attempt != 1 {
			t.Fatalf("lock accounting decision = %+v", decision)
		}
	})

	t.Run("Lock bound finishes lock_busy without another deferral", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		request := testAcquireRequest(clock, "lock-bound", KeyRequest{Key: "youtrack.write"})
		request.Limits.LockMax = 30
		current := NewDeferRecord()
		current.LockCount = 30
		decision := l.DeferLock(context.Background(), request, current)
		if decision.Kind != DecisionFailed || decision.Status != "failed" || decision.Class != "transient" || decision.Code != "lock_busy" {
			t.Fatalf("lock-bound decision = %+v", decision)
		}
		if !effects.absent("defer.lock-bound") {
			t.Fatal("lock-bound delivery recorded another deferral")
		}
	})

	t.Run("Concurrent reconciliation updates preserve every count", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		var wg sync.WaitGroup
		errs := make(chan error, 4)
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := l.RecordReconcile(context.Background(), "concurrent")
				errs <- err
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		record, _, err := l.LoadDefer(context.Background(), "concurrent")
		if err != nil || record.ReconcileCount != 4 {
			t.Fatalf("reconcile_count = %d, %v", record.ReconcileCount, err)
		}
		if got := EffectiveAttempt(9, record); got != 5 {
			t.Fatalf("attempt after four reconciliations = %d", got)
		}
	})

	t.Run("Defer record validation rejects malformed counters and reservations", func(t *testing.T) {
		valid := NewDeferRecord()
		valid.LastExpectedStart = stringPointer("2026-11-25T10:00:00.000Z")
		valid.Reservations = []Reservation{{Key: "youtrack.write", N: 1, ReadyAtMS: 1}}
		for name, mutate := range map[string]func(*DeferRecord){
			"version":               func(r *DeferRecord) { r.V = 0 },
			"negative count":        func(r *DeferRecord) { r.Count = -1 },
			"negative locks":        func(r *DeferRecord) { r.LockCount = -1 },
			"negative reconciles":   func(r *DeferRecord) { r.ReconcileCount = -1 },
			"negative signals":      func(r *DeferRecord) { r.Signals = -1 },
			"five signals":          func(r *DeferRecord) { r.Signals = 5 },
			"null reservations":     func(r *DeferRecord) { r.Reservations = nil },
			"duplicate reservation": func(r *DeferRecord) { r.Reservations = append(r.Reservations, r.Reservations[0]) },
			"zero tokens":           func(r *DeferRecord) { r.Reservations[0].N = 0 },
			"bad key":               func(r *DeferRecord) { r.Reservations[0].Key = "ITI-42" },
			"negative ready":        func(r *DeferRecord) { r.Reservations[0].ReadyAtMS = -1 },
			"bad expected start":    func(r *DeferRecord) { r.LastExpectedStart = stringPointer("not-a-time") },
		} {
			t.Run(name, func(t *testing.T) {
				record := valid
				record.Reservations = append([]Reservation(nil), valid.Reservations...)
				mutate(&record)
				if err := record.Validate(); err == nil {
					t.Fatalf("malformed defer record accepted: %+v", record)
				}
			})
		}
	})
}
