package limiter

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func TestRLM_2_SharedBucketRecord(t *testing.T) {
	t.Run("First use of a key", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(MustPolicy("grafana.render_panel", 0.5, 2)))
		result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "first", KeyRequest{Key: "grafana.render_panel"}))
		if err != nil || result.Grant == nil {
			t.Fatalf("first acquire = %+v, %v", result, err)
		}
		entry := rate.read(t, "rl.grafana.render_panel")
		record := decodeBucketForTest(t, entry)
		if record.TokensMilli != 1000 || record.TSMS != clock.Now().UnixMilli() || record.V != 1 || record.BlockUntilMS != 0 || record.BlockReason != nil {
			t.Fatalf("first record = %+v", record)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(entry.Value, &fields); err != nil {
			t.Fatal(err)
		}
		if len(fields) != 8 {
			t.Fatalf("record fields = %s", entry.Value)
		}
		for _, field := range []string{"v", "tokens_milli", "ts_ms", "block_until_ms", "block_reason", "rate_milli", "burst", "writer"} {
			if _, exists := fields[field]; !exists {
				t.Errorf("missing field %s", field)
			}
		}
		_, creates, updates := rate.calls("rl.grafana.render_panel")
		if creates != 1 || updates != 0 {
			t.Fatalf("first use creates=%d updates=%d", creates, updates)
		}
	})

	t.Run("Concurrent create rereads and retries", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		manifest := testManifest(MustPolicy("grafana.render_panel", 0.5, 2))
		a, _, _ := newTestLimiter(t, rate, nil, clock, manifest)
		b, _, _ := newTestLimiter(t, rate, nil, clock, manifest)
		b.instance = "instance-b"
		var barrier sync.WaitGroup
		barrier.Add(2)
		var calls atomic.Int32
		rate.beforeCreate = func(string) {
			if calls.Add(1) <= 2 {
				barrier.Done()
				barrier.Wait()
			}
		}
		results := make(chan AcquireResult, 2)
		errs := make(chan error, 2)
		for _, l := range []*Limiter{a, b} {
			go func(l *Limiter) {
				result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "race", KeyRequest{Key: "grafana.render_panel"}))
				results <- result
				errs <- err
			}(l)
		}
		for i := 0; i < 2; i++ {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
			if result := <-results; result.Grant == nil {
				t.Fatalf("concurrent creator did not retry: %+v", result)
			}
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.render_panel")).TokensMilli; got != 0 {
			t.Fatalf("final tokens = %d, want 0", got)
		}
		_, creates, updates := rate.calls("rl.grafana.render_panel")
		if creates != 2 || updates != 1 {
			t.Fatalf("create calls = %d, updates = %d; want two create attempts and one CAS retry", creates, updates)
		}
		if got := a.Metrics().Counter(MetricCASConflicts, "grafana.render_panel", "") + b.Metrics().Counter(MetricCASConflicts, "grafana.render_panel", ""); got != 1 {
			t.Fatalf("CAS conflicts = %v, want 1", got)
		}
	})

	t.Run("Embedded JetStream grants only the shared burst", func(t *testing.T) {
		server := testnats.Start(t)
		conn, err := natsx.OpenRole(context.Background(), natsx.Config{
			URL: server.URL(), User: testnats.User, Password: testnats.Password, Replicas: 1,
		}, natsx.RoleEffector)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(conn.Close)
		rate, err := conn.Store(store.KindRate)
		if err != nil {
			t.Fatal(err)
		}
		l, err := New(Config{Instance: "jetstream-a", Target: "grafana", RateStore: rate, Rate: testManifest(MustPolicy("grafana.render_panel", 0.5, 2)), CASJitter: func(int) time.Duration { return 0 }})
		if err != nil {
			t.Fatal(err)
		}
		const workers = 12
		var wg sync.WaitGroup
		grants := make(chan int, workers)
		refusals := make(chan string, workers)
		errs := make(chan error, workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				now := time.Now()
				result, err := l.Acquire(context.Background(), AcquireRequest{
					Keys: []KeyRequest{{Key: "grafana.render_panel"}}, Limits: OperationLimits{DeferMax: 0, MaxAttempts: 1},
					NotAfter: now.Add(time.Minute), AttemptDeadline: now.Add(30 * time.Second), NumDelivered: 1,
				})
				if err != nil {
					errs <- err
					return
				}
				if result.Grant != nil {
					grants <- len(result.Grant.Tokens)
				} else {
					refusals <- result.Refusal.Reason
				}
			}()
		}
		wg.Wait()
		close(grants)
		close(refusals)
		close(errs)
		for err := range errs {
			t.Errorf("acquire: %v", err)
		}
		total := 0
		for granted := range grants {
			total += granted
		}
		if total != 2 {
			t.Fatalf("granted tokens = %d, want shared burst 2", total)
		}
		for reason := range refusals {
			if reason != ReasonLocalLimit && reason != ReasonContention {
				t.Errorf("unexpected refusal %q", reason)
			}
		}
		entry, err := rate.Get(context.Background(), "rl.grafana.render_panel")
		if err != nil {
			t.Fatal(err)
		}
		record, err := decodeBucket(entry.Value, MustPolicy("grafana.render_panel", 0.5, 2))
		if err != nil {
			t.Fatal(err)
		}
		if record.TokensMilli < 0 || record.TokensMilli >= 1000 {
			t.Fatalf("stored tokens = %d, want only sub-token refill after the burst", record.TokensMilli)
		}
	})

	t.Run("Unknown record fields and payload are rejected", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 0.5, 2)
		rate.seed(t, "rl.grafana.render_panel", map[string]any{
			"v": 1, "tokens_milli": 1000, "ts_ms": clock.Now().UnixMilli(), "block_until_ms": 0,
			"block_reason": nil, "rate_milli": 500, "burst": 2, "writer": "other", "comment": "secret payload",
		}, clock.Now())
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		_, err := l.Acquire(context.Background(), testAcquireRequest(clock, "bad", KeyRequest{Key: "grafana.render_panel"}))
		if !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("unknown field error = %v", err)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.render_panel")).TokensMilli; got != 1000 {
			t.Fatalf("invalid record was changed: %d", got)
		}
	})

	t.Run("Bucket record invariants reject malformed states", func(t *testing.T) {
		policy := MustPolicy("grafana.render_panel", 0.5, 2)
		valid := BucketRecord{V: 1, TokensMilli: 1000, TSMS: 1, RateMilli: 500, Burst: 2, Writer: "writer"}
		for name, mutate := range map[string]func(*BucketRecord){
			"version":              func(r *BucketRecord) { r.V = 0 },
			"negative ts":          func(r *BucketRecord) { r.TSMS = -1 },
			"negative block":       func(r *BucketRecord) { r.BlockUntilMS = -1 },
			"zero rate":            func(r *BucketRecord) { r.RateMilli = 0 },
			"rate above maximum":   func(r *BucketRecord) { r.RateMilli = 1000001 },
			"zero burst":           func(r *BucketRecord) { r.Burst = 0 },
			"large burst":          func(r *BucketRecord) { r.Burst = 1001 },
			"reason":               func(r *BucketRecord) { r.BlockReason = stringPointer("other") },
			"reason without block": func(r *BucketRecord) { r.BlockReason = stringPointer("http_429") },
			"block without reason": func(r *BucketRecord) { r.BlockUntilMS = 2 },
			"above burst":          func(r *BucketRecord) { r.TokensMilli = 2001 },
			"below global reserve": func(r *BucketRecord) { r.TokensMilli = -1000001 },
			"writer":               func(r *BucketRecord) { r.Writer = "" },
			"writer grammar":       func(r *BucketRecord) { r.Writer = "INVALID" },
		} {
			t.Run(name, func(t *testing.T) {
				record := valid
				mutate(&record)
				if err := record.Validate(policy); err == nil {
					t.Fatalf("malformed record accepted: %+v", record)
				}
			})
		}
		if err := decodeExact([]byte(`{} {}`), &map[string]any{}); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("trailing JSON error = %v", err)
		}
	})
}
