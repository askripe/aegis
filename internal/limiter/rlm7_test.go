package limiter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRLM_7_UpstreamPausesAreShared(t *testing.T) {
	t.Run("429 seen by one instance", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		manifest := RateManifest{Policies: youtrackTestPolicies(), PauseGroup: []string{"youtrack.read", "youtrack.write"}}
		a, _, _ := newTestLimiter(t, rate, nil, clock, manifest)
		b, _, _ := newTestLimiter(t, rate, nil, clock, manifest)
		c, _, _ := newTestLimiter(t, rate, nil, clock, manifest)
		if err := a.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"youtrack.write"}, StatusCode: 429, RetryAfter: "35"}); err != nil {
			t.Fatal(err)
		}
		record := decodeBucketForTest(t, rate.read(t, "rl.youtrack.write"))
		if record.BlockUntilMS != clock.Now().Add(35*time.Second).UnixMilli() || record.TokensMilli != 0 || record.BlockReason == nil || *record.BlockReason != "retry_after" {
			t.Fatalf("paused write record = %+v", record)
		}
		for name, l := range map[string]*Limiter{"B": b, "C": c} {
			request := testAcquireRequest(clock, name, KeyRequest{Key: "youtrack.write"})
			request.Limits.HoldMax = 0
			request.Limits.DeferMax = 0
			result, err := l.Acquire(context.Background(), request)
			if err != nil || result.Grant != nil || result.Refusal == nil || result.Refusal.Reason != ReasonUpstreamPause || result.Refusal.Wait != 35*time.Second {
				t.Fatalf("instance %s acquire during pause = %+v, %v", name, result, err)
			}
		}
	})

	t.Run("YouTrack 429 pauses reads too", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		manifest := RateManifest{Policies: youtrackTestPolicies(), PauseGroup: []string{"youtrack.read", "youtrack.write"}}
		l, _, _ := newTestLimiter(t, rate, nil, clock, manifest)
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"youtrack.write"}, StatusCode: 429, RetryAfter: "5"}); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"youtrack.write", "youtrack.read"} {
			record := decodeBucketForTest(t, rate.read(t, "rl."+key))
			if record.BlockUntilMS != clock.Now().Add(5*time.Second).UnixMilli() {
				t.Fatalf("%s pause = %+v", key, record)
			}
		}
		request := testAcquireRequest(clock, "read", KeyRequest{Key: "youtrack.read"})
		request.Limits.HoldMax = 0
		request.Limits.DeferMax = 0
		result, err := l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil || result.Refusal.Reason != ReasonUpstreamPause {
			t.Fatalf("read was not paused: %+v, %v", result, err)
		}
	})

	t.Run("Retry-After as HTTP date", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 0.5, 2)
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"grafana.render_panel"}, StatusCode: 429, RetryAfter: "Wed, 25 Nov 2026 10:00:30 GMT"}); err != nil {
			t.Fatal(err)
		}
		record := decodeBucketForTest(t, rate.read(t, "rl.grafana.render_panel"))
		want := time.Date(2026, 11, 25, 10, 0, 30, 0, time.UTC).UnixMilli()
		if record.BlockUntilMS != want {
			t.Fatalf("HTTP-date block_until_ms = %d, want %d", record.BlockUntilMS, want)
		}
	})

	t.Run("503 fallback parsing and one-hour cap", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.read", 10, 20)
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"grafana.read"}, StatusCode: 503, RetryAfter: "7"}); err != nil {
			t.Fatal(err)
		}
		record := decodeBucketForTest(t, rate.read(t, "rl.grafana.read"))
		if record.BlockUntilMS != clock.Now().Add(7*time.Second).UnixMilli() || record.BlockReason == nil || *record.BlockReason != "retry_after" {
			t.Fatalf("503 pause = %+v", record)
		}
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"grafana.read"}, StatusCode: 503, Backoff: time.Second}); err == nil {
			t.Fatal("503 without Retry-After raised a pause")
		}
		delay, err := ParseRetryAfter("7200", clock.Now(), 0)
		if err != nil || delay != time.Hour {
			t.Fatalf("capped Retry-After = %s, %v", delay, err)
		}
		delay, err = ParseRetryAfter("", clock.Now(), 9*time.Second)
		if err != nil || delay != 9*time.Second {
			t.Fatalf("fallback = %s, %v", delay, err)
		}
		if _, err := ParseRetryAfter("+5", clock.Now(), 0); err == nil {
			t.Fatal("signed delta-seconds accepted")
		}
		delay, err = ParseRetryAfter("999999999999999999999", clock.Now(), 0)
		if err != nil || delay != time.Hour {
			t.Fatalf("arbitrary-precision delta-seconds = %s, %v", delay, err)
		}
		delay, err = ParseRetryAfter("0000000005", clock.Now(), 0)
		if err != nil || delay != 5*time.Second {
			t.Fatalf("zero-padded delta-seconds = %s, %v", delay, err)
		}
		if _, err := ParseRetryAfter("not-a-date", clock.Now(), 0); err == nil {
			t.Fatal("invalid Retry-After accepted")
		}
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"grafana.read"}, StatusCode: 429, Backoff: 11 * time.Second}); err != nil {
			t.Fatal(err)
		}
		record = decodeBucketForTest(t, rate.read(t, "rl.grafana.read"))
		if record.BlockReason == nil || *record.BlockReason != "http_429" {
			t.Fatalf("429 without hint reason = %+v", record.BlockReason)
		}
	})

	t.Run("Pause never shortens under concurrent penalties", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.seed(t, "rl.youtrack.write", BucketRecord{V: 1, TokensMilli: 4000, TSMS: clock.Now().UnixMilli(), RateMilli: 2000, Burst: 4, Writer: "seed"}, clock.Now())
		a, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		b, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		b.instance = "instance-b"
		var barrier sync.WaitGroup
		barrier.Add(2)
		var updates atomic.Int32
		rate.beforeUpdate = func(string, uint64) {
			if updates.Add(1) <= 2 {
				barrier.Done()
				barrier.Wait()
			}
		}
		errs := make(chan error, 2)
		for _, pause := range []struct {
			l    *Limiter
			hint string
		}{{a, "35"}, {b, "5"}} {
			go func(p struct {
				l    *Limiter
				hint string
			}) {
				errs <- p.l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"youtrack.write"}, StatusCode: 429, RetryAfter: p.hint})
			}(pause)
		}
		for i := 0; i < 2; i++ {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
		record := decodeBucketForTest(t, rate.read(t, "rl.youtrack.write"))
		if record.BlockUntilMS != clock.Now().Add(35*time.Second).UnixMilli() || record.TokensMilli != 0 {
			t.Fatalf("concurrent pause shortened or refilled: %+v", record)
		}
		clock.Advance(36 * time.Second)
		request := testAcquireRequest(clock, "after", KeyRequest{Key: "youtrack.write"})
		result, err := a.Acquire(context.Background(), request)
		if err != nil || result.Grant == nil {
			t.Fatalf("pause did not end by time: %+v, %v", result, err)
		}
	})

	t.Run("Templated pause group preserves key form", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		manifest := RateManifest{
			Policies:   []Policy{MustPolicy("youtrack.issue.<sub>", 2, 4), MustPolicy("youtrack.read", 5, 10)},
			PauseGroup: []string{"youtrack.issue.<sub>", "youtrack.read"},
		}
		l, _, _ := newTestLimiter(t, rate, nil, clock, manifest)
		used := "youtrack.issue.iti-42"
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{used}, StatusCode: 429, RetryAfter: "5"}); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{used, "youtrack.read"} {
			if decodeBucketForTest(t, rate.read(t, "rl."+key)).BlockUntilMS == 0 {
				t.Fatalf("%s was not paused", key)
			}
		}
	})

	t.Run("Every templated sub expands the complete pause group", func(t *testing.T) {
		keys, err := PauseKeys(
			[]string{"youtrack.issue.iti-1", "youtrack.issue.iti-2"},
			[]string{"youtrack.issue.<sub>", "youtrack.comment.<sub>"},
		)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"youtrack.comment.iti-1", "youtrack.comment.iti-2", "youtrack.issue.iti-1", "youtrack.issue.iti-2"}
		if len(keys) != len(want) {
			t.Fatalf("pause keys = %v, want %v", keys, want)
		}
		for i := range want {
			if keys[i] != want[i] {
				t.Fatalf("pause keys = %v, want %v", keys, want)
			}
		}
	})

	t.Run("Penalty store failure keeps a degraded local pause", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.queueGetError("rl.youtrack.write", errors.New("loopback KV unavailable"))
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"youtrack.write"}, StatusCode: 429, RetryAfter: "35"}); err != nil {
			t.Fatal(err)
		}
		if got := l.Metrics().Gauge(MetricDegraded, "youtrack.write"); got != 1 {
			t.Fatalf("degraded gauge = %v", got)
		}
		request := testAcquireRequest(clock, "degraded", KeyRequest{Key: "youtrack.write"})
		request.Limits.HoldMax = 0
		request.Limits.DeferMax = 0
		result, err := l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil || result.Refusal.Reason != ReasonUpstreamPause || !result.Refusal.Degraded {
			t.Fatalf("degraded pause acquire = %+v, %v", result, err)
		}
		if !rate.absent("rl.youtrack.write") {
			t.Fatal("local degraded pause was merged into shared store")
		}
	})

	t.Run("Penalty update failure falls back without a shared write", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.seed(t, "rl.youtrack.write", BucketRecord{V: 1, TokensMilli: 4000, TSMS: clock.Now().UnixMilli(), RateMilli: 2000, Burst: 4, Writer: "seed"}, clock.Now())
		rate.queueUpdateError("rl.youtrack.write", errors.New("loopback update unavailable"))
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"youtrack.write"}, StatusCode: 429, RetryAfter: "35"}); err != nil {
			t.Fatal(err)
		}
		shared := decodeBucketForTest(t, rate.read(t, "rl.youtrack.write"))
		if shared.BlockUntilMS != 0 || shared.TokensMilli != 4000 {
			t.Fatalf("failed penalty changed shared record: %+v", shared)
		}
		if got := l.Metrics().Gauge(MetricDegraded, "youtrack.write"); got != 1 {
			t.Fatalf("degraded gauge = %v", got)
		}
		state := l.stateFor("youtrack.write")
		state.mu.Lock()
		defer state.mu.Unlock()
		if state.local.blockUntilMS != clock.Now().Add(35*time.Second).UnixMilli() || state.local.tokensMilli != 0 {
			t.Fatalf("local penalty = %+v", state.local)
		}
	})
}
