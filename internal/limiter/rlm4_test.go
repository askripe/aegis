package limiter

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestRLM_4_ClockHandling(t *testing.T) {
	t.Run("Instance with a slow clock", func(t *testing.T) {
		local := newFakeClock()
		local.Set(time.Date(2026, 11, 25, 10, 0, 3, 0, time.UTC))
		server := newFakeClock()
		server.Set(local.Now())
		rate := newMemoryStore(server.Now)
		storedTS := time.Date(2026, 11, 25, 10, 0, 5, 0, time.UTC).UnixMilli()
		policy := MustPolicy("grafana.render_panel", 0.5, 2, 0)
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 1000, TSMS: storedTS, RateMilli: 500, Burst: 2, Writer: "other"}, server.Now())
		l, _, _ := newTestLimiter(t, rate, nil, local, testManifest(policy))
		result, err := l.Acquire(context.Background(), testAcquireRequest(local, "slow", KeyRequest{Key: "grafana.render_panel"}))
		if err != nil || result.Grant == nil {
			t.Fatalf("slow-clock acquire = %+v, %v", result, err)
		}
		record := decodeBucketForTest(t, rate.read(t, "rl.grafana.render_panel"))
		if record.TokensMilli != 0 || record.TSMS != storedTS {
			t.Fatalf("slow clock refilled or moved ts backward: %+v", record)
		}
	})

	t.Run("Instance with a fast clock", func(t *testing.T) {
		local := newFakeClock()
		local.Set(time.Date(2026, 11, 25, 10, 0, 5, 0, time.UTC))
		server := newFakeClock()
		server.Set(time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC))
		rate := newMemoryStore(server.Now)
		policy := MustPolicy("grafana.render_panel", 0.5, 2, 0)
		l, _, logs := newTestLimiter(t, rate, nil, local, testManifest(policy))
		request := testAcquireRequest(local, "fast", KeyRequest{Key: "grafana.render_panel"})
		result, err := l.Acquire(context.Background(), request)
		if err != nil || result.Grant == nil {
			t.Fatalf("fast first acquire = %+v, %v", result, err)
		}
		if got := l.Metrics().Gauge(MetricClockSkew, ""); got != 5 {
			t.Fatalf("clock skew = %v, want 5", got)
		}
		if got := strings.Count(logs.String(), "rate_clock_skew"); got != 1 {
			t.Fatalf("skew logs = %d, want 1: %s", got, logs.String())
		}
		if delta := l.correctedNow().Sub(server.Now()); delta != 0 {
			t.Fatalf("corrected clock differs from server by %s", delta)
		}
		result, err = l.Acquire(context.Background(), request)
		if err != nil || result.Grant == nil {
			t.Fatalf("fast corrected acquire = %+v, %v", result, err)
		}
		if got := strings.Count(logs.String(), "rate_clock_skew"); got != 1 {
			t.Fatalf("skew log was not throttled: %d", got)
		}
		local.Advance(61 * time.Second)
		server.Advance(61 * time.Second)
		_, err = l.Acquire(context.Background(), request)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Count(logs.String(), "rate_clock_skew"); got != 2 {
			t.Fatalf("skew logs after one minute = %d, want 2", got)
		}
	})

	t.Run("Idle key does not look like skew", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4, 0)
		old := clock.Now().Add(-10 * time.Minute)
		rate.seed(t, "rl.youtrack.write", BucketRecord{V: 1, TokensMilli: 0, TSMS: old.UnixMilli(), RateMilli: 2000, Burst: 4, Writer: "other"}, old)
		l, _, logs := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "idle", KeyRequest{Key: "youtrack.write"}))
		if err != nil || result.Grant == nil {
			t.Fatalf("idle acquire = %+v, %v", result, err)
		}
		record := decodeBucketForTest(t, rate.read(t, "rl.youtrack.write"))
		if record.TokensMilli != 3000 || record.TSMS != clock.Now().UnixMilli() {
			t.Fatalf("idle refill = %+v, want 3000 at current ts", record)
		}
		if got := l.Metrics().Gauge(MetricClockSkew, ""); got != 0 {
			t.Fatalf("idle record caused skew %v", got)
		}
		if strings.Contains(logs.String(), "rate_clock_skew") {
			t.Fatalf("idle record logged skew: %s", logs.String())
		}
	})

	t.Run("Skew EWMA uses only exact own revisions", func(t *testing.T) {
		local := newFakeClock()
		local.Set(time.Date(2026, 11, 25, 10, 0, 5, 0, time.UTC))
		server := newFakeClock()
		server.Set(time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC))
		rate := newMemoryStore(server.Now)
		policy := MustPolicy("grafana.render_panel", 0.5, 2)
		l, _, _ := newTestLimiter(t, rate, nil, local, testManifest(policy))
		data, _ := encodeRecord(BucketRecord{V: 1, TokensMilli: 0, TSMS: server.Now().UnixMilli(), RateMilli: 500, Burst: 2, Writer: l.instance})
		rate.mu.Lock()
		rate.revision++
		firstRevision := rate.revision
		rate.entries["rl.grafana.render_panel"] = memoryEntry{value: data, rev: firstRevision, created: server.Now()}
		rate.mu.Unlock()
		l.observeOwnWrite("grafana.render_panel", l.instance, firstRevision, local.Now())
		if got := l.Metrics().Gauge(MetricClockSkew, ""); got != 5 {
			t.Fatalf("first skew sample = %v", got)
		}
		local.Set(server.Now().Add(time.Second))
		rate.mu.Lock()
		rate.revision++
		secondRevision := rate.revision
		rate.entries["rl.grafana.render_panel"] = memoryEntry{value: data, rev: secondRevision, created: server.Now()}
		rate.mu.Unlock()
		l.observeOwnWrite("grafana.render_panel", l.instance, secondRevision, local.Now())
		if got := l.Metrics().Gauge(MetricClockSkew, ""); got != 4.2 {
			t.Fatalf("EWMA skew = %v, want 4.2", got)
		}
		rate.mu.Lock()
		rate.revision++
		newer := rate.revision
		rate.entries["rl.grafana.render_panel"] = memoryEntry{value: data, rev: newer, created: server.Now().Add(time.Hour)}
		rate.mu.Unlock()
		l.observeOwnWrite("grafana.render_panel", l.instance, secondRevision, local.Now())
		if got := l.Metrics().Gauge(MetricClockSkew, ""); got != 4.2 {
			t.Fatalf("newer/other revision changed skew to %v", got)
		}
	})

	t.Run("Refusal never samples another writer", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("grafana.render_panel", 0.5, 2, 0)
		old := clock.Now().Add(-time.Hour)
		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 0, TSMS: clock.Now().UnixMilli(), RateMilli: 500, Burst: 2, Writer: "other"}, old)
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		request := testAcquireRequest(clock, "refused", KeyRequest{Key: "grafana.render_panel"})
		request.Limits.DeferMax = 0
		result, err := l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil {
			t.Fatalf("expected refusal: %+v, %v", result, err)
		}
		l.clockMu.RLock()
		measured := l.skewMeasured
		l.clockMu.RUnlock()
		if measured {
			t.Fatal("another writer's idle timestamp became a skew sample")
		}
	})
}
