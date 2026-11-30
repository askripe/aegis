package limiter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

func TestRLM_11_LimiterObservability(t *testing.T) {
	t.Run("Pause visible", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"youtrack.write"}, StatusCode: 429, RetryAfter: "35"}); err != nil {
			t.Fatal(err)
		}
		if got := l.Metrics().Counter(MetricPauses, "youtrack.write", ""); got != 1 {
			t.Fatalf("pause counter = %v", got)
		}
		want := float64(clock.Now().Add(35*time.Second).UnixMilli()) / 1000
		if got := l.Metrics().Gauge(MetricBlockUntil, "youtrack.write"); got != want {
			t.Fatalf("block gauge = %v, want %v", got, want)
		}
		var exposition bytes.Buffer
		if err := l.Metrics().WritePrometheus(&exposition); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(exposition.String(), `aegis_limiter_pauses_total{key="youtrack.write"} 1`) || !strings.Contains(exposition.String(), "# TYPE aegis_limiter_block_until_seconds gauge") {
			t.Fatalf("pause exposition = %s", exposition.String())
		}
	})

	t.Run("Every limiter metric family has real inputs and labels", func(t *testing.T) {
		local := newFakeClock()
		local.Set(time.Date(2026, 11, 25, 10, 0, 5, 0, time.UTC))
		server := newFakeClock()
		server.Set(time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC))
		rate := newMemoryStore(server.Now)
		effects := newMemoryStore(server.Now)
		manifest := testManifest(
			MustPolicy("youtrack.write", 2, 4),
			MustPolicy("youtrack.read", 5, 10),
			MustPolicy("grafana.render_panel", 1, 1, 0),
		)
		l, _, _ := newTestLimiter(t, rate, effects, local, manifest)
		l.registry = RegistryViewFunc(func(string) (int, time.Time, bool) { return 3, local.Now(), true })

		result, err := l.Acquire(context.Background(), testAcquireRequest(local, "grant", KeyRequest{Key: "youtrack.write"}))
		if err != nil || result.Grant == nil {
			t.Fatal(err)
		}
		rate.seed(t, "rl.youtrack.write", BucketRecord{V: 1, TokensMilli: 0, TSMS: local.Now().UnixMilli(), RateMilli: 2000, Burst: 4, Writer: "seed"}, server.Now())
		request := testAcquireRequest(local, "refuse", KeyRequest{Key: "youtrack.write"})
		request.Limits.HoldMax = 0
		request.Limits.DeferMax = 0
		result, err = l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil {
			t.Fatal("expected local refusal")
		}

		rate.queueCreateError("rl.youtrack.read", store.ErrExists)
		result, err = l.Acquire(context.Background(), testAcquireRequest(local, "conflict", KeyRequest{Key: "youtrack.read"}))
		if err != nil || result.Grant == nil {
			t.Fatalf("create conflict retry = %+v, %v", result, err)
		}

		rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 300, TSMS: local.Now().UnixMilli(), RateMilli: 1000, Burst: 1, Writer: "seed"}, server.Now())
		result, err = l.AcquireHeld(context.Background(), testAcquireRequest(local, "hold", KeyRequest{Key: "grafana.render_panel"}), nil, nil)
		if err != nil || result.Grant == nil {
			t.Fatalf("hold = %+v, %v", result, err)
		}

		deferRequest := testAcquireRequest(local, "defer", KeyRequest{Key: "youtrack.write"})
		refusal := Refusal{Key: "youtrack.write", Keys: []string{"youtrack.write"}, Reason: ReasonUpstreamPause, Wait: 9 * time.Second, ExpectedStart: local.Now().Add(9 * time.Second), Policy: MustPolicy("youtrack.write", 2, 4)}
		waiting := testWaitingInput(local, "defer")
		result, err = l.HandleRefusal(context.Background(), deferRequest, AcquireResult{Refusal: &refusal, Decision: Decide(deferRequest, NewDeferRecord(), refusal, local.Now()), Accounting: NewDeferRecord()}, &waiting)
		if err != nil || result.Decision.Kind != DecisionDefer {
			t.Fatalf("defer = %+v, %v", result, err)
		}

		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"youtrack.write"}, StatusCode: 429, RetryAfter: "35"}); err != nil {
			t.Fatal(err)
		}
		request.NumDelivered++
		result, err = l.Acquire(context.Background(), request)
		if err != nil || result.Refusal == nil || result.Refusal.Reason != ReasonUpstreamPause {
			t.Fatalf("pause refusal = %+v, %v", result, err)
		}

		for i := 0; i < 8; i++ {
			rate.queueUpdateError("rl.youtrack.read", store.ErrRevision)
		}
		result, err = l.Acquire(context.Background(), testAcquireRequest(local, "contention", KeyRequest{Key: "youtrack.read"}))
		if err != nil || result.Refusal == nil || result.Refusal.Reason != ReasonContention {
			t.Fatalf("contention refusal = %+v, %v", result, err)
		}

		concurrency := testWaitingInput(local, "concurrency")
		concurrency.LimiterKeys = []string{"youtrack.write"}
		concurrency.Policy = MustPolicy("youtrack.write", 2, 4)
		concurrency.SlotWait = 3 * time.Second
		concurrency.ExpectedStart = local.Now()
		if !l.EmitConcurrencyWaiting(context.Background(), concurrency) {
			t.Fatal("concurrency signal not emitted")
		}

		checks := []struct {
			name, key, reason string
			minimum           float64
		}{
			{MetricTokensGranted, "youtrack.write", "", 1},
			{MetricRefusals, "youtrack.write", ReasonLocalLimit, 1},
			{MetricRefusals, "youtrack.write", ReasonUpstreamPause, 1},
			{MetricRefusals, "youtrack.read", ReasonContention, 1},
			{MetricRefusals, "youtrack.write", ReasonConcurrency, 1},
			{MetricHolds, "grafana.render_panel", "", 1},
			{MetricDeferrals, "youtrack.write", "", 1},
			{MetricCASConflicts, "youtrack.read", "", 1},
			{MetricPauses, "youtrack.write", "", 1},
			{MetricWaitingSignals, "youtrack.write", "", 1},
		}
		for _, check := range checks {
			if got := l.Metrics().Counter(check.name, check.key, check.reason); got < check.minimum {
				t.Errorf("%s{key=%s,reason=%s} = %v, want >=%v", check.name, check.key, check.reason, got, check.minimum)
			}
		}
		if got := l.Metrics().Gauge(MetricClockSkew, ""); got <= 2 {
			t.Fatalf("clock skew gauge = %v, want measured skew above 2s", got)
		}
		if got := l.Metrics().Gauge(MetricBlockUntil, "youtrack.write"); got == 0 {
			t.Fatal("block gauge has no pause input")
		}
		var exposition bytes.Buffer
		if err := l.Metrics().WritePrometheus(&exposition); err != nil {
			t.Fatal(err)
		}
		for _, family := range []string{MetricTokensGranted, MetricRefusals, MetricHolds, MetricDeferrals, MetricCASConflicts, MetricPauses, MetricWaitingSignals, MetricBlockUntil, MetricClockSkew} {
			if !strings.Contains(exposition.String(), family) {
				t.Errorf("exposition misses %s", family)
			}
		}
	})

	t.Run("Dynamic issue scope cannot create an issue-id metric label", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		manifest := testManifest(MustPolicy("youtrack.issue.<sub>", 2, 4))
		l, _, _ := newTestLimiter(t, rate, nil, clock, manifest)
		key := "youtrack.issue.iti-42"
		if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{key}, StatusCode: 429, RetryAfter: "35"}); err != nil {
			t.Fatal(err)
		}
		if got := l.Metrics().Counter(MetricPauses, "other", ""); got != 1 {
			t.Fatalf("sanitized pause counter = %v, want 1", got)
		}
		var exposition bytes.Buffer
		if err := l.Metrics().WritePrometheus(&exposition); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(exposition.String(), "iti-42") || strings.Contains(exposition.String(), "ITI-42") {
			t.Fatalf("issue id escaped into metric labels: %s", exposition.String())
		}
		if !strings.Contains(exposition.String(), `aegis_limiter_pauses_total{key="other"} 1`) {
			t.Fatalf("missing closed-set other label: %s", exposition.String())
		}
	})

	t.Run("Multi-key waiting increments every refusing key", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		manifest := testManifest(MustPolicy("grafana.read", 10, 20), MustPolicy("grafana.render_panel", 0.5, 2))
		l, _, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, manifest)
		input := testWaitingInput(clock, "multi-key-metrics")
		input.Target = "grafana"
		input.Op = "render_panel"
		input.Reason = ReasonLocalLimit
		input.LimiterKeys = []string{"grafana.read", "grafana.render_panel"}
		input.ExpectedStart = clock.Now().Add(9 * time.Second)
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatal("multi-key waiting was not published")
		}
		for _, key := range input.LimiterKeys {
			if got := l.Metrics().Counter(MetricWaitingSignals, key, ""); got != 1 {
				t.Errorf("waiting counter for %s = %v, want 1", key, got)
			}
		}
	})

	t.Run("Metric updates are race safe", func(t *testing.T) {
		metrics := NewMetrics()
		var wg sync.WaitGroup
		for i := 0; i < 100; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				metrics.add(MetricTokensGranted, "youtrack.write", "", 1)
				metrics.set(MetricDegraded, "youtrack.write", 1)
			}()
		}
		wg.Wait()
		if got := metrics.Counter(MetricTokensGranted, "youtrack.write", ""); got != 100 {
			t.Fatalf("concurrent counter = %v", got)
		}
		if got := metrics.Gauge(MetricDegraded, "youtrack.write"); got != 1 {
			t.Fatalf("concurrent gauge = %v", got)
		}
	})

	t.Run("Logs carry keys and no command payload or credentials", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		policy := MustPolicy("youtrack.write", 2, 4)
		rate.queueGetError("rl.youtrack.write", errors.New("secret-comment-text and authorization-token must not be logged"))
		l, _, logs := newTestLimiter(t, rate, nil, clock, testManifest(policy))
		l.enterDegraded("youtrack.write", policy, clock.Now())
		for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
			if line == "" {
				continue
			}
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatal(err)
			}
			if record["key"] != "youtrack.write" {
				t.Fatalf("log lacks limiter key: %s", line)
			}
		}
		for _, forbidden := range []string{"secret-comment-text", "authorization-token", "ITI-42", "Bearer "} {
			if strings.Contains(logs.String(), forbidden) {
				t.Fatalf("log contains forbidden payload %q: %s", forbidden, logs.String())
			}
		}
	})

	t.Run("Validation errors never echo untrusted payloads", func(t *testing.T) {
		const secret = "secret comment text / Authorization: Bearer TOKEN"
		policy := MustPolicy("youtrack.write", 2, 4)
		clock := newFakeClock()
		l, _, _ := newTestLimiter(t, newMemoryStore(clock.Now), nil, clock, testManifest(policy))
		bucket := BucketRecord{V: 1, TokensMilli: 1000, TSMS: 1, RateMilli: 2000, Burst: 4, Writer: "writer", BlockUntilMS: 2, BlockReason: stringPointer(secret)}
		deferRecord := NewDeferRecord()
		deferRecord.LastExpectedStart = stringPointer(secret)
		var errorsToCheck []error
		for _, check := range []func() error{
			func() error { return ValidateKey(secret) },
			func() error { return ValidateKeyTemplate(secret) },
			func() error {
				_, err := l.Acquire(context.Background(), testAcquireRequest(clock, "secret", KeyRequest{Key: secret}))
				return err
			},
			func() error {
				return l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{secret}, StatusCode: 429})
			},
			func() error { _, err := ParseRetryAfter(secret, time.Now(), 0); return err },
			func() error { return bucket.Validate(policy) },
			func() error { return deferRecord.Validate() },
		} {
			errorsToCheck = append(errorsToCheck, check())
		}
		for i, err := range errorsToCheck {
			if err == nil {
				t.Errorf("malformed input %d was accepted", i)
				continue
			}
			if strings.Contains(err.Error(), secret) {
				t.Errorf("error %d echoed secret payload: %v", i, err)
			}
		}
	})
}
