package limiter

import (
	"context"
	"sync"
	"testing"
	"time"
)

type sinkCall struct {
	kind, name, key, reason string
	value                   float64
}

type recordingSink struct {
	mu    sync.Mutex
	calls []sinkCall
}

func (s *recordingSink) LimiterAdd(name, key, reason string, value float64) {
	s.record(sinkCall{kind: "add", name: name, key: key, reason: reason, value: value})
}

func (s *recordingSink) LimiterSet(name, key string, value float64) {
	s.record(sinkCall{kind: "set", name: name, key: key, value: value})
}

func (s *recordingSink) LimiterObserve(name, key string, value float64) {
	s.record(sinkCall{kind: "observe", name: name, key: key, value: value})
}

func (s *recordingSink) record(call sinkCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, call)
}

func (s *recordingSink) find(kind, name, key string) []sinkCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []sinkCall
	for _, call := range s.calls {
		if call.kind == kind && call.name == name && call.key == key {
			out = append(out, call)
		}
	}
	return out
}

func TestOBS12_LimiterSinkReceivesEveryInput(t *testing.T) {
	clock := newFakeClock()
	rate := newMemoryStore(clock.Now)
	effects := newMemoryStore(clock.Now)
	manifest := testManifest(MustPolicy("youtrack.write", 2, 4), MustPolicy("grafana.render_panel", 1, 1, 0))
	l, _, _ := newTestLimiter(t, rate, effects, clock, manifest)
	sink := &recordingSink{}
	l.metrics = NewMetricsWithSink(sink)

	rate.seed(t, "rl.youtrack.write", BucketRecord{V: 1, TokensMilli: 2000, TSMS: clock.Now().UnixMilli(), RateMilli: 2000, Burst: 4, Writer: "seed"}, clock.Now())
	result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "grant", KeyRequest{Key: "youtrack.write"}))
	if err != nil || result.Grant == nil {
		t.Fatalf("grant = %+v, %v", result, err)
	}
	fill := sink.find("set", MetricFillRatio, "youtrack.write")
	if len(fill) != 1 || fill[0].value != 0.5 {
		t.Fatalf("fill ratio inputs = %+v, want one 0.5", fill)
	}
	if granted := sink.find("add", MetricTokensGranted, "youtrack.write"); len(granted) != 1 || granted[0].value != 1 {
		t.Fatalf("granted inputs = %+v", granted)
	}
	if local := l.Metrics().Gauge(MetricFillRatio, "youtrack.write"); local != 0.5 {
		t.Fatalf("local fill ratio = %v", local)
	}

	rate.seed(t, "rl.grafana.render_panel", BucketRecord{V: 1, TokensMilli: 300, TSMS: clock.Now().UnixMilli(), RateMilli: 1000, Burst: 1, Writer: "seed"}, clock.Now())
	result, err = l.AcquireHeld(context.Background(), testAcquireRequest(clock, "hold", KeyRequest{Key: "grafana.render_panel"}), nil, nil)
	if err != nil || result.Grant == nil {
		t.Fatalf("hold = %+v, %v", result, err)
	}
	waits := sink.find("observe", MetricWait, "grafana.render_panel")
	if len(waits) != 1 || waits[0].value != 0.7 {
		t.Fatalf("hold wait inputs = %+v, want one 0.7 s", waits)
	}

	deferRequest := testAcquireRequest(clock, "defer", KeyRequest{Key: "youtrack.write"})
	refusal := Refusal{Key: "youtrack.write", Keys: []string{"youtrack.write"}, Reason: ReasonUpstreamPause, Wait: 9 * time.Second, ExpectedStart: clock.Now().Add(9 * time.Second), Policy: MustPolicy("youtrack.write", 2, 4)}
	result, err = l.HandleRefusal(context.Background(), deferRequest, AcquireResult{Refusal: &refusal, Decision: Decide(deferRequest, NewDeferRecord(), refusal, clock.Now()), Accounting: NewDeferRecord()}, nil)
	if err != nil || result.Decision.Kind != DecisionDefer {
		t.Fatalf("defer = %+v, %v", result, err)
	}
	waits = sink.find("observe", MetricWait, "youtrack.write")
	if len(waits) != 1 || waits[0].value != result.Decision.Delay.Seconds() {
		t.Fatalf("defer wait inputs = %+v, want one %v s", waits, result.Decision.Delay.Seconds())
	}
	if deferrals := sink.find("add", MetricDeferrals, "youtrack.write"); len(deferrals) != 1 {
		t.Fatalf("deferral inputs = %+v", deferrals)
	}

	if err := l.RaisePause(context.Background(), PauseRequest{UsedKeys: []string{"youtrack.write"}, StatusCode: 429, RetryAfter: "35"}); err != nil {
		t.Fatal(err)
	}
	if pauses := sink.find("add", MetricPauses, "youtrack.write"); len(pauses) != 1 {
		t.Fatalf("pause inputs = %+v", pauses)
	}
	if blocks := sink.find("set", MetricBlockUntil, "youtrack.write"); len(blocks) == 0 || blocks[len(blocks)-1].value != float64(clock.Now().Add(35*time.Second).UnixMilli())/1000 {
		t.Fatalf("block inputs = %+v", blocks)
	}
}

func TestOBS12_LimiterObserveWithoutSinkOrNegativeIsSilent(t *testing.T) {
	clock := newFakeClock()
	l, _, _ := newTestLimiter(t, newMemoryStore(clock.Now), nil, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
	l.metricObserve(MetricWait, "youtrack.write", 1)
	sink := &recordingSink{}
	l.metrics = NewMetricsWithSink(sink)
	l.metricObserve(MetricWait, "youtrack.write", -1)
	l.metricObserve(MetricWait, "youtrack.issue.iti-42", 2)
	if calls := sink.find("observe", MetricWait, "youtrack.write"); len(calls) != 0 {
		t.Fatalf("negative observation forwarded: %+v", calls)
	}
	if calls := sink.find("observe", MetricWait, "other"); len(calls) != 1 || calls[0].value != 2 {
		t.Fatalf("unconfigured key not collapsed to other: %+v", calls)
	}
	var nilMetrics *Metrics
	nilMetrics.add(MetricHolds, "youtrack.write", "", 1)
	nilMetrics.set(MetricBlockUntil, "youtrack.write", 1)
}

func TestOBS12_FillRatioIsClamped(t *testing.T) {
	now := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
	policy := MustPolicy("youtrack.write", 2, 4)
	for name, tc := range map[string]struct {
		record BucketRecord
		policy Policy
		want   float64
	}{
		"reserved below zero": {BucketRecord{TokensMilli: -3000, TSMS: now.UnixMilli()}, policy, 0},
		"half":                {BucketRecord{TokensMilli: 2000, TSMS: now.UnixMilli()}, policy, 0.5},
		"refilled to full":    {BucketRecord{TokensMilli: 0, TSMS: now.Add(-time.Hour).UnixMilli()}, policy, 1},
		"zero capacity":       {BucketRecord{TokensMilli: 1000, TSMS: now.UnixMilli()}, Policy{KeyTemplate: "x.y", Burst: 0}, 0},
	} {
		if got := fillRatio(tc.record, now, tc.policy); got != tc.want {
			t.Errorf("%s: fill ratio = %v, want %v", name, got, tc.want)
		}
	}
}
