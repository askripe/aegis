package limiter

import (
	"sort"
	"sync"
)

const (
	MetricTokensGranted  = "aegis_limiter_tokens_granted_total"
	MetricRefusals       = "aegis_limiter_refusals_total"
	MetricHolds          = "aegis_limiter_holds_total"
	MetricDeferrals      = "aegis_limiter_deferrals_total"
	MetricCASConflicts   = "aegis_limiter_cas_conflicts_total"
	MetricPauses         = "aegis_limiter_pauses_total"
	MetricWaitingSignals = "aegis_limiter_waiting_signals_total"
	MetricBlockUntil     = "aegis_limiter_block_until_seconds"
	MetricClockSkew      = "aegis_limiter_clock_skew_seconds"
	MetricDegraded       = "aegis_rate_degraded"
	MetricWait           = "aegis_limiter_wait_seconds"
	MetricFillRatio      = "aegis_limiter_bucket_fill_ratio"
)

// MetricSink receives every limiter metric input as it happens. The
// composition root adapts the process registry; the limiter itself stays free
// of any metrics implementation.
type MetricSink interface {
	LimiterAdd(name, key, reason string, value float64)
	LimiterSet(name, key string, value float64)
	LimiterObserve(name, key string, value float64)
}

// MetricSample is one bounded-cardinality limiter metric input. Reason is used
// only by the refusal counter; Key is empty only for the clock-skew gauge.
type MetricSample struct {
	Name   string
	Key    string
	Reason string
	Value  float64
	Gauge  bool
}

// Metrics is a thread-safe metrics input and a small Prometheus text exporter.
// The central observability package may mirror Samples into its own registry;
// limiter tests render it with a test-only Prometheus text writer.
type Metrics struct {
	mu      sync.RWMutex
	samples map[metricIdentity]float64
	gauges  map[metricIdentity]bool
	sink    MetricSink
}

type metricIdentity struct {
	name   string
	key    string
	reason string
}

// NewMetrics returns an initialized metric set.
func NewMetrics() *Metrics {
	return &Metrics{samples: make(map[metricIdentity]float64), gauges: make(map[metricIdentity]bool)}
}

// NewMetricsWithSink returns a metric set that also forwards every input to sink.
func NewMetricsWithSink(sink MetricSink) *Metrics {
	m := NewMetrics()
	m.sink = sink
	return m
}

// metricAdd and metricSet keep metric labels inside the configured closed set.
// Concrete configured keys retain their names; dynamic <sub> scopes and unknown
// values collapse to other so issue ids and other free text cannot become labels.
func (l *Limiter) metricAdd(name, key, reason string, value float64) {
	l.metrics.add(name, l.metricLabel(key), reason, value)
}

func (l *Limiter) metricSet(name, key string, value float64) {
	l.metrics.set(name, l.metricLabel(key), value)
}

// metricObserve forwards a histogram observation; the local exporter keeps no
// histograms.
func (l *Limiter) metricObserve(name, key string, value float64) {
	if l.metrics == nil || l.metrics.sink == nil || value < 0 {
		return
	}
	l.metrics.sink.LimiterObserve(name, l.metricLabel(key), value)
}

func (l *Limiter) metricLabel(key string) string {
	if key == "" {
		return ""
	}
	l.policyMu.RLock()
	defer l.policyMu.RUnlock()
	if _, configured := l.policies[key]; configured {
		return key
	}
	return "other"
}

func (m *Metrics) add(name, key, reason string, value float64) {
	if m == nil || value == 0 {
		return
	}
	id := metricIdentity{name: name, key: key, reason: reason}
	m.mu.Lock()
	m.samples[id] += value
	m.mu.Unlock()
	if m.sink != nil {
		m.sink.LimiterAdd(name, key, reason, value)
	}
}

func (m *Metrics) set(name, key string, value float64) {
	if m == nil {
		return
	}
	id := metricIdentity{name: name, key: key}
	m.mu.Lock()
	m.samples[id] = value
	m.gauges[id] = true
	m.mu.Unlock()
	if m.sink != nil {
		m.sink.LimiterSet(name, key, value)
	}
}

// Counter returns one counter value, or zero when it has not been observed.
func (m *Metrics) Counter(name, key, reason string) float64 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.samples[metricIdentity{name: name, key: key, reason: reason}]
}

// Gauge returns one gauge value, or zero when it has not been observed.
func (m *Metrics) Gauge(name, key string) float64 { return m.Counter(name, key, "") }

// Samples returns a stable, sorted copy suitable for a telemetry registry.
func (m *Metrics) Samples() []MetricSample {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	out := make([]MetricSample, 0, len(m.samples))
	for id, value := range m.samples {
		out = append(out, MetricSample{Name: id.name, Key: id.key, Reason: id.reason, Value: value, Gauge: m.gauges[id]})
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		if out[i].Key != out[j].Key {
			return out[i].Key < out[j].Key
		}
		return out[i].Reason < out[j].Reason
	})
	return out
}
