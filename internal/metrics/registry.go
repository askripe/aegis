package metrics

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

var (
	dynamicNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
	unitPattern        = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}(\.[a-z][a-z0-9_]{0,30})?$`)
	consumerPattern    = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,127}$`)
	limiterPattern     = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}\.[a-z][a-z0-9_]{0,30}(\.[a-z0-9_-]{1,64})?$`)
	versionPattern     = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z.+-]{0,127}$`)
	outcomePattern     = regexp.MustCompile(`^[a-z][a-z0-9_.:-]{0,63}$`)
	placeholderPattern = regexp.MustCompile(`^<[a-z_]+>$`)
)

// Build identifies one role's aegis_build_info series in a combined process.
type Build struct {
	Kind    string
	Version string
}

// Options configures a Registry.
type Options struct {
	// SeriesLimit is the maximum number of exported aegis time series, including
	// every histogram bucket, sum and count. Zero uses the normative bound of
	// 5000 aegis series.
	SeriesLimit int
	// Builds must contain every role kind represented by this process.
	Builds []Build
}

type seriesEntry struct {
	counter   prometheus.Counter
	gauge     prometheus.Gauge
	histogram prometheus.Observer
}

// Registry owns a bounded set of aegis vectors and an inner Prometheus
// registry. Go and process collectors are registered alongside aegis metrics.
type Registry struct {
	inner *prometheus.Registry
	limit int

	mu      sync.Mutex
	series  map[string]seriesEntry
	used    int
	allowed map[string]map[string]bool
	vectors map[string]any
	refused prometheus.Counter
}

// New constructs a registry and installs build, Go runtime and process metrics.
func New(opts Options) (*Registry, error) {
	if opts.SeriesLimit == 0 {
		opts.SeriesLimit = DefaultSeriesLimit
	}
	if opts.SeriesLimit < 0 || len(opts.Builds) == 0 {
		return nil, fmt.Errorf("metrics: invalid registry options")
	}
	r := &Registry{
		inner: prometheus.NewRegistry(), limit: opts.SeriesLimit,
		series: make(map[string]seriesEntry), allowed: initialAllowed(), vectors: make(map[string]any),
	}
	for name, def := range definitions {
		labels := labelNames(def.labels)
		switch def.kind {
		case counterMetric:
			v := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: def.help}, labels)
			r.vectors[name] = v
			if err := r.inner.Register(v); err != nil {
				return nil, err
			}
		case gaugeMetric:
			v := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: name, Help: def.help}, labels)
			r.vectors[name] = v
			if err := r.inner.Register(v); err != nil {
				return nil, err
			}
		case histogramMetric:
			v := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: def.help, Buckets: durationBuckets}, labels)
			r.vectors[name] = v
			if err := r.inner.Register(v); err != nil {
				return nil, err
			}
		}
	}
	r.refused = prometheus.NewCounter(prometheus.CounterOpts{
		Name: MetricSeriesRefused,
		Help: "Aegis series refused above the configured cardinality bound.",
	})
	if err := r.inner.Register(r.refused); err != nil {
		return nil, err
	}
	if err := r.inner.Register(collectors.NewGoCollector()); err != nil {
		return nil, err
	}
	if err := r.inner.Register(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{})); err != nil {
		return nil, err
	}
	unique := make(map[string]bool)
	kinds := make(map[string]bool)
	for _, build := range opts.Builds {
		if build.Version == "" {
			build.Version = "unknown"
		}
		if !kindLabel.fixed[build.Kind] || !versionPattern.MatchString(build.Version) {
			return nil, fmt.Errorf("metrics: invalid build identity")
		}
		unique[build.Kind+"\x00"+build.Version] = true
		kinds[build.Kind] = true
	}
	// Slots are permanently reserved for build information, one dropped-span
	// counter per role kind, and the refusal counter itself.
	if opts.SeriesLimit < len(unique)+len(kinds)+1 {
		return nil, fmt.Errorf("metrics: series limit is below required baseline")
	}
	for kind := range kinds {
		if !r.Add(TraceSpansDropped, 0, kind) {
			return nil, fmt.Errorf("metrics: could not reserve dropped-span counter")
		}
	}
	for _, build := range opts.Builds {
		if build.Version == "" {
			build.Version = "unknown"
		}
		r.allowed["version"][build.Version] = true
		if !r.Set(BuildInfo, 1, build.Kind, build.Version) {
			return nil, fmt.Errorf("metrics: could not register build information")
		}
	}
	return r, nil
}

func labelNames(labels []labelDef) []string {
	names := make([]string, len(labels))
	for i, label := range labels {
		names[i] = label.name
	}
	return names
}

func initialAllowed() map[string]map[string]bool {
	values := map[string][]string{
		"source":   {"alertmanager", "youtrack"},
		"type":     {"link", "ticket", "closure", "enrich", "command", "ingest", "reconcile", "reconcile_gate", "aggregate", "context_alert", "panel_render_attach", "panel_resolve"},
		"unit":     {"link", "ticket", "closure", "enrich", "command", "ingest", "reconcile", "reconcile_gate", "aggregate", "context_alert", "panel_render_attach", "panel_resolve", "youtrack.comment", "youtrack.create_issue", "grafana.render_panel", "metrics.query", "metrics.query_range", "logs.query_range", "alerts.snapshot"},
		"target":   {"youtrack", "grafana", "metrics", "logs", "alerts", "proc", "store", "objects", "dryrun"},
		"op":       {"comment", "append_comment", "create_issue", "get_issue", "search_issues", "attach", "update_fields", "set_state", "link_issues", "count_comments", "delete_comments", "render_panel", "search", "dashboard", "query", "query_range", "snapshot", "get", "scan", "put"},
		"consumer": {"stage-ingest", "proc-link", "proc-ticket", "proc-closure", "proc-enrich", "proc-command", "proc-reconcile", "proc-reconcile_gate", "proc-aggregate"},
		"family":   {"aegis.alert", "aegis.link", "aegis.ticket", "aegis.host.started", "aegis.cmd.youtrack.comment", "aegis.cmd.grafana.render_panel", "aegis.res.<type>", "aegis.wait.<type>", "aegis.timer.<type>", "aegis.sig.<type>", "aegis.dlq.proc.<type>", "aegis.dlq.stage.ingest"},
		"key":      {"youtrack.read", "youtrack.write", "grafana.read", "grafana.render_panel", "metrics.query", "logs.query_range"},
		"outcome":  {"ok", "empty", "not_found", "complete", "partial", "skipped", "failed", "committed", "stale", "declined", "success", "error", "expired", "exhausted", "cancelled"},
		"version":  {},
	}
	allowed := make(map[string]map[string]bool, len(values))
	for label, list := range values {
		allowed[label] = make(map[string]bool, len(list))
		for _, value := range list {
			allowed[label][value] = true
		}
	}
	return allowed
}

// Allow registers bounded values obtained from validated configuration,
// definitions or manifests. Fixed closed enums cannot be extended.
func (r *Registry) Allow(label string, values ...string) error {
	if !dynamicLabel(label) {
		return fmt.Errorf("metrics: label %s is not dynamically extensible", label)
	}
	for _, value := range values {
		if !validDynamic(label, value) {
			return fmt.Errorf("metrics: invalid value for label %s", label)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.allowed[label] == nil {
		r.allowed[label] = make(map[string]bool)
	}
	for _, value := range values {
		r.allowed[label][value] = true
	}
	return nil
}

// AllowOperation registers a manifest operation and its derived unit label.
func (r *Registry) AllowOperation(target, op string) error {
	for label, value := range map[string]string{"target": target, "op": op, "unit": target + "." + op} {
		if !validDynamic(label, value) {
			return fmt.Errorf("metrics: invalid operation identity")
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.allowed["target"][target] = true
	r.allowed["op"][op] = true
	r.allowed["unit"][target+"."+op] = true
	return nil
}

func dynamicLabel(label string) bool {
	for _, def := range definitions {
		for _, candidate := range def.labels {
			if candidate.name == label && candidate.dynamic {
				return true
			}
		}
	}
	return false
}

func validDynamic(label, value string) bool {
	switch label {
	case "source", "type", "target", "op":
		return dynamicNamePattern.MatchString(value)
	case "unit":
		return unitPattern.MatchString(value)
	case "consumer":
		return consumerPattern.MatchString(value)
	case "key":
		return limiterPattern.MatchString(value)
	case "version":
		return versionPattern.MatchString(value)
	case "outcome":
		return outcomePattern.MatchString(value)
	case "family":
		return validFamily(value)
	default:
		return false
	}
}

func validFamily(value string) bool {
	if len(value) == 0 || len(value) > 256 {
		return false
	}
	rest, ok := strings.CutPrefix(value, "aegis.shadow.")
	if !ok {
		rest, ok = strings.CutPrefix(value, "aegis.")
	}
	if !ok || rest == "" {
		return false
	}
	for _, token := range strings.Split(rest, ".") {
		if !dynamicNamePattern.MatchString(token) && !placeholderPattern.MatchString(token) {
			return false
		}
	}
	return true
}

func exportedSeriesCost(def metricDef) int {
	if def.kind == histogramMetric {
		// Every finite bucket, the implicit +Inf bucket, sum and count are
		// independent Prometheus time series.
		return len(durationBuckets) + 3
	}
	return 1
}

func (r *Registry) entry(name string, values []string) (seriesEntry, bool) {
	def, ok := definitions[name]
	if !ok || len(values) != len(def.labels) {
		return seriesEntry{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	clean := make([]string, len(values))
	for i, value := range values {
		clean[i] = r.cleanLabel(def.labels[i], value)
	}
	key := name + "\x00" + strings.Join(clean, "\x01")
	if entry, ok := r.series[key]; ok {
		return entry, true
	}
	cost := exportedSeriesCost(def)
	// The plain refusal counter is the one series outside this map.
	if r.used+cost+1 > r.limit {
		r.refused.Inc()
		return seriesEntry{}, false
	}
	entry := seriesEntry{}
	var err error
	switch def.kind {
	case counterMetric:
		entry.counter, err = r.vectors[name].(*prometheus.CounterVec).GetMetricWithLabelValues(clean...)
	case gaugeMetric:
		entry.gauge, err = r.vectors[name].(*prometheus.GaugeVec).GetMetricWithLabelValues(clean...)
	case histogramMetric:
		entry.histogram, err = r.vectors[name].(*prometheus.HistogramVec).GetMetricWithLabelValues(clean...)
	}
	if err != nil {
		return seriesEntry{}, false
	}
	r.series[key] = entry
	r.used += cost
	return entry, true
}

func (r *Registry) deleteGauge(name string, values ...string) bool {
	def, ok := definitions[name]
	if !ok || def.kind != gaugeMetric || len(values) != len(def.labels) {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	clean := make([]string, len(values))
	for i, value := range values {
		clean[i] = r.cleanLabel(def.labels[i], value)
	}
	key := name + "\x00" + strings.Join(clean, "\x01")
	if _, ok := r.series[key]; !ok {
		return false
	}
	if !r.vectors[name].(*prometheus.GaugeVec).DeleteLabelValues(clean...) {
		return false
	}
	delete(r.series, key)
	r.used -= exportedSeriesCost(def)
	return true
}

// cleanValue returns the exported value of label index of metric name: the
// value itself when it is allowed, otherwise the label fallback.
func (r *Registry) cleanValue(name string, index int, value string) string {
	def := definitions[name]
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cleanLabel(def.labels[index], value)
}

func (r *Registry) cleanLabel(def labelDef, value string) string {
	fallback := def.fallback
	if fallback == "" {
		fallback = "other"
	}
	switch def.code {
	case httpCode:
		code, err := strconv.Atoi(value)
		if err == nil && code >= 100 && code <= 599 && strconv.Itoa(code) == value {
			return value
		}
		return fallback
	case errorCode:
		if errorCodes[value] {
			return value
		}
		return fallback
	}
	if def.fixed != nil {
		if def.fixed[value] {
			return value
		}
		return fallback
	}
	if def.dynamic && r.allowed[def.name][value] {
		return value
	}
	return fallback
}

// Add increments a counter by value. It returns false for an unknown metric,
// wrong label count, invalid value, or a series refused at the cap.
func (r *Registry) Add(name string, value float64, labels ...string) bool {
	if definitions[name].kind != counterMetric || value < 0 || math.IsNaN(value) || math.IsInf(value, 0) {
		return false
	}
	entry, ok := r.entry(name, labels)
	if !ok {
		return false
	}
	entry.counter.Add(value)
	return true
}

// Inc increments a counter once.
func (r *Registry) Inc(name string, labels ...string) bool { return r.Add(name, 1, labels...) }

// Set updates a gauge.
func (r *Registry) Set(name string, value float64, labels ...string) bool {
	if definitions[name].kind != gaugeMetric || math.IsNaN(value) || math.IsInf(value, 0) {
		return false
	}
	entry, ok := r.entry(name, labels)
	if !ok {
		return false
	}
	entry.gauge.Set(value)
	return true
}

// Observe records a nonnegative duration in seconds.
func (r *Registry) Observe(name string, seconds float64, labels ...string) bool {
	if definitions[name].kind != histogramMetric || seconds < 0 || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		return false
	}
	entry, ok := r.entry(name, labels)
	if !ok {
		return false
	}
	entry.histogram.Observe(seconds)
	return true
}

// RecordDroppedSpans implements the telemetry drop-counter interface.
func (r *Registry) RecordDroppedSpans(kind string, count int) {
	if count > 0 {
		r.Add(TraceSpansDropped, float64(count), kind)
	}
}

// IncDuplicateIssues counts one YouTrack create_issue result whose duplicates
// are non-empty (YTE-14) on the series of the effector target and operation.
// It implements youtrack.DuplicateMetrics; a nil registry records nothing.
func (r *Registry) IncDuplicateIssues(target, op string) {
	if r != nil {
		r.Inc(YouTrackDuplicateIssues, target, op)
	}
}

// Gatherer returns the scrape-time gatherer. It never performs NATS or KV I/O.
func (r *Registry) Gatherer() prometheus.Gatherer { return r.inner }
