package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func newTestRegistry(t *testing.T, limit int, builds ...Build) *Registry {
	t.Helper()
	if len(builds) == 0 {
		builds = []Build{{Kind: "host", Version: "2.0.0-test"}}
	}
	registry, err := New(Options{SeriesLimit: limit, Builds: builds})
	if err != nil {
		t.Fatalf("New metrics registry: %v", err)
	}
	return registry
}

// Snapshot returns a copy of the last good values without any provider call.
// It is test-only inspection; production observes the cache through /metrics.
func (c *InfoCache) Snapshot() Snapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return cloneSnapshot(c.snapshot)
}

func gatherFamilies(t *testing.T, registry *Registry) map[string]*dto.MetricFamily {
	t.Helper()
	families, err := registry.Gatherer().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	result := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		result[family.GetName()] = family
	}
	return result
}

func scrapeFamilies(t *testing.T, handler http.Handler) map[string]*dto.MetricFamily {
	t.Helper()
	response := requestAdmin(t, handler, http.MethodGet, "/metrics")
	if response.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d: %s", response.Code, response.Body.String())
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(response.Body.String()))
	if err != nil {
		t.Fatalf("parse GET /metrics: %v", err)
	}
	return families
}

func adminHandler(t *testing.T, registry *Registry, ready *bool, registryHandler http.Handler) http.Handler {
	t.Helper()
	handler, err := NewAdminHandler(AdminOptions{
		Registry: registry, Ready: func() bool { return ready == nil || *ready }, RegistryHandler: registryHandler,
	})
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

func requestAdmin(t *testing.T, handler http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, path, nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

var sampleLabels = map[string][]string{
	BuildInfo:               {"host", "2.0.0-test"},
	IngressRequestDuration:  {"alertmanager", "200"},
	HookAge:                 {"host", "link"},
	HookFinal:               {"alertmanager", "link"},
	QueueWait:               {"host", "proc-link"},
	TransitionDuration:      {"ticket", "start", "ok"},
	EffectorOpDuration:      {"youtrack", "comment", "ok"},
	UpstreamRequestDuration: {"youtrack", "comment", "2xx"},
	IngressRequests:         {"alertmanager", "200"},
	MessagesPublished:       {"host", "aegis.alert"},
	MessagesConsumed:        {"host", "proc-link", "ack"},
	Transitions:             {"ticket", "start", "ok"},
	CommandsSent:            {"host", "youtrack", "comment"},
	CommandsExecuted:        {"youtrack", "comment"},
	Results:                 {"host", "youtrack", "comment", "ok"},
	WaitingSignals:          {"youtrack", "comment"},
	GroupOps:                {"link", "close", "committed"},
	OperatorCommands:        {"close", "denied"},
	LimiterTokensGranted:    {"youtrack.write"},
	LimiterHolds:            {"youtrack.write"},
	LimiterDeferrals:        {"youtrack.write"},
	LimiterWaitingSignals:   {"youtrack.write"},
	IngressRejections:       {"alertmanager", "auth"},
	TransitionErrors:        {"ticket", "cel_error"},
	EffectorErrors:          {"youtrack", "comment", "transient", "connect"},
	DeadLetters:             {"host", "proc", "enrich"},
	TargetCheckRejections:   {"ticket", "load", "youtrack"},
	TraceSpansDropped:       {"host"},
	LimiterRefusals:         {"youtrack.write", "local_limit"},
	LimiterCASConflicts:     {"youtrack.write"},
	LimiterPauses:           {"youtrack.write"},
	ConsumerPending:         {"host", "proc-link"},
	ConsumerAckPending:      {"host", "proc-link"},
	InFlight:                {"host", "link"},
	InFlightLimit:           {"host", "link"},
	WaitingSlots:            {"ticket"},
	LimiterWait:             {"youtrack.write"},
	LimiterBucketFillRatio:  {"youtrack.write"},
	LimiterBlockUntil:       {"youtrack.write"},
	LimiterClockSkew:        {},
	RateDegraded:            {"youtrack.write"},
	StoreBytes:              {"stream"},
	StoreMaxBytes:           {"stream"},
	OutboxPending:           {"host"},
	ModuleHalted:            {"ticket"},
	YouTrackDuplicateIssues: {"youtrack", "create_issue"},
}

func recordSample(t *testing.T, registry *Registry, name string) bool {
	t.Helper()
	definition, ok := definitions[name]
	if !ok {
		t.Fatalf("unknown test metric %s", name)
	}
	labels := sampleLabels[name]
	switch definition.kind {
	case counterMetric:
		return registry.Add(name, 1, labels...)
	case gaugeMetric:
		return registry.Set(name, 1, labels...)
	case histogramMetric:
		return registry.Observe(name, 1, labels...)
	default:
		t.Fatalf("unknown metric kind for %s", name)
		return false
	}
}

func labelsOf(metric *dto.Metric) map[string]string {
	labels := make(map[string]string)
	for _, pair := range metric.Label {
		labels[pair.GetName()] = pair.GetValue()
	}
	return labels
}

func counterValue(family *dto.MetricFamily, labels map[string]string) float64 {
	if family == nil {
		return -1
	}
	for _, metric := range family.Metric {
		matched := true
		actual := labelsOf(metric)
		for key, value := range labels {
			if actual[key] != value {
				matched = false
				break
			}
		}
		if matched {
			if metric.Counter != nil {
				return metric.Counter.GetValue()
			}
			if metric.Gauge != nil {
				return metric.Gauge.GetValue()
			}
		}
	}
	return -1
}
