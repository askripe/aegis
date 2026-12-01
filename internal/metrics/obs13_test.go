package metrics

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	dto "github.com/prometheus/client_model/go"
)

func TestOBS13BoundedLabelCardinality(t *testing.T) {
	t.Run("unknown verbs collapse to unknown", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		for _, verb := range []string{"foo", "bar", "baz"} {
			if !registry.Inc(OperatorCommands, verb, "rejected_unknown_verb") {
				t.Fatalf("unknown verb %s was not counted", verb)
			}
		}
		families := gatherFamilies(t, registry)
		family := families[OperatorCommands]
		if len(family.Metric) != 1 {
			t.Fatalf("unknown verbs created %d series, want one", len(family.Metric))
		}
		if got := counterValue(family, map[string]string{"verb": "unknown", "outcome": "rejected_unknown_verb"}); got != 3 {
			t.Fatalf("unknown verb counter = %g, want 3", got)
		}
		body := requestAdmin(t, adminHandler(t, registry, nil, nil), "GET", "/metrics").Body.String()
		for _, verb := range []string{"foo", "bar", "baz"} {
			if strings.Contains(body, `verb="`+verb+`"`) {
				t.Errorf("raw verb %q escaped into labels", verb)
			}
		}
	})

	t.Run("forbidden identifiers and free text become other", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		forbidden := []string{
			"OPS-123", "4bf92f3577b34da6a3ce929d0e0e4736", "pid.12345", "cmd:abc",
			"user@example.invalid", "free text", "comment-4-1187", "query-label-canary",
		}
		for _, value := range forbidden {
			registry.Inc(TransitionErrors, value, "cel_error")
			registry.Inc(EffectorErrors, "youtrack", "comment", "transient", value)
			registry.Inc(MessagesConsumed, "host", value, "ack")
		}
		families := gatherFamilies(t, registry)
		if len(families[TransitionErrors].Metric) != 1 || len(families[EffectorErrors].Metric) != 1 || len(families[MessagesConsumed].Metric) != 1 {
			t.Fatalf("forbidden values escaped per-value series: transition %d, effector %d, consumed %d", len(families[TransitionErrors].Metric), len(families[EffectorErrors].Metric), len(families[MessagesConsumed].Metric))
		}
		for name, family := range map[string]*dto.MetricFamily{TransitionErrors: families[TransitionErrors], EffectorErrors: families[EffectorErrors], MessagesConsumed: families[MessagesConsumed]} {
			for _, metric := range family.Metric {
				labels := labelsOf(metric)
				if labels["type"] != "other" && name == TransitionErrors {
					t.Errorf("raw type label = %+v", labels)
				}
				if labels["code"] != "other" && name == EffectorErrors {
					t.Errorf("raw code label = %+v", labels)
				}
				if labels["consumer"] != "other" && name == MessagesConsumed {
					t.Errorf("raw consumer label = %+v", labels)
				}
			}
		}
		body := requestAdmin(t, adminHandler(t, registry, nil, nil), "GET", "/metrics").Body.String()
		for _, value := range forbidden {
			if strings.Contains(body, value) {
				t.Errorf("forbidden value %q appears in exposition", value)
			}
		}
	})

	t.Run("configuration and manifest values require explicit allowlist", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		if !registry.Inc(CommandsExecuted, "custom", "run") {
			t.Fatal("unregistered dynamic operation was not counted as other")
		}
		if got := counterValue(gatherFamilies(t, registry)[CommandsExecuted], map[string]string{"target": "other", "op": "other"}); got != 1 {
			t.Fatalf("unregistered operation did not map to other: %g", got)
		}
		if err := registry.AllowOperation("custom", "run"); err != nil {
			t.Fatal(err)
		}
		if !registry.Inc(CommandsExecuted, "custom", "run") || !registry.Set(InFlight, 1, "effector", "custom.run") {
			t.Fatal("registered manifest operation was rejected")
		}
		if err := registry.Allow("type", "OPS-123"); err == nil {
			t.Fatal("issue id was accepted as a dynamic type")
		}
		if err := registry.Allow("kind", "custom"); err == nil {
			t.Fatal("fixed kind enum was dynamically extended")
		}
		if err := registry.Allow("outcome", "custom_outcome"); err != nil {
			t.Fatalf("definition-owned outcome was rejected: %v", err)
		}
		if !registry.Inc(Transitions, "ticket", "start", "custom_outcome") {
			t.Fatal("allowed definition outcome was not recorded")
		}
		longConsumer := "eff-" + strings.Repeat("t", 31) + "-" + strings.Repeat("o", 31)
		if err := registry.Allow("consumer", longConsumer); err != nil {
			t.Fatalf("maximum-length durable name was rejected: %v", err)
		}
		if !registry.Inc(MessagesConsumed, "effector", longConsumer, "ack") {
			t.Fatal("maximum-length durable name was not recorded")
		}
	})

	t.Run("small cap reserves required counters", func(t *testing.T) {
		registry := newTestRegistry(t, 4)
		if registry.SeriesCount() != 3 {
			t.Fatalf("baseline series = %d, want build, drop and refusal", registry.SeriesCount())
		}
		if !registry.Set(InFlight, 1, "host", "link") || !registry.Set(InFlight, 2, "host", "link") {
			t.Fatal("existing series could not be updated")
		}
		if registry.Set(InFlight, 1, "host", "ticket") {
			t.Fatal("series above cap was accepted")
		}
		if registry.Set(InFlight, 1, "host", "ticket") {
			t.Fatal("second series above cap was accepted")
		}
		if registry.SeriesCount() != 4 {
			t.Fatalf("series above cap: %d", registry.SeriesCount())
		}
		registry.RecordDroppedSpans("host", 2)
		families := gatherFamilies(t, registry)
		if got := counterValue(families[MetricSeriesRefused], nil); got != 2 {
			t.Fatalf("refusal counter = %g, want 2", got)
		}
		if got := counterValue(families[TraceSpansDropped], map[string]string{"kind": "host"}); got != 2 {
			t.Fatalf("reserved drop counter = %g, want 2", got)
		}
		if got := counterValue(families[BuildInfo], map[string]string{"kind": "host"}); got != 1 {
			t.Fatalf("build info disappeared at cap: %g", got)
		}
	})

	t.Run("production 5000th and 5001st series", func(t *testing.T) {
		registry := newTestRegistry(t, DefaultSeriesLimit)
		for i := 0; i < DefaultSeriesLimit-3; i++ {
			unit := fmt.Sprintf("unit_%d", i)
			if err := registry.Allow("unit", unit); err != nil {
				t.Fatal(err)
			}
			if !registry.Set(InFlight, 1, "host", unit) {
				t.Fatalf("series %d was refused before cap", i+4)
			}
		}
		if registry.SeriesCount() != DefaultSeriesLimit {
			t.Fatalf("series at boundary = %d, want 5000", registry.SeriesCount())
		}
		if err := registry.Allow("unit", "unit_overflow"); err != nil {
			t.Fatal(err)
		}
		if registry.Set(InFlight, 1, "host", "unit_overflow") {
			t.Fatal("5001st series was accepted")
		}
		registry.RecordDroppedSpans("host", 1)
		families := gatherFamilies(t, registry)
		if got := counterValue(families[MetricSeriesRefused], nil); got != 1 {
			t.Fatalf("production refusal counter = %g, want 1", got)
		}
		if got := counterValue(families[TraceSpansDropped], map[string]string{"kind": "host"}); got != 1 {
			t.Fatalf("drop counter not writable at cap: %g", got)
		}
	})

	t.Run("histogram cap counts buckets sum and count", func(t *testing.T) {
		const histogramSeries = 17 // 14 finite buckets, +Inf, sum and count.
		tooSmall := newTestRegistry(t, 3+histogramSeries-1)
		if tooSmall.Observe(QueueWait, 1, "host", "proc-link") {
			t.Fatal("histogram whose 17 exported series exceed the cap was accepted")
		}

		registry := newTestRegistry(t, 3+histogramSeries)
		if !registry.Observe(QueueWait, 1, "host", "proc-link") {
			t.Fatal("histogram that exactly reaches the cap was refused")
		}
		if got := registry.SeriesCount(); got != 3+histogramSeries {
			t.Fatalf("SeriesCount = %d, want %d actual Prometheus time series", got, 3+histogramSeries)
		}
		body := requestAdmin(t, adminHandler(t, registry, nil, nil), "GET", "/metrics").Body.String()
		exported := 0
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, "aegis_") {
				exported++
			}
		}
		if exported != 3+histogramSeries {
			t.Fatalf("scrape contains %d aegis time series, want %d", exported, 3+histogramSeries)
		}
		if registry.Observe(QueueWait, 1, "host", "proc-ticket") {
			t.Fatal("second histogram exceeded the actual time-series cap")
		}
		if got := counterValue(gatherFamilies(t, registry)[MetricSeriesRefused], nil); got != 1 {
			t.Fatalf("histogram refusal counter = %g, want 1", got)
		}
	})

	t.Run("concurrent writers never exceed cap", func(t *testing.T) {
		registry := newTestRegistry(t, 20)
		var accepted atomic.Int64
		var wg sync.WaitGroup
		for i := 0; i < 100; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				unit := fmt.Sprintf("unit_%d", i)
				if err := registry.Allow("unit", unit); err != nil {
					return
				}
				if registry.Set(InFlight, 1, "host", unit) {
					accepted.Add(1)
				}
			}(i)
		}
		wg.Wait()
		if registry.SeriesCount() != 20 || accepted.Load() != 17 {
			t.Fatalf("concurrent series = %d, accepted %d, want cap 20 and 17 dynamic", registry.SeriesCount(), accepted.Load())
		}
		if got := counterValue(gatherFamilies(t, registry)[MetricSeriesRefused], nil); got != 83 {
			t.Fatalf("concurrent refusals = %g, want 83", got)
		}
	})

	t.Run("invalid observations are safe no-ops", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		if registry.Add(OperatorCommands, -1, "close", "denied") || registry.Add(OperatorCommands, math.NaN(), "close", "denied") ||
			registry.Observe(UpstreamRequestDuration, -1, "youtrack", "comment", "2xx") ||
			registry.Set(InFlight, math.Inf(1), "host", "link") || registry.Inc("not_a_metric") || registry.Inc(OperatorCommands, "close") {
			t.Fatal("invalid observation was accepted")
		}
	})
}
