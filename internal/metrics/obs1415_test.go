package metrics

import (
	"strings"
	"testing"
	"time"
)

// TestOBS14StormVisibilityFromMetrics covers the metric side of OBS-14: the
// queue-wait and hook-final observations that feed the p99/5m alerts are
// visible with the required labels, and the 300-second histogram boundary
// exists. The rule and dashboard assets of OBS-14 live once in deploy/ and are
// asserted by deploy.TestStormRecordingRulesUseP99AndFiveMinuteRates,
// deploy.TestStormAlertsHaveStrictThresholdAndNoAdditionalDelay and
// deploy.TestDashboardStructureAndStormPanels (E-24 / F-153 removed the
// contradictory embedded copy that carried `for: 5m`).
func TestOBS14StormVisibilityFromMetrics(t *testing.T) {
	t.Run("storm within and beyond objective", func(t *testing.T) {
		threshold := 300.0
		for _, tc := range []struct {
			name  string
			value float64
			fire  bool
		}{
			{"20k pending drains in four minutes", 240, false},
			{"exactly 300 does not exceed", 300, false},
			{"above threshold fires at once", 301, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				// E-24 / P-24: "over 5 minutes" is the rate window of the
				// p99, not an additional hold-down; the shipped alerts carry
				// no `for`, so the comparison alone decides.
				if got := tc.value > threshold; got != tc.fire {
					t.Fatalf("strict comparison %g > %g = %v, want %v", tc.value, threshold, got, tc.fire)
				}
			})
		}
		registry := newTestRegistry(t, 0)
		registry.Set(ConsumerPending, 20000, "host", "proc-link")
		registry.ObserveQueueWait("host", "proc-link", time.Unix(0, 0), time.Unix(240, 0))
		families := scrapeFamilies(t, adminHandler(t, registry, nil, nil))
		if counterValue(families[ConsumerPending], map[string]string{"consumer": "proc-link"}) != 20000 || families[QueueWait].Metric[0].Histogram.GetSampleSum() != 240 {
			t.Fatal("within-objective storm is not visible from OBS-9/OBS-12 alone")
		}
		found300 := false
		for _, bucket := range families[QueueWait].Metric[0].Histogram.Bucket {
			if bucket.GetUpperBound() == 300 {
				found300 = true
			}
		}
		if !found300 {
			t.Fatal("300-second histogram boundary is missing")
		}
	})
}

func TestOBS15NATSServerMetricsOutOfScope(t *testing.T) {
	registry := newTestRegistry(t, 0)
	for name := range definitions {
		if !recordSample(t, registry, name) {
			t.Errorf("sample for %s failed", name)
		}
	}
	families := gatherFamilies(t, registry)
	for name := range definitions {
		if families[name] == nil {
			t.Errorf("required aegis family %s missing", name)
		}
	}
	for name := range families {
		lower := strings.ToLower(name)
		for _, forbidden := range []string{"nats_server", "nats_jetstream", "jetstream_", "nats_cluster", "nats_route", "nats_disk", "nats_stream_disk"} {
			if strings.Contains(lower, forbidden) {
				t.Errorf("platform-owned NATS metric %s was exported", name)
			}
		}
	}
	storeFamily := families[StoreBytes]
	if storeFamily == nil || !strings.Contains(storeFamily.GetHelp(), "logical") || !strings.Contains(storeFamily.GetHelp(), "not physical") {
		t.Fatalf("aegis_store_bytes does not distinguish logical observation from platform disk metrics: %+v", storeFamily)
	}
}
