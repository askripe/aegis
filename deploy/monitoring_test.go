package deploy

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/metrics"
)

type namedRule struct {
	group string
	data  map[string]any
}

func TestPrometheusRuleInventory(t *testing.T) {
	catalog := loadCatalog(t)
	ruleResource := resource(t, catalog, "PrometheusRule", "aegis-rules")
	if got := mustString(t, ruleResource, "apiVersion"); got != "monitoring.coreos.com/v1" {
		t.Errorf("PrometheusRule apiVersion = %q", got)
	}
	rules := collectPrometheusRules(t, ruleResource)
	gotRecords := make(map[string]bool)
	gotAlerts := make(map[string]bool)
	for _, rule := range rules {
		_, isRecording := rule.data["record"]
		_, isAlert := rule.data["alert"]
		if isRecording {
			name := mustString(t, rule.data, "record")
			if gotRecords[name] {
				t.Errorf("duplicate recording rule %s", name)
			}
			gotRecords[name] = true
		}
		if isAlert {
			name := mustString(t, rule.data, "alert")
			if gotAlerts[name] {
				t.Errorf("duplicate alert rule %s", name)
			}
			gotAlerts[name] = true
		}
		if isRecording == isAlert {
			t.Errorf("rule in group %s must have exactly one of record or alert: %#v", rule.group, rule.data)
		}
	}
	wantRecords := []string{
		"aegis:consumer_ack_pending:max",
		"aegis:consumer_pending:max",
		"aegis:hook_age_by_consumer_seconds:p99_5m",
		"aegis:hook_final_seconds:p99_5m",
		"aegis:queue_wait_seconds:p99_5m",
		"aegis:store_fill_ratio",
	}
	assertStringsEqual(t, sortedKeys(gotRecords), wantRecords)
	wantAlerts := []string{
		"AegisDeadLettersObserved",
		"AegisHookFinalP99AboveObjective",
		"AegisQueueWaitP99AboveObjective",
		"AegisStreamCapacityAbove70Percent",
	}
	assertStringsEqual(t, sortedKeys(gotAlerts), wantAlerts)
}

func TestStormRecordingRulesUseP99AndFiveMinuteRates(t *testing.T) {
	catalog := loadCatalog(t)
	rules := rulesByRecord(t, resource(t, catalog, "PrometheusRule", "aegis-rules"))
	tests := []struct {
		record       string
		metric       string
		grouping     string
		additional   []string
		notContained []string
		branches     int
	}{
		{
			record:   "aegis:queue_wait_seconds:p99_5m",
			metric:   "aegis_queue_wait_seconds_bucket",
			grouping: "sum by (kind, consumer, le)",
		},
		{
			record:   "aegis:hook_final_seconds:p99_5m",
			metric:   "aegis_hook_final_seconds_bucket",
			grouping: "sum by (source, unit, le)",
		},
		{
			record:   "aegis:hook_age_by_consumer_seconds:p99_5m",
			metric:   "aegis_hook_age_seconds_bucket",
			grouping: "sum by (kind, unit, le)",
			branches: 4,
			additional: []string{
				`label_replace`, `"consumer", "proc-$1", "unit", "(.+)"`, `kind="host"`,
				`unit!~".*[.].*"`, `"consumer", "stage-ingest", "unit", "ingest"`,
				`kind="effector"`, `"consumer", "eff-$1-$2"`, `kind="host",unit=~"store[.](get|scan)|objects[.]put"`, `or`,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.record, func(t *testing.T) {
			rule := rules[test.record]
			if rule == nil {
				t.Fatalf("missing recording rule %s", test.record)
			}
			expr := compactExpression(mustString(t, rule, "expr"))
			for _, fragment := range []string{
				"histogram_quantile(0.99,",
				test.grouping,
				"rate(" + test.metric,
				"[5m]",
			} {
				if !strings.Contains(expr, fragment) {
					t.Errorf("expression does not contain %q:\n%s", fragment, expr)
				}
			}
			for _, fragment := range test.additional {
				if !strings.Contains(expr, fragment) {
					t.Errorf("expression does not contain %q:\n%s", fragment, expr)
				}
			}
			for _, fragment := range test.notContained {
				if strings.Contains(expr, fragment) {
					t.Errorf("expression unexpectedly contains %q", fragment)
				}
			}
			if test.branches > 0 {
				if got := strings.Count(expr, "histogram_quantile(0.99,"); got != test.branches {
					t.Errorf("expression has %d quantile branches, want %d: %s", got, test.branches, expr)
				}
			}
			if strings.Contains(expr, "histogram_quantile(0.999") || strings.Contains(expr, "histogram_quantile(0.95") {
				t.Errorf("wrong quantile in %s", expr)
			}
		})
	}
}

func TestConsumerAndStoreRecordingRulesAvoidReplicaDoubleCounting(t *testing.T) {
	catalog := loadCatalog(t)
	rules := rulesByRecord(t, resource(t, catalog, "PrometheusRule", "aegis-rules"))
	for _, record := range []string{"aegis:consumer_pending:max", "aegis:consumer_ack_pending:max"} {
		expr := compactExpression(mustString(t, rules[record], "expr"))
		if !strings.HasPrefix(expr, "max by (kind, consumer)") {
			t.Errorf("%s must take max by kind and consumer, got %s", record, expr)
		}
		if strings.Contains(expr, "sum by") {
			t.Errorf("%s sums the same consumer across host replicas", record)
		}
	}
	storeExpr := compactExpression(mustString(t, rules["aegis:store_fill_ratio"], "expr"))
	for _, fragment := range []string{
		"max by (store) (aegis_store_bytes)",
		"/ on(store)",
		"max by (store) (aegis_store_max_bytes)",
	} {
		if !strings.Contains(storeExpr, fragment) {
			t.Errorf("store ratio lacks %q: %s", fragment, storeExpr)
		}
	}
}

func TestStormAlertsHaveStrictThresholdAndNoAdditionalDelay(t *testing.T) {
	catalog := loadCatalog(t)
	alerts := rulesByAlert(t, resource(t, catalog, "PrometheusRule", "aegis-rules"))
	for _, test := range []struct {
		name       string
		record     string
		label      string
		annotation string
	}{
		{
			name:       "AegisQueueWaitP99AboveObjective",
			record:     "aegis:queue_wait_seconds:p99_5m",
			label:      "consumer",
			annotation: "summary",
		},
		{
			name:       "AegisHookFinalP99AboveObjective",
			record:     "aegis:hook_final_seconds:p99_5m",
			label:      "source",
			annotation: "summary",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			rule := alerts[test.name]
			if rule == nil {
				t.Fatalf("missing alert %s", test.name)
			}
			expr := compactExpression(mustString(t, rule, "expr"))
			operator, threshold := parseComparison(t, expr)
			if operator != ">" || threshold != 300 {
				t.Errorf("alert comparison = %s %v, want strict > 300", operator, threshold)
			}
			if !strings.HasPrefix(expr, test.record+" ") {
				t.Errorf("alert expression %q does not use recording %s", expr, test.record)
			}
			if holdDown, exists := rule["for"]; exists {
				t.Errorf("alert adds a second hold-down %q after its rolling five-minute recording window", holdDown)
			}
			if got := mustString(t, rule, "labels", "objective"); got != "storm-backlog-5m" {
				t.Errorf("objective label = %q", got)
			}
			annotation := mustString(t, rule, "annotations", test.annotation)
			if !strings.Contains(annotation, "$labels."+test.label) {
				t.Errorf("annotation %q does not name $labels.%s", annotation, test.label)
			}
			for _, value := range []float64{0, 299.999, 300} {
				if evaluateComparison(value, operator, threshold) {
					t.Errorf("comparison fires at boundary-safe value %v", value)
				}
			}
			if !evaluateComparison(300.001, operator, threshold) {
				t.Error("comparison does not fire above 300 seconds")
			}
		})
	}
}

func TestCapacityAndDeadLetterAlerts(t *testing.T) {
	catalog := loadCatalog(t)
	alerts := rulesByAlert(t, resource(t, catalog, "PrometheusRule", "aegis-rules"))
	capacity := alerts["AegisStreamCapacityAbove70Percent"]
	expr := compactExpression(mustString(t, capacity, "expr"))
	if !strings.Contains(expr, `aegis:store_fill_ratio{store="stream"}`) {
		t.Errorf("capacity alert does not select the logical stream ratio: %s", expr)
	}
	operator, threshold := parseComparison(t, expr)
	if operator != ">" || threshold != 0.70 {
		t.Errorf("capacity comparison = %s %v, want > 0.70", operator, threshold)
	}
	if evaluateComparison(0.70, operator, threshold) || !evaluateComparison(0.701, operator, threshold) {
		t.Error("capacity threshold is not strictly above 70 percent")
	}
	assertDurationString(t, mustString(t, capacity, "for"), 5*time.Minute)
	if strings.Contains(expr, "nats_") {
		t.Errorf("capacity alert uses a NATS server metric: %s", expr)
	}

	deadLetters := alerts["AegisDeadLettersObserved"]
	deadExpr := compactExpression(mustString(t, deadLetters, "expr"))
	for _, fragment := range []string{"sum by (kind, family, unit)", "increase(aegis_dead_letters_total[5m])", "> 0"} {
		if !strings.Contains(deadExpr, fragment) {
			t.Errorf("dead-letter alert lacks %q: %s", fragment, deadExpr)
		}
	}
}

func TestEveryAlertHasRunbookAndSeverity(t *testing.T) {
	catalog := loadCatalog(t)
	for name, rule := range rulesByAlert(t, resource(t, catalog, "PrometheusRule", "aegis-rules")) {
		t.Run(name, func(t *testing.T) {
			severity := mustString(t, rule, "labels", "severity")
			if severity != "warning" && severity != "critical" {
				t.Errorf("severity = %q", severity)
			}
			runbook := mustString(t, rule, "annotations", "runbook")
			if runbook != "docs/v2/runbook.md#9-signals-storage-and-observability" {
				t.Errorf("runbook = %q", runbook)
			}
			if strings.HasPrefix(runbook, "http://") || strings.HasPrefix(runbook, "https://") {
				t.Error("runbook annotation unexpectedly depends on an external URL")
			}
			if got := mustString(t, rule, "annotations", "description"); len(got) < 20 {
				t.Errorf("alert description is too short: %q", got)
			}
		})
	}
}

func TestDashboardStructureAndStormPanels(t *testing.T) {
	catalog := loadCatalog(t)
	dashboard := catalog.jsonDocs["dashboard.json"]
	if got := mustString(t, dashboard, "title"); got != "Aegis v2 storm backlog and hook latency" {
		t.Errorf("dashboard title = %q", got)
	}
	if got := mustString(t, dashboard, "uid"); got != "aegis-v2-storm" {
		t.Errorf("dashboard uid = %q", got)
	}
	if got := mustInt(t, dashboard, "schemaVersion"); got < 30 {
		t.Errorf("schemaVersion = %d, expected a real modern Grafana dashboard", got)
	}
	if got := mustString(t, dashboard, "refresh"); got != "30s" {
		t.Errorf("dashboard refresh = %q", got)
	}
	if got := mustString(t, dashboard, "timezone"); got != "utc" {
		t.Errorf("dashboard timezone = %q", got)
	}
	inputs := mustSlice(t, dashboard, "__inputs")
	if len(inputs) != 1 {
		t.Fatalf("dashboard has %d datasource inputs, want one", len(inputs))
	}
	input := inputs[0].(map[string]any)
	if got := mustString(t, input, "name"); got != "DS_PROMETHEUS" {
		t.Errorf("datasource input = %q", got)
	}
	if got := mustString(t, input, "pluginId"); got != "prometheus" {
		t.Errorf("datasource plugin = %q", got)
	}

	panels := mustSlice(t, dashboard, "panels")
	byTitle := make(map[string]map[string]any)
	ids := make(map[int]bool)
	for _, raw := range panels {
		panel := raw.(map[string]any)
		title := mustString(t, panel, "title")
		byTitle[title] = panel
		id := mustInt(t, panel, "id")
		if ids[id] {
			t.Errorf("duplicate panel id %d", id)
		}
		ids[id] = true
		grid := mustMap(t, panel, "gridPos")
		if mustInt(t, grid, "h") <= 0 || mustInt(t, grid, "w") <= 0 || mustInt(t, grid, "x") < 0 || mustInt(t, grid, "y") < 0 {
			t.Errorf("panel %s has invalid grid position %#v", title, grid)
		}
		if mustString(t, panel, "type") == "row" {
			continue
		}
		if got := mustString(t, panel, "datasource", "type"); got != "prometheus" {
			t.Errorf("panel %s datasource type = %q", title, got)
		}
		if got := mustString(t, panel, "datasource", "uid"); got != "${DS_PROMETHEUS}" {
			t.Errorf("panel %s datasource uid = %q", title, got)
		}
		targets := mustSlice(t, panel, "targets")
		if len(targets) == 0 {
			t.Errorf("panel %s has no query", title)
		}
		refIDs := make(map[string]bool)
		for _, rawTarget := range targets {
			target := rawTarget.(map[string]any)
			expr := mustString(t, target, "expr")
			for _, forbidden := range []string{"nats_server_", "nats_jetstream_", "nats_route_", "TODO", "CHANGEME"} {
				if strings.Contains(expr, forbidden) {
					t.Errorf("panel %s query contains forbidden %q", title, forbidden)
				}
			}
			refID := mustString(t, target, "refId")
			if refIDs[refID] {
				t.Errorf("panel %s repeats target refId %s", title, refID)
			}
			refIDs[refID] = true
		}
	}

	assertPanelQuery(t, byTitle, "Consumer pending count", "aegis:consumer_pending:max", "consumer", "short", 0, false)
	assertPanelQuery(t, byTitle, "Queue wait p99 (5m)", "aegis:queue_wait_seconds:p99_5m", "consumer", "s", 300, true)
	assertPanelQuery(t, byTitle, "Hook age p99 by consumer (5m)", "aegis:hook_age_by_consumer_seconds:p99_5m", "consumer", "s", 300, true)
	assertPanelQuery(t, byTitle, "Hook final latency p99 (5m)", "aegis:hook_final_seconds:p99_5m", "source", "s", 300, true)
	assertPanelQuery(t, byTitle, "AEGIS stream logical capacity", "aegis:store_fill_ratio", "", "percentunit", 0.70, true)
	assertPanelQuery(t, byTitle, "Dead letters (5m increase)", "aegis_dead_letters_total", "", "short", 0, false)
}

func TestDashboardVariablesSupportConsumerAndSourceSelection(t *testing.T) {
	catalog := loadCatalog(t)
	dashboard := catalog.jsonDocs["dashboard.json"]
	variables := mustSlice(t, dashboard, "templating", "list")
	byName := make(map[string]map[string]any)
	for _, raw := range variables {
		variable := raw.(map[string]any)
		byName[mustString(t, variable, "name")] = variable
	}
	for name, metricLabel := range map[string]string{"consumer": "aegis_consumer_pending, consumer", "source": "aegis_hook_final_seconds, source"} {
		variable := byName[name]
		if variable == nil {
			t.Errorf("missing dashboard variable %s", name)
			continue
		}
		if got := mustString(t, variable, "type"); got != "query" {
			t.Errorf("variable %s type = %q", name, got)
		}
		wantQuery := "label_values(" + metricLabel + ")"
		if got := mustString(t, variable, "query"); got != wantQuery {
			t.Errorf("variable %s query = %q, want %q", name, got, wantQuery)
		}
		if !mustBool(t, variable, "includeAll") || !mustBool(t, variable, "multi") {
			t.Errorf("variable %s must support multi-selection and All", name)
		}
		if got := mustString(t, variable, "allValue"); got != ".*" {
			t.Errorf("variable %s allValue = %q", name, got)
		}
	}
}

func TestDashboardConfigMapContainsIdenticalJSON(t *testing.T) {
	catalog := loadCatalog(t)
	configMap := resource(t, catalog, "ConfigMap", "aegis-dashboard-config")
	if got := mustString(t, configMap, "metadata", "labels", "grafana_dashboard"); got != "1" {
		t.Errorf("grafana_dashboard label = %q", got)
	}
	data := mustMap(t, configMap, "data")
	if len(data) != 1 {
		t.Errorf("dashboard ConfigMap has %d data keys, want one", len(data))
	}
	embedded := mustString(t, data, "aegis-dashboard.json")
	parsed := parseJSONObject(t, "aegis-dashboard-config/aegis-dashboard.json", []byte(embedded))
	assertDeepEqual(t, parsed, catalog.jsonDocs["dashboard.json"], "embedded dashboard")
}

func collectPrometheusRules(t *testing.T, resource map[string]any) []namedRule {
	t.Helper()
	groups := mustSlice(t, resource, "spec", "groups")
	var result []namedRule
	for _, rawGroup := range groups {
		group := rawGroup.(map[string]any)
		groupName := mustString(t, group, "name")
		assertDurationString(t, mustString(t, group, "interval"), 30*time.Second)
		for _, rawRule := range mustSlice(t, group, "rules") {
			rule := rawRule.(map[string]any)
			result = append(result, namedRule{group: groupName, data: rule})
			expr := mustString(t, rule, "expr")
			for _, forbidden := range []string{"nats_server_", "nats_jetstream_", "nats_route_", "nats_cluster_", "nats_disk_"} {
				if strings.Contains(expr, forbidden) {
					t.Errorf("rule group %s uses out-of-scope metric %q", groupName, forbidden)
				}
			}
		}
	}
	if len(result) == 0 {
		t.Fatal("PrometheusRule has no rules")
	}
	return result
}

func rulesByRecord(t *testing.T, resource map[string]any) map[string]map[string]any {
	t.Helper()
	result := make(map[string]map[string]any)
	for _, rule := range collectPrometheusRules(t, resource) {
		if name, exists := rule.data["record"]; exists {
			result[name.(string)] = rule.data
		}
	}
	return result
}

func rulesByAlert(t *testing.T, resource map[string]any) map[string]map[string]any {
	t.Helper()
	result := make(map[string]map[string]any)
	for _, rule := range collectPrometheusRules(t, resource) {
		if name, exists := rule.data["alert"]; exists {
			result[name.(string)] = rule.data
		}
	}
	return result
}

func compactExpression(expression string) string {
	return strings.Join(strings.Fields(expression), " ")
}

var comparisonPattern = regexp.MustCompile(`(>=|<=|>|<)\s*([0-9]+(?:\.[0-9]+)?)\s*$`)

func parseComparison(t *testing.T, expression string) (string, float64) {
	t.Helper()
	matches := comparisonPattern.FindStringSubmatch(expression)
	if matches == nil {
		t.Fatalf("expression is not a simple numeric comparison: %s", expression)
	}
	threshold, err := strconv.ParseFloat(matches[2], 64)
	if err != nil {
		t.Fatalf("parse comparison threshold %q: %v", matches[2], err)
	}
	return matches[1], threshold
}

func evaluateComparison(value float64, operator string, threshold float64) bool {
	switch operator {
	case ">":
		return value > threshold
	case ">=":
		return value >= threshold
	case "<":
		return value < threshold
	case "<=":
		return value <= threshold
	default:
		panic(fmt.Sprintf("unknown comparison operator %q", operator))
	}
}

func assertDurationString(t *testing.T, got string, want time.Duration) {
	t.Helper()
	parsed, err := time.ParseDuration(got)
	if err != nil || parsed != want {
		t.Errorf("duration %q = %s, want %s (error %v)", got, parsed, want, err)
	}
}

func assertPanelQuery(t *testing.T, panels map[string]map[string]any, title, metric, repeat, unit string, threshold float64, checkThreshold bool) {
	t.Helper()
	panel := panels[title]
	if panel == nil {
		t.Errorf("missing dashboard panel %q", title)
		return
	}
	if got := mustString(t, panel, "type"); got != "timeseries" {
		t.Errorf("panel %s type = %q", title, got)
	}
	targets := mustSlice(t, panel, "targets")
	expr := mustString(t, targets[0], "expr")
	if !strings.Contains(expr, metric) {
		t.Errorf("panel %s does not query %s: %s", title, metric, expr)
	}
	if repeat != "" {
		if got := mustString(t, panel, "repeat"); got != repeat {
			t.Errorf("panel %s repeat = %q, want %s", title, got, repeat)
		}
		if !strings.Contains(expr, "$"+repeat) {
			t.Errorf("panel %s query does not use $%s: %s", title, repeat, expr)
		}
		if !strings.Contains(mustString(t, targets[0], "legendFormat"), "{{"+repeat+"}}") && title != "AEGIS stream logical capacity" {
			t.Errorf("panel %s legend does not identify %s", title, repeat)
		}
	}
	if got := mustString(t, panel, "fieldConfig", "defaults", "unit"); got != unit {
		t.Errorf("panel %s unit = %q, want %s", title, got, unit)
	}
	if !checkThreshold {
		return
	}
	steps := mustSlice(t, panel, "fieldConfig", "defaults", "thresholds", "steps")
	found := false
	for _, raw := range steps {
		step := raw.(map[string]any)
		if value, exists := step["value"]; exists && value != nil {
			if got := mustFloat(t, step, "value"); got == threshold {
				found = true
				if mustString(t, step, "color") != "red" {
					t.Errorf("panel %s objective threshold is not red", title)
				}
			}
		}
	}
	if !found {
		t.Errorf("panel %s has no threshold at %v", title, threshold)
	}
}

func TestRuleAndDashboardNamesAreDeterministic(t *testing.T) {
	catalog := loadCatalog(t)
	rules := collectPrometheusRules(t, resource(t, catalog, "PrometheusRule", "aegis-rules"))
	var names []string
	for _, rule := range rules {
		if name, exists := rule.data["record"]; exists {
			names = append(names, name.(string))
		} else {
			names = append(names, mustString(t, rule.data, "alert"))
		}
	}
	sort.Strings(names)
	for i := 1; i < len(names); i++ {
		if names[i] == names[i-1] {
			t.Errorf("duplicate rule name %s", names[i])
		}
	}
}

// TestStormObjectiveConstantMatchesRules pins the single source of the storm
// objective: the metrics constant StormObjective (OBS-14) equals the strict
// threshold of both shipped storm alerts (E-24 / F-153; the embedded copy of
// the rules was removed).
func TestStormObjectiveConstantMatchesRules(t *testing.T) {
	ruleResource := resource(t, loadCatalog(t), "PrometheusRule", "aegis-rules")
	seen := 0
	for _, rule := range collectPrometheusRules(t, ruleResource) {
		if _, isAlert := rule.data["alert"]; !isAlert {
			continue
		}
		name := mustString(t, rule.data, "alert")
		if name != "AegisQueueWaitP99AboveObjective" && name != "AegisHookFinalP99AboveObjective" {
			continue
		}
		seen++
		expression := mustString(t, rule.data, "expr")
		threshold := fmt.Sprintf("> %d", int(metrics.StormObjective/time.Second))
		if !strings.Contains(expression, threshold) {
			t.Errorf("alert %s threshold %q does not match StormObjective %s", name, expression, metrics.StormObjective)
		}
		if _, hasFor := rule.data["for"]; hasFor {
			t.Errorf("alert %s carries a hold-down (for), contrary to P-24", name)
		}
	}
	if seen != 2 {
		t.Fatalf("storm alerts found = %d, want both queue-wait and hook-final", seen)
	}
}
