package effectrt

import (
	"encoding/json"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/grafanalib"
)

// This file moves the enrichment settings scenarios onto the production
// loader path: the checks run through LoadDefinitions with the shipped
// enrichment.yaml (patched per scenario) and the production schema, with
// grafanalib's validator registered the way cmd/aegis registers it (ENR-23);
// the EFC-15 entries are the CEL expressions of the definition (E-50).

const (
	shippedSettingsPath = "../../procedures/settings/enrichment.yaml"
	shippedSchemaPath   = "../../procedures/settings/enrichment.schema.json"
)

var enrichDomainLinksOnce sync.Once

// registerEnrichDomainLinks installs the production enrich settings validator
// exactly as the binary does.
func registerEnrichDomainLinks() {
	enrichDomainLinksOnce.Do(func() {})
	opts := grafanalib.LoadOptions{
		Datasources:    map[string]string{"vm": "victoria-logs-metrics"},
		GrafanaBaseURL: "https://grafana.example",
	}
	RegisterSettingsValidator("enrich", DomainSettingsValidator(grafanalib.EnrichSettingsValidator(opts)))
}

func shippedSettings(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(shippedSettingsPath)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func shippedSchema(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(shippedSchemaPath)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// enrichLoaderRoot builds a procedures root with one enrich process that
// carries the production settings reference and the given registrations
// member (empty string for none).
func enrichLoaderRoot(t *testing.T, settings string, registrations string) string {
	t.Helper()
	root := t.TempDir()
	text := rootYAML("  start: '{\"state\":\"idle\"}'")
	text = strings.Replace(text, "max_slots: 8",
		"settings: {file: enrichment.yaml, schema: enrichment.schema.json}\n"+registrations+"max_slots: 8", 1)
	writeFixture(t, root, "processes/enrich.yaml", text)
	writeFixture(t, root, "settings/enrichment.yaml", settings)
	writeFixture(t, root, "settings/enrichment.schema.json", shippedSchema(t))
	return root
}

func loadEnrich(t *testing.T, root string) *LoadResult {
	t.Helper()
	registerEnrichDomainLinks()
	loaded, err := LoadDefinitions(root, LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	return loaded
}

// templateIDsOf derives the settings' full template ids the way the generator
// does: every effective query item of every profile under
// enrich.<profile>.<item id>, split by the query kind.
func templateIDsOf(t *testing.T, settings string) map[string][]string {
	t.Helper()
	document := loadYAMLMap(t, []byte(settings))
	families, _ := document["families"].(map[string]any)
	profiles, _ := document["profiles"].([]any)
	out := map[string][]string{}
	for _, raw := range profiles {
		profile, _ := raw.(map[string]any)
		family, _ := families[profile["extends"].(string)].(map[string]any)
		itemLists := [][]any{}
		if items, ok := profile["items"].([]any); ok {
			itemLists = append(itemLists, items)
		} else if items, ok := family["items"].([]any); ok {
			itemLists = append(itemLists, items)
		}
		repeat, _ := profile["repeat"].(map[string]any)
		if repeat == nil {
			repeat, _ = family["repeat"].(map[string]any)
		}
		if repeat != nil {
			if items, ok := repeat["items"].([]any); ok {
				itemLists = append(itemLists, items)
			}
		}
		for _, items := range itemLists {
			for _, rawItem := range items {
				item, _ := rawItem.(map[string]any)
				query, _ := item["query"].(map[string]any)
				if query == nil {
					continue
				}
				target := "metrics"
				if query["kind"] == "logs_range" {
					target = "logs"
				}
				out[target] = append(out[target], "enrich."+profile["name"].(string)+"."+item["id"].(string))
			}
		}
	}
	return out
}

func loadYAMLMap(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	normalized, err := decodeYAML(raw)
	if err != nil {
		t.Fatal(err)
	}
	document, ok := normalized.(map[string]any)
	if !ok {
		t.Fatalf("settings is not a mapping: %T", normalized)
	}
	return document
}

// engineSettings returns the loaded, expanded settings map of the type.
func engineSettings(t *testing.T, loaded *LoadResult, name string) map[string]any {
	t.Helper()
	settings, ok := loaded.Definitions[name].Settings.(map[string]any)
	if !ok {
		t.Fatalf("settings of %s are not a mapping: %T", name, loaded.Definitions[name].Settings)
	}
	return settings
}

func mustJSONBytes(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// TestWFEnrichSettingsProductionChecks runs the ENR-23/GRL-17/ENR-29 checks
// through LoadDefinitions: a rejection disables only enrich and names the
// field path.
func TestWFEnrichSettingsProductionChecks(t *testing.T) {
	t.Run("shipped settings load expanded", func(t *testing.T) {
		loaded := loadEnrich(t, enrichLoaderRoot(t, shippedSettings(t), ""))
		if reason, disabled := loaded.Disabled["enrich"]; disabled {
			t.Fatalf("shipped settings must load: %s", reason)
		}
		settings := engineSettings(t, loaded, "enrich")
		if settings["render_wait_max"] != "5m0s" {
			t.Fatalf("render_wait_max default not materialized: %#v", settings["render_wait_max"])
		}
		defaults, _ := settings["defaults"].(map[string]any)
		window, _ := defaults["window"].(map[string]any)
		if window["before"] != "1h0m0s" {
			t.Fatalf("defaults not materialized: %#v", window)
		}
		var sawTemplate, sawTitle, sawLink bool
		for _, raw := range settings["profiles"].([]any) {
			profile := raw.(map[string]any)
			for _, rawItem := range profile["items"].([]any) {
				item := rawItem.(map[string]any)
				encoded := string(mustJSONBytes(t, item))
				if strings.Contains(encoded, "${profile.") {
					t.Fatalf("profile %s keeps an unexpanded reference: %s", profile["name"], encoded)
				}
				if query, ok := item["query"].(map[string]any); ok && item["id"] == "q-latency" && profile["name"] == "example-rt-order-exec-latency" {
					sawTemplate = strings.HasPrefix(query["template"].(string), "example:rt_order_execution_duration_ms:mean5m")
				}
				if panel, ok := item["panel"].(map[string]any); ok && item["id"] == "p-flow" && profile["name"] == "example-rt-order-exec-latency" {
					sawTitle = panel["title"] == "Mean order execution latency / 5m"
				}
				if link, ok := item["link"].(map[string]any); ok && item["id"] == "l-svc" && profile["name"] == "example-rt-order-exec-latency" {
					sawLink = link["dashboard"] == "example-v2-svc-router"
				}
			}
		}
		if !sawTemplate || !sawTitle || !sawLink {
			t.Fatalf("expansion missing: template=%v title=%v link=%v", sawTemplate, sawTitle, sawLink)
		}
	})
	t.Run("typo disables enrich naming the field path", func(t *testing.T) {
		broken := strings.Replace(shippedSettings(t), "enabled: true", "enabeled: true", 1)
		loaded := loadEnrich(t, enrichLoaderRoot(t, broken, ""))
		reason, disabled := loaded.Disabled["enrich"]
		if !disabled || !strings.Contains(reason, "enabeled") {
			t.Fatalf("typo must disable enrich naming the field: %q", reason)
		}
	})
	t.Run("unknown datasource alias disables enrich", func(t *testing.T) {
		broken := strings.ReplaceAll(shippedSettings(t), "datasource: vm,", "datasource: vmx,")
		loaded := loadEnrich(t, enrichLoaderRoot(t, broken, ""))
		reason, disabled := loaded.Disabled["enrich"]
		if !disabled || !strings.Contains(reason, "query.datasource") {
			t.Fatalf("unknown alias must disable enrich naming the field: %q", reason)
		}
	})
	t.Run("credential-bearing grafana base disables enrich", func(t *testing.T) {
		broken := strings.Replace(shippedSettings(t), "https://grafana.example", "https://user:pass@grafana.example", 1)
		loaded := loadEnrich(t, enrichLoaderRoot(t, broken, ""))
		reason, disabled := loaded.Disabled["enrich"]
		if !disabled || !strings.Contains(reason, "links.grafana_base") {
			t.Fatalf("credential-bearing base must disable enrich naming the field: %q", reason)
		}
	})
	t.Run("nested profile placeholder disables enrich", func(t *testing.T) {
		broken := strings.Replace(shippedSettings(t), "example:${profile.c}_order_${profile.kind}_duration_ms", "example:${profile.${profile.c}}_order_${profile.kind}_duration_ms", 1)
		loaded := loadEnrich(t, enrichLoaderRoot(t, broken, ""))
		reason, disabled := loaded.Disabled["enrich"]
		if !disabled || !strings.Contains(reason, "query.template") {
			t.Fatalf("nested placeholder must disable enrich naming the field: %q", reason)
		}
	})
	t.Run("invalid template grammar disables enrich naming the id", func(t *testing.T) {
		broken := strings.Replace(shippedSettings(t), "up{ {{selector}} }", "up{ {{matchers}} }", 1)
		loaded := loadEnrich(t, enrichLoaderRoot(t, broken, ""))
		reason, disabled := loaded.Disabled["enrich"]
		if !disabled || !strings.Contains(reason, "enrich.example-rt-order-exec-latency.q-up") {
			t.Fatalf("grammar break must disable enrich naming the template id: %q", reason)
		}
	})
	t.Run("two-kinds item disables enrich naming the item", func(t *testing.T) {
		broken := strings.Replace(shippedSettings(t), "- {id: alerts, active_alerts: {}}", "- {id: alerts, active_alerts: {}, panel: {dashboard: example-v2-orders, title: Two}}", 1)
		loaded := loadEnrich(t, enrichLoaderRoot(t, broken, ""))
		reason, disabled := loaded.Disabled["enrich"]
		if !disabled || !strings.Contains(reason, "$.families.order-latency.items[3]") {
			t.Fatalf("two-kinds item must disable enrich naming the item path: %q", reason)
		}
	})
	t.Run("dashboard uid is checked after the expansion", func(t *testing.T) {
		// The param value passes the profile-param grammar but breaks the
		// dashboard uid grammar, so only the post-expansion GRL-15 check
		// rejects it.
		broken := strings.Replace(shippedSettings(t), "params: {c: rt, svc: router, kind: execution}", "params: {c: rt, svc: 'router:1', kind: execution}", 1)
		loaded := loadEnrich(t, enrichLoaderRoot(t, broken, ""))
		reason, disabled := loaded.Disabled["enrich"]
		if !disabled || !strings.Contains(reason, "dashboard") {
			t.Fatalf("an expanded dashboard outside the uid grammar must disable enrich: %q", reason)
		}
	})
	t.Run("installation ledger loads independently of the reference profile", func(t *testing.T) {
		const row = "  - {runbook: example-latency, catalog_id: sample-01, alertnames: [ExampleRouterOrderExecutionLatencyMajor], profile: example-rt-order-exec-latency}\n"
		settings := shippedSettings(t)
		local := strings.Replace(settings, row, "", 1)
		if local == settings {
			t.Fatal("ledger patch did not apply")
		}
		loaded := loadEnrich(t, enrichLoaderRoot(t, local, ""))
		if reason, disabled := loaded.Disabled["enrich"]; disabled {
			t.Fatalf("a valid installation ledger disabled enrich: %q", reason)
		}
		broken := strings.Replace(settings, row, row+row, 1)
		loaded = loadEnrich(t, enrichLoaderRoot(t, broken, ""))
		if reason := loaded.Disabled["enrich"]; !strings.Contains(reason, "duplicate runbook") {
			t.Fatalf("a duplicate installation row must disable enrich: %q", reason)
		}
	})
}

// TestWFRenderWaitMax checks ENR-17/GRL-29 through the production loader
// (F-173): the setting is configurable, 10m is accepted and reaches the
// settings the CEL threshold reads, and 31m disables enrich.
func TestWFRenderWaitMax(t *testing.T) {
	withWait := func(value string) string {
		return strings.Replace(shippedSettings(t), "enabled: true", "enabled: true\nrender_wait_max: "+value, 1)
	}
	t.Run("accepted value reaches the engine settings", func(t *testing.T) {
		loaded := loadEnrich(t, enrichLoaderRoot(t, withWait("10m"), ""))
		if reason, disabled := loaded.Disabled["enrich"]; disabled {
			t.Fatalf("10m must be accepted: %s", reason)
		}
		settings := engineSettings(t, loaded, "enrich")
		if settings["render_wait_max"] != "10m0s" {
			t.Fatalf("render_wait_max = %#v, want 10m0s", settings["render_wait_max"])
		}
	})
	t.Run("zero is accepted", func(t *testing.T) {
		loaded := loadEnrich(t, enrichLoaderRoot(t, withWait("0s"), ""))
		if reason, disabled := loaded.Disabled["enrich"]; disabled {
			t.Fatalf("0s must be accepted: %s", reason)
		}
	})
	t.Run("31m disables enrich", func(t *testing.T) {
		loaded := loadEnrich(t, enrichLoaderRoot(t, withWait("31m"), ""))
		reason, disabled := loaded.Disabled["enrich"]
		if !disabled || !strings.Contains(reason, "render_wait_max") {
			t.Fatalf("31m must disable enrich naming the field: %q", reason)
		}
	})
	t.Run("non-duration value disables enrich", func(t *testing.T) {
		loaded := loadEnrich(t, enrichLoaderRoot(t, withWait("soon"), ""))
		if reason, disabled := loaded.Disabled["enrich"]; !disabled {
			t.Fatalf("a non-duration must disable enrich: %q", reason)
		}
	})
}

// TestWFDurationRanges moves the GRL-29 duration ranges onto the production
// path (F-182): each inclusive bound is accepted and one step outside
// disables enrich; the integer and enum bounds of the schema hold too.
func TestWFDurationRanges(t *testing.T) {
	cases := []struct {
		name     string
		old, new string
		disabled bool
	}{
		{"window.before lower bound", "before: 1h", "before: 5m", false},
		{"window.before below range", "before: 1h", "before: 4m", true},
		{"window.before upper bound", "before: 1h", "before: 6h", false},
		{"window.before above range", "before: 1h", "before: 7h", true},
		{"window.after lower bound", "after: 15m", "after: 0s", false},
		{"window.after upper bound", "after: 15m", "after: 1h", false},
		{"window.after above range", "after: 15m", "after: 2h", true},
		{"window.after_cap upper bound", "after_cap: 15m", "after_cap: 1h", false},
		{"window.after_cap above range", "after_cap: 15m", "after_cap: 90m", true},
		{"window.max lower bound", "max: 24h", "max: 1h", false},
		{"window.max below range", "max: 24h", "max: 30m", true},
		{"window.max upper bound", "max: 24h", "max: 168h", false},
		{"window.max above range", "max: 24h", "max: 169h", true},
		{"repeat.min_interval lower bound", "min_interval: 30m", "min_interval: 5m", false},
		{"repeat.min_interval below range", "min_interval: 30m", "min_interval: 4m", true},
		{"repeat.min_interval upper bound", "min_interval: 30m", "min_interval: 24h", false},
		{"repeat.min_interval above range", "min_interval: 30m", "min_interval: 25h", true},
		{"repeat.first_firing_max_age lower bound", "first_firing_max_age: 1h", "first_firing_max_age: 5m", false},
		{"repeat.first_firing_max_age below range", "first_firing_max_age: 1h", "first_firing_max_age: 4m", true},
		{"limits.run_timeout lower bound", "run_timeout: 4m", "run_timeout: 30s", false},
		{"limits.run_timeout below range", "run_timeout: 4m", "run_timeout: 29s", true},
		{"limits.run_timeout upper bound", "run_timeout: 4m", "run_timeout: 15m", false},
		{"limits.run_timeout above range", "run_timeout: 4m", "run_timeout: 16m", true},
		{"limits.comment_timeout lower bound", "comment_timeout: 3m", "comment_timeout: 30s", false},
		{"limits.comment_timeout upper bound", "comment_timeout: 3m", "comment_timeout: 10m", false},
		{"limits.comment_timeout above range", "comment_timeout: 3m", "comment_timeout: 11m", true},
		{"compare.offset lower bound", "offset: 24h, items: [p-flow, q-latency]", "offset: 1h, items: [p-flow, q-latency]", false},
		{"compare.offset below range", "offset: 24h, items: [p-flow, q-latency]", "offset: 30m, items: [p-flow, q-latency]", true},
		{"compare.offset upper bound", "offset: 24h, items: [p-flow, q-latency]", "offset: 168h, items: [p-flow, q-latency]", false},
		{"compare.offset above range", "offset: 24h, items: [p-flow, q-latency]", "offset: 169h, items: [p-flow, q-latency]", true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			patched := strings.Replace(shippedSettings(t), testCase.old, testCase.new, 1)
			if patched == shippedSettings(t) {
				t.Fatalf("patch %q did not apply", testCase.old)
			}
			loaded := loadEnrich(t, enrichLoaderRoot(t, patched, ""))
			reason, disabled := loaded.Disabled["enrich"]
			if disabled != testCase.disabled {
				t.Fatalf("disabled=%v (%s), want %v", disabled, reason, testCase.disabled)
			}
			if disabled && !strings.Contains(reason, strings.Split(testCase.new, ":")[0]) {
				t.Fatalf("rejection must name the field: %q", reason)
			}
		})
	}
	t.Run("schema integer and enum bounds hold", func(t *testing.T) {
		for name, patch := range map[string][2]string{
			"max_slices above maximum": {"max_slices: 5", "max_slices: 19"},
			"on_closed drop":           {"on_closed: finish", "on_closed: drop"},
		} {
			patched := strings.Replace(shippedSettings(t), patch[0], patch[1], 1)
			loaded := loadEnrich(t, enrichLoaderRoot(t, patched, ""))
			reason, disabled := loaded.Disabled["enrich"]
			if !disabled || !strings.Contains(reason, strings.Split(patch[0], ":")[0]) {
				t.Fatalf("%s must disable enrich naming the field: %q", name, reason)
			}
		}
	})
}

// TestWFInvalidSettingsLeaveOthersRunning checks ENR-1/F-172 at the loader
// level: an enrich settings rejection disables only enrich; another type with
// its own settings keeps running.
func TestWFInvalidSettingsLeaveOthersRunning(t *testing.T) {
	registerEnrichDomainLinks()
	root := enrichLoaderRoot(t, strings.Replace(shippedSettings(t), "enabled: true", "enabeled: true", 1), "")
	text := strings.Replace(strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "name: enrich", "name: ticketing", 1),
		"targets: [grafana.render_panel]", "settings: {file: ticketing.yaml, schema: ticketing.schema.json}\ntargets: []", 1)
	writeFixture(t, root, "processes/ticketing.yaml", text)
	writeFixture(t, root, "settings/ticketing.yaml", "window: 10\n")
	writeFixture(t, root, "settings/ticketing.schema.json", `{"type":"object","required":["window"],"properties":{"window":{"type":"integer"}},"additionalProperties":false}`)
	loaded, err := LoadDefinitions(root, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if reason, disabled := loaded.Disabled["enrich"]; !disabled || !strings.Contains(reason, "settings:") {
		t.Fatalf("enrich must be disabled by settings: %q", reason)
	}
	if reason, disabled := loaded.Disabled["ticketing"]; disabled {
		t.Fatalf("ticketing must not be disabled: %q", reason)
	}
	if loaded.Definitions["ticketing"].Settings.(map[string]any)["window"] != int64(10) {
		t.Fatal("ticketing settings not loaded")
	}
}
