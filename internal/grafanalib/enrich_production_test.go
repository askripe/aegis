package grafanalib

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

// This file drives the enrichment settings checks through the production
// definition loader: effectrt.LoadDefinitions applies the shipped JSON Schema
// and then the registered enrich validator exactly as cmd/aegis wires it
// (GRL-15, GRL-26, GRL-27; F-220, F-224). Every rejection below must disable
// the enrich type naming the field path, and the shipped settings must load
// into the engine-facing expanded form.

// enrichProductionRoot builds a procedures root whose single enrich process
// carries the production settings reference and the (patched) shipped
// enrichment document with the production schema.
func enrichProductionRoot(t *testing.T, settings string) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "processes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "settings"), 0o755); err != nil {
		t.Fatal(err)
	}
	schema, err := os.ReadFile(filepath.Join("..", "..", "procedures", "settings", "enrichment.schema.json"))
	if err != nil {
		t.Fatal(err)
	}
	process := `kind: process
name: enrich
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
targets: []
settings: {file: enrichment.yaml, schema: enrichment.schema.json}
states:
  idle: {}
  done: {terminal: true}
transitions:
  start: '{"state":"idle"}'
max_lifetime: 1h
max_slots: 8
`
	write := func(relative, content string, data []byte) {
		value := data
		if content != "" {
			value = []byte(content)
		}
		if err := os.WriteFile(filepath.Join(root, relative), value, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("processes/enrich.yaml", process, nil)
	write("settings/enrichment.yaml", settings, nil)
	write("settings/enrichment.schema.json", "", schema)
	return root
}

// registerProductionEnrichLinks installs the enrich settings validator with
// the shared definition loader exactly as the binary's composition root
// does, and removes it when the test ends.
func registerProductionEnrichLinks(t *testing.T) {
	t.Helper()
	opts := LoadOptions{Datasources: map[string]string{"vm": "vm-main"}, GrafanaBaseURL: "https://grafana.example"}
	effectrt.RegisterSettingsValidator("enrich", effectrt.DomainSettingsValidator(EnrichSettingsValidator(opts)))
	t.Cleanup(func() {
		effectrt.RegisterSettingsValidator("enrich", nil)
	})
}

func loadProductionEnrich(t *testing.T, settings string) *effectrt.LoadResult {
	t.Helper()
	registerProductionEnrichLinks(t)
	loaded, err := effectrt.LoadDefinitions(enrichProductionRoot(t, settings), effectrt.LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	return loaded
}

// productionDisabled returns the disable reason of enrich, failing the test
// when the type was not disabled.
func productionDisabled(t *testing.T, loaded *effectrt.LoadResult) string {
	t.Helper()
	reason, disabled := loaded.Disabled["enrich"]
	if !disabled {
		t.Fatalf("enrich was not disabled; definitions=%v", loaded.Definitions)
	}
	return reason
}

func mustMarshalSettings(t *testing.T, settings map[string]any) []byte {
	t.Helper()
	encoded, err := json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func TestWFProductionEnrichSettingsPath(t *testing.T) {
	shipped := string(shippedYAML(t))

	t.Run("shipped settings load expanded through the production path", func(t *testing.T) {
		loaded := loadProductionEnrich(t, shipped)
		if reason, disabled := loaded.Disabled["enrich"]; disabled {
			t.Fatalf("shipped settings must load: %s", reason)
		}
		settings, ok := loaded.Definitions["enrich"].Settings.(map[string]any)
		if !ok {
			t.Fatalf("settings of enrich are not a mapping: %T", loaded.Definitions["enrich"].Settings)
		}
		if settings["render_wait_max"] != "5m0s" {
			t.Fatalf("render_wait_max default not materialized: %#v", settings["render_wait_max"])
		}
		// The families section legitimately keeps its substitution templates;
		// every effective item the engine reads must be fully expanded.
		profiles, ok := settings["profiles"].([]any)
		if !ok {
			t.Fatalf("profiles of the expanded document are not a list: %T", settings["profiles"])
		}
		for _, raw := range profiles {
			profile, ok := raw.(map[string]any)
			if !ok {
				t.Fatalf("profile is not a mapping: %T", raw)
			}
			itemLists := [][]any{}
			if items, ok := profile["items"].([]any); ok {
				itemLists = append(itemLists, items)
			}
			if repeat, ok := profile["repeat"].(map[string]any); ok {
				if items, ok := repeat["items"].([]any); ok {
					itemLists = append(itemLists, items)
				}
			}
			for _, items := range itemLists {
				for _, rawItem := range items {
					encoded := string(mustMarshalSettings(t, rawItem.(map[string]any)))
					if strings.Contains(encoded, "${profile.") {
						t.Fatalf("profile %s keeps an unexpanded reference: %s", profile["name"], encoded)
					}
				}
			}
		}
	})

	t.Run("two-kinds item is rejected by the production schema naming the item", func(t *testing.T) {
		broken := strings.Replace(shipped, "- {id: alerts, active_alerts: {}}",
			"- {id: alerts, active_alerts: {}, panel: {dashboard: example-v2-orders, title: Two}}", 1)
		if broken == shipped {
			t.Fatal("patch did not apply")
		}
		reason := productionDisabled(t, loadProductionEnrich(t, broken))
		if !strings.Contains(reason, "items") {
			t.Fatalf("two-kinds item must disable enrich naming the item path: %q", reason)
		}
	})

	t.Run("literal dashboard outside the uid grammar disables enrich", func(t *testing.T) {
		broken := strings.Replace(shipped, "- {id: l-logs, link: {dashboard: example-v2-logs}}",
			"- {id: l-logs, link: {dashboard: 'bad uid!'}}", 1)
		if broken == shipped {
			t.Fatal("patch did not apply")
		}
		reason := productionDisabled(t, loadProductionEnrich(t, broken))
		if !strings.Contains(reason, "l-logs.link.dashboard") {
			t.Fatalf("a broken dashboard uid must disable enrich naming the field: %q", reason)
		}
	})

	t.Run("dashboard uid is checked after the profile substitution", func(t *testing.T) {
		// The param value passes the profile-param grammar but breaks the
		// dashboard uid grammar, so only the post-expansion GRL-15 check
		// rejects it (GRL-26 substitution first, uid check after).
		broken := strings.Replace(shipped, "params: {c: rt, svc: router, kind: execution}",
			"params: {c: rt, svc: 'router:1', kind: execution}", 1)
		if broken == shipped {
			t.Fatal("patch did not apply")
		}
		reason := productionDisabled(t, loadProductionEnrich(t, broken))
		if !strings.Contains(reason, "dashboard") {
			t.Fatalf("an expanded dashboard outside the uid grammar must disable enrich: %q", reason)
		}
	})

	t.Run("explore reference to a non-query item disables enrich", func(t *testing.T) {
		broken := strings.Replace(shipped, "- {id: x-latency, explore: {from: q-latency}}",
			"- {id: x-latency, explore: {from: p-flow}}", 1)
		if broken == shipped {
			t.Fatal("patch did not apply")
		}
		reason := productionDisabled(t, loadProductionEnrich(t, broken))
		if !strings.Contains(reason, "x-latency.explore.from") {
			t.Fatalf("a broken explore reference must disable enrich naming the field: %q", reason)
		}
	})

	t.Run("compare reference to a non-panel-or-query item disables enrich", func(t *testing.T) {
		broken := strings.Replace(shipped, "- {id: cmp, compare: {offset: 24h, items: [p-flow, q-latency]}}",
			"- {id: cmp, compare: {offset: 24h, items: [alerts, q-latency]}}", 1)
		if broken == shipped {
			t.Fatal("patch did not apply")
		}
		reason := productionDisabled(t, loadProductionEnrich(t, broken))
		if !strings.Contains(reason, "cmp.compare.items") {
			t.Fatalf("a broken compare reference must disable enrich naming the field: %q", reason)
		}
	})

	t.Run("duplicate item id disables enrich naming the item", func(t *testing.T) {
		broken := strings.Replace(shipped, "- {id: l-logs, link: {dashboard: example-v2-logs}}",
			"- {id: l-svc, link: {dashboard: example-v2-logs}}", 1)
		if broken == shipped {
			t.Fatal("patch did not apply")
		}
		reason := productionDisabled(t, loadProductionEnrich(t, broken))
		if !strings.Contains(reason, "duplicate item id") {
			t.Fatalf("a duplicate item id must disable enrich naming it: %q", reason)
		}
	})

	t.Run("unknown datasource alias disables enrich naming the alias", func(t *testing.T) {
		broken := strings.ReplaceAll(shipped, "datasource: vm,", "datasource: vmx,")
		if broken == shipped {
			t.Fatal("patch did not apply")
		}
		reason := productionDisabled(t, loadProductionEnrich(t, broken))
		if !strings.Contains(reason, "query.datasource") {
			t.Fatalf("an unknown datasource alias must disable enrich naming the field: %q", reason)
		}
	})
}
