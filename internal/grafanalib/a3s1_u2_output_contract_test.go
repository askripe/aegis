package grafanalib

import (
	"encoding/json"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

// This file asserts the GRL-4 module output contract on the shipped library
// procedures (procedures/processes/<module>.yaml) run by the real effectrt
// engine: every terminal output has a valid outcome, non-negative integer
// costs, items with key/kind/valid outcome, library item codes in error (never
// in note), and the exact values each transition publishes. It replaces the
// assertions that previously exercised a Go copy of the output validator.

// a3u2Outcomes is the GRL-4 outcome vocabulary of a module output and item.
var a3u2Outcomes = map[string]bool{"complete": true, "partial": true, "skipped": true, "failed": true}

// a3u2RequireOutputContract checks the GRL-4 output shape of the terminal
// result the real procedure published.
func a3u2RequireOutputContract(t *testing.T, r *moduleRig) {
	t.Helper()
	result := r.terminalResult(t)
	if result.Status != "ok" || result.Error != nil {
		t.Fatalf("module output must be an ok result carrying the outcome: %#v", result)
	}
	output := result.Output
	if len(output) != 3 {
		t.Fatalf("output members = %#v, want exactly outcome, items, cost", output)
	}
	if outcome, _ := output["outcome"].(string); !a3u2Outcomes[outcome] {
		t.Fatalf("output.outcome = %#v", output["outcome"])
	}
	cost, ok := output["cost"].(map[string]any)
	if !ok || len(cost) != 2 {
		t.Fatalf("output.cost = %#v", output["cost"])
	}
	for _, member := range []string{"renders", "calls"} {
		if integerValue(t, cost[member]) < 0 {
			t.Fatalf("output.cost.%s negative: %#v", member, cost)
		}
	}
	items, ok := output["items"].([]any)
	if !ok || len(items) == 0 {
		t.Fatalf("output.items = %#v", output["items"])
	}
	for i, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("output.items.%d = %#v", i, raw)
		}
		key, _ := item["key"].(string)
		kind, _ := item["kind"].(string)
		outcome, _ := item["outcome"].(string)
		if key == "" || kind == "" || !a3u2Outcomes[outcome] {
			t.Fatalf("output.items.%d needs key, kind and a valid outcome: %#v", i, item)
		}
		if failure, exists := item["error"]; exists {
			e, ok := failure.(map[string]any)
			class, _ := e["class"].(string)
			code, _ := e["code"].(string)
			if !ok || len(e) != 2 || class == "" || code == "" {
				t.Fatalf("output.items.%d.error = %#v", i, failure)
			}
		}
		if note := item["note"]; note == "budget_exceeded" || note == "conflict" {
			t.Fatalf("output.items.%d: library item code misplaced in note: %#v", i, item)
		}
	}
}

// a3u2OutputJSON returns the canonical JSON (sorted keys) of the terminal
// output so a test can compare it with a literal.
func a3u2OutputJSON(t *testing.T, r *moduleRig) string {
	t.Helper()
	raw, err := json.Marshal(r.terminalResult(t).Output)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func a3u2Blob() map[string]any {
	return map[string]any{"bucket": "aegis_blobs", "key": "render/abc.png", "sha256": "abc", "content_type": "image/png"}
}

func a3u2OutputContractOnShippedProcedures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		module string
		args   func() map[string]any
		drive  func(t *testing.T, r *moduleRig)
		want   string
	}{
		{"query empty is complete no data", "query_run_summarize", func() map[string]any { return queryArgs("metrics_range") }, func(t *testing.T, r *moduleRig) {
			r.reply(t, requireOneCommand(t, r, "metrics.query_range", "query"), "ok", map[string]any{"outcome": "empty"}, nil)
		}, `{"cost":{"calls":1,"renders":0},"items":[{"key":"query","kind":"query","note":"no data","outcome":"complete","text":"no data"}],"outcome":"complete"}`},
		{"query final failure keeps primitive class and code", "query_run_summarize", func() map[string]any { return queryArgs("logs_range") }, func(t *testing.T, r *moduleRig) {
			r.reply(t, requireOneCommand(t, r, "logs.query_range", "query"), "failed", nil, &effectrt.Error{Class: "transient", Code: "http_503"})
		}, `{"cost":{"calls":1,"renders":0},"items":[{"error":{"class":"transient","code":"http_503"},"key":"query","kind":"query","outcome":"failed"}],"outcome":"failed"}`},
		{"render budget zero is skipped with error code", "panel_render_attach", func() map[string]any {
			a := renderArgs()
			a["budget"] = map[string]any{"max_renders": int64(0)}
			return a
		}, func(t *testing.T, r *moduleRig) { requireNoCommands(t, r) },
			`{"cost":{"calls":0,"renders":0},"items":[{"error":{"class":"limit","code":"budget_exceeded"},"key":"render","kind":"panel","outcome":"skipped"}],"outcome":"skipped"}`},
		{"render and attach complete", "panel_render_attach", renderArgs, func(t *testing.T, r *moduleRig) {
			r.reply(t, requireOneCommand(t, r, "aggregate", "render"), "ok", map[string]any{"outcome": "ok", "external_id": a3u2Blob()}, nil)
			r.reply(t, requireOneCommand(t, r, "youtrack.attach", "attach"), "ok", map[string]any{"outcome": "ok", "attachment_id": "a-1"}, nil)
		}, `{"cost":{"calls":2,"renders":1},"items":[{"attachment":"aegis-0123456789abcdef-p-flow.png","key":"render","kind":"panel","outcome":"complete"}],"outcome":"complete"}`},
		{"render answer without blob is bad answer", "panel_render_attach", renderArgs, func(t *testing.T, r *moduleRig) {
			r.reply(t, requireOneCommand(t, r, "aggregate", "render"), "ok", map[string]any{"outcome": "ok"}, nil)
		}, `{"cost":{"calls":1,"renders":1},"items":[{"error":{"class":"invalid","code":"bad_answer"},"key":"render","kind":"panel","outcome":"failed"}],"outcome":"failed"}`},
		{"attach final failure counts render and both calls", "panel_render_attach", renderArgs, func(t *testing.T, r *moduleRig) {
			r.reply(t, requireOneCommand(t, r, "aggregate", "render"), "ok", map[string]any{"outcome": "ok", "external_id": a3u2Blob()}, nil)
			r.reply(t, requireOneCommand(t, r, "youtrack.attach", "attach"), "failed", nil, &effectrt.Error{Class: "unauthorized", Code: "http_401"})
		}, `{"cost":{"calls":2,"renders":1},"items":[{"error":{"class":"unauthorized","code":"http_401"},"key":"render","kind":"panel","outcome":"failed"}],"outcome":"failed"}`},
		{"comment without external id is bad answer", "ticket_comment_once", commentArgs, func(t *testing.T, r *moduleRig) {
			r.reply(t, requireOneCommand(t, r, "aggregate", "comment"), "ok", map[string]any{"outcome": "complete"}, nil)
		}, `{"cost":{"calls":1,"renders":0},"items":[{"error":{"class":"invalid","code":"bad_answer"},"key":"comment","kind":"comment","outcome":"failed"}],"outcome":"failed"}`},
		{"comment delivered", "ticket_comment_once", commentArgs, func(t *testing.T, r *moduleRig) {
			r.reply(t, requireOneCommand(t, r, "aggregate", "comment"), "ok", map[string]any{"outcome": "complete", "external_id": "4-2"}, nil)
		}, `{"cost":{"calls":1,"renders":0},"items":[{"key":"comment","kind":"comment","outcome":"complete"}],"outcome":"complete"}`},
		{"dashboard not found is a note not an error (F-974)", "panel_resolve", resolveArgs, func(t *testing.T, r *moduleRig) {
			r.reply(t, requireOneCommand(t, r, "grafana.dashboard", "dashboard"), "ok", map[string]any{"outcome": "not_found"}, nil)
		}, `{"cost":{"calls":1,"renders":0},"items":[{"key":"panel","kind":"panel","note":"dashboard_not_found","outcome":"failed"}],"outcome":"failed"}`},
		{"panel resolved", "panel_resolve", resolveArgs, func(t *testing.T, r *moduleRig) {
			r.reply(t, requireOneCommand(t, r, "grafana.dashboard", "dashboard"), "ok", map[string]any{"outcome": "ok", "uid": "example-v2-orders", "panels": []any{map[string]any{"id": 17, "title": "T"}}}, nil)
		}, `{"cost":{"calls":1,"renders":0},"items":[{"key":"panel","kind":"panel","outcome":"complete","text":"{\"panel_id\":17,\"title\":\"T\",\"uid\":\"example-v2-orders\"}"}],"outcome":"complete"}`},
		{"snapshot final failure", "alerts_query", func() map[string]any {
			return libraryArgs(map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm"})
		}, func(t *testing.T, r *moduleRig) {
			r.reply(t, requireOneCommand(t, r, "alerts.snapshot", "snapshot"), "failed", nil, &effectrt.Error{Class: "timeout", Code: "deadline"})
		}, `{"cost":{"calls":1,"renders":0},"items":[{"error":{"class":"timeout","code":"deadline"},"key":"alerts","kind":"active_alerts","outcome":"failed"}],"outcome":"failed"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newModuleRig(t, tc.module)
			r.start(t, tc.args())
			tc.drive(t, r)
			requireNoCommands(t, r)
			a3u2RequireOutputContract(t, r)
			if got := a3u2OutputJSON(t, r); got != tc.want {
				t.Fatalf("GRL-4 output of %s:\n got %s\nwant %s", tc.module, got, tc.want)
			}
		})
	}
}
