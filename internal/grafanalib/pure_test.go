package grafanalib

import (
	"sort"
	"testing"
)

// GRL-16 and GRL-19 at the library layer, asserted on the shipped module
// procedures through the module rig. The link and window computation of the
// enrichment plan (dashboard and Explore links, lookback, since_previous, the
// frozen alert window and its clamp) is asserted on the real enrich engine in
// internal/modules/enrich (TestWFLinkSafetyOnRealEngine,
// TestWFWindowKindsOnRealEngine, TestGRL16LinkAuthorityAndExploreStateOnRealEngine,
// TestGRL19WindowClampAndFrozenAlertWindowOnRealEngine).

// a3u4WindowModules gives valid arguments for every library module and the
// command each one issues first when the arguments are accepted.
var a3u4WindowModules = []struct {
	module, target, slot string
	args                 func() map[string]any
}{
	{"context_alert", "panel_resolve", "resolve", contextPanelArgs},
	{"compare_past_period", "panel_resolve", "resolve", func() map[string]any {
		return compareArgs([]map[string]any{{"id": "p-1", "panel": map[string]any{"dashboard": "dash", "title": "One"}, "attachment": "aegis-0000000000000001-p-1.png"}})
	}},
	{"snapshot_active_alerts", "alerts_query", "snapshot", func() map[string]any {
		return libraryArgs(map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm"})
	}},
	{"ticket_note", "ticket_comment_once", "comment", noteArgs},
	{"panel_resolve", "grafana.dashboard", "dashboard", resolveArgs},
	{"panel_render_attach", "aggregate", "render", renderArgs},
	{"query_run_summarize", "metrics.query_range", "query", func() map[string]any { return queryArgs("metrics_range") }},
	{"alerts_query", "alerts.snapshot", "snapshot", func() map[string]any {
		return libraryArgs(map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm"})
	}},
	{"ticket_comment_once", "aggregate", "comment", commentArgs},
}

// TestGRL19LibraryModulesRejectEmptyOrInvertedWindow checks that every
// library module accepts only a non-empty frozen window (from_ms < to_ms):
// an empty or inverted window ends the module with invalid/args_schema and no
// call, while the narrowest valid window (one millisecond) is accepted.
func TestGRL19LibraryModulesRejectEmptyOrInvertedWindow(t *testing.T) {
	if len(a3u4WindowModules) != len(ModuleLayers) {
		t.Fatalf("window table covers %d modules, want all %d", len(a3u4WindowModules), len(ModuleLayers))
	}
	for _, m := range a3u4WindowModules {
		t.Run(m.module, func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				from, to int64
			}{
				{"empty", 1_700_000_060_000, 1_700_000_060_000},
				{"inverted", 1_700_000_060_001, 1_700_000_060_000},
			} {
				args := m.args()
				args["window"] = map[string]any{"from_ms": tc.from, "to_ms": tc.to}
				r := newModuleRig(t, m.module)
				r.start(t, args)
				if calls := r.bus.takeCommands(t); len(calls) != 0 {
					t.Fatalf("%s window [%d, %d] accepted: %d call(s) issued, first %s.%s", tc.name, tc.from, tc.to, len(calls), calls[0].Command.Target, calls[0].Command.Op)
				}
				result := r.terminalResult(t)
				if result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
					t.Fatalf("%s window [%d, %d] accepted: result = %#v", tc.name, tc.from, tc.to, result)
				}
			}
			args := m.args()
			args["window"] = map[string]any{"from_ms": int64(1_700_000_059_999), "to_ms": int64(1_700_000_060_000)}
			r := newModuleRig(t, m.module)
			r.start(t, args)
			requireOneCommand(t, r, m.target, m.slot)
		})
	}
}

// TestGRL19FrozenWindowReachesPrimitivesUnchanged checks that the low-level
// modules hand the caller's frozen window to the primitive sink exactly,
// without recomputing it from a clock: range queries get [from, to], an
// instant query and the alerts snapshot get to, and the render sink keeps the
// window object itself.
func TestGRL19FrozenWindowReachesPrimitivesUnchanged(t *testing.T) {
	const from, to = int64(1_700_000_000_000), int64(1_700_000_060_000)
	t.Run("metrics range", func(t *testing.T) {
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, queryArgs("metrics_range"))
		window := requireOneCommand(t, r, "metrics.query_range", "query").Command.Args["window"].(map[string]any)
		if len(window) != 3 || integerValue(t, window["start_ms"]) != from || integerValue(t, window["end_ms"]) != to || integerValue(t, window["step_s"]) != 60 {
			t.Fatalf("range window = %#v", window)
		}
	})
	t.Run("logs range", func(t *testing.T) {
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, queryArgs("logs_range"))
		window := requireOneCommand(t, r, "logs.query_range", "query").Command.Args["window"].(map[string]any)
		if len(window) != 2 || integerValue(t, window["start_ms"]) != from || integerValue(t, window["end_ms"]) != to {
			t.Fatalf("logs window = %#v", window)
		}
	})
	t.Run("metrics instant", func(t *testing.T) {
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, queryArgs("metrics_instant"))
		window := requireOneCommand(t, r, "metrics.query", "query").Command.Args["window"].(map[string]any)
		if len(window) != 1 || integerValue(t, window["time_ms"]) != to {
			t.Fatalf("instant window = %#v", window)
		}
	})
	t.Run("alerts snapshot", func(t *testing.T) {
		r := newModuleRig(t, "alerts_query")
		r.start(t, libraryArgs(map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm"}))
		window := requireOneCommand(t, r, "alerts.snapshot", "snapshot").Command.Args["window"].(map[string]any)
		if len(window) != 1 || integerValue(t, window["time_ms"]) != to {
			t.Fatalf("snapshot window = %#v", window)
		}
	})
	t.Run("render sink", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, renderArgs())
		sink := requireOneCommand(t, r, "aggregate", "render").Command.Args["sink_args"].(map[string]any)
		window := sink["window"].(map[string]any)
		if len(window) != 2 || integerValue(t, window["from_ms"]) != from || integerValue(t, window["to_ms"]) != to {
			t.Fatalf("render sink window = %#v", window)
		}
	})
}

// TestGRL16RenderSinkCarriesNoAuthority checks that the render request a
// library module builds holds only uid, panel id, vars, window and size: no
// base URL, host or link, so a URL-valued label can only ever be a var value
// and never selects where the renderer connects.
func TestGRL16RenderSinkCarriesNoAuthority(t *testing.T) {
	args := renderArgs()
	args["params"].(map[string]any)["vars"] = map[string]any{"namespace": "prod", "client_id": "https://evil.example/x"}
	r := newModuleRig(t, "panel_render_attach")
	r.start(t, args)
	sink := requireOneCommand(t, r, "aggregate", "render").Command.Args["sink_args"].(map[string]any)
	keys := make([]string, 0, len(sink))
	for key := range sink {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if len(keys) != 5 || keys[0] != "panel_id" || keys[1] != "size" || keys[2] != "uid" || keys[3] != "vars" || keys[4] != "window" {
		t.Fatalf("render sink keys = %v, want [panel_id size uid vars window]", keys)
	}
	vars := sink["vars"].(map[string]any)
	if sink["uid"] != "example-v2-orders" || integerValue(t, sink["panel_id"]) != 17 || vars["client_id"] != "https://evil.example/x" || vars["namespace"] != "prod" || len(vars) != 2 {
		t.Fatalf("render sink = %#v", sink)
	}
}
