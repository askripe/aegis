package grafanalib

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"gopkg.in/yaml.v3"
)

func contextPanelArgs() map[string]any {
	return libraryArgs(map[string]any{
		"ticket": "SRE-12", "item": map[string]any{"id": "p-flow", "panel": map[string]any{"dashboard": "cbridge-v2-orders", "title": "T"}},
		"vars": map[string]any{"namespace": "prod"}, "attachment": "aegis-0123456789abcdef-p-flow.png", "size": "l",
	})
}

func compareArgs(items []map[string]any) map[string]any {
	return libraryArgs(map[string]any{
		"ticket": "SRE-12", "offset_ms": int64(86_400_000), "vars": map[string]any{"namespace": "prod"}, "size": "l", "items": items,
	})
}

func noteArgs() map[string]any {
	args := libraryArgs(map[string]any{
		"ticket": "SRE-12", "marker": "Aegis-Enrichment-ID: v1:0123456789abcdef:full",
		"header": map[string]any{
			"profile": "cb-rt-order-exec-latency", "seq": "full", "settings_revision": "0123456789abcdef9999",
			"runbook_url": "https://yt.example/articles/ITI-A-449", "runbook_prefixes": []any{"https://yt.example/articles/"}, "links_base": "https://grafana.example",
		},
		"items": []any{
			map[string]any{"id": "p-flow", "title": "Order flow", "attachment": "aegis-0123456789abcdef-p-flow.png"},
			map[string]any{"id": "q-latency", "title": "Latency", "text": "first=1 last=2 points=3"},
			map[string]any{"id": "alerts", "title": "Related alerts", "text": "CriticalAlert [critical]"},
			map[string]any{"id": "q-up", "title": "Scrape", "note": "no data"},
		},
		"max_comment_bytes": int64(16384),
	})
	args["budget"] = map[string]any{"max_renders": int64(0)}
	return args
}

// a3u4ShippedGraph is the v2 module graph written out literally: layer and
// declared calls of every library module, and the root's targets. It is the
// expected value of the shipped declarations, not a copy of AllowedCalls.
var a3u4ShippedGraph = map[string]struct {
	layer string
	calls []string
}{
	"enrich":                 {"", []string{"compare_past_period", "context_alert", "snapshot_active_alerts", "ticket_note"}},
	"context_alert":          {"high", []string{"panel_render_attach", "panel_resolve", "query_run_summarize"}},
	"compare_past_period":    {"high", []string{"panel_render_attach", "panel_resolve", "query_run_summarize"}},
	"snapshot_active_alerts": {"high", []string{"alerts_query"}},
	"ticket_note":            {"high", []string{"ticket_comment_once"}},
	"panel_resolve":          {"low", []string{"grafana.dashboard"}},
	"panel_render_attach":    {"low", []string{"aggregate", "youtrack.attach"}},
	"query_run_summarize":    {"low", []string{"logs.query_range", "metrics.query", "metrics.query_range"}},
	"alerts_query":           {"low", []string{"alerts.snapshot"}},
	"ticket_comment_once":    {"low", []string{"aggregate"}},
}

// a3u4Declaration reads the shipped layer, calls and targets of one process.
func a3u4Declaration(t *testing.T, module string) (string, []string, []string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "procedures", "processes", module+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var top map[string]any
	if err := yaml.Unmarshal(raw, &top); err != nil {
		t.Fatal(err)
	}
	layer, _ := top["layer"].(string)
	var calls []string
	if top["calls"] != nil {
		calls = stringSliceYAML(t, top["calls"])
		slices.Sort(calls)
	}
	targets := stringSliceYAML(t, top["targets"])
	slices.Sort(targets)
	return layer, calls, targets
}

func TestGRL1LayersAndAllowedCalls(t *testing.T) {
	// The forbidden edges of GRL-1 are absent from the shipped declarations
	// (calls metadata and runtime targets alike). The CI check that turns a
	// declared forbidden edge into the exact "layer violation: <module> ->
	// <target>" failure is tools/celcheck (TestProcessLayerCheckerRejectsForbiddenEdges).
	for _, tc := range []struct{ name, module, target string }{
		{"layer skip rejected", "context_alert", "grafana.render_panel"},
		{"root may not render", "enrich", "panel_render_attach"},
		{"root may not call ticket comment once", "enrich", "ticket_comment_once"},
		{"high level may not call aggregate", "ticket_note", "aggregate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, calls, targets := a3u4Declaration(t, tc.module)
			if slices.Contains(calls, tc.target) || slices.Contains(targets, tc.target) {
				t.Fatalf("layer violation: %s -> %s is declared (calls %v, targets %v)", tc.module, tc.target, calls, targets)
			}
			if AllowedCalls[tc.module][tc.target] {
				t.Fatalf("AllowedCalls admits the forbidden edge %s -> %s", tc.module, tc.target)
			}
		})
	}
	t.Run("deepest and aggregated comment paths leave one spare level", func(t *testing.T) {
		const maxDepth = 4 // effectrt rejects a command whose caller depth exceeds 4
		type hop struct {
			module, target, slot string
			depth                int
		}
		requireDepth := func(t *testing.T, call publishedCommand, want int) {
			t.Helper()
			if call.Command.Caller.Depth != want {
				t.Fatalf("%s.%s depth = %d, want %d", call.Command.Target, call.Command.Op, call.Command.Caller.Depth, want)
			}
		}
		// Root -> high level: enrich calls every high-level module at depth 1,
		// each of which calls its low-level module at depth 2.
		for _, h := range []hop{
			{"context_alert", "panel_resolve", "resolve", 2},
			{"snapshot_active_alerts", "alerts_query", "snapshot", 2},
			{"ticket_note", "ticket_comment_once", "comment", 2},
		} {
			r := newModuleRig(t, h.module)
			switch h.module {
			case "context_alert":
				r.startAtDepth(t, contextPanelArgs(), 1)
			case "snapshot_active_alerts":
				r.startAtDepth(t, libraryArgs(map[string]any{"matchers": map[string]any{"team": "cbridge", "kubernetes_cluster_name": "gk8seu52", "category": "router"}, "datasource": "vm"}), 1)
			case "ticket_note":
				r.startAtDepth(t, noteArgs(), 1)
			}
			requireDepth(t, requireOneCommand(t, r, h.target, h.slot), h.depth)
		}
		compare := newModuleRig(t, "compare_past_period")
		compare.startAtDepth(t, compareArgs([]map[string]any{{"id": "q-rate", "query": map[string]any{"template_id": "enrich.p1.q-rate", "datasource": "vm", "kind": "metrics_range", "matchers": map[string]any{}, "params": map[string]any{}}}}), 1)
		requireDepth(t, requireOneCommand(t, compare, "query_run_summarize", "query"), 2)

		// Low level -> primitive sink at depth 3.
		resolve := newModuleRig(t, "panel_resolve")
		resolve.startAtDepth(t, resolveArgs(), 2)
		requireDepth(t, requireOneCommand(t, resolve, "grafana.dashboard", "dashboard"), 3)
		query := newModuleRig(t, "query_run_summarize")
		query.startAtDepth(t, queryArgs("metrics_range"), 2)
		requireDepth(t, requireOneCommand(t, query, "metrics.query_range", "query"), 3)
		alerts := newModuleRig(t, "alerts_query")
		alerts.startAtDepth(t, libraryArgs(map[string]any{"matchers": map[string]any{"team": "cbridge", "kubernetes_cluster_name": "gk8seu52", "category": "router"}, "datasource": "vm"}), 2)
		requireDepth(t, requireOneCommand(t, alerts, "alerts.snapshot", "snapshot"), 3)

		// Low level -> transparent aggregate (depth 2) -> family sink at 3.
		render := newModuleRig(t, "panel_render_attach")
		render.startAtDepth(t, renderArgs(), 2)
		renderAgg := requireOneCommand(t, render, "aggregate", "render")
		requireDepth(t, renderAgg, 2)
		renderSink := oneSink(t, func() aggregateEffects {
			a := newLocalAggregateRig(t)
			a.add(t, renderAgg.Command)
			return a.fire(t, "flush")
		}(), "grafana.render_panel")
		if renderSink.Caller.Depth != 3 || maxDepth-renderSink.Caller.Depth != 1 {
			t.Fatalf("render sink depth = %d, want 3 with one spare level", renderSink.Caller.Depth)
		}
		comment := newModuleRig(t, "ticket_comment_once")
		comment.startAtDepth(t, commentArgs(), 2)
		commentAgg := requireOneCommand(t, comment, "aggregate", "comment")
		requireDepth(t, commentAgg, 2)
		commentSink := oneSink(t, func() aggregateEffects {
			a := newLocalAggregateRig(t)
			a.add(t, commentAgg.Command)
			return a.fire(t, "flush")
		}(), "youtrack.comment")
		if commentSink.Caller.Depth != 3 || maxDepth-commentSink.Caller.Depth != 1 {
			t.Fatalf("comment sink depth = %d, want 3 with one spare level", commentSink.Caller.Depth)
		}
	})
	t.Run("shipped declarations match v2 graph", func(t *testing.T) {
		if len(ModuleLayers) != len(a3u4ShippedGraph)-1 {
			t.Fatalf("ModuleLayers has %d modules, want %d", len(ModuleLayers), len(a3u4ShippedGraph)-1)
		}
		for module, want := range a3u4ShippedGraph {
			layer, calls, targets := a3u4Declaration(t, module)
			if layer != want.layer || ModuleLayers[module] != want.layer {
				t.Fatalf("%s layer = %q (ModuleLayers %q), want %q", module, layer, ModuleLayers[module], want.layer)
			}
			if module == "enrich" {
				if calls != nil {
					t.Fatalf("enrich declares calls metadata %v; the root is checked by its targets", calls)
				}
			} else if !slices.Equal(calls, want.calls) {
				t.Fatalf("%s calls = %v, want %v", module, calls, want.calls)
			}
			if !slices.Equal(targets, want.calls) {
				t.Fatalf("%s targets = %v, want %v", module, targets, want.calls)
			}
			allowed := []string{}
			for target := range AllowedCalls[module] {
				allowed = append(allowed, target)
			}
			slices.Sort(allowed)
			if !slices.Equal(allowed, want.calls) {
				t.Fatalf("AllowedCalls[%s] = %v, want %v", module, allowed, want.calls)
			}
		}
	})
	t.Run("aggregate is transparent in emitted runtime depth", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.startAtDepth(t, renderArgs(), 2)
		render := requireOneCommand(t, r, "aggregate", "render")
		if render.Command.Caller.Depth != 2 {
			t.Fatalf("aggregate depth = %d, want transparent 2", render.Command.Caller.Depth)
		}
		r.reply(t, render, "ok", map[string]any{"outcome": "ok", "external_id": map[string]any{"key": "render/a.png"}}, nil)
		attach := requireOneCommand(t, r, "youtrack.attach", "attach")
		if attach.Command.Caller.Depth != 3 {
			t.Fatalf("attach depth = %d, want 3", attach.Command.Caller.Depth)
		}
	})
}

func stringSliceYAML(t *testing.T, value any) []string {
	t.Helper()
	list, ok := value.([]any)
	if !ok {
		t.Fatalf("value %#v is not a list", value)
	}
	out := []string{}
	for _, entry := range list {
		s, ok := entry.(string)
		if !ok {
			t.Fatalf("list entry %#v is not a string", entry)
		}
		out = append(out, s)
	}
	return out
}

func TestGRL7RenderBudget(t *testing.T) {
	t.Run("render cap keeps declared order and skips second panel", func(t *testing.T) {
		items := []map[string]any{
			{"id": "p-1", "panel": map[string]any{"dashboard": "dash", "title": "One"}, "attachment": "aegis-0000000000000001-p-1.png"},
			{"id": "p-2", "panel": map[string]any{"dashboard": "dash", "title": "Two"}, "attachment": "aegis-0000000000000002-p-2.png"},
		}
		r := newModuleRig(t, "compare_past_period")
		r.start(t, compareArgs(items))
		resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
		if integerValue(t, resolve.Command.Args["budget"].(map[string]any)["max_renders"]) != 1 {
			t.Fatalf("child budget = %#v", resolve.Command.Args["budget"])
		}
		resolved := outputItem("panel", "panel", "complete")
		resolved["text"] = `{"uid":"dash","panel_id":1,"title":"One"}`
		r.reply(t, resolve, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
		render := requireOneCommand(t, r, "panel_render_attach", "render")
		if integerValue(t, render.Command.Args["budget"].(map[string]any)["max_renders"]) != 1 {
			t.Fatalf("render budget = %#v", render.Command.Args["budget"])
		}
		attached := outputItem("render", "panel", "complete")
		attached["attachment"] = "aegis-0000000000000001-p-1.png"
		r.reply(t, render, "ok", moduleOutput("complete", []map[string]any{attached}, 1, 2), nil)
		first, second := terminalItem(t, r, 0), terminalItem(t, r, 1)
		if first["key"] != "p-1" || second["key"] != "p-2" || second["outcome"] != "skipped" {
			t.Fatalf("items = %#v / %#v", first, second)
		}
		_, code := terminalError(t, second)
		if code != "budget_exceeded" {
			t.Fatalf("second item = %#v", second)
		}
		requireNoCommands(t, r)
	})
	t.Run("zero budget issues no child call", func(t *testing.T) {
		args := compareArgs([]map[string]any{{"id": "p-1", "panel": map[string]any{"dashboard": "dash", "title": "One"}, "attachment": "a.png"}})
		args["budget"] = map[string]any{"max_renders": int64(0)}
		r := newModuleRig(t, "compare_past_period")
		r.start(t, args)
		requireNoCommands(t, r)
		if result := r.terminalResult(t); result.Status != "ok" || result.Output["outcome"] != "skipped" {
			t.Fatalf("result = %#v", result)
		}
	})
	t.Run("D-154 two panels reuse resolve and render slots", func(t *testing.T) {
		r, render := a3u4TwoPanelsFirstRender(t)
		if got := integerValue(t, render.Command.Args["budget"].(map[string]any)["max_renders"]); got != 2 {
			t.Fatalf("first render budget = %d, want the whole remaining 2 (resolve allocation consumed nothing)", got)
		}
		r.reply(t, render, "ok", a3u4Attached("aegis-0000000000000001-p-1.png", 1), nil)
		resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
		if resolve.Command.Caller.Gen != 2 {
			t.Fatalf("second resolve generation = %d, want 2", resolve.Command.Caller.Gen)
		}
		requireChildDeadline(t, r, resolve, runtimeTestTime.Add(10*time.Minute))
		if got := integerValue(t, resolve.Command.Args["budget"].(map[string]any)["max_renders"]); got != 1 {
			t.Fatalf("second resolve budget = %d, want 1 after the reported render", got)
		}
		resolved := outputItem("panel", "panel", "complete")
		resolved["text"] = `{"uid":"dash","panel_id":2,"title":"Two"}`
		r.reply(t, resolve, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
		secondRender := requireOneCommand(t, r, "panel_render_attach", "render")
		if secondRender.Command.Caller.Gen != 2 {
			t.Fatalf("second render generation = %d, want 2", secondRender.Command.Caller.Gen)
		}
		requireChildDeadline(t, r, secondRender, runtimeTestTime.Add(10*time.Minute))
		r.reply(t, secondRender, "ok", a3u4Attached("aegis-0000000000000002-p-2.png", 1), nil)
		requireNoCommands(t, r)
		result := r.terminalResult(t)
		if result.Status != "ok" || result.Error != nil || result.Output["outcome"] != "complete" {
			t.Fatalf("two-panel comparison result = %#v", result)
		}
		first, second := terminalItem(t, r, 0), terminalItem(t, r, 1)
		if first["key"] != "p-1" || second["key"] != "p-2" || first["text"] != "24h ago One" || second["text"] != "24h ago Two" ||
			first["attachment"] != "aegis-0000000000000001-p-1.png" || second["attachment"] != "aegis-0000000000000002-p-2.png" {
			t.Fatalf("two-panel items = %#v / %#v", first, second)
		}
		cost := result.Output["cost"].(map[string]any)
		if integerValue(t, cost["renders"]) != 2 || integerValue(t, cost["calls"]) != 6 {
			t.Fatalf("two-panel cost = %#v, want renders=2 calls=6", cost)
		}
		requireD154ComparisonSlots(t, r, map[string]int{"resolve": 2, "render": 2})
	})
	for _, tc := range []struct {
		name    string
		renders int64
	}{
		{"child cost above remaining budget rejected", 3},
		{"negative child cost rejected", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, render := a3u4TwoPanelsFirstRender(t)
			r.reply(t, render, "ok", a3u4Attached("aegis-0000000000000001-p-1.png", tc.renders), nil)
			requireNoCommands(t, r)
			result := r.terminalResult(t)
			if result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "bad_answer" {
				t.Fatalf("reported renders %d: result = %#v", tc.renders, result)
			}
		})
	}
}

// a3u4TwoPanelsFirstRender starts compare_past_period with two panels and a
// render budget of two, answers the first resolve and returns the first
// render call.
func a3u4TwoPanelsFirstRender(t *testing.T) (*moduleRig, publishedCommand) {
	t.Helper()
	args := compareArgs([]map[string]any{
		{"id": "p-1", "panel": map[string]any{"dashboard": "dash", "title": "One"}, "attachment": "aegis-0000000000000001-p-1.png"},
		{"id": "p-2", "panel": map[string]any{"dashboard": "dash", "title": "Two"}, "attachment": "aegis-0000000000000002-p-2.png"},
	})
	args["budget"] = map[string]any{"max_renders": int64(2)}
	r := newModuleRig(t, "compare_past_period")
	deadline := runtimeTestTime.Add(10 * time.Minute)
	r.startWithDeadline(t, args, deadline)
	resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
	if resolve.Command.Caller.Gen != 1 {
		t.Fatalf("first resolve generation = %d, want 1", resolve.Command.Caller.Gen)
	}
	requireChildDeadline(t, r, resolve, deadline)
	if got := integerValue(t, resolve.Command.Args["budget"].(map[string]any)["max_renders"]); got != 2 {
		t.Fatalf("first resolve budget = %d, want 2", got)
	}
	resolved := outputItem("panel", "panel", "complete")
	resolved["text"] = `{"uid":"dash","panel_id":1,"title":"One"}`
	r.reply(t, resolve, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
	render := requireOneCommand(t, r, "panel_render_attach", "render")
	if render.Command.Caller.Gen != 1 {
		t.Fatalf("first render generation = %d, want 1", render.Command.Caller.Gen)
	}
	requireChildDeadline(t, r, render, deadline)
	return r, render
}

func a3u4Attached(attachment string, renders int64) map[string]any {
	item := outputItem("render", "panel", "complete")
	item["attachment"] = attachment
	return moduleOutput("complete", []map[string]any{item}, renders, 2)
}

func requireD154ComparisonSlots(t *testing.T, r *moduleRig, want map[string]int) {
	t.Helper()
	if r.def.MaxSlots != 3 {
		t.Fatalf("compare_past_period max_slots = %d, want 3", r.def.MaxSlots)
	}
	record := r.record(t)
	if len(record.Slots) != len(want) {
		t.Fatalf("comparison slots = %#v, want exactly %v", record.Slots, want)
	}
	for name, generation := range want {
		slot := record.Slots[name]
		if slot == nil || slot.Gen != generation {
			t.Fatalf("slot %s = %#v, want generation %d", name, slot, generation)
		}
	}
}

func TestD154ComparePastPeriodFixedSlots(t *testing.T) {
	ids := []string{"q-one", "q-two", "q-three", "q-four"}
	titles := []string{"One", "Two", "Three", "Four"}
	items := make([]map[string]any, 0, len(ids))
	for i, id := range ids {
		query := deadlineQuery()
		query["title"] = titles[i]
		items = append(items, map[string]any{"id": id, "query": query})
	}
	r := newModuleRig(t, "compare_past_period")
	deadline := runtimeTestTime.Add(10 * time.Minute)
	r.startWithDeadline(t, compareArgs(items), deadline)
	for i := range ids {
		call := requireOneCommand(t, r, "query_run_summarize", "query")
		if call.Command.Caller.Gen != i+1 {
			t.Fatalf("query %d generation = %d, want %d", i, call.Command.Caller.Gen, i+1)
		}
		requireChildDeadline(t, r, call, deadline)
		if i == 2 {
			r.reply(t, call, "failed", nil, &effectrt.Error{Class: "transient", Code: "rate_limited"})
			continue
		}
		item := outputItem("query", "query", "complete")
		item["text"] = "value " + titles[i]
		r.reply(t, call, "ok", moduleOutput("complete", []map[string]any{item}, 0, 1), nil)
	}
	requireNoCommands(t, r)
	result := r.terminalResult(t)
	if result.Status != "ok" || result.Error != nil || result.Output["outcome"] != "partial" {
		t.Fatalf("four-query comparison result = %#v", result)
	}
	for i, id := range ids {
		item := terminalItem(t, r, i)
		if item["key"] != id || item["kind"] != "query" {
			t.Fatalf("item %d = %#v, want key %s in input order", i, item, id)
		}
		wantText := "24h ago " + titles[i]
		if i == 2 {
			class, code := terminalError(t, item)
			if item["outcome"] != "failed" || class != "transient" || code != "rate_limited" {
				t.Fatalf("failed query item = %#v, error=%s/%s", item, class, code)
			}
		} else {
			wantText += "\nvalue " + titles[i]
			if item["outcome"] != "complete" {
				t.Fatalf("query item %d = %#v", i, item)
			}
		}
		if item["text"] != wantText {
			t.Fatalf("query item %d text = %q, want %q", i, item["text"], wantText)
		}
	}
	cost := result.Output["cost"].(map[string]any)
	if integerValue(t, cost["renders"]) != 0 || integerValue(t, cost["calls"]) != 4 {
		t.Fatalf("four-query cost = %#v, want renders=0 calls=4", cost)
	}
	requireD154ComparisonSlots(t, r, map[string]int{"query": 4})
}

func TestGRL13ComparePastPeriod(t *testing.T) {
	t.Run("day ago comparison", func(t *testing.T) {
		query := map[string]any{"template_id": "enrich.p1.q-rate", "datasource": "vm", "kind": "metrics_range", "matchers": map[string]any{"pod": "a-1"}, "params": map[string]any{"range_s": 300}, "step_s": int64(60), "title": "Rate"}
		r := newModuleRig(t, "compare_past_period")
		r.start(t, compareArgs([]map[string]any{{"id": "q-rate", "query": query}}))
		call := requireOneCommand(t, r, "query_run_summarize", "query")
		window := call.Command.Args["window"].(map[string]any)
		if integerValue(t, window["from_ms"]) != 1_700_000_000_000-86_400_000 || integerValue(t, window["to_ms"]) != 1_700_000_060_000-86_400_000 {
			t.Fatalf("comparison window = %#v", window)
		}
		item := outputItem("query", "query", "complete")
		item["text"] = "first=1 last=2 points=3"
		r.reply(t, call, "ok", moduleOutput("complete", []map[string]any{item}, 0, 1), nil)
		final := terminalItem(t, r, 0)
		if !strings.Contains(final["text"].(string), "24h ago") || !strings.Contains(final["text"].(string), "Rate") {
			t.Fatalf("comparison title lacks offset: %#v", final)
		}
	})
}

func TestGRL25ContextAlert(t *testing.T) {
	t.Run("panel item resolves renders and reports one render", func(t *testing.T) {
		r := newModuleRig(t, "context_alert")
		r.start(t, contextPanelArgs())
		resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
		resolved := outputItem("panel", "panel", "complete")
		resolved["text"] = `{"uid":"cbridge-v2-orders","panel_id":17,"title":"T"}`
		r.reply(t, resolve, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
		render := requireOneCommand(t, r, "panel_render_attach", "render")
		if integerValue(t, render.Command.Args["budget"].(map[string]any)["max_renders"]) != 1 {
			t.Fatalf("whole budget not passed: %#v", render.Command.Args["budget"])
		}
		params := render.Command.Args["params"].(map[string]any)
		if params["uid"] != "cbridge-v2-orders" || integerValue(t, params["panel_id"]) != 17 || params["attachment"] != "aegis-0123456789abcdef-p-flow.png" {
			t.Fatalf("render params = %#v", params)
		}
		attached := outputItem("render", "panel", "complete")
		attached["attachment"] = "aegis-0123456789abcdef-p-flow.png"
		r.reply(t, render, "ok", moduleOutput("complete", []map[string]any{attached}, 1, 2), nil)
		result := r.terminalResult(t)
		cost := result.Output["cost"].(map[string]any)
		if len(result.Output["items"].([]any)) != 1 || integerValue(t, cost["renders"]) != 1 || integerValue(t, cost["calls"]) != 3 {
			t.Fatalf("output = %#v", result.Output)
		}
	})
	t.Run("resolve failure ends without render", func(t *testing.T) {
		r := newModuleRig(t, "context_alert")
		r.start(t, contextPanelArgs())
		resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
		missing := outputItem("panel", "panel", "failed")
		missing["note"] = "panel_not_found"
		r.reply(t, resolve, "ok", moduleOutput("failed", []map[string]any{missing}, 0, 1), nil)
		if item := terminalItem(t, r, 0); item["note"] != "panel_not_found" {
			t.Fatalf("item = %#v", item)
		}
		requireNoCommands(t, r)
	})
	t.Run("query item calls only query module", func(t *testing.T) {
		args := contextPanelArgs()
		params := args["params"].(map[string]any)
		params["item"] = map[string]any{"id": "q-rate", "query": map[string]any{"template_id": "enrich.p1.q-rate", "datasource": "vm", "kind": "metrics_range", "matchers": map[string]any{"pod": "a-1"}, "params": map[string]any{}, "step_s": int64(60)}}
		delete(params, "attachment")
		r := newModuleRig(t, "context_alert")
		r.start(t, args)
		call := requireOneCommand(t, r, "query_run_summarize", "query")
		r.reply(t, call, "ok", moduleOutput("complete", []map[string]any{outputItem("query", "query", "complete")}, 0, 1), nil)
		if result := r.terminalResult(t); result.Status != "ok" {
			t.Fatalf("result = %#v", result)
		}
		requireNoCommands(t, r)
	})
}

func TestGRL28TicketNote(t *testing.T) {
	t.Run("summary composed and posted once at depth two", func(t *testing.T) {
		r := newModuleRig(t, "ticket_note")
		r.start(t, noteArgs())
		call := requireOneCommand(t, r, "ticket_comment_once", "comment")
		if call.Command.Caller.Depth != 2 {
			t.Fatalf("comment depth = %d", call.Command.Caller.Depth)
		}
		params := call.Command.Args["params"].(map[string]any)
		text := params["text"].(string)
		first := strings.Split(text, "\n")[0]
		if !strings.Contains(first, "cb-rt-order-exec-latency") || !strings.Contains(first, "full") || !strings.Contains(first, "0123456789ab") || !strings.Contains(first, "https://yt.example/articles/ITI-A-449") {
			t.Fatalf("header = %s", first)
		}
		if strings.Contains(text, "Aegis-Enrichment-ID: v1:0123456789abcdef:full") {
			t.Fatalf("v2 part text contains its logical marker: %s", text)
		}
		if params["marker"] != "Aegis-Enrichment-ID: v1:0123456789abcdef:full" {
			t.Fatalf("marker changed: %#v", params["marker"])
		}
		r.reply(t, call, "ok", moduleOutput("complete", []map[string]any{outputItem("comment", "comment", "complete")}, 0, 1), nil)
		if item := terminalItem(t, r, 0); item["outcome"] != "complete" {
			t.Fatalf("item = %#v", item)
		}
		requireNoCommands(t, r)
	})
	t.Run("prepared item text and attachment guards survive real composition", func(t *testing.T) {
		args := noteArgs()
		args["params"].(map[string]any)["items"] = []any{
			map[string]any{"id": "absent", "title": "Absent", "text": `rate\(x\) 1\_000 &amp; [runbook](https://yt.example/articles/ITI-A-449)`},
			map[string]any{"id": "empty", "title": "Empty", "attachment": "", "text": "Aegis-Enrichment-ID: forged"},
			map[string]any{"id": "real", "title": "Real", "attachment": "panel.png", "text": "image attached"},
		}
		r := newModuleRig(t, "ticket_note")
		r.start(t, args)
		call := requireOneCommand(t, r, "ticket_comment_once", "comment")
		text := call.Command.Args["params"].(map[string]any)["text"].(string)
		if !strings.Contains(text, `rate\(x\) 1\_000 &amp; [runbook](https://yt.example/articles/ITI-A-449)`) ||
			strings.Contains(text, `rate\\(x\\)`) || strings.Contains(text, `1\\_000`) || strings.Contains(text, "&amp;amp;") {
			t.Fatalf("prepared item text was escaped again: %q", text)
		}
		if strings.Count(text, "](attachment:") != 1 || !strings.Contains(text, "![Real](attachment:panel.png)") || strings.Contains(text, "](attachment:)") {
			t.Fatalf("absent, empty and real attachments composed incorrectly: %q", text)
		}
		if !strings.Contains(text, "\n​Aegis-Enrichment-ID: forged") {
			t.Fatalf("prepared marker line was not neutralised: %q", text)
		}
	})
	t.Run("long log excerpt truncated with exact suffix", func(t *testing.T) {
		args := noteArgs()
		params := args["params"].(map[string]any)
		params["max_comment_bytes"] = int64(1024)
		params["items"] = []any{map[string]any{"id": "logs", "title": "Logs", "text": strings.Repeat("x", 5000)}}
		r := newModuleRig(t, "ticket_note")
		r.start(t, args)
		call := requireOneCommand(t, r, "ticket_comment_once", "comment")
		text := call.Command.Args["params"].(map[string]any)["text"].(string)
		if !strings.HasSuffix(text, truncationSuffix) || len(text) > 1024 {
			t.Fatalf("truncated text length=%d suffix=%q", len(text), text[len(text)-20:])
		}
	})
	t.Run("uncertain comment write fails without second call", func(t *testing.T) {
		r := newModuleRig(t, "ticket_note")
		r.start(t, noteArgs())
		call := requireOneCommand(t, r, "ticket_comment_once", "comment")
		item := outputItem("comment", "comment", "failed")
		item["error"] = map[string]any{"class": "uncertain", "code": "unreconciled"}
		r.reply(t, call, "ok", moduleOutput("failed", []map[string]any{item}, 0, 1), nil)
		final := terminalItem(t, r, 0)
		class, code := terminalError(t, final)
		if final["outcome"] != "failed" || class != "uncertain" || code != "unreconciled" {
			t.Fatalf("item = %#v", final)
		}
		requireNoCommands(t, r)
	})
	t.Run("suppression and cap composition", func(t *testing.T) {
		args := noteArgs()
		args["params"].(map[string]any)["suppressed_before"] = int64(3)
		r := newModuleRig(t, "ticket_note")
		r.start(t, args)
		call := requireOneCommand(t, r, "ticket_comment_once", "comment")
		if text := call.Command.Args["params"].(map[string]any)["text"]; !strings.Contains(text.(string), "3 firings suppressed since previous slice") {
			t.Fatalf("suppression line absent: %s", text)
		}
		r2 := newModuleRig(t, "ticket_note")
		capArgs := noteArgs()
		capArgs["params"].(map[string]any)["cap"] = map[string]any{"slices": int64(5), "suppressed_total": int64(7), "link": "https://grafana.example/d/dash"}
		r2.start(t, capArgs)
		capCall := requireOneCommand(t, r2, "ticket_comment_once", "comment")
		text := capCall.Command.Args["params"].(map[string]any)["text"].(string)
		if !strings.Contains(text, "slices posted: 5") || !strings.Contains(text, "suppressed total: 7") || strings.Contains(text, "Order flow") {
			t.Fatalf("cap text = %s", text)
		}
	})
	t.Run("item text above 48 KiB rejected before call", func(t *testing.T) {
		args := noteArgs()
		args["params"].(map[string]any)["items"] = []any{map[string]any{"id": "logs", "title": "Logs", "text": strings.Repeat("x", 48*1024+1)}}
		r := newModuleRig(t, "ticket_note")
		r.start(t, args)
		requireNoCommands(t, r)
		if result := r.terminalResult(t); result.Status != "failed" || result.Error.Class != "invalid" {
			t.Fatalf("result = %#v", result)
		}
	})
}

// noteText runs ticket_note with args and returns the composed comment text.
func noteText(t *testing.T, args map[string]any) string {
	t.Helper()
	r := newModuleRig(t, "ticket_note")
	r.start(t, args)
	call := requireOneCommand(t, r, "ticket_comment_once", "comment")
	return call.Command.Args["params"].(map[string]any)["text"].(string)
}

// noteHeader is the first line ticket_note composes for noteArgs.
func noteHeader(t *testing.T) string {
	t.Helper()
	args := noteArgs()
	args["params"].(map[string]any)["items"] = []any{map[string]any{"id": "t", "title": "T", "text": "ok"}}
	return strings.Split(noteText(t, args), "\n")[0]
}

// TestF1003TicketNoteCutOrder checks the owner answer E-53 to F-1003 (P-86,
// option (a) of D-183): when the fixed part of the comment does not fit
// max_comment_bytes, ticket_note cuts the item texts, then the item notes,
// then the attachment image lines (the title stays), then the links of
// items with content, marking each cut item with …(truncated); it fails with
// comment_limit only when the header and the marker alone exceed the bound.
// The tests of F-940 and F-941 are in TestF940F941TicketNoteShare.
func TestF1003TicketNoteCutOrder(t *testing.T) {
	const marker = "Aegis-Enrichment-ID: v1:0123456789abcdef:full"
	limit := 1024 - len(marker) - 1
	small := func(items []any) map[string]any {
		args := noteArgs()
		params := args["params"].(map[string]any)
		params["max_comment_bytes"] = int64(1024)
		params["items"] = items
		return args
	}
	t.Run("notes are cut after the texts", func(t *testing.T) {
		items := []any{}
		for _, id := range []string{"1", "2", "3"} {
			items = append(items, map[string]any{"id": "q" + id, "title": "T" + id, "text": strings.Repeat("y", 500),
				"note": strings.Repeat("n", 300), "attachment": "img-" + id + ".png"})
		}
		text := noteText(t, small(items))
		if len(text) > limit || strings.Contains(text, "yyyyyyyyyy") || strings.Contains(text, "note:") || strings.Contains(text, "nnn") {
			t.Fatalf("texts and notes not cut (len %d): %q", len(text), text)
		}
		for _, id := range []string{"1", "2", "3"} {
			if !strings.Contains(text, "\nT"+id+"\n![T"+id+"](attachment:img-"+id+".png)\n"+truncationSuffix) {
				t.Fatalf("item %s lost its image line or mark: %q", id, text)
			}
		}
	})
	t.Run("image lines are cut after the notes and the title stays", func(t *testing.T) {
		items := []any{}
		for _, id := range []string{"1", "2", "3"} {
			items = append(items, map[string]any{"id": "p" + id, "title": "T" + id + strings.Repeat("t", 100),
				"attachment": strings.Repeat("a", 200) + id + ".png", "link": "https://grafana.example/d/orders?panel=" + id})
		}
		text := noteText(t, small(items))
		if len(text) > limit || strings.Contains(text, "](attachment:") {
			t.Fatalf("image lines not cut (len %d): %q", len(text), text)
		}
		for _, id := range []string{"1", "2", "3"} {
			if !strings.Contains(text, "\nT"+id+strings.Repeat("t", 100)+"\n"+truncationSuffix+"\nhttps://grafana.example/d/orders?panel="+id) {
				t.Fatalf("item %s lost its title, mark or link: %q", id, text)
			}
		}
	})
	// F-1027, owner answer E-66 (option (d), P-124): an item with content is
	// one with a text or an attachment only; every other item keeps its link
	// at the last cut step (a note-only item, a dashboard_not_found item, an
	// Explore item that is only a link, a failed item).
	t.Run("links of items with content are cut last and every other item keeps its link", func(t *testing.T) {
		long := "https://grafana.example/d/orders?" + strings.Repeat("v", 300)
		items := []any{
			map[string]any{"id": "q1", "title": "Q1", "text": "first=1", "link": long + "1"},
			map[string]any{"id": "q2", "title": "Q2", "note": "no data", "link": "https://grafana.example/d/nodata"},
			map[string]any{"id": "d1", "title": "D1", "note": "dashboard_not_found", "link": "https://grafana.example/d/gone"},
			map[string]any{"id": "x1", "title": "X1", "link": "https://grafana.example/explore?left=x"},
			map[string]any{"id": "f1", "title": "F1", "link": "https://grafana.example/d/failed",
				"error": map[string]any{"class": "rate_limited", "code": "render_wait"}},
			map[string]any{"id": "q3", "title": "Q3", "attachment": "img.png", "link": long + "3"},
		}
		text := noteText(t, small(items))
		if len(text) > limit || strings.Contains(text, strings.Repeat("v", 300)) {
			t.Fatalf("content links not cut (len %d): %q", len(text), text)
		}
		for _, want := range []string{"\nQ1\n" + truncationSuffix + "\nQ2", "\nQ3\n" + truncationSuffix,
			"\nQ2\n" + truncationSuffix + "\nhttps://grafana.example/d/nodata\nD1",
			"\nD1\n" + truncationSuffix + "\nhttps://grafana.example/d/gone\nX1",
			"\nX1\nhttps://grafana.example/explore?left=x\nF1",
			"\nF1\nhttps://grafana.example/d/failed\nerror: rate\\_limited/render\\_wait"} {
			if !strings.Contains(text, want) {
				t.Fatalf("text lacks %q: %q", want, text)
			}
		}
	})
	// F-1025, owner answer E-66 (option (a′), P-123): what still does not fit
	// after the last cut level is cut at a line boundary after the header
	// line: whole lines are kept while they fit and the comment ends with the
	// line …(truncated); when no line fits, the header and that line remain.
	t.Run("what still does not fit is cut at a line boundary", func(t *testing.T) {
		items := []any{}
		for _, id := range []string{"1", "2", "3"} {
			items = append(items, map[string]any{"id": "l" + id, "title": id + strings.Repeat("t", 1000)})
		}
		text := noteText(t, small(items))
		if want := noteHeader(t) + "\n" + truncationSuffix; text != want {
			t.Fatalf("final cut (len %d) = %q, want %q", len(text), text, want)
		}
	})
	t.Run("the line-boundary cut keeps whole lines and tears no link", func(t *testing.T) {
		items := []any{}
		expected := []string{}
		for i := 0; i < 30; i++ {
			id := string(rune('a'+i%26)) + string(rune('a'+i/26))
			link := "https://grafana.example/d/orders?panel=" + id + "&" + strings.Repeat("w", 60)
			items = append(items, map[string]any{"id": "f" + id, "title": "Failed " + id, "link": link,
				"error": map[string]any{"class": "rate_limited", "code": "render_wait"}})
			expected = append(expected, "Failed "+id, link, "error: rate\\_limited/render\\_wait")
		}
		text := noteText(t, small(items))
		lines := strings.Split(text, "\n")
		if len(text) > limit || lines[0] != noteHeader(t) || lines[len(lines)-1] != truncationSuffix {
			t.Fatalf("line-boundary cut (len %d): %q", len(text), text)
		}
		kept := lines[1 : len(lines)-1]
		if len(kept) == 0 || len(kept) >= len(expected) {
			t.Fatalf("kept %d of %d lines: %q", len(kept), len(expected), text)
		}
		for index, line := range kept {
			if line != expected[index] {
				t.Fatalf("kept line %d = %q, want the whole line %q", index, line, expected[index])
			}
		}
		if len(text)+1+len(expected[len(kept)]) <= limit {
			t.Fatalf("the next whole line %q would still fit (len %d)", expected[len(kept)], len(text))
		}
	})
	t.Run("a cap comment that does not fit is cut at a line boundary", func(t *testing.T) {
		args := small([]any{})
		args["params"].(map[string]any)["cap"] = map[string]any{"slices": int64(5), "suppressed_total": int64(7),
			"link": "https://grafana.example/d/dash?" + strings.Repeat("v", 1500)}
		text := noteText(t, args)
		if want := noteHeader(t) + "\nslices posted: 5\nsuppressed total: 7\n" + truncationSuffix; text != want {
			t.Fatalf("cap cut (len %d) = %q, want %q", len(text), text, want)
		}
	})
	t.Run("header and marker above the bound fail comment_limit", func(t *testing.T) {
		args := small([]any{map[string]any{"id": "q1", "title": "Q1", "text": "first=1"}})
		args["params"].(map[string]any)["header"].(map[string]any)["runbook_url"] = "https://yt.example/articles/" + strings.Repeat("r", 1500)
		r := newModuleRig(t, "ticket_note")
		r.start(t, args)
		requireNoCommands(t, r)
		if result := r.terminalResult(t); result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "comment_limit" {
			t.Fatalf("result = %#v", result)
		}
	})
	t.Run("a large degraded comment stays within the transition cost", func(t *testing.T) {
		items := []any{}
		for i := 0; i < 24; i++ {
			id := string(rune('a' + i))
			items = append(items, map[string]any{"id": "i" + id, "title": id + strings.Repeat("t", 1000), "text": strings.Repeat("y", 2000),
				"note": strings.Repeat("n", 500), "attachment": strings.Repeat("a", 200), "link": "https://grafana.example/d/orders?" + strings.Repeat("v", 400),
				"error": map[string]any{"class": "rate_limited", "code": "render_wait"}})
		}
		text := noteText(t, small(items))
		if len(text) > limit || !strings.HasSuffix(text, truncationSuffix) {
			t.Fatalf("large degraded comment (len %d): %q", len(text), text)
		}
	})
	t.Run("a comment that fits is not cut", func(t *testing.T) {
		text := noteText(t, noteArgs())
		if strings.Contains(text, "(truncated)") || !strings.Contains(text, "\nScrape\nnote: no data") || !strings.Contains(text, "![Order flow](attachment:aegis-0123456789abcdef-p-flow.png)") {
			t.Fatalf("default comment changed: %q", text)
		}
	})
}

// TestF940F941TicketNoteShare covers the share computation of ticket_note:
// F-940, the share is measured on the prepared text, not on a second
// escaping; F-941, an empty attachment adds no image line and does not
// shrink the text share.
func TestF940F941TicketNoteShare(t *testing.T) {
	const marker = "Aegis-Enrichment-ID: v1:0123456789abcdef:full"
	header := noteHeader(t)
	t.Run("comment limit measures prepared text", func(t *testing.T) {
		pad := 2048 - len(marker) - 1 - 1 - 10 - len(header) - len("\nT") - 7*201 - 1
		items := []any{map[string]any{"id": "b", "title": "T", "text": "aaaaaaaaa_"}}
		for i := 0; i < 7; i++ {
			items = append(items, map[string]any{"id": "p" + string(rune('a'+i)), "title": strings.Repeat("p", 200)})
		}
		items = append(items, map[string]any{"id": "pad", "title": strings.Repeat("q", pad)})
		args := noteArgs()
		params := args["params"].(map[string]any)
		params["max_comment_bytes"] = int64(2048)
		params["items"] = items
		text := noteText(t, args)
		if !strings.Contains(text, "\naaaaaaaaa_\n") || strings.Contains(text, "(truncated)") || len(text) != 2048-len(marker)-1 {
			t.Fatalf("prepared text of exactly its share was cut (len %d): %q", len(text), text)
		}
	})
	t.Run("empty attachment does not shrink the text share", func(t *testing.T) {
		n := 2048 - len(marker) - 1 - len(header) - len("\nT") - 1
		args := noteArgs()
		params := args["params"].(map[string]any)
		params["max_comment_bytes"] = int64(2048)
		params["items"] = []any{map[string]any{"id": "e", "title": "T", "attachment": "", "text": strings.Repeat("x", n)}}
		text := noteText(t, args)
		if !strings.Contains(text, strings.Repeat("x", n)) || strings.Contains(text, "(truncated)") || strings.Contains(text, "](attachment:)") {
			t.Fatalf("empty attachment changed the comment (len %d): %q", len(text), text)
		}
	})
}
