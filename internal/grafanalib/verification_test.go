package grafanalib

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/effectrt"
	"gopkg.in/yaml.v3"
)

// TestGRL1AggregateFamilySinkMismatch drives both aggregate contributors of
// the shipped library through the real aggregate procedure: the render leaf
// pins family render_coalesce and reaches only grafana.render_panel, the
// comment leaf pins family yt_slices and reaches only youtrack.comment, so no
// cross-family aggregate sink path exists at runtime.
func TestGRL1AggregateFamilySinkMismatch(t *testing.T) {
	for _, tc := range []struct {
		name, module, slot, family, sink, forbidden string
		args                                        map[string]any
	}{
		{name: "render", module: "panel_render_attach", slot: "render", family: "render_coalesce", sink: "grafana.render_panel", forbidden: "youtrack.", args: renderArgs()},
		{name: "comment", module: "ticket_comment_once", slot: "comment", family: "yt_slices", sink: "youtrack.comment", forbidden: "grafana.", args: commentArgs()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newModuleRig(t, tc.module)
			r.start(t, tc.args)
			call := requireOneCommand(t, r, "aggregate", tc.slot)
			if call.Command.Args["family"] != tc.family {
				t.Fatalf("%s aggregate family = %#v, want %s", tc.module, call.Command.Args["family"], tc.family)
			}
			aggregate := newLocalAggregateRig(t)
			if effects := aggregate.add(t, call.Command); len(effects.results) != 0 {
				t.Fatalf("%s contribution rejected by aggregate: %#v", tc.module, effects.results)
			}
			effects := aggregate.fire(t, "flush")
			oneSink(t, effects, tc.sink)
			for _, cmd := range aggregate.sinks {
				if strings.HasPrefix(cmd.Target+"."+cmd.Op, tc.forbidden) {
					t.Fatalf("%s contribution reached cross-family sink %s.%s", tc.module, cmd.Target, cmd.Op)
				}
			}
		})
	}
}

func TestGRL4RejectsIllTypedNestedParams(t *testing.T) {
	tests := []struct {
		name   string
		module string
		args   map[string]any
	}{
		{name: "context panel selector", module: "context_alert", args: contextPanelArgs()},
		{name: "query matcher value", module: "query_run_summarize", args: queryArgs("metrics_range")},
		{name: "snapshot matcher value", module: "alerts_query", args: libraryArgs(map[string]any{"matchers": map[string]any{"team": "cbridge", "kubernetes_cluster_name": "gk8seu52", "pod": 7}, "datasource": "vm"})},
		{name: "compare item", module: "compare_past_period", args: compareArgs([]map[string]any{{"id": "q", "query": map[string]any{"template_id": "enrich.p.q", "datasource": "vm", "kind": "metrics_range", "matchers": map[string]any{}, "params": map[string]any{}, "step_s": 60}}})},
		{name: "note cap", module: "ticket_note", args: noteArgs()},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			switch tc.name {
			case "context panel selector":
				tc.args["params"].(map[string]any)["item"].(map[string]any)["panel"] = "not-a-map"
			case "query matcher value":
				tc.args["params"].(map[string]any)["matchers"].(map[string]any)["pod"] = 7
			case "compare item":
				tc.args["params"].(map[string]any)["items"] = []any{"not-a-map"}
			case "note cap":
				tc.args["params"].(map[string]any)["cap"] = "not-a-map"
			}
			r := newModuleRig(t, tc.module)
			r.start(t, tc.args)
			requireNoCommands(t, r)
			result := r.terminalResult(t)
			if result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" {
				t.Fatalf("ill-typed nested params result = %#v", result)
			}
		})
	}
}

// TestGRL4RenderWaitClassIsNarrow checks on the real render leaf that a
// rate-limited primitive keeps the EFC class transient with code rate_limited:
// the library never mints the item class rate_limited, which stays reserved
// for the ENR-17 render-wait item that enrich itself writes
// (internal/modules/enrich.TestENR17DegradeToText/renderer_saturated).
func TestGRL4RenderWaitClassIsNarrow(t *testing.T) {
	for _, tc := range []struct {
		name string
		at   string
	}{{name: "render", at: "render"}, {name: "attach", at: "attach"}} {
		t.Run(tc.name, func(t *testing.T) {
			r := newModuleRig(t, "panel_render_attach")
			r.start(t, renderArgs())
			render := requireOneCommand(t, r, "aggregate", "render")
			limited := &effectrt.Error{Class: "transient", Code: "rate_limited"}
			if tc.at == "render" {
				r.reply(t, render, "failed", nil, limited)
			} else {
				r.reply(t, render, "ok", map[string]any{"outcome": "ok", "external_id": map[string]any{"bucket": "aegis_blobs", "key": "render/a.png"}}, nil)
				r.reply(t, requireOneCommand(t, r, "youtrack.attach", "attach"), "failed", nil, limited)
			}
			item := terminalItem(t, r, 0)
			class, code := terminalError(t, item)
			if item["outcome"] != "failed" || class != "transient" || code != "rate_limited" {
				t.Fatalf("rate-limited %s item = %#v, want failed transient/rate_limited", tc.at, item)
			}
			requireNoCommands(t, r)
		})
	}
}

func TestGRL7FailedPanelReleasesBudget(t *testing.T) {
	items := []map[string]any{
		{"id": "p-1", "panel": map[string]any{"dashboard": "dash", "title": "Missing"}, "attachment": "aegis-0000000000000001-p-1.png"},
		{"id": "p-2", "panel": map[string]any{"dashboard": "dash", "title": "Present"}, "attachment": "aegis-0000000000000002-p-2.png"},
	}
	r := newModuleRig(t, "compare_past_period")
	r.start(t, compareArgs(items))
	first := requireOneCommand(t, r, "panel_resolve", "resolve")
	missing := outputItem("panel", "panel", "failed")
	missing["note"] = "panel_not_found"
	r.reply(t, first, "ok", moduleOutput("failed", []map[string]any{missing}, 0, 1), nil)
	second := requireOneCommand(t, r, "panel_resolve", "resolve")
	resolved := outputItem("panel", "panel", "complete")
	resolved["text"] = `{"uid":"dash","panel_id":2,"title":"Present"}`
	r.reply(t, second, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
	render := requireOneCommand(t, r, "panel_render_attach", "render")
	if integerValue(t, render.Command.Args["budget"].(map[string]any)["max_renders"]) != 1 {
		t.Fatalf("remaining render budget = %#v", render.Command.Args["budget"])
	}
}

func TestGRL9RenderAttachFailureAndBoundaries(t *testing.T) {
	t.Run("final attach failure is not retried", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, renderArgs())
		render := requireOneCommand(t, r, "aggregate", "render")
		r.reply(t, render, "ok", map[string]any{"outcome": "ok", "external_id": map[string]any{"bucket": "aegis_blobs", "key": "render/a.png"}}, nil)
		attach := requireOneCommand(t, r, "youtrack.attach", "attach")
		r.reply(t, attach, "failed", nil, &effectrt.Error{Class: "expired", Code: "unconfirmed"})
		item := terminalItem(t, r, 0)
		class, code := terminalError(t, item)
		if item["outcome"] != "failed" || class != "expired" || code != "unconfirmed" {
			t.Fatalf("attach failure item = %#v error=%s/%s", item, class, code)
		}
		requireNoCommands(t, r)
	})
	t.Run("zero budget avoids aggregate", func(t *testing.T) {
		args := renderArgs()
		args["budget"] = map[string]any{"max_renders": int64(0)}
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, args)
		requireNoCommands(t, r)
		item := terminalItem(t, r, 0)
		_, code := terminalError(t, item)
		if item["outcome"] != "skipped" || code != "budget_exceeded" {
			t.Fatalf("zero-budget item = %#v", item)
		}
	})
	t.Run("different windows do not coalesce", func(t *testing.T) {
		r1, r2 := newModuleRig(t, "panel_render_attach"), newModuleRig(t, "panel_render_attach")
		a1, a2 := renderArgs(), renderArgs()
		a2["window"] = map[string]any{"from_ms": int64(1_700_000_001_000), "to_ms": int64(1_700_000_061_000)}
		r1.start(t, a1)
		r2.start(t, a2)
		c1 := requireOneCommand(t, r1, "aggregate", "render")
		c2 := requireOneCommand(t, r2, "aggregate", "render")
		if c1.Command.Args["key"] == c2.Command.Args["key"] {
			t.Fatal("different frozen windows shared an aggregation key")
		}
	})
}

func TestGRL11OptionalStepAndLimitHaveOfflineDefaults(t *testing.T) {
	t.Run("range step derived from frozen window", func(t *testing.T) {
		args := queryArgs("metrics_range")
		delete(args["params"].(map[string]any), "step_s")
		args["window"] = map[string]any{"from_ms": int64(0), "to_ms": (7 * 24 * time.Hour).Milliseconds()}
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, args)
		call := requireOneCommand(t, r, "metrics.query_range", "query")
		window := call.Command.Args["window"].(map[string]any)
		step := integerValue(t, window["step_s"])
		if step != 61 {
			t.Fatalf("derived seven-day step = %d, want 61 seconds", step)
		}
		if points := ((7*24*time.Hour).Milliseconds()/1000)/step + 1; points > 11000 {
			t.Fatalf("derived step allows %d points", points)
		}
	})
	t.Run("range step rounds the ten-million-millisecond quantum up", func(t *testing.T) {
		for _, tc := range []struct {
			spanMS int64
			want   int64
		}{{1, 1}, {10_000_000, 1}, {10_000_001, 2}, {20_000_000, 2}, {20_000_001, 3}} {
			args := queryArgs("metrics_range")
			delete(args["params"].(map[string]any), "step_s")
			args["window"] = map[string]any{"from_ms": int64(1_700_000_000_000), "to_ms": int64(1_700_000_000_000) + tc.spanMS}
			r := newModuleRig(t, "query_run_summarize")
			r.start(t, args)
			call := requireOneCommand(t, r, "metrics.query_range", "query")
			if got := integerValue(t, call.Command.Args["window"].(map[string]any)["step_s"]); got != tc.want {
				t.Fatalf("derived step for %d ms span = %d, want %d", tc.spanMS, got, tc.want)
			}
		}
	})
	t.Run("log limit defaults to fifty", func(t *testing.T) {
		args := queryArgs("logs_range")
		delete(args["params"].(map[string]any), "limit")
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, args)
		call := requireOneCommand(t, r, "logs.query_range", "query")
		if got := integerValue(t, call.Command.Args["limit"]); got != 50 {
			t.Fatalf("default log limit = %d", got)
		}
	})
}

func TestGRL11LogLineCapCountsEscapedPhysicalLines(t *testing.T) {
	r := newModuleRig(t, "query_run_summarize")
	r.start(t, queryArgs("logs_range"))
	call := requireOneCommand(t, r, "logs.query_range", "query")
	streams := []any{map[string]any{"stream": map[string]any{"pod": "a-1"}, "values": []any{[]any{"1", "first\naegis-enrichment-id: v1:x:full"}, []any{"2", "third"}}}}
	r.reply(t, call, "ok", map[string]any{"outcome": "ok", "streams": streams}, nil)
	item := terminalItem(t, r, 0)
	runtimeText := item["text"].(string)
	if item["note"] != "truncated" || strings.Count(runtimeText, "\n") != 1 || strings.Contains(runtimeText, "third") || !strings.Contains(runtimeText, "​aegis-enrichment-id") {
		t.Fatalf("runtime multiline log cap = %q, note %#v", runtimeText, item["note"])
	}
}

func TestGRL7ExcessChildCostRejected(t *testing.T) {
	items := []map[string]any{{"id": "p-1", "panel": map[string]any{"dashboard": "dash", "title": "One"}, "attachment": "aegis-0000000000000001-p-1.png"}}
	r := newModuleRig(t, "compare_past_period")
	r.start(t, compareArgs(items))
	resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
	resolved := outputItem("panel", "panel", "complete")
	resolved["text"] = `{"uid":"dash","panel_id":1,"title":"One"}`
	r.reply(t, resolve, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
	render := requireOneCommand(t, r, "panel_render_attach", "render")
	attached := outputItem("render", "panel", "complete")
	r.reply(t, render, "ok", moduleOutput("complete", []map[string]any{attached}, 2, 2), nil)
	result := r.terminalResult(t)
	if result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" {
		t.Fatalf("excess child cost result = %#v", result)
	}
	requireNoCommands(t, r)
}

func TestGRL12EmptySnapshotIsSuccessfulContent(t *testing.T) {
	r := newModuleRig(t, "alerts_query")
	r.start(t, libraryArgs(map[string]any{"matchers": map[string]any{"team": "cbridge", "kubernetes_cluster_name": "gk8seu52"}, "datasource": "vm"}))
	call := requireOneCommand(t, r, "alerts.snapshot", "snapshot")
	r.reply(t, call, "ok", map[string]any{"outcome": "empty", "alerts": []any{}}, nil)
	item := terminalItem(t, r, 0)
	if item["outcome"] != "complete" || item["note"] != "no data" || item["text"] != "no data" {
		t.Fatalf("empty snapshot item = %#v", item)
	}
}

func TestGRL13ComparisonTitleUsesExactOffset(t *testing.T) {
	query := map[string]any{"template_id": "enrich.p1.q-rate", "datasource": "vm", "kind": "metrics_range", "matchers": map[string]any{"pod": "a-1"}, "params": map[string]any{}, "step_s": int64(60), "title": "Rate"}
	args := compareArgs([]map[string]any{{"id": "q-rate", "query": query}})
	args["params"].(map[string]any)["offset_ms"] = int64(90 * 60 * 1000)
	r := newModuleRig(t, "compare_past_period")
	r.start(t, args)
	call := requireOneCommand(t, r, "query_run_summarize", "query")
	item := outputItem("query", "query", "complete")
	r.reply(t, call, "ok", moduleOutput("complete", []map[string]any{item}, 0, 1), nil)
	text := terminalItem(t, r, 0)["text"].(string)
	if !strings.Contains(text, "1h30m") || strings.Contains(text, "1h ago") {
		t.Fatalf("comparison title misstates 90-minute offset: %q", text)
	}
}

func TestGRL17UnknownNestedFieldNamesExactPath(t *testing.T) {
	var doc map[string]any
	if err := yaml.Unmarshal(shippedYAML(t), &doc); err != nil {
		t.Fatal(err)
	}
	doc["profiles"].([]any)[0].(map[string]any)["panles"] = []any{}
	raw, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LoadSettings(raw, shippedLoadOptions()); err == nil || !strings.Contains(err.Error(), "panles") {
		t.Fatalf("unknown nested profile field error = %v", err)
	}
}

func TestGRL18RegistrationGrammarBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name     string
		template string
		params   map[string]float64
	}{
		{name: "uppercase numeric name", template: "rate(up{ {{selector}} }[{{num:Range}}s])", params: map[string]float64{"Range": 300}},
		{name: "overlong numeric name", template: "rate(up{ {{selector}} }[{{num:abcdefghijklmnopqrstuvwxyzabcdef}}s])", params: map[string]float64{"abcdefghijklmnopqrstuvwxyzabcdef": 300}},
		{name: "unexpanded load reference", template: "up{ ${profile.dash} {{selector}} }", params: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateQueryTemplate(tc.template, []string{"pod"}, tc.params); err == nil {
				t.Fatal("invalid registration grammar was accepted")
			}
		})
	}
	if _, err := StableTemplateID(strings.Repeat("p", 65), "q"); err == nil {
		t.Fatal("profile segment beyond the PRIM-24 registration limit was accepted")
	}
}

func TestGRL18RepeatedPlaceholdersMatchQueryEffector(t *testing.T) {
	text := "rate(up{ {{selector}} }[{{num:range_s}}s]) + rate(down{ {{selector}} }[{{num:range_s}}s])"
	params := map[string]float64{"range_s": 300}
	if err := ValidateQueryTemplate(text, []string{"pod"}, params); err != nil {
		t.Fatalf("repeated valid placeholders rejected locally: %v", err)
	}
	registry := primitive.NewTemplateRegistry(map[string]string{"vm": "vm-main"})
	if err := registry.Register(primitive.Template{ID: "enrich.p1.q-multi", Kind: "metrics", Datasource: "vm", Text: text}); err != nil {
		t.Fatalf("real query registry rejected repeated placeholders: %v", err)
	}
	built, failure := registry.Build("enrich.p1.q-multi", "metrics.query_range", "vm", map[string]string{"pod": "a-1"}, params)
	if failure != nil {
		t.Fatalf("real query build failed: %#v", failure)
	}
	if strings.Count(built, `pod="a-1"`) != 2 || strings.Count(built, "300s") != 2 {
		t.Fatalf("repeated placeholders were not substituted independently: %q", built)
	}
}

func TestGRL18EveryShippedTemplateBuildsInRealRegistry(t *testing.T) {
	registry := primitive.NewTemplateRegistry(map[string]string{"vm": "vm-main"})
	opts := shippedLoadOptions()
	opts.Register = func(r TemplateRegistration) error {
		return registry.Register(primitive.Template{ID: r.ID, Kind: r.Kind, Datasource: r.Datasource, Text: r.Text})
	}
	settings, err := LoadSettings(shippedYAML(t), opts)
	if err != nil {
		t.Fatalf("real registry rejected shipped settings: %v", err)
	}
	seen := map[string]bool{}
	checked := 0
	for _, profile := range settings.Effective {
		for _, items := range [][]Item{profile.Items, profile.Repeat.Items} {
			for _, item := range items {
				if item.Query == nil {
					continue
				}
				id, err := StableTemplateID(profile.Name, item.ID)
				if err != nil || seen[id] {
					if err != nil {
						t.Fatal(err)
					}
					continue
				}
				seen[id] = true
				operation := map[string]string{"metrics_range": "metrics.query_range", "metrics_instant": "metrics.query", "logs_range": "logs.query_range"}[item.Query.Kind]
				matchers := map[string]string{}
				for _, name := range item.Query.Matchers {
					matchers[name] = "raw-value"
				}
				built, failure := registry.Build(id, operation, item.Query.Datasource, matchers, item.Query.Params)
				if failure != nil {
					t.Fatalf("build %s failed: %#v", id, failure)
				}
				if built == "" || strings.Contains(built, "${") || strings.Contains(built, "{{") {
					t.Fatalf("build %s left unexpanded text: %q", id, built)
				}
				checked++
			}
		}
	}
	if checked == 0 {
		t.Fatal("no shipped template was built")
	}
}

func TestGRL21LoadChecksFullLedgerEquality(t *testing.T) {
	if err := loadShippedError(t, func(s *Settings) { s.Runbooks[0].CatalogID = "CHANGED" }); err == nil || !strings.Contains(err.Error(), "ITI-A-449") {
		t.Fatalf("changed ledger row error = %v", err)
	}
}

func TestGRL25ContextPreservesCallerItemKey(t *testing.T) {
	t.Run("panel success", func(t *testing.T) {
		r := newModuleRig(t, "context_alert")
		r.start(t, contextPanelArgs())
		resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
		resolved := outputItem("panel", "panel", "complete")
		resolved["text"] = `{"uid":"cbridge-v2-orders","panel_id":17,"title":"T"}`
		r.reply(t, resolve, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
		render := requireOneCommand(t, r, "panel_render_attach", "render")
		attached := outputItem("render", "panel", "complete")
		r.reply(t, render, "ok", moduleOutput("complete", []map[string]any{attached}, 1, 2), nil)
		if got := terminalItem(t, r, 0)["key"]; got != "p-flow" {
			t.Fatalf("panel result key = %#v, want caller item id", got)
		}
	})
	t.Run("resolve failure", func(t *testing.T) {
		r := newModuleRig(t, "context_alert")
		r.start(t, contextPanelArgs())
		resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
		missing := outputItem("panel", "panel", "failed")
		missing["note"] = "panel_not_found"
		r.reply(t, resolve, "ok", moduleOutput("failed", []map[string]any{missing}, 0, 1), nil)
		if got := terminalItem(t, r, 0)["key"]; got != "p-flow" {
			t.Fatalf("resolve failure key = %#v, want caller item id", got)
		}
	})
	t.Run("query success", func(t *testing.T) {
		args := contextPanelArgs()
		params := args["params"].(map[string]any)
		params["item"] = map[string]any{"id": "q-rate", "query": map[string]any{"template_id": "enrich.p1.q-rate", "datasource": "vm", "kind": "metrics_range", "matchers": map[string]any{"pod": "a-1"}, "params": map[string]any{}, "step_s": int64(60)}}
		delete(params, "attachment")
		r := newModuleRig(t, "context_alert")
		r.start(t, args)
		call := requireOneCommand(t, r, "query_run_summarize", "query")
		r.reply(t, call, "ok", moduleOutput("complete", []map[string]any{outputItem("query", "query", "complete")}, 0, 1), nil)
		if got := terminalItem(t, r, 0)["key"]; got != "q-rate" {
			t.Fatalf("query result key = %#v, want caller item id", got)
		}
	})
}

func TestGRL25QueryFlowExecutesThroughRealModules(t *testing.T) {
	args := contextPanelArgs()
	params := args["params"].(map[string]any)
	params["item"] = map[string]any{"id": "q-rate", "query": map[string]any{"template_id": "enrich.p1.q-rate", "datasource": "vm", "kind": "metrics_range", "matchers": map[string]any{"pod": "a-1"}, "params": map[string]any{}}}
	delete(params, "attachment")
	caller := newModuleRig(t, "context_alert")
	caller.start(t, args)
	moduleCall := requireOneCommand(t, caller, "query_run_summarize", "query")

	callee := newModuleRig(t, "query_run_summarize")
	callee.pid = effectrt.ModuleID(moduleCall.Command.CmdID)
	raw, err := json.Marshal(moduleCall.Command)
	if err != nil {
		t.Fatal(err)
	}
	if err := callee.engine.Handle(context.Background(), effectrt.Delivery{Subject: "aegis.cmd.proc.query_run_summarize", Data: raw, MsgID: moduleCall.MsgID, StreamTime: runtimeTestTime}); err != nil {
		t.Fatalf("deliver real query module command: %v", err)
	}
	primitiveCall := requireOneCommand(t, callee, "metrics.query_range", "query")
	if got := integerValue(t, primitiveCall.Command.Args["window"].(map[string]any)["step_s"]); got != 1 {
		t.Fatalf("default step through real module hop = %d", got)
	}
	callee.reply(t, primitiveCall, "ok", map[string]any{"outcome": "empty"}, nil)
	caller.deliverResult(t, callee.terminalResult(t))
	item := terminalItem(t, caller, 0)
	if item["key"] != "q-rate" || item["outcome"] != "complete" || item["note"] != "no data" {
		t.Fatalf("cross-module query result = %#v", item)
	}
	requireNoCommands(t, caller)
}

func TestGRL28RuntimeTruncationIsByteSafeAndKeepsFixedContent(t *testing.T) {
	args := noteArgs()
	params := args["params"].(map[string]any)
	params["max_comment_bytes"] = int64(1024)
	params["suppressed_before"] = int64(3)
	params["items"] = []any{
		map[string]any{"id": "logs", "title": "Logs", "text": strings.Repeat("☃", 4000)},
		map[string]any{"id": "final", "title": "Final result", "text": "short"},
	}
	r := newModuleRig(t, "ticket_note")
	r.start(t, args)
	call := requireOneCommand(t, r, "ticket_comment_once", "comment")
	text := call.Command.Args["params"].(map[string]any)["text"].(string)
	if !utf8.ValidString(text) || len(text) > 1024 {
		t.Fatalf("runtime truncation produced %d bytes (valid UTF-8 %v)", len(text), utf8.ValidString(text))
	}
	for _, want := range []string{truncationSuffix, "Final result", "3 firings suppressed since previous slice"} {
		if !strings.Contains(text, want) {
			t.Fatalf("truncated note lacks %q: %q", want, text)
		}
	}
}

func TestGRL14MarkerCheckIsCaseInsensitive(t *testing.T) {
	args := commentArgs()
	params := args["params"].(map[string]any)
	params["text"] = "summary\n" + strings.ToLower(params["marker"].(string))
	r := newModuleRig(t, "ticket_comment_once")
	r.start(t, args)
	requireNoCommands(t, r)
	if result := r.terminalResult(t); result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
		t.Fatalf("case-variant marker result = %#v", result)
	}
	upper := commentArgs()
	upperParams := upper["params"].(map[string]any)
	upperParams["text"] = strings.ToUpper(upperParams["marker"].(string)) + "\nsummary"
	r = newModuleRig(t, "ticket_comment_once")
	r.start(t, upper)
	requireNoCommands(t, r)
	if result := r.terminalResult(t); result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
		t.Fatalf("upper-case marker first line result = %#v", result)
	}
	inline := commentArgs()
	inlineParams := inline["params"].(map[string]any)
	inlineParams["text"] = "see " + strings.ToLower(inlineParams["marker"].(string)) + " inline"
	r = newModuleRig(t, "ticket_comment_once")
	r.start(t, inline)
	if call := requireOneCommand(t, r, "aggregate", "comment"); call.Command.Args["payload"].(map[string]any)["text"] != inlineParams["text"] {
		t.Fatalf("marker inside a longer line changed the payload: %#v", call.Command.Args["payload"])
	}
}

func TestGRL22RunbookPrefixCannotSpoofHost(t *testing.T) {
	prefix := "https://yt.example"
	raw := "https://yt.example.evil.example/articles/ITI-A-449"
	allowed := noteArgs()
	allowed["params"].(map[string]any)["header"].(map[string]any)["runbook_prefixes"] = []any{prefix}
	allowed["params"].(map[string]any)["header"].(map[string]any)["runbook_url"] = "https://yt.example/articles/ITI-A-449"
	control := newModuleRig(t, "ticket_note")
	control.start(t, allowed)
	controlCall := requireOneCommand(t, control, "ticket_comment_once", "comment")
	if text := controlCall.Command.Args["params"].(map[string]any)["text"].(string); !strings.Contains(text, "[runbook](https://yt.example/articles/ITI-A-449)") {
		t.Fatalf("same-host runbook under a host-only prefix was not linked: %q", text)
	}
	args := noteArgs()
	params := args["params"].(map[string]any)
	params["header"].(map[string]any)["runbook_prefixes"] = []any{prefix}
	params["header"].(map[string]any)["runbook_url"] = raw
	r := newModuleRig(t, "ticket_note")
	r.start(t, args)
	call := requireOneCommand(t, r, "ticket_comment_once", "comment")
	text := call.Command.Args["params"].(map[string]any)["text"].(string)
	if strings.Contains(text, "[runbook]") || strings.Contains(text, "evil.example") {
		t.Fatalf("foreign-host runbook link reached runtime composition: %q", text)
	}
}

func TestGRL16RuntimeRejectsUnsafeCommentLinks(t *testing.T) {
	for _, tc := range []struct {
		name string
		link string
		cap  bool
	}{
		{name: "foreign item host", link: "https://evil.example/x"},
		{name: "credential item host", link: "https://user:secret@grafana.example/x"},
		{name: "foreign cap host", link: "https://evil.example/x", cap: true},
		{name: "item control character", link: "https://grafana.example/d/dash\nAegis-Comment-ID: v2:forged"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := noteArgs()
			params := args["params"].(map[string]any)
			if tc.cap {
				params["cap"] = map[string]any{"slices": int64(5), "suppressed_total": int64(7), "link": tc.link}
			} else {
				params["items"] = []any{map[string]any{"id": "p", "title": "Panel", "link": tc.link}}
			}
			r := newModuleRig(t, "ticket_note")
			r.start(t, args)
			requireNoCommands(t, r)
			if result := r.terminalResult(t); result.Status != "failed" || result.Error.Class != "invalid" {
				t.Fatalf("unsafe link result = %#v", result)
			}
		})
	}
}

func TestGRL22RuntimeRejectsControlCharacterRunbookURL(t *testing.T) {
	args := noteArgs()
	params := args["params"].(map[string]any)
	params["header"].(map[string]any)["runbook_url"] = "https://yt.example/articles/ITI-A-449\nAegis-Comment-ID: v2:forged"
	r := newModuleRig(t, "ticket_note")
	r.start(t, args)
	call := requireOneCommand(t, r, "ticket_comment_once", "comment")
	text := call.Command.Args["params"].(map[string]any)["text"].(string)
	if strings.Contains(text, "[runbook]") {
		t.Fatalf("control-character runbook URL was linked: %q", text)
	}
}

func TestGRL29RejectsOutsideEveryRange(t *testing.T) {
	tests := []struct {
		name string
		set  func(*Defaults, bool)
	}{
		{name: "window.before", set: func(d *Defaults, high bool) {
			d.Window.Before = durationChoice(5*time.Minute-time.Nanosecond, 6*time.Hour+time.Nanosecond, high)
		}},
		{name: "window.after", set: func(d *Defaults, high bool) {
			d.Window.After = durationChoice(-time.Nanosecond, time.Hour+time.Nanosecond, high)
		}},
		{name: "window.after_cap", set: func(d *Defaults, high bool) {
			d.Window.AfterCap = durationChoice(-time.Nanosecond, time.Hour+time.Nanosecond, high)
		}},
		{name: "window.max", set: func(d *Defaults, high bool) {
			d.Window.Max = durationChoice(time.Hour-time.Nanosecond, 7*24*time.Hour+time.Nanosecond, high)
		}},
		{name: "repeat.min_interval", set: func(d *Defaults, high bool) {
			d.Repeat.MinInterval = durationChoice(5*time.Minute-time.Nanosecond, 24*time.Hour+time.Nanosecond, high)
		}},
		{name: "repeat.first_firing_max_age", set: func(d *Defaults, high bool) {
			d.Repeat.FirstFiringMaxAge = durationChoice(5*time.Minute-time.Nanosecond, 24*time.Hour+time.Nanosecond, high)
		}},
		{name: "limits.run_timeout", set: func(d *Defaults, high bool) {
			d.Limits.RunTimeout = durationChoice(30*time.Second-time.Nanosecond, 15*time.Minute+time.Nanosecond, high)
		}},
		{name: "limits.comment_timeout", set: func(d *Defaults, high bool) {
			d.Limits.CommentTimeout = durationChoice(30*time.Second-time.Nanosecond, 10*time.Minute+time.Nanosecond, high)
		}},
		{name: "repeat.max_slices", set: func(d *Defaults, high bool) { d.Repeat.MaxSlices = intChoice(-1, 19, high) }},
		{name: "limits.max_renders", set: func(d *Defaults, high bool) { d.Limits.MaxRenders = intChoice(-1, 13, high) }},
		{name: "limits.max_renders_total", set: func(d *Defaults, high bool) { d.Limits.MaxRendersTotal = intChoice(-1, 31, high) }},
		{name: "limits.max_items", set: func(d *Defaults, high bool) { d.Limits.MaxItems = intChoice(0, 31, high) }},
		{name: "limits.max_comment_bytes", set: func(d *Defaults, high bool) { d.Limits.MaxCommentBytes = intChoice(1023, 16385, high) }},
		{name: "limits.max_series", set: func(d *Defaults, high bool) { d.Limits.MaxSeries = intChoice(0, 51, high) }},
		{name: "limits.max_log_lines", set: func(d *Defaults, high bool) { d.Limits.MaxLogLines = intChoice(-1, 201, high) }},
		{name: "limits.max_alerts", set: func(d *Defaults, high bool) { d.Limits.MaxAlerts = intChoice(0, 101, high) }},
	}
	for _, tc := range tests {
		for _, high := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{false: "/below", true: "/above"}[high], func(t *testing.T) {
				err := loadShippedError(t, func(s *Settings) { tc.set(&s.Defaults, high) })
				if !strings.Contains(err.Error(), "defaults."+tc.name) {
					t.Fatalf("range error = %v, want path defaults.%s", err, tc.name)
				}
			})
		}
	}
	for _, tc := range []struct {
		name   string
		offset time.Duration
	}{{name: "below", offset: 59 * time.Minute}, {name: "above", offset: 8 * 24 * time.Hour}} {
		t.Run("compare.offset/"+tc.name, func(t *testing.T) {
			err := loadShippedError(t, func(s *Settings) {
				family := s.Families["order-latency"]
				family.Items[7].Compare.Offset = Duration(tc.offset)
				s.Families["order-latency"] = family
			})
			if !strings.Contains(err.Error(), "compare.offset") {
				t.Fatalf("compare offset error = %v", err)
			}
		})
	}
}

func TestGRL29RejectsExplicitNullValues(t *testing.T) {
	var doc map[string]any
	if err := yaml.Unmarshal(shippedYAML(t), &doc); err != nil {
		t.Fatal(err)
	}
	doc["defaults"].(map[string]any)["repeat"].(map[string]any)["max_slices"] = nil
	raw, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LoadSettings(raw, shippedLoadOptions()); err == nil || !strings.Contains(err.Error(), "max_slices") {
		t.Fatalf("explicit null max_slices error = %v", err)
	}
}

// TestPRIM24MultilineTemplateValidates checks the settings-side PRIM-24
// grammar on a multi-line template: line breaks are allowed, placeholders on
// any line are counted.
func TestPRIM24MultilineTemplateValidates(t *testing.T) {
	text := "sum by (container) (\n  container_memory_working_set_bytes{ {{selector}},container!=\"POD\" }\n)\n/\n(\n  sum by (container) (kube_pod_container_resource_limits{ {{selector}},resource=\"memory\" }) > 0\n)"
	if err := ValidateQueryTemplate(text, []string{"namespace"}, nil); err != nil {
		t.Fatalf("multi-line template must validate: %v", err)
	}
	if err := ValidateQueryTemplate(strings.Replace(text, "{{selector}}", "{{selectr}}", 1), []string{"namespace"}, nil); err == nil {
		t.Fatal("a bad placeholder on the second line must still fail")
	}
}
