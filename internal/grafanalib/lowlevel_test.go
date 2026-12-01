package grafanalib

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

func renderArgs() map[string]any {
	return libraryArgs(map[string]any{
		"ticket": "OPS-12", "uid": "example-v2-orders", "panel_id": int64(17),
		"vars": map[string]any{"namespace": "prod"}, "size": "l",
		"attachment": "aegis-0123456789abcdef-p-flow.png",
	})
}

func resolveArgs() map[string]any {
	return libraryArgs(map[string]any{"dashboard": "example-v2-orders", "title": "T"})
}

func queryArgs(kind string) map[string]any {
	params := map[string]any{
		"template_id": "enrich.p1.q-rate", "datasource": "vm", "kind": kind,
		"matchers": map[string]any{"pod": "a-1"}, "params": map[string]any{"range_s": 300},
	}
	if kind == "metrics_range" {
		params["step_s"] = int64(60)
	}
	if kind == "logs_range" {
		params["limit"] = int64(2)
	}
	return libraryArgs(params)
}

func commentArgs() map[string]any {
	args := libraryArgs(map[string]any{"ticket": "OPS-12", "text": "header\nsummary", "marker": "Aegis-Enrichment-ID: v1:0123456789abcdef:full"})
	args["budget"] = map[string]any{"max_renders": int64(0)}
	return args
}

func TestGRL2CallsGoThroughBus(t *testing.T) {
	t.Run("render call", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, renderArgs())
		call := requireOneCommand(t, r, "aggregate", "render")
		if call.Subject != "aegis.cmd.proc.aggregate" {
			t.Fatalf("render call subject = %s", call.Subject)
		}
		record := r.record(t)
		if record.State != "running" || record.Slots["render"].Status != "armed" {
			t.Fatalf("module did not wait asynchronously: %#v", record)
		}
		requireNoCommands(t, r)
	})
}

func TestGRL3PureModuleLogic(t *testing.T) {
	t.Run("replayed result", func(t *testing.T) {
		r1, r2 := newModuleRig(t, "panel_resolve"), newModuleRig(t, "panel_resolve")
		args := resolveArgs()
		r1.start(t, args)
		r2.start(t, args)
		c1 := requireOneCommand(t, r1, "grafana.dashboard", "dashboard")
		c2 := requireOneCommand(t, r2, "grafana.dashboard", "dashboard")
		if !reflect.DeepEqual(c1.Command, c2.Command) {
			t.Fatal("identical start transitions produced different commands")
		}
		output := map[string]any{"outcome": "ok", "uid": "example-v2-orders", "panels": []any{map[string]any{"id": 17, "title": "T"}}}
		r1.reply(t, c1, "ok", output, nil)
		r2.reply(t, c2, "ok", output, nil)
		a, err1 := json.Marshal(r1.record(t))
		b, err2 := json.Marshal(r2.record(t))
		if err1 != nil || err2 != nil || string(a) != string(b) {
			t.Fatalf("replayed result differed:\n%s\n%s\nerrors %v %v", a, b, err1, err2)
		}
	})
}

func TestGRL4LibraryArgsAndOutput(t *testing.T) {
	t.Run("missing budget fails invalid with no call", func(t *testing.T) {
		args := resolveArgs()
		delete(args, "budget")
		r := newModuleRig(t, "context_alert")
		r.start(t, args)
		requireNoCommands(t, r)
		result := r.terminalResult(t)
		if result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" {
			t.Fatalf("terminal result = %#v", result)
		}
	})
	t.Run("required fields and types", func(t *testing.T) {
		for _, field := range []string{"params", "plan_key", "window", "budget"} {
			t.Run("missing "+field, func(t *testing.T) {
				args := resolveArgs()
				delete(args, field)
				r := newModuleRig(t, "context_alert")
				r.start(t, args)
				requireNoCommands(t, r)
				if result := r.terminalResult(t); result.Status != "failed" || result.Error.Class != "invalid" {
					t.Fatalf("result = %#v", result)
				}
			})
		}
		for _, tc := range []struct {
			name string
			edit func(map[string]any)
		}{
			{"empty plan", func(a map[string]any) { a["plan_key"] = "" }},
			{"inverted window", func(a map[string]any) { a["window"] = map[string]any{"from_ms": 2, "to_ms": 1} }},
			{"negative budget", func(a map[string]any) { a["budget"] = map[string]any{"max_renders": -1} }},
			{"envelope member", func(a map[string]any) { a["cmd_id"] = "forbidden" }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				args := resolveArgs()
				tc.edit(args)
				r := newModuleRig(t, "context_alert")
				r.start(t, args)
				requireNoCommands(t, r)
				if result := r.terminalResult(t); result.Status != "failed" || result.Error.Class != "invalid" {
					t.Fatalf("result = %#v", result)
				}
			})
		}
	})
	t.Run("output contract on the shipped procedures", a3u2OutputContractOnShippedProcedures)
}

func TestGRL5ErrorClassesAndItemCodes(t *testing.T) {
	t.Run("unauthorized dashboard", func(t *testing.T) {
		r := newModuleRig(t, "panel_resolve")
		r.start(t, resolveArgs())
		call := requireOneCommand(t, r, "grafana.dashboard", "dashboard")
		r.reply(t, call, "failed", nil, &effectrt.Error{Class: "unauthorized", Code: "http_403"})
		item := terminalItem(t, r, 0)
		if item["outcome"] != "failed" {
			t.Fatalf("item = %#v", item)
		}
		class, code := terminalError(t, item)
		if class != "unauthorized" || code != "http_403" {
			t.Fatalf("error = %s/%s", class, code)
		}
		requireNoCommands(t, r)
	})
}

func TestGRL6NamesAndMarkersComeFromCaller(t *testing.T) {
	t.Run("name passed through", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, renderArgs())
		render := requireOneCommand(t, r, "aggregate", "render")
		blob := map[string]any{"bucket": "aegis_blobs", "key": "render/abc.png", "sha256": "abc", "content_type": "image/png"}
		r.reply(t, render, "ok", map[string]any{"outcome": "ok", "external_id": blob}, nil)
		attach := requireOneCommand(t, r, "youtrack.attach", "attach")
		if got := attach.Command.Args["name"]; got != "aegis-0123456789abcdef-p-flow.png" {
			t.Fatalf("attachment name = %#v", got)
		}
		r.reply(t, attach, "ok", map[string]any{"outcome": "ok", "attachment_id": "a-1", "name": "aegis-0123456789abcdef-p-flow.png", "reused": true}, nil)
		if item := terminalItem(t, r, 0); item["outcome"] != "complete" {
			t.Fatalf("existing attachment was not complete: %#v", item)
		}
		requireNoCommands(t, r)
	})
}

func TestGRL8PanelResolve(t *testing.T) {
	t.Run("panel renamed", func(t *testing.T) {
		r := newModuleRig(t, "panel_resolve")
		r.start(t, resolveArgs())
		call := requireOneCommand(t, r, "grafana.dashboard", "dashboard")
		r.reply(t, call, "ok", map[string]any{"outcome": "ok", "uid": "example-v2-orders", "panels": []any{map[string]any{"id": 18, "title": "Renamed"}}}, nil)
		item := terminalItem(t, r, 0)
		if item["outcome"] != "failed" || item["note"] != "panel_not_found" {
			t.Fatalf("item = %#v", item)
		}
		if _, exists := item["error"]; exists {
			t.Fatalf("missing panel became an error code: %#v", item)
		}
		requireNoCommands(t, r)
	})
	// F-974: a dashboard that is absent (grafana.dashboard outcome not_found,
	// PRIM-8) is noted dashboard_not_found, not panel_not_found; outcome
	// failed and no error, as for a missing panel.
	t.Run("dashboard not found", func(t *testing.T) {
		r := newModuleRig(t, "panel_resolve")
		r.start(t, resolveArgs())
		call := requireOneCommand(t, r, "grafana.dashboard", "dashboard")
		r.reply(t, call, "ok", map[string]any{"outcome": "not_found"}, nil)
		item := terminalItem(t, r, 0)
		if item["outcome"] != "failed" || item["note"] != "dashboard_not_found" {
			t.Fatalf("item = %#v", item)
		}
		if _, exists := item["error"]; exists {
			t.Fatalf("missing dashboard became an error code: %#v", item)
		}
		requireNoCommands(t, r)
	})
	t.Run("collapsed row and exact title", func(t *testing.T) {
		r := newModuleRig(t, "panel_resolve")
		r.start(t, resolveArgs())
		call := requireOneCommand(t, r, "grafana.dashboard", "dashboard")
		panels := []any{
			map[string]any{"id": 1, "title": "T suffix"},
			map[string]any{"id": 2, "title": "row", "type": "row", "panels": []any{map[string]any{"id": 17, "title": "T"}}},
		}
		r.reply(t, call, "ok", map[string]any{"outcome": "ok", "uid": "example-v2-orders", "panels": panels}, nil)
		item := terminalItem(t, r, 0)
		if item["outcome"] != "complete" || !strings.Contains(item["text"].(string), `"panel_id":17`) {
			t.Fatalf("collapsed-row panel not resolved exactly: %#v", item)
		}
	})
}

func TestGRL9PanelRenderAttach(t *testing.T) {
	t.Run("renderer unavailable", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, renderArgs())
		call := requireOneCommand(t, r, "aggregate", "render")
		if call.Command.Args["family"] != "render_coalesce" || call.Command.Key != call.Command.Args["key"] {
			t.Fatalf("aggregate identity = key %q args %#v", call.Command.Key, call.Command.Args)
		}
		sink := call.Command.Args["sink_args"].(map[string]any)
		if sink["uid"] != "example-v2-orders" || integerValue(t, sink["panel_id"]) != 17 || sink["size"] != "l" {
			t.Fatalf("sink args = %#v", sink)
		}
		r.reply(t, call, "failed", nil, &effectrt.Error{Class: "precondition", Code: "renderer_unavailable"})
		item := terminalItem(t, r, 0)
		class, code := terminalError(t, item)
		if class != "precondition" || code != "renderer_unavailable" {
			t.Fatalf("error = %s/%s", class, code)
		}
		requireNoCommands(t, r)
	})
	t.Run("two plans share render key but keep item identities", func(t *testing.T) {
		r1, r2 := newModuleRig(t, "panel_render_attach"), newModuleRig(t, "panel_render_attach")
		a1, a2 := renderArgs(), renderArgs()
		a2["params"].(map[string]any)["ticket"] = "OPS-13"
		a2["params"].(map[string]any)["attachment"] = "aegis-fedcba0987654321-p-flow.png"
		a2["plan_key"] = "other:full"
		r1.start(t, a1)
		r2.start(t, a2)
		c1 := requireOneCommand(t, r1, "aggregate", "render")
		c2 := requireOneCommand(t, r2, "aggregate", "render")
		if c1.Command.Args["key"] != c2.Command.Args["key"] {
			t.Fatalf("identical sink did not coalesce: %v vs %v", c1.Command.Args["key"], c2.Command.Args["key"])
		}
		if c1.Command.Args["item_key"] == c2.Command.Args["item_key"] {
			t.Fatal("different plans shared their attachment item identity")
		}
	})
	t.Run("two plans real aggregate coalescing", testGRL9RealAggregateCoalescing)
}

func TestGRL11QueryRunSummarize(t *testing.T) {
	t.Run("placeholder sets passed through with no query text", func(t *testing.T) {
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, queryArgs("metrics_range"))
		call := requireOneCommand(t, r, "metrics.query_range", "query")
		args := call.Command.Args
		if args["template_id"] != "enrich.p1.q-rate" || args["datasource"] != "vm" {
			t.Fatalf("query args = %#v", args)
		}
		if _, exists := args["kind"]; exists {
			t.Fatal("kind was sent to primitive")
		}
		for _, forbidden := range []string{"query", "template", "text"} {
			if _, exists := args[forbidden]; exists {
				t.Fatalf("raw query field %s reached primitive", forbidden)
			}
		}
		matchers := args["matchers"].(map[string]any)
		if matchers["pod"] != "a-1" || integerValue(t, args["params"].(map[string]any)["range_s"]) != 300 {
			t.Fatalf("matchers/params = %#v / %#v", matchers, args["params"])
		}
		window := args["window"].(map[string]any)
		if integerValue(t, window["start_ms"]) != 1_700_000_000_000 || integerValue(t, window["end_ms"]) != 1_700_000_060_000 || integerValue(t, window["step_s"]) != 60 {
			t.Fatalf("window = %#v", window)
		}
	})
	t.Run("no data", func(t *testing.T) {
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, queryArgs("metrics_range"))
		call := requireOneCommand(t, r, "metrics.query_range", "query")
		r.reply(t, call, "ok", map[string]any{"outcome": "empty"}, nil)
		item := terminalItem(t, r, 0)
		if item["outcome"] != "complete" || item["note"] != "no data" || !strings.Contains(item["text"].(string), "no data") {
			t.Fatalf("item = %#v", item)
		}
	})
	t.Run("kind routes and optional fields", func(t *testing.T) {
		for _, tc := range []struct{ kind, target string }{{"metrics_instant", "metrics.query"}, {"logs_range", "logs.query_range"}} {
			t.Run(tc.kind, func(t *testing.T) {
				r := newModuleRig(t, "query_run_summarize")
				r.start(t, queryArgs(tc.kind))
				call := requireOneCommand(t, r, tc.target, "query")
				if _, exists := call.Command.Args["kind"]; exists {
					t.Fatal("kind leaked into primitive args")
				}
				if tc.kind == "metrics_instant" && integerValue(t, call.Command.Args["window"].(map[string]any)["time_ms"]) != 1_700_000_060_000 {
					t.Fatalf("instant window = %#v", call.Command.Args["window"])
				}
				if tc.kind == "logs_range" && integerValue(t, call.Command.Args["limit"]) != 2 {
					t.Fatalf("log limit = %#v", call.Command.Args["limit"])
				}
			})
		}
	})
	t.Run("primitive series are bounded and summarized", func(t *testing.T) {
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, queryArgs("metrics_range"))
		call := requireOneCommand(t, r, "metrics.query_range", "query")
		series := []any{}
		for i := 0; i < 12; i++ {
			series = append(series, map[string]any{"metric": map[string]any{"__name__": "*metric*", "pod": "p-" + string(rune('a'+i))}, "values": []any{[]any{1, "1.5"}, []any{2, "2.5"}}})
		}
		r.reply(t, call, "ok", map[string]any{"outcome": "ok", "series": series}, nil)
		item := terminalItem(t, r, 0)
		text := item["text"].(string)
		if strings.Count(text, "\n") != 9 || item["note"] != "truncated" || !strings.Contains(text, "first=1.5 last=2.5 points=2") || !strings.Contains(text, `\*metric\*`) {
			t.Fatalf("series summary = %q, note=%#v", text, item["note"])
		}
		if strings.Contains(text, "p-k") || strings.Contains(text, "p-l") {
			t.Fatalf("series beyond cap included: %s", text)
		}
	})
	t.Run("instant value and global log line cap with escaping", func(t *testing.T) {
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, queryArgs("metrics_instant"))
		call := requireOneCommand(t, r, "metrics.query", "query")
		r.reply(t, call, "ok", map[string]any{"outcome": "ok", "series": []any{map[string]any{"metric": map[string]any{"pod": "a-1"}, "value": []any{1, "7"}}}}, nil)
		if text := terminalItem(t, r, 0)["text"]; !strings.Contains(text.(string), "first=7 last=7 points=1") {
			t.Fatalf("instant summary = %q", text)
		}
		logs := newModuleRig(t, "query_run_summarize")
		logs.start(t, queryArgs("logs_range"))
		logCall := requireOneCommand(t, logs, "logs.query_range", "query")
		streams := []any{
			map[string]any{"stream": map[string]any{"pod": "a-1"}, "values": []any{[]any{"1", "one"}, []any{"2", "aegis-enrichment-id: v1:abc:full"}}},
			map[string]any{"stream": map[string]any{"pod": "a-2"}, "values": []any{[]any{"3", "three"}}},
		}
		logs.reply(t, logCall, "ok", map[string]any{"outcome": "ok", "streams": streams}, nil)
		item := terminalItem(t, logs, 0)
		text := item["text"].(string)
		if strings.Count(text, "\n") != 1 || strings.Contains(text, "three") || item["note"] != "truncated" {
			t.Fatalf("log summary = %q, note=%#v", text, item["note"])
		}
		if !strings.Contains(text, "one\n​aegis-enrichment-id:") {
			t.Fatalf("marker-like log was not neutralized: %q", text)
		}
	})
	t.Run("configured max_series caps the series (F-579)", func(t *testing.T) {
		args := queryArgs("metrics_range")
		args["params"].(map[string]any)["max_series"] = int64(3)
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, args)
		call := requireOneCommand(t, r, "metrics.query_range", "query")
		if _, exists := call.Command.Args["max_series"]; exists {
			t.Fatalf("max_series reached the primitive: %#v", call.Command.Args)
		}
		series := []any{}
		for i := 0; i < 5; i++ {
			series = append(series, map[string]any{"metric": map[string]any{"pod": "p-" + string(rune('a'+i))}, "values": []any{[]any{1, "1"}}})
		}
		r.reply(t, call, "ok", map[string]any{"outcome": "ok", "series": series}, nil)
		item := terminalItem(t, r, 0)
		text := item["text"].(string)
		if strings.Count(text, "\n") != 2 || item["note"] != "truncated" || !strings.Contains(text, "p-c") || strings.Contains(text, "p-d") {
			t.Fatalf("series summary = %q, note=%#v", text, item["note"])
		}
		exact := queryArgs("metrics_range")
		exact["params"].(map[string]any)["max_series"] = int64(5)
		r = newModuleRig(t, "query_run_summarize")
		r.start(t, exact)
		call = requireOneCommand(t, r, "metrics.query_range", "query")
		r.reply(t, call, "ok", map[string]any{"outcome": "ok", "series": series}, nil)
		if item := terminalItem(t, r, 0); strings.Count(item["text"].(string), "\n") != 4 || item["note"] != "" {
			t.Fatalf("series at the cap = %q, note=%#v", item["text"], item["note"])
		}
	})
	t.Run("log line cap 0 lists no line and notes truncated (F-579)", func(t *testing.T) {
		streams := []any{map[string]any{"stream": map[string]any{"pod": "a-1"}, "values": []any{[]any{"1", "one"}, []any{"2", "two"}}}}
		args := queryArgs("logs_range")
		args["params"].(map[string]any)["limit"] = int64(0)
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, args)
		call := requireOneCommand(t, r, "logs.query_range", "query")
		if integerValue(t, call.Command.Args["limit"]) != 0 {
			t.Fatalf("log limit = %#v", call.Command.Args["limit"])
		}
		r.reply(t, call, "ok", map[string]any{"outcome": "ok", "streams": streams}, nil)
		item := terminalItem(t, r, 0)
		if item["outcome"] != "complete" || item["text"] != "" || item["note"] != "truncated" {
			t.Fatalf("cap 0 with lines: item = %#v", item)
		}
		empty := newModuleRig(t, "query_run_summarize")
		empty.start(t, args)
		emptyCall := requireOneCommand(t, empty, "logs.query_range", "query")
		empty.reply(t, emptyCall, "ok", map[string]any{"outcome": "ok", "streams": []any{}}, nil)
		if item := terminalItem(t, empty, 0); item["outcome"] != "complete" || item["text"] != "no data" || item["note"] != "no data" {
			t.Fatalf("cap 0 without lines: item = %#v", item)
		}
	})
	t.Run("max_series outside 1..50 is invalid args (F-579)", func(t *testing.T) {
		for _, bad := range []any{int64(0), int64(51), 2.5, "3"} {
			args := queryArgs("metrics_range")
			args["params"].(map[string]any)["max_series"] = bad
			r := newModuleRig(t, "query_run_summarize")
			r.start(t, args)
			requireNoCommands(t, r)
			if result := r.terminalResult(t); result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
				t.Fatalf("max_series %#v: result = %#v", bad, result)
			}
		}
		for _, good := range []int64{1, 50} {
			args := queryArgs("metrics_range")
			args["params"].(map[string]any)["max_series"] = good
			r := newModuleRig(t, "query_run_summarize")
			r.start(t, args)
			requireOneCommand(t, r, "metrics.query_range", "query")
		}
	})
}

func TestGRL12SnapshotActiveAlertsAndAlertsQuery(t *testing.T) {
	t.Run("related alerts", func(t *testing.T) {
		r := newModuleRig(t, "alerts_query")
		r.start(t, libraryArgs(map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary", "category": "router"}, "datasource": "vm"}))
		call := requireOneCommand(t, r, "alerts.snapshot", "snapshot")
		if integerValue(t, call.Command.Args["window"].(map[string]any)["time_ms"]) != 1_700_000_060_000 {
			t.Fatalf("snapshot instant = %#v", call.Command.Args["window"])
		}
		alerts := []any{
			map[string]any{"alertname": "WarningAlert", "labels": map[string]any{"severity": "warning", "team": "example", "pod": "p-2"}},
			map[string]any{"alertname": "CriticalAlert", "labels": map[string]any{"severity": "critical", "team": "example", "pod": "p-1"}},
			map[string]any{"alertname": "OtherAlert", "labels": map[string]any{"severity": "info", "team": "example", "pod": "p-3"}},
		}
		r.reply(t, call, "ok", map[string]any{"outcome": "ok", "alerts": alerts}, nil)
		item := terminalItem(t, r, 0)
		text := item["text"].(string)
		for _, name := range []string{"CriticalAlert", "WarningAlert", "OtherAlert", "critical", "warning", "other", "pod=p-1"} {
			if !strings.Contains(text, name) {
				t.Fatalf("snapshot text lacks %q: %s", name, text)
			}
		}
		if !(strings.Index(text, "CriticalAlert") < strings.Index(text, "WarningAlert") && strings.Index(text, "WarningAlert") < strings.Index(text, "OtherAlert")) {
			t.Fatalf("severity order wrong: %s", text)
		}
	})
	t.Run("required team and cluster matchers and custom filters", a3u2SnapshotMatcherRules)
	t.Run("configured max_alerts caps the snapshot (F-579)", func(t *testing.T) {
		params := map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm", "max_alerts": int64(2)}
		r := newModuleRig(t, "alerts_query")
		r.start(t, libraryArgs(params))
		call := requireOneCommand(t, r, "alerts.snapshot", "snapshot")
		if _, exists := call.Command.Args["max_alerts"]; exists {
			t.Fatalf("max_alerts reached the primitive: %#v", call.Command.Args)
		}
		alerts := []any{
			map[string]any{"alertname": "W1", "labels": map[string]any{"severity": "warning"}},
			map[string]any{"alertname": "C1", "labels": map[string]any{"severity": "critical"}},
			map[string]any{"alertname": "C2", "labels": map[string]any{"severity": "critical"}},
		}
		r.reply(t, call, "ok", map[string]any{"outcome": "ok", "alerts": alerts}, nil)
		item := terminalItem(t, r, 0)
		text := item["text"].(string)
		if item["note"] != "truncated" || strings.Count(text, "\n") != 1 || !strings.HasPrefix(text, "C1 [critical]") || !strings.Contains(text, "C2 [critical]") || strings.Contains(text, "W1") {
			t.Fatalf("capped snapshot = %q, note=%#v", text, item["note"])
		}
	})
	t.Run("max_alerts outside 1..100 is invalid args (F-579)", func(t *testing.T) {
		for _, bad := range []any{int64(0), int64(101), 1.5, "2"} {
			params := map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm", "max_alerts": bad}
			r := newModuleRig(t, "alerts_query")
			r.start(t, libraryArgs(params))
			requireNoCommands(t, r)
			if result := r.terminalResult(t); result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
				t.Fatalf("max_alerts %#v: result = %#v", bad, result)
			}
		}
		for _, good := range []int64{1, 100} {
			params := map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm", "max_alerts": good}
			r := newModuleRig(t, "alerts_query")
			r.start(t, libraryArgs(params))
			requireOneCommand(t, r, "alerts.snapshot", "snapshot")
		}
	})
	t.Run("cap preserves severity order within primitive groups", a3u2SnapshotCapKeepsGroupOrder)
	t.Run("empty snapshot and exact alert line format", a3u2SnapshotLineFormat)
}

func TestGRL14TicketCommentOnce(t *testing.T) {
	t.Run("existing or delivered comment is complete once", func(t *testing.T) {
		r := newModuleRig(t, "ticket_comment_once")
		r.start(t, commentArgs())
		call := requireOneCommand(t, r, "aggregate", "comment")
		if call.Command.Args["family"] != "yt_slices" || call.Command.Key != "yt_slices:OPS-12" || call.Command.Args["key"] != call.Command.Key {
			t.Fatalf("aggregate args = %#v, envelope key = %s", call.Command.Args, call.Command.Key)
		}
		payload := call.Command.Args["payload"].(map[string]any)
		if payload["text"] != "header\nsummary" || payload["marker"] != "Aegis-Enrichment-ID: v1:0123456789abcdef:full" {
			t.Fatalf("payload changed: %#v", payload)
		}
		if call.Command.Args["item_key"] != "slice:OPS-12:6db294f73abe80f11077fb11066689d2" {
			t.Fatalf("item key = %s", call.Command.Args["item_key"])
		}
		r.reply(t, call, "ok", map[string]any{"outcome": "complete", "external_id": "4-2", "reused": true, "batch": 2}, nil)
		if item := terminalItem(t, r, 0); item["outcome"] != "complete" {
			t.Fatalf("item = %#v", item)
		}
		requireNoCommands(t, r)
	})
	t.Run("final failure is not resubmitted", func(t *testing.T) {
		r := newModuleRig(t, "ticket_comment_once")
		r.start(t, commentArgs())
		call := requireOneCommand(t, r, "aggregate", "comment")
		r.reply(t, call, "failed", nil, &effectrt.Error{Class: "expired", Code: "unconfirmed"})
		item := terminalItem(t, r, 0)
		class, code := terminalError(t, item)
		if class != "expired" || code != "unconfirmed" || item["outcome"] != "failed" {
			t.Fatalf("item = %#v error=%s/%s", item, class, code)
		}
		requireNoCommands(t, r)
	})
	t.Run("part marker line rejected before aggregation", func(t *testing.T) {
		args := commentArgs()
		args["params"].(map[string]any)["text"] = "summary\nAegis-Enrichment-ID: v1:0123456789abcdef:full"
		r := newModuleRig(t, "ticket_comment_once")
		r.start(t, args)
		requireNoCommands(t, r)
		if result := r.terminalResult(t); result.Status != "failed" || result.Error.Class != "invalid" {
			t.Fatalf("result = %#v", result)
		}
	})
	t.Run("two slices and redelivery through real aggregate", testGRL14RealSliceAggregation)
}

func TestGRL15SecurityBoundary(t *testing.T) {
	for _, tc := range []struct {
		name, module string
		args         map[string]any
	}{
		{"resolve", "panel_resolve", libraryArgs(map[string]any{"dashboard": "../admin", "title": "T"})},
		{"render", "panel_render_attach", renderArgs()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "render" {
				tc.args["params"].(map[string]any)["uid"] = "../admin"
			}
			r := newModuleRig(t, tc.module)
			r.start(t, tc.args)
			requireNoCommands(t, r)
			if result := r.terminalResult(t); result.Status != "failed" || result.Error.Class != "invalid" {
				t.Fatalf("result = %#v", result)
			}
		})
	}
}

func TestGRL23CallersOtherThanEnrichment(t *testing.T) {
	t.Run("another process calls snapshot at depth one", func(t *testing.T) {
		r := newModuleRig(t, "snapshot_active_alerts")
		r.startAtDepth(t, libraryArgs(map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm"}), 0)
		call := requireOneCommand(t, r, "alerts_query", "snapshot")
		if call.Command.Caller.Depth != 1 {
			t.Fatalf("child depth = %d", call.Command.Caller.Depth)
		}
		output := moduleOutput("complete", []map[string]any{outputItem("alerts", "active_alerts", "complete")}, 0, 1)
		r.reply(t, call, "ok", output, nil)
		result := r.terminalResult(t)
		gotJSON, _ := json.Marshal(result.Output)
		wantJSON, _ := json.Marshal(output)
		if result.Status != "ok" || result.Caller.Slot != "item" || string(gotJSON) != string(wantJSON) {
			t.Fatalf("result = %#v", result)
		}
	})
	t.Run("command refresh does not call context alert", testCommandRefreshNoDirectLibraryCall)
}
