package grafanalib

import "testing"

// GRL-11 primitive call shapes and argument bounds asserted on the shipped
// query_run_summarize procedure run by the real effectrt engine. They replace
// a test that exercised a Go copy of the query call builder.

func a3u2QueryArgsWindow(kind string, fromMS, toMS int64) map[string]any {
	args := queryArgs(kind)
	args["window"] = map[string]any{"from_ms": fromMS, "to_ms": toMS}
	return args
}

func TestGRL11QueryRunSummarizePrimitiveCallShapes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		args   func() map[string]any
		target string
		want   string
	}{
		{"metrics_range with explicit step", func() map[string]any { return queryArgs("metrics_range") }, "metrics.query_range",
			`{"datasource":"vm","matchers":{"pod":"a-1"},"params":{"range_s":300},"template_id":"enrich.p1.q-rate","window":{"end_ms":1700000060000,"start_ms":1700000000000,"step_s":60}}`},
		{"metrics_range default step of a one minute window", func() map[string]any {
			a := queryArgs("metrics_range")
			delete(a["params"].(map[string]any), "step_s")
			return a
		}, "metrics.query_range",
			`{"datasource":"vm","matchers":{"pod":"a-1"},"params":{"range_s":300},"template_id":"enrich.p1.q-rate","window":{"end_ms":1700000060000,"start_ms":1700000000000,"step_s":1}}`},
		{"metrics_range default step at exactly ten million ms", func() map[string]any {
			a := a3u2QueryArgsWindow("metrics_range", 1_700_000_000_000, 1_700_010_000_000)
			delete(a["params"].(map[string]any), "step_s")
			return a
		}, "metrics.query_range",
			`{"datasource":"vm","matchers":{"pod":"a-1"},"params":{"range_s":300},"template_id":"enrich.p1.q-rate","window":{"end_ms":1700010000000,"start_ms":1700000000000,"step_s":1}}`},
		{"metrics_range default step one ms above ten million", func() map[string]any {
			a := a3u2QueryArgsWindow("metrics_range", 1_700_000_000_000, 1_700_010_000_001)
			delete(a["params"].(map[string]any), "step_s")
			return a
		}, "metrics.query_range",
			`{"datasource":"vm","matchers":{"pod":"a-1"},"params":{"range_s":300},"template_id":"enrich.p1.q-rate","window":{"end_ms":1700010000001,"start_ms":1700000000000,"step_s":2}}`},
		{"metrics_range default step of a six hour window", func() map[string]any {
			a := a3u2QueryArgsWindow("metrics_range", 1_700_000_000_000, 1_700_021_600_000)
			delete(a["params"].(map[string]any), "step_s")
			return a
		}, "metrics.query_range",
			`{"datasource":"vm","matchers":{"pod":"a-1"},"params":{"range_s":300},"template_id":"enrich.p1.q-rate","window":{"end_ms":1700021600000,"start_ms":1700000000000,"step_s":3}}`},
		{"raw query text member is not forwarded", func() map[string]any {
			a := queryArgs("metrics_range")
			a["params"].(map[string]any)["query"] = "up"
			return a
		}, "metrics.query_range",
			`{"datasource":"vm","matchers":{"pod":"a-1"},"params":{"range_s":300},"template_id":"enrich.p1.q-rate","window":{"end_ms":1700000060000,"start_ms":1700000000000,"step_s":60}}`},
		{"metrics_instant at window end", func() map[string]any { return queryArgs("metrics_instant") }, "metrics.query",
			`{"datasource":"vm","matchers":{"pod":"a-1"},"params":{"range_s":300},"template_id":"enrich.p1.q-rate","window":{"time_ms":1700000060000}}`},
		{"logs_range with explicit limit", func() map[string]any { return queryArgs("logs_range") }, "logs.query_range",
			`{"datasource":"vm","direction":"backward","limit":2,"matchers":{"pod":"a-1"},"params":{"range_s":300},"template_id":"enrich.p1.q-rate","window":{"end_ms":1700000060000,"start_ms":1700000000000}}`},
		{"logs_range default limit", func() map[string]any {
			a := queryArgs("logs_range")
			delete(a["params"].(map[string]any), "limit")
			return a
		}, "logs.query_range",
			`{"datasource":"vm","direction":"backward","limit":50,"matchers":{"pod":"a-1"},"params":{"range_s":300},"template_id":"enrich.p1.q-rate","window":{"end_ms":1700000060000,"start_ms":1700000000000}}`},
		{"logs_range limit at maximum", func() map[string]any {
			a := queryArgs("logs_range")
			a["params"].(map[string]any)["limit"] = int64(200)
			return a
		}, "logs.query_range",
			`{"datasource":"vm","direction":"backward","limit":200,"matchers":{"pod":"a-1"},"params":{"range_s":300},"template_id":"enrich.p1.q-rate","window":{"end_ms":1700000060000,"start_ms":1700000000000}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newModuleRig(t, "query_run_summarize")
			r.start(t, tc.args())
			call := requireOneCommand(t, r, tc.target, "query")
			if got := a3u2JSON(t, call.Command.Args); got != tc.want {
				t.Fatalf("%s primitive args:\n got %s\nwant %s", tc.target, got, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		name string
		edit func(map[string]any)
	}{
		{"step zero", func(a map[string]any) { a["params"].(map[string]any)["step_s"] = int64(0) }},
		{"negative step", func(a map[string]any) { a["params"].(map[string]any)["step_s"] = int64(-1) }},
		{"fractional step", func(a map[string]any) { a["params"].(map[string]any)["step_s"] = 1.5 }},
		{"negative log limit", func(a map[string]any) {
			p := a["params"].(map[string]any)
			p["kind"], p["limit"] = "logs_range", int64(-1)
			delete(p, "step_s")
		}},
		{"log limit above maximum", func(a map[string]any) {
			p := a["params"].(map[string]any)
			p["kind"], p["limit"] = "logs_range", int64(201)
			delete(p, "step_s")
		}},
		{"unsupported kind", func(a map[string]any) { a["params"].(map[string]any)["kind"] = "logs_instant" }},
		{"empty template id", func(a map[string]any) { a["params"].(map[string]any)["template_id"] = "" }},
		{"template id outside enrich", func(a map[string]any) { a["params"].(map[string]any)["template_id"] = "other.p1.q-rate" }},
		{"empty datasource", func(a map[string]any) { a["params"].(map[string]any)["datasource"] = "" }},
		{"empty window", func(a map[string]any) {
			a["window"] = map[string]any{"from_ms": int64(1_700_000_060_000), "to_ms": int64(1_700_000_060_000)}
		}},
		{"inverted window", func(a map[string]any) {
			a["window"] = map[string]any{"from_ms": int64(1_700_000_060_001), "to_ms": int64(1_700_000_060_000)}
		}},
	} {
		t.Run(tc.name+" is invalid args with no call", func(t *testing.T) {
			args := queryArgs("metrics_range")
			tc.edit(args)
			r := newModuleRig(t, "query_run_summarize")
			r.start(t, args)
			requireNoCommands(t, r)
			if result := r.terminalResult(t); result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
				t.Fatalf("%s: result = %#v", tc.name, result)
			}
		})
	}
}
