package grafanalib

// A3/U1: the behaviours the deleted Go copies (DecodeLibraryArgs,
// ValidateModuleOutput, FailedOutput, CanonicalJSON, SortedVars, hash32, the
// Build*Call builders, Window, ResolvePanel, RenderBudget, BudgetExceededItem,
// ParseOffsetMS/FormatOffset, CountedDepths) used to assert in
// TestLibraryHelperSurface are asserted here on the shipped procedures, run by
// the real effectrt engine through the module rig, or on the shipped
// procedure declarations themselves. Expected keys are literals computed
// independently with `printf '%s' <canonical json> | sha256sum | cut -c1-32`.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"gopkg.in/yaml.v3"
)

// a3u1JSON renders v through encoding/json so integer and float numbers decoded
// from different sources compare equal.
func a3u1JSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var back any
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	out, err := json.Marshal(back)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

// a3u1RequireJSON fails unless got encodes to exactly the canonical form of want.
func a3u1RequireJSON(t *testing.T, label string, got any, want string) {
	t.Helper()
	var wantValue any
	if err := json.Unmarshal([]byte(want), &wantValue); err != nil {
		t.Fatalf("%s: bad expectation %q: %v", label, want, err)
	}
	if g, w := a3u1JSON(t, got), a3u1JSON(t, wantValue); g != w {
		t.Fatalf("%s:\n got  %s\n want %s", label, g, w)
	}
}

// a3u1StartRaw delivers a start command like moduleRig.startAtDepth(depth 1)
// but returns the engine error instead of failing the test.
func a3u1StartRaw(t *testing.T, r *moduleRig, args any) error {
	t.Helper()
	r.seq++
	r.cmdID = fmt.Sprintf("test-%s-%d", r.name, r.seq)
	r.pid = effectrt.ModuleID(r.cmdID)
	cmd := effectrt.Command{
		V: 1, Kind: "command", CmdID: r.cmdID, EffectKey: "effect-" + r.cmdID,
		Corr: "corr-" + r.cmdID, Target: "proc", Op: r.name,
		Caller:   effectrt.Caller{Type: "caller", PID: "caller-pid", Slot: "item", Gen: 1, Depth: 1},
		ReplyTo:  "aegis.res.caller",
		IssuedAt: runtimeTestTime.Format(time.RFC3339Nano), NotAfter: runtimeTestTime.Add(20 * time.Minute).Format(time.RFC3339Nano),
		Retry: effectrt.RetryPolicy{MaxAttempts: 1, Backoff: time.Second, BackoffMax: time.Second},
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	object["args"] = args
	raw, err = json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	return r.engine.Handle(context.Background(), effectrt.Delivery{Subject: "aegis.cmd.proc." + r.name, Data: raw, MsgID: "cmd:" + r.cmdID, StreamTime: runtimeTestTime})
}

// a3u1RequireInvalidArgs asserts the GRL-4 rejection: terminal envelope status
// failed, class invalid, code args_schema, and no child call.
func a3u1RequireInvalidArgs(t *testing.T, r *moduleRig, label string) {
	t.Helper()
	if calls := r.bus.takeCommands(t); len(calls) != 0 {
		t.Fatalf("%s: invalid args issued %d call(s): %#v", label, len(calls), calls)
	}
	result := r.terminalResult(t)
	if result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
		t.Fatalf("%s: invalid args not rejected as invalid/args_schema: %#v", label, result)
	}
}

var a3u1ItemErrorClasses = map[string]bool{
	"transient": true, "timeout": true, "permanent": true, "invalid": true,
	"unauthorized": true, "limit": true, "precondition": true, "uncertain": true,
	"expired": true, "exhausted": true, "transition_error": true,
}

var a3u1Outcomes = map[string]bool{"complete": true, "partial": true, "skipped": true, "failed": true}

// a3u1OutputContract checks a module output against the GRL-4 output contract:
// exactly {outcome, items, cost}; outcome in the closed set; cost
// {renders, calls} non-negative integers; every item {key, kind, outcome,
// error?, attachment?, text?, note?} with an error {class, code} from the
// runtime class vocabulary (rate_limited only as the ENR-17 render_wait) and
// library item codes never placed in note.
func a3u1OutputContract(output map[string]any) error {
	for key := range output {
		if key != "outcome" && key != "items" && key != "cost" {
			return fmt.Errorf("output.%s: member outside the GRL-4 output contract", key)
		}
	}
	outcome, _ := output["outcome"].(string)
	if !a3u1Outcomes[outcome] {
		return fmt.Errorf("output.outcome: invalid %#v", output["outcome"])
	}
	cost, ok := output["cost"].(map[string]any)
	if !ok || len(cost) != 2 {
		return fmt.Errorf("output.cost: want {renders, calls}, got %#v", output["cost"])
	}
	for _, name := range []string{"renders", "calls"} {
		n, ok := cost[name].(float64)
		if !ok || n != float64(int64(n)) || n < 0 {
			return fmt.Errorf("output.cost.%s: must be a non-negative integer, got %#v", name, cost[name])
		}
	}
	items, ok := output["items"].([]any)
	if !ok {
		return fmt.Errorf("output.items: not a list: %#v", output["items"])
	}
	for i, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("output.items.%d: not a map", i)
		}
		for key := range item {
			switch key {
			case "key", "kind", "outcome", "error", "attachment", "text", "note":
			default:
				return fmt.Errorf("output.items.%d.%s: member outside the item contract", i, key)
			}
		}
		key, _ := item["key"].(string)
		kind, _ := item["kind"].(string)
		itemOutcome, _ := item["outcome"].(string)
		if key == "" || kind == "" || !a3u1Outcomes[itemOutcome] {
			return fmt.Errorf("output.items.%d: key, kind and valid outcome are required: %#v", i, item)
		}
		if rawErr, exists := item["error"]; exists {
			failure, ok := rawErr.(map[string]any)
			class, _ := failure["class"].(string)
			code, _ := failure["code"].(string)
			if !ok || len(failure) != 2 || code == "" || !(a3u1ItemErrorClasses[class] || class == "rate_limited" && code == "render_wait") {
				return fmt.Errorf("output.items.%d.error: invalid class or empty code: %#v", i, rawErr)
			}
		}
		if note, _ := item["note"].(string); note == "budget_exceeded" || note == "conflict" {
			return fmt.Errorf("output.items.%d.note: library item code misplaced in note", i)
		}
	}
	return nil
}

// a3u1RequireContractOutput asserts the terminal result of r is a successful
// envelope whose output satisfies the GRL-4 output contract.
func a3u1RequireContractOutput(t *testing.T, r *moduleRig, label string) map[string]any {
	t.Helper()
	result := r.terminalResult(t)
	if result.Status != "ok" || result.Error != nil {
		t.Fatalf("%s: terminal envelope = %#v", label, result)
	}
	// Normalize through JSON exactly like a caller receiving the result.
	var output map[string]any
	if err := json.Unmarshal([]byte(a3u1JSON(t, result.Output)), &output); err != nil {
		t.Fatal(err)
	}
	if err := a3u1OutputContract(output); err != nil {
		t.Fatalf("%s: output violates the GRL-4 contract: %v\n%s", label, err, a3u1JSON(t, output))
	}
	return output
}

func TestGRL4ArgsEnvelopeClosedOnEveryModule(t *testing.T) {
	valid := map[string]func() map[string]any{
		"panel_resolve":       resolveArgs,
		"panel_render_attach": renderArgs,
		"ticket_comment_once": commentArgs,
		"query_run_summarize": func() map[string]any { return queryArgs("metrics_range") },
		"alerts_query": func() map[string]any {
			return libraryArgs(map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm"})
		},
		"snapshot_active_alerts": func() map[string]any {
			return libraryArgs(map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm"})
		},
		"context_alert": contextPanelArgs,
		"compare_past_period": func() map[string]any {
			return compareArgs([]map[string]any{{"id": "p-1", "panel": map[string]any{"dashboard": "dash", "title": "One"}, "attachment": "aegis-0000000000000001-p-1.png"}})
		},
		"ticket_note": noteArgs,
	}
	names := make([]string, 0, len(valid))
	for name := range valid {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		build := valid[name]
		t.Run(name+"/valid args issue exactly one call", func(t *testing.T) {
			r := newModuleRig(t, name)
			r.start(t, build())
			if calls := r.bus.takeCommands(t); len(calls) != 1 {
				t.Fatalf("valid args issued %d calls; record=%#v", len(calls), r.record(t))
			}
			if record := r.record(t); record.State != "running" || record.TerminalResult != nil {
				t.Fatalf("valid args did not leave the module running: %#v", record)
			}
		})
		t.Run(name+"/empty args", func(t *testing.T) {
			r := newModuleRig(t, name)
			r.start(t, map[string]any{})
			a3u1RequireInvalidArgs(t, r, "empty args")
		})
		for _, tc := range []struct {
			name string
			args any
		}{{"nil", nil}, {"scalar", 7}, {"list", []any{"bad"}}, {"string", "bad"}} {
			t.Run(name+"/"+tc.name+" args", func(t *testing.T) {
				r := newModuleRig(t, name)
				if err := a3u1StartRaw(t, r, tc.args); err != nil {
					t.Fatalf("%s args start error = %v", tc.name, err)
				}
				a3u1RequireInvalidArgs(t, r, tc.name+" args")
				if record := r.record(t); record.Status != "failed" || record.Class != "invalid" {
					t.Fatalf("%s args child record = %#v, want one failed invalid record", tc.name, record)
				}
			})
		}
		for _, field := range []string{"cmd_id", "corr", "caller", "reply_to", "not_after", "status", "error"} {
			t.Run(name+"/envelope member "+field, func(t *testing.T) {
				args := build()
				args[field] = "ok"
				r := newModuleRig(t, name)
				r.start(t, args)
				a3u1RequireInvalidArgs(t, r, "envelope member "+field)
			})
		}
		t.Run(name+"/equal window bounds", func(t *testing.T) {
			args := build()
			args["window"] = map[string]any{"from_ms": int64(1_700_000_000_000), "to_ms": int64(1_700_000_000_000)}
			r := newModuleRig(t, name)
			r.start(t, args)
			a3u1RequireInvalidArgs(t, r, "from_ms == to_ms")
		})
		t.Run(name+"/fractional window bound", func(t *testing.T) {
			args := build()
			args["window"] = map[string]any{"from_ms": 1.5, "to_ms": int64(1_700_000_060_000)}
			r := newModuleRig(t, name)
			r.start(t, args)
			a3u1RequireInvalidArgs(t, r, "fractional from_ms")
		})
		t.Run(name+"/extra window member", func(t *testing.T) {
			args := build()
			args["window"].(map[string]any)["step_ms"] = int64(1)
			r := newModuleRig(t, name)
			r.start(t, args)
			a3u1RequireInvalidArgs(t, r, "extra window member")
		})
		t.Run(name+"/fractional budget", func(t *testing.T) {
			args := build()
			args["budget"] = map[string]any{"max_renders": 0.5}
			r := newModuleRig(t, name)
			r.start(t, args)
			a3u1RequireInvalidArgs(t, r, "fractional max_renders")
		})
	}
	t.Run("panel_resolve/status member with zero budget (former DecodeLibraryArgs case)", func(t *testing.T) {
		args := map[string]any{
			"params": map[string]any{"dashboard": "dash", "title": "T"}, "plan_key": "p",
			"window": map[string]any{"from_ms": 1, "to_ms": 2}, "budget": map[string]any{"max_renders": 0}, "status": "ok",
		}
		r := newModuleRig(t, "panel_resolve")
		r.start(t, args)
		a3u1RequireInvalidArgs(t, r, "status member")
		delete(args, "status")
		r = newModuleRig(t, "panel_resolve")
		r.start(t, args)
		call := requireOneCommand(t, r, "grafana.dashboard", "dashboard")
		a3u1RequireJSON(t, "dashboard args", call.Command.Args, `{"uid":"dash"}`)
	})
}

func TestGRL4ModuleOutputsSatisfyContract(t *testing.T) {
	t.Run("contract oracle rejects malformed outputs", func(t *testing.T) {
		ok := func() map[string]any {
			return map[string]any{"outcome": "complete", "items": []any{map[string]any{"key": "q", "kind": "query", "outcome": "complete"}}, "cost": map[string]any{"renders": 0.0, "calls": 1.0}}
		}
		if err := a3u1OutputContract(ok()); err != nil {
			t.Fatalf("valid output rejected: %v", err)
		}
		for _, tc := range []struct {
			name string
			edit func(map[string]any)
		}{
			{"bad outcome", func(o map[string]any) { o["outcome"] = "bad" }},
			{"negative renders", func(o map[string]any) { o["cost"].(map[string]any)["renders"] = -1.0 }},
			{"negative calls", func(o map[string]any) { o["cost"].(map[string]any)["calls"] = -1.0 }},
			{"note conflict", func(o map[string]any) { o["items"].([]any)[0].(map[string]any)["note"] = "conflict" }},
			{"note budget_exceeded", func(o map[string]any) { o["items"].([]any)[0].(map[string]any)["note"] = "budget_exceeded" }},
			{"unknown error class", func(o map[string]any) {
				o["items"].([]any)[0].(map[string]any)["error"] = map[string]any{"class": "not-a-class", "code": "x"}
			}},
			{"generic rate_limited", func(o map[string]any) {
				o["items"].([]any)[0].(map[string]any)["error"] = map[string]any{"class": "rate_limited", "code": "http_429"}
			}},
			{"envelope status in output", func(o map[string]any) { o["status"] = "ok" }},
		} {
			out := ok()
			tc.edit(out)
			if err := a3u1OutputContract(out); err == nil {
				t.Fatalf("%s accepted: %#v", tc.name, out)
			}
		}
		renderWait := ok()
		renderWait["items"].([]any)[0].(map[string]any)["error"] = map[string]any{"class": "rate_limited", "code": "render_wait"}
		if err := a3u1OutputContract(renderWait); err != nil {
			t.Fatalf("ENR-17 render_wait item rejected: %v", err)
		}
	})
	t.Run("panel_render_attach renderer failure is the exact failed output", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, renderArgs())
		render := requireOneCommand(t, r, "aggregate", "render")
		r.reply(t, render, "failed", nil, &effectrt.Error{Class: "precondition", Code: "renderer_unavailable"})
		output := a3u1RequireContractOutput(t, r, "renderer failure")
		a3u1RequireJSON(t, "renderer failure output", output,
			`{"outcome":"failed","items":[{"key":"render","kind":"panel","outcome":"failed","error":{"class":"precondition","code":"renderer_unavailable"}}],"cost":{"renders":0,"calls":1}}`)
		requireNoCommands(t, r)
	})
	t.Run("panel_render_attach success and attach failure", func(t *testing.T) {
		for _, tc := range []struct {
			name, status, want string
			failure            *effectrt.Error
		}{
			{"attached", "ok", `{"outcome":"complete","items":[{"key":"render","kind":"panel","outcome":"complete","attachment":"aegis-0123456789abcdef-p-flow.png"}],"cost":{"renders":1,"calls":2}}`, nil},
			{"attach uncertain", "failed", `{"outcome":"failed","items":[{"key":"render","kind":"panel","outcome":"failed","error":{"class":"uncertain","code":"unconfirmed"}}],"cost":{"renders":1,"calls":2}}`, &effectrt.Error{Class: "uncertain", Code: "unconfirmed"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newModuleRig(t, "panel_render_attach")
				r.start(t, renderArgs())
				render := requireOneCommand(t, r, "aggregate", "render")
				r.reply(t, render, "ok", map[string]any{"outcome": "ok", "external_id": map[string]any{"key": "render/a.png"}}, nil)
				attach := requireOneCommand(t, r, "youtrack.attach", "attach")
				var out map[string]any
				if tc.status == "ok" {
					out = map[string]any{"outcome": "ok", "attachment_id": "a-1"}
				}
				r.reply(t, attach, tc.status, out, tc.failure)
				a3u1RequireJSON(t, tc.name+" output", a3u1RequireContractOutput(t, r, tc.name), tc.want)
				requireNoCommands(t, r)
			})
		}
	})
	t.Run("panel_resolve outputs", func(t *testing.T) {
		for _, tc := range []struct {
			name, status string
			output       map[string]any
			failure      *effectrt.Error
			want         string
		}{
			{"resolved", "ok", map[string]any{"outcome": "ok", "uid": "example-v2-orders", "panels": []any{map[string]any{"id": 17, "title": "T"}}}, nil,
				`{"outcome":"complete","items":[{"key":"panel","kind":"panel","outcome":"complete","text":"{\"panel_id\":17,\"title\":\"T\",\"uid\":\"example-v2-orders\"}"}],"cost":{"renders":0,"calls":1}}`},
			{"dashboard not found", "ok", map[string]any{"outcome": "not_found"}, nil,
				`{"outcome":"failed","items":[{"key":"panel","kind":"panel","outcome":"failed","note":"dashboard_not_found"}],"cost":{"renders":0,"calls":1}}`},
			{"dashboard failure", "failed", nil, &effectrt.Error{Class: "transient", Code: "http_502"},
				`{"outcome":"failed","items":[{"key":"panel","kind":"panel","outcome":"failed","error":{"class":"transient","code":"http_502"}}],"cost":{"renders":0,"calls":1}}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newModuleRig(t, "panel_resolve")
				r.start(t, resolveArgs())
				call := requireOneCommand(t, r, "grafana.dashboard", "dashboard")
				r.reply(t, call, tc.status, tc.output, tc.failure)
				a3u1RequireJSON(t, tc.name+" output", a3u1RequireContractOutput(t, r, tc.name), tc.want)
			})
		}
	})
	t.Run("ticket_comment_once outputs", func(t *testing.T) {
		for _, tc := range []struct {
			name, status string
			output       map[string]any
			failure      *effectrt.Error
			want         string
		}{
			{"delivered", "ok", map[string]any{"outcome": "complete", "external_id": "4-2"}, nil,
				`{"outcome":"complete","items":[{"key":"comment","kind":"comment","outcome":"complete"}],"cost":{"renders":0,"calls":1}}`},
			{"answer without external id", "ok", map[string]any{"outcome": "complete"}, nil,
				`{"outcome":"failed","items":[{"key":"comment","kind":"comment","outcome":"failed","error":{"class":"invalid","code":"bad_answer"}}],"cost":{"renders":0,"calls":1}}`},
			{"uncertain", "failed", nil, &effectrt.Error{Class: "uncertain", Code: "unconfirmed"},
				`{"outcome":"failed","items":[{"key":"comment","kind":"comment","outcome":"failed","error":{"class":"uncertain","code":"unconfirmed"}}],"cost":{"renders":0,"calls":1}}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newModuleRig(t, "ticket_comment_once")
				r.start(t, commentArgs())
				call := requireOneCommand(t, r, "aggregate", "comment")
				r.reply(t, call, tc.status, tc.output, tc.failure)
				a3u1RequireJSON(t, tc.name+" output", a3u1RequireContractOutput(t, r, tc.name), tc.want)
				requireNoCommands(t, r)
			})
		}
	})
	t.Run("alerts_query and query_run_summarize outputs", func(t *testing.T) {
		alerts := newModuleRig(t, "alerts_query")
		alerts.start(t, libraryArgs(map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm"}))
		snapshot := requireOneCommand(t, alerts, "alerts.snapshot", "snapshot")
		alerts.reply(t, snapshot, "failed", nil, &effectrt.Error{Class: "timeout", Code: "deadline"})
		a3u1RequireJSON(t, "snapshot failure output", a3u1RequireContractOutput(t, alerts, "snapshot failure"),
			`{"outcome":"failed","items":[{"key":"alerts","kind":"active_alerts","outcome":"failed","error":{"class":"timeout","code":"deadline"}}],"cost":{"renders":0,"calls":1}}`)
		query := newModuleRig(t, "query_run_summarize")
		query.start(t, queryArgs("metrics_range"))
		call := requireOneCommand(t, query, "metrics.query_range", "query")
		query.reply(t, call, "ok", map[string]any{"outcome": "empty"}, nil)
		a3u1RequireContractOutput(t, query, "empty query")
	})
}

func TestGRL7BudgetExceededItemExactOnRealModules(t *testing.T) {
	t.Run("panel_render_attach zero budget", func(t *testing.T) {
		args := renderArgs()
		args["budget"] = map[string]any{"max_renders": int64(0)}
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, args)
		requireNoCommands(t, r)
		a3u1RequireJSON(t, "zero-budget render output", a3u1RequireContractOutput(t, r, "zero-budget render"),
			`{"outcome":"skipped","items":[{"key":"render","kind":"panel","outcome":"skipped","error":{"class":"limit","code":"budget_exceeded"}}],"cost":{"renders":0,"calls":0}}`)
	})
	t.Run("context_alert zero budget keeps the caller item key", func(t *testing.T) {
		args := contextPanelArgs()
		args["budget"] = map[string]any{"max_renders": int64(0)}
		r := newModuleRig(t, "context_alert")
		r.start(t, args)
		requireNoCommands(t, r)
		a3u1RequireJSON(t, "zero-budget context output", a3u1RequireContractOutput(t, r, "zero-budget context"),
			`{"outcome":"skipped","items":[{"key":"p-flow","kind":"panel","outcome":"skipped","error":{"class":"limit","code":"budget_exceeded"}}],"cost":{"renders":0,"calls":0}}`)
	})
	t.Run("compare_past_period second panel over a budget of one", func(t *testing.T) {
		items := []map[string]any{
			{"id": "p-1", "panel": map[string]any{"dashboard": "dash", "title": "One"}, "attachment": "aegis-0000000000000001-p-1.png"},
			{"id": "p-2", "panel": map[string]any{"dashboard": "dash", "title": "Two"}, "attachment": "aegis-0000000000000002-p-2.png"},
		}
		r := newModuleRig(t, "compare_past_period")
		r.start(t, compareArgs(items))
		resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
		resolved := outputItem("panel", "panel", "complete")
		resolved["text"] = `{"uid":"dash","panel_id":1,"title":"One"}`
		r.reply(t, resolve, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
		render := requireOneCommand(t, r, "panel_render_attach", "render")
		attached := outputItem("render", "panel", "complete")
		attached["attachment"] = "aegis-0000000000000001-p-1.png"
		r.reply(t, render, "ok", moduleOutput("complete", []map[string]any{attached}, 1, 2), nil)
		requireNoCommands(t, r)
		output := a3u1RequireContractOutput(t, r, "compare over budget")
		a3u1RequireJSON(t, "compare over-budget output", output,
			`{"outcome":"partial","items":[`+
				`{"key":"p-1","kind":"panel","outcome":"complete","attachment":"aegis-0000000000000001-p-1.png","text":"24h ago One"},`+
				`{"key":"p-2","kind":"panel","outcome":"skipped","error":{"class":"limit","code":"budget_exceeded"},"text":"24h ago Two","note":"render budget exhausted"}],`+
				`"cost":{"renders":1,"calls":3}}`)
	})
	t.Run("compare_past_period rejects a negative child cost", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			renders, calls int64
		}{{"negative renders", -1, 2}, {"negative calls", 0, -2}} {
			t.Run(tc.name, func(t *testing.T) {
				items := []map[string]any{{"id": "p-1", "panel": map[string]any{"dashboard": "dash", "title": "One"}, "attachment": "aegis-0000000000000001-p-1.png"}}
				r := newModuleRig(t, "compare_past_period")
				r.start(t, compareArgs(items))
				resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
				resolved := outputItem("panel", "panel", "complete")
				resolved["text"] = `{"uid":"dash","panel_id":1,"title":"One"}`
				r.reply(t, resolve, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
				render := requireOneCommand(t, r, "panel_render_attach", "render")
				r.reply(t, render, "ok", moduleOutput("complete", []map[string]any{outputItem("render", "panel", "complete")}, tc.renders, tc.calls), nil)
				requireNoCommands(t, r)
				result := r.terminalResult(t)
				if result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "bad_answer" {
					t.Fatalf("%s child cost accepted: %#v", tc.name, result)
				}
			})
		}
	})
}

func TestGRL9RenderAndAttachCallsOnRealModule(t *testing.T) {
	t.Run("render call carries the literal canonical aggregate identity", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, renderArgs())
		call := requireOneCommand(t, r, "aggregate", "render")
		// printf '%s' '{"panel_id":17,"size":"l","uid":"example-v2-orders","vars":{"namespace":"prod"},"window":{"from_ms":1700000000000,"to_ms":1700000060000}}' | sha256sum | cut -c1-32
		// printf '%s' 'instance:full|aegis-0123456789abcdef-p-flow.png' | sha256sum | cut -c1-32
		const key = "render_coalesce:cd09248959f86d47cddf51b88b855d43"
		if call.Subject != "aegis.cmd.proc.aggregate" || call.Command.Key != key {
			t.Fatalf("render subject/key = %s / %q, want %q", call.Subject, call.Command.Key, key)
		}
		a3u1RequireJSON(t, "render aggregate args", call.Command.Args,
			`{"family":"render_coalesce","key":"`+key+`","item_key":"OPS-12:e96ab96f65c91c999b93771804db098a","payload":{},`+
				`"sink_args":{"uid":"example-v2-orders","panel_id":17,"vars":{"namespace":"prod"},"window":{"from_ms":1700000000000,"to_ms":1700000060000},"size":"l"}}`)
	})
	t.Run("vars are hashed in sorted canonical order", func(t *testing.T) {
		args := renderArgs()
		args["params"].(map[string]any)["vars"] = map[string]any{"z": "last", "a": "first"}
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, args)
		call := requireOneCommand(t, r, "aggregate", "render")
		// printf '%s' '{"panel_id":17,"size":"l","uid":"example-v2-orders","vars":{"a":"first","z":"last"},"window":{"from_ms":1700000000000,"to_ms":1700000060000}}' | sha256sum | cut -c1-32
		if call.Command.Key != "render_coalesce:65f494b83e743ce2eff1daba3b75bfb6" || call.Command.Args["key"] != call.Command.Key {
			t.Fatalf("render key with vars {z,a} = %q / %#v", call.Command.Key, call.Command.Args["key"])
		}
	})
	t.Run("attach carries issue name and the render blob", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, renderArgs())
		render := requireOneCommand(t, r, "aggregate", "render")
		blob := map[string]any{"bucket": "aegis_blobs", "key": "render/x.png", "sha256": "abc", "content_type": "image/png"}
		r.reply(t, render, "ok", map[string]any{"outcome": "ok", "external_id": blob}, nil)
		attach := requireOneCommand(t, r, "youtrack.attach", "attach")
		a3u1RequireJSON(t, "attach args", attach.Command.Args,
			`{"issue":"OPS-12","name":"aegis-0123456789abcdef-p-flow.png","blob":{"bucket":"aegis_blobs","key":"render/x.png","sha256":"abc","content_type":"image/png"}}`)
	})
	t.Run("render answer without blob issues no attach", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.start(t, renderArgs())
		render := requireOneCommand(t, r, "aggregate", "render")
		r.reply(t, render, "ok", map[string]any{"outcome": "ok"}, nil)
		requireNoCommands(t, r)
		a3u1RequireJSON(t, "blobless render output", a3u1RequireContractOutput(t, r, "blobless render"),
			`{"outcome":"failed","items":[{"key":"render","kind":"panel","outcome":"failed","error":{"class":"invalid","code":"bad_answer"}}],"cost":{"renders":1,"calls":1}}`)
	})
}

func TestGRL14CommentCallIdentityLiteral(t *testing.T) {
	t.Run("marker-derived item key", func(t *testing.T) {
		args := commentArgs()
		args["params"] = map[string]any{"ticket": "OPS-12", "text": "summary", "marker": "Aegis-Enrichment-ID: v1:x:full"}
		r := newModuleRig(t, "ticket_comment_once")
		r.start(t, args)
		call := requireOneCommand(t, r, "aggregate", "comment")
		if call.Command.Key != "yt_slices:OPS-12" {
			t.Fatalf("comment envelope key = %q", call.Command.Key)
		}
		// printf '%s' 'Aegis-Enrichment-ID: v1:x:full' | sha256sum | cut -c1-32
		a3u1RequireJSON(t, "comment aggregate args", call.Command.Args,
			`{"family":"yt_slices","key":"yt_slices:OPS-12","item_key":"slice:OPS-12:54fd78ba1d7012fc72f33c0b32c3fd51",`+
				`"payload":{"text":"summary","marker":"Aegis-Enrichment-ID: v1:x:full"},"sink_args":{"issue":"OPS-12"}}`)
	})
	t.Run("shipped comment args item key", func(t *testing.T) {
		r := newModuleRig(t, "ticket_comment_once")
		r.start(t, commentArgs())
		call := requireOneCommand(t, r, "aggregate", "comment")
		// printf '%s' 'Aegis-Enrichment-ID: v1:0123456789abcdef:full' | sha256sum | cut -c1-32
		if call.Command.Args["item_key"] != "slice:OPS-12:6db294f73abe80f11077fb11066689d2" {
			t.Fatalf("item key = %#v", call.Command.Args["item_key"])
		}
	})
	t.Run("text equal to the marker line is rejected", func(t *testing.T) {
		args := commentArgs()
		args["params"] = map[string]any{"ticket": "OPS-12", "text": "Aegis-Enrichment-ID: v1:x:full", "marker": "Aegis-Enrichment-ID: v1:x:full"}
		r := newModuleRig(t, "ticket_comment_once")
		r.start(t, args)
		a3u1RequireInvalidArgs(t, r, "marker as whole text")
	})
	t.Run("marker as a substring of a line is not a marker line", func(t *testing.T) {
		args := commentArgs()
		args["params"] = map[string]any{"ticket": "OPS-12", "text": "see Aegis-Enrichment-ID: v1:x:full above", "marker": "Aegis-Enrichment-ID: v1:x:full"}
		r := newModuleRig(t, "ticket_comment_once")
		r.start(t, args)
		requireOneCommand(t, r, "aggregate", "comment")
	})
	t.Run("non-zero budget is rejected", func(t *testing.T) {
		args := commentArgs()
		args["budget"] = map[string]any{"max_renders": int64(1)}
		r := newModuleRig(t, "ticket_comment_once")
		r.start(t, args)
		a3u1RequireInvalidArgs(t, r, "comment budget 1")
	})
}

func TestGRL12SnapshotCallRequiresTeamAndCluster(t *testing.T) {
	t.Run("exact snapshot call at the window end", func(t *testing.T) {
		r := newModuleRig(t, "alerts_query")
		r.start(t, libraryArgs(map[string]any{"matchers": map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, "datasource": "vm"}))
		call := requireOneCommand(t, r, "alerts.snapshot", "snapshot")
		a3u1RequireJSON(t, "snapshot args", call.Command.Args,
			`{"matchers":{"team":"example","kubernetes_cluster_name":"example-primary"},"datasource":"vm","window":{"time_ms":1700000060000}}`)
	})
	for _, tc := range []struct {
		name     string
		matchers map[string]any
	}{
		{"without cluster", map[string]any{"team": "example"}},
		{"without team", map[string]any{"kubernetes_cluster_name": "example-primary"}},
		{"empty cluster", map[string]any{"team": "example", "kubernetes_cluster_name": ""}},
		{"empty team", map[string]any{"team": "", "kubernetes_cluster_name": "example-primary"}},
		{"non-string matcher", map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary", "pod": int64(1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newModuleRig(t, "alerts_query")
			r.start(t, libraryArgs(map[string]any{"matchers": tc.matchers, "datasource": "vm"}))
			a3u1RequireInvalidArgs(t, r, tc.name)
		})
	}
}

func TestGRL15DashboardUIDGrammarOnRealModule(t *testing.T) {
	for _, tc := range []struct {
		name, uid string
		valid     bool
	}{
		{"plain", "dash", true},
		{"underscore dash digits", "Ab_9-z", true},
		{"forty characters", strings.Repeat("a", 40), true},
		{"forty-one characters", strings.Repeat("a", 41), false},
		{"slash", "bad/uid", false},
		{"dot", "bad.uid", false},
		{"empty", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newModuleRig(t, "panel_resolve")
			r.start(t, libraryArgs(map[string]any{"dashboard": tc.uid, "title": "T"}))
			if !tc.valid {
				a3u1RequireInvalidArgs(t, r, "uid "+tc.uid)
				return
			}
			call := requireOneCommand(t, r, "grafana.dashboard", "dashboard")
			a3u1RequireJSON(t, "dashboard args", call.Command.Args, `{"uid":"`+tc.uid+`"}`)
		})
	}
}

func TestGRL8PanelResolveByIDAndTitleOnRealModule(t *testing.T) {
	panels := []any{
		map[string]any{"id": 1, "title": "prefix T"},
		map[string]any{"id": 2, "title": "row", "type": "row", "panels": []any{map[string]any{"id": 17, "title": "T"}}},
	}
	resolve := func(t *testing.T, params map[string]any) map[string]any {
		t.Helper()
		r := newModuleRig(t, "panel_resolve")
		r.start(t, libraryArgs(params))
		call := requireOneCommand(t, r, "grafana.dashboard", "dashboard")
		r.reply(t, call, "ok", map[string]any{"outcome": "ok", "uid": "dash", "panels": panels}, nil)
		requireNoCommands(t, r)
		return a3u1RequireContractOutput(t, r, "resolve")
	}
	found := `{"outcome":"complete","items":[{"key":"panel","kind":"panel","outcome":"complete","text":"{\"panel_id\":17,\"title\":\"T\",\"uid\":\"dash\"}"}],"cost":{"renders":0,"calls":1}}`
	notFound := `{"outcome":"failed","items":[{"key":"panel","kind":"panel","outcome":"failed","note":"panel_not_found"}],"cost":{"renders":0,"calls":1}}`
	t.Run("panel id inside a collapsed row", func(t *testing.T) {
		a3u1RequireJSON(t, "by id", resolve(t, map[string]any{"dashboard": "dash", "panel_id": int64(17)}), found)
	})
	t.Run("exact title does not match a longer title", func(t *testing.T) {
		a3u1RequireJSON(t, "by title", resolve(t, map[string]any{"dashboard": "dash", "title": "T"}), found)
	})
	t.Run("title only a prefix of a panel title is not found", func(t *testing.T) {
		a3u1RequireJSON(t, "by substring", resolve(t, map[string]any{"dashboard": "dash", "title": "T suffix"}), notFound)
	})
	t.Run("unknown panel id is not found", func(t *testing.T) {
		a3u1RequireJSON(t, "by missing id", resolve(t, map[string]any{"dashboard": "dash", "panel_id": int64(99)}), notFound)
	})
	for _, tc := range []struct {
		name   string
		params map[string]any
	}{
		{"both id and title", map[string]any{"dashboard": "dash", "panel_id": int64(17), "title": "T"}},
		{"zero panel id", map[string]any{"dashboard": "dash", "panel_id": int64(0)}},
		{"fractional panel id", map[string]any{"dashboard": "dash", "panel_id": 1.5}},
		{"empty title", map[string]any{"dashboard": "dash", "title": ""}},
	} {
		t.Run(tc.name+" rejected", func(t *testing.T) {
			r := newModuleRig(t, "panel_resolve")
			r.start(t, libraryArgs(tc.params))
			a3u1RequireInvalidArgs(t, r, tc.name)
		})
	}
}

func TestGRL13CompareOffsetBoundsAndTitleOnRealModule(t *testing.T) {
	query := func() map[string]any {
		return map[string]any{"template_id": "enrich.p1.q-rate", "datasource": "vm", "kind": "metrics_range", "matchers": map[string]any{"pod": "a-1"}, "params": map[string]any{}, "step_s": int64(60), "title": "Rate"}
	}
	run := func(t *testing.T, offset int64) (map[string]any, string) {
		t.Helper()
		args := compareArgs([]map[string]any{{"id": "q-rate", "query": query()}})
		args["params"].(map[string]any)["offset_ms"] = offset
		r := newModuleRig(t, "compare_past_period")
		r.start(t, args)
		call := requireOneCommand(t, r, "query_run_summarize", "query")
		window := call.Command.Args["window"].(map[string]any)
		item := outputItem("query", "query", "complete")
		item["text"] = "first=1 last=2 points=3"
		r.reply(t, call, "ok", moduleOutput("complete", []map[string]any{item}, 0, 1), nil)
		requireNoCommands(t, r)
		a3u1RequireContractOutput(t, r, "comparison")
		return window, terminalItem(t, r, 0)["text"].(string)
	}
	for _, tc := range []struct {
		name   string
		offset int64
		title  string
	}{
		{"one hour minimum", 3_600_000, "1h ago"},
		{"one day", 86_400_000, "24h ago"},
		{"ninety minutes", 5_400_000, "1h30m ago"},
		{"seven day maximum", 604_800_000, "168h ago"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			window, text := run(t, tc.offset)
			want := fmt.Sprintf(`{"from_ms":%d,"to_ms":%d}`, 1_700_000_000_000-tc.offset, 1_700_000_060_000-tc.offset)
			a3u1RequireJSON(t, "shifted window", window, want)
			if wantText := tc.title + " Rate\nfirst=1 last=2 points=3"; text != wantText {
				t.Fatalf("comparison text = %q, want %q", text, wantText)
			}
		})
	}
	for _, tc := range []struct {
		name   string
		offset any
	}{
		{"below one hour", int64(3_599_999)},
		{"ninety seconds", int64(90_000)},
		{"above seven days", int64(604_800_001)},
		{"eight days", int64(691_200_000)},
		{"fractional", 3_600_000.5},
		{"string", "24h"},
	} {
		t.Run(tc.name+" rejected", func(t *testing.T) {
			args := compareArgs([]map[string]any{{"id": "q-rate", "query": query()}})
			args["params"].(map[string]any)["offset_ms"] = tc.offset
			r := newModuleRig(t, "compare_past_period")
			r.start(t, args)
			a3u1RequireInvalidArgs(t, r, "offset "+fmt.Sprint(tc.offset))
		})
	}
}

// a3u1ShippedTargets reads the `targets` list of a shipped process definition.
func a3u1ShippedTargets(t *testing.T, name string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "procedures", "processes", name+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var top struct {
		Targets []string `yaml:"targets"`
	}
	if err := yaml.Unmarshal(raw, &top); err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	return top.Targets
}

func TestGRL1ShippedCallGraphDepthFromEnrich(t *testing.T) {
	// Every path from the shipped enrich root counts at most three library
	// levels (high, low, primitive) with aggregate transparent, so one level
	// stays spare below the EFR-16 cap of 4; no path skips a layer.
	maxDepth := 0
	paths := 0
	var walk func(path []string, depth int)
	walk = func(path []string, depth int) {
		module := path[len(path)-1]
		targets := a3u1ShippedTargets(t, module)
		if len(targets) == 0 {
			t.Fatalf("path %v: %s declares no targets", path, module)
		}
		for _, target := range targets {
			next := append(append([]string(nil), path...), target)
			switch {
			case module == "enrich":
				if ModuleLayers[target] != LayerHigh {
					t.Fatalf("path %v: enrich may call only high-level modules, %s is %q", next, target, ModuleLayers[target])
				}
				walk(next, depth+1)
			case ModuleLayers[module] == LayerHigh:
				if ModuleLayers[target] != LayerLow {
					t.Fatalf("path %v: high-level %s may call only low-level modules, %s is %q", next, module, target, ModuleLayers[target])
				}
				walk(next, depth+1)
			case ModuleLayers[module] == LayerLow:
				if target == "aggregate" {
					walk(next, depth) // transparent
					continue
				}
				if !strings.Contains(target, ".") {
					t.Fatalf("path %v: low-level %s may call only primitives or aggregate", next, module)
				}
				paths++
				if depth+1 > maxDepth {
					maxDepth = depth + 1
				}
				if depth+1 != 3 {
					t.Fatalf("path %v counts depth %d, want 3", next, depth+1)
				}
			case module == "aggregate":
				if !strings.Contains(target, ".") {
					t.Fatalf("path %v: aggregate sink %s is not a primitive", next, target)
				}
				paths++
				if depth+1 != 3 {
					t.Fatalf("path %v counts depth %d, want 3", next, depth+1)
				}
			default:
				t.Fatalf("path %v: %s is not a library module", next, module)
			}
		}
	}
	walk([]string{"enrich"}, 0)
	if maxDepth != 3 || paths == 0 {
		t.Fatalf("max depth = %d over %d paths, want 3 with one spare level below 4", maxDepth, paths)
	}
	for _, forbidden := range []string{"ticket_comment_once", "panel_render_attach", "panel_resolve", "aggregate"} {
		for _, target := range a3u1ShippedTargets(t, "enrich") {
			if target == forbidden {
				t.Fatalf("shipped enrich targets %s directly", forbidden)
			}
		}
	}
}
