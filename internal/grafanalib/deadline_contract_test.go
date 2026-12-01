package grafanalib

import (
	"testing"
	"time"
)

func deadlineQuery() map[string]any {
	return map[string]any{
		"template_id": "enrich.p1.q-rate", "datasource": "vm", "kind": "metrics_range",
		"matchers": map[string]any{"pod": "a-1"}, "params": map[string]any{}, "step_s": int64(60),
	}
}

func deadlineAlertArgs() map[string]any {
	return libraryArgs(map[string]any{
		"matchers":   map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary", "category": "router"},
		"datasource": "vm",
	})
}

func requireChildDeadline(t *testing.T, r *moduleRig, call publishedCommand, want time.Time) {
	t.Helper()
	got, err := time.Parse(time.RFC3339Nano, call.Command.NotAfter)
	if err != nil {
		t.Fatalf("child not_after %q: %v", call.Command.NotAfter, err)
	}
	if !got.Equal(want) {
		t.Fatalf("%s.%s not_after = %s, want %s", r.name, call.Command.Caller.Slot, got, want)
	}
	record := r.record(t)
	if record.Invocation == nil {
		t.Fatalf("%s lost its invocation", r.name)
	}
	invocationDeadline, err := time.Parse(time.RFC3339Nano, record.Invocation.NotAfter)
	if err != nil || !invocationDeadline.Equal(want) {
		t.Fatalf("%s persisted invocation deadline = %q, want %s", r.name, record.Invocation.NotAfter, want)
	}
	slot := record.Slots[call.Command.Caller.Slot]
	if slot == nil || !slot.Deadline.Equal(want) {
		t.Fatalf("%s slot %s deadline = %#v, want %s", r.name, call.Command.Caller.Slot, slot, want)
	}
}

func TestD163LibraryFirstTransitionDeadlines(t *testing.T) {
	deadline := runtimeTestTime.Add(10 * time.Minute)
	tests := []struct {
		name           string
		target         string
		slot           string
		maxTransitions int
		args           func() map[string]any
	}{
		{"ticket_note", "ticket_comment_once", "comment", 8, noteArgs},
		{"context_alert", "panel_resolve", "resolve", 10, contextPanelArgs},
		{"compare_past_period", "query_run_summarize", "query", 200, func() map[string]any {
			return compareArgs([]map[string]any{{"id": "q-rate", "query": deadlineQuery()}})
		}},
		{"snapshot_active_alerts", "alerts_query", "snapshot", 8, deadlineAlertArgs},
		{"panel_resolve", "grafana.dashboard", "dashboard", 8, resolveArgs},
		{"panel_render_attach", "aggregate", "render", 10, renderArgs},
		{"query_run_summarize", "metrics.query_range", "query", 8, func() map[string]any { return queryArgs("metrics_range") }},
		{"alerts_query", "alerts.snapshot", "snapshot", 8, deadlineAlertArgs},
		{"ticket_comment_once", "aggregate", "comment", 8, commentArgs},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := newModuleRig(t, test.name)
			if r.def.MaxLifetime != 15*time.Minute || r.def.MaxTransitions != test.maxTransitions {
				t.Fatalf("lifetime/transitions = %s/%d", r.def.MaxLifetime, r.def.MaxTransitions)
			}
			r.startWithDeadline(t, test.args(), deadline)
			call := requireOneCommand(t, r, test.target, test.slot)
			requireChildDeadline(t, r, call, deadline)
		})
	}
}

func TestD163LibraryLaterTransitionDeadlines(t *testing.T) {
	deadline := runtimeTestTime.Add(10 * time.Minute)
	t.Run("context alert render", func(t *testing.T) {
		r := newModuleRig(t, "context_alert")
		r.startWithDeadline(t, contextPanelArgs(), deadline)
		resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
		resolved := outputItem("panel", "panel", "complete")
		resolved["text"] = `{"uid":"dash","panel_id":17,"title":"T"}`
		r.reply(t, resolve, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
		render := requireOneCommand(t, r, "panel_render_attach", "render")
		requireChildDeadline(t, r, render, deadline)
	})

	t.Run("comparison resolved panel render", func(t *testing.T) {
		r := newModuleRig(t, "compare_past_period")
		r.startWithDeadline(t, compareArgs([]map[string]any{
			{"id": "p-one", "panel": map[string]any{"dashboard": "dash", "title": "One"}, "attachment": "one.png"},
		}), deadline)
		resolve := requireOneCommand(t, r, "panel_resolve", "resolve")
		resolved := outputItem("panel", "panel", "complete")
		resolved["text"] = `{"uid":"dash","panel_id":1,"title":"One"}`
		r.reply(t, resolve, "ok", moduleOutput("complete", []map[string]any{resolved}, 0, 1), nil)
		render := requireOneCommand(t, r, "panel_render_attach", "render")
		requireChildDeadline(t, r, render, deadline)
	})

	t.Run("comparison next item", func(t *testing.T) {
		r := newModuleRig(t, "compare_past_period")
		r.startWithDeadline(t, compareArgs([]map[string]any{
			{"id": "q-one", "query": deadlineQuery()}, {"id": "q-two", "query": deadlineQuery()},
		}), deadline)
		first := requireOneCommand(t, r, "query_run_summarize", "query")
		r.reply(t, first, "ok", moduleOutput("complete", []map[string]any{outputItem("query", "query", "complete")}, 0, 1), nil)
		second := requireOneCommand(t, r, "query_run_summarize", "query")
		requireChildDeadline(t, r, second, deadline)
	})

	t.Run("panel attachment", func(t *testing.T) {
		r := newModuleRig(t, "panel_render_attach")
		r.startWithDeadline(t, renderArgs(), deadline)
		render := requireOneCommand(t, r, "aggregate", "render")
		r.reply(t, render, "ok", map[string]any{"outcome": "ok", "external_id": map[string]any{"key": "render/a.png"}}, nil)
		attach := requireOneCommand(t, r, "youtrack.attach", "attach")
		requireChildDeadline(t, r, attach, deadline)
	})
}

func TestD175BacklogCommitDeadlineClamp(t *testing.T) {
	deadline := runtimeTestTime.Add(10 * time.Minute)
	commitAt := runtimeTestTime.Add(5 * time.Minute)
	r := newModuleRigAt(t, "panel_resolve", commitAt, runtimeTestTime)
	r.startWithDeadline(t, resolveArgs(), deadline)
	call := requireOneCommand(t, r, "grafana.dashboard", "dashboard")
	requireChildDeadline(t, r, call, deadline)
	slot := r.record(t).Slots["dashboard"]
	if !slot.CommitAt.Equal(commitAt) {
		t.Fatalf("commitAt = %s, want backlog clock %s", slot.CommitAt, commitAt)
	}
	if unclamped := slot.CommitAt.Add(deadline.Sub(runtimeTestTime)); !unclamped.After(deadline) {
		t.Fatalf("test did not create an unclamped overrun: %s", unclamped)
	}
}
