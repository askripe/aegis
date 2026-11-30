package grafanalib

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// fireSlotTimer delivers the armed slot timer of the given slot to the module,
// as the scheduler does at its due time.
func (r *moduleRig) fireSlotTimer(t *testing.T, slot string) {
	t.Helper()
	record := r.record(t)
	armed := record.Slots[slot]
	if armed == nil || armed.Status != "armed" {
		t.Fatalf("%s slot %s is not armed: %#v", r.name, slot, armed)
	}
	for _, timer := range r.timers {
		if timer.Name != "slot:"+slot || timer.Gen != armed.Gen {
			continue
		}
		if err := r.engine.Handle(context.Background(), effectrt.Delivery{Subject: timer.Subject, Data: timer.Data, MsgID: timer.MsgID, StreamTime: timer.Due}); err != nil {
			t.Fatalf("fire %s slot %s timer: %v", r.name, slot, err)
		}
		return
	}
	t.Fatalf("%s slot %s gen %d has no armed timer: %#v", r.name, slot, armed.Gen, r.timers)
}

func requireExpiredItem(t *testing.T, r *moduleRig, index int) {
	t.Helper()
	item := terminalItem(t, r, index)
	class, _ := terminalError(t, item)
	if class != "expired" || item["outcome"] != "failed" {
		t.Fatalf("%s item %d = %#v, want a failed item with error class expired", r.name, index, item)
	}
}

// Owner answer E-66 to blocker F-1047, option (a) of D-206, P-127: a child call
// made with less than one second (or nothing) left before the module's
// not_after gets the timeout floor of 1 s; the runtime caps the slot deadline
// at not_after, so the slot expires at not_after instead of the transition
// failing.
func TestD206ChildTimeoutFloor(t *testing.T) {
	left := 500 * time.Millisecond
	deadline := runtimeTestTime.Add(left)

	t.Run("first transition with less than 1s left", func(t *testing.T) {
		tests := []struct {
			name, target, slot string
			args               func() map[string]any
		}{
			{"ticket_note", "ticket_comment_once", "comment", noteArgs},
			{"context_alert", "panel_resolve", "resolve", contextPanelArgs},
			{"compare_past_period", "query_run_summarize", "query", func() map[string]any {
				return compareArgs([]map[string]any{{"id": "q-rate", "query": deadlineQuery()}})
			}},
			{"snapshot_active_alerts", "alerts_query", "snapshot", deadlineAlertArgs},
			{"panel_resolve", "grafana.dashboard", "dashboard", resolveArgs},
			{"panel_render_attach", "aggregate", "render", renderArgs},
			{"query_run_summarize", "metrics.query_range", "query", func() map[string]any { return queryArgs("metrics_range") }},
			{"alerts_query", "alerts.snapshot", "snapshot", deadlineAlertArgs},
			{"ticket_comment_once", "aggregate", "comment", commentArgs},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				r := newModuleRig(t, test.name)
				r.startWithDeadline(t, test.args(), deadline)
				call := requireOneCommand(t, r, test.target, test.slot)
				requireChildDeadline(t, r, call, deadline)
			})
		}
	})

	t.Run("later transition with a negative remainder", func(t *testing.T) {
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
	})

	t.Run("ordinary module: the slot expires at not_after", func(t *testing.T) {
		r := newModuleRig(t, "panel_resolve")
		r.startWithDeadline(t, resolveArgs(), deadline)
		call := requireOneCommand(t, r, "grafana.dashboard", "dashboard")
		requireChildDeadline(t, r, call, deadline)
		r.fireSlotTimer(t, "dashboard")
		requireExpiredItem(t, r, 0)
	})

	t.Run("sequential call of compare_past_period: the slot expires at not_after", func(t *testing.T) {
		r := newModuleRig(t, "compare_past_period")
		r.startWithDeadline(t, compareArgs([]map[string]any{
			{"id": "q-one", "query": deadlineQuery()}, {"id": "q-two", "query": deadlineQuery()},
		}), deadline)
		first := requireOneCommand(t, r, "query_run_summarize", "query")
		r.reply(t, first, "ok", moduleOutput("complete", []map[string]any{outputItem("query", "query", "complete")}, 0, 1), nil)
		second := requireOneCommand(t, r, "query_run_summarize", "query")
		requireChildDeadline(t, r, second, deadline)
		r.fireSlotTimer(t, "query")
		requireExpiredItem(t, r, 1)
	})
}
