package enrich

import (
	"testing"
	"time"

	"github.com/askripe/aegis/internal/celenv"
	"github.com/askripe/aegis/internal/effectrt"
)

func TestENR06FirstFiringGetsFullContext(t *testing.T) {
	t.Run("pilot first firing", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-1", createdEvent("OPS-1"), mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("OPS-1")
		if record.Data["instance"] != celenv.Hex16("enr:v1:ticket-created:OPS-1") {
			t.Fatalf("instance = %v", record.Data["instance"])
		}
		plan := planFor(t, record, "full")
		requireDecision(t, record, "started", "")
		requireLogReason(t, r, "process transition", "started")
		if plan["variant"] != "full" || plan["outcome"] != nil {
			t.Fatalf("new plan = %#v", plan)
		}
		commands := r.takeCommands()
		if len(commands) != 5 {
			t.Fatalf("item calls = %v, want five", sortedCommandModules(commands))
		}
		counts := map[string]int{}
		for _, command := range commands {
			counts[commandModule(command)]++
			if command.Caller.Depth != 1 {
				t.Errorf("depth = %d", command.Caller.Depth)
			}
			window := command.Args["window"].(map[string]any)
			if number64(window["from_ms"]) != number64(plan["from_ms"]) || number64(window["to_ms"]) != number64(plan["to_ms"]) || number64(window["from_ms"]) >= number64(window["to_ms"]) {
				t.Errorf("call window differs from frozen plan window: call=%#v plan=%#v", window, plan)
			}
		}
		if counts["context_alert"] != 3 || counts["snapshot_active_alerts"] != 1 || counts["compare_past_period"] != 1 {
			t.Fatalf("call counts = %#v", counts)
		}
		r.completeCommands(commands, mustTime(t, "2026-11-22T10:01:00Z"))
		noteCommands := r.takeCommands()
		if len(noteCommands) != 1 || commandModule(noteCommands[0]) != "ticket_note" {
			t.Fatalf("fan-in calls = %v; result=%#v slots=%#v status=%s state=%s logs=%s", sortedCommandModules(noteCommands), r.requireRecord("OPS-1").Result, r.requireRecord("OPS-1").Slots, r.requireRecord("OPS-1").Status, r.requireRecord("OPS-1").State, r.logs.String())
		}
		note := noteCommands[0]
		params := note.Args["params"].(map[string]any)
		marker := "Aegis-Enrichment-ID: v1:" + record.Data["instance"].(string) + ":full"
		if params["marker"] != marker {
			t.Fatalf("marker = %v, want %s", params["marker"], marker)
		}
		if note.Args["plan_key"] != record.Data["instance"].(string)+":full" {
			t.Fatalf("plan key = %v", note.Args["plan_key"])
		}
		r.mustRespond(note, "ok", completeOutput(note), nil, mustTime(t, "2026-11-22T10:02:00Z"))
		record = r.requireRecord("OPS-1")
		requireDecision(t, record, "done", "")
		requireLogReason(t, r, "process transition", "done")
		if planFor(t, record, "full")["outcome"] != "complete" || len(record.Data["pending"].(map[string]any)) != 0 {
			t.Fatalf("completed record = %#v", record.Data)
		}
	})
}

func startFullPlan(t *testing.T, r *enrichRig, ticket string) []effectrt.Command {
	t.Helper()
	r.mustDeliver("aegis.ticket", "ticket-created:"+ticket, createdEvent(ticket), mustTime(t, "2026-11-22T10:00:00Z"))
	return r.takeCommands()
}

func finishFullPlan(t *testing.T, r *enrichRig, ticket string) {
	t.Helper()
	commands := r.takeCommands()
	if len(commands) == 0 && r.record(ticket) == nil {
		commands = startFullPlan(t, r, ticket)
	}
	if len(commands) == 0 {
		t.Fatal("no full-plan commands to complete")
	}
	r.completeCommands(commands, mustTime(t, "2026-11-22T10:01:00Z"))
	note := r.takeCommands()
	if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
		t.Fatalf("note calls = %v", sortedCommandModules(note))
	}
	r.completeCommands(note, mustTime(t, "2026-11-22T10:02:00Z"))
}

func admitAndFinishSlice(t *testing.T, r *enrichRig, ticket, id string, at time.Time, seq string) {
	t.Helper()
	r.mustDeliver("aegis.ticket.repeat", id, repeatAt(t, ticket, id, at), at)
	if planFor(t, r.requireRecord(ticket), seq)["outcome"] != nil {
		t.Fatalf("plan %s did not start", seq)
	}
	r.completePlan(ticket, at.Add(time.Minute))
}
