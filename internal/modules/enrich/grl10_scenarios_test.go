package enrich

import "testing"

// TestGRL10ScenariosOnRealEngine asserts the GRL-10 branches that only the
// uncalled grafanalib helpers covered before, on the real enrich engine and
// its CEL: the "All"/empty rejection of a required variable (the panel item
// leaves the plan while the query item remains, and the comment notes the
// omission with missing_label), the dropped-label rule (a label dropped for
// size, labels_truncated, is treated as absent) and the constant "default"
// (a var declared as a constant never goes missing).

func TestGRL10ScenariosOnRealEngine(t *testing.T) {
	t.Run("required All value keeps the item out and the comment notes missing_label", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		event := createdEvent("OPS-GRL10-ALL")
		event["labels"].(map[string]any)["client_id"] = "All"
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-GRL10-ALL", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("OPS-GRL10-ALL")
		// Other items remain, so the plan is created rather than skipped.
		requireDecision(t, record, "started", "")
		if got := planItemIDs(planFor(t, record, "full")); len(got) != 1 || got[0] != "q-rate" {
			t.Fatalf("plan items = %v, want only the surviving query item", got)
		}
		commands := r.takeCommands()
		if len(commands) != 1 || commandModule(commands[0]) != "context_alert" {
			t.Fatalf("calls = %v, want only the surviving query item's call", sortedCommandModules(commands))
		}
		params := commands[0].Args["params"].(map[string]any)
		item := params["item"].(map[string]any)
		if _, isPanel := item["panel"]; isPanel {
			t.Fatalf("the rejected panel armed a call: %#v", item)
		}
		// The omitted item is carried in pending with the missing_label note.
		pending := requirePendingItem(t, record, "p-flow")
		if pending["note"] != "missing_label" || pending["text"] != "" {
			t.Fatalf("omitted panel pending = %#v", pending)
		}
		r.completeCommands(commands, mustTime(t, "2026-11-22T10:01:00Z"))
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
			t.Fatalf("note calls = %v", sortedCommandModules(note))
		}
		omitted := noteItemByID(t, note[0], "p-flow")
		if omitted["note"] != "missing_label" || omitted["text"] != "" {
			t.Fatalf("comment does not note the omitted item with missing_label: %#v", omitted)
		}
	})

	t.Run("required empty value keeps the item out", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		event := createdEvent("OPS-GRL10-EMPTY")
		event["labels"].(map[string]any)["client_id"] = ""
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-GRL10-EMPTY", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("OPS-GRL10-EMPTY")
		requireDecision(t, record, "started", "")
		if got := planItemIDs(planFor(t, record, "full")); len(got) != 1 || got[0] != "q-rate" {
			t.Fatalf("plan items = %v, want only the surviving query item", got)
		}
		pending := requirePendingItem(t, record, "p-flow")
		if pending["note"] != "missing_label" || pending["text"] != "" {
			t.Fatalf("empty required value pending = %#v", pending)
		}
	})

	t.Run("label dropped for size is treated as absent", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		event := createdEvent("OPS-GRL10-DROPPED")
		delete(event["labels"].(map[string]any), "client_id")
		event["labels_truncated"] = true
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-GRL10-DROPPED", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("OPS-GRL10-DROPPED")
		requireDecision(t, record, "skipped", "missing_label")
		if plans := record.Data["plans"].(map[string]any); len(plans) != 0 {
			t.Fatalf("dropped label left plans: %#v", plans)
		}
		requireNoNewCommands(t, r)
	})

	t.Run("constant var is the default that never goes missing", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		family["vars"].(map[string]any)["client_id"] = "fixed-client"
		items := family["items"].([]any)
		family["items"] = []any{items[0], items[5]}
		family["repeat"].(map[string]any)["items"] = family["items"]
		r := newEnrichRig(t, settings)
		event := createdEvent("OPS-GRL10-CONST")
		delete(event["labels"].(map[string]any), "client_id")
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-GRL10-CONST", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("OPS-GRL10-CONST")
		requireDecision(t, record, "started", "")
		for _, raw := range planFor(t, record, "full")["items"].([]any) {
			if item := raw.(map[string]any); item["note"] == "missing_label" {
				t.Fatalf("a constant var produced a missing_label note: %#v", item)
			}
		}
		if commands := r.takeCommands(); len(commands) != 1 {
			t.Fatalf("constant var calls = %v, want the panel render", sortedCommandModules(commands))
		}
	})
}
