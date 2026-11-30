package enrich

import (
	"strings"
	"testing"
	"time"
)

// repeatReferenceSettings adds to the repeat list an Explore item and a
// comparison that reference q-rate, a query that only the full item list
// holds, and a comparison of a panel that only the full list holds.
func repeatReferenceSettings(t *testing.T) map[string]any {
	t.Helper()
	settings := cloneSettings(t, testSettings())
	family := settings["families"].(map[string]any)["f"].(map[string]any)
	family["items"] = append(family["items"].([]any),
		map[string]any{"id": "p-full", "panel": map[string]any{"dashboard": "orders", "title": "Full only"}})
	repeat := family["repeat"].(map[string]any)
	repeat["items"] = append(repeat["items"].([]any),
		map[string]any{"id": "x-rep", "explore": map[string]any{"from": "q-rate"}},
		map[string]any{"id": "c-rep", "compare": map[string]any{"offset": "24h", "items": []any{"q-rate", "p-full"}}},
	)
	return settings
}

// TestF1001RepeatReferencesResolveToFullList checks the owner answer E-53 to
// F-1001 (P-85): an explore.from or compare.items reference of a repeat.items
// entry resolves to the plan's own list first and then to the profile's full
// item list; a referenced query without its label still omits the item with
// note missing_label.
func TestF1001RepeatReferencesResolveToFullList(t *testing.T) {
	t.Run("explore and compare of full-list items run in a slice", func(t *testing.T) {
		r := newEnrichRig(t, repeatReferenceSettings(t))
		const ticket = "SRE-F1001"
		finishFullPlan(t, r, ticket)
		at := mustTime(t, "2026-11-22T11:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:"+ticket+":1", repeatAt(t, ticket, "ticket-repeat:"+ticket+":1", at), at)
		record := r.requireRecord(ticket)
		requireDecision(t, record, "started", "")
		plan := planFor(t, record, "slice-1")
		if got := strings.Join(planItemIDs(plan), ","); got != "p-flow,alerts,x-rep,c-rep" {
			t.Fatalf("slice-1 items = %s", got)
		}
		explore := findPlanItem(t, planItems(t, record, "slice-1"), "x-rep")
		link, _ := explore["link"].(string)
		if !strings.Contains(link, "/explore?left=") || !strings.Contains(link, "enrich.pilot.q-rate") {
			t.Fatalf("explore link of the repeat item = %q", link)
		}
		compare := findPlanItem(t, planItems(t, record, "slice-1"), "c-rep")
		if compare["target"] != "compare_past_period" {
			t.Fatalf("compare target = %#v", compare["target"])
		}
		refs := compare["params"].(map[string]any)["items"].([]any)
		ids := []string{}
		for _, raw := range refs {
			ids = append(ids, raw.(map[string]any)["id"].(string))
		}
		if strings.Join(ids, ",") != "q-rate,p-full" {
			t.Fatalf("compare references = %v", ids)
		}
		if len(compare["render_marks"].([]any)) != 1 {
			t.Fatalf("compare of the full-list panel holds no render mark: %#v", compare["render_marks"])
		}
		commands := r.takeCommands()
		command := commandBySlot(commands, compare["slot"].(string))
		if commandModule(command) != "compare_past_period" {
			t.Fatalf("slice commands = %v", sortedCommandModules(commands))
		}
		if got := command.Args["budget"].(map[string]any)["max_renders"]; number64(got) != 1 {
			t.Fatalf("compare render budget = %#v", got)
		}
		r.completeCommands(commands, at.Add(time.Minute))
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
			t.Fatalf("slice note = %v", sortedCommandModules(note))
		}
	})

	t.Run("a referenced full-list query without its label omits the item", func(t *testing.T) {
		r := newEnrichRig(t, repeatReferenceSettings(t))
		const ticket = "SRE-F1002"
		finishFullPlan(t, r, ticket)
		at := mustTime(t, "2026-11-22T11:00:00Z")
		event := repeatAt(t, ticket, "ticket-repeat:"+ticket+":1", at)
		delete(event["labels"].(map[string]any), "client_id")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:"+ticket+":1", event, at)
		record := r.requireRecord(ticket)
		requireDecision(t, record, "started", "")
		plan := planFor(t, record, "slice-1")
		if got := strings.Join(planItemIDs(plan), ","); got != "alerts" {
			t.Fatalf("slice-1 items = %s", got)
		}
		for _, id := range []string{"p-flow", "x-rep", "c-rep"} {
			if pending := requirePendingItem(t, record, id); pending["note"] != "missing_label" {
				t.Fatalf("omitted %s = %#v", id, pending)
			}
		}
	})
}
