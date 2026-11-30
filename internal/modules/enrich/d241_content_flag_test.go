package enrich

import (
	"strings"
	"testing"
)

// TestD241ContentFlagPostsLinksAndAnsweredQueries pins the owner answer E-80
// to blocker F-1215 (option (a) of D-241, F-1216, P-162): enrich's own
// content flag counts a
// link or Explore item and an answered query or active-alerts item with no
// text and no attachment, so a plan of only link items, or of one query that
// answered only «no data», calls ticket_note and posts its comment. P-124
// reads «content» as text or attachment for ticket_note's cut only.
func TestD241ContentFlagPostsLinksAndAnsweredQueries(t *testing.T) {
	t.Run("a links-only plan posts its links", func(t *testing.T) {
		r := newEnrichRig(t, linkOnlySettings(t))
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-D241a", createdEvent("SRE-D241a"), mustTime(t, "2026-11-22T10:00:00Z"))
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
			t.Fatalf("links-only plan commands = %v", sortedCommandModules(note))
		}
		items := note[0].Args["params"].(map[string]any)["items"].([]any)
		if len(items) != 1 {
			t.Fatalf("note items = %#v", items)
		}
		item := items[0].(map[string]any)
		if item["id"] != "l-svc" || item["text"] != "" || item["attachment"] != "" ||
			!strings.Contains(item["link"].(string), "http://127.0.0.1:3000/d/orders") {
			t.Fatalf("link item = %#v", item)
		}
		r.completeCommands(note, mustTime(t, "2026-11-22T10:01:00Z"))
		record := r.requireRecord("SRE-D241a")
		if outcome := planFor(t, record, "full")["outcome"]; outcome != "complete" {
			t.Fatalf("links-only plan outcome = %#v, want complete", outcome)
		}
		requireDecision(t, record, "done", "")
	})

	t.Run("a query answering only no data posts its comment", func(t *testing.T) {
		r := newEnrichRig(t, queryOnlySettings(t))
		commands := startFullPlan(t, r, "SRE-D241b")
		if len(commands) != 1 {
			t.Fatalf("query-only plan commands = %v", sortedCommandModules(commands))
		}
		output := map[string]any{"outcome": "complete", "items": []any{map[string]any{
			"key": "q-rate", "kind": "query", "outcome": "complete", "note": "no data"}},
			"cost": map[string]any{"renders": 0, "calls": 1}}
		r.mustRespond(commands[0], "ok", output, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		pending := requirePendingItem(t, r.requireRecord("SRE-D241b"), "q-rate")
		if pending["content"] != true || pending["text"] != "" {
			t.Fatalf("answered query entry = %#v, want content true with no text", pending)
		}
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
			t.Fatalf("no-data plan commands = %v", sortedCommandModules(note))
		}
		item := note[0].Args["params"].(map[string]any)["items"].([]any)[0].(map[string]any)
		if item["id"] != "q-rate" || item["note"] != "no data" || item["text"] != "" {
			t.Fatalf("no-data item = %#v", item)
		}
		r.completeCommands(note, mustTime(t, "2026-11-22T10:02:00Z"))
		requireDecision(t, r.requireRecord("SRE-D241b"), "done", "")
	})
}
