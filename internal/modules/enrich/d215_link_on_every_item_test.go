package enrich

import (
	"strings"
	"testing"
)

// Owner answer E-66 to blocker F-1065, option (a) of D-215, P-129: a
// successfully rendered panel item is handed to ticket_note with its attachment
// and its dashboard link, like a failed item (the link is kept on every item).
func TestD215SuccessfulItemKeepsLink(t *testing.T) {
	r := newEnrichRig(t, twoItemSettings(t))
	commands := startFullPlan(t, r, "SRE-D215")
	for _, command := range commands {
		r.mustRespond(command, "ok", completeOutput(command), nil, mustTime(t, "2026-11-22T10:01:00Z"))
	}
	calls := r.takeCommands()
	if len(calls) != 1 || commandModule(calls[0]) != "ticket_note" {
		t.Fatalf("note calls = %v", sortedCommandModules(calls))
	}
	item := calls[0].Args["params"].(map[string]any)["items"].([]any)[0].(map[string]any)
	link, _ := item["link"].(string)
	attachment, _ := item["attachment"].(string)
	if item["id"] != "p-flow" || attachment == "" || item["error"] != nil || !strings.Contains(link, "http://127.0.0.1:3000/d/orders") {
		t.Fatalf("successful panel item = %#v", item)
	}
}
