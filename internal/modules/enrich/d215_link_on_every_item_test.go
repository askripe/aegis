package enrich

import (
	"strings"
	"testing"
)

// The ENR-17 item path passes dashboard links to the GRL-28 comment composer alongside successful
// attachments or text fallbacks.
func TestD215SuccessfulItemKeepsLink(t *testing.T) {
	r := newEnrichRig(t, twoItemSettings(t))
	commands := startFullPlan(t, r, "OPS-D215")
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
