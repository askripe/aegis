package grafanalib

import (
	"strings"
	"testing"
)

// Owner answer E-66 to blocker F-1065, option (a) of D-215, P-129: the comment
// part of a successfully rendered panel item ends with its dashboard link.
func TestD215SuccessfulItemPartEndsWithLink(t *testing.T) {
	args := noteArgs()
	args["params"].(map[string]any)["items"] = []any{
		map[string]any{"id": "p-flow", "title": "Order flow", "attachment": "aegis-0123456789abcdef-p-flow.png", "link": "https://grafana.example/d/orders?viewPanel=7"},
		map[string]any{"id": "q-latency", "title": "Latency", "text": "first=1 last=2 points=3"},
	}
	text := noteText(t, args)
	want := "\nOrder flow\n![Order flow](attachment:aegis-0123456789abcdef-p-flow.png)\nhttps://grafana.example/d/orders?viewPanel=7\nLatency\n"
	if !strings.Contains(text, want) {
		t.Fatalf("successful panel part does not end with its link: %q", text)
	}
}
