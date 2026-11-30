package effectrt

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestGRL1LibraryDeclarationsLoad proves every shipped library module that
// declares layer and calls (GRL-1) is accepted by the closed loader and keeps
// its declarations.
func TestGRL1LibraryDeclarationsLoad(t *testing.T) {
	want := map[string]string{
		"context_alert": "high", "compare_past_period": "high", "snapshot_active_alerts": "high", "ticket_note": "high",
		"panel_resolve": "low", "panel_render_attach": "low", "query_run_summarize": "low", "alerts_query": "low", "ticket_comment_once": "low",
	}
	for module, layer := range want {
		path := filepath.Join("..", "..", "procedures", "processes", module+".yaml")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		definition, err := ParseDefinition(raw, path)
		if err != nil {
			t.Fatalf("%s: %v", module, err)
		}
		if definition.Layer != layer || len(definition.Calls) == 0 {
			t.Fatalf("%s: layer %q calls %v, want layer %s and a calls list", module, definition.Layer, definition.Calls, layer)
		}
	}
}

// TestGRL1LibraryDeclarationValidation covers the loader rules for layer and
// calls declarations.
func TestGRL1LibraryDeclarationValidation(t *testing.T) {
	const base = "kind: process\nname: m\ncallable: CALLABLE\ninitial: running\nLAYERtargets: [alerts.snapshot, aggregate]\nmax_slots: 1\nstates:\n  running:\n    start: '{\"state\":\"done\",\"data\":{},\"result\":{\"status\":\"ok\",\"output\":{}}}'\n  done: {terminal: true}\n"
	cases := []struct {
		name, callable, layer, wantErr string
	}{
		{"no declaration", "true", "", ""},
		{"valid low", "true", "layer: low\ncalls: [alerts.snapshot, aggregate]\n", ""},
		{"valid high subset", "true", "layer: high\ncalls: [aggregate]\n", ""},
		{"unknown layer", "true", "layer: mid\ncalls: [aggregate]\n", "layer must be high or low"},
		{"calls without layer", "true", "calls: [aggregate]\n", "layer must be high or low"},
		{"call outside targets", "true", "layer: low\ncalls: [youtrack.comment]\n", "is not a declared target"},
		{"duplicate call", "true", "layer: low\ncalls: [aggregate, aggregate]\n", "is duplicated"},
		{"not callable", "false", "layer: low\ncalls: [aggregate]\n", "not callable"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := strings.ReplaceAll(strings.ReplaceAll(base, "CALLABLE", tc.callable), "LAYER", tc.layer)
			_, err := ParseDefinition([]byte(raw), "m.yaml")
			if tc.wantErr == "" {
				if err != nil && strings.Contains(err.Error(), "layer") {
					t.Fatalf("valid declaration rejected: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}
