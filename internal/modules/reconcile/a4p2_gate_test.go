package reconcile

import (
	"encoding/json"
	"strings"
	"testing"
)

// declinedOutcomeScopes returns the scope member of every "reconcile declined"
// domain outcome entry with the given reason, in log order. An entry without a
// scope member yields nil.
func declinedOutcomeScopes(logs, reason string) []any {
	scopes := []any{}
	for _, line := range strings.Split(logs, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry["msg"] == "reconcile declined" && entry["reason"] == reason {
			scopes = append(scopes, entry["scope"])
		}
	}
	return scopes
}

// TestRCN12DeclineLogsTheCheckedRequestScope pins F-1073: a decline of a
// request whose scope passes the start-key grammar stores and logs that scope,
// also on a gate record that did not exist before the request.
func TestRCN12DeclineLogsTheCheckedRequestScope(t *testing.T) {
	for _, test := range []struct {
		name    string
		request map[string]any
		reason  string
		scope   string
	}{
		{name: "bad_mode on a new record", request: map[string]any{"scope": "ABC-12", "mode": "bogus", "by": "x"},
			reason: "bad_mode", scope: "ABC-12"},
		{name: "force_values_required on a new record", request: map[string]any{"scope": "SRE-5", "mode": "force", "by": "cli"},
			reason: "force_values_required", scope: "SRE-5"},
		{name: "bad_payload with a valid scope", request: map[string]any{"scope": "OPS-7", "by": ""},
			reason: "bad_payload", scope: "OPS-7"},
		{name: "bad_mode on the all record", request: map[string]any{"scope": "all", "mode": "repair", "by": "cli"},
			reason: "bad_mode", scope: "all"},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t, "reconcile_gate", nil, nil)
			if err := rig.start("aegis.reconcile.request", "req:declined", test.request); err != nil {
				t.Fatal(err)
			}
			waitForMalformedRequestCondition(t, test.reason+" outcome", func() bool {
				return countTestOutcomes(rig.logs.String(), "reconcile declined", test.reason) == 1
			})
			if got := declinedOutcomeScopes(rig.logs.String(), test.reason); len(got) != 1 || got[0] != test.scope {
				t.Fatalf("reconcile declined %s logged scopes %#v, want [%q]\n%s", test.reason, got, test.scope, rig.logs.String())
			}
			record := rig.record(test.scope)
			if record.State != "idle" || record.Data["scope"] != test.scope {
				t.Fatalf("declined gate record %s = state %s data %#v, want idle with scope %q", test.scope, record.State, record.Data, test.scope)
			}
			if runs := rig.publicationsFor("aegis.reconcile.run"); len(runs) != 0 {
				t.Fatalf("declined request published a run: %#v", runs)
			}
		})
	}
}

// TestRCN12BadScopeDeclineLogsBadScope pins F-1052 (owner answer E-68 to
// blocker F-1051, option (a) of D-208, P-133): a decline on the __bad_scope__
// gate record logs and stores the scope __bad_scope__, never all.
func TestRCN12BadScopeDeclineLogsBadScope(t *testing.T) {
	for _, request := range []map[string]any{
		{"scope": "SRE:12", "by": "cli"},
		{"by": "cli"},
		{"scope": 12, "by": "cli"},
		{"scope": "SRE:12", "mode": "repair", "by": "cli"},
	} {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		if err := rig.start("aegis.reconcile.request", "req:bad-scope", request); err != nil {
			t.Fatal(err)
		}
		waitForMalformedRequestCondition(t, "bad_payload outcome", func() bool {
			return countTestOutcomes(rig.logs.String(), "reconcile declined", "bad_payload") == 1
		})
		if got := declinedOutcomeScopes(rig.logs.String(), "bad_payload"); len(got) != 1 || got[0] != "__bad_scope__" {
			t.Fatalf("request %#v logged scopes %#v, want [__bad_scope__]\n%s", request, got, rig.logs.String())
		}
		if record := rig.record("__bad_scope__"); record.Data["scope"] != "__bad_scope__" {
			t.Fatalf("request %#v stored gate data %#v, want scope __bad_scope__", request, record.Data)
		}
		if strings.Contains(rig.logs.String(), `"scope":"all"`) {
			t.Fatalf("request %#v logged scope all:\n%s", request, rig.logs.String())
		}
	}
}
