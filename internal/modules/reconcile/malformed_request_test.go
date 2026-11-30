package reconcile

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

// waitForMalformedRequestCondition bounds every observation that may depend on
// an engine delivery, command answer, publication, or timer transition.
func waitForMalformedRequestCondition(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func runWatchTimers(rig *testRig) map[string]effectrt.Timer {
	rig.mu.Lock()
	defer rig.mu.Unlock()
	out := map[string]effectrt.Timer{}
	for id, timer := range rig.timers {
		if timer.Name == "run_watch" {
			out[id] = timer
		}
	}
	return out
}

func TestRCN1MalformedRequestsDeclineBadPayload(t *testing.T) {
	validReply := func() map[string]any {
		return map[string]any{"source": "youtrack", "issue": "SRE-77", "comment_id": "8-9"}
	}
	for _, test := range []struct {
		name      string
		request   any
		key       string
		wantReply bool
	}{
		{name: "Missing scope", request: map[string]any{"by": "cli"}, key: "__bad_scope__"},
		{name: "Non-string scope", request: map[string]any{"scope": 12, "by": "cli"}, key: "__bad_scope__"},
		{name: "Empty scope", request: map[string]any{"scope": "", "by": "cli"}, key: "__bad_scope__"},
		{name: "Colon scope", request: map[string]any{"scope": "SRE:12", "by": "cli", "reply_to": validReply()}, key: "__bad_scope__", wantReply: true},
		{name: "Extra hyphen", request: map[string]any{"scope": "SRE-12-extra", "by": "cli"}, key: "__bad_scope__"},
		{name: "Missing project", request: map[string]any{"scope": "-12", "by": "cli"}, key: "__bad_scope__"},
		{name: "Missing issue number", request: map[string]any{"scope": "SRE-", "by": "cli"}, key: "__bad_scope__"},
		{name: "Lowercase project", request: map[string]any{"scope": "sre-12", "by": "cli"}, key: "__bad_scope__"},
		{name: "Digit starts project", request: map[string]any{"scope": "1SRE-12", "by": "cli"}, key: "__bad_scope__"},
		{name: "Underscore starts project", request: map[string]any{"scope": "_SRE-12", "by": "cli"}, key: "__bad_scope__"},
		{name: "Project punctuation", request: map[string]any{"scope": "S.RE-12", "by": "cli"}, key: "__bad_scope__"},
		{name: "Non-numeric issue number", request: map[string]any{"scope": "SRE-12a", "by": "cli"}, key: "__bad_scope__"},
		{name: "Issue number too long", request: map[string]any{"scope": "SRE-1234567890", "by": "cli"}, key: "__bad_scope__"},
		{name: "Missing by", request: map[string]any{"scope": "all"}, key: "all"},
		{name: "Non-string by", request: map[string]any{"scope": "all", "by": 7}, key: "all"},
		{name: "Empty by replies", request: map[string]any{"scope": "all", "by": "", "reply_to": validReply()}, key: "all", wantReply: true},
		{name: "Scalar reply_to", request: map[string]any{"scope": "all", "by": "cli", "reply_to": "SRE-77"}, key: "all"},
		{name: "Reply without issue", request: map[string]any{"scope": "all", "by": "cli", "reply_to": map[string]any{"source": "youtrack"}}, key: "all"},
		{name: "Non-string reply issue", request: map[string]any{"scope": "all", "by": "cli", "reply_to": map[string]any{"issue": 77}}, key: "all"},
		{name: "Empty reply issue", request: map[string]any{"scope": "all", "by": "cli", "reply_to": map[string]any{"issue": ""}}, key: "all"},
		{name: "Bad payload precedes bad mode", request: map[string]any{"scope": "SRE:12", "mode": "repair", "by": "cli"}, key: "__bad_scope__"},
		{name: "Bad payload precedes force values", request: map[string]any{"scope": "all", "mode": "force", "by": ""}, key: "all"},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t, "reconcile_gate", nil, nil)
			if err := rig.start("aegis.reconcile.request", "req:malformed", test.request); err != nil {
				t.Fatal(err)
			}
			waitForMalformedRequestCondition(t, "bad_payload outcome", func() bool {
				return countTestOutcomes(rig.logs.String(), "reconcile declined", "bad_payload") == 1
			})
			if runs := rig.publicationsFor("aegis.reconcile.run"); len(runs) != 0 {
				t.Fatalf("malformed request published a run: %#v", runs)
			}
			if timers := runWatchTimers(rig); len(timers) != 0 {
				t.Fatalf("malformed request armed run_watch: %#v", timers)
			}
			comments := rig.commandsFor("youtrack.comment")
			if test.wantReply {
				if len(comments) != 1 || comments[0].Args["issue"] != "SRE-77" ||
					comments[0].Args["text"] != "Reconciliation declined: bad_payload." {
					t.Fatalf("bad_payload reply = %#v", comments)
				}
			} else if len(comments) != 0 {
				t.Fatalf("malformed reply_to produced a reply: %#v", comments)
			}
			record := rig.record(test.key)
			if record.Status == "failed" || record.Class == "transition_error" || record.State != "idle" {
				t.Fatalf("malformed request damaged gate %s: %#v", test.key, record)
			}
			if got := declinedOutcomeScopes(rig.logs.String(), "bad_payload"); len(got) != 1 || got[0] != test.key || record.Data["scope"] != test.key {
				t.Fatalf("bad_payload decline logged scopes %#v and stored %#v, want scope %q", got, record.Data["scope"], test.key)
			}
			if strings.Contains(rig.logs.String(), "transition_error") {
				t.Fatalf("malformed request caused a CEL transition error: %s", rig.logs.String())
			}
		})
	}
}

func TestRCN1ScopeGrammarAcceptsAllAndPRIM14Issues(t *testing.T) {
	longProject := strings.Repeat("A", 40) + "_9"
	for _, scope := range []string{"all", "SRE-12", "A-0", "A1_2-000000001", longProject + "-123456789"} {
		t.Run(scope, func(t *testing.T) {
			rig := newTestRig(t, "reconcile_gate", nil, nil)
			request := map[string]any{"scope": scope, "mode": "report", "by": "cli"}
			if err := rig.start("aegis.reconcile.request", "req:valid", request); err != nil {
				t.Fatal(err)
			}
			waitForMalformedRequestCondition(t, "valid run publication", func() bool {
				return len(rig.publicationsFor("aegis.reconcile.run")) == 1
			})
			runs := rig.publicationsFor("aegis.reconcile.run")
			body := decodeTestObject(t, runs[0].data)
			if body["scope"] != scope || body["run"] != scope+":req:valid" || body["by"] != "cli" {
				t.Fatalf("valid scope produced run %#v", body)
			}
			if got := countTestOutcomes(rig.logs.String(), "reconcile declined", "bad_payload"); got != 0 {
				t.Fatalf("valid scope was declined: %s", rig.logs.String())
			}
			if timers := runWatchTimers(rig); len(timers) != 1 {
				t.Fatalf("valid request has %d run_watch timers, want one", len(timers))
			}
		})
	}
}

func TestRCN2MalformedRequestPreservesValidGate(t *testing.T) {
	rig := newTestRig(t, "reconcile_gate", nil, nil)
	if err := rig.start("aegis.reconcile.request", "req:before", map[string]any{"scope": "all", "mode": "report", "by": "cli"}); err != nil {
		t.Fatal(err)
	}
	waitForMalformedRequestCondition(t, "initial valid run", func() bool {
		return len(rig.publicationsFor("aegis.reconcile.run")) == 1
	})
	before := rig.record("all")
	beforeTimers := runWatchTimers(rig)
	if len(beforeTimers) != 1 {
		t.Fatalf("initial request has run_watch timers %#v", beforeTimers)
	}

	bad := map[string]any{"scope": "all", "mode": "force", "by": "",
		"reply_to": map[string]any{"source": "youtrack", "issue": "SRE-77"}}
	if err := rig.start("aegis.reconcile.request", "req:bad", bad); err != nil {
		t.Fatal(err)
	}
	waitForMalformedRequestCondition(t, "bad_payload ahead of already_running", func() bool {
		return countTestOutcomes(rig.logs.String(), "reconcile declined", "bad_payload") == 1
	})
	after := rig.record("all")
	if after.Status == "failed" || after.State != before.State || after.Data["running"] != before.Data["running"] ||
		after.Data["run_deadline_ms"] != before.Data["run_deadline_ms"] {
		t.Fatalf("malformed request changed the valid running gate: before=%#v after=%#v", before, after)
	}
	if fmt.Sprint(runWatchTimers(rig)) != fmt.Sprint(beforeTimers) {
		t.Fatalf("malformed request changed run_watch: before=%#v after=%#v", beforeTimers, runWatchTimers(rig))
	}
	if got := countTestOutcomes(rig.logs.String(), "reconcile declined", "already_running"); got != 0 {
		t.Fatalf("malformed request reached already_running: %s", rig.logs.String())
	}
	if runs := rig.publicationsFor("aegis.reconcile.run"); len(runs) != 1 {
		t.Fatalf("malformed request started another run: %#v", runs)
	}

	if err := rig.start("aegis.sig.reconcile_gate", "finished:before", map[string]any{
		"run": before.Data["running"], "finished_at": rig.now,
	}); err != nil {
		t.Fatal(err)
	}
	rig.now = rig.now.Add(11 * time.Minute)
	if err := rig.start("aegis.reconcile.request", "req:after", map[string]any{"scope": "all", "mode": "report", "by": "cli"}); err != nil {
		t.Fatal(err)
	}
	waitForMalformedRequestCondition(t, "valid run after malformed request", func() bool {
		return len(rig.publicationsFor("aegis.reconcile.run")) == 2
	})
	if gate := rig.record("all"); gate.Status == "failed" || gate.Data["running"] != "all:req:after" {
		t.Fatalf("gate did not accept the following valid request: %#v", gate)
	}
}

func TestRCN1RunRequiresNonEmptyBy(t *testing.T) {
	rig := newTestRig(t, "reconcile", nil, nil)
	run := testRun("report")
	run["by"] = ""
	if err := rig.start("aegis.reconcile.run", "rcn-run:all:empty-by", run); err != nil {
		t.Fatal(err)
	}
	waitForMalformedRequestCondition(t, "run bad_payload decline", func() bool {
		return strings.Contains(rig.logs.String(), "declined:bad_payload")
	})
	key := "proc.reconcile." + effectrt.ProcessID("reconcile", "all:req-1")
	if _, err := rig.proc.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("empty-by run created a process record: %v", err)
	}
	if calls := rig.commandsFor("store.scan"); len(calls) != 0 {
		t.Fatalf("empty-by run armed links collection: %#v", calls)
	}
	for _, subject := range []string{"aegis.effect.recheck.youtrack", "aegis.sig.ticket", "aegis.in.youtrack.state"} {
		if publications := rig.publicationsFor(subject); len(publications) != 0 {
			t.Fatalf("empty-by run published on %s: %#v", subject, publications)
		}
	}

	valid := newTestRig(t, "reconcile", newTestFixtures(), nil)
	control := testRun("report")
	control["by"] = "operator"
	if err := valid.start("aegis.reconcile.run", "rcn-run:all:valid-by", control); err != nil {
		t.Fatal(err)
	}
	waitForMalformedRequestCondition(t, "valid control run completion", func() bool {
		return valid.record("all:req-1").State == "finished"
	})
	calls := valid.commandsFor("store.scan")
	if len(calls) == 0 || calls[0].Args["bucket_alias"] != "data" || calls[0].Args["prefix"] != "link." {
		t.Fatalf("valid control did not arm links collection: %#v", calls)
	}
	if record := valid.record("all:req-1"); record.Data["by"] != "operator" {
		t.Fatalf("valid control lost by: %#v", record.Data)
	}
	if strings.Contains(valid.logs.String(), "bad_payload") {
		t.Fatalf("valid control was declined: %s", valid.logs.String())
	}
}
