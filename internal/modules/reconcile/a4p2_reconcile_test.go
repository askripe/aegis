package reconcile

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

func requireStopped(t *testing.T, what string, got any, at, reason string) {
	t.Helper()
	want := map[string]any{"at": at, "reason": reason}
	if at == "" {
		if got != nil {
			t.Fatalf("%s stopped = %#v, want null", what, got)
		}
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s stopped = %#v, want %#v", what, got, want)
	}
}

func endlessPages(prefix string) func(effectrt.Command, *testRig) (testEffectResult, bool) {
	return func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
		if command.Args["prefix"] != prefix {
			return testEffectResult{}, false
		}
		return testEffectResult{output: map[string]any{"outcome": "page", "items": []any{}, "next_cursor": "more"}}, true
	}
}

// TestF1068PartialReportNamesWhereCollectionStopped pins F-1068 (owner
// answer E-68 to blocker F-1067, option (a') of D-216, P-136): a cut
// collection carries stopped {at, reason} in the result, the stored report,
// the report event and the reply text; a stop before the done. scan ends
// reports no sent_no_done; a complete run carries stopped null.
func TestF1068PartialReportNamesWhereCollectionStopped(t *testing.T) {
	oldSent := map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1",
		"sent_at": testBaseTime.Add(-7200000000000).UnixMilli()}

	t.Run("a cut at scan_done reports no sent_no_done", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c1", oldSent)
		fixtures.scanHook = endlessPages("done.")
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
			t.Fatal(err)
		}
		record := rig.record("all:req-1")
		if record.State != "finished" || record.Result["partial"] != true {
			t.Fatalf("cut run did not finish partial: state=%s result=%#v", record.State, record.Result)
		}
		requireStopped(t, "result", record.Result["stopped"], "scan_done", "collection_budget")
		counts, _ := record.Result["counts"].(map[string]any)
		if fmt.Sprint(counts["sent_no_done"]) != "0" {
			t.Fatalf("a cut before the end of the done. scan counted sent_no_done: %#v", counts)
		}
		report := fixtures.objects["reconcile/all:req-1.json"]
		requireStopped(t, "stored report", report.content["stopped"], "scan_done", "collection_budget")
		if findings := reportFindings(t, fixtures, "sent_no_done"); len(findings) != 0 {
			t.Fatalf("stored report lists sent_no_done from unread done pages: %#v", findings)
		}
		event := requireOneReportEvent(t, rig)
		requireStopped(t, "report event", event["stopped"], "scan_done", "collection_budget")
		comments := rig.commandsFor("youtrack.comment")
		if len(comments) != 1 || !strings.Contains(comments[0].Args["text"].(string), "; collection stopped at scan_done (collection_budget)") {
			t.Fatalf("reply does not name where collection stopped: %#v", comments)
		}
	})

	t.Run("a cut after the done. scan keeps sent_no_done", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c1", oldSent)
		fixtures.scanHook = endlessPages("proc.command.")
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		record := rig.record("all:req-1")
		requireStopped(t, "result", record.Result["stopped"], "scan_commands", "collection_budget")
		counts, _ := record.Result["counts"].(map[string]any)
		if fmt.Sprint(counts["sent_no_done"]) != "1" {
			t.Fatalf("a cut after the done. scan lost the sent_no_done finding: %#v", counts)
		}
	})

	t.Run("a cut force run carries stopped through the repairs report", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c1", oldSent)
		fixtures.scanHook = endlessPages("done.")
		rig := newTestRig(t, "reconcile", fixtures, nil)
		run := testRun("force")
		run["reply_to"] = map[string]any{"source": "youtrack", "issue": "SRE-1", "comment_id": "8-9"}
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", run); err != nil {
			t.Fatal(err)
		}
		record := rig.record("all:req-1")
		if record.State != "finished" {
			t.Fatalf("force run state %s result %#v", record.State, record.Result)
		}
		requireStopped(t, "force result", record.Result["stopped"], "scan_done", "collection_budget")
		repairs := fixtures.objects["reconcile/all:req-1.repairs.json"]
		requireStopped(t, "repairs report", repairs.content["stopped"], "scan_done", "collection_budget")
		if rechecks := rig.publicationsFor("aegis.effect.recheck.youtrack"); len(rechecks) != 0 {
			t.Fatalf("a cut force run rechecked a send whose done. page was not read: %#v", rechecks)
		}
		comments := rig.commandsFor("youtrack.comment")
		if len(comments) != 1 || !strings.Contains(comments[0].Args["text"].(string), "; collection stopped at scan_done (collection_budget)") {
			t.Fatalf("force reply does not name where collection stopped: %#v", comments)
		}
	})

	t.Run("a complete run carries stopped null", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c1", oldSent)
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
			t.Fatal(err)
		}
		record := rig.record("all:req-1")
		if record.State != "finished" {
			t.Fatalf("run state %s", record.State)
		}
		if stopped, present := record.Result["stopped"]; !present || stopped != nil {
			t.Fatalf("complete result stopped = %#v (present %v), want null", stopped, present)
		}
		report := fixtures.objects["reconcile/all:req-1.json"]
		if stopped, present := report.content["stopped"]; !present || stopped != nil {
			t.Fatalf("complete stored report stopped = %#v (present %v), want null", stopped, present)
		}
		counts, _ := record.Result["counts"].(map[string]any)
		if fmt.Sprint(counts["sent_no_done"]) != "1" {
			t.Fatalf("complete run lost the sent_no_done finding: %#v", counts)
		}
		comments := rig.commandsFor("youtrack.comment")
		if len(comments) != 1 || strings.Contains(comments[0].Args["text"].(string), "collection stopped") {
			t.Fatalf("complete run reply names a stop: %#v", comments)
		}
	})
}

// TestF1054SecondSendSettlesBeforeTheRunEnds pins F-1054 (owner answer E-68 to
// blocker F-1053, option (b) of D-209, P-134): when one of two sends fails
// definitely while the other is pending, the run stays in sinks and finishes
// partial with the first failure only after the other send has settled.
func TestF1054SecondSendSettlesBeforeTheRunEnds(t *testing.T) {
	failure := testEffectResult{status: "failed", err: &effectrt.Error{Class: "precondition", Code: "issue_not_found"}}
	for _, test := range []struct {
		name      string
		answers   []testEffectResult
		slot      string
		remaining string
	}{
		{name: "reply fails while the summary is pending", answers: []testEffectResult{{hold: true}, failure}, slot: "reply", remaining: "sink"},
		{name: "summary fails while the reply is pending", answers: []testEffectResult{failure, {hold: true}}, slot: "sink", remaining: "reply"},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixtures := newTestFixtures()
			fixtures.results["youtrack.comment"] = append([]testEffectResult(nil), test.answers...)
			rig := newTestRig(t, "reconcile", fixtures, func(settings map[string]any) {
				settings["report"] = map[string]any{"issue": "SRE-9"}
			})
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
				t.Fatal(err)
			}
			waiting := rig.record("all:req-1")
			if waiting.State != "sinks" || fmt.Sprint(waiting.Data["pending_sinks"]) != "1" {
				t.Fatalf("run did not wait for the pending send: state=%s data pending=%#v", waiting.State, waiting.Data["pending_sinks"])
			}
			if recorded, _ := waiting.Data["sink_failure"].(map[string]any); recorded["slot"] != test.slot {
				t.Fatalf("waiting run recorded sink_failure %#v, want slot %s", waiting.Data["sink_failure"], test.slot)
			}
			if signals := rig.publicationsFor("aegis.sig.reconcile_gate"); len(signals) != 0 {
				t.Fatalf("gate released while a send was pending: %#v", signals)
			}
			if got := countTestOutcomes(rig.logs.String(), "process transition", "sink_failure_wait"); got != 1 {
				t.Fatalf("sink_failure_wait transitions = %d, want one", got)
			}
			if err := rig.releaseHeld(); err != nil {
				t.Fatal(err)
			}
			requireSinkFailure(t, rig, test.slot, "precondition", "issue_not_found")
		})
	}

	t.Run("both sends fail definitely: the first failure is kept", func(t *testing.T) {
		fixtures := newTestFixtures()
		second := testEffectResult{status: "failed", err: &effectrt.Error{Class: "permanent", Code: "forbidden"}}
		fixtures.results["youtrack.comment"] = []testEffectResult{failure, second}
		rig := newTestRig(t, "reconcile", fixtures, func(settings map[string]any) {
			settings["report"] = map[string]any{"issue": "SRE-9"}
		})
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
			t.Fatal(err)
		}
		if comments := rig.commandsFor("youtrack.comment"); len(comments) != 2 {
			t.Fatalf("comments = %d, want the summary and the reply once each", len(comments))
		}
		requireSinkFailure(t, rig, "sink", "precondition", "issue_not_found")
	})
}

// TestF1092EveryStateKeepsSinkFailureNull pins F-1092: every
// "sink_failure":null initialisation site is observable. The force run with
// repairs and a reply is walked one domain timer at a time; every stored
// record whose data carries sink_failure must hold null, from the first links
// scan to the finished record.
func TestF1092EveryStateKeepsSinkFailureNull(t *testing.T) {
	fixtures := fiveCategoryFixtures()
	held := false
	fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
		if held || command.Args["prefix"] != "link." {
			return testEffectResult{}, false
		}
		held = true
		return testEffectResult{output: rig.scan(command.Args), hold: true}, true
	}
	rig := newTestRig(t, "reconcile", fixtures, nil)
	rig.fireDomain = false
	run := testRun("force")
	run["reply_to"] = map[string]any{"source": "youtrack", "issue": "SRE-1", "comment_id": "8-9"}

	seen := map[string]bool{}
	check := func(step string) {
		t.Helper()
		record := rig.record("all:req-1")
		value, present := record.Data["sink_failure"]
		if present {
			seen[record.State] = true
			if value != nil {
				t.Fatalf("%s: record in state %s carries sink_failure %#v, want null", step, record.State, value)
			}
		}
	}
	if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", run); err != nil {
		t.Fatal(err)
	}
	check("held links scan")
	if err := rig.releaseHeld(); err != nil {
		t.Fatal(err)
	}
	check("collection")
	for step := 0; step < 200; step++ {
		timer, ok := rig.nextDomainTimer()
		if !ok {
			break
		}
		rig.now = timer.Due
		if err := rig.deliver("aegis.timer.reconcile", timer.MsgID, json.RawMessage(timer.Data), timer.Due); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		check("timer " + timer.Name)
	}
	if record := rig.record("all:req-1"); record.State != "finished" {
		t.Fatalf("walked run ended in state %s", record.State)
	}
	for _, state := range []string{"scan_links", "finish_facts", "repair_wait", "repair_dispatch", "finished"} {
		if !seen[state] {
			t.Fatalf("the walk never inspected a %s record carrying sink_failure; inspected %v", state, seen)
		}
	}
}
