package reconcile

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func definiteScanFailure() testEffectResult {
	return testEffectResult{status: "failed", err: &effectrt.Error{Class: "permanent", Code: "forbidden"}}
}

func expiredScan() testEffectResult {
	return testEffectResult{status: "expired", err: &effectrt.Error{Class: "expired", Code: "not_after"}}
}

// failSecondPage answers the first page of prefix with one page of the
// fixtures and a next cursor, and every later page of prefix with answer.
func failSecondPage(prefix string, answer testEffectResult) func(effectrt.Command, *testRig) (testEffectResult, bool) {
	return func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
		if command.Args["prefix"] != prefix {
			return testEffectResult{}, false
		}
		if command.Args["cursor"] == nil {
			page := rig.scan(command.Args)
			page["next_cursor"] = "more"
			return testEffectResult{output: page}, true
		}
		return answer, true
	}
}

func requireNoSentNoDone(t *testing.T, rig *testRig, fixtures *testFixtures) {
	t.Helper()
	record := rig.record("all:req-1")
	if record.State != "finished" || record.Result["partial"] != true {
		t.Fatalf("run did not finish partial: state=%s result=%#v", record.State, record.Result)
	}
	counts, _ := record.Result["counts"].(map[string]any)
	if fmt.Sprint(counts["sent_no_done"]) != "0" {
		t.Fatalf("a read failure before the end of the done. scan counted sent_no_done: %#v", counts)
	}
	if findings := reportFindings(t, fixtures, "sent_no_done"); len(findings) != 0 {
		t.Fatalf("stored report lists sent_no_done although the done. scan did not reach its end: %#v", findings)
	}
}

// TestF1093ReadFailureBeforeDoneScanEndListsNoSentNoDone pins F-1093 (owner
// answer E-68 to blocker F-1067, option (a') of D-216, P-136): sent_no_done is
// gated on the completion of the done. scan (data member done_scanned), so a
// definite read failure in the sent. or done. scan lists no sent_no_done
// finding and a force run sends no recheck; that answer names the stop:
// stopped {at: <state>, reason: read_failed}.
func TestF1093ReadFailureBeforeDoneScanEndListsNoSentNoDone(t *testing.T) {
	oldSent := map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1",
		"sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()}
	for _, test := range []struct {
		name   string
		prefix string
		note   string
		state  string
	}{
		{name: "done. read fails after the first page", prefix: "done.", note: "done_read_failed", state: "scan_done"},
		{name: "sent. read fails after the first page", prefix: "sent.", note: "sent_read_failed", state: "scan_sent"},
	} {
		for _, mode := range []string{"report", "force"} {
			t.Run(test.name+" ("+mode+")", func(t *testing.T) {
				fixtures := newTestFixtures()
				fixtures.put("effects", "sent.c1", oldSent)
				fixtures.scanHook = failSecondPage(test.prefix, definiteScanFailure())
				rig := newTestRig(t, "reconcile", fixtures, nil)
				if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun(mode)); err != nil {
					t.Fatal(err)
				}
				if got := countTestOutcomes(rig.logs.String(), "process transition", test.note); got != 1 {
					t.Fatalf("transitions with note %s = %d, want one", test.note, got)
				}
				requireNoSentNoDone(t, rig, fixtures)
				requireStopped(t, "result", rig.record("all:req-1").Result["stopped"], test.state, "read_failed")
				if rechecks := rig.publicationsFor("aegis.effect.recheck.youtrack"); len(rechecks) != 0 {
					t.Fatalf("a run cut by a read failure rechecked a send whose done. page was not read: %#v", rechecks)
				}
			})
		}
	}
}

// TestF1094BudgetRefusedRetryNamesTheStop pins F-1094: an expired page whose
// one retry is refused only because the work budget is spent ends the
// collection with stopped {at: <state>, reason: collection_budget}; an expired
// page that was already retried is a read failure, named by the owner's answer
// E-68 to F-1067 (option (a')) as stopped {at: <state>, reason: read_failed}.
func TestF1094BudgetRefusedRetryNamesTheStop(t *testing.T) {
	oldSent := map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1",
		"sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()}

	t.Run("expired done. page at the work budget", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c1", oldSent)
		calls := 0
		fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
			if command.Args["prefix"] != "done." {
				return testEffectResult{}, false
			}
			calls++
			if calls%2 == 1 {
				return expiredScan(), true
			}
			return testEffectResult{output: map[string]any{"outcome": "page", "items": []any{}, "next_cursor": "more"}}, true
		}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		requirePartialBudgetStop(t, rig, "done_read_failed")
		if got := len(rig.commandsFor("store.scan")); got != 400 {
			t.Fatalf("store reads = %d, want 400: the expired 400th read is not retried", got)
		}
		record := rig.record("all:req-1")
		requireStopped(t, "result", record.Result["stopped"], "scan_done", "collection_budget")
		requireNoSentNoDone(t, rig, fixtures)
	})

	t.Run("expired done. page already retried names a read failure", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c1", oldSent)
		fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
			if command.Args["prefix"] != "done." {
				return testEffectResult{}, false
			}
			return expiredScan(), true
		}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		if got := scansOf(rig, "effects", "done."); got != 2 {
			t.Fatalf("done. reads = %d, want the page and its one retry", got)
		}
		requirePartialBudgetStop(t, rig, "done_read_failed")
		requireStopped(t, "result", rig.record("all:req-1").Result["stopped"], "scan_done", "read_failed")
		requireNoSentNoDone(t, rig, fixtures)
	})
}

// stripMembers removes members from the data of the stored reconcile record,
// as a record written by the revision before those members would lack them.
func stripMembers(t *testing.T, rig *testRig, wantState string, members ...string) {
	t.Helper()
	key := "proc.reconcile." + effectrt.ProcessID("reconcile", "all:req-1")
	entry, err := rig.proc.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	var stored map[string]any
	if err := json.Unmarshal(entry.Value, &stored); err != nil {
		t.Fatal(err)
	}
	if stored["state"] != wantState {
		t.Fatalf("held record in state %v, want %s", stored["state"], wantState)
	}
	data, _ := stored["data"].(map[string]any)
	for _, member := range members {
		if _, present := data[member]; !present {
			t.Fatalf("seed record lacks %s before it is stripped: %#v", member, data)
		}
		delete(data, member)
	}
	raw, err := json.Marshal(stored)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rig.proc.Update(context.Background(), key, raw, entry.Revision); err != nil {
		t.Fatal(err)
	}
}

// TestF1120RecordWithoutStoppedFinishes pins F-1120 (HST-4): a reconcile
// record of the revision before the stopped and done_scanned members, advanced
// by this revision from a collection state or from a report state, finishes
// with stopped null instead of a missing-key transition error; with no
// done_scanned member it lists no sent_no_done.
func TestF1120RecordWithoutStoppedFinishes(t *testing.T) {
	oldSent := map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1",
		"sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()}
	forceReply := func() map[string]any {
		run := testRun("force")
		run["reply_to"] = map[string]any{"source": "youtrack", "issue": "SRE-1", "comment_id": "8-9"}
		return run
	}
	for _, test := range []struct {
		name        string
		run         map[string]any
		state       string
		members     []string
		sentNoDone  string
		holdCommand func(effectrt.Command) bool
	}{
		{name: "seeded at scan_done", run: replyRun(), state: "scan_done",
			members: []string{"stopped", "done_scanned"}, sentNoDone: "0",
			holdCommand: func(command effectrt.Command) bool {
				return command.Op == "scan" && command.Args["prefix"] == "done."
			}},
		{name: "seeded at report_initial", run: replyRun(), state: "report_initial",
			members: []string{"stopped"}, sentNoDone: "1",
			holdCommand: func(command effectrt.Command) bool {
				return command.Op == "put" && command.Args["name"] == "reconcile/all:req-1.json"
			}},
		{name: "force run seeded at report_initial", run: forceReply(), state: "report_initial",
			members: []string{"stopped"}, sentNoDone: "1",
			holdCommand: func(command effectrt.Command) bool {
				return command.Op == "put" && command.Args["name"] == "reconcile/all:req-1.json"
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixtures := newTestFixtures()
			fixtures.put("effects", "sent.c1", oldSent)
			held := false
			hold := func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
				if held || !test.holdCommand(command) {
					return testEffectResult{}, false
				}
				held = true
				if command.Op == "scan" {
					return testEffectResult{output: rig.scan(command.Args), hold: true}, true
				}
				return testEffectResult{hold: true}, true
			}
			fixtures.scanHook = hold
			fixtures.objectPutHook = hold
			rig := newTestRig(t, "reconcile", fixtures, nil)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", test.run); err != nil {
				t.Fatal(err)
			}
			if !held {
				t.Fatal("the seed command was never held")
			}
			stripMembers(t, rig, test.state, test.members...)
			if err := rig.releaseHeld(); err != nil {
				t.Fatal(err)
			}
			record := rig.record("all:req-1")
			if record.State != "finished" || record.Status != "completed" {
				t.Fatalf("old-revision record ended in state %s status %s class %s\nlogs:\n%s", record.State, record.Status, record.Class, rig.logs.String())
			}
			if stopped, present := record.Result["stopped"]; !present || stopped != nil {
				t.Fatalf("result stopped = %#v (present %v), want null", stopped, present)
			}
			counts, _ := record.Result["counts"].(map[string]any)
			if fmt.Sprint(counts["sent_no_done"]) != test.sentNoDone {
				t.Fatalf("sent_no_done = %v, want %s", counts["sent_no_done"], test.sentNoDone)
			}
			comments := rig.commandsFor("youtrack.comment")
			if len(comments) != 1 || strings.Contains(comments[0].Args["text"].(string), "collection stopped") {
				t.Fatalf("reply of the old-revision record: %#v", comments)
			}
		})
	}
}
