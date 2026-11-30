package reconcile

import (
	"reflect"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

func failInitialReport(fixtures *testFixtures) {
	fixtures.objectPutHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
		if command.Args["name"] != "reconcile/all:req-1.json" {
			return testEffectResult{}, false
		}
		return testEffectResult{status: "failed", err: &effectrt.Error{Class: "precondition", Code: "name_conflict"}}, true
	}
}

func failRepairsReport(fixtures *testFixtures) {
	fixtures.objectPutHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
		if command.Args["name"] != "reconcile/all:req-1.repairs.json" {
			return testEffectResult{}, false
		}
		return testEffectResult{status: "failed", err: &effectrt.Error{Class: "precondition", Code: "storage_denied"}}, true
	}
}

func requireOneReportEvent(t *testing.T, rig *testRig) map[string]any {
	t.Helper()
	events := rig.publicationsFor("aegis.reconcile.report")
	if len(events) != 1 || events[0].msgID != "rcn:all:req-1" {
		t.Fatalf("aegis.reconcile.report events = %#v, want one with msg id rcn:all:req-1", events)
	}
	body := decodeTestObject(t, events[0].data)
	for _, member := range []string{"run", "scope", "mode", "started_at", "finished_at", "partial", "counts", "findings", "repairs"} {
		if _, present := body[member]; !present {
			t.Fatalf("report event lacks %s: %#v", member, body)
		}
	}
	return body
}

func requireNotStoredText(t *testing.T, command effectrt.Command, object string) {
	t.Helper()
	text, _ := command.Args["text"].(string)
	if !strings.Contains(text, "report "+object+" was not stored.") || strings.Contains(text, "kept for 7 d") {
		t.Fatalf("summary text %q does not state that %s was not stored", text, object)
	}
}

func runSinkFailureLog(t *testing.T, rig *testRig) map[string]any {
	t.Helper()
	var runEntries []map[string]any
	for _, entry := range outcomeEntries(t, rig.logs.String(), "reconcile finished") {
		if entry["type"] == "reconcile" {
			runEntries = append(runEntries, entry)
		}
	}
	if len(runEntries) != 1 {
		t.Fatalf("run reconcile finished records = %#v, want one", runEntries)
	}
	failure, _ := runEntries[0]["sink_failure"].(map[string]any)
	return failure
}

// F-817 / E-57 (P-105, option a'): a definitely failed report write does not
// suppress the aegis.reconcile.report event, the summary or the reply; they
// state that the report object was not stored, and no repair follows.
func TestF817ReportWriteFailureStillPublishesAndAnswers(t *testing.T) {
	t.Run("no sink configured: event published, run finishes", func(t *testing.T) {
		fixtures := newTestFixtures()
		failInitialReport(fixtures)
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		requireOneReportEvent(t, rig)
		if comments := rig.commandsFor("youtrack.comment"); len(comments) != 0 {
			t.Fatalf("a run with no sink sent %d comments", len(comments))
		}
		requireSinkFailure(t, rig, "report", "precondition", "name_conflict")
	})

	t.Run("reply states the report was not stored", func(t *testing.T) {
		fixtures := newTestFixtures()
		failInitialReport(fixtures)
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
			t.Fatal(err)
		}
		event := requireOneReportEvent(t, rig)
		if event["partial"] != false {
			t.Fatalf("report event is not the report content: %#v", event)
		}
		comments := rig.commandsFor("youtrack.comment")
		if len(comments) != 1 || comments[0].Args["issue"] != "SRE-1" {
			t.Fatalf("reply comments = %#v, want one on SRE-1", comments)
		}
		requireNotStoredText(t, comments[0], "reconcile/all:req-1.json")
		requireSinkFailure(t, rig, "report", "precondition", "name_conflict")
	})

	t.Run("summary sink and reply both sent", func(t *testing.T) {
		fixtures := newTestFixtures()
		failInitialReport(fixtures)
		rig := newTestRig(t, "reconcile", fixtures, func(settings map[string]any) {
			settings["report"] = map[string]any{"issue": "SRE-9"}
		})
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
			t.Fatal(err)
		}
		requireOneReportEvent(t, rig)
		comments := rig.commandsFor("youtrack.comment")
		if len(comments) != 2 {
			t.Fatalf("comments = %#v, want summary and reply", comments)
		}
		for _, comment := range comments {
			requireNotStoredText(t, comment, "reconcile/all:req-1.json")
		}
		requireSinkFailure(t, rig, "report", "precondition", "name_conflict")
	})

	t.Run("force run repairs nothing after the report write failed", func(t *testing.T) {
		fixtures := fiveCategoryFixtures()
		failInitialReport(fixtures)
		rig := newTestRig(t, "reconcile", fixtures, nil)
		run := testRun("force")
		run["reply_to"] = map[string]any{"source": "youtrack", "issue": "SRE-1", "comment_id": "8-9"}
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", run); err != nil {
			t.Fatal(err)
		}
		requireOneReportEvent(t, rig)
		if puts := rig.commandsFor("objects.put"); len(puts) != 1 {
			t.Fatalf("object writes = %d, want the failed report only", len(puts))
		}
		if rechecks := rig.publicationsFor("aegis.effect.recheck.youtrack"); len(rechecks) != 0 {
			t.Fatalf("a repair followed the failed report write: %#v", rechecks)
		}
		for _, op := range []string{"youtrack.set_state", "youtrack.link_issues"} {
			if calls := rig.commandsFor(op); len(calls) != 0 {
				t.Fatalf("a repair %s followed the failed report write: %#v", op, calls)
			}
		}
		if repairs := outcomeEntries(t, rig.logs.String(), "reconcile repair"); len(repairs) != 0 {
			t.Fatalf("repair records after the failed report write: %#v", repairs)
		}
		comments := rig.commandsFor("youtrack.comment")
		if len(comments) != 1 {
			t.Fatalf("reply comments = %#v, want one", comments)
		}
		requireNotStoredText(t, comments[0], "reconcile/all:req-1.json")
		if strings.Contains(comments[0].Args["text"].(string), "repair_actions=") {
			t.Fatalf("reply after a failed report names repairs: %q", comments[0].Args["text"])
		}
		requireSinkFailure(t, rig, "report", "precondition", "name_conflict")
	})

	t.Run("repairs report failure still replies with the repair count", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1", "sent_at": testBaseTime.Add(-7200000000000).UnixMilli()})
		failRepairsReport(fixtures)
		rig := newTestRig(t, "reconcile", fixtures, nil)
		run := testRun("force")
		run["reply_to"] = map[string]any{"source": "youtrack", "issue": "SRE-1", "comment_id": "8-9"}
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", run); err != nil {
			t.Fatal(err)
		}
		requireOneReportEvent(t, rig)
		comments := rig.commandsFor("youtrack.comment")
		if len(comments) != 1 {
			t.Fatalf("reply comments = %#v, want one", comments)
		}
		requireNotStoredText(t, comments[0], "reconcile/all:req-1.repairs.json")
		if !strings.Contains(comments[0].Args["text"].(string), "repair_actions=1") {
			t.Fatalf("reply after a failed repairs report lacks the repair count: %q", comments[0].Args["text"])
		}
		if _, stored := fixtures.objects["reconcile/all:req-1.json"]; !stored {
			t.Fatal("initial report object was not stored")
		}
		requireSinkFailure(t, rig, "repairs_report", "precondition", "storage_denied")
	})

	t.Run("a reply failing after the report failure keeps the report failure", func(t *testing.T) {
		fixtures := newTestFixtures()
		failInitialReport(fixtures)
		fixtures.results["youtrack.comment"] = []testEffectResult{{status: "failed", err: &effectrt.Error{Class: "precondition", Code: "issue_not_found"}}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
			t.Fatal(err)
		}
		if comments := rig.commandsFor("youtrack.comment"); len(comments) != 1 {
			t.Fatalf("definite reply failure was attempted %d times", len(comments))
		}
		requireSinkFailure(t, rig, "report", "precondition", "name_conflict")
	})
}

// F-860 / E-57 (P-106, option a'): the run's `reconcile finished` log record
// carries sink_failure {slot, class, code}; a clean run's record has none.
func TestF860SinkFailureInFinishedLogRecord(t *testing.T) {
	t.Run("reply failure", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.results["youtrack.comment"] = []testEffectResult{{status: "failed", err: &effectrt.Error{Class: "precondition", Code: "issue_not_found"}}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
			t.Fatal(err)
		}
		requireSinkFailure(t, rig, "reply", "precondition", "issue_not_found")
		want := map[string]any{"slot": "reply", "class": "precondition", "code": "issue_not_found"}
		if got := runSinkFailureLog(t, rig); !reflect.DeepEqual(got, want) {
			t.Fatalf("reconcile finished sink_failure = %#v, want %#v", got, want)
		}
	})
	for _, test := range []struct {
		name, slot, code string
		fail             func(*testFixtures)
		mode             string
	}{
		{"report write failure", "report", "name_conflict", failInitialReport, "report"},
		{"repairs report write failure", "repairs_report", "storage_denied", failRepairsReport, "force"},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixtures := newTestFixtures()
			fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1", "sent_at": testBaseTime.Add(-7200000000000).UnixMilli()})
			test.fail(fixtures)
			rig := newTestRig(t, "reconcile", fixtures, nil)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun(test.mode)); err != nil {
				t.Fatal(err)
			}
			want := map[string]any{"slot": test.slot, "class": "precondition", "code": test.code}
			if got := runSinkFailureLog(t, rig); !reflect.DeepEqual(got, want) {
				t.Fatalf("reconcile finished sink_failure = %#v, want %#v", got, want)
			}
		})
	}
	t.Run("clean run carries no sink_failure", func(t *testing.T) {
		rig := newTestRig(t, "reconcile", fiveCategoryFixtures(), nil)
		startTestRun(t, rig, "force")
		for _, entry := range outcomeEntries(t, rig.logs.String(), "reconcile finished") {
			if _, present := entry["sink_failure"]; present {
				t.Fatalf("clean run logged sink_failure: %#v", entry)
			}
		}
	})
}
