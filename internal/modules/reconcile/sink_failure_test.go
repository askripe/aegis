package reconcile

import (
	"reflect"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func replyRun() map[string]any {
	run := testRun("report")
	run["reply_to"] = map[string]any{"source": "youtrack", "issue": "SRE-1", "comment_id": "8-9"}
	return run
}

func requireSinkFailure(t *testing.T, rig *testRig, slot, class, code string) {
	t.Helper()
	record := rig.record("all:req-1")
	if record.State != "finished" || record.Status != "completed" || record.Result["partial"] != true {
		t.Fatalf("sink failure did not finish partial: state=%s status=%s result=%#v", record.State, record.Status, record.Result)
	}
	failure, ok := record.Result["sink_failure"].(map[string]any)
	if !ok || failure["slot"] != slot || failure["class"] != class || failure["code"] != code {
		t.Fatalf("terminal sink_failure = %#v, want %s/%s/%s", record.Result["sink_failure"], slot, class, code)
	}
	signals := rig.publicationsFor("aegis.sig.reconcile_gate")
	if len(signals) != 1 {
		t.Fatalf("sink failure emitted %d gate-finished signals", len(signals))
	}
	body := decodeTestObject(t, signals[0].data)
	if body["partial"] != true || !reflect.DeepEqual(body["sink_failure"], record.Result["sink_failure"]) {
		t.Fatalf("gate signal does not carry the terminal sink failure: %#v", body)
	}
}

func TestF818ReplySinkFailuresAreBounded(t *testing.T) {
	t.Run("definite reply failure finishes once", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.results["youtrack.comment"] = []testEffectResult{{status: "failed", err: &effectrt.Error{Class: "precondition", Code: "issue_not_found"}}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
			t.Fatal(err)
		}
		if calls := rig.commandsFor("youtrack.comment"); len(calls) != 1 {
			t.Fatalf("definite reply was attempted %d times", len(calls))
		}
		requireSinkFailure(t, rig, "reply", "precondition", "issue_not_found")
	})

	for _, failure := range []struct {
		name   string
		status string
		class  string
	}{{"transient", "failed", "transient"}, {"timeout", "failed", "timeout"}, {"expired", "expired", "expired"}} {
		t.Run(failure.name+" retries identical reply", func(t *testing.T) {
			fixtures := newTestFixtures()
			fixtures.results["youtrack.comment"] = []testEffectResult{{status: failure.status, err: &effectrt.Error{Class: failure.class, Code: "temporary"}}}
			rig := newTestRig(t, "reconcile", fixtures, nil)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
				t.Fatal(err)
			}
			calls := rig.commandsFor("youtrack.comment")
			if len(calls) != 2 || !reflect.DeepEqual(calls[0].Args, calls[1].Args) || calls[0].CmdID == calls[1].CmdID {
				t.Fatalf("reply retry calls = %#v", calls)
			}
			record := rig.record("all:req-1")
			if record.Result["partial"] != false || record.Result["sink_failure"] != nil {
				t.Fatalf("successful reply retry left a failure: %#v", record.Result)
			}
			if len(rig.publicationsFor("aegis.sig.reconcile_gate")) != 1 {
				t.Fatal("reply retry did not emit one gate-finished signal")
			}
		})
	}

	t.Run("expired reply with spent max_run does not retry", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.results["youtrack.comment"] = []testEffectResult{{status: "expired", hold: true, err: &effectrt.Error{Class: "expired", Code: "lost_answer"}}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
			t.Fatal(err)
		}
		rig.now = rig.now.Add(16 * time.Minute)
		if err := rig.releaseHeld(); err != nil {
			t.Fatal(err)
		}
		if calls := rig.commandsFor("youtrack.comment"); len(calls) != 1 {
			t.Fatalf("reply was retried after max_run: %d calls", len(calls))
		}
		requireSinkFailure(t, rig, "reply", "expired", "lost_answer")
	})

	t.Run("transient reply with spent YouTrack budget does not retry", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.results["youtrack.comment"] = []testEffectResult{{status: "failed", err: &effectrt.Error{Class: "transient", Code: "unavailable"}}}
		rig := newTestRig(t, "reconcile", fixtures, func(settings map[string]any) { settings["max_yt_calls"] = 1 })
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
			t.Fatal(err)
		}
		if calls := rig.commandsFor("youtrack.comment"); len(calls) != 1 {
			t.Fatalf("reply was retried after max_yt_calls: %d calls", len(calls))
		}
		requireSinkFailure(t, rig, "reply", "transient", "unavailable")
	})
}

func TestF818ConfiguredSummarySinkDefiniteFailure(t *testing.T) {
	fixtures := newTestFixtures()
	fixtures.results["youtrack.comment"] = []testEffectResult{{status: "failed", err: &effectrt.Error{Class: "precondition", Code: "issue_not_found"}}}
	rig := newTestRig(t, "reconcile", fixtures, func(settings map[string]any) {
		settings["report"] = map[string]any{"issue": "SRE-9"}
		settings["report_empty"] = true
	})
	startTestRun(t, rig, "report")
	if calls := rig.commandsFor("youtrack.comment"); len(calls) != 1 {
		t.Fatalf("summary sink was attempted %d times", len(calls))
	}
	requireSinkFailure(t, rig, "sink", "precondition", "issue_not_found")
}

func TestF819InitialReportFailuresAreBounded(t *testing.T) {
	for _, test := range []struct {
		name  string
		class string
		code  string
	}{
		{name: "definite", class: "precondition", code: "name_conflict"},
		{name: "deadline", class: "expired", code: "lost_answer"},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixtures := newTestFixtures()
			hold := test.name == "deadline"
			fixtures.objectPutHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
				if command.Args["name"] != "reconcile/all:req-1.json" {
					return testEffectResult{}, false
				}
				return testEffectResult{status: map[bool]string{true: "expired", false: "failed"}[hold], hold: hold,
					err: &effectrt.Error{Class: test.class, Code: test.code}}, true
			}
			rig := newTestRig(t, "reconcile", fixtures, nil)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
				t.Fatal(err)
			}
			if hold {
				rig.now = rig.now.Add(16 * time.Minute)
				if err := rig.releaseHeld(); err != nil {
					t.Fatal(err)
				}
			}
			if calls := rig.commandsFor("objects.put"); len(calls) != 1 {
				t.Fatalf("initial report was attempted %d times", len(calls))
			}
			if len(rig.commandsFor("youtrack.comment")) != 0 {
				t.Fatal("a run with no sink configured sent a comment")
			}
			requireSinkFailure(t, rig, "report", test.class, test.code)
			requireOneReportEvent(t, rig)
		})
	}

	t.Run("transient store failure retries identical content", func(t *testing.T) {
		fixtures := newTestFixtures()
		first := true
		fixtures.objectPutHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
			if command.Args["name"] == "reconcile/all:req-1.json" && first {
				first = false
				return testEffectResult{status: "failed", err: &effectrt.Error{Class: "transient", Code: "store_unavailable"}}, true
			}
			return testEffectResult{}, false
		}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		calls := rig.commandsFor("objects.put")
		if len(calls) != 2 || !reflect.DeepEqual(calls[0].Args, calls[1].Args) || calls[0].CmdID == calls[1].CmdID {
			t.Fatalf("initial report retry calls = %#v", calls)
		}
		if rig.record("all:req-1").Result["partial"] != false {
			t.Fatalf("successful report retry is partial: %#v", rig.record("all:req-1").Result)
		}
	})
}

func TestF820RepairsReportFailuresAreBounded(t *testing.T) {
	for _, test := range []struct {
		name  string
		class string
		code  string
	}{
		{name: "definite", class: "precondition", code: "storage_denied"},
		{name: "deadline", class: "expired", code: "lost_answer"},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixtures := newTestFixtures()
			fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1", "sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()})
			hold := test.name == "deadline"
			fixtures.objectPutHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
				if command.Args["name"] != "reconcile/all:req-1.repairs.json" {
					return testEffectResult{}, false
				}
				return testEffectResult{status: map[bool]string{true: "expired", false: "failed"}[hold], hold: hold,
					err: &effectrt.Error{Class: test.class, Code: test.code}}, true
			}
			rig := newTestRig(t, "reconcile", fixtures, nil)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("force")); err != nil {
				t.Fatal(err)
			}
			if hold {
				rig.now = rig.now.Add(16 * time.Minute)
				if err := rig.releaseHeld(); err != nil {
					t.Fatal(err)
				}
			}
			calls := rig.commandsFor("objects.put")
			if len(calls) != 2 || calls[1].Args["name"] != "reconcile/all:req-1.repairs.json" {
				t.Fatalf("repairs report calls = %#v", calls)
			}
			if _, exists := fixtures.objects["reconcile/all:req-1.json"]; !exists {
				t.Fatal("successful initial report was lost")
			}
			if _, exists := fixtures.objects["reconcile/all:req-1.repairs.json"]; exists {
				t.Fatal("definitely failed repairs report was manufactured")
			}
			if len(rig.commandsFor("youtrack.comment")) != 0 {
				t.Fatal("a run with no sink configured sent a comment")
			}
			requireSinkFailure(t, rig, "repairs_report", test.class, test.code)
		})
	}

	t.Run("transient repairs store failure retries identical content", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1", "sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()})
		first := true
		fixtures.objectPutHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
			if command.Args["name"] == "reconcile/all:req-1.repairs.json" && first {
				first = false
				return testEffectResult{status: "failed", err: &effectrt.Error{Class: "transient", Code: "store_unavailable"}}, true
			}
			return testEffectResult{}, false
		}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		calls := rig.commandsFor("objects.put")
		if len(calls) != 3 || !reflect.DeepEqual(calls[1].Args, calls[2].Args) || calls[1].CmdID == calls[2].CmdID {
			t.Fatalf("repairs report retry calls = %#v", calls)
		}
		if rig.record("all:req-1").Result["partial"] != false {
			t.Fatalf("successful repairs retry is partial: %#v", rig.record("all:req-1").Result)
		}
	})
}
