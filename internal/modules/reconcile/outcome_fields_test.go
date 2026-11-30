package reconcile

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// outcomeEntries returns the domain outcome log entries with message msg.
func outcomeEntries(t *testing.T, logs, msg string) []map[string]any {
	t.Helper()
	out := []map[string]any{}
	for _, line := range strings.Split(logs, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry["msg"] == msg {
			out = append(out, entry)
		}
	}
	return out
}

var rcnCategories = []string{"sent_no_done", "link_no_ticket", "marked_no_link", "state_mismatch", "ticket_unbound"}

func requireCountsPerCategory(t *testing.T, where string, value any) {
	t.Helper()
	counts, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("%s carries no counts: %#v", where, value)
	}
	for _, category := range rcnCategories {
		if _, present := counts[category]; !present {
			t.Fatalf("%s counts lack %s: %#v", where, category, counts)
		}
	}
}

// F-582, RCN-12: every outcome record carries the members the requirement
// names, on both reconciliation types.
func testRCN12OutcomeRecordFields(t *testing.T) {
	t.Helper()
	t.Run("Record fields of the run", func(t *testing.T) {
		rig := newTestRig(t, "reconcile", fiveCategoryFixtures(), nil)
		startTestRun(t, rig, "force")
		logs := rig.logs.String()

		started := outcomeEntries(t, logs, "reconcile started")
		if len(started) != 1 || started[0]["run"] != "all:req-1" || started[0]["scope"] != "all" ||
			started[0]["trigger"] != "req-1" || started[0]["mode"] != "force" {
			t.Fatalf("reconcile started records = %#v", started)
		}

		repairs := outcomeEntries(t, logs, "reconcile repair")
		if len(repairs) != 6 {
			t.Fatalf("got %d repair records, want six", len(repairs))
		}
		actions := map[string]int{}
		for _, entry := range repairs {
			category, _ := entry["category"].(string)
			action, _ := entry["action"].(string)
			result, _ := entry["result"].(string)
			if category == "" || action == "" || result == "" {
				t.Fatalf("repair record lacks category, action or result: %#v", entry)
			}
			if action == "recheck" && (category != "sent_no_done" || result != "requested") {
				t.Fatalf("recheck repair record = %#v", entry)
			}
			actions[action]++
		}
		if actions["recheck"] != 1 {
			t.Fatalf("repair actions = %#v", actions)
		}

		finished := outcomeEntries(t, logs, "reconcile finished")
		if len(finished) != 1 || finished[0]["partial"] != false || finished[0]["repaired"] == nil {
			t.Fatalf("reconcile finished records = %#v", finished)
		}
		requireCountsPerCategory(t, "reconcile finished", finished[0]["counts"])
		for _, entry := range append(append(started, repairs...), finished...) {
			for _, forbidden := range []string{"labels", "body", "text", "args", "data"} {
				if _, present := entry[forbidden]; present {
					t.Fatalf("outcome record carries %s: %#v", forbidden, entry)
				}
			}
		}
	})

	t.Run("Record fields of the gate", func(t *testing.T) {
		gate := newTestRig(t, "reconcile_gate", nil, nil)
		if err := gate.start("aegis.reconcile.request", "rcnreq:op:req-9", map[string]any{"scope": "all", "mode": "report", "by": "cli"}); err != nil {
			t.Fatal(err)
		}
		started := outcomeEntries(t, gate.logs.String(), "reconcile started")
		if len(started) != 1 || started[0]["run"] != "all:rcnreq:op:req-9" || started[0]["scope"] != "all" ||
			started[0]["trigger"] != "rcnreq:op:req-9" || started[0]["mode"] != "report" {
			t.Fatalf("gate reconcile started records = %#v", started)
		}
		if _, leaked := started[0]["by"]; leaked {
			t.Fatalf("gate started record carries members beyond RCN-12: %#v", started[0])
		}

		runs := gate.publicationsFor("aegis.reconcile.run")
		run := newTestRig(t, "reconcile", fiveCategoryFixtures(), nil)
		if err := run.start("aegis.reconcile.run", runs[0].msgID, decodeTestObject(t, runs[0].data)); err != nil {
			t.Fatal(err)
		}
		signals := run.publicationsFor("aegis.sig.reconcile_gate")
		if len(signals) != 1 {
			t.Fatalf("run sent %d finished signals", len(signals))
		}
		finishedSignal := decodeTestObject(t, signals[0].data)
		requireCountsPerCategory(t, "finished signal", finishedSignal["counts"])
		if finishedSignal["run"] != "all:rcnreq:op:req-9" || finishedSignal["partial"] != false || fmt.Sprint(finishedSignal["repaired"]) != "0" {
			t.Fatalf("finished signal = %#v", finishedSignal)
		}

		gate.now = gate.now.Add(time.Minute)
		if err := gate.start("aegis.sig.reconcile_gate", signals[0].msgID, finishedSignal); err != nil {
			t.Fatal(err)
		}
		finished := outcomeEntries(t, gate.logs.String(), "reconcile finished")
		if len(finished) != 1 || finished[0]["partial"] != false || fmt.Sprint(finished[0]["repaired"]) != "0" {
			t.Fatalf("gate reconcile finished records = %#v", finished)
		}
		requireCountsPerCategory(t, "gate reconcile finished", finished[0]["counts"])
		if fmt.Sprint(finished[0]["counts"].(map[string]any)["marked_no_link"]) != "1" {
			t.Fatalf("gate finished counts are not the run's: %#v", finished[0]["counts"])
		}
		if gate.record("all").Data["running"] != "" {
			t.Fatalf("gate did not release the run: %#v", gate.record("all").Data)
		}
	})
}

// F-581, RCN-1: the cron run is keyed <scope>:<cron due in epoch ms> even when
// the timer is delivered late, so a republished due names the same run and
// the same rcn-run message id.
func testRCN1DelayedCronDue(t *testing.T) {
	t.Helper()
	t.Run("Delayed cron timer keys the run by its due", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		due := time.Date(2026, 11, 22, 6, 17, 0, 0, time.UTC)
		// The gate `all` exists (a declined host start created it), so the
		// cron timer reaches it as a signal (SCH-9, EFR-6).
		rig.now = due.Add(-time.Hour)
		if err := rig.start("aegis.host.started", "host-started:h1", map[string]any{"instance": "h1", "at": rig.now}); err != nil {
			t.Fatal(err)
		}
		cron := map[string]any{"v": 1, "kind": "timer", "name": "cron", "type": "reconcile_gate", "key": "all",
			"due": due.Format(time.RFC3339Nano), "recurring": true}
		dueMS := fmt.Sprint(due.UnixMilli())
		deliverLate := func(msgID string, delay time.Duration) {
			t.Helper()
			rig.now = due.Add(delay)
			if err := rig.deliver("aegis.timer.reconcile_gate", msgID, cron, rig.now); err != nil {
				t.Fatal(err)
			}
			if err := rig.drain(); err != nil {
				t.Fatal(err)
			}
		}
		deliverLate("cron:reconcile_gate:cron:"+dueMS, 7*time.Minute+333*time.Millisecond)
		runs := rig.publicationsFor("aegis.reconcile.run")
		if len(runs) != 1 || runs[0].msgID != "rcn-run:all:"+dueMS {
			t.Fatalf("delayed cron published %#v, want rcn-run:all:%s", runs, dueMS)
		}
		body := decodeTestObject(t, runs[0].data)
		if body["run"] != "all:"+dueMS || body["trigger"] != dueMS || body["mode"] != "report" || body["by"] != "cron" {
			t.Fatalf("delayed cron run = %#v", body)
		}
		if rig.record("all").Data["running"] != "all:"+dueMS {
			t.Fatalf("gate tracks %#v", rig.record("all").Data["running"])
		}

		// The run ends; the same due then arrives again, much later: as the
		// same message it is a duplicate, and under another stream message id
		// it still names the same run and rcn-run message id.
		rig.now = rig.now.Add(time.Minute)
		if err := rig.start("aegis.sig.reconcile_gate", "rcn-finished:all:"+dueMS, map[string]any{"run": "all:" + dueMS, "finished_at": rig.now.Format(time.RFC3339Nano)}); err != nil {
			t.Fatal(err)
		}
		deliverLate("cron:reconcile_gate:cron:"+dueMS, 40*time.Minute)
		if again := rig.publicationsFor("aegis.reconcile.run"); len(again) != 1 {
			t.Fatalf("a duplicate due started another run: %d runs", len(again))
		}
		deliverLate("seq:9001", 50*time.Minute)
		runs = rig.publicationsFor("aegis.reconcile.run")
		if len(runs) != 2 || runs[1].msgID != runs[0].msgID || decodeTestObject(t, runs[1].data)["run"] != "all:"+dueMS {
			t.Fatalf("republished due named another run: %d runs", len(runs))
		}
	})
}
