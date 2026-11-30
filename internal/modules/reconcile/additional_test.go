package reconcile

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func testRCN1RequestWithoutMessageID(t *testing.T) {
	t.Helper()
	t.Run("Request without message id", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		request := map[string]any{"scope": "all", "by": "operator"}
		if err := rig.deliver("aegis.reconcile.request", "", request, rig.now); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		runs := rig.publicationsFor("aegis.reconcile.run")
		if len(runs) != 1 {
			t.Fatalf("request without message id produced %d runs", len(runs))
		}
		body := decodeTestObject(t, runs[0].data)
		if body["mode"] != "report" || !strings.HasPrefix(body["run"].(string), "all:seq:") {
			t.Fatalf("request was not accepted with sequence identity: %#v", body)
		}
	})
}

func testRCN2RunWatch(t *testing.T) {
	t.Helper()
	t.Run("Run watch loses an abandoned run", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		if err := rig.start("aegis.reconcile.request", "req:lost", map[string]any{"scope": "all", "mode": "report", "by": "cli"}); err != nil {
			t.Fatal(err)
		}
		if err := rig.fireTimer("run_watch", rig.now.Add(gateWatchAfter)); err != nil {
			t.Fatal(err)
		}
		gate := rig.record("all")
		if gate.Data["running"] != "" || gate.Data["run_deadline_ms"] != float64(0) && gate.Data["run_deadline_ms"] != int64(0) {
			t.Fatalf("run_watch did not release the gate: %#v", gate.Data)
		}
		if !strings.Contains(rig.logs.String(), "lost_run") {
			t.Fatalf("missing lost_run outcome: %s", rig.logs.String())
		}
	})

	t.Run("Finished run ignores its old watch", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		if err := rig.start("aegis.reconcile.request", "req:done", map[string]any{"scope": "all", "mode": "report", "by": "cli"}); err != nil {
			t.Fatal(err)
		}
		// E-23 / F-19: the finished transition cancels run_watch, so the stale
		// delivery this subtest simulates is a redelivery of an already
		// cancelled timer message (at-least-once semantics), not an armed one.
		rig.mu.Lock()
		var stale effectrt.Timer
		for _, timer := range rig.timers {
			if timer.Name == "run_watch" {
				stale = timer
				break
			}
		}
		rig.mu.Unlock()
		if stale.TimerID == "" {
			t.Fatal("run_watch was not armed for the run")
		}
		run := "all:req:done"
		if err := rig.start("aegis.sig.reconcile_gate", "finished:done", map[string]any{"run": run, "finished_at": rig.now}); err != nil {
			t.Fatal(err)
		}
		finished := rig.record("all").Data["last_finished_ms"]
		rig.now = rig.now.Add(gateWatchAfter)
		if err := rig.deliver("aegis.timer."+rig.name, stale.MsgID, json.RawMessage(stale.Data), rig.now); err != nil {
			t.Fatal(err)
		}
		gate := rig.record("all")
		if gate.Data["running"] != "" || gate.Data["last_finished_ms"] != finished || strings.Contains(rig.logs.String(), "lost_run") {
			t.Fatalf("stale watch damaged a finished gate: %#v", gate.Data)
		}
	})

	t.Run("Finished run cancels its run_watch timer", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		if err := rig.start("aegis.reconcile.request", "req:cancelled", map[string]any{"scope": "all", "mode": "report", "by": "cli"}); err != nil {
			t.Fatal(err)
		}
		run := "all:req:cancelled"
		if err := rig.start("aegis.sig.reconcile_gate", "finished:cancelled", map[string]any{"run": run, "finished_at": rig.now}); err != nil {
			t.Fatal(err)
		}
		// E-23 / F-19: the reconcile-finished transition cancels run_watch
		// with cancel_timers (amendment P-11), so the gate holds no pending
		// watch timer after a clean finish.
		if err := rig.fireTimer("run_watch", rig.now.Add(gateWatchAfter)); err == nil {
			t.Fatalf("run_watch stayed armed after the run finished")
		} else if !strings.Contains(err.Error(), "is not armed") {
			t.Fatalf("unexpected fireTimer error: %v", err)
		}
	})
}

func testRCN7ConfiguredEmptySink(t *testing.T) {
	t.Helper()
	t.Run("Configured empty report sink", func(t *testing.T) {
		rig := newTestRig(t, "reconcile", newTestFixtures(), func(settings map[string]any) {
			settings["report"] = map[string]any{"issue": "SRE-9"}
			settings["report_empty"] = true
		})
		startTestRun(t, rig, "report")
		comments := rig.commandsFor("youtrack.comment")
		if len(comments) != 1 || comments[0].Args["issue"] != "SRE-9" {
			t.Fatalf("report_empty did not use the configured sink: %#v", comments)
		}
		text := comments[0].Args["text"].(string)
		if !strings.Contains(text, "reconcile/all:req-1.json") || !strings.Contains(text, "7 d") {
			t.Fatalf("empty report text lacks object or retention: %q", text)
		}
	})
}

func testRCN9SecondForceIsIdempotent(t *testing.T) {
	t.Helper()
	t.Run("Second force over unchanged facts", func(t *testing.T) {
		first := newTestRig(t, "reconcile", fiveCategoryFixtures(), nil)
		startTestRun(t, first, "force")
		if len(first.fixtures.changes) != 3 {
			t.Fatalf("first force made %d tracked YouTrack writes, want three", len(first.fixtures.changes))
		}
		for _, changed := range first.fixtures.changes {
			if !changed {
				t.Fatal("first force reused an external write unexpectedly")
			}
		}
		secondFixtures := fiveCategoryFixtures()
		secondFixtures.links = first.fixtures.links
		secondFixtures.states = first.fixtures.states
		second := newTestRig(t, "reconcile", secondFixtures, nil)
		startTestRun(t, second, "force")
		if len(secondFixtures.changes) != 3 {
			t.Fatalf("second force made %d repair calls, want three idempotent calls", len(secondFixtures.changes))
		}
		for _, changed := range secondFixtures.changes {
			if changed {
				t.Fatal("second force changed an external item")
			}
		}
		for _, subject := range []string{"aegis.effect.recheck.youtrack", "aegis.sig.ticket", "aegis.in.youtrack.state"} {
			firstIDs := []string{}
			for _, publication := range first.publicationsFor(subject) {
				firstIDs = append(firstIDs, publication.msgID)
			}
			secondIDs := []string{}
			for _, publication := range second.publicationsFor(subject) {
				secondIDs = append(secondIDs, publication.msgID)
			}
			if !reflect.DeepEqual(firstIDs, secondIDs) {
				t.Fatalf("repair identities changed on %s: %v != %v", subject, firstIDs, secondIDs)
			}
		}
	})
}

func testRCN10MaxRun(t *testing.T) {
	t.Helper()
	t.Run("Maximum run duration", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.results["store.scan"] = []testEffectResult{{hold: true, output: map[string]any{"outcome": "page", "items": []any{}, "next_cursor": nil}}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		rig.now = rig.now.Add(16 * time.Minute)
		if err := rig.releaseHeld(); err != nil {
			t.Fatal(err)
		}
		report := fixtures.objects["reconcile/all:req-1.json"].content
		if report["partial"] != true {
			t.Fatalf("max_run did not produce a partial report: %#v", report)
		}
		if scans := rig.commandsFor("store.scan"); len(scans) != 1 {
			t.Fatalf("run continued collection after max_run: %d scans", len(scans))
		}
	})
}

func testRCN10RepairDeadline(t *testing.T) {
	t.Helper()
	t.Run("Deadline between repair dispatches", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1", "sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()})
		rig := newTestRig(t, "reconcile", fixtures, func(settings map[string]any) { settings["max_run"] = "4s" })
		startTestRun(t, rig, "force")
		if rechecks := rig.publicationsFor("aegis.effect.recheck.youtrack"); len(rechecks) != 0 {
			t.Fatalf("repair was emitted at the max_run boundary: %#v", rechecks)
		}
		report := fixtures.objects["reconcile/all:req-1.repairs.json"].content
		if report["partial"] != true || report["counts"] == nil || report["findings"] == nil {
			t.Fatalf("deadline repairs report is incomplete: %#v", report)
		}
		repairs := report["repairs"].([]any)
		if len(repairs) != 1 || repairs[0].(map[string]any)["reason"] != "max_run" {
			t.Fatalf("remaining repair was not marked max_run: %#v", repairs)
		}
	})
}

func testRCN11NoRoomForRetry(t *testing.T) {
	t.Helper()
	t.Run("Expired read without run budget", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "SRE-12", testBaseTime.Add(-time.Hour)))
		fixtures.put("data", "ticket.SRE-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
		fixtures.results["youtrack.get_issue"] = []testEffectResult{{status: "expired", hold: true}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		rig.now = rig.now.Add(16 * time.Minute)
		if err := rig.releaseHeld(); err != nil {
			t.Fatal(err)
		}
		if calls := rig.commandsFor("youtrack.get_issue"); len(calls) != 1 {
			t.Fatalf("read was retried without max_run room: %d calls", len(calls))
		}
		if !fixtures.objects["reconcile/all:req-1.json"].content["partial"].(bool) {
			t.Fatal("unretried read did not make the report partial")
		}
	})
}

func testRCN15CreatingProcess(t *testing.T) {
	t.Helper()
	t.Run("Creating process repaired", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "tkr."+testHashA+".4868", map[string]any{"state": "creating", "data": map[string]any{}})
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		signals := rig.publicationsFor("aegis.sig.ticket")
		if len(signals) != 1 || decodeTestObject(t, signals[0].data)["key"] != testHashA+":4868" {
			t.Fatalf("creating process did not receive retry_create: %#v", signals)
		}
	})
}
