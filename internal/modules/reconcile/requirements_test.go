package reconcile

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

const (
	testHashA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testHashB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testHashC = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
)

func TestRCN1ProcessTypesAndTriggers(t *testing.T) {
	t.Run("Requested run", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		request := map[string]any{"scope": "all", "mode": "report", "by": "cli"}
		if err := rig.start("aegis.reconcile.request", "rcnreq:op:req-1", request); err != nil {
			t.Fatal(err)
		}
		runs := rig.publicationsFor("aegis.reconcile.run")
		if len(runs) != 1 {
			t.Fatalf("got %d run events, want one", len(runs))
		}
		if runs[0].msgID != "rcn-run:all:rcnreq:op:req-1" {
			t.Fatalf("wrong run message id %q", runs[0].msgID)
		}
		body := decodeTestObject(t, runs[0].data)
		if body["run"] != "all:rcnreq:op:req-1" || body["scope"] != "all" || body["mode"] != "report" || body["by"] != "cli" {
			t.Fatalf("wrong run body: %#v", body)
		}
		gate := rig.record("all")
		if gate.Data["running"] != "all:rcnreq:op:req-1" || gate.Data["run_deadline_ms"] == 0 {
			t.Fatalf("gate did not track the accepted run: %#v", gate.Data)
		}
		runRig := newTestRig(t, "reconcile", newTestFixtures(), nil)
		if err := runRig.start("aegis.reconcile.run", runs[0].msgID, body); err != nil {
			t.Fatalf("emitted run did not start: %v", err)
		}
		if record := runRig.record("all:rcnreq:op:req-1"); record.State != "finished" {
			t.Fatalf("run did not execute through the engine: %s", record.State)
		}
	})

	t.Run("Second cron run", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		rig.now = time.Date(2026, 11, 22, 6, 17, 0, 0, time.UTC)
		cron := func(due time.Time) map[string]any {
			return map[string]any{"v": 1, "kind": "timer", "name": "cron", "type": "reconcile_gate", "key": "all", "due": due, "recurring": true}
		}
		if err := rig.start("aegis.timer.reconcile_gate", "cron:0617", cron(rig.now)); err != nil {
			t.Fatal(err)
		}
		first := rig.publicationsFor("aegis.reconcile.run")
		if len(first) != 1 {
			t.Fatalf("first cron emitted %d runs", len(first))
		}
		firstRun := decodeTestObject(t, first[0].data)["run"].(string)
		rig.now = rig.now.Add(10 * time.Minute)
		if err := rig.start("aegis.sig.reconcile_gate", "finished:0617", map[string]any{"run": firstRun, "finished_at": rig.now}); err != nil {
			t.Fatal(err)
		}
		rig.now = time.Date(2026, 11, 22, 12, 17, 0, 0, time.UTC)
		if err := rig.start("aegis.timer.reconcile_gate", "cron:1217", cron(rig.now)); err != nil {
			t.Fatal(err)
		}
		runs := rig.publicationsFor("aegis.reconcile.run")
		if len(runs) != 2 {
			t.Fatalf("second cron produced %d total runs, want two", len(runs))
		}
		second := decodeTestObject(t, runs[1].data)
		if second["run"] == firstRun || second["mode"] != "report" {
			t.Fatalf("second cron did not start an independent report run: %#v", second)
		}
	})

	t.Run("Recurring timer uses data due when event at differs", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		due := time.Date(2026, 11, 22, 6, 17, 0, 0, time.UTC)
		rig.now = due.Add(-time.Hour)
		if err := rig.start("aegis.host.started", "host-started:recurring-at", map[string]any{"instance": "recurring-at", "at": rig.now}); err != nil {
			t.Fatal(err)
		}
		at := due.Add(7*time.Minute + 333*time.Millisecond)
		rig.now = at
		dueMS := fmt.Sprint(due.UnixMilli())
		err := rig.engine.Apply(context.Background(), effectrt.Event{
			Kind: "timer", ID: "cron:reconcile_gate:cron:" + dueMS,
			Subject: "aegis.timer.reconcile_gate", At: at, Key: "all", TimerName: "cron", Recurring: true,
			Data: map[string]any{"v": 1, "kind": "timer", "name": "cron", "type": "reconcile_gate", "key": "all",
				"due": due.Format(time.RFC3339Nano), "recurring": true},
		})
		if err != nil {
			t.Fatal(err)
		}
		runs := rig.publicationsFor("aegis.reconcile.run")
		if len(runs) != 1 || runs[0].msgID != "rcn-run:all:"+dueMS {
			t.Fatalf("recurring timer published %#v, want rcn-run:all:%s", runs, dueMS)
		}
		body := decodeTestObject(t, runs[0].data)
		if body["run"] != "all:"+dueMS || body["trigger"] != dueMS {
			t.Fatalf("recurring timer run = %#v, want run and trigger keyed by data.due %s", body, dueMS)
		}
	})

	t.Run("Host start with on_start disabled", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		if err := rig.start("aegis.host.started", "host-started:h2", map[string]any{"instance": "h2", "at": rig.now}); err != nil {
			t.Fatal(err)
		}
		if runs := rig.publicationsFor("aegis.reconcile.run"); len(runs) != 0 {
			t.Fatalf("disabled host start emitted %d runs", len(runs))
		}
		if !strings.Contains(rig.logs.String(), "on_start_disabled") {
			t.Fatalf("missing on_start_disabled outcome: %s", rig.logs.String())
		}
	})
	testRCN1RequestWithoutMessageID(t)
	testRCN1DelayedCronDue(t)
}

func TestRCN2OneRunPerScope(t *testing.T) {
	t.Run("Three hosts start", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, func(settings map[string]any) { settings["on_start"] = true })
		for _, instance := range []string{"h1", "h2", "h3"} {
			if err := rig.start("aegis.host.started", "host-started:"+instance, map[string]any{"instance": instance, "at": rig.now}); err != nil {
				t.Fatal(err)
			}
		}
		if runs := rig.publicationsFor("aegis.reconcile.run"); len(runs) != 1 {
			t.Fatalf("three hosts emitted %d runs, want one", len(runs))
		}
		if got := countTestOutcomes(rig.logs.String(), "reconcile declined", "already_running"); got != 2 {
			t.Fatalf("got %d already_running outcomes, want two: %s", got, rig.logs.String())
		}
	})

	t.Run("Repeated check by command", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		request := map[string]any{"scope": "all", "mode": "force", "by": "ivanov",
			"close_state": "Done", "relink_state": "Duplicate", "relink_link_type": "duplicates"}
		if err := rig.start("aegis.reconcile.request", "rcnreq:cmd:yt:8-1", request); err != nil {
			t.Fatal(err)
		}
		run := "all:rcnreq:cmd:yt:8-1"
		if err := rig.start("aegis.sig.reconcile_gate", "finished:first", map[string]any{"run": run, "finished_at": rig.now}); err != nil {
			t.Fatal(err)
		}
		rig.now = rig.now.Add(3 * time.Minute)
		request["reply_to"] = map[string]any{"source": "youtrack", "issue": "SRE-1", "comment_id": "8-9"}
		if err := rig.start("aegis.reconcile.request", "rcnreq:cmd:yt:8-9", request); err != nil {
			t.Fatal(err)
		}
		if runs := rig.publicationsFor("aegis.reconcile.run"); len(runs) != 1 {
			t.Fatalf("recent request emitted another run: %d", len(runs))
		}
		comments := rig.commandsFor("youtrack.comment")
		if len(comments) != 1 || comments[0].Args["issue"] != "SRE-1" || !strings.Contains(comments[0].Args["text"].(string), "recent") {
			t.Fatalf("wrong recent reply: %#v", comments)
		}
		if comments[0].Args["marker_kind"] != "Comment" {
			t.Fatalf("recent reply is not marked as a comment: %#v", comments[0].Args)
		}
	})
	testRCN2RunWatch(t)
	testRCN2LateFinished(t)
	testRCN2ConcurrentReplicas(t)
}

func TestRCN3FactCollectionThroughReadOperations(t *testing.T) {
	t.Run("Paging", func(t *testing.T) {
		fixtures := newTestFixtures()
		for i := 0; i < 1200; i++ {
			key := "link." + testHashA + string(rune(i%26+'a')) + "-" + time.Duration(i).String()
			fixtures.put("data", key, testLink("open", "1", "SRE-12", testBaseTime.Add(-time.Hour)))
		}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		scans := rig.commandsFor("store.scan")
		linkScans := []map[string]any{}
		for _, command := range scans {
			if command.Args["bucket_alias"] == "data" && command.Args["prefix"] == "link." {
				linkScans = append(linkScans, command.Args)
			}
		}
		if len(linkScans) != 3 {
			t.Fatalf("consumed %d link pages, want three: %#v", len(linkScans), linkScans)
		}
		for i, want := range []any{nil, "500", "1000"} {
			if linkScans[i]["limit"] != float64(500) && linkScans[i]["limit"] != int64(500) {
				t.Fatalf("page %d limit is %#v", i, linkScans[i]["limit"])
			}
			if i == 0 && linkScans[i]["cursor"] != nil || i > 0 && linkScans[i]["cursor"] != want {
				t.Fatalf("page %d cursor is %#v, want %#v", i, linkScans[i]["cursor"], want)
			}
		}
	})

	t.Run("Truncated search is partial", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.searchPartial = true
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		report := fixtures.objects["reconcile/all:req-1.json"].content
		if report["partial"] != true {
			t.Fatalf("truncated search did not mark report partial: %#v", report)
		}
	})
	testRCN3TicketProcessReadFailure(t)
}

func TestRCN4FindingCategories(t *testing.T) {
	t.Run("Lost closure", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "SRE-12", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "ticket.SRE-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
		fixtures.issues["SRE-12"] = testIssue(testBaseTime.Add(-5*time.Minute).UnixMilli(), testMarker(testHashA, "4868"))
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		report := fixtures.objects["reconcile/all:req-1.json"].content
		counts := report["counts"].(map[string]any)
		if counts["state_mismatch"] != float64(1) {
			t.Fatalf("wrong mismatch count: %#v", counts)
		}
		findings := report["findings"].([]any)
		if len(findings) != 1 {
			t.Fatalf("got %d findings, want one: %#v", len(findings), findings)
		}
		finding := findings[0].(map[string]any)
		if finding["category"] != "state_mismatch" || finding["issue"] != "SRE-12" || finding["link"] != linkKey {
			t.Fatalf("wrong finding: %#v", finding)
		}
	})

	t.Run("Failed create is reported", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "tkr."+testHashA+".4868", map[string]any{"state": "failed", "data": map[string]any{"fail_reason": "terminal"}})
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		findings := fixtures.objects["reconcile/all:req-1.json"].content["findings"].([]any)
		if len(findings) != 1 {
			t.Fatalf("got %d findings: %#v", len(findings), findings)
		}
		finding := findings[0].(map[string]any)
		if finding["category"] != "link_no_ticket" || finding["create_state"] != "failed" {
			t.Fatalf("wrong failed-create finding: %#v", finding)
		}
	})
}
