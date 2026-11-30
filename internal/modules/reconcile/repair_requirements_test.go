package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

func TestRCN11WaitingReaction(t *testing.T) {
	t.Run("YouTrack rate limit", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.results["youtrack.search_issues"] = []testEffectResult{{hold: true}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		commands := rig.commandsFor("youtrack.search_issues")
		if len(commands) != 1 {
			t.Fatalf("search did not remain in one slot: %#v", commands)
		}
		before := rig.record("all:req-1")
		deadline := before.Slots["search"].Deadline
		generation := before.Slots["search"].Gen
		command := commands[0]
		expected := rig.now.Add(30 * time.Second)
		waiting := map[string]any{
			"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
			"target": command.Target, "op": command.Op, "caller": command.Caller,
			"seq": 1, "at": rig.now, "reason": "local_limit",
			"limiter_keys":   []string{"youtrack.write"},
			"expected_start": expected, "wait_ms": 30000,
			"deferrals": 1, "queued_ahead": 2, "rate": map[string]any{"per_second": 2, "burst": 4},
			"not_after": command.NotAfter, "effect_key": command.EffectKey,
		}
		if err := rig.deliver("aegis.wait.reconcile", "wait:"+command.CmdID+":1", waiting, rig.now); err != nil {
			t.Fatal(err)
		}
		during := rig.record("all:req-1")
		slot := during.Slots["search"]
		if slot.Status != "armed" || slot.Gen != generation || !slot.Deadline.Equal(deadline) || slot.Waiting["expected_start"] != expected.Format(time.RFC3339Nano) {
			t.Fatalf("waiting changed the slot instead of deferring: before=%#v after=%#v", before.Slots["search"], slot)
		}
		if _, beyond := slot.Waiting["beyond_deadline"]; beyond {
			t.Fatalf("30-second wait was incorrectly beyond deadline: %#v", slot.Waiting)
		}
		if err := rig.releaseHeld(); err != nil {
			t.Fatal(err)
		}
		if record := rig.record("all:req-1"); record.State != "finished" {
			t.Fatalf("run did not continue after the held result: %#v\nlogs:\n%s", record, rig.logs.String())
		}
		if got := len(rig.commandsFor("youtrack.search_issues")); got != 1 {
			t.Fatalf("waiting restarted the search: %d calls", got)
		}
	})

	t.Run("Wait beyond the deadline", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "SRE-12", testBaseTime.Add(-time.Hour)))
		fixtures.put("data", "ticket.SRE-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
		fixtures.issues["SRE-12"] = testIssue(nil, testMarker(testHashA, "4868"))
		fixtures.results["youtrack.get_issue"] = []testEffectResult{{status: "expired", hold: true}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		commands := rig.commandsFor("youtrack.get_issue")
		if len(commands) != 1 {
			t.Fatalf("got %d get_issue calls before wait", len(commands))
		}
		before := rig.record("all:req-1")
		deadline := before.Slots["issues"].Deadline
		command := commands[0]
		waiting := map[string]any{
			"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
			"target": command.Target, "op": command.Op, "caller": command.Caller,
			"seq": 1, "at": rig.now, "reason": "local_limit",
			"limiter_keys":   []string{"youtrack.write"},
			"expected_start": deadline.Add(time.Minute), "wait_ms": 60000,
			"deferrals": 1, "queued_ahead": 2, "rate": map[string]any{"per_second": 2, "burst": 4},
			"not_after": command.NotAfter, "effect_key": command.EffectKey,
		}
		if err := rig.deliver("aegis.wait.reconcile", "wait:"+command.CmdID+":1", waiting, rig.now); err != nil {
			t.Fatal(err)
		}
		waited := rig.record("all:req-1").Slots["issues"]
		if waited.Waiting["beyond_deadline"] != true || !waited.Deadline.Equal(deadline) {
			t.Fatalf("deadline wait changed the bound or missed its marker: %#v", waited)
		}
		rig.now = testBaseTime.Add(13 * time.Minute)
		if err := rig.releaseHeld(); err != nil {
			t.Fatal(err)
		}
		calls := rig.commandsFor("youtrack.get_issue")
		if len(calls) != 2 || calls[0].CmdID == calls[1].CmdID {
			t.Fatalf("expired read was not retried exactly once as a new call: %#v\nrecord: %#v\nlogs:\n%s", calls, rig.record("all:req-1"), rig.logs.String())
		}
		if record := rig.record("all:req-1"); record.State != "finished" {
			t.Fatalf("retry did not finish: %s", record.State)
		}
	})

	t.Run("Sink send is not skipped", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.results["youtrack.comment"] = []testEffectResult{{hold: true}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		run := testRun("report")
		run["reply_to"] = map[string]any{"source": "youtrack", "issue": "SRE-1", "comment_id": "8-9"}
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", run); err != nil {
			t.Fatal(err)
		}
		commands := rig.commandsFor("youtrack.comment")
		if len(commands) != 1 {
			t.Fatalf("reply was skipped before waiting: %d", len(commands))
		}
		command := commands[0]
		waiting := map[string]any{
			"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
			"target": command.Target, "op": command.Op, "caller": command.Caller,
			"seq": 1, "at": rig.now, "reason": "local_limit",
			"limiter_keys":   []string{"youtrack.write"},
			"expected_start": rig.now.Add(30 * time.Second), "wait_ms": 30000,
			"deferrals": 1, "queued_ahead": 2, "rate": map[string]any{"per_second": 2, "burst": 4},
			"not_after": command.NotAfter, "effect_key": command.EffectKey,
		}
		if err := rig.deliver("aegis.wait.reconcile", "wait:"+command.CmdID+":1", waiting, rig.now); err != nil {
			t.Fatal(err)
		}
		if err := rig.releaseHeld(); err != nil {
			t.Fatal(err)
		}
		if record := rig.record("all:req-1"); record.State != "finished" || len(rig.commandsFor("youtrack.comment")) != 1 {
			t.Fatalf("sink did not finish after its result: %#v", record)
		}
	})
	testRCN11NoRoomForRetry(t)
}

func TestRCN12ReconciliationOutcomeRecords(t *testing.T) {
	t.Run("Finished", func(t *testing.T) {
		rig := newTestRig(t, "reconcile", fiveCategoryFixtures(), nil)
		startTestRun(t, rig, "force")
		record := rig.record("all:req-1")
		if record.Result["outcome"] != "complete" || record.Result["partial"] != false {
			t.Fatalf("wrong terminal outcome: %#v", record.Result)
		}
		counts := record.Result["counts"].(map[string]any)
		for _, category := range []string{"sent_no_done", "link_no_ticket", "marked_no_link", "state_mismatch", "ticket_unbound"} {
			if fmt.Sprint(counts[category]) != "1" {
				t.Fatalf("finished outcome lacks %s: %#v", category, counts)
			}
		}
		logs := rig.logs.String()
		for _, outcome := range []string{"reconcile started", "reconcile repair", "reconcile finished"} {
			if !strings.Contains(logs, outcome) {
				t.Fatalf("missing outcome %q: %s", outcome, logs)
			}
		}
		if got := strings.Count(logs, `"msg":"reconcile repair"`); got != 6 {
			t.Fatalf("got %d repair outcomes, want one for each of six actions: %s", got, logs)
		}
	})
	testRCN12OutcomeRecordFields(t)
}

func TestRCN13Settings(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(map[string]any)
		want   string
	}{
		{name: "Empty unresolved states", mutate: func(settings map[string]any) { settings["unresolved_states"] = []any{} }, want: "must not be empty"},
		{name: "Obsolete repair switch", mutate: func(settings map[string]any) { settings["repair_enabled"] = true }, want: "repair_enabled"},
		{name: "Obsolete repair categories", mutate: func(settings map[string]any) {
			settings["repair"] = map[string]any{"categories": []any{"sent_no_done"}}
		}, want: "repair"},
		{name: "Cron period too long", mutate: func(settings map[string]any) { settings["cron"] = "0 0 1 1 *" }, want: "exceeds 5d"},
	} {
		t.Run(test.name, func(t *testing.T) {
			set, _ := loadTestDefinitions(t, test.mutate)
			for _, name := range []string{"reconcile", "reconcile_gate"} {
				reason, disabled := set.Disabled[name]
				if !disabled || !strings.Contains(reason, test.want) {
					t.Fatalf("%s accepted invalid settings: %q", name, reason)
				}
			}
		})
	}

	t.Run("Host-start run enabled", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, func(settings map[string]any) { settings["on_start"] = true })
		if err := rig.start("aegis.host.started", "host-started:h1", map[string]any{"instance": "h1", "at": rig.now}); err != nil {
			t.Fatal(err)
		}
		runs := rig.publicationsFor("aegis.reconcile.run")
		if len(runs) != 1 {
			t.Fatalf("enabled host start emitted %d runs", len(runs))
		}
		body := decodeTestObject(t, runs[0].data)
		if body["scope"] != "all" || body["mode"] != "report" {
			t.Fatalf("wrong host-start run: %#v", body)
		}
	})
	testRCN13SchedulerCronCompatibility(t)
}

func TestRCN14RepairOfSentNoDone(t *testing.T) {
	t.Run("Stuck comment write", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1", "sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()})
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		rechecks := rig.publicationsFor("aegis.effect.recheck.youtrack")
		if len(rechecks) != 1 || rechecks[0].msgID != "recheck:c7" {
			t.Fatalf("wrong recheck request: %#v", rechecks)
		}
		body := decodeTestObject(t, rechecks[0].data)
		// F-305: the EFC-19 message {v: 1, kind: "recheck", target, cmd_id, by, at}.
		if body["v"] != float64(1) || body["kind"] != "recheck" || body["target"] != "youtrack" || body["cmd_id"] != "c7" ||
			body["by"] != "test" || len(body) != 6 {
			t.Fatalf("wrong recheck body: %#v", body)
		}
		if at, err := time.Parse("2006-01-02T15:04:05.000Z", fmt.Sprint(body["at"])); err != nil || at.Before(testBaseTime) {
			t.Fatalf("recheck at %v is not an RFC 3339 UTC millisecond time of the run: %v", body["at"], err)
		}
		if comments := rig.commandsFor("youtrack.comment"); len(comments) != 0 {
			t.Fatalf("run repeated the stuck comment: %#v", comments)
		}
		if _, exists := fixtures.buckets["effects"]["done.c7"]; exists {
			t.Fatal("run wrote done.c7")
		}
		repairs := fixtures.objects["reconcile/all:req-1.repairs.json"].content["repairs"].([]any)
		if len(repairs) != 1 || repairs[0].(map[string]any)["action"] != "recheck" {
			t.Fatalf("recheck was not recorded without waiting: %#v", repairs)
		}
	})
	testRCN14SecretSafety(t)
}

func TestRCN15RepairOfLinkNoTicket(t *testing.T) {
	t.Run("Failed create repaired", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "tkr."+testHashA+".4868", map[string]any{"state": "failed", "data": map[string]any{"fail_reason": "terminal"}})
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		signals := rig.publicationsFor("aegis.sig.ticket")
		if len(signals) != 1 {
			t.Fatalf("got %d retry signals", len(signals))
		}
		body := decodeTestObject(t, signals[0].data)
		// F-256: both producers publish the ticket engine's control shape
		// {signal: "retry_create", from, by, key: "<H>:<E>"}.
		if body["signal"] != "retry_create" || body["from"] != "reconcile" || body["by"] != "test" || body["key"] != testHashA+":4868" {
			t.Fatalf("wrong retry_create signal: %#v", body)
		}
		if len(rig.commandsFor("youtrack.create_issue")) != 0 {
			t.Fatal("reconciliation created the issue directly")
		}
	})

	t.Run("Missing ticket process", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "", testBaseTime.Add(-2*time.Hour)))
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		if signals := rig.publicationsFor("aegis.sig.ticket"); len(signals) != 0 {
			t.Fatalf("missing ticket process received a retry: %#v", signals)
		}
		repairs := fixtures.objects["reconcile/all:req-1.repairs.json"].content["repairs"].([]any)
		if len(repairs) != 1 || repairs[0].(map[string]any)["reason"] != "no_ticket_process" {
			t.Fatalf("missing process was not left for a human: %#v", repairs)
		}
	})
	testRCN15CreatingProcess(t)
	testRCN15TransitionErrorProcess(t)
}

func TestRCN16RepairOfMarkedNoLink(t *testing.T) {
	t.Run("Lost race leaves a duplicate", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "SRE-11", testBaseTime.Add(-2*time.Hour)))
		fixtures.issues["SRE-11"] = testIssue(nil, testMarker(testHashA, "4868"))
		marked := testIssue(nil, testMarker(testHashA, "4868"))
		marked["issue"] = "SRE-12"
		marked["own"] = true
		fixtures.searchItems = []any{marked}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		links := rig.commandsFor("youtrack.link_issues")
		states := rig.commandsFor("youtrack.set_state")
		if len(links) != 1 || links[0].Args["issue"] != "SRE-12" || links[0].Args["other"] != "SRE-11" || links[0].Args["link_type"] != "duplicates" || links[0].Args["direction"] != "outward" {
			t.Fatalf("wrong duplicate link repair: %#v", links)
		}
		if len(states) != 1 || states[0].Args["issue"] != "SRE-12" || states[0].Args["state"] != "Duplicate" || fmt.Sprint(states[0].Args["only_if"]) != "[Open In Progress]" {
			t.Fatalf("wrong duplicate state repair: %#v", states)
		}
		if indexOfPublication(rig.publicationSnapshot(), "aegis.cmd.youtrack.link_issues") > indexOfPublication(rig.publicationSnapshot(), "aegis.cmd.youtrack.set_state") {
			t.Fatal("set_state ran before link_issues")
		}
	})

	t.Run("Open ticketless link retries normal create path", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "", testBaseTime.Add(-time.Minute)))
		fixtures.put("data", "tkr."+testHashA+".4868", map[string]any{"state": "failed", "data": map[string]any{"fail_reason": "terminal"}})
		marked := testIssue(nil, testMarker(testHashA, "4868"))
		marked["issue"] = "SRE-12"
		marked["own"] = true
		fixtures.searchItems = []any{marked}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		signals := rig.publicationsFor("aegis.sig.ticket")
		if len(signals) != 1 || decodeTestObject(t, signals[0].data)["key"] != testHashA+":4868" || len(rig.commandsFor("youtrack.create_issue")) != 0 {
			t.Fatalf("marked issue did not reuse normal create/attach path: %#v", signals)
		}
	})

	t.Run("Closed episode closes marked issue", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("closed", "4868", "SRE-11", testBaseTime.Add(-2*time.Hour)))
		marked := testIssue(nil, testMarker(testHashA, "4868"))
		marked["issue"] = "SRE-12"
		marked["own"] = true
		fixtures.searchItems = []any{marked}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		states := rig.commandsFor("youtrack.set_state")
		if len(states) != 1 || states[0].Args["state"] != "Done" || states[0].Args["issue"] != "SRE-12" || len(rig.commandsFor("youtrack.link_issues")) != 0 {
			t.Fatalf("superseded marked issue was not closed: %#v", states)
		}
	})
	testRCN16DuplicateFacts(t)
}

func TestRCN17RepairOfTicketUnbound(t *testing.T) {
	t.Run("Index points to a relinked link", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		index := map[string]any{"link": linkKey, "links": []any{linkKey}}
		link := testLink("open", "4868", "SRE-40", testBaseTime.Add(-2*time.Hour))
		fixtures.put("data", linkKey, link)
		fixtures.put("data", "ticket.SRE-12", index)
		fixtures.issues["SRE-12"] = testIssue(nil, nil)
		fixtures.issues["SRE-40"] = testIssue(nil, testMarker(testHashA, "4868"))
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		links := rig.commandsFor("youtrack.link_issues")
		states := rig.commandsFor("youtrack.set_state")
		if len(links) != 1 || links[0].Args["other"] != "SRE-40" || len(states) != 1 || states[0].Args["state"] != "Duplicate" {
			t.Fatalf("wrong unbound repair: links=%#v states=%#v", links, states)
		}
		if fmt.Sprint(fixtures.buckets["data"]["ticket.SRE-12"]) != fmt.Sprint(index) {
			t.Fatal("repair mutated ticket.SRE-12")
		}
		if fmt.Sprint(fixtures.buckets["data"][linkKey]) != fmt.Sprint(link) {
			t.Fatal("repair mutated the link record")
		}
	})

	t.Run("Several listed links bound to other tickets", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkX := "link." + strings.Repeat("f", 64)
		linkH := "link." + testHashA
		linkK := "link." + testHashB
		fixtures.put("data", "ticket.SRE-12", map[string]any{"link": linkX, "links": []any{linkX, linkH, linkK}})
		fixtures.put("data", linkH, testLink("open", "1", "SRE-40", testBaseTime.Add(-time.Hour)))
		fixtures.put("data", linkK, testLink("open", "1", "SRE-55", testBaseTime.Add(-time.Hour)))
		fixtures.issues["SRE-12"] = testIssue(nil, nil)
		fixtures.issues["SRE-40"] = testIssue(nil, testMarker(testHashA, "1"))
		fixtures.issues["SRE-55"] = testIssue(nil, testMarker(testHashB, "1"))
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		links := rig.commandsFor("youtrack.link_issues")
		if len(links) != 1 || links[0].Args["other"] != "SRE-40" || links[0].Args["other"] == "SRE-55" {
			t.Fatalf("did not choose the first present relinked link: %#v", links)
		}
		for _, command := range append(rig.commandsFor("youtrack.link_issues"), rig.commandsFor("youtrack.set_state")...) {
			if command.Args["other"] == "SRE-55" || command.Args["issue"] == "SRE-55" {
				t.Fatalf("later ticket SRE-55 was written: %#v", command.Args)
			}
		}
	})

	t.Run("Every listed link is absent", func(t *testing.T) {
		fixtures := newTestFixtures()
		missing := "link." + testHashA
		fixtures.put("data", "ticket.SRE-12", map[string]any{"link": missing, "links": []any{missing}})
		fixtures.issues["SRE-12"] = testIssue(nil, nil)
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		states := rig.commandsFor("youtrack.set_state")
		if len(states) != 1 || states[0].Args["issue"] != "SRE-12" || states[0].Args["state"] != "Done" || fmt.Sprint(states[0].Args["only_if"]) != "[Open In Progress]" {
			t.Fatalf("absent-link unbound repair is wrong: %#v", states)
		}
	})
}

func indexOfPublication(publications []testPublication, subject string) int {
	for i, publication := range publications {
		if publication.subject == subject {
			return i
		}
	}
	return -1
}

// TestRCNForceValuesRequired pins E-25 / F-166 (amendment P-32): a force
// reconciliation request or run without close_state, relink_state and
// relink_link_type is refused — the gate declines with force_values_required
// and the run declines the same way — while scheduled and startup report runs
// need no values.
func TestRCNForceValuesRequired(t *testing.T) {
	t.Run("gate declines a force request without values", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		if err := rig.start("aegis.reconcile.request", "req:novalues", map[string]any{"scope": "all", "mode": "force", "by": "operator"}); err != nil {
			t.Fatal(err)
		}
		if runs := rig.publicationsFor("aegis.reconcile.run"); len(runs) != 0 {
			t.Fatalf("force request without values produced %d runs", len(runs))
		}
		if got := countTestOutcomes(rig.logs.String(), "reconcile declined", "force_values_required"); got != 1 {
			t.Fatalf("force_values_required outcomes = %d: %s", got, rig.logs.String())
		}
	})

	t.Run("run declines a force event without values", func(t *testing.T) {
		rig := newTestRig(t, "reconcile", nil, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:novalues", map[string]any{"run": "all:novalues", "scope": "all", "mode": "force", "by": "operator", "trigger": "novalues"}); err != nil {
			t.Fatal(err)
		}
		if _, err := rig.proc.Get(context.Background(), "proc.reconcile."+effectrt.ProcessID("reconcile", "all:novalues")); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("force run without values created a record: %v", err)
		}
		if !strings.Contains(rig.logs.String(), "force_values_required") {
			t.Fatalf("missing force_values_required decline: %s", rig.logs.String())
		}
	})

	t.Run("cron and startup report runs need no values", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, func(settings map[string]any) { settings["on_start"] = true })
		if err := rig.start("aegis.host.started", "host:novalues", map[string]any{"instance": "h1", "at": rig.now}); err != nil {
			t.Fatal(err)
		}
		runs := rig.publicationsFor("aegis.reconcile.run")
		if len(runs) != 1 {
			t.Fatalf("startup run = %d, want one (report mode needs no values)", len(runs))
		}
		var body map[string]any
		if err := json.Unmarshal(runs[0].data, &body); err != nil {
			t.Fatal(err)
		}
		if body["mode"] != "report" || body["close_state"] != nil {
			t.Fatalf("startup run carried force values: %#v", body)
		}
	})
}

// TestRCNRepairsUseConfiguredForceValues pins F-167, F-168 and F-169 with the
// E-25 / F-166 answer (d): the repairs write the close_state, relink_state and
// relink_link_type of the force run, not literals, so non-default allowed
// values reach every repair verb.
func TestRCNRepairsUseConfiguredForceValues(t *testing.T) {
	const closeState, relinkState, relinkType = "Fixed", "Reopened", "duplicates-of"
	forced := func() map[string]any {
		run := testRun("force")
		run["close_state"] = closeState
		run["relink_state"] = relinkState
		run["relink_link_type"] = relinkType
		return run
	}

	t.Run("state_mismatch closed repair writes close_state", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("closed", "4868", "SRE-12", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "ticket.SRE-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
		fixtures.issues["SRE-12"] = testIssue(nil, testMarker(testHashA, "4868"))
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", forced()); err != nil {
			t.Fatal(err)
		}
		if record := rig.record("all:req-1"); record.State != "finished" {
			t.Fatalf("run ended in state %s: %s", record.State, rig.logs.String())
		}
		states := rig.commandsFor("youtrack.set_state")
		if len(states) == 0 || states[0].Args["state"] != closeState {
			t.Fatalf("closed-link repair did not write close_state %q: %#v", closeState, states)
		}
		for _, call := range states {
			if call.Args["state"] == "Done" || call.Args["state"] == "Duplicate" {
				t.Fatalf("repair wrote a literal state: %#v", call.Args)
			}
		}
	})

	t.Run("marked_no_link repairs write relink values", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "SRE-11", testBaseTime.Add(-2*time.Hour)))
		fixtures.issues["SRE-11"] = testIssue(nil, testMarker(testHashA, "4868"))
		marked := testIssue(nil, testMarker(testHashA, "4868"))
		marked["issue"] = "SRE-12"
		marked["own"] = true
		fixtures.searchItems = []any{marked}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", forced()); err != nil {
			t.Fatal(err)
		}
		if record := rig.record("all:req-1"); record.State != "finished" {
			t.Fatalf("run ended in state %s: %s", record.State, rig.logs.String())
		}
		for _, call := range rig.commandsFor("youtrack.link_issues") {
			if call.Args["link_type"] != relinkType {
				t.Fatalf("duplicate link repair did not write relink_link_type %q: %#v", relinkType, call.Args)
			}
		}
		for _, call := range rig.commandsFor("youtrack.set_state") {
			if call.Args["state"] == "Done" || call.Args["state"] == "Duplicate" {
				t.Fatalf("repair wrote a literal state: %#v", call.Args)
			}
		}
	})
}
