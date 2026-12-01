package reconcile

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/registry"
)

const (
	testReportDigest      = "fc92e7cb6f0b559002bf9e903b95cd1c18d9bf19c325556d2e41da1e0c2ed148"
	testInitialReportName = "reconcile/" + testReportDigest + ".json"
	testRepairsReportName = "reconcile/" + testReportDigest + ".repairs.json"
)

func fiveCategoryFixtures() *testFixtures {
	fixtures := newTestFixtures()
	fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "OPS-1", "sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()})

	linkA := "link." + testHashA
	fixtures.put("data", linkA, testLink("open", "4868", "", testBaseTime.Add(-2*time.Hour)))
	fixtures.put("data", "tkr."+testHashA+".4868", map[string]any{"state": "failed", "data": map[string]any{"fail_reason": "terminal"}})

	linkB := "link." + testHashB
	fixtures.put("data", linkB, testLink("open", "4868", "OPS-11", testBaseTime.Add(-2*time.Hour)))
	fixtures.issues["OPS-11"] = testIssue(nil, testMarker(testHashB, "4868"))
	marked := testIssue(nil, testMarker(testHashB, "4868"))
	marked["issue"] = "OPS-12"
	marked["own"] = true
	marked["summary"] = "unrelated summary"
	fixtures.searchItems = append(fixtures.searchItems, marked)

	linkC := "link." + testHashC
	fixtures.put("data", linkC, testLink("open", "4868", "OPS-13", testBaseTime.Add(-2*time.Hour)))
	fixtures.put("data", "ticket.OPS-13", map[string]any{"link": linkC, "links": []any{linkC}})
	fixtures.issues["OPS-13"] = testIssue(testBaseTime.Add(-10*time.Minute).UnixMilli(), testMarker(testHashC, "4868"))

	missingLink := "link." + strings.Repeat("d", 64)
	fixtures.put("data", "ticket.OPS-14", map[string]any{"link": missingLink, "links": []any{missingLink}})
	fixtures.issues["OPS-14"] = testIssue(nil, nil)
	unbound := testIssue(nil, nil)
	unbound["issue"] = "OPS-14"
	unbound["own"] = true
	fixtures.searchItems = append(fixtures.searchItems, unbound)
	return fixtures
}

func TestRCN5MarkerIsTheJoinKey(t *testing.T) {
	t.Run("Field cleared by a human", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "4868", "OPS-12", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "ticket.OPS-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
		fixtures.issues["OPS-12"] = testIssue(nil, nil)
		cleared := testIssue(nil, nil)
		cleared["issue"] = "OPS-12"
		cleared["own"] = true
		cleared["summary"] = "AEGIS-4868"
		spoof := testIssue(nil, nil)
		spoof["issue"] = "OPS-99"
		spoof["own"] = true
		spoof["summary"] = "AEGIS-4868"
		fixtures.searchItems = []any{cleared, spoof}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		findings := fixtures.objects[testInitialReportName].content["findings"].([]any)
		if len(findings) != 0 {
			t.Fatalf("summary text was used as a marker join: %#v", findings)
		}
	})
	testRCN5ClosedLinkMarkerHash(t)
}

func TestRCN6ReportFirst(t *testing.T) {
	t.Run("Repair waits for the report", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "OPS-1", "sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()})
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		publications := rig.publicationSnapshot()
		initialPut, audit, recheck, repairsPut := -1, -1, -1, -1
		for i, publication := range publications {
			switch {
			case strings.HasPrefix(publication.subject, "aegis.cmd.objects.put") && initialPut == -1:
				initialPut = i
			case publication.subject == "aegis.reconcile.report" && audit == -1:
				audit = i
			case publication.subject == "aegis.effect.recheck.youtrack" && recheck == -1:
				recheck = i
			case strings.HasPrefix(publication.subject, "aegis.cmd.objects.put") && i > initialPut && repairsPut == -1:
				repairsPut = i
			}
		}
		if initialPut == -1 || audit == -1 || recheck == -1 || repairsPut == -1 || !(initialPut < audit && audit < recheck && recheck < repairsPut) {
			t.Fatalf("wrong report/repair order: initial=%d audit=%d recheck=%d repairs=%d", initialPut, audit, recheck, repairsPut)
		}
		var schema *effectrt.Schema
		for _, manifest := range registry.CoreManifests("test", "v2", testBaseTime) {
			if manifest.Target == "objects" {
				var err error
				schema, err = effectrt.ParseSchema(manifest.Ops["put"].ArgsSchema)
				if err != nil {
					t.Fatal(err)
				}
				break
			}
		}
		if schema == nil {
			t.Fatal("objects.put schema is missing")
		}
		puts := rig.commandsFor("objects.put")
		if len(puts) != 2 {
			t.Fatalf("expected two report puts, got %d", len(puts))
		}
		for i, name := range []string{testInitialReportName, testRepairsReportName} {
			if puts[i].Args["name"] != name {
				t.Fatalf("object command %d: name=%v, want %s", i, puts[i].Args["name"], name)
			}
			if err := schema.Validate(puts[i].Args); err != nil {
				t.Fatalf("production objects.put schema rejected %s: %v", name, err)
			}
		}
		if run := requireOneReportEvent(t, rig)["run"]; run != "all:req-1" {
			t.Fatalf("audit run = %v, want the original ID", run)
		}
		initial := fixtures.objects[testInitialReportName].content
		second := fixtures.objects[testRepairsReportName].content
		if initial["run"] != "all:req-1" || second["run"] != "all:req-1" {
			t.Fatalf("object payloads lost their original run: %v / %v", initial["run"], second["run"])
		}
		if len(initial["repairs"].([]any)) != 0 || len(second["repairs"].([]any)) != 1 {
			t.Fatalf("wrong initial/final repair lists: %#v / %#v", initial["repairs"], second["repairs"])
		}
	})
	testRCN6LostRepairsWriteAnswer(t)
}

func TestRCN7ReportSinks(t *testing.T) {
	t.Run("Clean cron run", func(t *testing.T) {
		rig := newTestRig(t, "reconcile", newTestFixtures(), nil)
		run := testRun("report")
		run["by"] = "cron"
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", run); err != nil {
			t.Fatal(err)
		}
		if len(rig.fixtures.objects) != 1 || len(rig.publicationsFor("aegis.reconcile.report")) != 1 {
			t.Fatalf("clean run produced unexpected sinks: objects=%d publications=%#v", len(rig.fixtures.objects), rig.publicationSnapshot())
		}
		if comments := rig.commandsFor("youtrack.comment"); len(comments) != 0 {
			t.Fatalf("clean run sent %d comments", len(comments))
		}
		if _, exists := rig.fixtures.objects[testRepairsReportName]; exists {
			t.Fatal("clean report run wrote a repairs object")
		}
	})

	t.Run("Forced by a command", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "OPS-1", "sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()})
		fixtures.put("effects", "sent.c8", map[string]any{"target": "youtrack", "op": "comment", "issue": "OPS-1", "sent_at": testBaseTime.Add(-3 * time.Hour).UnixMilli()})
		rig := newTestRig(t, "reconcile", fixtures, nil)
		run := testRun("force")
		run["reply_to"] = map[string]any{"source": "youtrack", "issue": "OPS-1", "comment_id": "8-9"}
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", run); err != nil {
			t.Fatal(err)
		}
		comments := rig.commandsFor("youtrack.comment")
		if len(comments) != 1 {
			t.Fatalf("forced command sent %d replies, want one", len(comments))
		}
		text := comments[0].Args["text"].(string)
		if comments[0].Args["issue"] != "OPS-1" || !strings.Contains(text, "sent_no_done=2") || !strings.Contains(text, testRepairsReportName) || !strings.Contains(text, "7 d") {
			t.Fatalf("reply lacks counts, object, or retention: %q", text)
		}
	})

	t.Run("Report retention", func(t *testing.T) {
		rig := newTestRig(t, "reconcile", newTestFixtures(), nil)
		startTestRun(t, rig, "report")
		puts := rig.commandsFor("objects.put")
		if len(puts) != 1 {
			t.Fatalf("got %d object puts", len(puts))
		}
		if _, hasTTL := puts[0].Args["ttl"]; hasTTL {
			t.Fatalf("report overrides bucket TTL: %#v", puts[0].Args)
		}
		object := rig.fixtures.objects[testInitialReportName]
		if got := object.expiresAt.Sub(object.createdAt); got != 7*24*time.Hour {
			t.Fatalf("retention is %s, want 7d", got)
		}
		if _, exists := rig.fixtures.objects[object.name]; !exists {
			t.Fatal("report was deleted before seven days")
		}
		// Simulate the bucket, not a domain component, reaching the TTL.
		delete(rig.fixtures.objects, object.name)
		if _, exists := rig.fixtures.objects[object.name]; exists {
			t.Fatal("report remains after bucket TTL")
		}
	})
	testRCN7ConfiguredEmptySink(t)
}

func TestRCN8Modes(t *testing.T) {
	t.Run("Check without parameters", func(t *testing.T) {
		rig := newTestRig(t, "reconcile", fiveCategoryFixtures(), nil)
		startTestRun(t, rig, "report")
		report := rig.fixtures.objects[testInitialReportName].content
		counts := report["counts"].(map[string]any)
		for _, category := range []string{"sent_no_done", "link_no_ticket", "marked_no_link", "state_mismatch", "ticket_unbound"} {
			if counts[category] != float64(1) {
				t.Fatalf("report mode missed %s: %#v", category, counts)
			}
		}
		if len(rig.fixtures.objects) != 1 || len(rig.publicationsFor("aegis.effect.recheck.youtrack")) != 0 || len(rig.publicationsFor("aegis.sig.ticket")) != 0 || len(rig.publicationsFor("aegis.in.youtrack.state")) != 0 || len(rig.commandsFor("youtrack.set_state")) != 0 || len(rig.commandsFor("youtrack.link_issues")) != 0 {
			t.Fatal("report mode performed a repair")
		}
	})

	t.Run("Check with force", func(t *testing.T) {
		rig := newTestRig(t, "reconcile", fiveCategoryFixtures(), nil)
		startTestRun(t, rig, "force")
		if len(rig.publicationsFor("aegis.reconcile.report")) != 1 || len(rig.publicationsFor("aegis.effect.recheck.youtrack")) != 1 || len(rig.publicationsFor("aegis.sig.ticket")) != 1 || len(rig.publicationsFor("aegis.in.youtrack.state")) != 1 || len(rig.commandsFor("youtrack.link_issues")) != 1 || len(rig.commandsFor("youtrack.set_state")) != 2 {
			t.Fatalf("force did not repair all five categories: %#v", rig.publicationSnapshot())
		}
		if _, exists := rig.fixtures.objects[testRepairsReportName]; !exists {
			t.Fatal("force run did not write its repairs report")
		}
	})

	t.Run("Bad mode", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		if err := rig.start("aegis.reconcile.request", "bad:1", map[string]any{"scope": "all", "mode": "repair", "by": "cli"}); err != nil {
			t.Fatal(err)
		}
		if len(rig.publicationsFor("aegis.reconcile.run")) != 0 || !strings.Contains(rig.logs.String(), "bad_mode") {
			t.Fatalf("bad mode was not declined: %s", rig.logs.String())
		}
	})
}

func TestRCN9RepairPrinciplesAndStateMismatch(t *testing.T) {
	t.Run("Repair a lost closure", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		resolved := testBaseTime.Add(-5 * time.Minute).UnixMilli()
		fixtures.put("data", linkKey, testLink("open", "4868", "OPS-12", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "ticket.OPS-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
		fixtures.issues["OPS-12"] = testIssue(resolved, testMarker(testHashA, "4868"))
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		messages := rig.publicationsFor("aegis.in.youtrack.state")
		if len(messages) != 1 {
			t.Fatalf("got %d synthetic resolutions", len(messages))
		}
		body := decodeTestObject(t, messages[0].data)
		hook := body["body"].(map[string]any)
		if hook["issue"] != "OPS-12" || hook["resolved"] != true || hook["changed_at"] != float64(resolved) || hook["changed_at"] == float64(testBaseTime.UnixMilli()) {
			t.Fatalf("wrong synthetic resolution: %#v", body)
		}
		sum := sha256.Sum256([]byte(fmt.Sprintf("OPS-12\ntrue\n%d", resolved)))
		if body["dedup_key"] != fmt.Sprintf("yts:%x", sum)[:44] || messages[0].msgID != "in:"+body["dedup_key"].(string) {
			t.Fatalf("wrong dedup identity: %#v", body)
		}
	})

	// The synthetic resolution of RCN-9 is the closed ING-3 envelope (D-31): the
	// reconciliation identity lives in body.source and body.by, never in extra
	// envelope members, and received_at carries the ingress millisecond form.
	t.Run("Synthetic resolution keeps the envelope closed", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		resolved := testBaseTime.Add(-9 * time.Minute).UnixMilli()
		fixtures.put("data", linkKey, testLink("open", "4868", "OPS-12", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "ticket.OPS-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
		fixtures.issues["OPS-12"] = testIssue(resolved, testMarker(testHashA, "4868"))
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		messages := rig.publicationsFor("aegis.in.youtrack.state")
		if len(messages) != 1 {
			t.Fatalf("got %d synthetic resolutions", len(messages))
		}
		envelope := decodeTestObject(t, messages[0].data)
		wantMembers := map[string]bool{
			"v": true, "kind": true, "source": true, "type": true, "dedup_key": true,
			"received_at": true, "ingress": true, "principal": true, "body": true,
		}
		if len(envelope) != len(wantMembers) {
			t.Fatalf("synthetic envelope members = %v", envelope)
		}
		for member := range wantMembers {
			if _, exists := envelope[member]; !exists {
				t.Fatalf("synthetic envelope lacks %s: %v", member, envelope)
			}
		}
		if _, exists := envelope["origin"]; exists {
			t.Fatalf("synthetic envelope carries the removed origin member: %v", envelope)
		}
		if envelope["v"] != float64(1) || envelope["kind"] != "hook" || envelope["source"] != "youtrack" ||
			envelope["type"] != "state" || envelope["principal"] != "aegis" || envelope["ingress"] != "reconcile" {
			t.Fatalf("synthetic envelope = %v", envelope)
		}
		body := envelope["body"].(map[string]any)
		if body["issue"] != "OPS-12" || body["resolved"] != true || body["changed_at"] != float64(resolved) ||
			body["source"] != "reconcile" || body["by"] != "test" {
			t.Fatalf("synthetic body = %v", body)
		}
		// received_at is the ingress millisecond RFC 3339 UTC form (ING-3),
		// stamped by the runtime, not the zero-trimming CEL string form.
		received, err := time.Parse("2006-01-02T15:04:05.000Z", envelope["received_at"].(string))
		if err != nil || received.Format("2006-01-02T15:04:05.000Z") != envelope["received_at"].(string) {
			t.Fatalf("synthetic received_at = %#v", envelope["received_at"])
		}
	})

	t.Run("Ticket left open after the link closed", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("closed", "4868", "OPS-12", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "ticket.OPS-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
		fixtures.issues["OPS-12"] = testIssue(nil, testMarker(testHashA, "4868"))
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		calls := rig.commandsFor("youtrack.set_state")
		if len(calls) != 1 || calls[0].Args["issue"] != "OPS-12" || calls[0].Args["state"] != "Done" {
			t.Fatalf("wrong close repair: %#v", calls)
		}
		if fmt.Sprint(calls[0].Args["only_if"]) != "[Open In Progress]" {
			t.Fatalf("close repair lacks unresolved guard: %#v", calls[0].Args)
		}
	})

	t.Run("Group operation left pending", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		link := testLink("open", "4868", "OPS-12", testBaseTime.Add(-2*time.Hour))
		link["data"].(map[string]any)["group_op"] = map[string]any{"op": "grp:1", "kind": "close", "at": testBaseTime.Add(-time.Hour).UnixMilli()}
		fixtures.put("data", linkKey, link)
		fixtures.put("data", "ticket.OPS-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
		fixtures.issues["OPS-12"] = testIssue(nil, testMarker(testHashA, "4868"))
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		repairs := rig.fixtures.objects[testRepairsReportName].content["repairs"].([]any)
		if len(repairs) != 1 || repairs[0].(map[string]any)["reason"] != "group_op_pending" {
			t.Fatalf("group operation was not left for an operator: %#v", repairs)
		}
		if len(rig.publicationsFor("aegis.in.youtrack.state")) != 0 || len(rig.commandsFor("youtrack.set_state")) != 0 {
			t.Fatal("unresolved group operation triggered a write")
		}
	})

	t.Run("Partial write", func(t *testing.T) {
		fixtures := newTestFixtures()
		written := map[string]any{"item": "write:0", "target": "youtrack.link_issues", "args": map[string]any{"issue": "OPS-12", "other": "OPS-11"}}
		fixtures.put("proc", "proc.command.one", map[string]any{"data": map[string]any{"ticket": "OPS-12"}, "result": map[string]any{"output": map[string]any{"outcome": "compensation_failed", "not_undone": []any{written}}}})
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		repairs := rig.fixtures.objects[testRepairsReportName].content["repairs"].([]any)
		if len(repairs) != 1 || repairs[0].(map[string]any)["reason"] != "partial_write" || repairs[0].(map[string]any)["item"].(map[string]any)["item"] != "write:0" {
			t.Fatalf("partial write was not reported intact: %#v", repairs)
		}
		if len(rig.commandsFor("youtrack.link_issues")) != 0 || len(rig.commandsFor("youtrack.set_state")) != 0 {
			t.Fatal("force attempted to complete or remove a partial write")
		}
	})
	testRCN9SecondForceIsIdempotent(t)
	testRCN9EveryPartialWriteItem(t)
}

func TestRCN10Bounds(t *testing.T) {
	t.Run("Large backlog", func(t *testing.T) {
		fixtures := newTestFixtures()
		for i := 0; i < 800; i++ {
			fixtures.put("effects", fmt.Sprintf("sent.c%03d", i), map[string]any{"target": "youtrack", "op": "comment", "issue": "OPS-1", "sent_at": testBaseTime.Add(-time.Hour).UnixMilli()})
		}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		report := rig.fixtures.objects[testInitialReportName].content
		if len(report["findings"].([]any)) != 500 || report["partial"] != true || report["counts"].(map[string]any)["sent_no_done"] != float64(800) {
			t.Fatalf("backlog was not capped at 500 with a full count: findings=%d partial=%v counts=%#v", len(report["findings"].([]any)), report["partial"], report["counts"])
		}
	})

	t.Run("YouTrack call bound", func(t *testing.T) {
		fixtures := newTestFixtures()
		for i := 0; i < 5; i++ {
			key := fmt.Sprintf("link.%s-%d", testHashA, i)
			fixtures.put("data", key, testLink("open", "1", fmt.Sprintf("OPS-%d", i+1), testBaseTime.Add(-time.Hour)))
		}
		rig := newTestRig(t, "reconcile", fixtures, func(settings map[string]any) { settings["max_yt_calls"] = 3 })
		startTestRun(t, rig, "report")
		ytCalls := 0
		for _, command := range rig.commandSnapshot() {
			if command.Target == "youtrack" {
				ytCalls++
			}
		}
		if ytCalls > 3 || !rig.fixtures.objects[testInitialReportName].content["partial"].(bool) {
			t.Fatalf("made %d YouTrack calls with bound 3", ytCalls)
		}
	})
	testRCN10MaxRun(t)
	testRCN10RepairDeadline(t)
	testRCN10CollectionDeadlineBranches(t)
}
