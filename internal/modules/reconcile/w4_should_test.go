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

func scansOf(rig *testRig, alias, prefix string) int {
	n := 0
	for _, command := range rig.commandsFor("store.scan") {
		if command.Args["bucket_alias"] == alias && command.Args["prefix"] == prefix {
			n++
		}
	}
	return n
}

func reportFindings(t *testing.T, fixtures *testFixtures, category string) []map[string]any {
	t.Helper()
	report, ok := fixtures.objects["reconcile/all:req-1.json"]
	if !ok {
		t.Fatal("no report object")
	}
	out := []map[string]any{}
	findings, _ := report.content["findings"].([]any)
	for _, finding := range findings {
		entry, _ := finding.(map[string]any)
		if entry["category"] == category {
			out = append(out, entry)
		}
	}
	return out
}

func requirePartialBudgetStop(t *testing.T, rig *testRig, note string) {
	t.Helper()
	record := rig.record("all:req-1")
	if record.State != "finished" || record.Result["partial"] != true {
		t.Fatalf("run did not finish partial: state=%s status=%s class=%s result=%#v", record.State, record.Status, record.Class, record.Result)
	}
	if got := countTestOutcomes(rig.logs.String(), "process transition", note); got != 1 {
		t.Fatalf("transitions with note %s = %d, want one", note, got)
	}
	if puts := rig.commandsFor("objects.put"); len(puts) != 1 {
		t.Fatalf("report writes = %d, want one", len(puts))
	}
	if signals := rig.publicationsFor("aegis.sig.reconcile_gate"); len(signals) != 1 {
		t.Fatalf("gate-finished signals = %d, want one", len(signals))
	}
}

// F-919: the work budget of 400 page and record reads (D-177, E-57) ends fact
// collection with partial: true, and it also bounds the expired-page retry.
func TestReconcileWorkBudget(t *testing.T) {
	t.Run("endless link pages stop at the work budget", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
			if command.Args["prefix"] != "link." {
				return testEffectResult{}, false
			}
			return testEffectResult{output: map[string]any{"outcome": "page", "items": []any{}, "next_cursor": "more"}}, true
		}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		if got := scansOf(rig, "data", "link."); got != 400 {
			t.Fatalf("link pages read = %d, want 400: P-104 counts every read, the first link scan included", got)
		}
		if got := scansOf(rig, "data", "ticket."); got != 0 {
			t.Fatalf("collection went past links: %d ticket pages", got)
		}
		if calls := rig.commandsFor("youtrack.search_issues"); len(calls) != 0 {
			t.Fatalf("search ran after the work budget: %d", len(calls))
		}
		requirePartialBudgetStop(t, rig, "collection_budget")
	})

	t.Run("expired page retry is refused at the work budget", func(t *testing.T) {
		fixtures := newTestFixtures()
		calls := 0
		fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
			if command.Args["prefix"] != "link." {
				return testEffectResult{}, false
			}
			calls++
			if calls%2 == 0 {
				return testEffectResult{status: "expired", err: &effectrt.Error{Class: "expired", Code: "not_after"}}, true
			}
			return testEffectResult{output: map[string]any{"outcome": "page", "items": []any{}, "next_cursor": "more"}}, true
		}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		if got := scansOf(rig, "data", "link."); got != 400 {
			t.Fatalf("link reads = %d, want 400: the expired 400th read is not retried", got)
		}
		requirePartialBudgetStop(t, rig, "links_read_failed")
	})
}

func addIndexes(fixtures *testFixtures, count int) {
	for i := 0; i < count; i++ {
		links := make([]any, 0, 4)
		for j := 0; j < 4; j++ {
			links = append(links, fmt.Sprintf("link.%060d%04d", i, j))
		}
		fixtures.put("data", fmt.Sprintf("ticket.SRE-%d", 1000+i), map[string]any{"link": links[0], "links": links})
	}
}

// F-920: the 512 KiB reduced-fact budget stops collection in every state that
// adds facts, not only in scan_links.
func TestReconcileReducedFactBudgetPerState(t *testing.T) {
	recent := testBaseTime.Add(-time.Minute)
	for _, test := range []struct {
		name  string
		scope string
		setup func(*testFixtures)
		check func(*testing.T, *testRig)
	}{
		{name: "ticket indexes", setup: func(f *testFixtures) { addIndexes(f, 1600) },
			check: func(t *testing.T, rig *testRig) {
				if got := scansOf(rig, "data", "ticket."); got != 4 {
					t.Fatalf("ticket index pages = %d, want 4", got)
				}
				if got := scansOf(rig, "effects", "sent."); got != 0 {
					t.Fatalf("collection went past the indexes: %d sent pages", got)
				}
			}},
		{name: "sent records", setup: func(f *testFixtures) {
			addIndexes(f, 1400)
			for i := 0; i < 500; i++ {
				f.put("effects", fmt.Sprintf("sent.%064d", i), map[string]any{"target": "youtrack", "op": "comment",
					"issue": "SRE-" + strings.Repeat("7", 40), "sent_at": recent.UnixMilli()})
			}
		}, check: func(t *testing.T, rig *testRig) {
			if got := scansOf(rig, "effects", "sent."); got != 1 {
				t.Fatalf("sent pages = %d, want 1", got)
			}
			if got := scansOf(rig, "effects", "done."); got != 0 {
				t.Fatalf("collection went past sent: %d done pages", got)
			}
		}},
		{name: "command records", scope: "SRE-999", setup: func(f *testFixtures) {
			addIndexes(f, 1400)
			for i := 0; i < 100; i++ {
				f.put("proc", fmt.Sprintf("proc.command.%03d", i), map[string]any{"data": map[string]any{"ticket": "SRE-1"},
					"result": map[string]any{"output": map[string]any{"outcome": "compensation_failed",
						"not_undone": []any{map[string]any{"item": strings.Repeat("n", 600), "target": "youtrack"}}}}})
			}
		}, check: func(t *testing.T, rig *testRig) {
			if got := scansOf(rig, "proc", "proc.command."); got != 1 {
				t.Fatalf("command pages = %d, want 1", got)
			}
			if calls := rig.commandsFor("youtrack.search_issues"); len(calls) != 0 {
				t.Fatalf("collection went past commands: %d searches", len(calls))
			}
		}},
		{name: "ticket process records", setup: func(f *testFixtures) {
			// F-1074: create_queue now counts too, so the indexes leave room for
			// the links and their queue copy and the create states cross the budget.
			addIndexes(f, 1300)
			for i := 0; i < 100; i++ {
				hash := fmt.Sprintf("%064d", i)
				f.put("data", "link."+hash, testLink("open", "1", "", recent))
				f.put("data", "tkr."+hash+".1", map[string]any{"state": "failed", "data": map[string]any{"fail_reason": strings.Repeat("r", 2000)}})
			}
		}, check: func(t *testing.T, rig *testRig) {
			if got := len(rig.commandsFor("store.get")); got == 0 || got >= 100 {
				t.Fatalf("ticket process reads = %d, want a positive count below 100", got)
			}
			if calls := rig.commandsFor("youtrack.search_issues"); len(calls) != 0 {
				t.Fatalf("collection went past ticket processes: %d searches", len(calls))
			}
		}},
		{name: "create queue alone", setup: func(f *testFixtures) {
			// F-1074: 1300 open ticketless links fit the budget as reduced links,
			// but their create_queue copy crosses 512 KiB at the end of the
			// commands scan, before any ticket process read.
			for i := 0; i < 1300; i++ {
				f.put("data", fmt.Sprintf("link.%064d", i), testLink("open", "1", "", recent))
			}
		}, check: func(t *testing.T, rig *testRig) {
			if got := scansOf(rig, "proc", "proc.command."); got != 1 {
				t.Fatalf("command pages = %d, want 1", got)
			}
			if got := len(rig.commandsFor("store.get")); got != 0 {
				t.Fatalf("ticket process reads = %d, want none: the queue copy is counted", got)
			}
			if record := rig.record("all:req-1"); fmt.Sprint(record.Data["stopped"]) != "map[at:scan_commands reason:collection_budget]" {
				t.Fatalf("stopped = %#v, want {at: scan_commands, reason: collection_budget}", record.Data["stopped"])
			}
		}},
		{name: "search page", setup: func(f *testFixtures) {
			addIndexes(f, 1400)
			for i := 0; i < 300; i++ {
				f.searchItems = append(f.searchItems, map[string]any{"issue": fmt.Sprintf("OPS-%d", i), "resolved": nil,
					"state": strings.Repeat("s", 120), "marker": nil, "own": true})
			}
		}, check: func(t *testing.T, rig *testRig) {
			if calls := rig.commandsFor("youtrack.search_issues"); len(calls) != 1 {
				t.Fatalf("searches = %d, want 1", len(calls))
			}
			if calls := rig.commandsFor("youtrack.get_issue"); len(calls) != 0 {
				t.Fatalf("collection went past the search: %d issue reads", len(calls))
			}
		}},
		{name: "issue queue built at search", setup: func(f *testFixtures) {
			// F-1121: 150 ticketed links with long ticket names fit the budget
			// (~340 KiB), and the issue_queue the search transition builds from
			// them (~300 KiB) crosses 512 KiB in the search byte check itself.
			// The link pages are served 50 at a time so every raw result
			// stays below the 256 KiB event limit.
			for i := 0; i < 150; i++ {
				ticket := fmt.Sprintf("SRE-%04d-%s", i, strings.Repeat("q", 2000))
				f.put("data", fmt.Sprintf("link.%064d", i), map[string]any{"state": "open", "episode": "1",
					"ticket": ticket, "start_at": recent.UTC().Format(time.RFC3339Nano)})
			}
			f.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
				if command.Args["prefix"] != "link." {
					return testEffectResult{}, false
				}
				args := map[string]any{}
				for key, value := range command.Args {
					args[key] = value
				}
				args["limit"] = 50
				return testEffectResult{output: rig.scan(args)}, true
			}
		}, check: func(t *testing.T, rig *testRig) {
			if record := rig.record("all:req-1"); fmt.Sprint(record.Data["stopped"]) != "map[at:search reason:collection_budget]" {
				t.Fatalf("stopped = %#v, want {at: search, reason: collection_budget}", record.Data["stopped"])
			}
			if calls := rig.commandsFor("youtrack.search_issues"); len(calls) != 1 {
				t.Fatalf("searches = %d, want 1", len(calls))
			}
			if calls := rig.commandsFor("youtrack.get_issue"); len(calls) != 0 {
				t.Fatalf("issue reads = %d, want none: the queue built at search is counted there", len(calls))
			}
		}},
		{name: "issue reads", setup: func(f *testFixtures) {
			addIndexes(f, 1400)
			for i := 0; i < 1400; i++ {
				issue := testIssue(nil, nil)
				issue["state"] = strings.Repeat("o", 2000)
				f.issues[fmt.Sprintf("SRE-%d", 1000+i)] = issue
			}
		}, check: func(t *testing.T, rig *testRig) {
			if got := len(rig.commandsFor("youtrack.get_issue")); got == 0 || got >= 100 {
				t.Fatalf("issue reads = %d, want a positive count below 100 (the call budget allows 199)", got)
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixtures := newTestFixtures()
			test.setup(fixtures)
			rig := newTestRig(t, "reconcile", fixtures, nil)
			run := testRun("report")
			if test.scope != "" {
				run["scope"] = test.scope
			}
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", run); err != nil {
				t.Fatal(err)
			}
			test.check(t, rig)
			requirePartialBudgetStop(t, rig, "collection_budget")
		})
	}
}

// F-921, F-922, F-923, F-924: the exclusions and fields of the finding
// categories that read the lookup maps of finish_facts.
func TestRCN4FindingMapLookups(t *testing.T) {
	markedIssue := func(issue, hash, episode string) map[string]any {
		marked := testIssue(nil, testMarker(hash, episode))
		marked["issue"] = issue
		marked["own"] = true
		return marked
	}
	t.Run("marked issue listed by its ticket index is not marked_no_link", func(t *testing.T) {
		for _, withIndex := range []bool{true, false} {
			fixtures := newTestFixtures()
			fixtures.searchItems = []any{markedIssue("SRE-12", testHashA, "1")}
			fixtures.issues["SRE-12"] = testIssue(nil, testMarker(testHashA, "1"))
			if withIndex {
				fixtures.put("data", "ticket.SRE-12", map[string]any{"link": "link." + testHashA, "links": []any{"link." + testHashA}})
			}
			rig := newTestRig(t, "reconcile", fixtures, nil)
			startTestRun(t, rig, "report")
			got := reportFindings(t, fixtures, "marked_no_link")
			if withIndex && len(got) != 0 {
				t.Fatalf("issue listed by its index became marked_no_link: %#v", got)
			}
			if !withIndex && len(got) != 1 {
				t.Fatalf("control without the index: %d marked_no_link findings, want one", len(got))
			}
		}
	})

	t.Run("marked_no_link takes create state and fail reason from the ticket process", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("data", "link."+testHashA, testLink("open", "4868", "", testBaseTime.Add(-time.Minute)))
		fixtures.put("data", "tkr."+testHashA+".4868", map[string]any{"state": "creating", "status": "failed", "class": "transition_error", "data": map[string]any{}})
		fixtures.searchItems = []any{markedIssue("SRE-12", testHashA, "4868")}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		got := reportFindings(t, fixtures, "marked_no_link")
		if len(got) != 1 || got[0]["create_state"] != "failed" || got[0]["fail_reason"] != "transition_error" {
			t.Fatalf("marked_no_link findings = %#v, want create_state failed, fail_reason transition_error", got)
		}
		if signals := rig.publicationsFor("aegis.sig.ticket"); len(signals) != 0 {
			t.Fatalf("transition-error ticket process received retry_create: %#v", signals)
		}
	})

	t.Run("closed link with a marker of another episode is no state_mismatch", func(t *testing.T) {
		for _, episode := range []string{"41", "42"} {
			fixtures := newTestFixtures()
			fixtures.put("data", "link."+testHashA, testLink("closed", "42", "SRE-11", testBaseTime.Add(-2*time.Hour)))
			fixtures.issues["SRE-11"] = testIssue(nil, testMarker(testHashA, episode))
			rig := newTestRig(t, "reconcile", fixtures, nil)
			startTestRun(t, rig, "force")
			got := reportFindings(t, fixtures, "state_mismatch")
			states := rig.commandsFor("youtrack.set_state")
			if episode == "41" && (len(got) != 0 || len(states) != 0) {
				t.Fatalf("marker of episode 41 on a closed episode 42: findings %#v set_state %#v", got, states)
			}
			if episode == "42" && (len(got) != 1 || got[0]["link_state"] != "closed") {
				t.Fatalf("control with marker episode 42: findings %#v, want one closed state_mismatch", got)
			}
		}
	})

	t.Run("ticket_unbound needs a found unresolved issue", func(t *testing.T) {
		for _, test := range []struct {
			name  string
			issue map[string]any
			want  int
		}{
			{"resolved issue", testIssue(testBaseTime.Add(-time.Hour).UnixMilli(), nil), 0},
			{"absent issue", map[string]any{"outcome": "not_found"}, 0},
			{"unresolved issue", testIssue(nil, nil), 1},
		} {
			t.Run(test.name, func(t *testing.T) {
				fixtures := newTestFixtures()
				fixtures.put("data", "ticket.SRE-12", map[string]any{"link": "link." + testHashA, "links": []any{"link." + testHashA}})
				fixtures.issues["SRE-12"] = test.issue
				rig := newTestRig(t, "reconcile", fixtures, nil)
				startTestRun(t, rig, "force")
				got := reportFindings(t, fixtures, "ticket_unbound")
				if len(got) != test.want {
					t.Fatalf("ticket_unbound findings = %#v, want %d", got, test.want)
				}
				if states := rig.commandsFor("youtrack.set_state"); len(states) != test.want {
					t.Fatalf("set_state commands = %d, want %d", len(states), test.want)
				}
			})
		}
	})
}

// F-925: each transient reply retry spends one YouTrack call, so repeated
// transient failures end at max_yt_calls.
func TestF925TransientRetriesSpendTheCallBudget(t *testing.T) {
	fixtures := newTestFixtures()
	for i := 0; i < 10; i++ {
		fixtures.results["youtrack.comment"] = append(fixtures.results["youtrack.comment"],
			testEffectResult{status: "failed", err: &effectrt.Error{Class: "transient", Code: "unavailable"}})
	}
	rig := newTestRig(t, "reconcile", fixtures, func(settings map[string]any) { settings["max_yt_calls"] = 3 })
	if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
		t.Fatal(err)
	}
	if calls := rig.commandsFor("youtrack.comment"); len(calls) != 2 {
		t.Fatalf("reply attempts = %d, want 2 (one search, one reply, one retry of three calls)", len(calls))
	}
	requireSinkFailure(t, rig, "reply", "transient", "unavailable")
}

// F-926: a normally finished run keeps sink_failure null in its record data.
func TestF926FinishedRecordCarriesNullSinkFailure(t *testing.T) {
	for _, test := range []struct {
		name     string
		fixtures func() *testFixtures
		run      map[string]any
	}{
		{"clean report run", newTestFixtures, testRun("report")},
		{"report run with a reply", newTestFixtures, replyRun()},
		{"force run with repairs", fiveCategoryFixtures, testRun("force")},
		// F-1092: the stored repairs report hands its data to sinks, so a reply
		// makes the report_repairs initialisation site reach the finished record.
		{"force run with repairs and a reply", fiveCategoryFixtures, func() map[string]any {
			run := testRun("force")
			run["reply_to"] = map[string]any{"source": "youtrack", "issue": "SRE-1", "comment_id": "8-9"}
			return run
		}()},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t, "reconcile", test.fixtures(), nil)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", test.run); err != nil {
				t.Fatal(err)
			}
			record := rig.record("all:req-1")
			value, present := record.Data["sink_failure"]
			if record.State != "finished" || !present || value != nil {
				t.Fatalf("finished record: state %s sink_failure present=%v value=%#v", record.State, present, value)
			}
			if _, present := record.Result["sink_failure"]; present {
				t.Fatalf("clean result carries sink_failure: %#v", record.Result)
			}
		})
	}
}

// F-917: the scope grammar of the signal key routes a malformed scope sent to
// an existing __bad_scope__ record to that record, and a valid scope with a
// bad by to its own gate.
func TestRCN1MalformedRequestSignalKeys(t *testing.T) {
	t.Run("second malformed scope reaches __bad_scope__ as a signal", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		for _, id := range []string{"req:first", "req:second"} {
			if err := rig.start("aegis.reconcile.request", id, map[string]any{"scope": "SRE:12", "by": "cli"}); err != nil {
				t.Fatal(err)
			}
		}
		waitForMalformedRequestCondition(t, "two bad_payload declines", func() bool {
			return countTestOutcomes(rig.logs.String(), "reconcile declined", "bad_payload") == 2
		})
		if record := rig.record("__bad_scope__"); record.State != "idle" || record.Status == "failed" {
			t.Fatalf("__bad_scope__ record = %#v", record)
		}
		key := "proc.reconcile_gate." + effectrt.ProcessID("reconcile_gate", "SRE:12")
		if _, err := rig.proc.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("a record exists under the malformed scope SRE:12: %v", err)
		}
	})

	t.Run("valid scope with empty by is declined on its own gate", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		if err := rig.start("aegis.reconcile.request", "req:valid", map[string]any{"scope": "SRE-12", "mode": "report", "by": "cli"}); err != nil {
			t.Fatal(err)
		}
		if err := rig.start("aegis.reconcile.request", "req:bad", map[string]any{"scope": "SRE-12", "by": ""}); err != nil {
			t.Fatal(err)
		}
		waitForMalformedRequestCondition(t, "bad_payload decline", func() bool {
			return countTestOutcomes(rig.logs.String(), "reconcile declined", "bad_payload") == 1
		})
		if record := rig.record("SRE-12"); fmt.Sprint(record.Data["reply_next"]) != "1" || record.Data["running"] != "SRE-12:req:valid" {
			t.Fatalf("SRE-12 gate after the decline: %#v", record.Data)
		}
		key := "proc.reconcile_gate." + effectrt.ProcessID("reconcile_gate", "__bad_scope__")
		if _, err := rig.proc.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("a valid scope was routed to __bad_scope__: %v", err)
		}
	})
}

// F-918: a bad_payload decline keeps scope, last_finished_ms and
// run_deadline_ms and advances reply_next for each reply slot.
func TestRCN2MalformedRequestKeepsEveryGateField(t *testing.T) {
	rig := newTestRig(t, "reconcile_gate", nil, nil)
	if err := rig.start("aegis.reconcile.request", "req:valid", map[string]any{"scope": "SRE-12", "mode": "report", "by": "cli"}); err != nil {
		t.Fatal(err)
	}
	running := rig.record("SRE-12").Data["running"]
	rig.now = rig.now.Add(time.Minute)
	if err := rig.start("aegis.sig.reconcile_gate", "finished:valid", map[string]any{"run": running, "finished_at": rig.now}); err != nil {
		t.Fatal(err)
	}
	before := rig.record("SRE-12")
	if before.Data["running"] != "" || fmt.Sprint(before.Data["last_finished_ms"]) == "0" {
		t.Fatalf("GIVEN a finished SRE-12 gate, got %#v", before.Data)
	}
	for n, id := range []string{"req:bad:1", "req:bad:2"} {
		bad := map[string]any{"scope": "SRE-12", "by": "", "reply_to": map[string]any{"source": "youtrack", "issue": "SRE-77"}}
		if err := rig.start("aegis.reconcile.request", id, bad); err != nil {
			t.Fatal(err)
		}
		waitForMalformedRequestCondition(t, "bad_payload reply", func() bool {
			return len(rig.commandsFor("youtrack.comment")) == n+1
		})
		after := rig.record("SRE-12")
		if after.Data["scope"] != "SRE-12" || fmt.Sprint(after.Data["last_finished_ms"]) != fmt.Sprint(before.Data["last_finished_ms"]) ||
			fmt.Sprint(after.Data["run_deadline_ms"]) != fmt.Sprint(before.Data["run_deadline_ms"]) || fmt.Sprint(after.Data["reply_next"]) != fmt.Sprint(n+1) {
			t.Fatalf("decline %d changed the gate: before %#v after %#v", n+1, before.Data, after.Data)
		}
		comment := rig.commandsFor("youtrack.comment")[n]
		if want := fmt.Sprintf(".reply.%d.", n); !strings.Contains(comment.Corr, want) {
			t.Fatalf("decline %d reply corr %q lacks %q", n+1, comment.Corr, want)
		}
	}
}
