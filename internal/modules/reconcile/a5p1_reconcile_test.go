package reconcile

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// requireReplyNamesStop checks that the one reply of a run names where its
// collection stopped and why.
func requireReplyNamesStop(t *testing.T, rig *testRig, at, reason string) {
	t.Helper()
	want := "; collection stopped at " + at + " (" + reason + ")"
	for _, comment := range rig.commandsFor("youtrack.comment") {
		if text, _ := comment.Args["text"].(string); strings.Contains(text, want) {
			return
		}
	}
	t.Fatalf("no comment names %q: %#v", want, rig.commandsFor("youtrack.comment"))
}

// TestF1067EveryCutNamesWhereCollectionStopped pins the owner's answer E-68 to
// F-1067 (option (a′), amendment P-136): a report whose fact collection was cut
// carries stopped {at, reason} on every cut, not only on the budgets and
// max_run: a definite read failure in each of the eight read states gives
// reason read_failed, and the YouTrack call limit gives reason yt_limit at the
// end of the commands scan, the ticket process reads, the search and the issue
// reads (an expired YouTrack read refused only by the limit included). The
// stored report, the result and the reply carry it, and the run is partial.
func TestF1067EveryCutNamesWhereCollectionStopped(t *testing.T) {
	for _, test := range f1132Cases() {
		t.Run(test.state+" definite read failure", func(t *testing.T) {
			fixtures := newTestFixtures()
			test.links(fixtures)
			if test.scanPrefix != "" {
				fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
					if command.Args["prefix"] != test.scanPrefix {
						return testEffectResult{}, false
					}
					return definiteScanFailure(), true
				}
			} else {
				fixtures.results[test.queue] = []testEffectResult{definiteScanFailure()}
			}
			rig := newTestRig(t, "reconcile", fixtures, nil)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", replyRun()); err != nil {
				t.Fatal(err)
			}
			requirePartialBudgetStop(t, rig, test.note)
			record := rig.record("all:req-1")
			requireStopped(t, "result", record.Result["stopped"], test.state, "read_failed")
			report := fixtures.objects["reconcile/all:req-1.json"]
			requireStopped(t, "stored report", report.content["stopped"], test.state, "read_failed")
			requireReplyNamesStop(t, rig, test.state, "read_failed")
		})
	}

	openWithTicket := func(f *testFixtures, n int) {
		for i := 0; i < n; i++ {
			linkKey := fmt.Sprintf("link.%s-%d", testHashA, i)
			ticket := fmt.Sprintf("SRE-%d", 12+i)
			f.put("data", linkKey, testLink("open", "4868", ticket, testBaseTime.Add(-time.Hour)))
			f.put("data", "ticket."+ticket, map[string]any{"link": linkKey, "links": []any{linkKey}})
		}
	}
	reportIssue := func(calls int) func(map[string]any) {
		return func(settings map[string]any) {
			settings["max_yt_calls"] = calls
			settings["report"] = map[string]any{"issue": "SRE-9"}
		}
	}
	for _, test := range []struct {
		name     string
		links    func(*testFixtures)
		settings func(map[string]any)
		results  map[string][]testEffectResult
		at       string
		search   int
		issues   int
	}{
		{name: "limit spent before the search", links: func(f *testFixtures) { openWithTicket(f, 1) },
			settings: reportIssue(1), at: "scan_commands", search: 0, issues: 0},
		{name: "limit spent before the search after the ticket process reads",
			links: func(f *testFixtures) {
				f.put("data", "link."+testHashA, testLink("open", "4868", "", testBaseTime.Add(-time.Hour)))
			},
			settings: reportIssue(1), at: "ticket_process", search: 0, issues: 0},
		{name: "limit spent by the search", links: func(f *testFixtures) { openWithTicket(f, 1) },
			settings: func(s map[string]any) { s["max_yt_calls"] = 1 }, at: "search", search: 1, issues: 0},
		{name: "limit spent by the issue reads", links: func(f *testFixtures) { openWithTicket(f, 2) },
			settings: func(s map[string]any) { s["max_yt_calls"] = 2 }, at: "issues", search: 1, issues: 1},
		{name: "expired search refused by the limit", links: func(f *testFixtures) { openWithTicket(f, 1) },
			settings: func(s map[string]any) { s["max_yt_calls"] = 1 },
			results:  map[string][]testEffectResult{"youtrack.search_issues": {expiredScan()}},
			at:       "search", search: 1, issues: 0},
		{name: "expired issue read refused by the limit", links: func(f *testFixtures) { openWithTicket(f, 1) },
			settings: func(s map[string]any) { s["max_yt_calls"] = 2 },
			results:  map[string][]testEffectResult{"youtrack.get_issue": {expiredScan()}},
			at:       "issues", search: 1, issues: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixtures := newTestFixtures()
			test.links(fixtures)
			for target, results := range test.results {
				fixtures.results[target] = results
			}
			rig := newTestRig(t, "reconcile", fixtures, test.settings)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
				t.Fatal(err)
			}
			record := rig.record("all:req-1")
			if record.State != "finished" || record.Result["partial"] != true {
				t.Fatalf("run did not finish partial: state=%s status=%s class=%s result=%#v\nlogs:\n%s",
					record.State, record.Status, record.Class, record.Result, rig.logs.String())
			}
			if got := len(rig.commandsFor("youtrack.search_issues")); got != test.search {
				t.Fatalf("search reads = %d, want %d", got, test.search)
			}
			if got := len(rig.commandsFor("youtrack.get_issue")); got != test.issues {
				t.Fatalf("issue reads = %d, want %d", got, test.issues)
			}
			requireStopped(t, "result", record.Result["stopped"], test.at, "yt_limit")
			report := fixtures.objects["reconcile/all:req-1.json"]
			if report.content["partial"] != true {
				t.Fatalf("stored report partial = %#v, want true", report.content["partial"])
			}
			requireStopped(t, "stored report", report.content["stopped"], test.at, "yt_limit")
		})
	}

	t.Run("a complete run within the limit carries stopped null", func(t *testing.T) {
		fixtures := newTestFixtures()
		openWithTicket(fixtures, 2)
		rig := newTestRig(t, "reconcile", fixtures, func(s map[string]any) { s["max_yt_calls"] = 3 })
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		record := rig.record("all:req-1")
		if record.State != "finished" || record.Result["partial"] != false {
			t.Fatalf("run state %s result %#v", record.State, record.Result)
		}
		requireStopped(t, "result", record.Result["stopped"], "", "")
	})
}
