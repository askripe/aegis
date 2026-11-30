package reconcile

import (
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// readCount is the number of collection reads a run has made: store pages and
// records and YouTrack reads (each one is one unit of the work budget).
func readCount(rig *testRig) int {
	return len(rig.commandsFor("store.scan")) + len(rig.commandsFor("store.get")) +
		len(rig.commandsFor("youtrack.search_issues")) + len(rig.commandsFor("youtrack.get_issue"))
}

// f1132Case is one read state of the reconcile collection: the fixtures that
// lead a run into it and how its read is made to fail.
type f1132Case struct {
	state string
	note  string
	// links seeds the data bucket so that the run reaches the state.
	links func(*testFixtures)
	// scanPrefix is the store.scan prefix of the state; empty for a state
	// whose read is not a page scan.
	scanPrefix string
	// queue is the result key of a non-scan read (store.get or YouTrack).
	queue string
	// padTo is, for a non-scan read, the number of store.scan reads made
	// before it (the proc.command. scan pages until then).
	padTo int
}

func f1132Cases() []f1132Case {
	openWithTicket := func(f *testFixtures) {
		linkKey := "link." + testHashA
		f.put("data", linkKey, testLink("open", "4868", "SRE-12", testBaseTime.Add(-time.Hour)))
		f.put("data", "ticket.SRE-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
	}
	openWithoutTicket := func(f *testFixtures) {
		f.put("data", "link."+testHashA, testLink("open", "4868", "", testBaseTime.Add(-time.Hour)))
	}
	none := func(*testFixtures) {}
	return []f1132Case{
		{state: "scan_links", note: "links_read_failed", links: none, scanPrefix: "link."},
		{state: "scan_tickets", note: "tickets_read_failed", links: none, scanPrefix: "ticket."},
		{state: "scan_sent", note: "sent_read_failed", links: none, scanPrefix: "sent."},
		{state: "scan_done", note: "done_read_failed", links: none, scanPrefix: "done."},
		{state: "scan_commands", note: "commands_read_failed", links: none, scanPrefix: "proc.command."},
		{state: "ticket_process", note: "ticket_process_read_failed", links: openWithoutTicket, queue: "store.get", padTo: 399},
		{state: "search", note: "search_failed", links: none, queue: "youtrack.search_issues", padTo: 399},
		{state: "issues", note: "get_issue_failed", links: openWithTicket, queue: "youtrack.get_issue", padTo: 398},
	}
}

// TestF1132BudgetRefusedRetryInEveryReadState extends the F-1094 check to
// every collection read state (F-1132): an expired read that is the 400th
// read of the run (the work budget) is not retried and ends the collection
// with stopped {at: <state>, reason: collection_budget}; an expired read
// after max_run ends it with reason max_run; an expired read that was already
// retried is a read failure: stopped {at: <state>, reason: read_failed} (owner's
// answer E-68 to F-1067, option (a')). The search state guards
// its retry with the caller generation and the issues state with the yt_calls
// gate, so they are tested here and not taken as copies of scan_done.
func TestF1132BudgetRefusedRetryInEveryReadState(t *testing.T) {
	for _, test := range f1132Cases() {
		t.Run(test.state+" expired at the work budget", func(t *testing.T) {
			fixtures := newTestFixtures()
			test.links(fixtures)
			scans := 0
			fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
				scans++
				prefix, _ := command.Args["prefix"].(string)
				if test.scanPrefix != "" && prefix == test.scanPrefix {
					if scans == 400 {
						return expiredScan(), true
					}
					return testEffectResult{output: map[string]any{"outcome": "page", "items": []any{}, "next_cursor": "more"}}, true
				}
				if test.scanPrefix == "" && prefix == "proc.command." {
					var next any
					if scans < test.padTo {
						next = "more"
					}
					return testEffectResult{output: map[string]any{"outcome": "page", "items": []any{}, "next_cursor": next}}, true
				}
				return testEffectResult{}, false
			}
			if test.queue != "" {
				fixtures.results[test.queue] = []testEffectResult{expiredScan()}
			}
			rig := newTestRig(t, "reconcile", fixtures, nil)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
				t.Fatal(err)
			}
			requirePartialBudgetStop(t, rig, test.note)
			if got := readCount(rig); got != 400 {
				t.Fatalf("collection reads = %d, want 400: the expired 400th read is not retried", got)
			}
			if test.queue != "" {
				if got := len(rig.commandsFor(test.queue)); got != 1 {
					t.Fatalf("%s reads = %d, want one (no retry at the work budget)", test.queue, got)
				}
			}
			requireStopped(t, "result", rig.record("all:req-1").Result["stopped"], test.state, "collection_budget")
		})
	}

	for _, test := range f1132Cases() {
		if test.queue == "" || test.state == "ticket_process" {
			continue
		}
		t.Run(test.state+" expired after max_run", func(t *testing.T) {
			fixtures := newTestFixtures()
			test.links(fixtures)
			fixtures.results[test.queue] = []testEffectResult{{status: "expired", hold: true}}
			rig := newTestRig(t, "reconcile", fixtures, nil)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
				t.Fatal(err)
			}
			rig.now = rig.now.Add(16 * time.Minute)
			if err := rig.releaseHeld(); err != nil {
				t.Fatal(err)
			}
			if got := len(rig.commandsFor(test.queue)); got != 1 {
				t.Fatalf("%s reads = %d, want one (no retry after max_run)", test.queue, got)
			}
			requireStopped(t, "result", rig.record("all:req-1").Result["stopped"], test.state, "max_run")
		})

		t.Run(test.state+" expired twice names a read failure", func(t *testing.T) {
			fixtures := newTestFixtures()
			test.links(fixtures)
			fixtures.results[test.queue] = []testEffectResult{expiredScan(), expiredScan()}
			rig := newTestRig(t, "reconcile", fixtures, nil)
			if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
				t.Fatal(err)
			}
			if got := len(rig.commandsFor(test.queue)); got != 2 {
				t.Fatalf("%s reads = %d, want the read and its one retry", test.queue, got)
			}
			requirePartialBudgetStop(t, rig, test.note)
			requireStopped(t, "result", rig.record("all:req-1").Result["stopped"], test.state, "read_failed")
		})
	}
}
