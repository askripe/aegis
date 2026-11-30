package reconcile

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

type expiredScanCase struct {
	name   string
	bucket string
	prefix string
	seed   func(*testFixtures)
	check  func(*testing.T, *testRig, bool)
}

func expiredScanCases() []expiredScanCase {
	return []expiredScanCase{
		{name: "F-821 links", bucket: "data", prefix: "link.", seed: func(f *testFixtures) {
			for i := 0; i < 2; i++ {
				f.put("data", fmt.Sprintf("link.%064d", i), testLink("closed", "1", fmt.Sprintf("SRE-%d", i+1), testBaseTime.Add(-time.Hour)))
			}
		}, check: func(t *testing.T, rig *testRig, double bool) {
			if !double && len(rig.commandsFor("youtrack.get_issue")) != 2 {
				t.Fatal("successful link pages did not contribute exactly two issue reads")
			}
		}},
		{name: "F-822 ticket index", bucket: "data", prefix: "ticket.", seed: func(f *testFixtures) {
			for i := 0; i < 2; i++ {
				key := fmt.Sprintf("link.%064d", i)
				f.put("data", fmt.Sprintf("ticket.SRE-%d", i+1), map[string]any{"link": key, "links": []any{key}})
			}
		}, check: func(t *testing.T, rig *testRig, double bool) {
			if !double && len(rig.commandsFor("youtrack.get_issue")) != 2 {
				t.Fatal("successful ticket pages did not contribute exactly two issue reads")
			}
		}},
		{name: "F-823 sent", bucket: "effects", prefix: "sent.", seed: func(f *testFixtures) {
			for i := 0; i < 2; i++ {
				f.put("effects", fmt.Sprintf("sent.c%d", i+1), map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1", "sent_at": testBaseTime.Add(-time.Hour).UnixMilli()})
			}
		}, check: func(t *testing.T, rig *testRig, double bool) {
			if !double && fmt.Sprint(rig.fixtures.objects["reconcile/all:req-1.json"].content["counts"].(map[string]any)["sent_no_done"]) != "2" {
				t.Fatal("sent retry duplicated or dropped accumulated facts")
			}
		}},
		{name: "F-824 done", bucket: "effects", prefix: "done.", seed: func(f *testFixtures) {
			for i := 0; i < 2; i++ {
				f.put("effects", fmt.Sprintf("sent.c%d", i+1), map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1", "sent_at": testBaseTime.Add(-time.Hour).UnixMilli()})
				f.put("effects", fmt.Sprintf("done.c%d", i+1), map[string]any{"outcome": "ok"})
			}
		}, check: func(t *testing.T, rig *testRig, double bool) {
			if !double && fmt.Sprint(rig.fixtures.objects["reconcile/all:req-1.json"].content["counts"].(map[string]any)["sent_no_done"]) != "0" {
				t.Fatal("done direct-key subtraction left an open sent fact")
			}
		}},
		{name: "F-825 proc.command", bucket: "proc", prefix: "proc.command.", seed: func(f *testFixtures) {
			for i := 0; i < 2; i++ {
				written := map[string]any{"item": fmt.Sprintf("write:%d", i), "target": "youtrack.set_state"}
				f.put("proc", fmt.Sprintf("proc.command.c%d", i+1), map[string]any{"data": map[string]any{"ticket": "SRE-1"}, "result": map[string]any{"output": map[string]any{"outcome": "compensation_failed", "not_undone": []any{written}}}})
			}
		}, check: func(t *testing.T, rig *testRig, double bool) {
			if !double && fmt.Sprint(rig.fixtures.objects["reconcile/all:req-1.json"].content["counts"].(map[string]any)["state_mismatch"]) != "2" {
				t.Fatal("command retry duplicated or dropped compensation facts")
			}
		}},
	}
}

func installExpiredSecondPages(t *testing.T, fixtures *testFixtures, test expiredScanCase, double bool) {
	t.Helper()
	attempts := map[string]int{}
	fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
		if command.Args["bucket_alias"] != test.bucket || command.Args["prefix"] != test.prefix {
			return testEffectResult{}, false
		}
		cursor, _ := command.Args["cursor"].(string)
		attempts[cursor]++
		expire := (!double && attempts[cursor] == 1) || (double && cursor == "second" && attempts[cursor] <= 2)
		if expire {
			return testEffectResult{status: "expired", err: &effectrt.Error{Class: "expired", Code: "page_deadline"}}, true
		}
		args := make(map[string]any, len(command.Args))
		for key, value := range command.Args {
			args[key] = value
		}
		args["cursor"] = nil
		output := rig.scan(args)
		items := output["items"].([]any)
		if len(items) != 2 {
			t.Fatalf("scan fixture has %d items, want two", len(items))
		}
		if cursor == "" {
			output["items"] = items[:1]
			output["next_cursor"] = "second"
		} else if cursor == "second" {
			output["items"] = items[1:]
			output["next_cursor"] = nil
		} else {
			t.Fatalf("unexpected cursor %q", cursor)
		}
		return testEffectResult{output: output}, true
	}
}

func TestReconcileExpiredScanPagesRetryPerCursor(t *testing.T) {
	for _, test := range expiredScanCases() {
		t.Run(test.name, func(t *testing.T) {
			for _, double := range []bool{false, true} {
				name := "one expiry per page completes"
				if double {
					name = "second expiry stops partial"
				}
				t.Run(name, func(t *testing.T) {
					fixtures := newTestFixtures()
					test.seed(fixtures)
					installExpiredSecondPages(t, fixtures, test, double)
					rig := newTestRig(t, "reconcile", fixtures, nil)
					startTestRun(t, rig, "report")
					calls := []effectrt.Command{}
					for _, command := range rig.commandsFor("store.scan") {
						if command.Args["bucket_alias"] == test.bucket && command.Args["prefix"] == test.prefix {
							calls = append(calls, command)
						}
					}
					wantCalls := 4
					if double {
						wantCalls = 3
					}
					if len(calls) != wantCalls {
						t.Fatalf("got %d scan calls, want %d: %#v", len(calls), wantCalls, calls)
					}
					if double {
						if calls[1].Args["cursor"] != "second" || !reflect.DeepEqual(calls[1].Args, calls[2].Args) || calls[1].CmdID == calls[2].CmdID {
							t.Fatalf("second-page retry was not an identical new call: %#v", calls)
						}
					} else {
						for _, pair := range [][2]int{{0, 1}, {2, 3}} {
							if !reflect.DeepEqual(calls[pair[0]].Args, calls[pair[1]].Args) || calls[pair[0]].CmdID == calls[pair[1]].CmdID {
								t.Fatalf("retry pair %v changed cursor or command identity: %#v", pair, calls)
							}
						}
					}
					report := fixtures.objects["reconcile/all:req-1.json"].content
					if report["partial"] != double {
						t.Fatalf("report partial=%v, want %v: %#v", report["partial"], double, report)
					}
					test.check(t, rig, double)
				})
			}
		})
	}
}

func TestF826TicketProcessRetriesIdenticalRecord(t *testing.T) {
	for _, double := range []bool{false, true} {
		t.Run(fmt.Sprintf("double=%v", double), func(t *testing.T) {
			fixtures := newTestFixtures()
			for i, hash := range []string{testHashA, testHashB} {
				fixtures.put("data", "link."+hash, testLink("open", fmt.Sprint(i+1), "", testBaseTime.Add(-time.Hour)))
			}
			absent := testEffectResult{output: map[string]any{"outcome": "absent"}}
			expired := testEffectResult{status: "expired", err: &effectrt.Error{Class: "expired", Code: "record_deadline"}}
			fixtures.results["store.get"] = []testEffectResult{absent, expired}
			if !double {
				fixtures.results["store.get"] = append(fixtures.results["store.get"], absent)
			} else {
				fixtures.results["store.get"] = append(fixtures.results["store.get"], expired)
			}
			rig := newTestRig(t, "reconcile", fixtures, nil)
			startTestRun(t, rig, "report")
			calls := rig.commandsFor("store.get")
			if len(calls) != 3 || !reflect.DeepEqual(calls[1].Args, calls[2].Args) || calls[1].CmdID == calls[2].CmdID {
				t.Fatalf("ticket-process retry calls = %#v", calls)
			}
			report := fixtures.objects["reconcile/all:req-1.json"].content
			if report["partial"] != double {
				t.Fatalf("ticket-process report partial=%v, want %v", report["partial"], double)
			}
			if !double && fmt.Sprint(report["counts"].(map[string]any)["link_no_ticket"]) != "2" {
				t.Fatalf("ticket-process facts were duplicated or lost: %#v", report)
			}
		})
	}
}

func TestF827IssueReadRetriesIdenticalIssue(t *testing.T) {
	for _, double := range []bool{false, true} {
		t.Run(fmt.Sprintf("double=%v", double), func(t *testing.T) {
			fixtures := newTestFixtures()
			for i, hash := range []string{testHashA, testHashB} {
				fixtures.put("data", "link."+hash, testLink("open", "1", fmt.Sprintf("SRE-%d", i+1), testBaseTime.Add(-time.Hour)))
			}
			notFound := testEffectResult{output: map[string]any{"outcome": "not_found"}}
			expired := testEffectResult{status: "expired", err: &effectrt.Error{Class: "expired", Code: "issue_deadline"}}
			fixtures.results["youtrack.get_issue"] = []testEffectResult{notFound, expired}
			if !double {
				fixtures.results["youtrack.get_issue"] = append(fixtures.results["youtrack.get_issue"], notFound)
			} else {
				fixtures.results["youtrack.get_issue"] = append(fixtures.results["youtrack.get_issue"], expired)
			}
			rig := newTestRig(t, "reconcile", fixtures, nil)
			startTestRun(t, rig, "report")
			calls := rig.commandsFor("youtrack.get_issue")
			if len(calls) != 3 || !reflect.DeepEqual(calls[1].Args, calls[2].Args) || calls[1].CmdID == calls[2].CmdID {
				t.Fatalf("issue retry calls = %#v", calls)
			}
			report := fixtures.objects["reconcile/all:req-1.json"].content
			if report["partial"] != double {
				t.Fatalf("issue report partial=%v, want %v", report["partial"], double)
			}
			if !double && fmt.Sprint(report["counts"].(map[string]any)["state_mismatch"]) != "0" {
				t.Fatalf("issue retry duplicated final facts: %#v", report)
			}
		})
	}
}
