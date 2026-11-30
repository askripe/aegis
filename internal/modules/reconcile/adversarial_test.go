package reconcile

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func testRCN2LateFinished(t *testing.T) {
	t.Helper()
	t.Run("Late finished signal cannot start a run", func(t *testing.T) {
		rig := newTestRig(t, "reconcile_gate", nil, nil)
		if err := rig.start("aegis.reconcile.request", "req:lost-late", map[string]any{"scope": "all", "mode": "report", "by": "cli"}); err != nil {
			t.Fatal(err)
		}
		if err := rig.fireTimer("run_watch", rig.now.Add(gateWatchAfter)); err != nil {
			t.Fatal(err)
		}
		before := len(rig.publicationsFor("aegis.reconcile.run"))
		if err := rig.start("aegis.sig.reconcile_gate", "finished:late", map[string]any{"run": "all:req:lost-late", "finished_at": rig.now}); err != nil {
			t.Fatal(err)
		}
		if after := len(rig.publicationsFor("aegis.reconcile.run")); after != before {
			t.Fatalf("stale finished signal started a bogus run: before=%d after=%d", before, after)
		}
		gate := rig.record("all")
		if gate.Status != "running" || gate.Data["running"] != "" {
			t.Fatalf("stale finished signal damaged the expired run gate: %#v", gate)
		}
	})
}

func testRCN2ConcurrentReplicas(t *testing.T) {
	t.Helper()
	t.Run("Concurrent requests across gate replicas", func(t *testing.T) {
		shared := newTestMemoryStore()
		const replicas = 6
		rigs := make([]*testRig, replicas)
		for i := range rigs {
			rig := newTestRig(t, "reconcile_gate", nil, nil)
			rig.proc = shared
			logger := slog.New(slog.NewJSONHandler(&rig.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			engine, err := effectrt.New(rig.def, effectrt.Dependencies{
				Proc: shared, Data: rig.data, Publisher: effectrt.PublisherFunc(rig.publish),
				Scheduler: SchedulerFuncs{ArmFunc: rig.armTimer, CancelFunc: rig.cancelTimer},
				Clock:     func() time.Time { return rig.now }, Logger: logger,
			})
			if err != nil {
				t.Fatal(err)
			}
			rig.engine = engine
			rigs[i] = rig
		}
		start := make(chan struct{})
		errorsCh := make(chan error, replicas)
		var wait sync.WaitGroup
		for i, rig := range rigs {
			wait.Add(1)
			go func(index int, rig *testRig) {
				defer wait.Done()
				<-start
				request := map[string]any{"scope": "all", "mode": "report", "by": "cli"}
				var err error
				for attempt := 0; attempt < 30; attempt++ {
					err = rig.start("aegis.reconcile.request", fmt.Sprintf("req:concurrent:%d", index), request)
					if err == nil || !errors.Is(err, effectrt.ErrCASExhausted) {
						break
					}
				}
				if err != nil {
					errorsCh <- fmt.Errorf("replica %d: %w", index, err)
				}
			}(i, rig)
		}
		close(start)
		wait.Wait()
		close(errorsCh)
		for err := range errorsCh {
			t.Error(err)
		}
		declined := 0
		runBodies := map[string]string{}
		for _, rig := range rigs {
			for _, publication := range rig.publicationsFor("aegis.reconcile.run") {
				body := string(publication.data)
				if previous, exists := runBodies[publication.msgID]; exists && previous != body {
					t.Fatalf("same run identity has conflicting replay bodies: %q and %q", previous, body)
				}
				runBodies[publication.msgID] = body
			}
			declined += countTestOutcomes(rig.logs.String(), "reconcile declined", "already_running")
		}
		if len(runBodies) != 1 || declined != replicas-1 {
			t.Fatalf("concurrent gates produced unique_runs=%d declined=%d, want 1 and %d; bodies=%v", len(runBodies), declined, replicas-1, runBodies)
		}
	})
}

func testRCN3TicketProcessReadFailure(t *testing.T) {
	t.Helper()
	t.Run("Ticket process read failure is partial", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("data", "link."+testHashA, testLink("open", "4868", "", testBaseTime.Add(-time.Hour)))
		fixtures.results["store.get"] = []testEffectResult{{status: "failed", err: &effectrt.Error{Class: "transient", Code: "read_failed"}}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		report := fixtures.objects["reconcile/all:req-1.json"].content
		if report["partial"] != true {
			t.Fatalf("failed ticket process read was hidden by a complete report: %#v", report)
		}
	})
}

func testRCN5ClosedLinkMarkerHash(t *testing.T) {
	t.Helper()
	t.Run("Closed link requires the marker link hash", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("closed", "4868", "SRE-12", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "ticket.SRE-12", map[string]any{"link": linkKey, "links": []any{linkKey}})
		fixtures.issues["SRE-12"] = testIssue(nil, testMarker(testHashB, "4868"))
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		report := fixtures.objects["reconcile/all:req-1.json"].content
		for _, raw := range report["findings"].([]any) {
			finding := raw.(map[string]any)
			if finding["category"] == "state_mismatch" {
				t.Fatalf("same episode on another link created a false mismatch: %#v", finding)
			}
		}
	})
}

func testRCN6LostRepairsWriteAnswer(t *testing.T) {
	t.Helper()
	t.Run("Lost repairs object answer retries identical content", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1", "sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli()})
		lost := false
		var firstContent map[string]any
		fixtures.objectPutHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
			name, _ := command.Args["name"].(string)
			if name != "reconcile/all:req-1.repairs.json" {
				return testEffectResult{}, false
			}
			content, _ := command.Args["content"].(map[string]any)
			if lost {
				if !reflect.DeepEqual(firstContent, content) {
					t.Fatalf("repairs retry changed content: first=%#v second=%#v record=%#v", firstContent, content, rig.record("all:req-1").Data)
				}
				return testEffectResult{}, false
			}
			lost = true
			firstContent = content
			rig.fixtures.objects[name] = testObject{name: name, content: content, createdAt: rig.now, expiresAt: rig.now.Add(7 * 24 * time.Hour)}
			return testEffectResult{status: "expired", err: &effectrt.Error{Class: "expired", Code: "lost_answer"}}, true
		}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		if _, exists := fixtures.objects["reconcile/all:req-1.repairs.json"]; !exists {
			t.Fatal("repairs object is missing after its lost answer")
		}
		if puts := rig.commandsFor("objects.put"); len(puts) != 3 {
			t.Fatalf("initial put plus one identical repairs retry produced %d object calls, want three: %#v", len(puts), puts)
		}
	})
}

func testRCN9EveryPartialWriteItem(t *testing.T) {
	t.Helper()
	t.Run("Every written item in a partial write", func(t *testing.T) {
		fixtures := newTestFixtures()
		first := map[string]any{"item": "write:0", "target": "youtrack.link_issues", "args": map[string]any{"issue": "SRE-12", "other": "SRE-11"}}
		second := map[string]any{"item": "write:1", "target": "youtrack.set_state", "args": map[string]any{"issue": "SRE-12", "state": "Duplicate"}}
		fixtures.put("proc", "proc.command.one", map[string]any{"data": map[string]any{"ticket": "SRE-12"}, "result": map[string]any{"output": map[string]any{"outcome": "compensation_failed", "not_undone": []any{first, second}}}})
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		initial := fixtures.objects["reconcile/all:req-1.json"].content
		if initial["counts"].(map[string]any)["state_mismatch"] != float64(1) {
			t.Fatalf("partial group operation should produce one finding: %#v", initial)
		}
		repairs := fixtures.objects["reconcile/all:req-1.repairs.json"].content["repairs"].([]any)
		if len(repairs) != 1 {
			t.Fatalf("got %d partial-write repair records, want one group operation: %#v", len(repairs), repairs)
		}
		repair := repairs[0].(map[string]any)
		if repair["reason"] != "partial_write" || repair["item"].(map[string]any)["item"] != "write:0" {
			t.Fatalf("wrong repair disposition: %#v", repair)
		}
		items := repair["items"].([]any)
		if len(items) != 2 || items[0].(map[string]any)["item"] != "write:0" || items[1].(map[string]any)["item"] != "write:1" {
			t.Fatalf("not every written item was preserved: %#v", repair)
		}
	})
}

func testRCN10CollectionDeadlineBranches(t *testing.T) {
	t.Helper()
	t.Run("Command cursor does not continue after max run", func(t *testing.T) {
		fixtures := newTestFixtures()
		for i := 0; i < 501; i++ {
			fixtures.put("proc", fmt.Sprintf("proc.command.%03d", i), map[string]any{"data": map[string]any{}, "result": map[string]any{}})
		}
		held := false
		fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
			if !held && command.Args["bucket_alias"] == "proc" && command.Args["prefix"] == "proc.command." {
				held = true
				return testEffectResult{hold: true, output: rig.scan(command.Args)}, true
			}
			return testEffectResult{}, false
		}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		rig.now = rig.now.Add(16 * time.Minute)
		if err := rig.releaseHeld(); err != nil {
			t.Fatal(err)
		}
		scans := 0
		for _, command := range rig.commandsFor("store.scan") {
			if command.Args["bucket_alias"] == "proc" {
				scans++
			}
		}
		if scans != 1 {
			t.Fatalf("command collection continued after max_run with %d pages", scans)
		}
		if fixtures.objects["reconcile/all:req-1.json"].content["partial"] != true {
			t.Fatal("deadline-stopped command collection was not partial")
		}
	})

	t.Run("Ticket process queue does not continue after max run", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("data", "link."+testHashA, testLink("open", "1", "", testBaseTime.Add(-time.Hour)))
		fixtures.put("data", "link."+testHashB, testLink("open", "2", "", testBaseTime.Add(-time.Hour)))
		fixtures.results["store.get"] = []testEffectResult{{hold: true, output: map[string]any{"outcome": "absent"}}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		rig.now = rig.now.Add(16 * time.Minute)
		if err := rig.releaseHeld(); err != nil {
			t.Fatal(err)
		}
		if calls := rig.commandsFor("store.get"); len(calls) != 1 {
			t.Fatalf("ticket process reads continued after max_run: %d", len(calls))
		}
		if calls := rig.commandsFor("youtrack.search_issues"); len(calls) != 0 {
			t.Fatalf("YouTrack collection started after max_run: %#v", calls)
		}
		if fixtures.objects["reconcile/all:req-1.json"].content["partial"] != true {
			t.Fatal("deadline-stopped ticket process collection was not partial")
		}
	})

	t.Run("Search result does not arm reads after max run", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkKey := "link." + testHashA
		fixtures.put("data", linkKey, testLink("open", "1", "SRE-12", testBaseTime.Add(-time.Hour)))
		fixtures.results["youtrack.search_issues"] = []testEffectResult{{hold: true, output: map[string]any{"outcome": "ok", "items": []any{}, "truncated": false}}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
			t.Fatal(err)
		}
		rig.now = rig.now.Add(16 * time.Minute)
		if err := rig.releaseHeld(); err != nil {
			t.Fatal(err)
		}
		if calls := rig.commandsFor("youtrack.get_issue"); len(calls) != 0 {
			t.Fatalf("get_issue was armed after max_run: %#v", calls)
		}
		if fixtures.objects["reconcile/all:req-1.json"].content["partial"] != true {
			t.Fatal("deadline-stopped search was not partial")
		}
	})
}

func testRCN15TransitionErrorProcess(t *testing.T) {
	t.Helper()
	t.Run("Transition error is not retried", func(t *testing.T) {
		fixtures := newTestFixtures()
		fixtures.put("data", "link."+testHashA, testLink("open", "4868", "", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", "tkr."+testHashA+".4868", map[string]any{"state": "creating", "status": "failed", "class": "transition_error", "data": map[string]any{}})
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		if signals := rig.publicationsFor("aegis.sig.ticket"); len(signals) != 0 {
			t.Fatalf("transition-error ticket process received retry_create: %#v", signals)
		}
		repairs := fixtures.objects["reconcile/all:req-1.repairs.json"].content["repairs"].([]any)
		if len(repairs) != 1 || repairs[0].(map[string]any)["reason"] != "no_ticket_process" {
			t.Fatalf("transition error was not left for a human: %#v", repairs)
		}
	})
}

func testRCN16DuplicateFacts(t *testing.T) {
	t.Helper()
	t.Run("Search and direct read produce one repair", func(t *testing.T) {
		fixtures := newTestFixtures()
		linkH := "link." + testHashA
		otherLink := "link." + testHashC
		fixtures.put("data", linkH, testLink("open", "4868", "SRE-11", testBaseTime.Add(-2*time.Hour)))
		fixtures.put("data", otherLink, testLink("open", "1", "SRE-12", testBaseTime.Add(-2*time.Hour)))
		fixtures.issues["SRE-11"] = testIssue(nil, testMarker(testHashA, "4868"))
		fixtures.issues["SRE-12"] = testIssue(nil, testMarker(testHashA, "4868"))
		marked := testIssue(nil, testMarker(testHashA, "4868"))
		marked["issue"] = "SRE-12"
		marked["own"] = true
		fixtures.searchItems = []any{marked}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		report := fixtures.objects["reconcile/all:req-1.json"].content
		if report["counts"].(map[string]any)["marked_no_link"] != float64(1) {
			t.Fatalf("duplicate issue facts duplicated the finding: %#v", report)
		}
		if calls := rig.commandsFor("youtrack.link_issues"); len(calls) != 1 {
			t.Fatalf("duplicate issue facts caused %d duplicate-link writes: %#v", len(calls), calls)
		}
	})
}

func testRCN13SchedulerCronCompatibility(t *testing.T) {
	t.Helper()
	t.Run("Named weekdays accepted by the scheduler", func(t *testing.T) {
		set, _ := loadTestDefinitions(t, func(settings map[string]any) { settings["cron"] = "0 0 * * mon-fri" })
		for _, name := range []string{"reconcile", "reconcile_gate"} {
			if definition := set.Definitions[name]; definition == nil {
				t.Fatalf("%s was not loaded", name)
			} else if reason, disabled := set.Disabled[name]; disabled {
				t.Fatalf("%s rejected scheduler-compatible cron: %s", name, reason)
			}
		}
	})

	t.Run("Non canonical whitespace rejected", func(t *testing.T) {
		set, _ := loadTestDefinitions(t, func(settings map[string]any) { settings["cron"] = "0 0  * * *" })
		for _, name := range []string{"reconcile", "reconcile_gate"} {
			if _, disabled := set.Disabled[name]; !disabled {
				t.Fatalf("%s accepted cron whitespace the scheduler rejects", name)
			}
		}
	})

	t.Run("Single value steps cannot overflow", func(t *testing.T) {
		spec, err := parseCron("5/10 * * * *")
		if err != nil {
			t.Fatal(err)
		}
		if len(spec.minute) != 6 || !spec.minute[5] || !spec.minute[55] {
			t.Fatalf("single-value step did not extend to the field maximum: %#v", spec.minute)
		}
		if _, err := parseCron("1/9223372036854775807 * * * *"); err != nil {
			t.Fatalf("large but valid step overflowed: %v", err)
		}
	})
}

func testRCN14SecretSafety(t *testing.T) {
	t.Helper()
	t.Run("Sent record secrets stay out of reports and logs", func(t *testing.T) {
		const secret = "reconcile-test-secret"
		fixtures := newTestFixtures()
		fixtures.put("effects", "sent.c7", map[string]any{"target": "youtrack", "op": "comment", "issue": "SRE-1", "sent_at": testBaseTime.Add(-2 * time.Hour).UnixMilli(), "authorization": secret, "args": map[string]any{"token": secret}})
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "force")
		encoded, err := json.Marshal([]any{fixtures.objects, rig.publicationSnapshot(), rig.record("all:req-1"), rig.logs.String()})
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(encoded), secret) {
			t.Fatal("secret-bearing sent metadata escaped into reconciliation state or output")
		}
	})
}

// countTestOutcomes counts the domain outcome log entries with the given
// message and reason. The runtime also logs "process transition" with the
// same reason for every transition, so a plain substring count would see each
// outcome twice.
func countTestOutcomes(logs, msg, reason string) int {
	count := 0
	for _, line := range strings.Split(logs, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry["msg"] == msg && entry["reason"] == reason {
			count++
		}
	}
	return count
}

func TestCountTestOutcomesIgnoresTransitionEcho(t *testing.T) {
	logs := `{"msg":"process transition","reason":"already_running"}
{"msg":"reconcile declined","reason":"already_running"}
{"msg":"reconcile declined","reason":"recent"}
not json
`
	if got := countTestOutcomes(logs, "reconcile declined", "already_running"); got != 1 {
		t.Fatalf("got %d outcomes, want 1", got)
	}
}
