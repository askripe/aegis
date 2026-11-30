package reconcile

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func observeReconcileRecordSize(fixtures *testFixtures, maximum *int) {
	fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
		entry, err := rig.proc.Get(context.Background(), "proc.reconcile."+effectrt.ProcessID("reconcile", "all:req-1"))
		if err == nil && len(entry.Value) > *maximum {
			*maximum = len(entry.Value)
		}
		return testEffectResult{}, false
	}
}

func requireScaleRunFinished(t *testing.T, rig *testRig, maximum int, wantPartial bool) {
	t.Helper()
	record := rig.record("all:req-1")
	if record.Status != "completed" || record.Result["partial"] != wantPartial {
		t.Fatalf("scale run status=%s result=%#v, want partial=%v", record.Status, record.Result, wantPartial)
	}
	if maximum >= 768*1024 {
		t.Fatalf("encoded process record reached %d bytes", maximum)
	}
	if len(rig.publicationsFor("aegis.sig.reconcile_gate")) != 1 {
		t.Fatalf("scale run emitted %d gate-finished signals", len(rig.publicationsFor("aegis.sig.reconcile_gate")))
	}
	if len(rig.commandsFor("objects.put")) != 1 {
		t.Fatalf("scale run wrote %d reports, want one", len(rig.commandsFor("objects.put")))
	}
	if _, retained := record.Data["done"]; retained {
		t.Fatal("terminal record retained done keys")
	}
}

func TestReconcileReducedFactsScaleAndBudget(t *testing.T) {
	t.Run("25000 done keys finish complete without retained done facts", func(t *testing.T) {
		fixtures := newTestFixtures()
		for i := 0; i < 25000; i++ {
			fixtures.put("effects", fmt.Sprintf("done.c%05d", i), map[string]any{"outcome": "ok"})
		}
		maximum := 0
		observeReconcileRecordSize(fixtures, &maximum)
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		requireScaleRunFinished(t, rig, maximum, false)
		donePages := 0
		for _, command := range rig.commandsFor("store.scan") {
			if command.Args["bucket_alias"] == "effects" && command.Args["prefix"] == "done." {
				donePages++
			}
		}
		if donePages != 50 {
			t.Fatalf("done scan used %d pages, want 50", donePages)
		}
	})

	t.Run("5000 links stop at reduced-fact budget with one partial report", func(t *testing.T) {
		fixtures := newTestFixtures()
		for i := 0; i < 5000; i++ {
			key := fmt.Sprintf("link.%064d", i)
			fixtures.put("data", key, testLink("closed", "1", fmt.Sprintf("SRE-%d", i+1), testBaseTime.Add(-time.Hour)))
		}
		maximum := 0
		observeReconcileRecordSize(fixtures, &maximum)
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		requireScaleRunFinished(t, rig, maximum, true)
		report := fixtures.objects["reconcile/all:req-1.json"].content
		if report["partial"] != true {
			t.Fatalf("scale report is not partial: %#v", report)
		}
	})

	t.Run("1000 ticketed links use direct lookups within cost limits", func(t *testing.T) {
		fixtures := newTestFixtures()
		for i := 0; i < 1000; i++ {
			key := fmt.Sprintf("link.%064d", i)
			fixtures.put("data", key, testLink("closed", "1", fmt.Sprintf("SRE-%d", i+1), testBaseTime.Add(-time.Hour)))
		}
		maximum := 0
		observeReconcileRecordSize(fixtures, &maximum)
		rig := newTestRig(t, "reconcile", fixtures, nil)
		startTestRun(t, rig, "report")
		requireScaleRunFinished(t, rig, maximum, true)
		if calls := len(rig.commandsFor("youtrack.get_issue")); calls != 199 {
			t.Fatalf("direct issue reads = %d, want the 199 collection-budget calls", calls)
		}
	})

	t.Run("small complete control preserves findings and repairs", func(t *testing.T) {
		rig := newTestRig(t, "reconcile", fiveCategoryFixtures(), nil)
		startTestRun(t, rig, "force")
		record := rig.record("all:req-1")
		if record.Result["partial"] != false || record.Result["outcome"] != "complete" {
			t.Fatalf("small control was not complete: %#v", record.Result)
		}
		counts := record.Result["counts"].(map[string]any)
		for _, category := range rcnCategories {
			if fmt.Sprint(counts[category]) != "1" {
				t.Fatalf("small control count %s = %v", category, counts[category])
			}
		}
		if got := len(outcomeEntries(t, rig.logs.String(), "reconcile repair")); got != 6 {
			t.Fatalf("small control recorded %d repair actions, want six", got)
		}
		if len(rig.publicationsFor("aegis.reconcile.report")) != 1 || len(rig.publicationsFor("aegis.sig.reconcile_gate")) != 1 {
			t.Fatal("small control did not emit exactly one report and gate-finished signal")
		}
		if _, ok := rig.fixtures.objects["reconcile/all:req-1.repairs.json"]; !ok {
			t.Fatal("small control did not write its repairs report")
		}
	})
}
