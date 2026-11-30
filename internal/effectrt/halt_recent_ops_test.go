package effectrt

import (
	"context"
	"encoding/json"
	"testing"
)

// TestEFR29HaltReplayWindow covers the recent_ops replay window of D-33
// (F-109): a halt pending item replayed after another operation of the same
// type was applied in between is a no-op and does not count a failure twice.
func TestEFR29HaltReplayWindow(t *testing.T) {
	r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
	ctx := context.Background()
	haltState := func() HaltRecord {
		t.Helper()
		entry, err := r.catalog.Get(ctx, "halt.enrich")
		if err != nil {
			t.Fatalf("read halt.enrich: %v", err)
		}
		var state HaltRecord
		if err := json.Unmarshal(entry.Value, &state); err != nil {
			t.Fatal(err)
		}
		return state
	}
	operation := func(op string) HaltOperation {
		return HaltOperation{Type: "enrich", Op: op, Outcome: "compensated"}
	}
	for _, op := range []string{"grp:one", "grp:two"} {
		applied, err := r.engine.applyHalt(ctx, operation(op))
		if err != nil || !applied {
			t.Fatalf("apply %s = %v, %v", op, applied, err)
		}
	}
	// Replay of the first operation after another operation was applied in
	// between: a no-op, failures counted once.
	applied, err := r.engine.applyHalt(ctx, operation("grp:one"))
	if err != nil || applied {
		t.Fatalf("replay after another op applied = %v, %v", applied, err)
	}
	state := haltState()
	if state.Failures != 2 || state.LastOp != "grp:two" {
		t.Fatalf("replay changed the counters: %+v", state)
	}
	if !containsString(state.RecentOps, "grp:one") || !containsString(state.RecentOps, "grp:two") {
		t.Fatalf("recent ops = %v", state.RecentOps)
	}

	// A record written before recent_ops existed reads as empty and keeps the
	// last_op replay check.
	legacy := HaltRecord{Failures: 1, LastOp: "grp:legacy"}
	encoded, _ := json.Marshal(legacy)
	entry, err := r.catalog.Get(ctx, "halt.enrich")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.catalog.Update(ctx, "halt.enrich", encoded, entry.Revision); err != nil {
		t.Fatal(err)
	}
	applied, err = r.engine.applyHalt(ctx, operation("grp:legacy"))
	if err != nil || applied {
		t.Fatalf("legacy last_op replay applied = %v, %v", applied, err)
	}
	if state = haltState(); state.Failures != 1 {
		t.Fatalf("legacy replay changed the counters: %+v", state)
	}

	// The window is bounded at 16 entries, oldest dropped first, and a replay
	// of an evicted op counts again.
	for i := 0; i < 20; i++ {
		op := "grp:bulk:" + string(rune('a'+i))
		if _, err := r.engine.applyHalt(ctx, operation(op)); err != nil {
			t.Fatalf("apply %s: %v", op, err)
		}
	}
	state = haltState()
	if len(state.RecentOps) != MaxRecentHaltOps {
		t.Fatalf("recent ops length = %d, want %d", len(state.RecentOps), MaxRecentHaltOps)
	}
	if containsString(state.RecentOps, "grp:one") {
		t.Fatalf("oldest entry was not dropped: %v", state.RecentOps)
	}
	before := haltState().Failures
	if _, err := r.engine.applyHalt(ctx, operation("grp:bulk:a")); err != nil {
		t.Fatal(err)
	}
	if evicted := haltState().Failures; evicted != before+1 {
		t.Fatalf("replay of an evicted op = %d failures, want %d", evicted, before+1)
	}
	if _, err := r.engine.applyHalt(ctx, operation(state.LastOp)); err != nil {
		t.Fatal(err)
	}
	if last := haltState().Failures; last != before+1 {
		t.Fatalf("replay of the last op counted twice: %d failures, want %d", last, before+1)
	}
}

// TestEFR29ResumeKeepsRecentOps pins E-23 / F-108: ResumeModule resets failures
// and halted but keeps recent_ops, so a group step replayed after a resume
// (its pending item still in flight across the restart) does not count twice.
func TestEFR29ResumeKeepsRecentOps(t *testing.T) {
	r := newRig(t, rootYAML(`  start: '{"state":"idle"}'`))
	ctx := context.Background()
	for _, op := range []string{"grp:before-resume", "grp:second"} {
		if applied, err := r.engine.applyHalt(ctx, HaltOperation{Type: "enrich", Op: op, Outcome: "compensated"}); err != nil || !applied {
			t.Fatalf("apply %s = %v, %v", op, applied, err)
		}
	}
	halted := HaltRecord{Failures: 3, Halted: true, LastOp: "grp:crash"}
	halted.RecentOps = []string{"grp:pending-step"}
	encoded, _ := json.Marshal(halted)
	entry, err := r.catalog.Get(ctx, "halt.enrich")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.catalog.Update(ctx, "halt.enrich", encoded, entry.Revision); err != nil {
		t.Fatal(err)
	}
	if err := ResumeModule(ctx, r.catalog, r.publisher, r.halts, "enrich", "req-1", ForceValues{}); err != nil {
		t.Fatalf("ResumeModule: %v", err)
	}
	readState := func() HaltRecord {
		t.Helper()
		entry, err := r.catalog.Get(ctx, "halt.enrich")
		if err != nil {
			t.Fatal(err)
		}
		var current HaltRecord
		if err := json.Unmarshal(entry.Value, &current); err != nil {
			t.Fatal(err)
		}
		return current
	}
	state := readState()
	if state.Failures != 0 || state.Halted {
		t.Fatalf("resume did not reset the counters: %+v", state)
	}
	if !containsString(state.RecentOps, "grp:pending-step") {
		t.Fatalf("resume cleared recent_ops: %+v", state)
	}
	// The step whose pending item was in flight across the resume replays as a
	// no-op instead of counting a new failure.
	applied, err := r.engine.applyHalt(ctx, HaltOperation{Type: "enrich", Op: "grp:pending-step", Outcome: "compensated"})
	if err != nil || applied {
		t.Fatalf("replay after resume applied = %v, %v", applied, err)
	}
	if after := readState(); after.Failures != 0 {
		t.Fatalf("replay after resume counted a failure: %+v", after)
	}
}
