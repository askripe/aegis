package effectrt

import (
	"context"
	"testing"
)

// TestF854KeyedNotAfterOnlyOnCommandEvents checks the owner answer E-50 to
// F-854 with the review's addition (P-67): for a keyed module not_after is
// the not_after of the command of a start or call event, and null on every
// other event, so a result transition of the shared instance does not see
// the deadline of its first caller.
func TestF854KeyedNotAfterOnlyOnCommandEvents(t *testing.T) {
	transitions := `  start: '{"state":"working","data":{"start":string(not_after)},"calls":[{"slot":"r","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  call: '{"state":"working","data":{"start":data.start,"call":string(not_after)}}'
  result: '{"state":"working","data":{"start":data.start,"call":data.call,"result_null":not_after == null}}'`
	r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", transitions, false))
	first := moduleCommand(r.def, "C1", "k:1", 1)
	if err := deliverCommand(r.engine, first, 1); err != nil {
		t.Fatal(err)
	}
	child := latestCommand(t, r)
	second := moduleCommand(r.def, "C2", "k:1", 1)
	second.NotAfter = "2026-11-22T12:00:00.000Z"
	if err := deliverCommand(r.engine, second, 2); err != nil {
		t.Fatal(err)
	}
	if err := respondToCommand(t, r.engine, child, "ok", 3); err != nil {
		t.Fatal(err)
	}
	location, err := r.engine.locationFor("", KeyedModuleID("aggregate", "k:1"))
	if err != nil {
		t.Fatal(err)
	}
	record, err := r.engine.loadAt(context.Background(), location)
	if err != nil || record == nil {
		t.Fatalf("keyed record: %v %#v", err, record)
	}
	if record.Data["start"] != "2026-11-22T11:00:00Z" || record.Data["call"] != "2026-11-22T12:00:00Z" || record.Data["result_null"] != true {
		t.Fatalf("keyed not_after per event = %#v", record.Data)
	}
}
