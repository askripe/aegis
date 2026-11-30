package effectrt

import (
	"context"
	"testing"
)

// TestF854KeyedNotAfterOnlyOnCommandEvents checks EFR-27 and PRC-23. The keyed module sees
// not_after on command events and sees null on other events.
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
