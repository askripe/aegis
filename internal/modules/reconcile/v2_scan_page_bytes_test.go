package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
)

// TestF1056ReconcileOverLargeRecordsCompletes runs a reconciliation whose
// store.scan pages are answered by the real core operation (registry.Core.Scan)
// over 500 done records of about 1 KiB each. Without a byte bound one page of
// 500 such values exceeds the 256 KiB event limit of the reconcile process, the
// result is dropped and the run ends partial; with the store.scan page cap of
// F-1056 (owner answer E-68 to blocker F-1055, option (a) of D-210, P-135)
// every page stays under 192 KiB and the run completes without partial.
func TestF1056ReconcileOverLargeRecordsCompletes(t *testing.T) {
	ctx := context.Background()
	fixtures := newTestFixtures()
	buckets := map[string]store.Store{"data": newTestMemoryStore(), "proc": newTestMemoryStore(), "effects": newTestMemoryStore()}
	pad := strings.Repeat("x", 1000)
	for i := 0; i < 500; i++ {
		key := fmt.Sprintf("done.c%05d", i)
		value := map[string]any{"outcome": "ok", "pad": pad}
		fixtures.put("effects", key, value)
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := buckets["effects"].Create(ctx, key, encoded); err != nil {
			t.Fatal(err)
		}
	}
	core := &registry.Core{Buckets: buckets}
	largest := 0
	fixtures.scanHook = func(command effectrt.Command, _ *testRig) (testEffectResult, bool) {
		args, err := json.Marshal(command.Args)
		if err != nil {
			t.Fatal(err)
		}
		page, err := core.Scan(ctx, args)
		if err != nil {
			var callErr *registry.CallError
			if errors.As(err, &callErr) {
				return testEffectResult{status: "failed", err: &effectrt.Error{Class: callErr.Class, Code: callErr.Code}}, true
			}
			t.Fatal(err)
		}
		encoded, err := json.Marshal(page)
		if err != nil {
			t.Fatal(err)
		}
		if len(encoded) > largest {
			largest = len(encoded)
		}
		var output map[string]any
		if err := json.Unmarshal(encoded, &output); err != nil {
			t.Fatal(err)
		}
		return testEffectResult{output: output}, true
	}
	rig := newTestRig(t, "reconcile", fixtures, nil)
	startTestRun(t, rig, "report")
	record := rig.record("all:req-1")
	if record.Status != "completed" || record.Result["partial"] != false {
		t.Fatalf("run status=%s result=%#v, want completed without partial\nlogs:\n%s", record.Status, record.Result, rig.logs.String())
	}
	if largest == 0 || largest > 192<<10 {
		t.Fatalf("largest encoded store.scan page = %d bytes, want 1…%d", largest, 192<<10)
	}
	donePages := 0
	for _, command := range rig.commandsFor("store.scan") {
		if command.Args["bucket_alias"] == "effects" && command.Args["prefix"] == "done." {
			donePages++
		}
	}
	if donePages < 3 {
		t.Fatalf("done scan used %d pages, want at least 3 (500 values of 1 KiB over a 192 KiB page cap)", donePages)
	}
}
