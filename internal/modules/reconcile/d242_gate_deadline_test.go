package reconcile

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// The gate deadline of a reconcile run (owner answer E-81 to blocker F-1217,
// option b, P-164): the gate arms run_watch and stores run_deadline_ms
// max_run + 30 min after it accepts the trigger. No call of the run is cut by
// the gate deadline: a collection read keeps 5m, a report store 5m, a sink or
// reply 10m, and none of them is retried after max_run (P-165), so the longest
// tail after max_run ends about 25 min and a few seconds after max_run (the
// four call timeouts and the 1 s timers between the steps) and the finished
// signal reaches the gate before run_watch.

const gateWatchAfter = 15*time.Minute + 30*time.Minute

// gateRunFromRequest starts a gate on a force request with a reply target and
// returns the gate rig, the run payload the gate published and its message id.
func gateRunFromRequest(t *testing.T, msgID string) (*testRig, map[string]any, string) {
	t.Helper()
	gate := newTestRig(t, "reconcile_gate", nil, nil)
	request := map[string]any{"scope": "all", "mode": "force", "by": "cli",
		"close_state": "Done", "relink_state": "Duplicate", "relink_link_type": "duplicates",
		"reply_to": map[string]any{"source": "youtrack", "issue": "SRE-1", "comment_id": "8-9"}}
	if err := gate.start("aegis.reconcile.request", msgID, request); err != nil {
		t.Fatal(err)
	}
	runs := gate.publicationsFor("aegis.reconcile.run")
	if len(runs) != 1 {
		t.Fatalf("gate published %d runs", len(runs))
	}
	return gate, decodeTestObject(t, runs[0].data), runs[0].msgID
}

func gateRunWatch(t *testing.T, gate *testRig) effectrt.Timer {
	t.Helper()
	gate.mu.Lock()
	defer gate.mu.Unlock()
	for _, timer := range gate.timers {
		if timer.Name == "run_watch" {
			return timer
		}
	}
	t.Fatal("run_watch is not armed")
	return effectrt.Timer{}
}

func gateDeadlineMS(t *testing.T, value any) int64 {
	t.Helper()
	switch typed := value.(type) {
	case float64:
		return int64(typed)
	case int64:
		return typed
	case int:
		return int64(typed)
	}
	t.Fatalf("run_deadline_ms = %#v (%T)", value, value)
	return 0
}

// armedSlot returns the armed slot and requires its timeout to be want.
func armedSlot(t *testing.T, rig *testRig, key, slot string, want time.Duration) *effectrt.Slot {
	t.Helper()
	record := rig.record(key)
	armed, ok := record.Slots[slot]
	if !ok || armed.Status != "armed" {
		t.Fatalf("slot %s is not armed: state=%s slots=%#v\nlogs:\n%s", slot, record.State, record.Slots, rig.logs.String())
	}
	if got := armed.Deadline.Sub(armed.CommitAt); got != want {
		t.Fatalf("slot %s timeout = %s (armed at %s), want its own %s", slot, got, armed.CommitAt, want)
	}
	return armed
}

// TestF1217RunWatchCoversTheLongestRunTail pins owner answer E-81 to blocker
// F-1217 (option b, P-164) and the RCN-11 reading of P-165 (E-82).
func TestF1217RunWatchCoversTheLongestRunTail(t *testing.T) {
	t.Run("the gate arms run_watch and run_deadline_ms max_run + 30 min after the trigger", func(t *testing.T) {
		gate, _, _ := gateRunFromRequest(t, "req:watch")
		watch := gateRunWatch(t, gate)
		if want := testBaseTime.Add(gateWatchAfter); !watch.Due.Equal(want) {
			t.Fatalf("run_watch due %s, want %s", watch.Due, want)
		}
		state := gate.record("all")
		if got, want := gateDeadlineMS(t, state.Data["run_deadline_ms"]), testBaseTime.Add(gateWatchAfter).UnixMilli(); got != want {
			t.Fatalf("run_deadline_ms = %d, want %d", got, want)
		}
	})

	t.Run("a run_watch delivered at the former max_run + 5 min does not lose the run", func(t *testing.T) {
		gate, _, _ := gateRunFromRequest(t, "req:early-watch")
		watch := gateRunWatch(t, gate)
		early := testBaseTime.Add(20 * time.Minute)
		gate.now = early
		if err := gate.deliver("aegis.timer."+gate.name, watch.MsgID, json.RawMessage(watch.Data), early); err != nil {
			t.Fatal(err)
		}
		state := gate.record("all")
		if state.Data["running"] != "all:req:early-watch" || strings.Contains(gate.logs.String(), "lost_run") ||
			!strings.Contains(gate.logs.String(), "stale_run_watch") {
			t.Fatalf("run_watch at 20 min changed the gate: %#v\nlogs:\n%s", state.Data, gate.logs.String())
		}
		if got := gateDeadlineMS(t, state.Data["run_deadline_ms"]); got != testBaseTime.Add(gateWatchAfter).UnixMilli() {
			t.Fatalf("run_deadline_ms after the early watch = %d", got)
		}
	})

	t.Run("a run_watch at max_run + 30 min loses an abandoned run", func(t *testing.T) {
		gate, _, _ := gateRunFromRequest(t, "req:abandoned")
		if err := gate.fireTimer("run_watch", testBaseTime.Add(gateWatchAfter)); err != nil {
			t.Fatal(err)
		}
		state := gate.record("all")
		if state.Data["running"] != "" || !strings.Contains(gate.logs.String(), "lost_run") {
			t.Fatalf("run_watch at max_run + 30 min did not release a lost run: %#v\nlogs:\n%s", state.Data, gate.logs.String())
		}
	})

	t.Run("the longest force tail keeps every timeout and finishes before run_watch", func(t *testing.T) {
		gate, run, msgID := gateRunFromRequest(t, "req:longest")
		lastRead := testBaseTime.Add(15*time.Minute - time.Second)
		fixtures := newTestFixtures()
		scans := 0
		fixtures.scanHook = func(command effectrt.Command, rig *testRig) (testEffectResult, bool) {
			scans++
			if scans == 1 {
				rig.now = lastRead
				return testEffectResult{output: map[string]any{"outcome": "page", "items": []any{}, "next_cursor": "second"}}, true
			}
			if scans == 2 {
				return testEffectResult{hold: true}, true
			}
			t.Fatalf("unexpected scan %d after max_run: %#v", scans, command.Args)
			return testEffectResult{}, false
		}
		fixtures.results["objects.put"] = []testEffectResult{{hold: true}, {hold: true}}
		fixtures.results["youtrack.comment"] = []testEffectResult{{hold: true}, {hold: true}}
		rig := newTestRig(t, "reconcile", fixtures, nil)
		if err := rig.start("aegis.reconcile.run", msgID, run); err != nil {
			t.Fatal(err)
		}
		key := run["run"].(string)

		links := armedSlot(t, rig, key, "links", 5*time.Minute)
		if !links.CommitAt.Equal(lastRead) {
			t.Fatalf("second links page armed at %s, want %s", links.CommitAt, lastRead)
		}
		if err := rig.fireTimer("slot:links", links.Deadline); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}

		for _, slot := range []string{"report", "repairs_report"} {
			store := armedSlot(t, rig, key, slot, 5*time.Minute)
			rig.now = store.Deadline.Add(-time.Second)
			if err := rig.releaseHeld(); err != nil {
				t.Fatal(err)
			}
		}

		record := rig.record(key)
		if record.State != "sinks" {
			t.Fatalf("run is in %s, want sinks\nlogs:\n%s", record.State, rig.logs.String())
		}
		sent := len(rig.commandsFor("youtrack.comment"))
		var lastDeadline time.Time
		for name, slot := range record.Slots {
			if slot.Status != "armed" {
				continue
			}
			if name != "sink" && name != "reply" {
				t.Fatalf("unexpected armed slot %s in sinks: %#v", name, slot)
			}
			armedSlot(t, rig, key, name, 10*time.Minute)
			if slot.Deadline.After(lastDeadline) {
				lastDeadline = slot.Deadline
			}
		}
		if lastDeadline.IsZero() {
			t.Fatalf("no sink or reply armed: %#v", record.Slots)
		}
		for name, slot := range record.Slots {
			if slot.Status != "armed" {
				continue
			}
			if err := rig.fireTimer("slot:"+name, slot.Deadline); err != nil {
				t.Fatal(err)
			}
			if err := rig.drain(); err != nil {
				t.Fatal(err)
			}
		}
		if got := len(rig.commandsFor("youtrack.comment")); got != sent {
			t.Fatalf("a send was retried after max_run: %d comment calls, %d before the timeouts", got, sent)
		}
		record = rig.record(key)
		if record.State != "finished" || record.Result["partial"] != true || record.Result["sink_failure"] == nil {
			t.Fatalf("run did not finish partial with sink_failure: state=%s result=%#v\nlogs:\n%s", record.State, record.Result, rig.logs.String())
		}
		requireStopped(t, "result", record.Result["stopped"], "scan_links", "max_run")
		signals := rig.publicationsFor("aegis.sig.reconcile_gate")
		if len(signals) != 1 {
			t.Fatalf("run emitted %d gate-finished signals", len(signals))
		}
		finished := decodeTestObject(t, signals[0].data)
		if finished["partial"] != true || finished["sink_failure"] == nil {
			t.Fatalf("gate signal does not carry the sink failure: %#v", finished)
		}
		at, err := time.Parse(time.RFC3339Nano, finished["finished_at"].(string))
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("the run finished %s after the gate accepted the trigger", at.Sub(testBaseTime))
		tailEnd := testBaseTime.Add(15*time.Minute + 25*time.Minute + 10*time.Second)
		if !at.After(testBaseTime.Add(20*time.Minute)) || at.After(tailEnd) || !at.Before(testBaseTime.Add(gateWatchAfter)) {
			t.Fatalf("finished_at %s: want after the former 20 min deadline, by max_run + 25 min + 10 s %s and before run_watch", at, tailEnd)
		}

		gate.now = at
		if err := gate.deliver("aegis.sig.reconcile_gate", signals[0].msgID, finished, at); err != nil {
			t.Fatal(err)
		}
		if err := gate.drain(); err != nil {
			t.Fatal(err)
		}
		state := gate.record("all")
		if state.Data["running"] != "" || strings.Contains(gate.logs.String(), "lost_run") ||
			!strings.Contains(gate.logs.String(), "reconcile finished") {
			t.Fatalf("gate did not record the finish: %#v\nlogs:\n%s", state.Data, gate.logs.String())
		}
		if err := gate.fireTimer("run_watch", testBaseTime.Add(gateWatchAfter)); err == nil ||
			!strings.Contains(err.Error(), "is not armed") {
			t.Fatalf("run_watch is still armed after the finish: %v", err)
		}
	})
}
