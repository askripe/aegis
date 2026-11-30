package aggregate

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// addAtDepth submits an item like add, from a caller at the given depth, and
// returns the caller's cmd_id with the effects.
func (r *aggregateRig) addAtDepth(args map[string]any, depth int) (string, aggregateEffects) {
	r.t.Helper()
	r.seq++
	id := fmt.Sprintf("%040x", r.seq)
	at := r.now
	command := map[string]any{
		"v": 1, "kind": "command", "cmd_id": id, "effect_key": fmt.Sprintf("%040x", r.seq+10000),
		"corr": "caller." + id, "target": "proc", "op": "aggregate",
		"caller":   map[string]any{"type": "ticket", "pid": fmt.Sprintf("%032x", r.seq+20000), "slot": "comment.0", "gen": 1, "depth": depth},
		"reply_to": "aegis.res.ticket", "args": args, "issued_at": at.Format(time.RFC3339Nano),
		"not_after": at.Add(time.Hour).Format(time.RFC3339Nano),
		"retry":     map[string]any{"max_attempts": 3, "backoff": "1s", "backoff_max": "30s"},
		"key":       args["key"],
	}
	return id, r.deliver("aegis.cmd.proc.aggregate", "cmd:"+id, command)
}

func slotCallers(t *testing.T, slot *effectrt.Slot) string {
	t.Helper()
	if slot == nil || slot.Callers == nil {
		t.Fatalf("flush slot carries no callers list: %#v", slot)
	}
	return strings.Join(*slot.Callers, ",")
}

// TestAGG2_SinkDepthCountsOnlyCarriedCallers covers AGG-2 and EFR-16 with the
// production aggregate definition: the sink call SHALL be counted at the depth
// of the contributing caller plus one, so a caller whose item waits in the open
// batch SHALL NOT raise the depth of a flush that does not carry it.
func TestAGG2_SinkDepthCountsOnlyCarriedCallers(t *testing.T) {
	suite := newAggregateSuite(t)

	t.Run("Re-armed flush ignores a deeper caller waiting in the open batch", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-depth-open-")
		shallow, _ := r.addAtDepth(r.item("yt_slices", issue, "slice:shallow", "shallow"), 1)
		r.advance(10 * time.Second)
		first := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		if first.Caller.Depth != 2 {
			t.Fatalf("first flush depth = %d, want 2", first.Caller.Depth)
		}
		deep, _ := r.addAtDepth(r.item("yt_slices", issue, "slice:deep", "deep"), 3)
		if got := len(openItems(r.record("yt_slices:" + issue))); got != 1 {
			t.Fatalf("deep item is not waiting in the open batch: %d open", got)
		}
		rearm := requireOneCommand(t, r.fire("slot:flush"), "youtrack.comment")
		if rearm.Caller.Depth != 2 {
			t.Fatalf("re-armed flush depth = %d, want 2: the depth-3 caller's item is not in the batch", rearm.Caller.Depth)
		}
		if got := slotCallers(t, r.record("yt_slices:" + issue).Slots["flush"]); got != shallow {
			t.Fatalf("re-armed flush carries callers %q, want only %s", got, shallow)
		}
		r.advance(time.Second)
		next := requireOneCommand(t, r.answer(rearm, "ok", map[string]any{"comment_id": "4-1", "reused": false}, nil), "youtrack.comment")
		if next.Caller.Depth != 4 {
			t.Fatalf("flush of the deep caller's batch depth = %d, want 4", next.Caller.Depth)
		}
		if got := slotCallers(t, r.record("yt_slices:" + issue).Slots["flush"]); got != deep {
			t.Fatalf("second batch carries callers %q, want %s", got, deep)
		}
	})

	t.Run("A duplicate-item waiter is carried with the item", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-depth-waiter-")
		owner, _ := r.addAtDepth(r.item("yt_slices", issue, "slice:shared", "shared"), 1)
		r.advance(10 * time.Second)
		requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		waiter, _ := r.addAtDepth(r.item("yt_slices", issue, "slice:shared", "shared"), 3)
		rearm := requireOneCommand(t, r.fire("slot:flush"), "youtrack.comment")
		if rearm.Caller.Depth != 4 {
			t.Fatalf("re-armed flush depth = %d, want 4 from the depth-3 waiter of the carried item", rearm.Caller.Depth)
		}
		want := []string{owner, waiter}
		if owner > waiter {
			want = []string{waiter, owner}
		}
		if got := slotCallers(t, r.record("yt_slices:" + issue).Slots["flush"]); got != strings.Join(want, ",") {
			t.Fatalf("flush carries callers %q, want %v", got, want)
		}
	})

	t.Run("Reply accepted keeps the answered caller's depth", func(t *testing.T) {
		r := suite.rig(t, func(settings map[string]any) {
			setTestFamily(settings, "accepted_depth", "yt_slices", map[string]any{"reply": "accepted"})
		})
		issue := r.unique("ITI-depth-accepted-")
		caller, accepted := r.addAtDepth(r.item("accepted_depth", issue, "accepted:deep", "deep"), 3)
		if len(accepted.results) != 1 || accepted.results[0].Status != "ok" {
			t.Fatalf("accepted reply: %#v", accepted.results)
		}
		if got := len(r.record("accepted_depth:" + issue).Callers); got != 0 {
			t.Fatalf("answered caller still attached: %d", got)
		}
		r.advance(10 * time.Second)
		flush := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		if flush.Caller.Depth != 4 {
			t.Fatalf("flush depth = %d, want 4 (answered caller at depth 3, plus one)", flush.Caller.Depth)
		}
		if got := slotCallers(t, r.record("accepted_depth:" + issue).Slots["flush"]); got != caller {
			t.Fatalf("flush carries callers %q, want %s", got, caller)
		}
	})

	t.Run("The depth survives the answered caller rolling out of the bounded answered list", func(t *testing.T) {
		r := suite.rig(t, func(settings map[string]any) {
			setTestFamily(settings, "accepted_roll", "yt_slices", map[string]any{"reply": "accepted"})
		})
		issue := r.unique("ITI-depth-roll-")
		key := "accepted_roll:" + issue
		deep, _ := r.addAtDepth(r.item("accepted_roll", issue, "accepted:deep", "deep"), 3)
		for i := 0; i <= effectrt.MaxAnswered; i++ {
			repeat, effects := r.addAtDepth(r.item("accepted_roll", issue, "accepted:deep", "deep"), 1)
			if len(effects.results) != 1 || effects.results[0].CmdID != repeat || effects.results[0].Status != "ok" {
				t.Fatalf("repeat %d not answered from history: %#v", i, effects.results)
			}
		}
		record := r.record(key)
		if len(record.Answered) != effectrt.MaxAnswered {
			t.Fatalf("answered list holds %d entries, want %d", len(record.Answered), effectrt.MaxAnswered)
		}
		for _, answered := range record.Answered {
			if answered.CmdID == deep {
				t.Fatal("the deep caller's answered entry did not roll out")
			}
		}
		r.advance(10 * time.Second)
		flush := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		if flush.Caller.Depth != 4 {
			t.Fatalf("flush depth = %d, want 4 from the depth-3 caller whose item it carries", flush.Caller.Depth)
		}
		if got := slotCallers(t, r.record(key).Slots["flush"]); got != deep {
			t.Fatalf("flush carries callers %q, want %s", got, deep)
		}
	})
}

// TestAGG4_AcceptedOverdueItemsRecordedAsDropped covers AGG-4: the flush timer
// transition SHALL record every overdue open item of reply accepted as dropped
// and log the count. The drop replaces the item's earlier history entry, so the
// record keeps one answer per item_key (AGG-9) and a repeated item_key is
// answered with the recorded drop and not added again (AGG-2).
func TestAGG4_AcceptedOverdueItemsRecordedAsDropped(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t, func(settings map[string]any) {
		setTestFamily(settings, "accepted_drop", "yt_slices", map[string]any{"reply": "accepted"})
	})
	issue := r.unique("ITI-accepted-drop-")
	key := "accepted_drop:" + issue
	r.add(r.item("accepted_drop", issue, "accepted:1", "one"))
	r.advance(10 * time.Second)
	command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
	queued := r.add(r.item("accepted_drop", issue, "accepted:2", "two"))
	if len(queued.results) != 1 || queued.results[0].Status != "ok" || queued.results[0].Output["queued"] != true {
		t.Fatalf("accepted reply: %#v", queued.results)
	}
	r.wait(command, 1, r.now.Add(20*time.Minute))
	r.advance(10 * time.Minute)
	effects := r.fire("flush")
	if len(effects.results) != 0 {
		t.Fatalf("accepted overdue item was answered a second time: %#v", effects.results)
	}
	record := r.record(key)
	if len(openItems(record)) != 0 {
		t.Fatalf("overdue accepted item kept open: %#v", openItems(record))
	}
	history, _ := record.Data["history"].([]any)
	seen := map[any]bool{}
	entries := []map[string]any{}
	for _, raw := range history {
		entry, _ := raw.(map[string]any)
		if seen[entry["item_key"]] {
			t.Fatalf("history holds two entries for item_key %v: %#v", entry["item_key"], history)
		}
		seen[entry["item_key"]] = true
		if entry["item_key"] == "accepted:2" {
			entries = append(entries, entry)
		}
	}
	if len(entries) != 1 {
		t.Fatalf("history for accepted:2 = %#v, want exactly the drop entry", entries)
	}
	if last, _ := history[len(history)-1].(map[string]any); last["item_key"] != "accepted:2" {
		t.Fatalf("drop entry is not the newest history entry: %#v", history)
	}
	dropped := entries[0]
	failure, _ := dropped["error"].(map[string]any)
	if dropped["status"] != "failed" || dropped["output"] != nil || failure["class"] != "expired" || failure["code"] != "wait_exceeded" {
		t.Fatalf("drop not recorded as failed expired wait_exceeded: %#v", dropped)
	}
	if first := historyEntry(record, "accepted:1"); first == nil || first["status"] != "ok" {
		t.Fatalf("in-flight accepted item lost its answer: %#v", first)
	}
	if !strings.Contains(r.logs.String(), "wait_exceeded:1") {
		t.Fatalf("dropped count not logged: %s", r.logs.String())
	}
	repeat := r.add(r.item("accepted_drop", issue, "accepted:2", "two"))
	if len(repeat.results) != 1 || repeat.results[0].Status != "failed" || repeat.results[0].Error == nil ||
		repeat.results[0].Error.Class != "expired" || repeat.results[0].Error.Code != "wait_exceeded" {
		t.Fatalf("repeated item_key not answered with the recorded drop: %#v", repeat.results)
	}
	if got := len(openItems(r.record(key))); got != 0 {
		t.Fatalf("repeated dropped item was added again: %d open", got)
	}
}

func historyEntry(record effectrt.Record, itemKey string) map[string]any {
	history, _ := record.Data["history"].([]any)
	for _, raw := range history {
		if entry, _ := raw.(map[string]any); entry["item_key"] == itemKey {
			return entry
		}
	}
	return nil
}
