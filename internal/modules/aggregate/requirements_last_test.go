package aggregate

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func reachAppendTarget(t *testing.T, r *aggregateRig, family, issue string) effectrt.Command {
	t.Helper()
	r.add(r.item(family, issue, "repeat:trim", "batch"))
	r.advance(30 * time.Second)
	count := requireOneCommand(t, r.fire("flush"), "youtrack.count_comments")
	prefix := fmt.Sprintf("v2:agg:%s.%s", family, testHash16(issue))
	items := []any{
		map[string]any{"comment_id": "4-10", "marker": prefix + ".1.1"},
		map[string]any{"comment_id": "4-12", "marker": prefix + ".1.2"},
		map[string]any{"comment_id": "4-17", "marker": prefix + ".1.3"},
	}
	effects := r.answer(count, "ok", map[string]any{"items": items, "own": 3, "total": 3}, nil)
	deletion := requireOneCommand(t, effects, "youtrack.delete_comments")
	if target := r.record(family + ":" + issue).Data["append_to"]; target != nil {
		t.Fatalf("append target became visible before the trim succeeded: %#v", target)
	}
	effects = r.answer(deletion, "ok", map[string]any{"deleted": []any{"4-10", "4-12"}, "already_absent": []any{}}, nil)
	appendCommand := requireOneCommand(t, effects, "youtrack.append_comment")
	target, ok := r.record(family + ":" + issue).Data["append_to"].(map[string]any)
	if !ok || target["comment_id"] != "4-17" {
		t.Fatalf("successful trim append target = %#v", r.record(family + ":" + issue).Data["append_to"])
	}
	return appendCommand
}

func TestAGG9_LifetimeAndLimits(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Full", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-full-")
		r.add(r.item("yt_slices", issue, "slice:blocker", "blocker"))
		r.advance(10 * time.Second)
		requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		for n := 0; n < 200; n++ {
			r.add(r.item("yt_slices", issue, fmt.Sprintf("slice:%03d", n), fmt.Sprintf("item-%03d", n)))
		}
		effects := r.add(r.item("yt_slices", issue, "slice:201", "too-many"))
		if len(effects.results) != 1 || effects.results[0].Error == nil || effects.results[0].Error.Class != "limit" || effects.results[0].Error.Code != "aggregate_full" {
			t.Fatalf("201st item reply: %#v", effects.results)
		}
		if got := len(openItems(r.record("yt_slices:" + issue))); got != 200 {
			t.Fatalf("open items after full rejection = %d, want 200", got)
		}
		if !strings.Contains(r.logs.String(), "aggregate_full") || !strings.Contains(r.logs.String(), "process transition") {
			t.Fatal("full decision note was not logged")
		}
	})

	t.Run("Idle end and bounded answer history", func(t *testing.T) {
		r := suite.rig(t, func(settings map[string]any) {
			setTestFamily(settings, "accepted_idle", "yt_slices", map[string]any{"reply": "accepted"})
		})
		issue := r.unique("ITI-idle-")
		r.add(r.item("accepted_idle", issue, "accepted:1", "one"))
		r.mutateRecord("accepted_idle:"+issue, func(record *effectrt.Record) {
			history := make([]any, 256)
			for n := range history {
				history[n] = map[string]any{"item_key": fmt.Sprintf("old-%d", n), "status": "ok", "output": map[string]any{"queued": true}, "error": nil}
			}
			record.Data["history"] = history
		})
		r.add(r.item("accepted_idle", issue, "accepted:new", "new"))
		history := r.record("accepted_idle:" + issue).Data["history"].([]any)
		if len(history) != 256 || history[0].(map[string]any)["item_key"] != "old-1" || history[255].(map[string]any)["item_key"] != "accepted:new" {
			t.Fatalf("answer history is not bounded FIFO: first %#v last %#v length %d", history[0], history[255], len(history))
		}
		r.advance(10 * time.Second)
		command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		r.answer(command, "ok", map[string]any{"comment_id": "4-1"}, nil)
		r.fire("idle")
		if status := r.record("accepted_idle:" + issue).Status; status != "completed" || !strings.Contains(r.logs.String(), "idle_end") {
			t.Fatalf("idle end status/log = %s, %s", status, r.logs.String())
		}
	})

	t.Run("Append target prevents idle end and closes with ticket", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-append-life-")
		appendCommand := reachAppendTarget(t, r, "yt_repeat", issue)
		r.answer(appendCommand, "ok", map[string]any{"comment_id": "4-17"}, nil)
		r.fire("idle")
		if status := r.record("yt_repeat:" + issue).Status; status != "running" {
			t.Fatalf("append-target aggregator idle-ended: %s", status)
		}
		r.deliver("aegis.ticket.closed", "ticket-closed:"+issue, map[string]any{"ticket": issue})
		record := r.record("yt_repeat:" + issue)
		if record.Status != "completed" || record.Data["append_to"] != nil || !strings.Contains(r.logs.String(), "ticket_closed") {
			t.Fatalf("ticket close did not drop append target and end: status %s data %#v", record.Status, record.Data)
		}
	})

	t.Run("Append holder lives open with the 144 h idle backstop", func(t *testing.T) {
		// AGG-9 and AGG-11 as amended by the owner's answer E-34 (F-534
		// option (a), amendment P-42): the aggregator has lifetime open with
		// idle_timeout 144h (EFR-21 for a keyed module), no 24 h lifetime and
		// no 1000-transition bound; a holder of append_to survives a day and
		// ends by the sys:idle backstop only after 6 quiet days.
		r := suite.rig(t)
		if def := r.def; !def.Lifetime.Open || def.Lifetime.IdleTimeout == nil || *def.Lifetime.IdleTimeout != 144*time.Hour {
			t.Fatalf("aggregate lifetime: %+v", def.Lifetime)
		}
		issue := r.unique("ITI-open-life-")
		appendCommand := reachAppendTarget(t, r, "yt_repeat", issue)
		r.answer(appendCommand, "ok", map[string]any{"comment_id": "4-17"}, nil)
		if r.timerArmed("sys:lifetime") {
			t.Fatal("an open-lifetime aggregator armed sys:lifetime")
		}
		if !r.timerArmed("sys:idle") {
			t.Fatal("the sys:idle backstop is not armed")
		}
		r.advance(25 * time.Hour)
		r.mutateRecord("yt_repeat:"+issue, func(record *effectrt.Record) { record.Transitions = 1001 })
		r.add(r.item("yt_repeat", issue, "repeat:2", "two"))
		if status := r.record("yt_repeat:" + issue).Status; status != "running" {
			t.Fatalf("append holder ended after a day and 1001 transitions: %s", status)
		}
		var idleDue time.Time
		for id, timer := range r.timers {
			if timer.Name == "sys:idle" && !r.ignored[id] && timer.Due.After(idleDue) {
				idleDue = timer.Due
			}
		}
		if want := r.now.Add(144 * time.Hour); !idleDue.Equal(want) {
			t.Fatalf("sys:idle due %s, want the last item plus 144 h %s", idleDue, want)
		}
		r.fire("sys:idle")
		if status := r.record("yt_repeat:" + issue).Status; status != "expired" {
			t.Fatalf("after 6 quiet days the holder status is %s, want expired", status)
		}
	})
}

func TestAGG10_ErrorCodes(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Item for an unknown family", func(t *testing.T) {
		r := suite.rig(t)
		effects := r.add(r.item("yt_misc", "ITI-42", "misc:1", "one"))
		if len(effects.results) != 1 || effects.results[0].Status != "failed" || effects.results[0].Error == nil || effects.results[0].Error.Class != "precondition" || effects.results[0].Error.Code != "unknown_family" {
			t.Fatalf("unknown family reply: %#v", effects.results)
		}
		if effects.results[0].Error.Class == "uncertain" {
			t.Fatal("aggregator returned forbidden uncertain class")
		}
		requireNoCommands(t, effects)
	})

	t.Run("Other argument failures use bad_args", func(t *testing.T) {
		r := suite.rig(t)
		args := r.item("yt_slices", "ITI-42", "slice:1", "one")
		args["payload"] = strings.Repeat("x", 16385)
		effects := r.add(args)
		if len(effects.results) != 1 || effects.results[0].Error == nil || effects.results[0].Error.Class != "invalid" || effects.results[0].Error.Code != "bad_args" || effects.results[0].Error.Class == "uncertain" {
			t.Fatalf("bad_args reply: %#v", effects.results)
		}
	})
}

func TestAGG11_DurableAppendProperty(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Append survives a restart", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-restart-")
		r.add(r.item("yt_repeat", issue, "repeat:1", "one"))
		r.mutateRecord("yt_repeat:"+issue, func(record *effectrt.Record) {
			record.Data["append_to"] = map[string]any{"comment_id": "4-17", "set_at": r.now.Format(time.RFC3339Nano)}
		})
		r.newEngine()
		r.add(r.item("yt_repeat", issue, "repeat:2", "two"))
		r.advance(30 * time.Second)
		effects := r.fire("flush")
		appendCommand := requireOneCommand(t, effects, "youtrack.append_comment")
		if appendCommand.Args["comment_id"] != "4-17" || !strings.HasPrefix(appendCommand.Args["part"].(string), "v2:agg:yt_repeat.") {
			t.Fatalf("restart append command: %#v", appendCommand.Args)
		}
		if len(effects.commands) != 1 {
			t.Fatalf("restart caused a count or new comment: %#v", effects.commands)
		}
	})

	t.Run("Target comment deleted by a human", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-deleted-")
		r.add(r.item("yt_repeat", issue, "repeat:9", "batch-nine"))
		r.mutateRecord("yt_repeat:"+issue, func(record *effectrt.Record) {
			record.Data["next_batch"] = 9
			record.Data["append_to"] = map[string]any{"comment_id": "4-17", "set_at": r.now.Format(time.RFC3339Nano)}
		})
		r.advance(30 * time.Second)
		appendCommand := requireOneCommand(t, r.fire("flush"), "youtrack.append_comment")
		effects := r.answer(appendCommand, "failed", nil, &effectrt.Error{Class: "precondition", Code: "issue_not_found"})
		comment := requireOneCommand(t, effects, "youtrack.comment")
		if comment.Args["marker"] != appendCommand.Args["part"] || comment.Args["text"] != appendCommand.Args["text"] {
			t.Fatalf("fallback changed batch identity or text: append %#v comment %#v", appendCommand.Args, comment.Args)
		}
		if target := r.record("yt_repeat:" + issue).Data["append_to"]; target != nil {
			t.Fatalf("lost append target was not cleared: %#v", target)
		}
		effects = r.answer(comment, "ok", map[string]any{"comment_id": "4-18"}, nil)
		if len(effects.results) != 1 || effects.results[0].Output["appended"] != false {
			t.Fatalf("fallback new-comment reply: %#v", effects.results)
		}
	})
	t.Run("Ticket close reaches every configured append family", func(t *testing.T) {
		r := suite.rig(t, func(settings map[string]any) {
			setTestFamily(settings, "yt_notes", "yt_repeat", nil)
		})
		issue := r.unique("ITI-close-families-")
		first := reachAppendTarget(t, r, "yt_repeat", issue)
		r.answer(first, "ok", map[string]any{"comment_id": "4-17"}, nil)
		second := reachAppendTarget(t, r, "yt_notes", issue)
		r.answer(second, "ok", map[string]any{"comment_id": "4-17"}, nil)
		r.add(r.item("yt_slices", issue, "slice:open", "open"))
		r.deliver("aegis.ticket.closed", "ticket-closed:"+issue, map[string]any{"ticket": issue})
		for _, family := range []string{"yt_repeat", "yt_notes"} {
			record := r.record(family + ":" + issue)
			if record.Status != "completed" || record.Data["append_to"] != nil {
				t.Fatalf("%s did not close its append holder: status %s data %#v", family, record.Status, record.Data)
			}
		}
		if record := r.record("yt_slices:" + issue); record.Status != "running" {
			t.Fatalf("non-append family received ticket close: %#v", record)
		}
		if got := strings.Count(r.logs.String(), `"reason":"ticket_closed"`); got != 2 {
			t.Fatalf("ticket_closed transitions = %d, want two; logs=%s", got, r.logs.String())
		}
	})
}

func TestAGG12_CountAndTrim(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Third repeat comment turns into append", func(t *testing.T) {
		r := suite.rig(t)
		issue := "ITI-42"
		r.add(r.item("yt_repeat", issue, "repeat:next", "next"))
		r.advance(30 * time.Second)
		count := requireOneCommand(t, r.fire("flush"), "youtrack.count_comments")
		prefix := "v2:agg:yt_repeat.1ca81933cda9a97b"
		items := []any{
			map[string]any{"comment_id": "4-10", "marker": prefix + ".1.1"},
			map[string]any{"comment_id": "4-12", "marker": prefix + ".1.2"},
			map[string]any{"comment_id": "4-17", "marker": prefix + ".1.3"},
		}
		effects := r.answer(count, "ok", map[string]any{"items": items, "own": 3, "total": 3}, nil)
		deletion := requireOneCommand(t, effects, "youtrack.delete_comments")
		ids, ok := deletion.Args["comment_ids"].([]any)
		if !ok || len(ids) != 2 || ids[0] != "4-10" || ids[1] != "4-12" {
			t.Fatalf("delete comment_ids = %#v", deletion.Args["comment_ids"])
		}
		if target := r.record("yt_repeat:" + issue).Data["append_to"]; target != nil {
			t.Fatalf("append target was set before trim completion: %#v", target)
		}
		marker := r.record("yt_repeat:" + issue).Data["inflight"].(map[string]any)["marker"]
		effects = r.answer(deletion, "ok", map[string]any{"deleted": []any{"4-10", "4-12"}, "already_absent": []any{}}, nil)
		if target := r.record("yt_repeat:" + issue).Data["append_to"].(map[string]any); target["comment_id"] != "4-17" {
			t.Fatalf("append target = %#v", target)
		}
		appendCommand := requireOneCommand(t, effects, "youtrack.append_comment")
		if appendCommand.Args["comment_id"] != "4-17" || appendCommand.Args["part"] != marker {
			t.Fatalf("trim append = %#v, marker = %v", appendCommand.Args, marker)
		}
	})

	t.Run("New comment below the trim limit counts again", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-count-again-")
		r.add(r.item("yt_repeat", issue, "repeat:1", "one"))
		r.advance(30 * time.Second)
		count := requireOneCommand(t, r.fire("flush"), "youtrack.count_comments")
		prefix := fmt.Sprintf("v2:agg:yt_repeat.%s", testHash16(issue))
		items := []any{map[string]any{"comment_id": "4-10", "marker": prefix + ".1.1"}}
		comment := requireOneCommand(t, r.answer(count, "ok", map[string]any{"items": items, "own": 1}, nil), "youtrack.comment")
		r.answer(comment, "ok", map[string]any{"comment_id": "4-20"}, nil)
		if target := r.record("yt_repeat:" + issue).Data["append_to"]; target != nil {
			t.Fatalf("new comment became an append target without a trim: %#v", target)
		}
		r.add(r.item("yt_repeat", issue, "repeat:2", "two"))
		r.advance(30 * time.Second)
		requireOneCommand(t, r.fire("flush"), "youtrack.count_comments")
	})

	t.Run("Foreign comments are never deleted", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-foreign-")
		r.add(r.item("yt_repeat", issue, "repeat:1", "one"))
		r.advance(30 * time.Second)
		count := requireOneCommand(t, r.fire("flush"), "youtrack.count_comments")
		prefix := fmt.Sprintf("v2:agg:yt_repeat.%s", testHash16(issue))
		items := []any{
			map[string]any{"comment_id": "own-1", "marker": prefix + ".1.1"},
			map[string]any{"comment_id": "human-1", "marker": "v2:other:x"},
			map[string]any{"comment_id": "human-2", "marker": "v2:other:y"},
			map[string]any{"comment_id": "human-3", "marker": "v2:other:z"},
			map[string]any{"comment_id": "human-4", "marker": "v2:other:w"},
			map[string]any{"comment_id": "human-5", "marker": "v2:other:v"},
		}
		effects := r.answer(count, "ok", map[string]any{"items": items, "own": 1, "total": 6}, nil)
		requireOneCommand(t, effects, "youtrack.comment")
		for _, command := range effects.commands {
			if command.Op == "delete_comments" {
				t.Fatalf("foreign comment deletion was emitted: %#v", command.Args)
			}
		}
		if own := r.record("yt_repeat:" + issue).Data["own"]; fmt.Sprint(own) != "1" {
			t.Fatalf("recorded own count = %v", own)
		}
	})

	t.Run("Failed count falls back and is retried", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-count-retry-")
		r.add(r.item("yt_repeat", issue, "repeat:1", "one"))
		r.advance(30 * time.Second)
		count := requireOneCommand(t, r.fire("flush"), "youtrack.count_comments")
		effects := r.answer(count, "failed", nil, &effectrt.Error{Class: "transient", Code: "read_failed"})
		comment := requireOneCommand(t, effects, "youtrack.comment")
		r.answer(comment, "ok", map[string]any{"comment_id": "4-20"}, nil)
		r.add(r.item("yt_repeat", issue, "repeat:2", "two"))
		r.advance(30 * time.Second)
		effects = r.fire("flush")
		requireOneCommand(t, effects, "youtrack.count_comments")
	})
}
