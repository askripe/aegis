package aggregate

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// testHash16 is the test oracle for the CEL hex16 of an aggregation key: the
// first sixteen lowercase hexadecimal characters of its SHA-256 digest.
func testHash16(aggregationKey string) string {
	sum := sha256.Sum256([]byte(aggregationKey))
	return hex.EncodeToString(sum[:])[:16]
}

func TestTestHash16MatchesKnownMarker(t *testing.T) {
	if got := testHash16("ITI-42"); got != "1ca81933cda9a97b" {
		t.Fatalf("testHash16(ITI-42) = %q, want 1ca81933cda9a97b", got)
	}
}

func encodedSize(t *testing.T, value any) int {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return len(encoded)
}

func seedItems(r *aggregateRig, prefix string, count int, sinkArgs any) []any {
	items := make([]any, 0, count)
	for n := 0; n < count; n++ {
		items = append(items, map[string]any{
			"ord": 1000 + n, "item_key": fmt.Sprintf("%s:%03d", prefix, n), "payload": map[string]any{"text": strings.Repeat("s", 8000)},
			"sink_args": sinkArgs, "cmd_id": "", "depth": 2,
			"added_at": r.now.Format(time.RFC3339Nano), "deadline_at": nil, "reply": "delivered",
		})
	}
	return items
}

// F-813 / E-54 (P-90): the 512 KiB bound counts the open and the in-flight
// items together, for a coalesce join and for an ordinary open item.
func TestAGG9_CombinedOpenAndInflightByteBudget(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("coalesce join counts the open items too", func(t *testing.T) {
		r := suite.rig(t)
		key := r.unique("panel-combined-")
		full := "render_coalesce:" + key
		r.add(renderItem("render_coalesce", key, "render:blocker", map[string]any{"a": "1"}))
		r.advance(10 * time.Second)
		requireOneCommand(t, r.fire("flush"), "grafana.render_panel")
		sinkArgs := r.record(full).Data["inflight"].(map[string]any)["sink_args"]
		r.mutateRecord(full, func(record *effectrt.Record) {
			record.Data["open"] = seedItems(r, "render:open", 37, sinkArgs)
		})
		accepted := 0
		var overflow aggregateEffects
		for n := 0; n < 200; n++ {
			args := renderItem("render_coalesce", key, fmt.Sprintf("render:join:%03d", n), map[string]any{"a": "1"})
			args["payload"] = map[string]any{"text": strings.Repeat("x", 8000)}
			effects := r.add(args)
			if len(effects.results) != 0 {
				overflow = effects
				break
			}
			accepted++
		}
		requireAggregateFull(t, overflow)
		record := r.record(full)
		open, inflight := openItems(record), inFlightItems(record)
		if record.Status != "running" || record.Class == "transition_error" || len(open) != 37 || len(inflight) != accepted+1 {
			t.Fatalf("combined rejection damaged the record: status %s class %s open %d inflight %d accepted %d", record.Status, record.Class, len(open), len(inflight), accepted)
		}
		if together := encodedSize(t, append(append([]any{}, open...), inflight...)); together > 512<<10 {
			t.Fatalf("open and in-flight items together are %d bytes, above 512 KiB", together)
		}
		if accepted == 0 || accepted >= 40 {
			t.Fatalf("coalesce joins accepted %d, want a positive count below 40 (an in-flight-only bound admits about 63)", accepted)
		}
	})

	t.Run("open item counts the in-flight items too", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-combined-")
		full := "yt_slices:" + issue
		r.add(r.item("yt_slices", issue, "slice:blocker", "blocker"))
		r.advance(10 * time.Second)
		requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		r.mutateRecord(full, func(record *effectrt.Record) {
			batch := record.Data["inflight"].(map[string]any)
			items := batch["items"].([]any)
			batch["items"] = append(items, seedItems(r, "slice:inflight", 37, items[0].(map[string]any)["sink_args"])...)
		})
		accepted := 0
		var overflow aggregateEffects
		for n := 0; n < 200; n++ {
			effects := r.add(r.item("yt_slices", issue, fmt.Sprintf("slice:open:%03d", n), strings.Repeat("x", 8000)))
			if len(effects.results) != 0 {
				overflow = effects
				break
			}
			accepted++
		}
		requireAggregateFull(t, overflow)
		record := r.record(full)
		open, inflight := openItems(record), inFlightItems(record)
		if record.Status != "running" || len(open) != accepted || len(inflight) != 38 {
			t.Fatalf("combined rejection damaged the record: status %s open %d inflight %d accepted %d", record.Status, len(open), len(inflight), accepted)
		}
		if together := encodedSize(t, append(append([]any{}, open...), inflight...)); together > 512<<10 {
			t.Fatalf("open and in-flight items together are %d bytes, above 512 KiB", together)
		}
		if accepted == 0 || accepted >= 40 {
			t.Fatalf("open items accepted %d, want a positive count below 40 (an open-only bound admits about 63)", accepted)
		}
	})
}

// F-1003 AGG-2 part / E-53 (P-86): the item payload limit is 16 KiB.
func TestAGG2_PayloadLimitIs16KiB(t *testing.T) {
	suite := newAggregateSuite(t)
	payloadOfSize := func(t *testing.T, size int) map[string]any {
		t.Helper()
		payload := map[string]any{"text": "t", "extra": ""}
		payload["extra"] = strings.Repeat("x", size-encodedSize(t, payload))
		if got := encodedSize(t, payload); got != size {
			t.Fatalf("payload fixture encodes to %d bytes, want %d", got, size)
		}
		return payload
	}
	t.Run("payload of exactly 16 KiB is accepted", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-payload-16k-")
		args := r.item("yt_slices", issue, "slice:16k", "")
		args["payload"] = payloadOfSize(t, 16384)
		effects := r.add(args)
		if len(effects.results) != 0 {
			t.Fatalf("16 KiB payload was answered at once: %#v", effects.results)
		}
		if got := len(openItems(r.record("yt_slices:" + issue))); got != 1 {
			t.Fatalf("16 KiB payload not held as an open item: %d open", got)
		}
	})
	t.Run("payload one byte above 16 KiB is bad_args", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-payload-over-")
		args := r.item("yt_slices", issue, "slice:over", "")
		args["payload"] = payloadOfSize(t, 16385)
		effects := r.add(args)
		if len(effects.results) != 1 || effects.results[0].Status != "failed" || effects.results[0].Error == nil ||
			effects.results[0].Error.Class != "invalid" || effects.results[0].Error.Code != "bad_args" {
			t.Fatalf("payload above 16 KiB reply: %#v", effects.results)
		}
	})
	t.Run("a 12 KiB comment slice is posted", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-payload-12k-")
		text := strings.Repeat("y", 12000)
		args := r.item("yt_slices", issue, "slice:12k", text)
		args["payload"] = map[string]any{"text": text, "marker": "aegis-enrichment-12k"}
		if effects := r.add(args); len(effects.results) != 0 {
			t.Fatalf("12 KiB slice was refused: %#v", effects.results)
		}
		r.advance(10 * time.Second)
		comment := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		if posted, _ := comment.Args["text"].(string); !strings.Contains(posted, text) {
			t.Fatalf("12 KiB slice text is not in the comment (%d bytes)", len(posted))
		}
	})
}

// F-955: the cases only the deleted Go copy asserted, now on the engine.
func TestAGG2_KeyLengthsOnTheEngine(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t)
	requireBadArgs := func(t *testing.T, effects aggregateEffects) {
		t.Helper()
		if len(effects.results) != 1 || effects.results[0].Error == nil || effects.results[0].Error.Class != "invalid" || effects.results[0].Error.Code != "bad_args" {
			t.Fatalf("reply = %#v error %#v, want invalid/bad_args", effects.results, effects.results[0].Error)
		}
	}
	requireArgsSchema := func(t *testing.T, effects aggregateEffects) {
		t.Helper()
		if len(effects.results) != 1 || effects.results[0].Status != "failed" || effects.results[0].Error == nil ||
			effects.results[0].Error.Class != "invalid" || effects.results[0].Error.Code != "args_schema" {
			t.Fatalf("reply = %#v, want one failed invalid/args_schema answer", effects.results)
		}
		requireNoCommands(t, effects)
	}
	t.Run("item_key of 129 bytes", func(t *testing.T) {
		requireBadArgs(t, r.add(r.item("yt_slices", "ITI-42", strings.Repeat("i", 129), "x")))
	})
	t.Run("aggregation key of 120 characters", func(t *testing.T) {
		// The whole key is 130 characters, above the EFR-27 limit: the runtime
		// refuses it before the aggregate transition runs, so no instance
		// exists. F-1036 (answer (a) of blocker F-1035, D-235, owner E-67,
		// P-131): the code is pinned to args_schema, the runtime's answer for a
		// key failing the EFR-27 pattern.
		requireArgsSchema(t, r.add(r.item("yt_slices", strings.Repeat("k", 120), "slice:1", "x")))
	})
	t.Run("aggregation key of a wrong syntax", func(t *testing.T) {
		requireArgsSchema(t, r.add(r.item("yt_slices", "ITI 42", "slice:1", "x")))
	})
	t.Run("item_key of 128 bytes is accepted", func(t *testing.T) {
		if effects := r.add(r.item("yt_slices", "ITI-43", strings.Repeat("i", 128), "x")); len(effects.results) != 0 {
			t.Fatalf("128-byte item_key refused: %#v", effects.results)
		}
	})
}

// F-869 / F-870: an append family with keep == max_own_comments reaches the
// append target without a delete_comments call carrying no ids.
func TestAGG12_KeepEqualsMaxOwnCommentsAppendsWithoutTrim(t *testing.T) {
	suite := newAggregateSuite(t)
	withAppend := func(maxOwn, keep int) func(map[string]any) {
		return func(settings map[string]any) {
			setTestFamily(settings, "yt_repeat", "yt_repeat", map[string]any{"append": map[string]any{"max_own_comments": maxOwn, "keep": keep}})
		}
	}
	ownComments := func(issue string, n int) []any {
		prefix := "v2:agg:yt_repeat." + testHash16(issue)
		items := make([]any, 0, n)
		for i := 1; i <= n; i++ {
			items = append(items, map[string]any{"comment_id": fmt.Sprintf("4-%d", i), "marker": fmt.Sprintf("%s.1.%d", prefix, i)})
		}
		return items
	}
	for _, limit := range []int{1, 20} {
		t.Run(fmt.Sprintf("%d of %d own comments appends directly", limit, limit), func(t *testing.T) {
			r := suite.rig(t, withAppend(limit, limit))
			issue := r.unique(fmt.Sprintf("ITI-keep-%d-", limit))
			key := "yt_repeat:" + issue
			r.add(r.item("yt_repeat", issue, "repeat:next", "next"))
			r.advance(30 * time.Second)
			count := requireOneCommand(t, r.fire("flush"), "youtrack.count_comments")
			marker := r.record(key).Data["inflight"].(map[string]any)["marker"]
			effects := r.answer(count, "ok", map[string]any{"items": ownComments(issue, limit), "own": limit, "total": limit}, nil)
			for _, command := range effects.commands {
				if command.Op == "delete_comments" {
					t.Fatalf("delete_comments was published at count == keep: %#v", command.Args)
				}
			}
			appendCommand := requireOneCommand(t, effects, "youtrack.append_comment")
			newest := fmt.Sprintf("4-%d", limit)
			if appendCommand.Args["comment_id"] != newest || appendCommand.Args["part"] != marker {
				t.Fatalf("append = %#v, want comment %s part %v", appendCommand.Args, newest, marker)
			}
			target, ok := r.record(key).Data["append_to"].(map[string]any)
			if !ok || target["comment_id"] != newest {
				t.Fatalf("append_to before the append result = %#v", r.record(key).Data["append_to"])
			}
			effects = r.answer(appendCommand, "ok", map[string]any{"comment_id": newest}, nil)
			if len(effects.results) != 1 || effects.results[0].Status != "ok" || effects.results[0].Output["appended"] != true {
				t.Fatalf("caller answer after direct append: %#v", effects.results)
			}
		})
	}
	t.Run("keep plus one own comments still trims", func(t *testing.T) {
		r := suite.rig(t, withAppend(1, 1))
		issue := r.unique("ITI-keep-plus-one-")
		r.add(r.item("yt_repeat", issue, "repeat:next", "next"))
		r.advance(30 * time.Second)
		count := requireOneCommand(t, r.fire("flush"), "youtrack.count_comments")
		effects := r.answer(count, "ok", map[string]any{"items": ownComments(issue, 2), "own": 2, "total": 2}, nil)
		deletion := requireOneCommand(t, effects, "youtrack.delete_comments")
		ids, _ := deletion.Args["comment_ids"].([]any)
		if len(ids) != 1 || ids[0] != "4-1" {
			t.Fatalf("delete comment_ids = %#v, want [4-1]", deletion.Args["comment_ids"])
		}
		if target := r.record("yt_repeat:" + issue).Data["append_to"]; target != nil {
			t.Fatalf("append target set before the trim result: %#v", target)
		}
	})
}

// F-939: cancelling the in-flight owner promotes its waiter and stores no
// plain copy in the in-flight items.
func TestAGG2_CancellingInflightOwnerPromotesWaiter(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t)
	issue := r.unique("ITI-cancel-inflight-")
	key := "yt_slices:" + issue
	args := r.item("yt_slices", issue, "slice:shared", "once")
	r.add(args)
	r.add(args)
	r.advance(10 * time.Second)
	requireOneCommand(t, r.fire("flush"), "youtrack.comment")
	before := r.record(key)
	waiters, _ := before.Data["waiters"].([]any)
	items := inFlightItems(before)
	if len(waiters) != 1 || len(items) != 1 {
		t.Fatalf("GIVEN waiters %d in-flight items %d, want one each", len(waiters), len(items))
	}
	promoted := waiters[0].(map[string]any)["cmd_id"].(string)
	owner := items[0].(map[string]any)["cmd_id"].(string)
	r.deliver("aegis.sig.aggregate", "cancel:"+owner, map[string]any{"op": "cancel", "pid": before.PID, "cmd_id": owner})
	after := r.record(key)
	if after.Class == "transition_error" || after.Status != "running" {
		t.Fatalf("cancellation broke the aggregator: status %s class %s", after.Status, after.Class)
	}
	if left, _ := after.Data["waiters"].([]any); len(left) != 0 {
		t.Fatalf("waiters after promotion = %#v", left)
	}
	inflight := inFlightItems(after)
	requireNoPlainItems(t, inflight)
	if len(inflight) != 1 || inflight[0].(map[string]any)["cmd_id"] != promoted {
		t.Fatalf("in-flight item after cancellation = %#v, want cmd_id %s", inflight, promoted)
	}
}
