package aggregate

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func TestAGG5_IdentityOfMergedSend(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Flush re-armed after a slot timeout", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-rearm-")
		for n := 0; n < 3; n++ {
			r.add(r.item("yt_slices", issue, fmt.Sprintf("slice:3:%d", n), fmt.Sprintf("three-%d", n)))
		}
		r.mutateRecord("yt_slices:"+issue, func(record *effectrt.Record) { record.Data["next_batch"] = 3 })
		r.advance(10 * time.Second)
		first := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		marker := first.Args["marker"]
		text := first.Args["text"]
		if want := "v2:agg:yt_slices." + testHash16(issue) + "." + r.inc("yt_slices:"+issue) + ".3"; marker != want {
			t.Fatalf("batch marker = %v", marker)
		}
		timeoutEffects := r.fire("slot:flush")
		second := requireOneCommand(t, timeoutEffects, "youtrack.comment")
		if second.CmdID == first.CmdID || second.Args["marker"] != marker || second.Args["text"] != text {
			t.Fatalf("re-arm changed identity or frozen text: first %#v second %#v", first, second)
		}
		effects := r.answer(second, "ok", map[string]any{"comment_id": "4-3", "reused": true}, nil)
		if len(effects.results) != 3 {
			t.Fatalf("got %d replies, want three", len(effects.results))
		}
		for _, result := range effects.results {
			if result.Status != "ok" || result.Output["reused"] != true || fmt.Sprint(result.Output["batch"]) != "3" {
				t.Fatalf("reused batch reply: %#v", result)
			}
		}
	})

	t.Run("New incarnation does not reuse batch identity", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-inc-")
		r.add(r.item("yt_slices", issue, "slice:old", "old"))
		r.advance(10 * time.Second)
		command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		r.answer(command, "ok", map[string]any{"comment_id": "4-1"}, nil)
		r.fire("idle")
		if status := r.record("yt_slices:" + issue).Status; status != "completed" {
			t.Fatalf("idle record status = %s", status)
		}
		r.add(r.item("yt_slices", issue, "slice:new", "new"))
		r.advance(10 * time.Second)
		next := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		starts := r.incarnations("yt_slices:" + issue)
		if len(starts) != 2 || starts[1] <= starts[0] {
			t.Fatalf("incarnation reservations = %v, want two increasing revisions", starts)
		}
		newInc := r.inc("yt_slices:" + issue)
		oldMarker := "v2:agg:yt_slices." + testHash16(issue) + "." + fmt.Sprint(starts[0]) + ".1"
		if command.Args["marker"] != oldMarker {
			t.Fatalf("old incarnation marker = %v, want %s", command.Args["marker"], oldMarker)
		}
		if next.Args["marker"] == command.Args["marker"] || next.Args["marker"] != "v2:agg:yt_slices."+testHash16(issue)+"."+newInc+".1" {
			t.Fatalf("new incarnation marker = %v, old = %v", next.Args["marker"], command.Args["marker"])
		}
	})
}

func TestAGG6_ItemsBelongToOneBatch(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Overflow", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-overflow-")
		r.add(r.item("yt_slices", issue, "slice:blocker", "blocker"))
		r.advance(10 * time.Second)
		blocker := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		for n := 0; n < 30; n++ {
			r.add(r.item("yt_slices", issue, fmt.Sprintf("slice:%02d", n), fmt.Sprintf("overflow-%02d", n)))
		}
		if got := len(openItems(r.record("yt_slices:" + issue))); got != 30 {
			t.Fatalf("GIVEN open items = %d, want 30", got)
		}
		effects := r.answer(blocker, "ok", map[string]any{"comment_id": "4-0"}, nil)
		twenty := requireOneCommand(t, effects, "youtrack.comment")
		record := r.record("yt_slices:" + issue)
		if len(inFlightItems(record)) != 20 || len(openItems(record)) != 10 {
			t.Fatalf("partition is %d frozen/%d open, want 20/10", len(inFlightItems(record)), len(openItems(record)))
		}
		frozenText := resultText(inFlightItems(record))
		openText := resultText(openItems(record))
		for n := 0; n < 30; n++ {
			needle := fmt.Sprintf("overflow-%02d", n)
			if n < 20 && (!strings.Contains(frozenText, needle) || strings.Contains(openText, needle)) {
				t.Fatalf("item %d is not exactly in frozen batch: frozen %q open %q", n, frozenText, openText)
			}
			if n >= 20 && (!strings.Contains(openText, needle) || strings.Contains(frozenText, needle)) {
				t.Fatalf("item %d is not exactly in open batch: frozen %q open %q", n, frozenText, openText)
			}
		}
		effects = r.answer(twenty, "ok", map[string]any{"comment_id": "4-1"}, nil)
		ten := requireOneCommand(t, effects, "youtrack.comment")
		if strings.Contains(ten.Args["text"].(string), "overflow-00") || !strings.Contains(ten.Args["text"].(string), "overflow-29") {
			t.Fatalf("later batch moved or repeated an item: %q", ten.Args["text"])
		}
	})

	t.Run("Single item too large", func(t *testing.T) {
		r := suite.rig(t, func(settings map[string]any) {
			setTestFamily(settings, "small_text", "yt_slices", map[string]any{"max_bytes": 512})
		})
		issue := r.unique("ITI-large-")
		effects := r.add(r.item("small_text", issue, "large:1", strings.Repeat("x", 400)))
		if len(effects.results) != 1 || effects.results[0].Error == nil || effects.results[0].Error.Class != "limit" || effects.results[0].Error.Code != "item_too_large" {
			t.Fatalf("oversized item reply: %#v", effects.results)
		}
		requireNoCommands(t, effects)
	})

	t.Run("Byte overflow stays open", func(t *testing.T) {
		r := suite.rig(t, func(settings map[string]any) {
			setTestFamily(settings, "byte_bound", "yt_slices", map[string]any{"max_bytes": 1024})
		})
		issue := r.unique("ITI-bytes-")
		for n := 0; n < 3; n++ {
			r.add(r.item("byte_bound", issue, fmt.Sprintf("bytes:%d", n), fmt.Sprintf("%d%s", n, strings.Repeat("x", 299))))
		}
		record := r.record("byte_bound:" + issue)
		if len(inFlightItems(record)) != 2 || len(openItems(record)) != 1 {
			t.Fatalf("byte partition = %d frozen/%d open, want 2/1", len(inFlightItems(record)), len(openItems(record)))
		}
	})
}

func TestAGG7_OutcomePerItem(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Batch never confirmed", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-unconfirmed-")
		for n := 0; n < 3; n++ {
			r.add(r.item("yt_slices", issue, fmt.Sprintf("slice:4:%d", n), fmt.Sprintf("old-%d", n)))
		}
		r.mutateRecord("yt_slices:"+issue, func(record *effectrt.Record) { record.Data["next_batch"] = 4 })
		r.advance(10 * time.Second)
		requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		r.add(r.item("yt_slices", issue, "slice:5", "new-five"))
		rearmEffects := r.fire("slot:flush")
		firstRearm := requireOneCommand(t, rearmEffects, "youtrack.comment")
		secondRearm := requireOneCommand(t, r.fire("slot:flush"), "youtrack.comment")
		if firstRearm.Args["marker"] != secondRearm.Args["marker"] {
			t.Fatal("re-arms changed the batch marker")
		}
		effects := r.fire("slot:flush")
		if len(effects.results) != 3 {
			t.Fatalf("last timeout produced %d replies, want three", len(effects.results))
		}
		for _, result := range effects.results {
			if result.Status != "failed" || result.Error == nil || result.Error.Class != "expired" || result.Error.Code != "unconfirmed" {
				t.Fatalf("unconfirmed reply: %#v", result)
			}
		}
		fifth := requireOneCommand(t, effects, "youtrack.comment")
		if fifth.Args["marker"] != "v2:agg:yt_slices."+testHash16(issue)+"."+r.inc("yt_slices:"+issue)+".5" || strings.Contains(fifth.Args["text"].(string), "old-") || !strings.Contains(fifth.Args["text"].(string), "new-five") {
			t.Fatalf("batch 5 contains an old item or wrong marker: %q %v", fifth.Args["text"], fifth.Args["marker"])
		}
	})

	t.Run("Accepted reply is immediate", func(t *testing.T) {
		r := suite.rig(t, func(settings map[string]any) {
			setTestFamily(settings, "accepted_test", "yt_slices", map[string]any{"reply": "accepted"})
		})
		issue := r.unique("ITI-accepted-")
		effects := r.add(r.item("accepted_test", issue, "accepted:1", "one"))
		if len(effects.results) != 1 || effects.results[0].Status != "ok" || effects.results[0].Output["outcome"] != "complete" || effects.results[0].Output["batch"] != nil || effects.results[0].Output["queued"] != true {
			t.Fatalf("accepted item reply: %#v", effects.results)
		}
	})

	t.Run("Definite sink failure passes through", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-failure-")
		r.add(r.item("yt_slices", issue, "slice:1", "one"))
		r.add(r.item("yt_slices", issue, "slice:2", "two"))
		r.advance(10 * time.Second)
		command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		effects := r.answer(command, "failed", nil, &effectrt.Error{Class: "invalid", Code: "bad_text"})
		if len(effects.results) != 2 {
			t.Fatalf("got %d replies, want two", len(effects.results))
		}
		for _, result := range effects.results {
			if result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "bad_text" {
				t.Fatalf("sink failure reply: %#v", result)
			}
		}
		requireNoCommands(t, effects)
	})
}

func renderItem(family, key, itemKey string, vars map[string]any) map[string]any {
	return map[string]any{
		"family": family, "key": family + ":" + key, "item_key": itemKey, "payload": map[string]any{},
		"sink_args": map[string]any{"uid": "dashboard", "panel_id": 7, "from_ms": 1000, "to_ms": 2000, "vars": vars, "size": "m", "theme": "light"},
	}
}

func TestAGG8_CoalescingIdenticalReads(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Repeated render of one panel", func(t *testing.T) {
		r := suite.rig(t)
		key := r.unique("panel-")
		for n := 0; n < 3; n++ {
			r.add(renderItem("render_coalesce", key, fmt.Sprintf("render:%d", n), map[string]any{"b": "2", "a": "1"}))
			if n != 2 {
				r.advance(3 * time.Second)
			}
		}
		r.advance(4 * time.Second)
		effects := r.fire("flush")
		command := requireOneCommand(t, effects, "grafana.render_panel")
		if _, present := command.Args["marker"]; present {
			t.Fatalf("render unexpectedly carries a write marker: %#v", command.Args)
		}
		if _, present := command.Args["text"]; present {
			t.Fatalf("render unexpectedly carries comment text: %#v", command.Args)
		}
		blob := map[string]any{"bucket": "aegis_blobs", "name": "render/hash.png", "size": 123, "sha256": strings.Repeat("a", 64), "content_type": "image/png"}
		effects = r.answer(command, "ok", map[string]any{"blob": blob, "width": 1000, "height": 500}, nil)
		if len(effects.results) != 3 {
			t.Fatalf("got %d render replies, want three", len(effects.results))
		}
		for _, result := range effects.results {
			wantBlob, _ := json.Marshal(blob)
			gotBlob, _ := json.Marshal(result.Output["external_id"])
			if result.Status != "ok" || string(gotBlob) != string(wantBlob) {
				t.Fatalf("render did not share the blob reference: %#v", result.Output)
			}
		}
	})

	t.Run("Identical item joins an in-flight read", func(t *testing.T) {
		r := suite.rig(t)
		key := r.unique("panel-join-")
		r.add(renderItem("render_coalesce", key, "render:1", map[string]any{"a": "1"}))
		r.advance(10 * time.Second)
		command := requireOneCommand(t, r.fire("flush"), "grafana.render_panel")
		effects := r.add(renderItem("render_coalesce", key, "render:2", map[string]any{"a": "1"}))
		requireNoCommands(t, effects)
		record := r.record("render_coalesce:" + key)
		if len(openItems(record)) != 0 || len(inFlightItems(record)) != 2 {
			t.Fatalf("in-flight coalesce = %d open/%d joined, want 0/2", len(openItems(record)), len(inFlightItems(record)))
		}
		blob := map[string]any{"bucket": "aegis_blobs", "name": "render/join.png", "size": 123, "sha256": strings.Repeat("b", 64), "content_type": "image/png"}
		effects = r.answer(command, "ok", map[string]any{"blob": blob}, nil)
		if len(effects.results) != 2 || !reflect.DeepEqual(effects.results[0].Output["external_id"], effects.results[1].Output["external_id"]) {
			t.Fatalf("joined render replies differ: %#v", effects.results)
		}
	})
}
