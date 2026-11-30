package aggregate

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func requireAggregateFull(t *testing.T, effects aggregateEffects) {
	t.Helper()
	if len(effects.results) != 1 || effects.results[0].Status != "failed" || effects.results[0].Error == nil ||
		effects.results[0].Error.Class != "limit" || effects.results[0].Error.Code != "aggregate_full" {
		summary := make([]string, 0, len(effects.results))
		for _, result := range effects.results {
			if result.Error == nil {
				summary = append(summary, result.CmdID+":"+result.Status+":<nil>")
				continue
			}
			summary = append(summary, result.CmdID+":"+result.Status+":"+result.Error.Class+"/"+result.Error.Code)
		}
		t.Fatalf("aggregate_full replies (%d) = %v", len(effects.results), summary)
	}
}

func requireNoPlainItems(t *testing.T, items []any) {
	t.Helper()
	for _, item := range items {
		if _, present := item.(map[string]any)["plain"]; present {
			t.Fatalf("stored item retains a plain-text copy: %#v", item)
		}
	}
}

func TestAGG9_OpenCollectionByteBudget(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t)
	issue := r.unique("ITI-open-byte-budget-")
	key := "yt_slices:" + issue
	r.add(r.item("yt_slices", issue, "slice:blocker", "blocker"))
	r.advance(10 * time.Second)
	requireOneCommand(t, r.fire("flush"), "youtrack.comment")

	accepted := 0
	var overflow aggregateEffects
	for n := 0; n < 200; n++ {
		effects := r.add(r.item("yt_slices", issue, fmt.Sprintf("slice:large:%03d", n), strings.Repeat("x", 8000)))
		if len(effects.results) != 0 {
			overflow = effects
			break
		}
		accepted++
	}
	requireAggregateFull(t, overflow)
	if accepted == 0 || accepted >= 200 {
		t.Fatalf("byte budget accepted %d items, want a positive count below 200", accepted)
	}
	record := r.record(key)
	if record.Status != "running" || record.Class == "transition_error" || len(openItems(record)) != accepted {
		t.Fatalf("byte rejection damaged the aggregator: status %s class %s open %d/%d", record.Status, record.Class, len(openItems(record)), accepted)
	}
	encoded, err := json.Marshal(openItems(record))
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > 512<<10 {
		t.Fatalf("encoded open collection is %d bytes after rejection, above 512 KiB", len(encoded))
	}
	requireNoPlainItems(t, openItems(record))
	requireNoPlainItems(t, inFlightItems(record))
}

func TestAGG9_CoalesceCollectionLimits(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("byte budget rejects only the joining item", func(t *testing.T) {
		r := suite.rig(t)
		key := r.unique("panel-byte-budget-")
		r.add(renderItem("render_coalesce", key, "render:blocker", map[string]any{"a": "1"}))
		r.advance(10 * time.Second)
		requireOneCommand(t, r.fire("flush"), "grafana.render_panel")
		before := r.record("render_coalesce:" + key)
		beforeSlot := *before.Slots["flush"]
		beforeMarker := before.Data["inflight"].(map[string]any)["marker"]

		accepted := 0
		var overflow aggregateEffects
		for n := 0; n < 200; n++ {
			args := renderItem("render_coalesce", key, fmt.Sprintf("render:large:%03d", n), map[string]any{"a": "1"})
			args["payload"] = map[string]any{"text": strings.Repeat("x", 8000)}
			effects := r.add(args)
			if len(effects.results) != 0 {
				overflow = effects
				break
			}
			accepted++
		}
		requireAggregateFull(t, overflow)
		if accepted == 0 || accepted >= 199 {
			t.Fatalf("coalesce byte budget accepted %d joins, want a positive count below 199", accepted)
		}
		record := r.record("render_coalesce:" + key)
		items := inFlightItems(record)
		if record.Status != "running" || record.Class == "transition_error" || len(items) != accepted+1 {
			t.Fatalf("coalesce rejection damaged the read: status %s class %s items %d/%d", record.Status, record.Class, len(items), accepted+1)
		}
		encoded, err := json.Marshal(items)
		if err != nil {
			t.Fatal(err)
		}
		if len(encoded) > 512<<10 {
			t.Fatalf("encoded coalesce collection is %d bytes after rejection, above 512 KiB", len(encoded))
		}
		requireNoPlainItems(t, items)
		if record.Slots["flush"].CmdID != beforeSlot.CmdID || record.Slots["flush"].Gen != beforeSlot.Gen ||
			!record.Slots["flush"].Deadline.Equal(beforeSlot.Deadline) || record.Data["inflight"].(map[string]any)["marker"] != beforeMarker {
			t.Fatal("rejected coalesce join replaced the original in-flight read")
		}
	})

	t.Run("two hundred item count rejects the next join", func(t *testing.T) {
		r := suite.rig(t)
		key := r.unique("panel-count-budget-")
		r.add(renderItem("render_coalesce", key, "render:blocker", map[string]any{"a": "1"}))
		r.advance(10 * time.Second)
		requireOneCommand(t, r.fire("flush"), "grafana.render_panel")
		r.mutateRecord("render_coalesce:"+key, func(record *effectrt.Record) {
			batch := record.Data["inflight"].(map[string]any)
			items := batch["items"].([]any)
			for len(items) < 200 {
				n := len(items)
				items = append(items, map[string]any{
					"ord": n, "item_key": fmt.Sprintf("render:seed:%03d", n), "payload": map[string]any{"text": "x"},
					"sink_args": items[0].(map[string]any)["sink_args"], "cmd_id": "", "depth": 2,
					"added_at": r.now.Format(time.RFC3339Nano), "deadline_at": nil, "reply": "delivered",
				})
			}
			batch["items"] = items
		})
		effects := r.add(renderItem("render_coalesce", key, "render:201", map[string]any{"a": "1"}))
		requireAggregateFull(t, effects)
		record := r.record("render_coalesce:" + key)
		if record.Status != "running" || len(inFlightItems(record)) != 200 {
			t.Fatalf("coalesce count rejection changed prior work: status %s items %d", record.Status, len(inFlightItems(record)))
		}
	})
}
