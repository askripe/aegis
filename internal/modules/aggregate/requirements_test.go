package aggregate

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func setTestFamily(settings map[string]any, name, base string, changes map[string]any) {
	families := settings["families"].(map[string]any)
	encoded, _ := json.Marshal(families[base])
	var family map[string]any
	_ = json.Unmarshal(encoded, &family)
	for key, value := range changes {
		if value == nil {
			delete(family, key)
		} else {
			family[key] = value
		}
	}
	families[name] = family
}

func openItems(record effectrt.Record) []any {
	items, _ := record.Data["open"].([]any)
	return items
}

func inFlightItems(record effectrt.Record) []any {
	batch, _ := record.Data["inflight"].(map[string]any)
	items, _ := batch["items"].([]any)
	return items
}

func resultText(items []any) string {
	var out strings.Builder
	for _, item := range items {
		payload := item.(map[string]any)["payload"].(map[string]any)
		out.WriteString(payload["text"].(string))
		out.WriteByte('\n')
	}
	return out.String()
}

func TestAGG1_Families(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Repeat comments merged in a flood", func(t *testing.T) {
		r := suite.rig(t)
		issue := "ITI-42"
		for n := 0; n < 5; n++ {
			args := r.item("yt_repeat", issue, fmt.Sprintf("repeat:ITI-42:%d", n), fmt.Sprintf("repeat-%d", n))
			r.add(args)
			if n != 4 {
				r.advance(5 * time.Second)
			}
		}
		r.advance(10 * time.Second)
		effects := r.fire("flush")
		count := requireOneCommand(t, effects, "youtrack.count_comments")
		if got := count.Args["marker_prefix"]; got != "v2:agg:yt_repeat.1ca81933cda9a97b" {
			t.Fatalf("count marker_prefix = %v", got)
		}
		effects = r.answer(count, "ok", map[string]any{"items": []any{}, "own": 0}, nil)
		comment := requireOneCommand(t, effects, "youtrack.comment")
		text := comment.Args["text"].(string)
		for n := 0; n < 5; n++ {
			if !strings.Contains(text, fmt.Sprintf("repeat-%d", n)) {
				t.Fatalf("merged comment lacks repeat-%d: %q", n, text)
			}
		}
		if len(effects.commands) != 1 {
			t.Fatalf("flood emitted more than one write: %#v", effects.commands)
		}
	})

	t.Run("Unknown sink", func(t *testing.T) {
		raw, err := os.ReadFile("../../../procedures/settings/aggregate.yaml")
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := ParseSettings(raw, func(target, op string) bool { return target != "grafana" })
		if err != nil {
			t.Fatal(err)
		}
		if parsed.Rejected["render_coalesce"] != "unknown_family" {
			t.Fatalf("family was not rejected: %#v", parsed.Rejected)
		}
		root := aggregateRootForLoad(t, aggregateSettingsForLoad(t))
		loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{DomainSettingsValidators: map[string]effectrt.DomainSettingsValidator{
			"aggregate": func(settings any) error {
				return ValidateLoadedSettings(settings, func(target, op string) bool { return target != "grafana" })
			},
		}})
		if err != nil {
			t.Fatal(err)
		}
		if reason := loaded.Disabled["aggregate"]; reason != "" {
			t.Fatalf("unknown Grafana sink disabled aggregate: %s", reason)
		}
		def := loaded.Definitions["aggregate"]
		families := def.Settings.(map[string]any)["families"].(map[string]any)
		if _, present := families["render_coalesce"]; present || families["yt_repeat"] == nil || families["yt_slices"] == nil {
			t.Fatalf("registry-backed family filtering = %#v", families)
		}
		if len(def.DynamicTargets) != 1 || def.DynamicTargets[0] != "grafana.render_panel" {
			t.Fatalf("Grafana is not dynamic-only: targets %v dynamic %v", def.Targets, def.DynamicTargets)
		}
		for _, target := range def.Targets {
			if target == "grafana.render_panel" {
				t.Fatalf("Grafana remained a static target: %v", def.Targets)
			}
		}
		r := suite.rig(t, func(settings map[string]any) {
			delete(settings["families"].(map[string]any), "render_coalesce")
		})
		args := r.item("render_coalesce", "render-1", "render:1", "ignored")
		effects := r.add(args)
		if len(effects.results) != 1 || effects.results[0].Status != "failed" || effects.results[0].Error == nil || effects.results[0].Error.Class != "precondition" || effects.results[0].Error.Code != "unknown_family" {
			t.Fatalf("unknown family reply: %#v", effects.results)
		}
		requireNoCommands(t, effects)
	})

	t.Run("Telegram family", func(t *testing.T) {
		raw := []byte("families:\n  forbidden:\n    sink: {target: telegram, op: send_message}\n    mode: window\n    compose: agg_compose_comment\n    reply: delivered\n")
		if _, err := ParseSettings(raw, nil); err == nil {
			t.Fatal("Telegram family was accepted")
		}
		defaultRaw, err := os.ReadFile("../../../procedures/settings/aggregate.yaml")
		if err != nil {
			t.Fatal(err)
		}
		var settings map[string]any
		_ = json.Unmarshal(defaultRaw, &settings)
		setTestFamily(settings, "forbidden", "yt_slices", map[string]any{"sink": map[string]any{"target": "telegram", "op": "send_message"}})
		schema, err := effectrt.ParseSchema(defaultRaw)
		if err != nil {
			t.Fatal(err)
		}
		if err := schema.Validate(settings); err == nil {
			t.Fatal("generic settings schema accepted Telegram sink")
		}
	})
}

func TestAGG2_ItemCallAndAggregationKey(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Two slices for one ticket", func(t *testing.T) {
		r := suite.rig(t)
		issue := "ITI-42"
		r.add(r.item("yt_slices", issue, "slice:ITI-42:3", "three"))
		r.add(r.item("yt_slices", issue, "slice:ITI-42:4", "four"))
		r.add(r.item("yt_repeat", issue, "repeat:ITI-42:5", "five"))
		slices := r.record("yt_slices:" + issue)
		repeats := r.record("yt_repeat:" + issue)
		if slices.PID == repeats.PID || slices.Key == repeats.Key || len(openItems(slices)) != 2 || len(openItems(repeats)) != 1 {
			t.Fatalf("keyed instances: slices %s/%s repeats %s/%s", slices.PID, slices.Key, repeats.PID, repeats.Key)
		}
		r.advance(10 * time.Second)
		effects := r.fire("flush")
		comment := requireOneCommand(t, effects, "youtrack.comment")
		if comment.Caller.Depth != 3 {
			t.Fatalf("transparent caller depth 2 became sink depth %d, want 3", comment.Caller.Depth)
		}
	})

	t.Run("Redelivered item", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-dup-")
		args := r.item("yt_slices", issue, "slice:old", "old")
		r.add(args)
		r.advance(10 * time.Second)
		first := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		r.answer(first, "ok", map[string]any{"comment_id": "4-1", "reused": false}, nil)

		args = r.item("yt_slices", issue, "slice:ITI-42:3", "batch-two")
		r.add(args)
		r.advance(10 * time.Second)
		second := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		r.answer(second, "ok", map[string]any{"comment_id": "4-2", "reused": false}, nil)
		before := len(r.record("yt_slices:" + issue).Answered)
		effects := r.add(r.item("yt_slices", issue, "slice:ITI-42:3", "batch-two"))
		requireNoCommands(t, effects)
		if len(effects.results) != 1 || fmt.Sprint(effects.results[0].Output["batch"]) != "2" || effects.results[0].Output["external_id"] != "4-2" {
			t.Fatalf("duplicate did not receive batch 2 answer: %#v", effects.results)
		}
		if got := openItems(r.record("yt_slices:" + issue)); len(got) != 0 {
			t.Fatalf("duplicate was added again: %#v", got)
		}
		if after := len(r.record("yt_slices:" + issue).Answered); after != before+1 {
			t.Fatalf("answered callers %d -> %d, want one new answer", before, after)
		}
	})

	t.Run("Pending redelivery shares the eventual answer", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-pending-dup-")
		r.add(r.item("yt_slices", issue, "slice:pending", "once"))
		effects := r.add(r.item("yt_slices", issue, "slice:pending", "once"))
		requireNoCommands(t, effects)
		record := r.record("yt_slices:" + issue)
		if len(openItems(record)) != 1 || len(record.Data["waiters"].([]any)) != 1 {
			t.Fatalf("pending duplicate changed the item: open %#v waiters %#v", openItems(record), record.Data["waiters"])
		}
		r.advance(10 * time.Second)
		command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		if command.Args["text"] != "once" {
			t.Fatalf("pending duplicate was composed twice: %q", command.Args["text"])
		}
		effects = r.answer(command, "ok", map[string]any{"comment_id": "4-9", "reused": false}, nil)
		if len(effects.results) != 2 {
			t.Fatalf("pending duplicate got %d answers, want two", len(effects.results))
		}
		for _, result := range effects.results {
			if result.Status != "ok" || result.Output["external_id"] != "4-9" {
				t.Fatalf("shared pending answer: %#v", result)
			}
		}
	})

	t.Run("Argument and sink_args validation", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-args-")
		args := r.item("yt_slices", issue, "slice:1", "one")
		r.add(args)
		mismatch := r.item("yt_slices", issue, "slice:2", "two")
		mismatch["sink_args"] = map[string]any{"issue": "ITI-other"}
		effects := r.add(mismatch)
		if len(effects.results) != 1 || effects.results[0].Error == nil || effects.results[0].Error.Class != "invalid" || effects.results[0].Error.Code != "sink_args_mismatch" {
			t.Fatalf("sink_args mismatch reply: %#v", effects.results)
		}
		bad := r.item("yt_slices", issue, "bad key", "three")
		effects = r.add(bad)
		if len(effects.results) != 1 || effects.results[0].Error == nil || effects.results[0].Error.Code != "bad_args" {
			t.Fatalf("bad item_key reply: %#v", effects.results)
		}
		bad = r.item("yt_slices", issue, "slice:3", "three")
		bad["key"] = "yt_repeat:" + issue
		effects = r.add(bad)
		if len(effects.results) != 1 || effects.results[0].Error == nil || effects.results[0].Error.Code != "bad_args" {
			t.Fatalf("family/key mismatch reply: %#v", effects.results)
		}
	})
}

func TestAGG3_WhenBatchIsFlushed(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Leading mode when calm", func(t *testing.T) {
		r := suite.rig(t, func(settings map[string]any) {
			setTestFamily(settings, "leading_test", "yt_slices", map[string]any{"mode": "leading"})
		})
		issue := r.unique("ITI-leading-")
		effects := r.add(r.item("leading_test", issue, "lead:1", "one"))
		comment := requireOneCommand(t, effects, "youtrack.comment")
		if !strings.Contains(comment.Args["text"].(string), "one") || r.timerArmed("flush") {
			t.Fatalf("leading item did not flush alone without a domain timer: %#v", comment)
		}
	})

	t.Run("Merge while the sink waits", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-wait-")
		r.add(r.item("yt_slices", issue, "slice:batch5", "batch-five"))
		r.mutateRecord("yt_slices:"+issue, func(record *effectrt.Record) { record.Data["next_batch"] = 5 })
		r.advance(10 * time.Second)
		fifth := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		for n := 0; n < 4; n++ {
			effects := r.add(r.item("yt_slices", issue, fmt.Sprintf("slice:6:%d", n), fmt.Sprintf("six-%d", n)))
			requireNoCommands(t, effects)
		}
		if got := len(openItems(r.record("yt_slices:" + issue))); got != 4 {
			t.Fatalf("open batch has %d items, want four", got)
		}
		effects := r.answer(fifth, "ok", map[string]any{"comment_id": "4-5", "reused": false}, nil)
		sixth := requireOneCommand(t, effects, "youtrack.comment")
		if sixth.CmdID == fifth.CmdID || sixth.Args["marker"] != "v2:agg:yt_slices."+testHash16(issue)+"."+r.inc("yt_slices:"+issue)+".6" {
			t.Fatalf("batch 6 identity: old %s new %s marker %v", fifth.CmdID, sixth.CmdID, sixth.Args["marker"])
		}
		text := sixth.Args["text"].(string)
		for n := 0; n < 4; n++ {
			if !strings.Contains(text, fmt.Sprintf("six-%d", n)) {
				t.Fatalf("batch 6 lacks item %d: %q", n, text)
			}
		}
	})

	t.Run("Minimum gap rearms flush", func(t *testing.T) {
		r := suite.rig(t, func(settings map[string]any) {
			setTestFamily(settings, "gap_test", "yt_slices", map[string]any{"mode": "leading", "min_gap": "10s"})
		})
		issue := r.unique("ITI-gap-")
		first := requireOneCommand(t, r.add(r.item("gap_test", issue, "gap:1", "one")), "youtrack.comment")
		r.answer(first, "ok", map[string]any{"comment_id": "4-1"}, nil)
		r.advance(time.Second)
		effects := r.add(r.item("gap_test", issue, "gap:2", "two"))
		requireNoCommands(t, effects)
		if !r.timerArmed("flush") {
			t.Fatal("gap did not arm flush timer")
		}
		second := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		issued, err := time.Parse(time.RFC3339Nano, first.IssuedAt)
		if err != nil || r.now.Sub(issued) < 10*time.Second {
			t.Fatalf("second flush arrived before min_gap: %s", r.now)
		}
		_ = second
	})
	for _, tc := range []struct {
		name   string
		family string
		target string
	}{
		{name: "window", family: "window_full_wait", target: "youtrack.comment"},
		{name: "coalesce", family: "render_coalesce", target: "grafana.render_panel"},
	} {
		t.Run("First item arms full window despite minimum gap/"+tc.name, func(t *testing.T) {
			r := suite.rig(t, func(settings map[string]any) {
				if tc.family == "render_coalesce" {
					settings["families"].(map[string]any)[tc.family].(map[string]any)["window"] = "30s"
					settings["families"].(map[string]any)[tc.family].(map[string]any)["min_gap"] = "20s"
					return
				}
				setTestFamily(settings, tc.family, "yt_slices", map[string]any{"window": "30s", "min_gap": "20s"})
			})
			key := r.unique("ITI-full-window-")
			if tc.family == "render_coalesce" {
				r.add(renderItem(tc.family, key, "render:1", map[string]any{"a": "1"}))
			} else {
				r.add(r.item(tc.family, key, "slice:1", "one"))
			}
			r.advance(30 * time.Second)
			first := requireOneCommand(t, r.fire("flush"), tc.target)
			r.answer(first, "ok", map[string]any{"comment_id": "4-1"}, nil)
			r.advance(15 * time.Second)
			if tc.family == "render_coalesce" {
				r.add(renderItem(tc.family, key, "render:2", map[string]any{"a": "1"}))
			} else {
				r.add(r.item(tc.family, key, "slice:2", "two"))
			}
			want := r.now.Add(30 * time.Second)
			found := false
			for id, timer := range r.timers {
				if timer.Name == "flush" && !r.ignored[id] {
					found = true
					if !timer.Due.Equal(want) {
						t.Fatalf("first item flush due %s, want full-window due %s", timer.Due, want)
					}
				}
			}
			if !found {
				t.Fatal("first item did not arm a window flush")
			}
		})
	}
}

func TestAGG4_ReactionToWaitingSignal(t *testing.T) {
	suite := newAggregateSuite(t)
	t.Run("Long pause", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-pause-")
		r.add(r.item("yt_slices", issue, "slice:batch7", "seven"))
		r.mutateRecord("yt_slices:"+issue, func(record *effectrt.Record) { record.Data["next_batch"] = 7 })
		r.advance(10 * time.Second)
		seventh := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		r.add(r.item("yt_slices", issue, "slice:open", "open"))
		before := r.record("yt_slices:" + issue).Slots["flush"]
		expected := r.now.Add(20 * time.Minute)
		effects := r.wait(seventh, 1, expected)
		requireNoCommands(t, effects)
		after := r.record("yt_slices:" + issue).Slots["flush"]
		if before.Deadline != after.Deadline || before.Gen != after.Gen || after.Status != "armed" || after.Waiting["expected_start"] != expected.Format(time.RFC3339Nano) {
			t.Fatalf("waiting changed the armed slot: before %#v after %#v", before, after)
		}
		r.advance(10 * time.Minute)
		effects = r.fire("flush")
		requireNoCommands(t, effects)
		if len(effects.results) != 1 || effects.results[0].Status != "failed" || effects.results[0].Error == nil || effects.results[0].Error.Class != "expired" || effects.results[0].Error.Code != "wait_exceeded" {
			t.Fatalf("open item wait_exceeded reply: %#v", effects.results)
		}
		if slot := r.record("yt_slices:" + issue).Slots["flush"]; slot.Status != "armed" || slot.Gen != before.Gen {
			t.Fatalf("batch 7 was cancelled or replaced: %#v", slot)
		}
	})

	t.Run("Non-increasing wait sequence is ignored", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-seq-")
		r.add(r.item("yt_slices", issue, "slice:1", "one"))
		r.advance(10 * time.Second)
		command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		first := r.now.Add(5 * time.Minute)
		r.wait(command, 2, first)
		r.wait(command, 2, r.now.Add(6*time.Minute))
		record := r.record("yt_slices:" + issue)
		if got := record.Data["expected_start"]; got != first.Format(time.RFC3339Nano) {
			t.Fatalf("stale waiting sequence changed expected_start to %v", got)
		}
	})

	for _, zero := range []string{"0s", "0m", "0ms", "0h"} {
		t.Run("Zero max_wait never drops open items/"+zero, func(t *testing.T) {
			r := suite.rig(t, func(settings map[string]any) {
				setTestFamily(settings, "unbounded_wait", "yt_slices", map[string]any{"max_wait": zero})
			})
			issue := r.unique("ITI-unbounded-wait-")
			r.add(r.item("unbounded_wait", issue, "wait:1", "one"))
			r.advance(10 * time.Second)
			command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
			r.add(r.item("unbounded_wait", issue, "wait:2", "two"))
			effects := r.wait(command, 1, r.now.Add(20*time.Minute))
			requireNoCommands(t, effects)
			if r.timerArmed("flush") {
				t.Fatal("zero max_wait armed a deadline flush")
			}
			r.advance(5 * time.Minute)
			record := r.record("unbounded_wait:" + issue)
			if len(openItems(record)) != 1 || record.Slots["flush"].Status != "armed" {
				t.Fatalf("zero max_wait dropped work: open %#v slot %#v", openItems(record), record.Slots["flush"])
			}
		})
		t.Run("Zero max_wait keeps coalesce joins/"+zero, func(t *testing.T) {
			r := suite.rig(t, func(settings map[string]any) {
				settings["families"].(map[string]any)["render_coalesce"].(map[string]any)["max_wait"] = zero
			})
			key := r.unique("panel-zero-wait-")
			r.add(renderItem("render_coalesce", key, "render:1", map[string]any{"a": "1"}))
			r.advance(10 * time.Second)
			command := requireOneCommand(t, r.fire("flush"), "grafana.render_panel")
			r.add(renderItem("render_coalesce", key, "render:2", map[string]any{"a": "1"}))
			effects := r.wait(command, 1, r.now.Add(20*time.Minute))
			requireNoCommands(t, effects)
			if r.timerArmed("flush") {
				t.Fatal("zero max_wait armed a coalesce deadline flush")
			}
			r.advance(5 * time.Minute)
			record := r.record("render_coalesce:" + key)
			items := inFlightItems(record)
			if len(items) != 2 || items[1].(map[string]any)["deadline_at"] != nil || record.Slots["flush"].Status != "armed" {
				t.Fatalf("zero max_wait changed coalesce work: items %#v slot %#v", items, record.Slots["flush"])
			}
		})
	}

	t.Run("Accepted items are dropped without a second reply", func(t *testing.T) {
		r := suite.rig(t, func(settings map[string]any) {
			setTestFamily(settings, "accepted_wait", "yt_slices", map[string]any{"reply": "accepted"})
		})
		issue := r.unique("ITI-accepted-wait-")
		r.add(r.item("accepted_wait", issue, "accepted:1", "one"))
		r.advance(10 * time.Second)
		command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		accepted := r.add(r.item("accepted_wait", issue, "accepted:2", "two"))
		if len(accepted.results) != 1 || accepted.results[0].Output["queued"] != true {
			t.Fatalf("accepted reply: %#v", accepted.results)
		}
		r.wait(command, 1, r.now.Add(20*time.Minute))
		r.advance(10 * time.Minute)
		effects := r.fire("flush")
		if len(effects.results) != 0 || len(openItems(r.record("accepted_wait:"+issue))) != 0 {
			t.Fatalf("accepted item was replied twice or retained: %#v", effects.results)
		}
		if !strings.Contains(r.logs.String(), "wait_exceeded") {
			t.Fatal("accepted drop was not logged")
		}
	})
}
