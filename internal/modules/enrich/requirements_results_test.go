package enrich

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func twoItemSettings(t *testing.T) map[string]any {
	settings := cloneSettings(t, testSettings())
	family := settings["families"].(map[string]any)["f"].(map[string]any)
	items := family["items"].([]any)
	family["items"] = []any{items[0], items[1]}
	family["repeat"].(map[string]any)["items"] = family["items"]
	return settings
}

func linkOnlySettings(t *testing.T) map[string]any {
	settings := cloneSettings(t, testSettings())
	family := settings["families"].(map[string]any)["f"].(map[string]any)
	family["items"] = []any{map[string]any{"id": "l-svc", "link": map[string]any{"dashboard": "orders"}}}
	family["repeat"].(map[string]any)["items"] = family["items"]
	return settings
}

func queryOnlySettings(t *testing.T) map[string]any {
	settings := cloneSettings(t, testSettings())
	family := settings["families"].(map[string]any)["f"].(map[string]any)
	items := family["items"].([]any)
	family["items"] = []any{items[1]}
	family["repeat"].(map[string]any)["items"] = family["items"]
	return settings
}

func TestENR17DegradeToText(t *testing.T) {
	t.Run("renderer unavailable", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-50")
		for _, command := range commands {
			if command.Caller.Slot == "item.0" {
				r.mustRespond(command, "failed", map[string]any{"outcome": "failed", "items": []any{map[string]any{"key": "p-flow", "kind": "panel", "outcome": "failed", "error": map[string]any{"class": "precondition", "code": "renderer_unavailable"}}}}, &effectrt.Error{Class: "precondition", Code: "renderer_unavailable"}, mustTime(t, "2026-11-22T10:01:00Z"))
			} else {
				r.mustRespond(command, "ok", completeOutput(command), nil, mustTime(t, "2026-11-22T10:01:00Z"))
			}
		}
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
			t.Fatalf("degraded note = %v", sortedCommandModules(note))
		}
		items := note[0].Args["params"].(map[string]any)["items"].([]any)
		panel := items[0].(map[string]any)
		failure, _ := panel["error"].(map[string]any)
		if panel["text"] != "" || !strings.Contains(panel["link"].(string), "http://127.0.0.1:3000/d/orders") || panel["attachment"] != "" || failure["code"] != "renderer_unavailable" {
			t.Fatalf("degraded panel = %#v", panel)
		}
		r.completeCommands(note, mustTime(t, "2026-11-22T10:02:00Z"))
		if planFor(t, r.requireRecord("SRE-50"), "full")["outcome"] != "partial" {
			t.Fatal("renderer degradation was not partial")
		}
	})

	t.Run("renderer saturated", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-51")
		panel := commandBySlot(commands, "item.0")
		r.sendWaiting(panel, mustTime(t, "2026-11-22T10:09:00Z"), mustTime(t, "2026-11-22T10:00:00Z"), 1)
		record := r.requireRecord("SRE-51")
		if record.Slots["item.0"].Status != "cancelled" {
			t.Fatalf("render slot = %#v", record.Slots["item.0"])
		}
		pending := requirePendingItem(t, record, "p-flow")
		if pending["class"] != "rate_limited" || pending["code"] != "render_wait" {
			t.Fatalf("render wait item = %#v", pending)
		}
		r.mustRespond(commandBySlot(commands, "item.1"), "ok", completeOutput(commandBySlot(commands, "item.1")), nil, mustTime(t, "2026-11-22T10:01:00Z"))
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("render wait note = %v", sortedCommandModules(note))
		}
		item := note[0].Args["params"].(map[string]any)["items"].([]any)[0].(map[string]any)
		failure, _ := item["error"].(map[string]any)
		if item["text"] != "" || failure["class"] != "rate_limited" || failure["code"] != "render_wait" || !strings.Contains(item["link"].(string), "http://127.0.0.1:3000/d/orders") {
			t.Fatalf("render wait item = %#v", item)
		}
	})

	// F-1005 (E-53, answer (a), P-87): when the render-bearing item is the
	// only item of the plan, the render-wait item counts as content: the
	// comment is posted with its title, dashboard link and
	// rate_limited/render_wait, and the plan ends partial.
	t.Run("renderer saturated one-item plan is posted partial", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		family["items"] = []any{family["items"].([]any)[0]}
		family["repeat"].(map[string]any)["items"] = family["items"]
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-F1005")
		if len(commands) != 1 {
			t.Fatalf("one-item plan commands = %v", sortedCommandModules(commands))
		}
		r.sendWaiting(commandBySlot(commands, "item.0"), mustTime(t, "2026-11-22T10:09:00Z"), mustTime(t, "2026-11-22T10:00:00Z"), 1)
		record := r.requireRecord("SRE-F1005")
		if record.Slots["item.0"].Status != "cancelled" {
			t.Fatalf("render slot = %#v", record.Slots["item.0"])
		}
		pending := requirePendingItem(t, record, "p-flow")
		if pending["outcome"] != "failed" || pending["class"] != "rate_limited" || pending["code"] != "render_wait" || pending["content"] != true {
			t.Fatalf("render wait item = %#v", pending)
		}
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
			t.Fatalf("one-item render wait note = %v", sortedCommandModules(note))
		}
		items := note[0].Args["params"].(map[string]any)["items"].([]any)
		if len(items) != 1 {
			t.Fatalf("note items = %#v", items)
		}
		item := items[0].(map[string]any)
		failure, _ := item["error"].(map[string]any)
		if item["id"] != "p-flow" || item["text"] != "" || failure["class"] != "rate_limited" || failure["code"] != "render_wait" || !strings.Contains(item["link"].(string), "http://127.0.0.1:3000/d/orders") {
			t.Fatalf("render wait item = %#v", item)
		}
		r.completeCommands(note, mustTime(t, "2026-11-22T10:02:00Z"))
		record = r.requireRecord("SRE-F1005")
		if planFor(t, record, "full")["outcome"] != "partial" {
			t.Fatalf("one-item render wait plan outcome = %#v", planFor(t, record, "full")["outcome"])
		}
		requireDecision(t, record, "done", "")
	})

	t.Run("wait at threshold defers and greater skips", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-52")
		panel := commandBySlot(commands, "item.0")
		r.sendWaiting(panel, mustTime(t, "2026-11-22T10:05:00Z"), mustTime(t, "2026-11-22T10:00:00Z"), 1)
		if r.requireRecord("SRE-52").Slots["item.0"].Status != "armed" {
			t.Fatal("exactly five-minute wait cancelled slot")
		}
		r.sendWaiting(panel, mustTime(t, "2026-11-22T10:05:00Z").Add(time.Nanosecond), mustTime(t, "2026-11-22T10:00:00Z"), 2)
		if r.requireRecord("SRE-52").Slots["item.0"].Status != "cancelled" {
			t.Fatal("greater-than-five-minute wait did not cancel slot")
		}
	})

	t.Run("configured render wait threshold", func(t *testing.T) {
		settings := twoItemSettings(t)
		settings["render_wait_max"] = "1m"
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-52b")
		r.sendWaiting(commandBySlot(commands, "item.0"), mustTime(t, "2026-11-22T10:02:00Z"), mustTime(t, "2026-11-22T10:00:00Z"), 1)
		if r.requireRecord("SRE-52b").Slots["item.0"].Status != "cancelled" {
			t.Fatal("wait beyond configured threshold did not cancel render slot")
		}
	})

	t.Run("short wait on slice comment", func(t *testing.T) {
		r := newEnrichRig(t, linkOnlySettings(t))
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-53", createdEvent("SRE-53"), mustTime(t, "2026-11-22T10:00:00Z"))
		note := r.takeCommands()[0]
		beforeData := cloneJSONValue(t, r.requireRecord("SRE-53").Data)
		deadline := r.requireRecord("SRE-53").Slots["note"].Deadline
		r.sendWaiting(note, mustTime(t, "2026-11-22T10:00:40Z"), mustTime(t, "2026-11-22T10:00:00Z"), 1)
		record := r.requireRecord("SRE-53")
		if record.Slots["note"].Status != "armed" || !record.Slots["note"].Deadline.Equal(deadline) {
			t.Fatalf("short note wait changed slot: %#v", record.Slots["note"])
		}
		if !jsonEquivalent(t, beforeData, record.Data) {
			t.Fatalf("short note wait changed data: %#v -> %#v", beforeData, record.Data)
		}
		requireNoNewCommands(t, r)
	})

	t.Run("query wait defers", func(t *testing.T) {
		r := newEnrichRig(t, queryOnlySettings(t))
		commands := startFullPlan(t, r, "SRE-54")
		before := cloneJSONValue(t, r.requireRecord("SRE-54").Data)
		r.sendWaiting(commands[0], mustTime(t, "2026-11-22T10:20:00Z"), mustTime(t, "2026-11-22T10:00:00Z"), 1)
		record := r.requireRecord("SRE-54")
		if record.Slots["item.0"].Status != "armed" || !jsonEquivalent(t, before, record.Data) {
			t.Fatalf("query wait changed process: %#v", record)
		}
	})

	t.Run("all items failed means no comment", func(t *testing.T) {
		r := newEnrichRig(t, queryOnlySettings(t))
		commands := startFullPlan(t, r, "SRE-55")
		r.mustRespond(commands[0], "failed", map[string]any{"outcome": "failed", "items": []any{map[string]any{"key": "q-rate", "outcome": "failed", "error": map[string]any{"class": "transient", "code": "unavailable"}}}}, &effectrt.Error{Class: "transient", Code: "unavailable"}, mustTime(t, "2026-11-22T10:01:00Z"))
		record := r.requireRecord("SRE-55")
		requireDecision(t, record, "failed", "")
		if planFor(t, record, "full")["outcome"] != "failed" || len(record.Data["pending"].(map[string]any)) != 0 {
			t.Fatalf("failed plan = %#v", record.Data)
		}
		requireNoNewCommands(t, r)
	})
	runENR17AdversarialScenarios(t)
}

func TestENR18UncertainWritesBecomeText(t *testing.T) {
	t.Run("comment POST lost", func(t *testing.T) {
		r := newEnrichRig(t, linkOnlySettings(t))
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-56", createdEvent("SRE-56"), mustTime(t, "2026-11-22T10:00:00Z"))
		note := r.takeCommands()[0]
		r.mustRespond(note, "failed", map[string]any{"outcome": "failed", "items": []any{map[string]any{"key": "note", "outcome": "failed", "error": map[string]any{"class": "uncertain", "code": "unreconciled"}}}}, &effectrt.Error{Class: "uncertain", Code: "unreconciled"}, mustTime(t, "2026-11-22T10:01:00Z"))
		if planFor(t, r.requireRecord("SRE-56"), "full")["outcome"] != "uncertain" {
			t.Fatal("uncertain comment did not end uncertain")
		}
		requireNoNewCommands(t, r)
	})

	t.Run("uncertain attachment becomes text", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-57")
		r.mustRespond(commands[0], "failed", map[string]any{"outcome": "failed", "items": []any{map[string]any{"key": "p-flow", "outcome": "failed", "error": map[string]any{"class": "uncertain", "code": "unreconciled"}}}}, &effectrt.Error{Class: "uncertain", Code: "unreconciled"}, mustTime(t, "2026-11-22T10:01:00Z"))
		r.mustRespond(commands[1], "ok", completeOutput(commands[1]), nil, mustTime(t, "2026-11-22T10:01:00Z"))
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("uncertain attachment note = %v", sortedCommandModules(note))
		}
		item := note[0].Args["params"].(map[string]any)["items"].([]any)[0].(map[string]any)
		if item["note"] != "upload outcome unknown" || item["text"] != "" {
			t.Fatalf("uncertain attachment item = %#v", item)
		}
	})

	t.Run("final unconfirmed comment is not resubmitted", func(t *testing.T) {
		r := newEnrichRig(t, linkOnlySettings(t))
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-58", createdEvent("SRE-58"), mustTime(t, "2026-11-22T10:00:00Z"))
		note := r.takeCommands()[0]
		r.mustRespond(note, "failed", map[string]any{"outcome": "failed", "items": []any{map[string]any{"key": "note", "outcome": "failed", "error": map[string]any{"class": "expired", "code": "unconfirmed"}}}}, &effectrt.Error{Class: "expired", Code: "unconfirmed"}, mustTime(t, "2026-11-22T10:01:00Z"))
		if planFor(t, r.requireRecord("SRE-58"), "full")["outcome"] != "failed" {
			t.Fatal("final comment failure did not end failed")
		}
		requireNoNewCommands(t, r)
	})
}

func TestENR19PerPlanDeadline(t *testing.T) {
	t.Run("slow renderer", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		items := family["items"].([]any)
		items = append(items, map[string]any{"id": "q-extra", "query": map[string]any{"datasource": "vm", "kind": "metrics_range", "title": "Extra", "template": "up{ {{selector}} }", "matchers": []any{"client_id"}}})
		family["items"] = items
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-59")
		if len(commands) != 6 {
			t.Fatalf("item calls = %v", sortedCommandModules(commands))
		}
		for _, command := range commands {
			want := mustTime(t, "2026-11-22T10:04:00Z")
			got, err := time.Parse(time.RFC3339Nano, command.NotAfter)
			if err != nil || !got.Equal(want) {
				t.Fatalf("deadline %s = %s, want %s", command.Caller.Slot, command.NotAfter, want)
			}
		}
		r.completeCommands(commands[:4], mustTime(t, "2026-11-22T10:01:00Z"))
		r.fireTimer("slot:" + commands[4].Caller.Slot)
		r.fireTimer("slot:" + commands[5].Caller.Slot)
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
			t.Fatalf("timeout fan-in = %v", sortedCommandModules(note))
		}
		record := r.requireRecord("SRE-59")
		for _, command := range commands[4:] {
			if record.Slots[command.Caller.Slot].Status != "timed_out" {
				t.Fatalf("slot %s = %#v", command.Caller.Slot, record.Slots[command.Caller.Slot])
			}
		}
		noteItems := note[0].Args["params"].(map[string]any)["items"].([]any)
		errorItems := 0
		for _, raw := range noteItems {
			item := raw.(map[string]any)
			if _, failed := item["error"]; failed {
				errorItems++
				if item["title"] == "" || item["link"] == "" {
					t.Fatalf("timed-out item lacks dedicated title/link fallback: %#v", item)
				}
			}
		}
		if len(noteItems) != 8 || errorItems != 2 {
			t.Fatalf("timeout comment items = %d total, %d degraded", len(noteItems), errorItems)
		}
		r.completeCommands(note, mustTime(t, "2026-11-22T10:05:00Z"))
		if planFor(t, r.requireRecord("SRE-59"), "full")["outcome"] != "partial_timeout" {
			t.Fatalf("timeout outcome = %#v", planFor(t, r.requireRecord("SRE-59"), "full"))
		}
	})
}

func TestENR20StaleAndDuplicateResults(t *testing.T) {
	t.Run("duplicate result", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-60")
		r.mustRespond(commands[0], "ok", completeOutput(commands[0]), nil, mustTime(t, "2026-11-22T10:01:00Z"))
		before := cloneJSONValue(t, r.requireRecord("SRE-60").Data["pending"])
		r.mustRespond(commands[0], "ok", completeOutput(commands[0]), nil, mustTime(t, "2026-11-22T10:01:01Z"))
		after := cloneJSONValue(t, r.requireRecord("SRE-60").Data["pending"])
		if !reflect.DeepEqual(before, after) {
			t.Fatalf("duplicate changed pending: %#v -> %#v", before, after)
		}
		requireLogReason(t, r, "result dropped", "not_armed")
		requireNoNewCommands(t, r)
	})

	t.Run("stale generation", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-61")
		stale := commands[0]
		stale.Caller.Gen--
		r.mustRespond(stale, "ok", completeOutput(stale), nil, mustTime(t, "2026-11-22T10:01:00Z"))
		requireLogReason(t, r, "result dropped", "stale_generation")
		if len(r.requireRecord("SRE-61").Data["pending"].(map[string]any)) != 0 {
			t.Fatal("stale result reached transition")
		}
	})

	t.Run("late result after timeout", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-62")
		r.fireTimer("slot:" + commands[0].Caller.Slot)
		r.mustRespond(commands[0], "ok", completeOutput(commands[0]), nil, mustTime(t, "2026-11-22T10:05:00Z"))
		requireLogReason(t, r, "result dropped", "not_armed")
		requireNoNewCommands(t, r)
	})
}

func TestENR26CallLayeringOfProcess(t *testing.T) {
	t.Run("process does not render", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-63")
		if len(commands) != 2 || commandModule(commands[0]) != "context_alert" {
			t.Fatalf("root panel calls = %v", sortedCommandModules(commands))
		}
		for _, command := range commands {
			if commandModule(command) == "grafana.render_panel" || commandModule(command) == "ticket_comment_once" || commandModule(command) == "youtrack.comment" {
				t.Fatalf("layer violation: %s", commandModule(command))
			}
			if command.Args["plan_key"] == "" || command.Args["window"] == nil || command.Args["budget"] == nil {
				t.Fatalf("library args incomplete: %#v", command.Args)
			}
		}
	})

	t.Run("summary comment goes through ticket_note", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-63")
		r.completeCommands(commands, mustTime(t, "2026-11-22T10:01:00Z"))
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" || note[0].Caller.Depth != 1 {
			t.Fatalf("summary call = %#v", note)
		}
		if number64(note[0].Args["budget"].(map[string]any)["max_renders"]) != 0 {
			t.Fatalf("note render budget = %#v", note[0].Args["budget"])
		}
	})
}

func TestENR27SeveralSeriesOnOneTicket(t *testing.T) {
	t.Run("two clients repeat on one ticket", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-64")
		at := mustTime(t, "2026-11-22T10:10:00Z")
		first := repeatAt(t, "SRE-64", "ticket-repeat:SRE-64:1", at)
		first["labels"].(map[string]any)["client_id"] = "b"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-64:1", first, at)
		requireDecision(t, r.requireRecord("SRE-64"), "skipped", "min_interval")
		at = mustTime(t, "2026-11-22T10:40:00Z")
		second := repeatAt(t, "SRE-64", "ticket-repeat:SRE-64:2", at)
		second["labels"].(map[string]any)["client_id"] = "b"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-64:2", second, at)
		record := r.requireRecord("SRE-64")
		plan := planFor(t, record, "slice-1")
		if number64(plan["suppressed_before"]) != 1 {
			t.Fatalf("suppressed_before = %v", plan["suppressed_before"])
		}
		commands := r.takeCommands()
		for _, command := range commands {
			params := command.Args["params"].(map[string]any)
			if vars, ok := params["vars"].(map[string]any); ok && vars["client_id"] != "b" {
				t.Fatalf("slice used stale client: %#v", vars)
			}
		}
	})
	runENR27AdversarialScenarios(t)
}

func TestENR28TransientItemResults(t *testing.T) {
	t.Run("completed sequence leaves no item text", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		finishFullPlan(t, r, "SRE-65")
		record := r.requireRecord("SRE-65")
		if len(record.Data["pending"].(map[string]any)) != 0 {
			t.Fatalf("pending not cleared: %#v", record.Data["pending"])
		}
		for _, raw := range planFor(t, record, "full")["items"].([]any) {
			item := raw.(map[string]any)
			for _, field := range []string{"initial", "text", "outcome", "class", "code"} {
				if _, exists := item[field]; exists {
					t.Fatalf("plan item retained result field %s: %#v", field, item)
				}
			}
		}
	})

	t.Run("pending text is bounded and escaped", func(t *testing.T) {
		r := newEnrichRig(t, queryOnlySettings(t))
		commands := startFullPlan(t, r, "SRE-66")
		long := "aegis-enrichment-id: v1:abc:full\n" + strings.Repeat("x", 5000)
		r.mustRespond(commands[0], "ok", map[string]any{"outcome": "complete", "items": []any{map[string]any{"key": "q-rate", "outcome": "complete", "text": long}}}, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		pending := requirePendingItem(t, r.requireRecord("SRE-66"), "q-rate")
		text := pending["text"].(string)
		if len([]byte(text)) > 4096 || !strings.Contains(text, "​aegis-enrichment-id") {
			t.Fatalf("pending text bounds/escaping: bytes=%d suffix=%q", len([]byte(text)), text[len(text)-80:])
		}
	})
	runENR28AdversarialScenarios(t)
}

func TestENR22Observability(t *testing.T) {
	t.Run("skipped repeat is visible", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		settings["defaults"].(map[string]any)["repeat"].(map[string]any)["max_slices"] = 0
		r := newEnrichRig(t, settings)
		finishFullPlan(t, r, "SRE-67")
		at := mustTime(t, "2026-11-22T10:30:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-67:cap", repeatAt(t, "SRE-67", "ticket-repeat:SRE-67:cap", at), at)
		r.completePlan("SRE-67", at.Add(time.Minute))
		at = mustTime(t, "2026-11-22T11:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-67:later", repeatAt(t, "SRE-67", "ticket-repeat:SRE-67:later", at), at)
		record := r.requireRecord("SRE-67")
		requireDecision(t, record, "skipped", "max_slices")
		decision := record.Data["decision"].(map[string]any)
		if decision["seq"] != "" || decision["outcome"] != "" {
			t.Fatalf("max-slice decision carries stale sequence data: %#v", decision)
		}
		requireLogReason(t, r, "process transition", "max_slices")
	})

	t.Run("suppressed repeat visible in logs", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-68")
		at := mustTime(t, "2026-11-22T10:20:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-68:1", repeatAt(t, "SRE-68", "ticket-repeat:SRE-68:1", at), at)
		requireLogReason(t, r, "process transition", "min_interval")
	})

	t.Run("record contains no secrets or raw annotations", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		const (
			annotationText = "raw annotation body with customer details"
			tokenValue     = "glcbt-abcdef0123456789-not-a-real-token"
			imageBytes     = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ"
		)
		event := createdEvent("SRE-69")
		event["labels"].(map[string]any)["api_token"] = tokenValue
		event["annotations"] = map[string]any{"summary": annotationText}
		event["image"] = map[string]any{"mime": "image/png", "bytes": imageBytes}
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-69", event, mustTime(t, "2026-11-22T10:00:00Z"))
		commands := r.takeCommands()
		encoded := fmt.Sprintf("%#v", commands)
		for _, forbidden := range []string{"grafana.render_panel", "ticket_comment_once", "youtrack.comment"} {
			if strings.Contains(encoded, forbidden) {
				t.Fatalf("forbidden root target %s", forbidden)
			}
		}
		// ENR-22: the persisted record holds neither the token, nor the raw
		// annotation text, nor image bytes, even though the incoming event
		// carried all three (unused token-shaped label, extra annotations and
		// image members the schema does not define).
		recordJSON := string(jsonBytes(t, r.requireRecord("SRE-69")))
		for _, forbidden := range []string{tokenValue, "api_token", annotationText, "annotations", imageBytes, "image"} {
			if strings.Contains(recordJSON, forbidden) {
				t.Fatalf("enrich record leaked %q: %s", forbidden, recordJSON)
			}
		}
	})
	runENR22AdversarialScenarios(t)
}

// TestF975MissingPanelNoteReachesComment checks F-975 (GRL-5, GRL-20): the
// item notes panel_not_found and dashboard_not_found of a panel item reach
// the item handed to ticket_note.
func TestF975MissingPanelNoteReachesComment(t *testing.T) {
	for _, note := range []string{"panel_not_found", "dashboard_not_found"} {
		t.Run(note, func(t *testing.T) {
			r := newEnrichRig(t, twoItemSettings(t))
			ticket := "SRE-F975-" + note
			commands := startFullPlan(t, r, ticket)
			for _, command := range commands {
				output := completeOutput(command)
				if command.Caller.Slot == "item.0" {
					output = map[string]any{"outcome": "failed", "items": []any{map[string]any{"key": "panel", "kind": "panel", "outcome": "failed", "note": note}},
						"cost": map[string]any{"renders": 0, "calls": 1}}
				}
				r.mustRespond(command, "ok", output, nil, mustTime(t, "2026-11-22T10:01:00Z"))
			}
			calls := r.takeCommands()
			if len(calls) != 1 || commandModule(calls[0]) != "ticket_note" {
				t.Fatalf("note calls = %v", sortedCommandModules(calls))
			}
			item := calls[0].Args["params"].(map[string]any)["items"].([]any)[0].(map[string]any)
			if item["id"] != "p-flow" || item["note"] != note || !strings.Contains(item["link"].(string), "http://127.0.0.1:3000/d/orders") {
				t.Fatalf("missing panel item = %#v", item)
			}
		})
	}
}
