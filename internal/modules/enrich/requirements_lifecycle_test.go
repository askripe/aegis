package enrich

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/celenv"
)

func ticketClosed(ticket, createdAt string) map[string]any {
	return map[string]any{"schema_version": 1, "ticket": ticket, "created_at": createdAt}
}

func cloneJSONValue(t *testing.T, value any) any {
	t.Helper()
	var clone any
	if err := json.Unmarshal(jsonBytes(t, value), &clone); err != nil {
		t.Fatal(err)
	}
	return normalizeIntegral(clone)
}

func TestENR12ClosedTickets(t *testing.T) {
	t.Run("repeat after closure", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		resolved := repeatEvent("SRE-5", "ticket-repeat:SRE-5:resolved", "2026-11-22T10:00:00Z")
		resolved["status"] = "resolved"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-5:resolved", resolved, mustTime(t, "2026-11-22T10:00:00Z"))
		r.mustDeliver("aegis.ticket.closed", "ticket-closed:SRE-5:42", ticketClosed("SRE-5", "2026-11-22T10:05:00Z"), mustTime(t, "2026-11-22T10:05:00Z"))
		if record := r.requireRecord("SRE-5"); record.State != "closed" || record.Data["status"] != "closed" {
			t.Fatalf("root did not close: %#v", record)
		}
		stale := repeatEvent("SRE-5", "ticket-repeat:SRE-5:stale", "2026-11-22T11:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-5:stale", stale, mustTime(t, "2026-11-22T11:00:00Z"))
		requireNoNewCommands(t, r)
		requireLogReason(t, r, "event dropped", "terminal_process")
	})

	t.Run("closure while slice runs finish", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-37")
		at := mustTime(t, "2026-11-22T10:30:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-37:1", repeatAt(t, "SRE-37", "ticket-repeat:SRE-37:1", at), at)
		commands := r.takeCommands()
		if len(commands) != 2 {
			t.Fatalf("slice calls = %v", sortedCommandModules(commands))
		}
		r.mustDeliver("aegis.ticket.closed", "ticket-closed:SRE-37:42", ticketClosed("SRE-37", "2026-11-22T10:31:00Z"), mustTime(t, "2026-11-22T10:31:00Z"))
		record := r.requireRecord("SRE-37")
		if record.State != "closing" || record.Data["status"] != "closing" {
			t.Fatalf("close finish state = %s", record.State)
		}
		for _, command := range commands {
			if record.Slots[command.Caller.Slot].Status != "armed" {
				t.Fatalf("finish cancelled slot %s", command.Caller.Slot)
			}
		}
		r.completeCommands(commands, mustTime(t, "2026-11-22T10:32:00Z"))
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
			t.Fatalf("closing note = %v", sortedCommandModules(note))
		}
		r.completeCommands(note, mustTime(t, "2026-11-22T10:33:00Z"))
		record = r.requireRecord("SRE-37")
		if record.State != "closed" || planFor(t, record, "slice-1")["outcome"] != "complete" {
			t.Fatalf("closed completed slice = %#v", record.Data)
		}
	})

	t.Run("closure while slice runs abandon", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		settings["defaults"].(map[string]any)["repeat"].(map[string]any)["on_closed"] = "abandon"
		r := newEnrichRig(t, settings)
		finishFullPlan(t, r, "SRE-38")
		at := mustTime(t, "2026-11-22T10:30:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-38:1", repeatAt(t, "SRE-38", "ticket-repeat:SRE-38:1", at), at)
		commands := r.takeCommands()
		r.mustDeliver("aegis.ticket.closed", "ticket-closed:SRE-38:42", ticketClosed("SRE-38", "2026-11-22T10:31:00Z"), mustTime(t, "2026-11-22T10:31:00Z"))
		record := r.requireRecord("SRE-38")
		if record.State != "closed" || planFor(t, record, "slice-1")["outcome"] != "abandoned_closed" {
			t.Fatalf("abandoned record = %#v", record.Data)
		}
		for _, command := range commands {
			if record.Slots[command.Caller.Slot].Status != "cancelled" {
				t.Fatalf("slot %s was not cancelled", command.Caller.Slot)
			}
		}
		requireNoNewCommands(t, r)
	})

	t.Run("cap abandoned on closure", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		settings["defaults"].(map[string]any)["repeat"].(map[string]any)["max_slices"] = 0
		settings["defaults"].(map[string]any)["repeat"].(map[string]any)["on_closed"] = "abandon"
		r := newEnrichRig(t, settings)
		finishFullPlan(t, r, "SRE-39")
		at := mustTime(t, "2026-11-22T10:30:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-39:cap", repeatAt(t, "SRE-39", "ticket-repeat:SRE-39:cap", at), at)
		planFor(t, r.requireRecord("SRE-39"), "cap")
		if commands := r.takeCommands(); len(commands) != 1 || commandModule(commands[0]) != "ticket_note" {
			t.Fatalf("cap setup calls = %v", sortedCommandModules(commands))
		}
		r.mustDeliver("aegis.ticket.closed", "ticket-closed:SRE-39:42", ticketClosed("SRE-39", "2026-11-22T10:31:00Z"), mustTime(t, "2026-11-22T10:31:00Z"))
		record := r.requireRecord("SRE-39")
		if record.State != "closed" || planFor(t, record, "cap")["outcome"] != "abandoned_closed" || record.Slots["note"].Status != "cancelled" {
			t.Fatalf("cap closure = %#v slots=%#v", record.Data, record.Slots)
		}
		requireNoNewCommands(t, r)
	})
}

func TestENR13ImmutablePlanInRootRecord(t *testing.T) {
	t.Run("settings changed mid-run", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		commands := startFullPlan(t, r, "SRE-40")
		settings := cloneSettings(t, testSettings())
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		family["items"].([]any)[0].(map[string]any)["panel"].(map[string]any)["title"] = "New title"
		r.restartWithSettings(settings, "R5")
		r.completeCommands(commands, mustTime(t, "2026-11-22T10:01:00Z"))
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("note calls = %v", sortedCommandModules(note))
		}
		params := note[0].Args["params"].(map[string]any)
		header := params["header"].(map[string]any)
		if header["settings_revision"] != "0123456789abcdefR4" {
			t.Fatalf("note revision = %v", header["settings_revision"])
		}
		items := params["items"].([]any)
		if items[0].(map[string]any)["title"] != "Flow" {
			t.Fatalf("frozen title = %v", items[0].(map[string]any)["title"])
		}
	})

	t.Run("plan is never rewritten", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-41")
		at := mustTime(t, "2026-11-22T10:30:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-41:1", repeatAt(t, "SRE-41", "ticket-repeat:SRE-41:1", at), at)
		before := cloneJSONValue(t, planFor(t, r.requireRecord("SRE-41"), "slice-1"))
		resolved := repeatAt(t, "SRE-41", "ticket-repeat:SRE-41:r", at.Add(time.Minute))
		resolved["status"] = "resolved"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-41:r", resolved, at.Add(time.Minute))
		after := cloneJSONValue(t, planFor(t, r.requireRecord("SRE-41"), "slice-1"))
		if !reflect.DeepEqual(before, after) {
			t.Fatalf("signal rewrote plan:\nbefore=%#v\nafter=%#v", before, after)
		}
		r.completePlan("SRE-41", at.Add(2*time.Minute))
		completed := planFor(t, r.requireRecord("SRE-41"), "slice-1")
		old := before.(map[string]any)
		for key, value := range old {
			if key == "outcome" {
				continue
			}
			if !jsonEquivalent(t, value, completed[key]) {
				t.Fatalf("plan field %s changed: %v -> %v", key, value, completed[key])
			}
		}
	})
}

func TestENR14FrozenWindow(t *testing.T) {
	t.Run("redelivered call uses same window", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.publisher.failNext = 1
		event := createdEvent("SRE-42")
		if err := r.deliver("aegis.ticket", "ticket-created:SRE-42", event, mustTime(t, "2026-11-22T10:00:00Z")); err == nil {
			t.Fatal("expected injected publication failure")
		}
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-42", event, mustTime(t, "2026-11-22T10:05:00Z"))
		plan := planFor(t, r.requireRecord("SRE-42"), "full")
		commands := r.takeCommands()
		if len(commands) != 5 {
			t.Fatalf("republished calls = %v", sortedCommandModules(commands))
		}
		for _, command := range commands {
			window := command.Args["window"].(map[string]any)
			if number64(window["from_ms"]) != number64(plan["from_ms"]) || number64(window["to_ms"]) != number64(plan["to_ms"]) {
				t.Fatalf("window changed on redelivery: %#v vs %#v", window, plan)
			}
		}
	})

	t.Run("window branches and clamp", func(t *testing.T) {
		for _, tc := range []struct {
			name, created string
			maxWindow     string
			wantFrom      string
			wantTo        string
		}{
			{name: "after branch", created: "2026-11-22T10:05:00Z", maxWindow: "24h", wantFrom: "2026-11-22T09:00:00Z", wantTo: "2026-11-22T10:15:00Z"},
			{name: "created branch", created: "2026-11-22T12:00:00Z", maxWindow: "24h", wantFrom: "2026-11-22T09:00:00Z", wantTo: "2026-11-22T12:00:00Z"},
			{name: "clamped", created: "2026-11-22T20:00:00Z", maxWindow: "1h", wantFrom: "2026-11-22T19:00:00Z", wantTo: "2026-11-22T20:00:00Z"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				settings := cloneSettings(t, testSettings())
				settings["defaults"].(map[string]any)["window"].(map[string]any)["max"] = tc.maxWindow
				r := newEnrichRig(t, settings)
				event := createdEvent("SRE-43")
				event["created_at"] = tc.created
				r.mustApplyStart("aegis.ticket", "ticket-created:SRE-43", "SRE-43", event, mustTime(t, tc.created))
				plan := planFor(t, r.requireRecord("SRE-43"), "full")
				if number64(plan["from_ms"]) != mustTime(t, tc.wantFrom).UnixMilli() || number64(plan["to_ms"]) != mustTime(t, tc.wantTo).UnixMilli() {
					t.Fatalf("window = %v..%v", time.UnixMilli(number64(plan["from_ms"])), time.UnixMilli(number64(plan["to_ms"])))
				}
			})
		}
	})
}

func TestENR15AttachmentNames(t *testing.T) {
	t.Run("same name across rearmed call", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.publisher.failNext = 1
		if err := r.deliver("aegis.ticket", "ticket-created:SRE-44", createdEvent("SRE-44"), mustTime(t, "2026-11-22T10:00:00Z")); err == nil {
			t.Fatal("expected publication failure")
		}
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-44", createdEvent("SRE-44"), mustTime(t, "2026-11-22T10:05:00Z"))
		record := r.requireRecord("SRE-44")
		plan := planFor(t, record, "full")
		items := plan["items"].([]any)
		item := items[0].(map[string]any)
		identity := fmt.Sprintf("%s:full:%s:%d:%d", record.Data["instance"], item["id"], number64(item["from_ms"]), number64(item["to_ms"]))
		want := "aegis-" + celenv.Hex16(identity) + "-p-flow.png"
		if item["attachment"] != want {
			t.Fatalf("plan attachment = %v, independently computed %s", item["attachment"], want)
		}
		commands := r.takeCommands()
		panel := commandBySlot(commands, "item.0")
		got := panel.Args["params"].(map[string]any)["attachment"]
		if got != want {
			t.Fatalf("attachment = %v, want %v", got, want)
		}
	})

	t.Run("same panel in two comparisons", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		items := family["items"].([]any)
		items = append(items, map[string]any{"id": "cmp-1h", "compare": map[string]any{"offset": "1h", "items": []any{"p-flow"}}})
		family["items"] = items
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-45")
		record := r.requireRecord("SRE-45")
		names := []string{}
		for _, command := range commands {
			if commandModule(command) != "compare_past_period" {
				continue
			}
			params := command.Args["params"].(map[string]any)
			for _, raw := range params["items"].([]any) {
				item := raw.(map[string]any)
				if item["id"] == "p-flow" {
					name := item["attachment"].(string)
					names = append(names, name)
					window := command.Args["window"].(map[string]any)
					offset := number64(params["offset_ms"])
					from := number64(window["from_ms"]) - offset
					to := number64(window["to_ms"]) - offset
					identity := fmt.Sprintf("%s:full:p-flow:%d:%d", record.Data["instance"], from, to)
					want := "aegis-" + celenv.Hex16(identity) + "-p-flow.png"
					if name != want {
						t.Fatalf("shifted comparison attachment = %s, independently computed %s", name, want)
					}
				}
			}
		}
		if len(names) != 2 || names[0] == names[1] {
			t.Fatalf("comparison names = %#v", names)
		}
		for _, name := range names {
			if !strings.HasSuffix(name, "-p-flow.png") {
				t.Fatalf("comparison name %s has wrong suffix", name)
			}
		}
	})

	t.Run("render budget degrades later panel", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		settings["defaults"].(map[string]any)["limits"].(map[string]any)["max_renders_total"] = 1
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		family["items"] = []any{
			map[string]any{"id": "p-one", "panel": map[string]any{"dashboard": "orders", "title": "One"}},
			map[string]any{"id": "p-two", "panel": map[string]any{"dashboard": "orders", "title": "Two"}},
		}
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-46")
		if len(commands) != 1 || commandModule(commands[0]) != "context_alert" {
			t.Fatalf("budget calls = %v", sortedCommandModules(commands))
		}
		record := r.requireRecord("SRE-46")
		if number64(record.Data["renders"]) != 1 {
			t.Fatalf("render count = %v", record.Data["renders"])
		}
		items := planFor(t, record, "full")["items"].([]any)
		if _, exists := items[1].(map[string]any)["initial"]; exists {
			t.Fatalf("budget result leaked into immutable plan item: %#v", items[1])
		}
		pending := requirePendingItem(t, record, "p-two")
		if pending["code"] != "budget_exceeded" {
			t.Fatalf("second panel pending result = %#v", pending)
		}
		// F-973: the reservation is replaced by the renders the module reports.
		r.mustRespond(commands[0], "ok", completeOutput(commands[0]), nil, mustTime(t, "2026-11-22T10:01:00Z"))
		if got := number64(r.requireRecord("SRE-46").Data["renders"]); got != 1 {
			t.Fatalf("render count after the issued render = %d, want 1", got)
		}
	})
	// F-973 (ENR-15): data.renders counts the renders issued. A panel whose
	// resolve fails issues no render, so its reservation is released and a
	// later slice's panel still gets a render.
	t.Run("failed resolve issues no render and leaves renders unchanged", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		settings["defaults"].(map[string]any)["limits"].(map[string]any)["max_renders_total"] = 1
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		family["items"] = []any{map[string]any{"id": "p-one", "panel": map[string]any{"dashboard": "orders", "title": "One"}}}
		family["repeat"].(map[string]any)["items"] = family["items"]
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-F973")
		if len(commands) != 1 || number64(r.requireRecord("SRE-F973").Data["renders"]) != 1 {
			t.Fatalf("reservation: calls %v renders %v", sortedCommandModules(commands), r.requireRecord("SRE-F973").Data["renders"])
		}
		failed := map[string]any{"outcome": "failed", "items": []any{map[string]any{"key": "panel", "kind": "panel", "outcome": "failed", "note": "panel_not_found"}},
			"cost": map[string]any{"renders": 0, "calls": 1}}
		r.mustRespond(commands[0], "ok", failed, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		record := r.requireRecord("SRE-F973")
		if got := number64(record.Data["renders"]); got != 0 {
			t.Fatalf("render count after a failed resolve = %d, want 0", got)
		}
		requireNoNewCommands(t, r)
		at := mustTime(t, "2026-11-22T11:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-F973:1", repeatAt(t, "SRE-F973", "ticket-repeat:SRE-F973:1", at), at)
		record = r.requireRecord("SRE-F973")
		requireDecision(t, record, "started", "")
		slice := r.takeCommands()
		if len(slice) != 1 || commandModule(slice[0]) != "context_alert" {
			t.Fatalf("slice calls = %v", sortedCommandModules(slice))
		}
		if _, exists := record.Data["pending"].(map[string]any)["p-one"]; exists {
			t.Fatalf("slice panel degraded although no render was issued: %#v", record.Data["pending"])
		}
	})
	// F-1099 (owner answer E-66 to blocker F-1029, option (a) of D-194, P-125):
	// a render slot cancelled by the waiting skip keeps its reservation in
	// data.renders, through the other item's result and the note.
	t.Run("slot cancelled by the waiting skip keeps its reservation", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-F1099W")
		if got := number64(r.requireRecord("SRE-F1099W").Data["renders"]); got != 1 {
			t.Fatalf("reservation = %d, want 1", got)
		}
		r.sendWaiting(commandBySlot(commands, "item.0"), mustTime(t, "2026-11-22T10:09:00Z"), mustTime(t, "2026-11-22T10:00:00Z"), 1)
		record := r.requireRecord("SRE-F1099W")
		if record.Slots["item.0"].Status != "cancelled" {
			t.Fatalf("render slot = %#v", record.Slots["item.0"])
		}
		if got := number64(record.Data["renders"]); got != 1 {
			t.Fatalf("render count after the waiting skip = %d, want the reservation 1", got)
		}
		query := commandBySlot(commands, "item.1")
		r.mustRespond(query, "ok", completeOutput(query), nil, mustTime(t, "2026-11-22T10:01:00Z"))
		if got := number64(r.requireRecord("SRE-F1099W").Data["renders"]); got != 1 {
			t.Fatalf("render count after the query result = %d, want 1", got)
		}
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
			t.Fatalf("note calls = %v", sortedCommandModules(note))
		}
		r.completeCommands(note, mustTime(t, "2026-11-22T10:02:00Z"))
		record = r.requireRecord("SRE-F1099W")
		if planFor(t, record, "full")["outcome"] == nil {
			t.Fatalf("plan not finished: %#v", record.Data)
		}
		if got := number64(record.Data["renders"]); got != 1 {
			t.Fatalf("render count after the note = %d, want 1", got)
		}
	})
	// F-1099 (owner answer E-66 to blocker F-1029, option (a) of D-194, P-125):
	// a render slot cancelled by close (repeat.on_closed abandon) keeps its
	// reservation.
	t.Run("slot cancelled by close keeps its reservation", func(t *testing.T) {
		settings := twoItemSettings(t)
		settings["defaults"].(map[string]any)["repeat"].(map[string]any)["on_closed"] = "abandon"
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-F1099C")
		if got := number64(r.requireRecord("SRE-F1099C").Data["renders"]); got != 1 {
			t.Fatalf("reservation = %d, want 1", got)
		}
		r.mustDeliver("aegis.ticket.closed", "ticket-closed:SRE-F1099C:42", ticketClosed("SRE-F1099C", "2026-11-22T10:01:00Z"), mustTime(t, "2026-11-22T10:01:00Z"))
		record := r.requireRecord("SRE-F1099C")
		if record.State != "closed" || planFor(t, record, "full")["outcome"] != "abandoned_closed" {
			t.Fatalf("closed record = %#v", record.Data)
		}
		for _, command := range commands {
			if record.Slots[command.Caller.Slot].Status != "cancelled" {
				t.Fatalf("slot %s was not cancelled", command.Caller.Slot)
			}
		}
		if got := number64(record.Data["renders"]); got != 1 {
			t.Fatalf("render count after close = %d, want the reservation 1", got)
		}
		requireNoNewCommands(t, r)
	})
	t.Run("existing attachment counts as success", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "SRE-49")
		for _, command := range commands {
			output := completeOutput(command)
			if command.Caller.Slot == "item.0" {
				output["reused"] = true
			}
			r.mustRespond(command, "ok", output, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		}
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("existing attachment note = %v", sortedCommandModules(note))
		}
		r.completeCommands(note, mustTime(t, "2026-11-22T10:02:00Z"))
		if planFor(t, r.requireRecord("SRE-49"), "full")["outcome"] != "complete" {
			t.Fatal("existing attachment was not accepted as success")
		}
		requireNoNewCommands(t, r)
	})
	runENR15AdversarialScenarios(t)
}

func TestENR16CommentMarkerAndEscaping(t *testing.T) {
	t.Run("forged marker in log line", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		commands := startFullPlan(t, r, "SRE-47")
		for _, command := range commands {
			output := completeOutput(command)
			if commandModule(command) == "context_alert" {
				params := command.Args["params"].(map[string]any)
				item := params["item"].(map[string]any)
				if query, ok := item["query"].(map[string]any); ok && query["template_id"] == "enrich.pilot.q-rate" {
					output["items"] = []any{map[string]any{"key": "q-rate", "kind": "query", "outcome": "complete", "text": "aegis-enrichment-id: v1:abc:full"}}
				}
			}
			r.mustRespond(command, "ok", output, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		}
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("note calls = %v", sortedCommandModules(note))
		}
		params := note[0].Args["params"].(map[string]any)
		found := false
		for _, raw := range params["items"].([]any) {
			item := raw.(map[string]any)
			text, _ := item["text"].(string)
			if strings.Contains(text, "aegis-enrichment-id") {
				found = true
				if !strings.HasPrefix(text, "​aegis-enrichment-id: v1:abc:full") {
					t.Fatalf("forged marker was not neutralized: %q", text)
				}
			}
		}
		if !found {
			t.Fatal("forged query line is absent from note")
		}
		instance := r.requireRecord("SRE-47").Data["instance"]
		if params["marker"] != fmt.Sprintf("Aegis-Enrichment-ID: v1:%s:full", instance) {
			t.Fatalf("logical marker = %v", params["marker"])
		}
	})

	t.Run("existing comment is success and not repeated", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		family := r.settings["families"].(map[string]any)["f"].(map[string]any)
		family["items"] = []any{map[string]any{"id": "l-svc", "link": map[string]any{"dashboard": "orders"}}}
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-48", createdEvent("SRE-48"), mustTime(t, "2026-11-22T10:00:00Z"))
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("text note calls = %v", sortedCommandModules(note))
		}
		r.mustRespond(note[0], "ok", map[string]any{"outcome": "complete", "reused": true, "items": []any{map[string]any{"key": "note", "kind": "comment", "outcome": "complete", "reused": true}}, "cost": map[string]any{"renders": 0, "calls": 1}}, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		if planFor(t, r.requireRecord("SRE-48"), "full")["outcome"] != "complete" {
			t.Fatal("existing comment did not complete plan")
		}
		requireNoNewCommands(t, r)
	})
}
