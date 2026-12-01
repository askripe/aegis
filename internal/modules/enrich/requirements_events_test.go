package enrich

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/celenv"
)

func TestENR02TriggerEventsAndFields(t *testing.T) {
	t.Run("valid created event", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-1", createdEvent("OPS-1"), mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("OPS-1")
		want := celenv.Hex16("enr:v1:ticket-created:OPS-1")
		if record.Data["instance"] != want {
			t.Fatalf("instance = %v, want %s", record.Data["instance"], want)
		}
	})

	t.Run("malformed event", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := createdEvent("OPS-2")
		delete(event, "starts_at")
		r.mustApplyStart("aegis.ticket", "ticket-created:OPS-2", "OPS-2", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("OPS-2")
		requireDecision(t, record, "rejected", "bad_event")
		if len(record.Data["plans"].(map[string]any)) != 0 || number64(record.Data["slices"]) != 0 || number64(record.Data["last_anchor_ms"]) != 0 {
			t.Fatalf("malformed event changed plan state: %#v", record.Data)
		}
		requireNoNewCommands(t, r)
	})

	t.Run("no labels_truncated field", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := createdEvent("OPS-8")
		delete(event, "labels_truncated")
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-8", event, mustTime(t, "2026-11-22T10:00:00Z"))
		requireDecision(t, r.requireRecord("OPS-8"), "started", "")
		if len(r.takeCommands()) != 5 {
			t.Fatal("complete event without labels_truncated was rejected")
		}
	})

	t.Run("refresh by command", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "OPS-12")
		admitAndFinishSlice(t, r, "OPS-12", "ticket-repeat:OPS-12:1", mustTime(t, "2026-11-22T10:40:00Z"), "slice-1")
		admitAndFinishSlice(t, r, "OPS-12", "ticket-repeat:OPS-12:2", mustTime(t, "2026-11-22T11:10:00Z"), "slice-2")
		at := mustTime(t, "2026-11-22T11:40:00Z")
		r.mustDeliver("aegis.enrich.refresh", "sig:refresh:OPS-12", map[string]any{"ticket": "OPS-12", "by": "ivanov"}, at)
		plan := planFor(t, r.requireRecord("OPS-12"), "slice-3")
		if number64(plan["anchor_ms"]) != at.UnixMilli() {
			t.Fatalf("refresh anchor = %v, want %d", plan["anchor_ms"], at.UnixMilli())
		}
	})

	t.Run("refresh without root", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.mustDeliver("aegis.enrich.refresh", "sig:refresh:OPS-99", map[string]any{"ticket": "OPS-99", "by": "ivanov"}, time.Now())
		if r.record("OPS-99") != nil {
			t.Fatal("refresh created a root")
		}
		requireNoNewCommands(t, r)
		requireLogReason(t, r, "event dropped", "no_process")
	})

	t.Run("repeat without snoozed member", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("OPS-14", "ticket-repeat:OPS-14:1", "2026-11-22T10:00:00Z")
		delete(event, "snoozed")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-14:1", event, mustTime(t, "2026-11-22T10:00:00Z"))
		planFor(t, r.requireRecord("OPS-14"), "full")
	})

	t.Run("required fields and types", func(t *testing.T) {
		required := []string{"schema_version", "ticket", "link", "episode", "alertname", "labels", "starts_at", "runbook_url", "created_at"}
		for _, field := range required {
			t.Run("missing "+field, func(t *testing.T) {
				r := newEnrichRig(t, testSettings())
				event := createdEvent("OPS-2")
				delete(event, field)
				r.mustApplyStart("aegis.ticket", "ticket-created:OPS-2", "OPS-2", event, mustTime(t, "2026-11-22T10:00:00Z"))
				requireDecision(t, r.requireRecord("OPS-2"), "rejected", "bad_event")
				requireNoNewCommands(t, r)
			})
		}
		for _, field := range required {
			t.Run("wrong type "+field, func(t *testing.T) {
				r := newEnrichRig(t, testSettings())
				event := createdEvent("OPS-2")
				event[field] = []any{"wrong"}
				r.mustApplyStart("aegis.ticket", "ticket-created:OPS-2", "OPS-2", event, mustTime(t, "2026-11-22T10:00:00Z"))
				requireDecision(t, r.requireRecord("OPS-2"), "rejected", "bad_event")
				requireNoNewCommands(t, r)
			})
		}
		for name, mutate := range map[string]func(map[string]any){
			"schema version":        func(e map[string]any) { e["schema_version"] = 2 },
			"labels truncated type": func(e map[string]any) { e["labels_truncated"] = "false" },
			"snoozed type":          func(e map[string]any) { e["status"] = "firing"; e["snoozed"] = "false" },
			"missing repeat status": func(e map[string]any) {},
		} {
			t.Run(name, func(t *testing.T) {
				r := newEnrichRig(t, testSettings())
				event := createdEvent("OPS-2")
				mutate(event)
				subject := "aegis.ticket"
				if name == "snoozed type" || name == "missing repeat status" {
					subject = "aegis.ticket.repeat"
				}
				r.mustApplyStart(subject, "ticket-created:OPS-2", "OPS-2", event, mustTime(t, "2026-11-22T10:00:00Z"))
				requireDecision(t, r.requireRecord("OPS-2"), "rejected", "bad_event")
				requireNoNewCommands(t, r)
			})
		}
	})
}

func TestENR03RepeatCandidates(t *testing.T) {
	t.Run("snoozed repeat", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("OPS-15", "ticket-repeat:OPS-15:1", "2026-11-22T10:00:00Z")
		event["snoozed"] = true
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-15:1", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("OPS-15")
		requireDecision(t, record, "skipped", "snoozed")
		requireLogReason(t, r, "process transition", "snoozed")
		if len(record.Data["plans"].(map[string]any)) != 0 || number64(record.Data["slices"]) != 0 || number64(record.Data["last_anchor_ms"]) != 0 || number64(record.Data["suppressed"]) != 0 {
			t.Fatalf("snoozed repeat changed state: %#v", record.Data)
		}
		requireNoNewCommands(t, r)
	})

	t.Run("repeat overtakes created", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("OPS-3", "ticket-repeat:OPS-3:1", "2026-11-22T10:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-3:1", event, mustTime(t, "2026-11-22T10:00:00Z"))
		planFor(t, r.requireRecord("OPS-3"), "full")
		if len(r.takeCommands()) != 5 {
			t.Fatal("overtaking repeat did not run full plan")
		}
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-3", createdEvent("OPS-3"), mustTime(t, "2026-11-22T10:00:00Z"))
		requireNoNewCommands(t, r)
	})

	t.Run("resolved notification on open link", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "OPS-4")
		for i, at := range []string{"2026-11-22T10:10:00Z", "2026-11-22T10:20:00Z"} {
			event := repeatEvent("OPS-4", fmt.Sprintf("ticket-repeat:OPS-4:%d", i), at)
			r.mustDeliver("aegis.ticket.repeat", fmt.Sprintf("ticket-repeat:OPS-4:%d", i), event, mustTime(t, at))
		}
		before := r.requireRecord("OPS-4")
		if number64(before.Data["suppressed"]) != 2 {
			t.Fatalf("setup suppressed = %v", before.Data["suppressed"])
		}
		event := repeatEvent("OPS-4", "ticket-repeat:OPS-4:resolved", "2026-11-22T10:25:00Z")
		event["status"] = "resolved"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-4:resolved", event, mustTime(t, "2026-11-22T10:25:00Z"))
		after := r.requireRecord("OPS-4")
		requireDecision(t, after, "skipped", "resolved_notification")
		if number64(after.Data["suppressed"]) != 2 || after.Data["slices"] != before.Data["slices"] || after.Data["last_anchor_ms"] != before.Data["last_anchor_ms"] {
			t.Fatalf("resolved repeat changed counters: %#v", after.Data)
		}
	})

	t.Run("resolved repeat first then created", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("OPS-9", "ticket-repeat:OPS-9:resolved", "2026-11-22T10:00:00Z")
		event["status"] = "resolved"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-9:resolved", event, mustTime(t, "2026-11-22T10:00:00Z"))
		if len(r.requireRecord("OPS-9").Data["plans"].(map[string]any)) != 0 {
			t.Fatal("resolved repeat wrote a plan")
		}
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-9", createdEvent("OPS-9"), mustTime(t, "2026-11-22T10:00:00Z"))
		planFor(t, r.requireRecord("OPS-9"), "full")
	})

	t.Run("legacy ticket and later repeat", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("OPS-11", "ticket-repeat:OPS-11:1", "2026-11-22T13:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-11:1", event, mustTime(t, "2026-11-22T13:00:00Z"))
		record := r.requireRecord("OPS-11")
		requireDecision(t, record, "skipped", "legacy")
		if record.Data["legacy"] != true || len(record.Data["plans"].(map[string]any)) != 0 {
			t.Fatalf("legacy root = %#v", record.Data)
		}
		requireNoNewCommands(t, r)
		later := repeatEvent("OPS-11", "ticket-repeat:OPS-11:2", "2026-11-22T14:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-11:2", later, mustTime(t, "2026-11-22T14:00:00Z"))
		requireDecision(t, r.requireRecord("OPS-11"), "skipped", "legacy")
		if len(r.requireRecord("OPS-11").Data["plans"].(map[string]any)) != 0 {
			t.Fatal("legacy repeat wrote a slice")
		}
	})

	t.Run("inclusive first firing age boundary", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("OPS-16", "ticket-repeat:OPS-16:1", "2026-11-22T11:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-16:1", event, mustTime(t, "2026-11-22T11:00:00Z"))
		planFor(t, r.requireRecord("OPS-16"), "full")
	})

	t.Run("firing repeat restarts expired root", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.seedRecord("OPS-13", "open", "expired", map[string]any{"slices": 5, "cap_posted": true}, nil)
		event := repeatEvent("OPS-13", "ticket-repeat:OPS-13:new", "2026-11-28T10:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-13:new", event, mustTime(t, "2026-11-28T10:00:00Z"))
		record := r.requireRecord("OPS-13")
		planFor(t, record, "full")
		requireDecision(t, record, "started", "")
		if number64(record.Data["slices"]) != 0 || record.Data["cap_posted"] != false {
			t.Fatalf("expired root counters were retained: %#v", record.Data)
		}
	})
}

func TestENR04ProfileSelection(t *testing.T) {
	t.Run("unmapped alert is silent", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := createdEvent("OPS-17")
		event["alertname"] = "DiskFull"
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-17", event, mustTime(t, "2026-11-22T10:00:00Z"))
		requireDecision(t, r.requireRecord("OPS-17"), "skipped", "no_profile")
		requireNoNewCommands(t, r)
	})

	t.Run("first match and label conjunction", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		profiles := settings["profiles"].([]any)
		first := cloneSettings(t, settings)["profiles"].([]any)[0].(map[string]any)
		first["name"] = "first"
		first["match"] = []any{map[string]any{"alertnames": []any{"Latency"}, "labels": map[string]any{"team": "example"}}}
		second := cloneSettings(t, settings)["profiles"].([]any)[0].(map[string]any)
		second["name"] = "second"
		second["match"] = []any{map[string]any{"alertnames": []any{"Latency"}}}
		settings["profiles"] = []any{first, second}
		r := newEnrichRig(t, settings)
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-18", createdEvent("OPS-18"), mustTime(t, "2026-11-22T10:00:00Z"))
		if r.requireRecord("OPS-18").Data["profile"] != "first" {
			t.Fatalf("profile = %v", r.requireRecord("OPS-18").Data["profile"])
		}
		_ = profiles
	})

	t.Run("stored profile reused after match order change", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "OPS-19")
		settings := cloneSettings(t, testSettings())
		profile := settings["profiles"].([]any)[0].(map[string]any)
		profile["match"] = []any{map[string]any{"alertnames": []any{"Other"}}}
		r.restartWithSettings(settings, "R5")
		event := repeatEvent("OPS-19", "ticket-repeat:OPS-19:1", "2026-11-22T10:40:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-19:1", event, mustTime(t, "2026-11-22T10:40:00Z"))
		planFor(t, r.requireRecord("OPS-19"), "slice-1")
	})

	t.Run("disabled or deleted stored profile", func(t *testing.T) {
		for _, mode := range []string{"disabled", "deleted"} {
			t.Run(mode, func(t *testing.T) {
				r := newEnrichRig(t, testSettings())
				finishFullPlan(t, r, "OPS-20")
				settings := cloneSettings(t, testSettings())
				if mode == "disabled" {
					settings["profiles"].([]any)[0].(map[string]any)["enabled"] = false
				} else {
					settings["profiles"] = []any{}
				}
				r.restartWithSettings(settings, "R5")
				event := repeatEvent("OPS-20", "ticket-repeat:OPS-20:"+mode, "2026-11-22T10:40:00Z")
				r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-20:"+mode, event, mustTime(t, "2026-11-22T10:40:00Z"))
				requireDecision(t, r.requireRecord("OPS-20"), "skipped", "disabled")
				requireNoNewCommands(t, r)
			})
		}
	})
}

func TestENR05EnvironmentScopePerEvent(t *testing.T) {
	t.Run("demo alert queries only", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := createdEvent("OPS-21")
		labels := event["labels"].(map[string]any)
		labels["kubernetes_cluster_name"] = "example-secondary"
		labels["namespace"] = "demo"
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-21", event, mustTime(t, "2026-11-22T10:00:00Z"))
		plan := planFor(t, r.requireRecord("OPS-21"), "full")
		if plan["variant"] != "queries_only" {
			t.Fatalf("variant = %v", plan["variant"])
		}
		for _, command := range r.takeCommands() {
			if commandModule(command) == "compare_past_period" {
				t.Fatal("comparison render was called out of scope")
			}
			params := command.Args["params"].(map[string]any)
			if params["attachment"] != nil && params["attachment"] != "" {
				t.Fatalf("panel attachment out of scope: %#v", params)
			}
		}
		for _, id := range planItemIDs(plan) {
			if id == "p-flow" || id == "cmp" {
				t.Fatalf("out-of-scope item %s was planned", id)
			}
		}
	})

	t.Run("demo full then prod repeat", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := createdEvent("OPS-22")
		event["labels"].(map[string]any)["namespace"] = "demo"
		event["labels"].(map[string]any)["kubernetes_cluster_name"] = "example-secondary"
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-22", event, mustTime(t, "2026-11-22T10:00:00Z"))
		r.completePlan("OPS-22", mustTime(t, "2026-11-22T10:01:00Z"))
		repeat := repeatEvent("OPS-22", "ticket-repeat:OPS-22:1", "2026-11-22T10:40:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-22:1", repeat, mustTime(t, "2026-11-22T10:40:00Z"))
		plan := planFor(t, r.requireRecord("OPS-22"), "slice-1")
		if plan["variant"] != "full" {
			t.Fatalf("repeat variant = %v", plan["variant"])
		}
		commands := r.takeCommands()
		if len(commands) != 2 || commandModule(commands[0]) != "context_alert" || commandModule(commands[1]) != "snapshot_active_alerts" {
			t.Fatalf("repeat calls = %v", sortedCommandModules(commands))
		}
	})

	t.Run("pilot text and links mode", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		settings["render"].(map[string]any)["mode"] = "disabled"
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		family["items"] = []any{map[string]any{"id": "p-flow", "panel": map[string]any{"dashboard": "orders", "title": "Flow"}}}
		family["repeat"].(map[string]any)["items"] = family["items"]
		r := newEnrichRig(t, settings)
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-23", createdEvent("OPS-23"), mustTime(t, "2026-11-22T10:00:00Z"))
		commands := r.takeCommands()
		if len(commands) != 1 || commandModule(commands[0]) != "ticket_note" {
			t.Fatalf("text-only calls = %v; result=%#v logs=%s", sortedCommandModules(commands), r.requireRecord("OPS-23").Result, r.logs.String())
		}
		params := commands[0].Args["params"].(map[string]any)
		items := params["items"].([]any)
		if len(items) != 1 || items[0].(map[string]any)["title"] != "Flow" {
			t.Fatalf("text items = %#v", items)
		}
		item := items[0].(map[string]any)
		if item["text"] != "" || !strings.Contains(item["link"].(string), "http://127.0.0.1:3000/d/orders") {
			t.Fatalf("dashboard text item = %#v", item)
		}
	})

	t.Run("dashboard variables omit cluster", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.mustDeliver("aegis.ticket", "ticket-created:OPS-24", createdEvent("OPS-24"), mustTime(t, "2026-11-22T10:00:00Z"))
		for _, command := range r.takeCommands() {
			params := command.Args["params"].(map[string]any)
			if vars, ok := params["vars"].(map[string]any); ok {
				if _, exists := vars["cluster"]; exists {
					t.Fatal("cluster dashboard variable was emitted")
				}
				if _, exists := vars["kubernetes_cluster_name"]; exists {
					t.Fatal("cluster-named dashboard variable was emitted")
				}
			}
		}
	})
	runENR05AdversarialScenarios(t)
}

// TestF1007NonTimestampStringIsIllTyped checks ENR-2. An invalid starts_at or created_at string
// is rejected before planning or calling targets.
func TestF1007NonTimestampStringIsIllTyped(t *testing.T) {
	at := mustTime(t, "2026-11-22T10:00:00Z")
	for _, field := range []string{"starts_at", "created_at"} {
		for _, bad := range []string{"", "yesterday", "2026-11-22", "1764000000", "2026-11-22 10:00:00Z"} {
			t.Run("created "+field+" "+bad, func(t *testing.T) {
				r := newEnrichRig(t, testSettings())
				event := createdEvent("OPS-F1007")
				event[field] = bad
				r.mustApplyStart("aegis.ticket", "ticket-created:OPS-F1007", "OPS-F1007", event, at)
				record := r.requireRecord("OPS-F1007")
				requireDecision(t, record, "rejected", "bad_event")
				if record.Status == "failed" || len(record.Data["plans"].(map[string]any)) != 0 {
					t.Fatalf("rejected event changed the root: status %q data %#v", record.Status, record.Data)
				}
				requireNoNewCommands(t, r)
				r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-F1007:1", repeatAt(t, "OPS-F1007", "ticket-repeat:OPS-F1007:1", at.Add(time.Minute)), at.Add(time.Minute))
				record = r.requireRecord("OPS-F1007")
				requireDecision(t, record, "started", "")
				planFor(t, record, "full")
			})
		}
	}
	t.Run("repeat with a non-timestamp starts_at leaves the plan and counters", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.mustApplyStart("aegis.ticket", "ticket-created:OPS-F1008", "OPS-F1008", createdEvent("OPS-F1008"), at)
		r.completePlan("OPS-F1008", at.Add(time.Minute))
		before := cloneJSONValue(t, r.requireRecord("OPS-F1008").Data)
		event := repeatAt(t, "OPS-F1008", "ticket-repeat:OPS-F1008:1", at.Add(time.Hour))
		event["starts_at"] = "yesterday"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-F1008:1", event, at.Add(time.Hour))
		record := r.requireRecord("OPS-F1008")
		requireDecision(t, record, "rejected", "bad_event")
		for _, name := range []string{"plans", "slices", "last_anchor_ms", "suppressed", "renders"} {
			if !jsonEquivalent(t, before.(map[string]any)[name], record.Data[name]) {
				t.Fatalf("%s changed by the rejected repeat: %#v -> %#v", name, before.(map[string]any)[name], record.Data[name])
			}
		}
		requireNoNewCommands(t, r)
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-F1008:2", repeatAt(t, "OPS-F1008", "ticket-repeat:OPS-F1008:2", at.Add(2*time.Hour)), at.Add(2*time.Hour))
		record = r.requireRecord("OPS-F1008")
		requireDecision(t, record, "started", "")
		planFor(t, record, "slice-1")
	})
}
