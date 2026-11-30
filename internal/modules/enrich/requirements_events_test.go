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
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-1", createdEvent("SRE-1"), mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("SRE-1")
		want := celenv.Hex16("enr:v1:ticket-created:SRE-1")
		if record.Data["instance"] != want {
			t.Fatalf("instance = %v, want %s", record.Data["instance"], want)
		}
	})

	t.Run("malformed event", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := createdEvent("SRE-2")
		delete(event, "starts_at")
		r.mustApplyStart("aegis.ticket", "ticket-created:SRE-2", "SRE-2", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("SRE-2")
		requireDecision(t, record, "rejected", "bad_event")
		if len(record.Data["plans"].(map[string]any)) != 0 || number64(record.Data["slices"]) != 0 || number64(record.Data["last_anchor_ms"]) != 0 {
			t.Fatalf("malformed event changed plan state: %#v", record.Data)
		}
		requireNoNewCommands(t, r)
	})

	t.Run("no labels_truncated field", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := createdEvent("SRE-8")
		delete(event, "labels_truncated")
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-8", event, mustTime(t, "2026-11-22T10:00:00Z"))
		requireDecision(t, r.requireRecord("SRE-8"), "started", "")
		if len(r.takeCommands()) != 5 {
			t.Fatal("complete event without labels_truncated was rejected")
		}
	})

	t.Run("refresh by command", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-12")
		admitAndFinishSlice(t, r, "SRE-12", "ticket-repeat:SRE-12:1", mustTime(t, "2026-11-22T10:40:00Z"), "slice-1")
		admitAndFinishSlice(t, r, "SRE-12", "ticket-repeat:SRE-12:2", mustTime(t, "2026-11-22T11:10:00Z"), "slice-2")
		at := mustTime(t, "2026-11-22T11:40:00Z")
		r.mustDeliver("aegis.enrich.refresh", "sig:refresh:SRE-12", map[string]any{"ticket": "SRE-12", "by": "ivanov"}, at)
		plan := planFor(t, r.requireRecord("SRE-12"), "slice-3")
		if number64(plan["anchor_ms"]) != at.UnixMilli() {
			t.Fatalf("refresh anchor = %v, want %d", plan["anchor_ms"], at.UnixMilli())
		}
	})

	t.Run("refresh without root", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.mustDeliver("aegis.enrich.refresh", "sig:refresh:SRE-99", map[string]any{"ticket": "SRE-99", "by": "ivanov"}, time.Now())
		if r.record("SRE-99") != nil {
			t.Fatal("refresh created a root")
		}
		requireNoNewCommands(t, r)
		requireLogReason(t, r, "event dropped", "no_process")
	})

	t.Run("repeat without snoozed member", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("SRE-14", "ticket-repeat:SRE-14:1", "2026-11-22T10:00:00Z")
		delete(event, "snoozed")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-14:1", event, mustTime(t, "2026-11-22T10:00:00Z"))
		planFor(t, r.requireRecord("SRE-14"), "full")
	})

	t.Run("required fields and types", func(t *testing.T) {
		required := []string{"schema_version", "ticket", "link", "episode", "alertname", "labels", "starts_at", "runbook_url", "created_at"}
		for _, field := range required {
			t.Run("missing "+field, func(t *testing.T) {
				r := newEnrichRig(t, testSettings())
				event := createdEvent("SRE-2")
				delete(event, field)
				r.mustApplyStart("aegis.ticket", "ticket-created:SRE-2", "SRE-2", event, mustTime(t, "2026-11-22T10:00:00Z"))
				requireDecision(t, r.requireRecord("SRE-2"), "rejected", "bad_event")
				requireNoNewCommands(t, r)
			})
		}
		for _, field := range required {
			t.Run("wrong type "+field, func(t *testing.T) {
				r := newEnrichRig(t, testSettings())
				event := createdEvent("SRE-2")
				event[field] = []any{"wrong"}
				r.mustApplyStart("aegis.ticket", "ticket-created:SRE-2", "SRE-2", event, mustTime(t, "2026-11-22T10:00:00Z"))
				requireDecision(t, r.requireRecord("SRE-2"), "rejected", "bad_event")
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
				event := createdEvent("SRE-2")
				mutate(event)
				subject := "aegis.ticket"
				if name == "snoozed type" || name == "missing repeat status" {
					subject = "aegis.ticket.repeat"
				}
				r.mustApplyStart(subject, "ticket-created:SRE-2", "SRE-2", event, mustTime(t, "2026-11-22T10:00:00Z"))
				requireDecision(t, r.requireRecord("SRE-2"), "rejected", "bad_event")
				requireNoNewCommands(t, r)
			})
		}
	})
}

func TestENR03RepeatCandidates(t *testing.T) {
	t.Run("snoozed repeat", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("SRE-15", "ticket-repeat:SRE-15:1", "2026-11-22T10:00:00Z")
		event["snoozed"] = true
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-15:1", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("SRE-15")
		requireDecision(t, record, "skipped", "snoozed")
		if len(record.Data["plans"].(map[string]any)) != 0 || number64(record.Data["slices"]) != 0 || number64(record.Data["last_anchor_ms"]) != 0 || number64(record.Data["suppressed"]) != 0 {
			t.Fatalf("snoozed repeat changed state: %#v", record.Data)
		}
		requireNoNewCommands(t, r)
	})

	t.Run("repeat overtakes created", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("SRE-3", "ticket-repeat:SRE-3:1", "2026-11-22T10:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-3:1", event, mustTime(t, "2026-11-22T10:00:00Z"))
		planFor(t, r.requireRecord("SRE-3"), "full")
		if len(r.takeCommands()) != 5 {
			t.Fatal("overtaking repeat did not run full plan")
		}
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-3", createdEvent("SRE-3"), mustTime(t, "2026-11-22T10:00:00Z"))
		requireNoNewCommands(t, r)
	})

	t.Run("resolved notification on open link", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-4")
		for i, at := range []string{"2026-11-22T10:10:00Z", "2026-11-22T10:20:00Z"} {
			event := repeatEvent("SRE-4", fmt.Sprintf("ticket-repeat:SRE-4:%d", i), at)
			r.mustDeliver("aegis.ticket.repeat", fmt.Sprintf("ticket-repeat:SRE-4:%d", i), event, mustTime(t, at))
		}
		before := r.requireRecord("SRE-4")
		if number64(before.Data["suppressed"]) != 2 {
			t.Fatalf("setup suppressed = %v", before.Data["suppressed"])
		}
		event := repeatEvent("SRE-4", "ticket-repeat:SRE-4:resolved", "2026-11-22T10:25:00Z")
		event["status"] = "resolved"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-4:resolved", event, mustTime(t, "2026-11-22T10:25:00Z"))
		after := r.requireRecord("SRE-4")
		requireDecision(t, after, "skipped", "resolved_notification")
		if number64(after.Data["suppressed"]) != 2 || after.Data["slices"] != before.Data["slices"] || after.Data["last_anchor_ms"] != before.Data["last_anchor_ms"] {
			t.Fatalf("resolved repeat changed counters: %#v", after.Data)
		}
	})

	t.Run("resolved repeat first then created", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("SRE-9", "ticket-repeat:SRE-9:resolved", "2026-11-22T10:00:00Z")
		event["status"] = "resolved"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-9:resolved", event, mustTime(t, "2026-11-22T10:00:00Z"))
		if len(r.requireRecord("SRE-9").Data["plans"].(map[string]any)) != 0 {
			t.Fatal("resolved repeat wrote a plan")
		}
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-9", createdEvent("SRE-9"), mustTime(t, "2026-11-22T10:00:00Z"))
		planFor(t, r.requireRecord("SRE-9"), "full")
	})

	t.Run("legacy ticket and later repeat", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("SRE-11", "ticket-repeat:SRE-11:1", "2026-11-22T13:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-11:1", event, mustTime(t, "2026-11-22T13:00:00Z"))
		record := r.requireRecord("SRE-11")
		requireDecision(t, record, "skipped", "legacy")
		if record.Data["legacy"] != true || len(record.Data["plans"].(map[string]any)) != 0 {
			t.Fatalf("legacy root = %#v", record.Data)
		}
		requireNoNewCommands(t, r)
		later := repeatEvent("SRE-11", "ticket-repeat:SRE-11:2", "2026-11-22T14:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-11:2", later, mustTime(t, "2026-11-22T14:00:00Z"))
		requireDecision(t, r.requireRecord("SRE-11"), "skipped", "legacy")
		if len(r.requireRecord("SRE-11").Data["plans"].(map[string]any)) != 0 {
			t.Fatal("legacy repeat wrote a slice")
		}
	})

	t.Run("inclusive first firing age boundary", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := repeatEvent("SRE-16", "ticket-repeat:SRE-16:1", "2026-11-22T11:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-16:1", event, mustTime(t, "2026-11-22T11:00:00Z"))
		planFor(t, r.requireRecord("SRE-16"), "full")
	})

	t.Run("firing repeat restarts expired root", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.seedRecord("SRE-13", "open", "expired", map[string]any{"slices": 5, "cap_posted": true}, nil)
		event := repeatEvent("SRE-13", "ticket-repeat:SRE-13:new", "2026-11-28T10:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-13:new", event, mustTime(t, "2026-11-28T10:00:00Z"))
		record := r.requireRecord("SRE-13")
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
		event := createdEvent("SRE-17")
		event["alertname"] = "DiskFull"
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-17", event, mustTime(t, "2026-11-22T10:00:00Z"))
		requireDecision(t, r.requireRecord("SRE-17"), "skipped", "no_profile")
		requireNoNewCommands(t, r)
	})

	t.Run("first match and label conjunction", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		profiles := settings["profiles"].([]any)
		first := cloneSettings(t, settings)["profiles"].([]any)[0].(map[string]any)
		first["name"] = "first"
		first["match"] = []any{map[string]any{"alertnames": []any{"Latency"}, "labels": map[string]any{"team": "cbridge"}}}
		second := cloneSettings(t, settings)["profiles"].([]any)[0].(map[string]any)
		second["name"] = "second"
		second["match"] = []any{map[string]any{"alertnames": []any{"Latency"}}}
		settings["profiles"] = []any{first, second}
		r := newEnrichRig(t, settings)
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-18", createdEvent("SRE-18"), mustTime(t, "2026-11-22T10:00:00Z"))
		if r.requireRecord("SRE-18").Data["profile"] != "first" {
			t.Fatalf("profile = %v", r.requireRecord("SRE-18").Data["profile"])
		}
		_ = profiles
	})

	t.Run("stored profile reused after match order change", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-19")
		settings := cloneSettings(t, testSettings())
		profile := settings["profiles"].([]any)[0].(map[string]any)
		profile["match"] = []any{map[string]any{"alertnames": []any{"Other"}}}
		r.restartWithSettings(settings, "R5")
		event := repeatEvent("SRE-19", "ticket-repeat:SRE-19:1", "2026-11-22T10:40:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-19:1", event, mustTime(t, "2026-11-22T10:40:00Z"))
		planFor(t, r.requireRecord("SRE-19"), "slice-1")
	})

	t.Run("disabled or deleted stored profile", func(t *testing.T) {
		for _, mode := range []string{"disabled", "deleted"} {
			t.Run(mode, func(t *testing.T) {
				r := newEnrichRig(t, testSettings())
				finishFullPlan(t, r, "SRE-20")
				settings := cloneSettings(t, testSettings())
				if mode == "disabled" {
					settings["profiles"].([]any)[0].(map[string]any)["enabled"] = false
				} else {
					settings["profiles"] = []any{}
				}
				r.restartWithSettings(settings, "R5")
				event := repeatEvent("SRE-20", "ticket-repeat:SRE-20:"+mode, "2026-11-22T10:40:00Z")
				r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-20:"+mode, event, mustTime(t, "2026-11-22T10:40:00Z"))
				requireDecision(t, r.requireRecord("SRE-20"), "skipped", "disabled")
				requireNoNewCommands(t, r)
			})
		}
	})
}

func TestENR05EnvironmentScopePerEvent(t *testing.T) {
	t.Run("demo alert queries only", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		event := createdEvent("SRE-21")
		labels := event["labels"].(map[string]any)
		labels["kubernetes_cluster_name"] = "gk8seu51"
		labels["namespace"] = "demo"
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-21", event, mustTime(t, "2026-11-22T10:00:00Z"))
		plan := planFor(t, r.requireRecord("SRE-21"), "full")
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
		event := createdEvent("SRE-22")
		event["labels"].(map[string]any)["namespace"] = "demo"
		event["labels"].(map[string]any)["kubernetes_cluster_name"] = "gk8seu51"
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-22", event, mustTime(t, "2026-11-22T10:00:00Z"))
		r.completePlan("SRE-22", mustTime(t, "2026-11-22T10:01:00Z"))
		repeat := repeatEvent("SRE-22", "ticket-repeat:SRE-22:1", "2026-11-22T10:40:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-22:1", repeat, mustTime(t, "2026-11-22T10:40:00Z"))
		plan := planFor(t, r.requireRecord("SRE-22"), "slice-1")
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
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-23", createdEvent("SRE-23"), mustTime(t, "2026-11-22T10:00:00Z"))
		commands := r.takeCommands()
		if len(commands) != 1 || commandModule(commands[0]) != "ticket_note" {
			t.Fatalf("text-only calls = %v; result=%#v logs=%s", sortedCommandModules(commands), r.requireRecord("SRE-23").Result, r.logs.String())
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
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-24", createdEvent("SRE-24"), mustTime(t, "2026-11-22T10:00:00Z"))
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

// TestF1007NonTimestampStringIsIllTyped checks the owner answer E-53 to F-1007
// (P-88): a starts_at or created_at that is a string but not an RFC 3339
// timestamp is an ill-typed field (ENR-2): decision rejected, reason
// bad_event, no call, plans unchanged, and the root stays alive for the next
// event of the ticket.
func TestF1007NonTimestampStringIsIllTyped(t *testing.T) {
	at := mustTime(t, "2026-11-22T10:00:00Z")
	for _, field := range []string{"starts_at", "created_at"} {
		for _, bad := range []string{"", "yesterday", "2026-11-22", "1764000000", "2026-11-22 10:00:00Z"} {
			t.Run("created "+field+" "+bad, func(t *testing.T) {
				r := newEnrichRig(t, testSettings())
				event := createdEvent("SRE-F1007")
				event[field] = bad
				r.mustApplyStart("aegis.ticket", "ticket-created:SRE-F1007", "SRE-F1007", event, at)
				record := r.requireRecord("SRE-F1007")
				requireDecision(t, record, "rejected", "bad_event")
				if record.Status == "failed" || len(record.Data["plans"].(map[string]any)) != 0 {
					t.Fatalf("rejected event changed the root: status %q data %#v", record.Status, record.Data)
				}
				requireNoNewCommands(t, r)
				r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-F1007:1", repeatAt(t, "SRE-F1007", "ticket-repeat:SRE-F1007:1", at.Add(time.Minute)), at.Add(time.Minute))
				record = r.requireRecord("SRE-F1007")
				requireDecision(t, record, "started", "")
				planFor(t, record, "full")
			})
		}
	}
	t.Run("repeat with a non-timestamp starts_at leaves the plan and counters", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.mustApplyStart("aegis.ticket", "ticket-created:SRE-F1008", "SRE-F1008", createdEvent("SRE-F1008"), at)
		r.completePlan("SRE-F1008", at.Add(time.Minute))
		before := cloneJSONValue(t, r.requireRecord("SRE-F1008").Data)
		event := repeatAt(t, "SRE-F1008", "ticket-repeat:SRE-F1008:1", at.Add(time.Hour))
		event["starts_at"] = "yesterday"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-F1008:1", event, at.Add(time.Hour))
		record := r.requireRecord("SRE-F1008")
		requireDecision(t, record, "rejected", "bad_event")
		for _, name := range []string{"plans", "slices", "last_anchor_ms", "suppressed", "renders"} {
			if !jsonEquivalent(t, before.(map[string]any)[name], record.Data[name]) {
				t.Fatalf("%s changed by the rejected repeat: %#v -> %#v", name, before.(map[string]any)[name], record.Data[name])
			}
		}
		requireNoNewCommands(t, r)
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-F1008:2", repeatAt(t, "SRE-F1008", "ticket-repeat:SRE-F1008:2", at.Add(2*time.Hour)), at.Add(2*time.Hour))
		record = r.requireRecord("SRE-F1008")
		requireDecision(t, record, "started", "")
		planFor(t, record, "slice-1")
	})
}
