package enrich

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func TestF790F795PreparedTextAndFailureLinks(t *testing.T) {
	t.Run("literal prepared text attachment and no-data note survive ticket composition", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "OPS-F790-TEXT")
		const prepared = `rate\(x\) 1\_000 &amp; more`
		for _, command := range commands {
			if command.Caller.Slot == "item.0" {
				output := map[string]any{"outcome": "complete", "items": []any{map[string]any{
					"key": "p-flow", "kind": "panel", "outcome": "complete", "attachment": "att-flow",
				}}}
				r.mustRespond(command, "ok", output, nil, mustTime(t, "2026-11-22T10:01:00Z"))
				continue
			}
			output := map[string]any{"outcome": "complete", "items": []any{map[string]any{
				"key": "q-rate", "kind": "query", "outcome": "complete", "text": prepared, "note": "no data",
			}}}
			r.mustRespond(command, "ok", output, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		}
		note := r.takeCommands()
		if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
			t.Fatalf("prepared-text note calls = %v", sortedCommandModules(note))
		}
		query := noteItemByID(t, note[0], "q-rate")
		if query["text"] != prepared || query["note"] != "no data" {
			t.Fatalf("prepared query item = %#v", query)
		}
		if strings.Contains(query["text"].(string), `rate\\(x\\)`) || strings.Contains(query["text"].(string), "&amp;amp;") {
			t.Fatalf("module text was escaped again: %q", query["text"])
		}
		comment := commentTextOfTicketNote(t, note[0])
		for _, want := range []string{prepared, "note: no data", "![Flow](attachment:att-flow)"} {
			if !strings.Contains(comment, want) {
				t.Fatalf("composed comment lacks %q:\n%s", want, comment)
			}
		}
		if strings.Contains(comment, "&amp;amp;") || strings.Contains(comment, "](attachment:)") || strings.Count(comment, "Rate") != 1 {
			t.Fatalf("composed comment duplicated escapes, titles, or empty attachments:\n%s", comment)
		}
	})

	t.Run("failed query has only its dedicated error and frozen Explore link", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "OPS-F795-QUERY")
		for _, command := range commands {
			if command.Caller.Slot == "item.0" {
				r.mustRespond(command, "ok", completeOutput(command), nil, mustTime(t, "2026-11-22T10:01:00Z"))
				continue
			}
			output := map[string]any{"outcome": "failed", "items": []any{map[string]any{
				"key": "q-rate", "kind": "query", "outcome": "failed",
				"error": map[string]any{"class": "transient", "code": "http_503"},
			}}}
			r.mustRespond(command, "failed", output, &effectrt.Error{Class: "transient", Code: "http_503"}, mustTime(t, "2026-11-22T10:01:00Z"))
		}
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("failed-query note calls = %v", sortedCommandModules(note))
		}
		item := noteItemByID(t, note[0], "q-rate")
		failure, _ := item["error"].(map[string]any)
		if item["title"] != "Rate" || item["text"] != "" || item["note"] != "" || failure["class"] != "transient" || failure["code"] != "http_503" {
			t.Fatalf("failed query item = %#v", item)
		}
		planItem := findPlanItem(t, planItems(t, r.requireRecord("OPS-F795-QUERY"), "full"), "q-rate")
		parsed, err := url.Parse(item["link"].(string))
		if err != nil {
			t.Fatalf("query Explore link: %v", err)
		}
		state := parsed.Query().Get("left")
		for _, want := range []string{
			`"template_id":"enrich.pilot.q-rate"`,
			`"from":` + strconv.FormatInt(number64(planItem["from_ms"]), 10),
			`"to":` + strconv.FormatInt(number64(planItem["to_ms"]), 10),
		} {
			if !strings.Contains(state, want) {
				t.Fatalf("query Explore state %q lacks %q", state, want)
			}
		}
	})
}

func TestF797ActiveAlertDashboardLink(t *testing.T) {
	for _, withDashboard := range []bool{true, false} {
		t.Run(fmt.Sprintf("dashboard=%t", withDashboard), func(t *testing.T) {
			settings := cloneSettings(t, testSettings())
			family := settings["families"].(map[string]any)["f"].(map[string]any)
			items := family["items"].([]any)
			if withDashboard {
				family["items"] = []any{items[0], items[3]}
			} else {
				family["items"] = []any{items[1], items[3]}
			}
			family["repeat"].(map[string]any)["items"] = family["items"]
			ticket := fmt.Sprintf("OPS-F797-%t", withDashboard)
			r := newEnrichRig(t, settings)
			commands := startFullPlan(t, r, ticket)
			for _, command := range commands {
				if commandModule(command) == "snapshot_active_alerts" {
					output := map[string]any{"outcome": "failed", "items": []any{map[string]any{
						"key": "alerts", "kind": "active_alerts", "outcome": "failed",
						"error": map[string]any{"class": "transient", "code": "http_503"},
					}}}
					r.mustRespond(command, "failed", output, &effectrt.Error{Class: "transient", Code: "http_503"}, mustTime(t, "2026-11-22T10:01:00Z"))
					continue
				}
				r.mustRespond(command, "ok", completeOutput(command), nil, mustTime(t, "2026-11-22T10:01:00Z"))
			}
			note := r.takeCommands()
			if len(note) != 1 {
				t.Fatalf("active-alert note calls = %v", sortedCommandModules(note))
			}
			item := noteItemByID(t, note[0], "alerts")
			link := item["link"].(string)
			if withDashboard {
				planItem := findPlanItem(t, planItems(t, r.requireRecord(ticket), "full"), "alerts")
				if !strings.Contains(link, "/d/orders?") || !strings.Contains(link, strconv.FormatInt(number64(planItem["from_ms"]), 10)) || !strings.Contains(link, "var-client_id=a") {
					t.Fatalf("active-alert dashboard link = %q", link)
				}
			} else if link != "" {
				t.Fatalf("no-dashboard active-alert link = %q", link)
			}
			if item["text"] != "" || item["error"].(map[string]any)["code"] != "http_503" {
				t.Fatalf("degraded active-alert item = %#v", item)
			}
		})
	}
}

func TestF804OnlyTrueRenderSlotsCancel(t *testing.T) {
	settings := cloneSettings(t, testSettings())
	family := settings["families"].(map[string]any)["f"].(map[string]any)
	items := family["items"].([]any)
	compare := map[string]any{"id": "cmp", "compare": map[string]any{"offset": "24h", "items": []any{"q-rate"}}}
	family["items"] = []any{items[1], compare}
	family["repeat"].(map[string]any)["items"] = family["items"]
	r := newEnrichRig(t, settings)
	commands := startFullPlan(t, r, "OPS-F804-QUERY")
	record := r.requireRecord("OPS-F804-QUERY")
	item := findPlanItem(t, planItems(t, record, "full"), "cmp")
	if item["render_slot"] != false {
		t.Fatalf("query-only comparison render_slot = %#v", item["render_slot"])
	}
	command := commandBySlot(commands, item["slot"].(string))
	before := cloneJSONValue(t, record.Data)
	r.sendWaiting(command, mustTime(t, "2026-11-22T10:09:00Z"), mustTime(t, "2026-11-22T10:00:00Z"), 1)
	record = r.requireRecord("OPS-F804-QUERY")
	if record.Slots[item["slot"].(string)].Status != "armed" || !jsonEquivalent(t, before, record.Data) {
		t.Fatalf("nine-minute query-only comparison wait changed the process: %#v", record)
	}
	requireNoNewCommands(t, r)

	mixed := newEnrichRig(t, testSettings())
	startFullPlan(t, mixed, "OPS-F804-RENDER")
	item = findPlanItem(t, planItems(t, mixed.requireRecord("OPS-F804-RENDER"), "full"), "cmp")
	if item["render_slot"] != true {
		t.Fatalf("panel-bearing comparison render_slot = %#v", item["render_slot"])
	}
}

func TestF801F803RefreshPrecedesSourceIndexing(t *testing.T) {
	t.Run("legacy refresh wins", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		at := mustTime(t, "2026-11-22T13:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-F801", repeatAt(t, "OPS-F801", "ticket-repeat:OPS-F801", at), at)
		requireDecision(t, r.requireRecord("OPS-F801"), "skipped", "legacy")
		r.mustDeliver("aegis.enrich.refresh", "sig:refresh:OPS-F801", map[string]any{"ticket": "OPS-F801", "by": "ivanov"}, at.Add(time.Hour))
		record := r.requireRecord("OPS-F801")
		requireDecision(t, record, "skipped", "legacy")
		if len(record.Data["plans"].(map[string]any)) != 0 {
			t.Fatalf("legacy refresh wrote plans: %#v", record.Data["plans"])
		}
		requireNoNewCommands(t, r)
	})

	t.Run("planless valid refresh skips no_plan", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.seedRecord("OPS-F803", "open", "running", map[string]any{
			"plans": map[string]any{}, "settings_revision": "R4", "profile": "",
		}, nil)
		at := mustTime(t, "2026-11-22T10:30:00Z")
		r.mustDeliver("aegis.enrich.refresh", "sig:refresh:OPS-F803", map[string]any{"ticket": "OPS-F803", "by": "ivanov"}, at)
		record := r.requireRecord("OPS-F803")
		requireDecision(t, record, "skipped", "no_plan")
		requireLogReason(t, r, "process transition", "no_plan")
		if len(record.Data["plans"].(map[string]any)) != 0 {
			t.Fatalf("planless refresh wrote a plan: %#v", record.Data["plans"])
		}
		requireNoNewCommands(t, r)
	})

	t.Run("refresh on a not_in_pilot root with a profile skips no_plan", func(t *testing.T) {
		settings := testSettings()
		settings["pilot"] = map[string]any{"profiles": []any{"other"}}
		r := newEnrichRig(t, settings)
		at := mustTime(t, "2026-11-22T10:00:00Z")
		r.mustApplyStart("aegis.ticket", "ticket-created:OPS-F802", "OPS-F802", testCreated("OPS-F802"), at)
		record := r.requireRecord("OPS-F802")
		requireDecision(t, record, "skipped", "not_in_pilot")
		if record.Data["profile"] != "pilot" {
			t.Fatalf("not_in_pilot root profile = %#v, want pilot", record.Data["profile"])
		}
		requireNoNewCommands(t, r)
		r.mustDeliver("aegis.enrich.refresh", "sig:refresh:OPS-F802", map[string]any{"ticket": "OPS-F802", "by": "ivanov"}, at.Add(time.Hour))
		record = r.requireRecord("OPS-F802")
		requireDecision(t, record, "skipped", "no_plan")
		if record.Data["profile"] != "pilot" || len(record.Data["plans"].(map[string]any)) != 0 {
			t.Fatalf("refresh changed profile or plans: %#v", record.Data)
		}
		requireNoNewCommands(t, r)
	})
}

func TestF806ShippedNoDashboardCapHasNoLink(t *testing.T) {
	settings, _ := loadShippedEngineSettings(t)
	pilot := settings["pilot"].(map[string]any)
	pilot["profiles"] = append(pilot["profiles"].([]any), "example-cp-server")
	r := newEnrichRig(t, settings)
	const ticket = "OPS-F806-CAP"
	at := mustTime(t, "2026-11-22T10:00:00Z")
	r.mustApplyStart("aegis.ticket", "ticket-created:"+ticket, ticket, shippedEvent(ticket, "CpServerConfigOffline", nil), at)
	finishFullPlan(t, r, ticket)
	for index, at := range []time.Time{
		mustTime(t, "2026-11-22T10:30:00Z"), mustTime(t, "2026-11-22T11:00:00Z"), mustTime(t, "2026-11-22T11:30:00Z"),
		mustTime(t, "2026-11-22T12:00:00Z"), mustTime(t, "2026-11-22T12:30:00Z"),
	} {
		seq := fmt.Sprintf("slice-%d", index+1)
		id := fmt.Sprintf("ticket-repeat:%s:%d", ticket, index+1)
		event := shippedEvent(ticket, "CpServerConfigOffline", nil)
		event["status"] = "firing"
		event["created_at"] = at.Format(time.RFC3339)
		r.mustDeliver("aegis.ticket.repeat", id, event, at)
		if planFor(t, r.requireRecord(ticket), seq)["outcome"] != nil {
			t.Fatalf("plan %s did not start", seq)
		}
		r.completePlan(ticket, at.Add(time.Minute))
	}
	at = mustTime(t, "2026-11-22T13:00:00Z")
	id := "ticket-repeat:" + ticket + ":cap"
	event := shippedEvent(ticket, "CpServerConfigOffline", nil)
	event["status"] = "firing"
	event["created_at"] = at.Format(time.RFC3339)
	r.mustDeliver("aegis.ticket.repeat", id, event, at)
	commands := r.takeCommands()
	if len(commands) != 1 || commandModule(commands[0]) != "ticket_note" {
		t.Fatalf("no-dashboard cap calls = %v", sortedCommandModules(commands))
	}
	params := commands[0].Args["params"].(map[string]any)
	cap := params["cap"].(map[string]any)
	if cap["link"] != "" || planFor(t, r.requireRecord(ticket), "cap")["dashboard"] != "" {
		t.Fatalf("no-dashboard cap = %#v", cap)
	}
}
