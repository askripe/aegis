package enrich

import (
	"fmt"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

func runENR05AdversarialScenarios(t *testing.T) {
	t.Run("out of scope skip is silent", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		settings["profiles"].([]any)[0].(map[string]any)["scope"].(map[string]any)["nonprod"] = "skip"
		r := newEnrichRig(t, settings)
		event := createdEvent("SRE-ADV-05-SKIP")
		event["labels"].(map[string]any)["namespace"] = "demo"
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-ADV-05-SKIP", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("SRE-ADV-05-SKIP")
		requireDecision(t, record, "skipped", "out_of_scope")
		if len(record.Data["plans"].(map[string]any)) != 0 {
			t.Fatalf("out-of-scope event wrote plans: %#v", record.Data["plans"])
		}
		requireNoNewCommands(t, r)
	})

	t.Run("missing variable omits only dashboard-dependent items", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		query := map[string]any{"datasource": "vm", "kind": "metrics_range", "title": "Rate", "template": "up", "matchers": []any{}}
		family["items"] = []any{
			map[string]any{"id": "p-flow", "panel": map[string]any{"dashboard": "orders", "title": "Flow"}},
			map[string]any{"id": "q-rate", "query": query},
			map[string]any{"id": "alerts", "active_alerts": map[string]any{}},
			map[string]any{"id": "x-rate", "explore": map[string]any{"from": "q-rate"}},
			map[string]any{"id": "l-svc", "link": map[string]any{"dashboard": "orders"}},
			map[string]any{"id": "cmp", "compare": map[string]any{"offset": "24h", "items": []any{"p-flow", "q-rate"}}},
		}
		r := newEnrichRig(t, settings)
		event := createdEvent("SRE-ADV-05-MISSING")
		delete(event["labels"].(map[string]any), "client_id")
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-ADV-05-MISSING", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("SRE-ADV-05-MISSING")
		requireDecision(t, record, "started", "")
		if got := planItemIDs(planFor(t, record, "full")); strings.Join(got, ",") != "q-rate,alerts,x-rate,cmp" {
			t.Fatalf("missing variable plan items = %v", got)
		}
		for _, id := range []string{"p-flow", "l-svc"} {
			if pending := requirePendingItem(t, record, id); pending["note"] != "missing_label" {
				t.Fatalf("omitted %s = %#v", id, pending)
			}
		}
		if commands := r.takeCommands(); len(commands) != 3 {
			t.Fatalf("variable-free calls = %v", sortedCommandModules(commands))
		}
	})

	// F-942 (F-798): the render-budget weights of the items before an item
	// look up only eligible comparison references, so a comparison that
	// references an omitted panel and precedes an eligible item still builds.
	t.Run("comparison referencing an omitted panel precedes an eligible item", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		family["items"] = []any{
			map[string]any{"id": "p-flow", "panel": map[string]any{"dashboard": "orders", "title": "Flow"}},
			map[string]any{"id": "q-rate", "query": map[string]any{"datasource": "vm", "kind": "metrics_range", "title": "Rate", "template": "up", "matchers": []any{}}},
			map[string]any{"id": "cmp", "compare": map[string]any{"offset": "24h", "items": []any{"p-flow", "q-rate"}}},
			map[string]any{"id": "q-after", "query": map[string]any{"datasource": "vm", "kind": "metrics_range", "title": "After", "template": "up", "matchers": []any{}}},
		}
		r := newEnrichRig(t, settings)
		event := createdEvent("SRE-F942")
		delete(event["labels"].(map[string]any), "client_id")
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-F942", event, mustTime(t, "2026-11-22T10:00:00Z"))
		record := r.requireRecord("SRE-F942")
		requireDecision(t, record, "started", "")
		if got := planItemIDs(planFor(t, record, "full")); strings.Join(got, ",") != "q-rate,cmp,q-after" {
			t.Fatalf("plan items = %v", got)
		}
		if pending := requirePendingItem(t, record, "p-flow"); pending["note"] != "missing_label" {
			t.Fatalf("omitted p-flow = %#v", pending)
		}
	})

	t.Run("disabled comparison panels are pure linked text", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		settings["render"].(map[string]any)["mode"] = "disabled"
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		items := family["items"].([]any)
		family["items"] = []any{items[0], items[1], items[6]}
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-ADV-05-COMPARE")
		var comparison effectrt.Command
		for _, command := range commands {
			if commandModule(command) == "compare_past_period" {
				comparison = command
			}
		}
		if comparison.CmdID == "" {
			t.Fatalf("comparison query call absent: %v", sortedCommandModules(commands))
		}
		params := comparison.Args["params"].(map[string]any)
		refs := params["items"].([]any)
		if len(refs) != 1 {
			t.Fatalf("disabled comparison still carries panel work: %#v", refs)
		}
		if _, panel := refs[0].(map[string]any)["panel"]; panel {
			t.Fatalf("disabled comparison carries a panel render: %#v", refs[0])
		}
		r.completeCommands(commands, mustTime(t, "2026-11-22T10:01:00Z"))
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("disabled comparison note calls = %v", sortedCommandModules(note))
		}
		item := noteItemByID(t, note[0], "cmp")
		link := item["link"].(string)
		for _, want := range []string{"/d/orders?from=1795251600000", "to=1795256100000", "var-client_id=a", "/explore?left="} {
			if !strings.Contains(link, want) {
				t.Fatalf("disabled comparison link %q lacks %q", link, want)
			}
		}
		if strings.Contains(item["text"].(string), "budget_exceeded") || strings.Contains(item["text"].(string), "/d/orders") {
			t.Fatalf("disabled comparison duplicated link or budget prose: %#v", item)
		}
	})
}

func runENR15AdversarialScenarios(t *testing.T) {
	t.Run("comparison note keeps every successful attachment", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		family["items"] = []any{
			map[string]any{"id": "p-one", "panel": map[string]any{"dashboard": "orders", "title": "One"}},
			map[string]any{"id": "p-two", "panel": map[string]any{"dashboard": "orders", "title": "Two"}},
			map[string]any{"id": "cmp", "compare": map[string]any{"offset": "24h", "items": []any{"p-one", "p-two"}}},
		}
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-ADV-15-ATTACH")
		if len(commands) != 3 {
			t.Fatalf("comparison attachment setup calls = %v", sortedCommandModules(commands))
		}
		comparisonNames := map[string]bool{}
		for _, command := range commands {
			if commandModule(command) != "compare_past_period" {
				r.mustRespond(command, "ok", completeOutput(command), nil, mustTime(t, "2026-11-22T10:01:00Z"))
				continue
			}
			params := command.Args["params"].(map[string]any)
			outputItems := []any{}
			for _, raw := range params["items"].([]any) {
				ref := raw.(map[string]any)
				name := ref["attachment"].(string)
				comparisonNames[name] = true
				outputItems = append(outputItems, map[string]any{"key": ref["id"], "kind": "panel", "outcome": "complete", "attachment": name, "text": "24h ago " + ref["id"].(string)})
			}
			output := map[string]any{"outcome": "complete", "items": outputItems, "cost": map[string]any{"renders": 2, "calls": 4}}
			r.mustRespond(command, "ok", output, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		}
		if len(comparisonNames) != 2 {
			t.Fatalf("comparison setup names = %#v", comparisonNames)
		}
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("comparison attachment note calls = %v", sortedCommandModules(note))
		}
		got := map[string]bool{}
		textItems := 0
		for _, raw := range note[0].Args["params"].(map[string]any)["items"].([]any) {
			item := raw.(map[string]any)
			if item["id"] != "cmp" {
				continue
			}
			got[item["attachment"].(string)] = true
			if item["text"] != "" {
				textItems++
			}
		}
		for name := range comparisonNames {
			if !got[name] {
				t.Fatalf("comparison attachment %s was dropped: %#v", name, got)
			}
		}
		if textItems != 1 {
			t.Fatalf("comparison text was duplicated across %d attachment items", textItems)
		}
	})
}

func runENR17AdversarialScenarios(t *testing.T) {
	t.Run("partial comparison retains every failure detail", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		commands := startFullPlan(t, r, "SRE-ADV-17-PARTIAL")
		for _, command := range commands {
			if commandModule(command) != "compare_past_period" {
				r.mustRespond(command, "ok", completeOutput(command), nil, mustTime(t, "2026-11-22T10:01:00Z"))
				continue
			}
			output := map[string]any{
				"outcome": "partial",
				"items": []any{
					map[string]any{"key": "p-flow", "kind": "panel", "outcome": "failed", "text": "24h ago Flow", "error": map[string]any{"class": "precondition", "code": "renderer_unavailable"}},
					map[string]any{"key": "q-rate", "kind": "query", "outcome": "complete", "text": "24h ago Rate\npast summary"},
				},
				"cost": map[string]any{"renders": 0, "calls": 2},
			}
			r.mustRespond(command, "ok", output, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		}
		pending := requirePendingItem(t, r.requireRecord("SRE-ADV-17-PARTIAL"), "cmp")
		if pending["class"] != "precondition" || pending["code"] != "renderer_unavailable" {
			t.Fatalf("partial comparison discarded its error: %#v", pending)
		}
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("partial comparison note calls = %v", sortedCommandModules(note))
		}
		item := noteItemByID(t, note[0], "cmp")
		if strings.Contains(item["text"].(string), "precondition renderer_unavailable") {
			t.Fatalf("partial comparison duplicated its error in text: %#v", item)
		}
		failure := item["error"].(map[string]any)
		if failure["class"] != "precondition" || failure["code"] != "renderer_unavailable" {
			t.Fatalf("partial comparison note error = %#v", failure)
		}
	})
}

func runENR27AdversarialScenarios(t *testing.T) {
	t.Run("matchers and snapshot filters follow the admitted series", func(t *testing.T) {
		settings := cloneSettings(t, testSettings())
		family := settings["families"].(map[string]any)["f"].(map[string]any)
		items := family["items"].([]any)
		query := items[1].(map[string]any)
		query["query"].(map[string]any)["matchers"] = []any{"client_id", "kubernetes_cluster_name"}
		family["repeat"].(map[string]any)["items"] = []any{query, items[3]}
		r := newEnrichRig(t, settings)
		finishFullPlan(t, r, "SRE-ADV-27")
		at := mustTime(t, "2026-11-22T10:10:00Z")
		early := repeatAt(t, "SRE-ADV-27", "ticket-repeat:SRE-ADV-27:1", at)
		early["labels"].(map[string]any)["client_id"] = "b"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-ADV-27:1", early, at)
		at = mustTime(t, "2026-11-22T10:40:00Z")
		admitted := repeatAt(t, "SRE-ADV-27", "ticket-repeat:SRE-ADV-27:2", at)
		labels := admitted["labels"].(map[string]any)
		labels["client_id"] = "b"
		labels["team"] = "team-b"
		labels["category"] = "category-b"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-ADV-27:2", admitted, at)
		commands := r.takeCommands()
		if len(commands) != 2 {
			t.Fatalf("admitted series calls = %v", sortedCommandModules(commands))
		}
		for _, command := range commands {
			params := command.Args["params"].(map[string]any)
			switch commandModule(command) {
			case "context_alert":
				matchers := params["item"].(map[string]any)["query"].(map[string]any)["matchers"].(map[string]any)
				if matchers["client_id"] != "b" || matchers["kubernetes_cluster_name"] != "prod-cluster" {
					t.Fatalf("query used stale series matchers: %#v", matchers)
				}
			case "snapshot_active_alerts":
				matchers := params["matchers"].(map[string]any)
				if matchers["team"] != "team-b" || matchers["category"] != "category-b" || matchers["kubernetes_cluster_name"] != "prod-cluster" {
					t.Fatalf("snapshot used stale series filters: %#v", matchers)
				}
			}
		}
	})
}

func runENR28AdversarialScenarios(t *testing.T) {
	t.Run("multiple library items share the four KiB item cap", func(t *testing.T) {
		r := newEnrichRig(t, queryOnlySettings(t))
		commands := startFullPlan(t, r, "SRE-ADV-28-MULTI")
		output := map[string]any{"outcome": "complete", "items": []any{
			map[string]any{"key": "first", "kind": "query", "outcome": "complete", "text": strings.Repeat("a", 3000)},
			map[string]any{"key": "second", "kind": "query", "outcome": "complete", "text": strings.Repeat("b", 3000)},
		}}
		r.mustRespond(commands[0], "ok", output, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		pending := requirePendingItem(t, r.requireRecord("SRE-ADV-28-MULTI"), "q-rate")
		if size := len([]byte(pending["text"].(string))); size > 4096 {
			t.Fatalf("combined pending text is %d bytes, above 4 KiB", size)
		}
	})

	t.Run("plan and pending respect max items", func(t *testing.T) {
		settings := querySettings(t, 5)
		settings["defaults"].(map[string]any)["limits"].(map[string]any)["max_items"] = 3
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-ADV-28-COUNT")
		if len(commands) != 3 {
			t.Fatalf("max_items armed %d calls: %v", len(commands), sortedCommandModules(commands))
		}
		record := r.requireRecord("SRE-ADV-28-COUNT")
		if items := planFor(t, record, "full")["items"].([]any); len(items) != 3 {
			t.Fatalf("max_items left %d plan items", len(items))
		}
		r.completeCommands(commands, mustTime(t, "2026-11-22T10:01:00Z"))
		if pending := r.requireRecord("SRE-ADV-28-COUNT").Data["pending"].(map[string]any); len(pending) != 3 {
			t.Fatalf("max_items left %d pending entries", len(pending))
		}
	})

	t.Run("note item text never exceeds forty eight KiB", func(t *testing.T) {
		settings := querySettings(t, 13)
		settings["defaults"].(map[string]any)["limits"].(map[string]any)["max_items"] = 30
		r := newEnrichRig(t, settings)
		commands := startFullPlan(t, r, "SRE-ADV-28-BYTES")
		if len(commands) != 13 {
			t.Fatalf("aggregate text setup calls = %v", sortedCommandModules(commands))
		}
		for _, command := range commands {
			output := map[string]any{"outcome": "complete", "items": []any{
				map[string]any{"key": command.Caller.Slot, "kind": "query", "outcome": "complete", "text": strings.Repeat("x", 4000)},
			}}
			r.mustRespond(command, "ok", output, nil, mustTime(t, "2026-11-22T10:01:00Z"))
		}
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("aggregate text note calls = %v", sortedCommandModules(note))
		}
		total := 0
		for _, raw := range note[0].Args["params"].(map[string]any)["items"].([]any) {
			text := raw.(map[string]any)["text"].(string)
			if len([]byte(text)) > 4096 {
				t.Fatalf("item text exceeds 4 KiB: %d", len([]byte(text)))
			}
			total += len([]byte(text))
		}
		if total > 48*1024 {
			t.Fatalf("note item text is %d bytes, above 48 KiB", total)
		}
	})
}

func runENR22AdversarialScenarios(t *testing.T) {
	t.Run("unused token shaped label is not persisted", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		event := createdEvent("SRE-ADV-22-SECRET")
		event["labels"].(map[string]any)["api_token"] = "unused-secret-token-value"
		r.mustDeliver("aegis.ticket", "ticket-created:SRE-ADV-22-SECRET", event, mustTime(t, "2026-11-22T10:00:00Z"))
		recordJSON := string(jsonBytes(t, r.requireRecord("SRE-ADV-22-SECRET")))
		commandsJSON := string(jsonBytes(t, r.takeCommands()))
		for _, encoded := range []string{recordJSON, commandsJSON} {
			if strings.Contains(encoded, "unused-secret-token-value") || strings.Contains(encoded, "api_token") {
				t.Fatalf("unused token-shaped label leaked into durable state or calls: %s", encoded)
			}
		}
	})
}

func querySettings(t *testing.T, count int) map[string]any {
	t.Helper()
	settings := cloneSettings(t, testSettings())
	items := make([]any, 0, count)
	for index := 0; index < count; index++ {
		id := fmt.Sprintf("q-%02d", index)
		items = append(items, map[string]any{"id": id, "query": map[string]any{
			"datasource": "vm", "kind": "metrics_range", "title": "Query " + id,
			"template": "up{ {{selector}} }", "matchers": []any{"client_id"},
		}})
	}
	family := settings["families"].(map[string]any)["f"].(map[string]any)
	family["items"] = items
	family["repeat"].(map[string]any)["items"] = items
	return settings
}

func noteItemByID(t *testing.T, command effectrt.Command, id string) map[string]any {
	t.Helper()
	for _, raw := range command.Args["params"].(map[string]any)["items"].([]any) {
		item := raw.(map[string]any)
		if item["id"] == id {
			return item
		}
	}
	t.Fatalf("note item %s is absent: %#v", id, command.Args["params"])
	return nil
}
