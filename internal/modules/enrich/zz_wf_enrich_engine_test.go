package enrich

import (
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/grafanalib"
)

// This file drives the enrichment scenarios through the real engine with the
// settings the production loader produces: the shipped enrichment.yaml loaded
// through effectrt.LoadDefinitions with grafanalib's validator registered the
// way cmd/aegis registers it, so the engine sees the expanded document.

var engineLinksOnce sync.Once

func registerProductionLinks() {
	engineLinksOnce.Do(func() {
		opts := grafanalib.LoadOptions{
			Datasources:    map[string]string{"vm": "vm-uid-1"},
			GrafanaBaseURL: "https://grafana.example",
		}
		effectrt.RegisterSettingsValidator("enrich", effectrt.DomainSettingsValidator(grafanalib.EnrichSettingsValidator(opts)))
	})
}

// loadShippedEngineSettings returns the shipped settings exactly as the
// binary's host hands them to the engine (validated and expanded).
func loadShippedEngineSettings(t *testing.T) (map[string]any, string) {
	t.Helper()
	registerProductionLinks()
	loaded, err := effectrt.LoadDefinitions("../../../procedures", effectrt.LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	if reason, disabled := loaded.Disabled["enrich"]; disabled {
		t.Fatalf("shipped enrich settings were rejected: %s", reason)
	}
	definition := loaded.Definitions["enrich"]
	settings, ok := definition.Settings.(map[string]any)
	if !ok {
		t.Fatalf("settings are not a mapping: %T", definition.Settings)
	}
	return settings, definition.SettingsRevision
}

func shippedEvent(ticket, alertname string, labels map[string]string) map[string]any {
	merged := map[string]any{
		"kubernetes_cluster_name": "example-primary", "namespace": "prod", "team": "example",
		"category": "latency", "client_id": "client-a", "pod": "pod-1",
	}
	for name, value := range labels {
		merged[name] = value
	}
	return map[string]any{
		"schema_version": 1, "ticket": ticket, "link": "link.abc", "episode": "42",
		"alertname": alertname, "labels": merged,
		"starts_at": "2026-11-22T10:00:00Z", "created_at": "2026-11-22T10:00:00Z",
		"runbook_url": "https://yt.example/articles/example-latency",
	}
}

func planItems(t *testing.T, record *effectrt.Record, seq string) []map[string]any {
	t.Helper()
	plan := planFor(t, record, seq)
	rawItems, _ := plan["items"].([]any)
	items := make([]map[string]any, 0, len(rawItems))
	for _, raw := range rawItems {
		item, _ := raw.(map[string]any)
		items = append(items, item)
	}
	return items
}

func findPlanItem(t *testing.T, items []map[string]any, id string) map[string]any {
	t.Helper()
	for _, item := range items {
		if item["id"] == id {
			return item
		}
	}
	t.Fatalf("item %s absent from plan", id)
	return nil
}

func itemIDs(items []map[string]any) []string {
	ids := make([]string, 0, len(items))
	for _, item := range items {
		ids = append(ids, item["id"].(string))
	}
	return ids
}

const (
	majorAlert   = "ExampleRouterOrderExecutionLatencyMajor"
	criticalAlt  = "ExampleRouterOrderExecutionLatencyCritical"
	quotesAlert  = "ExampleGatewayIncomingQuotesRateMajor"
	disconnMajor = "ExampleRouterClientDisconnectionsMajor"
)

// TestWFShippedSettingsOnRealEngine checks GRL-17's effective-profile merge
// through the shipped file on the real engine (F-177): the Major and the
// Critical alert of one family plan the same items of the same profile.
func TestWFShippedSettingsOnRealEngine(t *testing.T) {
	settings, _ := loadShippedEngineSettings(t)
	r := newEnrichRig(t, settings)
	at := mustTime(t, "2026-11-22T10:00:00Z")
	r.mustApplyStart("aegis.ticket", "T-major", "T-major", shippedEvent("T-major", majorAlert, nil), at)
	r.mustApplyStart("aegis.ticket", "T-critical", "T-critical", shippedEvent("T-critical", criticalAlt, nil), at)
	majorItems := planItems(t, r.record("T-major"), "full")
	criticalItems := planItems(t, r.record("T-critical"), "full")
	if strings.Join(itemIDs(majorItems), ",") != strings.Join(itemIDs(criticalItems), ",") {
		t.Fatalf("Major and Critical of one family planned different items:\n%v\n%v", itemIDs(majorItems), itemIDs(criticalItems))
	}
	for _, record := range []*effectrt.Record{r.record("T-major"), r.record("T-critical")} {
		if record.Data["profile"] != "example-rt-order-exec-latency" {
			t.Fatalf("profile = %v", record.Data["profile"])
		}
	}
	// GRL-26 on the real engine (F-181): the dashboard uid and the panel title
	// of the profile arrive expanded.
	panel := findPlanItem(t, majorItems, "p-flow")
	if panel["title"] != "Mean order execution latency / 5m" {
		t.Fatalf("panel title not expanded: %#v", panel["title"])
	}
	if !strings.Contains(panel["link"].(string), "/d/example-v2-orders?") {
		t.Fatalf("panel link not on the expanded dashboard: %s", panel["link"])
	}
	link := findPlanItem(t, majorItems, "l-svc")
	if !strings.Contains(link["link"].(string), "/d/example-v2-svc-router?") {
		t.Fatalf("svc link not expanded: %s", link["link"])
	}
	// GRL-18 (F-178): the query item names the full registered template id.
	query := findPlanItem(t, majorItems, "q-latency")
	params, _ := query["params"].(map[string]any)
	queryParams, _ := params["item"].(map[string]any)["query"].(map[string]any)
	if queryParams["template_id"] != "enrich.example-rt-order-exec-latency.q-latency" {
		t.Fatalf("template id = %#v", queryParams["template_id"])
	}
}

// TestWFLinkSafetyOnRealEngine checks GRL-16 (F-176): a URL-valued label keeps
// the link on the grafana_base host, the value only percent-encoded.
func TestWFLinkSafetyOnRealEngine(t *testing.T) {
	settings, _ := loadShippedEngineSettings(t)
	r := newEnrichRig(t, settings)
	at := mustTime(t, "2026-11-22T10:00:00Z")
	r.mustApplyStart("aegis.ticket", "T-evil", "T-evil",
		shippedEvent("T-evil", majorAlert, map[string]string{"client_id": "https://evil.example/x"}), at)
	items := planItems(t, r.record("T-evil"), "full")
	panel := findPlanItem(t, items, "p-flow")
	link, _ := panel["link"].(string)
	if !strings.HasPrefix(link, "https://grafana.example/d/example-v2-orders?") {
		t.Fatalf("link left grafana_base: %s", link)
	}
	if strings.Contains(link, "https://evil.example/x") || !strings.Contains(link, "var-client_id=https%3A%2F%2Fevil.example%2Fx") {
		t.Fatalf("label value was not only percent-encoded: %s", link)
	}
}

// TestWFPilotSkipOnRealEngine checks pilot admission on the real engine with
// the shipped enrichment.yaml: GRL-21 (F-180) a non-pilot profile's first
// firing records decision skipped not_in_pilot naming the profile and issues
// no call; GRL-24 (F-311) the example-gw-lp-disconnects family, whose var-lp_id is
// not yet probed, stays outside the pilot the same way; GRL-17 an absent or
// empty pilot admits every enabled profile.
func TestWFPilotSkipOnRealEngine(t *testing.T) {
	at := mustTime(t, "2026-11-22T10:00:00Z")
	shipped, _ := loadShippedEngineSettings(t)
	for _, tc := range []struct {
		name, ticket, alertname, profile string
		labels                           map[string]string
	}{
		{"gateway quote rate", "T-pilot", quotesAlert, "example-gw-quote-rate", nil},
		{"warehouse order latency", "T-wh", "ExampleWarehouseOrderExecutionLatencyMajor", "example-wh-order-exec-latency", nil},
		{"lp disconnects with unprobed var-lp_id", "T-lp", "ExampleGatewayLpDisconnectionsMajor", "example-gw-lp-disconnects", map[string]string{"lp_id": "lp-1"}},
		{"lp disconnects critical", "T-lp-crit", "ExampleGatewayLpDisconnectionsCritical", "example-gw-lp-disconnects", map[string]string{"lp_id": "lp-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings := shipped
			pilot, _ := settings["pilot"].(map[string]any)
			for _, admitted := range pilot["profiles"].([]any) {
				if admitted == tc.profile {
					t.Fatalf("shipped pilot admits %s", tc.profile)
				}
			}
			r := newEnrichRig(t, settings)
			r.mustApplyStart("aegis.ticket", tc.ticket, tc.ticket, shippedEvent(tc.ticket, tc.alertname, tc.labels), at)
			record := r.record(tc.ticket)
			requireDecision(t, record, "skipped", "not_in_pilot")
			if record.Data["profile"] != tc.profile {
				t.Fatalf("skipped profile = %v, want %s", record.Data["profile"], tc.profile)
			}
			if commands := r.takeCommands(); len(commands) != 0 {
				t.Fatalf("a not_in_pilot skip issued calls: %#v", commands)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		pilot func(map[string]any)
	}{
		{"absent pilot admits every enabled profile", func(s map[string]any) { delete(s, "pilot") }},
		{"empty pilot admits every enabled profile", func(s map[string]any) { s["pilot"] = map[string]any{"profiles": []any{}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings, _ := loadShippedEngineSettings(t)
			tc.pilot(settings)
			r := newEnrichRig(t, settings)
			r.mustApplyStart("aegis.ticket", "T-open", "T-open", shippedEvent("T-open", "ExampleWarehouseOrderExecutionLatencyMajor", nil), at)
			record := r.record("T-open")
			requireDecision(t, record, "started", "")
			if record.Data["profile"] != "example-wh-order-exec-latency" {
				t.Fatalf("started profile = %v", record.Data["profile"])
			}
			if commands := r.takeCommands(); len(commands) == 0 {
				t.Fatal("an admitted profile issued no call")
			}
		})
	}
}

// TestWFWindowKindsOnRealEngine checks GRL-19 (F-179): lookback:<dur> and
// since_previous windows and the max-window clamp on the real engine, using
// the shipped disconnects family admitted to the pilot.
func TestWFWindowKindsOnRealEngine(t *testing.T) {
	settings, _ := loadShippedEngineSettings(t)
	pilot, _ := settings["pilot"].(map[string]any)
	pilot["profiles"] = append(pilot["profiles"].([]any), "example-rt-client-disconnects")
	// Widen one effective item beyond window.max to exercise the clamp. The
	// loader's expansion puts each profile's effective items on the profile.
	profiles, _ := settings["profiles"].([]any)
	for _, raw := range profiles {
		profile, _ := raw.(map[string]any)
		if profile["name"] != "example-rt-client-disconnects" {
			continue
		}
		items, _ := profile["items"].([]any)
		for _, rawItem := range items {
			item, _ := rawItem.(map[string]any)
			if item["id"] == "p-disc" {
				item["window"] = "lookback:30h"
			}
		}
	}
	r := newEnrichRig(t, settings)
	at := mustTime(t, "2026-11-22T10:00:00Z")
	r.mustApplyStart("aegis.ticket", "T-disc", "T-disc", shippedEvent("T-disc", disconnMajor, nil), at)
	items := planItems(t, r.record("T-disc"), "full")
	const (
		hourMS = 3600 * 1000
		dayMS  = 24 * hourMS
		minMS  = 60 * 1000
	)
	startsMS := at.UnixMilli()
	anchorPlus31M := startsMS + 31*minMS
	query := findPlanItem(t, items, "q-disc")
	if number64(query["from_ms"]) != startsMS-hourMS || number64(query["to_ms"]) != startsMS+15*minMS {
		t.Fatalf("lookback:1h window = [%v, %v], want [09:00, 10:15]", query["from_ms"], query["to_ms"])
	}
	clamped := findPlanItem(t, items, "p-disc")
	if number64(clamped["to_ms"])-number64(clamped["from_ms"]) != dayMS {
		t.Fatalf("lookback:30h was not clamped to window.max: [%v, %v]", clamped["from_ms"], clamped["to_ms"])
	}
	// since_previous: after the first plan completes, a later repeat slice
	// reaches from the previous anchor to the new one.
	r.completePlan("T-disc", at)
	r.clock.Set(mustTime(t, "2026-11-22T10:31:00Z"))
	repeat := shippedEvent("T-disc", disconnMajor, nil)
	repeat["status"] = "firing"
	repeat["created_at"] = "2026-11-22T10:31:00Z"
	r.mustDeliver("aegis.ticket.repeat", "rep-disc-1", repeat, mustTime(t, "2026-11-22T10:31:00Z"))
	sliceItems := planItems(t, r.record("T-disc"), "slice-1")
	slice := findPlanItem(t, sliceItems, "p-disc")
	if number64(slice["from_ms"]) != startsMS || number64(slice["to_ms"]) != anchorPlus31M {
		t.Fatalf("since_previous window = [%v, %v], want [10:00, 10:31]", slice["from_ms"], slice["to_ms"])
	}
}

// TestWFRenderWaitThresholdOnRealEngine checks ENR-17 (F-173): the configured
// render_wait_max reaches the on_waiting CEL threshold on the real engine.
func TestWFRenderWaitThresholdOnRealEngine(t *testing.T) {
	settings, _ := loadShippedEngineSettings(t)
	render, _ := settings["render"].(map[string]any)
	render["mode"] = "enabled"
	settings["render_wait_max"] = "10m0s"
	r := newEnrichRig(t, settings)
	at := mustTime(t, "2026-11-22T10:00:00Z")
	r.mustApplyStart("aegis.ticket", "T-wait", "T-wait", shippedEvent("T-wait", majorAlert, nil), at)
	commands := r.takeCommands()
	var panelCommand *effectrt.Command
	for index := range commands {
		params, _ := commands[index].Args["params"].(map[string]any)
		item, _ := params["item"].(map[string]any)
		if _, ok := item["panel"].(map[string]any); ok {
			panelCommand = &commands[index]
			break
		}
	}
	if panelCommand == nil {
		t.Fatalf("no panel command with rendering enabled: %#v", commands)
	}
	before := r.requireRecord("T-wait").Data["decision"]
	r.sendWaiting(*panelCommand, at.Add(9*time.Minute), at, 1)
	if got := r.requireRecord("T-wait").Data["decision"]; !reflect.DeepEqual(got, before) {
		t.Fatalf("short render wait changed decision: before=%#v after=%#v", before, got)
	}
	requireLogReason(t, r, "process transition", "done")
	r.sendWaiting(*panelCommand, at.Add(11*time.Minute), at, 2)
	pending, _ := r.record("T-wait").Data["pending"].(map[string]any)
	entry, _ := pending["p-flow"].(map[string]any)
	if entry == nil || entry["outcome"] != "failed" || entry["code"] != "render_wait" {
		t.Fatalf("an 11m wait must fail the item: %#v", pending)
	}
}

// TestWFQuotedMatcherReachesEffectorEscaped checks GRL-18's quoted label
// value THEN (F-178): the raw value travels through the enrich engine's call
// chain (context_alert, query_run_summarize) and reaches the effector's
// production template build only as an escaped matcher.
func TestWFQuotedMatcherReachesEffectorEscaped(t *testing.T) {
	settings, _ := loadShippedEngineSettings(t)
	r := newEnrichRig(t, settings)
	at := mustTime(t, "2026-11-22T10:00:00Z")
	const quoted = `wheel"pod`
	r.mustApplyStart("aegis.ticket", "T-quote", "T-quote", shippedEvent("T-quote", majorAlert, map[string]string{"pod": quoted}), at)
	commands := r.takeCommands()
	var enrichCall *effectrt.Command
	for index := range commands {
		params, _ := commands[index].Args["params"].(map[string]any)
		item, _ := params["item"].(map[string]any)
		if _, ok := item["query"].(map[string]any); ok {
			enrichCall = &commands[index]
			break
		}
	}
	if enrichCall == nil {
		t.Fatalf("no query command: %#v", commands)
	}
	rawMatchers := nestedMatchers(t, enrichCall.Args, "params", "item", "query", "matchers")
	if rawMatchers["pod"] != quoted {
		t.Fatalf("the enrich call must carry the raw label value: %#v", rawMatchers)
	}
	// The call chain: context_alert forwards the query to query_run_summarize,
	// which emits the metrics.query_range command the effector consumes.
	contextEngine, contextPublisher := newModuleEngine(t, "context_alert", r.clock)
	if err := deliverModuleCommand(t, contextEngine, *enrichCall, at); err != nil {
		t.Fatalf("context_alert: %v", err)
	}
	queryCall := firstCommand(t, contextPublisher, "query_run_summarize")
	queryEngine, queryPublisher := newModuleEngine(t, "query_run_summarize", r.clock)
	if err := deliverModuleCommand(t, queryEngine, *queryCall, at); err != nil {
		t.Fatalf("query_run_summarize: %v", err)
	}
	effectorCommand := firstCommand(t, queryPublisher, "query_range")
	args, _ := effectorCommand.Args["matchers"].(map[string]any)
	if args["pod"] != quoted {
		t.Fatalf("the effector command must still carry the raw value: %#v", args)
	}
	// The production template registry of the metrics effector escapes it.
	templates := primitive.NewTemplateRegistry(map[string]string{"vm": "vm-uid-1"})
	// These are the EFC-15 entries derived by the shipped enrichment definition from the test
	// settings (ENR-23).
	registered, err := effectrt.LoadDefinitions("../../../procedures", effectrt.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	entries := registered.RegistrationEntries["enrich"]
	for _, entry := range entries["metrics"] {
		value, _ := entry.(map[string]any)
		if err := templates.Register(primitive.Template{
			ID: value["id"].(string), Kind: value["kind"].(string),
			Datasource: value["datasource"].(string), Text: value["template"].(string),
		}); err != nil {
			t.Fatalf("register %v: %v", value["id"], err)
		}
	}
	templateID, _ := effectorCommand.Args["template_id"].(string)
	datasource, _ := effectorCommand.Args["datasource"].(string)
	matchers := make(map[string]string, len(args))
	for name, value := range args {
		matchers[name] = value.(string)
	}
	built, failure := templates.Build(templateID, "metrics.query_range", datasource, matchers, nil)
	if failure != nil {
		t.Fatalf("build: %v", failure)
	}
	if !strings.Contains(built, `pod="wheel\"pod"`) {
		t.Fatalf("the matcher reached the query unescaped: %s", built)
	}
}

func nestedMatchers(t *testing.T, args map[string]any, path ...string) map[string]string {
	t.Helper()
	var current any = args
	for _, member := range path {
		mapping, ok := current.(map[string]any)
		if !ok {
			t.Fatalf("%s is not a mapping: %#v", member, current)
		}
		current = mapping[member]
	}
	out := make(map[string]string)
	for name, value := range current.(map[string]any) {
		out[name] = value.(string)
	}
	return out
}

func newModuleEngine(t *testing.T, name string, clock *lockedClock) (*effectrt.Engine, *publicationMemory) {
	t.Helper()
	definition, err := loadShippedDefinition(name)
	if err != nil {
		t.Fatalf("load %s: %v", name, err)
	}
	publisher := &publicationMemory{}
	engine, err := effectrt.New(definition, effectrt.Dependencies{
		Proc: newMemoryStore(clock.Now), Publisher: publisher, Scheduler: newSchedulerMemory(),
		Clock: clock.Now, Logger: slog.New(slog.DiscardHandler),
		Group: effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		t.Fatalf("engine %s: %v", name, err)
	}
	return engine, publisher
}

func deliverModuleCommand(t *testing.T, engine *effectrt.Engine, command effectrt.Command, at time.Time) error {
	t.Helper()
	return engine.Handle(context.Background(), effectrt.Delivery{
		Type: engine.Definition().Name, Subject: "aegis.cmd.proc." + engine.Definition().Name,
		Data: jsonBytes(t, command), MsgID: "cmd:" + command.CmdID, StreamTime: at,
	})
}

func firstCommand(t *testing.T, publisher *publicationMemory, opPart string) *effectrt.Command {
	t.Helper()
	for _, publication := range publisher.snapshot() {
		if !strings.Contains(publication.Subject, opPart) {
			continue
		}
		var command effectrt.Command
		if err := json.Unmarshal(publication.Data, &command); err != nil {
			t.Fatal(err)
		}
		return &command
	}
	t.Fatalf("no %s command published", opPart)
	return nil
}
