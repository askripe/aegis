package enrich

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/grafanalib"
	"gopkg.in/yaml.v3"
)

func TestENR21RootStatus(t *testing.T) {
	t.Run("concurrent repeat events", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "OPS-70")
		firstEngine := r.engine
		secondEngine := r.newEngine()
		at1 := mustTime(t, "2026-11-22T10:31:00Z")
		at2 := mustTime(t, "2026-11-22T10:32:00Z")
		deliveries := []struct {
			engine *effectrt.Engine
			event  map[string]any
			id     string
			at     time.Time
		}{
			{firstEngine, repeatAt(t, "OPS-70", "ticket-repeat:OPS-70:1", at1), "ticket-repeat:OPS-70:1", at1},
			{secondEngine, repeatAt(t, "OPS-70", "ticket-repeat:OPS-70:2", at2), "ticket-repeat:OPS-70:2", at2},
		}
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for _, delivery := range deliveries {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs <- delivery.engine.Handle(context.Background(), effectrt.Delivery{Type: "enrich", Subject: "aegis.ticket.repeat",
					Data: jsonBytes(t, delivery.event), MsgID: delivery.id, StreamTime: delivery.at})
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		record := r.requireRecord("OPS-70")
		planFor(t, record, "slice-1")
		if number64(record.Data["slices"]) != 1 || number64(record.Data["suppressed"]) != 1 {
			t.Fatalf("concurrent counters = %#v", record.Data)
		}
		requireDecision(t, record, "skipped", "in_flight")
		if record.State != "running" || record.Data["status"] != "running" {
			t.Fatalf("running status = %s/%v", record.State, record.Data["status"])
		}
		if commands := r.takeCommands(); len(commands) != 2 {
			t.Fatalf("CAS race armed %d slice calls: %v", len(commands), sortedCommandModules(commands))
		}
	})
}

func TestENR23SettingsValidation(t *testing.T) {
	t.Run("typo in settings", func(t *testing.T) {
		raw, err := os.ReadFile("../../../procedures/settings/enrichment.yaml")
		if err != nil {
			t.Fatal(err)
		}
		mutated := strings.Replace(string(raw), "params: {c: rt, svc: router, kind: execution}}", "params: {c: rt, svc: router, kind: execution}, panles: []}", 1)
		_, err = grafanalib.LoadSettings([]byte(mutated), grafanalib.LoadOptions{Datasources: map[string]string{"vm": "vm-uid"}})
		if err == nil || !strings.Contains(err.Error(), "panles") {
			t.Fatalf("typo rejection = %v", err)
		}
	})

	t.Run("invalid settings disable only enrich definition", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(dir, "settings"), 0o755); err != nil {
			t.Fatal(err)
		}
		copyFile := func(src, dst string) {
			data, err := os.ReadFile(src)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(dst, data, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		copyFile("../../../procedures/processes/enrich.yaml", filepath.Join(dir, "processes", "enrich.yaml"))
		copyFile("../../../procedures/processes/ticket.yaml", filepath.Join(dir, "processes", "ticket.yaml"))
		if err := os.MkdirAll(filepath.Join(dir, "variables"), 0o755); err != nil {
			t.Fatal(err)
		}
		copyFile("../../../procedures/variables/grafana.yaml", filepath.Join(dir, "variables", "grafana.yaml"))
		aggregate := []byte("kind: process\nname: aggregate\ninitial: idle\ncallable: true\nkeyed: true\ndepth: transparent\ntargets: [youtrack.comment]\nstates:\n  idle: {}\ntransitions:\n  start: '{\"state\":\"idle\",\"data\":{}}'\n")
		if err := os.WriteFile(filepath.Join(dir, "processes", "aggregate.yaml"), aggregate, 0o644); err != nil {
			t.Fatal(err)
		}
		copyFile("../../../procedures/settings/ticket.yaml", filepath.Join(dir, "settings", "ticket.yaml"))
		if err := os.WriteFile(filepath.Join(dir, "settings", "ticket.schema.json"), []byte(`{"type":"object"}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "settings", "enrichment.schema.json"), []byte(`{"type":"object","required":["enabled"],"properties":{"enabled":{"type":"boolean"}}}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "settings", "enrichment.yaml"), []byte("enabled: [\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		result, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(result.Disabled["enrich"], "settings:") {
			t.Fatalf("enrich disablement = %#v", result.Disabled)
		}
		if _, disabled := result.Disabled["ticket"]; disabled {
			t.Fatalf("ticket was disabled by enrichment settings: %#v", result.Disabled)
		}
	})
}

func TestENR24DisableSwitch(t *testing.T) {
	t.Run("emergency off", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "OPS-71")
		settings := cloneSettings(t, testSettings())
		settings["enabled"] = false
		r.restartWithSettings(settings, "R5")
		r.completeCommands(commands, mustTime(t, "2026-11-22T10:01:00Z"))
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("in-flight plan did not complete: %v", sortedCommandModules(note))
		}
		r.completeCommands(note, mustTime(t, "2026-11-22T10:02:00Z"))
		at := mustTime(t, "2026-11-22T10:40:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-71:1", repeatAt(t, "OPS-71", "ticket-repeat:OPS-71:1", at), at)
		requireDecision(t, r.requireRecord("OPS-71"), "skipped", "disabled")
		requireNoNewCommands(t, r)
	})

	t.Run("profile disable preserves existing plan", func(t *testing.T) {
		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "OPS-72")
		settings := cloneSettings(t, testSettings())
		settings["profiles"].([]any)[0].(map[string]any)["enabled"] = false
		r.restartWithSettings(settings, "R5")
		r.completeCommands(commands, mustTime(t, "2026-11-22T10:01:00Z"))
		if len(r.takeCommands()) != 1 {
			t.Fatal("profile disable interrupted existing plan")
		}
	})
}

func TestENR25LongLivedRootAndIdleTimeout(t *testing.T) {
	t.Run("repeat after expiry", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		r.seedRecord("OPS-6", "open", "expired", map[string]any{"instance": "old-instance", "slices": 5, "cap_posted": true}, nil)
		event := repeatEvent("OPS-6", "ticket-repeat:OPS-6:new", "2026-11-28T10:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-6:new", event, mustTime(t, "2026-11-28T10:00:00Z"))
		record := r.requireRecord("OPS-6")
		planFor(t, record, "full")
		if record.Data["instance"] == "old-instance" || number64(record.Data["slices"]) != 0 || record.Data["cap_posted"] != false {
			t.Fatalf("expired incarnation retained state: %#v", record.Data)
		}
		commands := r.takeCommands()
		r.completeCommands(commands, mustTime(t, "2026-11-28T10:01:00Z"))
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("restart note calls = %v", sortedCommandModules(note))
		}
		marker := note[0].Args["params"].(map[string]any)["marker"]
		want := "Aegis-Enrichment-ID: v1:" + record.Data["instance"].(string) + ":full"
		if marker != want {
			t.Fatalf("restart marker = %v, want %s", marker, want)
		}
	})

	t.Run("idle timer rearmed by repeats without slots", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		resolved := repeatEvent("OPS-10", "ticket-repeat:OPS-10:day0", "2026-11-22T10:00:00Z")
		resolved["status"] = "resolved"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-10:day0", resolved, mustTime(t, "2026-11-22T10:00:00Z"))
		day5 := repeatEvent("OPS-10", "ticket-repeat:OPS-10:day5", "2026-11-27T10:00:00Z")
		day5["status"] = "resolved"
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:OPS-10:day5", day5, mustTime(t, "2026-11-27T10:00:00Z"))
		record := r.requireRecord("OPS-10")
		if len(record.Slots) != 0 {
			t.Fatalf("setup has armed slots: %#v", record.Slots)
		}
		var idle *effectrt.Timer
		for _, timer := range r.scheduler.snapshot() {
			if timer.Name == "sys:idle" {
				copy := timer
				idle = &copy
			}
		}
		if idle == nil || !idle.Due.Equal(mustTime(t, "2026-12-03T10:00:00Z")) {
			t.Fatalf("idle deadline = %#v", idle)
		}
		r.clock.Set(mustTime(t, "2026-12-02T10:00:00Z"))
		if r.requireRecord("OPS-10").Status != "running" {
			t.Fatal("root expired before rearmed deadline")
		}
		r.fireTimer("sys:idle")
		if r.requireRecord("OPS-10").Status != "expired" {
			t.Fatalf("root status after idle = %s", r.requireRecord("OPS-10").Status)
		}
	})
}

func TestENR29SettingsLoadChecks(t *testing.T) {
	raw, err := os.ReadFile("../../../procedures/settings/enrichment.yaml")
	if err != nil {
		t.Fatal(err)
	}
	base := string(raw)
	for _, tc := range []struct {
		name, want string
		mutate     func(string) string
		opts       grafanalib.LoadOptions
	}{
		{name: "unknown field", want: "panles", mutate: func(s string) string {
			return strings.Replace(s, "params: {c: rt, svc: router, kind: execution}}", "params: {c: rt, svc: router, kind: execution}, panles: []}", 1)
		}},
		{name: "wrong type", want: "max_slices", mutate: func(s string) string { return strings.Replace(s, "max_slices: 5", "max_slices: five", 1) }},
		{name: "range", want: "min_interval", mutate: func(s string) string { return strings.Replace(s, "min_interval: 30m", "min_interval: 1m", 1) }},
		{name: "unknown on closed", want: "on_closed", mutate: func(s string) string { return strings.Replace(s, "on_closed: finish", "on_closed: drop", 1) }},
		{name: "duplicate profile", want: "duplicate profile", mutate: func(s string) string {
			return strings.Replace(s, "name: example-rt-order-recv-latency", "name: example-rt-order-exec-latency", 1)
		}},
		{name: "duplicate item", want: "duplicate", mutate: func(s string) string { return strings.Replace(s, "id: p-flow", "id: q-latency", 1) }},
		{name: "item id grammar", want: "id", mutate: func(s string) string { return strings.Replace(s, "id: p-flow", "id: P!", 1) }},
		{name: "unmatched extends", want: "extends", mutate: func(s string) string { return strings.Replace(s, "extends: order-latency", "extends: missing", 1) }},
		{name: "unmatched explore", want: "explore", mutate: func(s string) string {
			return strings.Replace(s, "explore: {from: q-latency}", "explore: {from: missing}", 1)
		}},
		{name: "unmatched compare", want: "compare", mutate: func(s string) string {
			return strings.Replace(s, "compare: {offset: 24h, items: [p-flow, q-latency]}", "compare: {offset: 24h, items: [missing]}", 1)
		}},
		{name: "invalid variable label", want: "vars", mutate: func(s string) string {
			return strings.Replace(s, "client_id: label:client_id", "client_id: label:bad-label", 1)
		}},
		{name: "invalid matcher", want: "matchers", mutate: func(s string) string {
			return strings.Replace(s, "matchers: [kubernetes_cluster_name, client_id, pod]", "matchers: [bad-label]", 1)
		}},
		{name: "panel missing dashboard", want: "dashboard", mutate: func(s string) string {
			return strings.Replace(s, "panel: {dashboard: example-v2-orders,", "panel: {", 1)
		}},
		{name: "snapshot filter without team", want: "filter_labels", mutate: func(s string) string {
			return strings.Replace(s, "active_alerts: {}", "active_alerts: {filter_labels: [kubernetes_cluster_name]}", 1)
		}},
		{name: "unknown datasource alias", want: "datasource", mutate: func(s string) string { return strings.Replace(s, "datasource: vm", "datasource: vm2", 1) }},
		{name: "too many slices", want: "max_slices", mutate: func(s string) string { return strings.Replace(s, "max_slices: 5", "max_slices: 19", 1) }},
		{name: "too many renders", want: "max_renders_total", mutate: func(s string) string { return strings.Replace(s, "max_renders_total: 30", "max_renders_total: 31", 1) }},
		{name: "runbook prefix", want: "runbook_prefixes", mutate: func(s string) string {
			return strings.Replace(s, "https://yt.example/articles/", "http://yt.example/articles/", 1)
		}},
		{name: "nested profile parameter", want: "params", mutate: func(s string) string {
			return strings.Replace(s, "params: {c: rt,", "params: {key: '${label.lp_id}', c: rt,", 1)
		}},
		{name: "template grammar", want: "enrich.example-rt-order-exec-latency.q-up", mutate: func(s string) string { return strings.Replace(s, "up{ {{selector}} }", "up{{{matchers}}}", 1) }},
		{name: "base URL mismatch", want: "grafana_base", mutate: func(s string) string { return s }, opts: grafanalib.LoadOptions{Datasources: map[string]string{"vm": "vm-uid"}, GrafanaBaseURL: "https://grafana.other.example"}},
		{name: "registration failure", want: "registration", mutate: func(s string) string { return s }, opts: grafanalib.LoadOptions{Datasources: map[string]string{"vm": "vm-uid"}, Register: func(grafanalib.TemplateRegistration) error { return fmt.Errorf("registration rejected") }}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts
			if opts.Datasources == nil {
				opts.Datasources = map[string]string{"vm": "vm-uid"}
			}
			_, err := grafanalib.LoadSettings([]byte(tc.mutate(base)), opts)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validation error = %v, want substring %q", err, tc.want)
			}
		})
	}

	t.Run("shipped settings valid", func(t *testing.T) {
		settings, err := grafanalib.LoadSettings(raw, grafanalib.LoadOptions{Datasources: map[string]string{"vm": "vm-uid"}, GrafanaBaseURL: "https://grafana.example"})
		if err != nil {
			t.Fatalf("shipped settings rejected: %v", err)
		}
		if len(settings.Effective) == 0 || settings.Defaults.Repeat.MinInterval.Duration() != 30*time.Minute {
			t.Fatalf("effective settings = %#v", settings)
		}
	})

	t.Run("settings YAML remains data not process", func(t *testing.T) {
		var document map[string]any
		if err := yaml.Unmarshal(raw, &document); err != nil {
			t.Fatal(err)
		}
		if _, isProcess := document["kind"]; isProcess {
			t.Fatal("settings file declares a process kind")
		}
	})
}
