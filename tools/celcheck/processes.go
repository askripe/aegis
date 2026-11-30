package main

import (
	"fmt"
	"path/filepath"
	"sort"
)

var grafanaLayers = map[string]string{
	"context_alert": "high", "compare_past_period": "high",
	"snapshot_active_alerts": "high", "ticket_note": "high",
	"panel_resolve": "low", "panel_render_attach": "low",
	"query_run_summarize": "low", "alerts_query": "low",
	"ticket_comment_once": "low",
}

var grafanaAllowedCalls = map[string]map[string]bool{
	"enrich":                 stringSet("context_alert", "compare_past_period", "snapshot_active_alerts", "ticket_note"),
	"context_alert":          stringSet("panel_resolve", "panel_render_attach", "query_run_summarize"),
	"compare_past_period":    stringSet("panel_resolve", "panel_render_attach", "query_run_summarize"),
	"snapshot_active_alerts": stringSet("alerts_query"),
	"ticket_note":            stringSet("ticket_comment_once"),
	"panel_resolve":          stringSet("grafana.dashboard"),
	"panel_render_attach":    stringSet("aggregate", "youtrack.attach"),
	"query_run_summarize":    stringSet("metrics.query", "metrics.query_range", "logs.query_range"),
	"alerts_query":           stringSet("alerts.snapshot"),
	"ticket_comment_once":    stringSet("aggregate"),
}

func stringSet(values ...string) map[string]bool {
	out := map[string]bool{}
	for _, value := range values {
		out[value] = true
	}
	return out
}

// checkProcesses validates the GRL metadata that is intentionally independent
// of runtime target existence. Other process types keep their own loaders.
func checkProcesses(dir string, failed *int) {
	files, _ := filepath.Glob(filepath.Join(dir, "processes", "*.yaml"))
	sort.Strings(files)
	for _, file := range files {
		top, err := load(file)
		c := &checker{file: file, failed: failed}
		if err != nil {
			c.fail(err)
			continue
		}
		name, _ := text(top["name"])
		calls, callsOK := stringList(top["calls"])
		_, library := grafanaLayers[name]
		if name == "enrich" {
			library = true
			if top["calls"] == nil {
				calls, callsOK = stringList(top["targets"])
			}
		}
		if !library {
			continue
		}
		if expected := grafanaLayers[name]; expected != "" {
			layer, _ := text(top["layer"])
			if layer != expected {
				c.fail("layer declaration:", name, "got", layer, "want", expected)
			}
		}
		if !callsOK {
			c.fail("calls is not a list of unique target names:", name)
			continue
		}
		for _, target := range calls {
			if !grafanaAllowedCalls[name][target] {
				c.fail(fmt.Sprintf("layer violation: %s -> %s", name, target))
			}
		}
		if name != "enrich" {
			targets, targetsOK := stringList(top["targets"])
			if !targetsOK || !sameStrings(calls, targets) {
				c.fail("calls and runtime targets differ:", name)
			}
		}
	}
}

func stringList(value any) ([]string, bool) {
	if value == nil {
		return nil, false
	}
	list, ok := value.([]any)
	if !ok {
		return nil, false
	}
	seen := map[string]bool{}
	out := []string{}
	for _, entry := range list {
		s, ok := text(entry)
		if !ok || s == "" || seen[s] {
			return nil, false
		}
		seen[s] = true
		out = append(out, s)
	}
	return out, true
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	a, b = append([]string(nil), a...), append([]string(nil), b...)
	sort.Strings(a)
	sort.Strings(b)
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// The ITI-A-448 child-list ledger check (GRL-21, tasks 5.6) has one
// repository copy: internal/grafanalib/ledger_test.go coverageLedger, asserted by
// the grafanalib ledger tests. E-26 / F-140 removed this second frozen copy
// (which had drifted: it lacked ITI-A-479, ITI-A-480 and ITI-A-481).
