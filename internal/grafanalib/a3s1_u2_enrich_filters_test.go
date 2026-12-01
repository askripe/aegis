package grafanalib

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// GRL-12 snapshot filter rules asserted on the real enrich procedure
// (procedures/processes/enrich.yaml) loaded through the production definition
// loader with the shipped settings (optionally patched) and run by the real
// effectrt engine. They replace assertions that exercised Go copies of the
// snapshot filter defaulting and of the event matcher derivation: the default
// filter set is kubernetes_cluster_name, team and category; a declared
// filter_labels list replaces it; an absent filter label omits the item with
// missing_label; event values reach the snapshot matchers raw; a filter list
// without team or kubernetes_cluster_name disables the enrich type at load.

// a3u2OrderLatencyAlerts is the active_alerts item of the order-latency
// family in the shipped settings (its first occurrence in the file).
const a3u2OrderLatencyAlerts = "      - {id: alerts, active_alerts: {}}\n"

var (
	a3u2EnrichOnce sync.Once
	a3u2EnrichDef  *effectrt.Definition
	a3u2EnrichErr  string
)

// a3u2ShippedEnrich loads the shipped procedures tree once through the
// production definition loader (compiling enrich.yaml takes seconds) and
// returns the real enrich definition.
func a3u2ShippedEnrich(t *testing.T) *effectrt.Definition {
	t.Helper()
	a3u2EnrichOnce.Do(func() {
		registerProductionEnrichLinks(t)
		loaded, err := effectrt.LoadDefinitions(filepath.Join("..", "..", "procedures"), effectrt.LoadOptions{})
		switch {
		case err != nil:
			a3u2EnrichErr = "LoadDefinitions: " + err.Error()
		case loaded.Disabled["enrich"] != "":
			a3u2EnrichErr = "shipped enrich disabled: " + loaded.Disabled["enrich"]
		default:
			a3u2EnrichDef = loaded.Definitions["enrich"]
		}
	})
	if a3u2EnrichErr != "" {
		t.Fatal(a3u2EnrichErr)
	}
	return a3u2EnrichDef
}

// a3u2EnrichWithSettings returns a copy of the real enrich definition whose
// settings are the given document validated and expanded by the production
// settings validator (the same path the binary uses).
func a3u2EnrichWithSettings(t *testing.T, settings string) *effectrt.Definition {
	t.Helper()
	base := a3u2ShippedEnrich(t)
	loaded := loadProductionEnrich(t, settings)
	if reason, disabled := loaded.Disabled["enrich"]; disabled {
		t.Fatalf("enrich disabled: %s", reason)
	}
	def := base.Module()
	def.Settings = loaded.Definitions["enrich"].Settings
	def.SettingsRevision = loaded.Definitions["enrich"].SettingsRevision
	return &def
}

type a3u2EnrichRun struct {
	store *memoryStore
	bus   *memoryBus
}

// a3u2StartEnrich runs the created-ticket start transition of the real
// enrich procedure for one event of the order-latency Major alert.
func a3u2StartEnrich(t *testing.T, settings, ticket string, labels map[string]any) a3u2EnrichRun {
	t.Helper()
	def := a3u2EnrichWithSettings(t, settings)
	run := a3u2EnrichRun{store: newMemoryStore(), bus: &memoryBus{}}
	engine, err := effectrt.New(def, effectrt.Dependencies{
		Proc: run.store, Publisher: run.bus,
		Scheduler: SchedulerFuncs{
			ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
			CancelFunc: func(context.Context, string) error { return nil },
		},
		Clock: func() time.Time { return runtimeTestTime },
	})
	if err != nil {
		t.Fatalf("new enrich engine: %v", err)
	}
	merged := map[string]any{
		"kubernetes_cluster_name": "example-primary", "namespace": "prod", "team": "example",
		"category": "latency", "client_id": "client-a", "pod": "pod-1",
	}
	for k, v := range labels {
		if v == nil {
			delete(merged, k)
			continue
		}
		merged[k] = v
	}
	data := map[string]any{
		"schema_version": 1, "ticket": ticket, "link": "link.abc", "episode": "42",
		"alertname": "ExampleRouterOrderExecutionLatencyMajor", "labels": merged,
		"starts_at": "2026-11-22T10:00:00Z", "created_at": "2026-11-22T10:00:00Z",
		"runbook_url": "https://yt.example/articles/example-latency",
	}
	event := effectrt.Event{Kind: "start", Subject: "aegis.ticket", ID: ticket, Data: data, At: runtimeTestTime,
		Key: ticket, PID: effectrt.ProcessID("enrich", ticket)}
	if err := engine.Apply(context.Background(), event); err != nil {
		t.Fatalf("apply start %s: %v", ticket, err)
	}
	return run
}

// a3u2SnapshotCommands returns the snapshot_active_alerts commands the start
// transition published, and the names of every published module command.
func a3u2SnapshotCommands(t *testing.T, run a3u2EnrichRun) ([]effectrt.Command, []string) {
	t.Helper()
	var snapshots []effectrt.Command
	var modules []string
	for _, call := range run.bus.takeCommands(t) {
		modules = append(modules, call.Command.Op)
		if call.Command.Target == "proc" && call.Command.Op == "snapshot_active_alerts" {
			snapshots = append(snapshots, call.Command)
		}
	}
	return snapshots, modules
}

func a3u2PatchedSettings(t *testing.T, filter string) string {
	t.Helper()
	shipped := string(shippedYAML(t))
	if !strings.Contains(shipped, a3u2OrderLatencyAlerts) {
		t.Fatalf("shipped settings lost the order-latency active_alerts item %q", a3u2OrderLatencyAlerts)
	}
	return strings.Replace(shipped, a3u2OrderLatencyAlerts, "      - {id: alerts, active_alerts: {filter_labels: "+filter+"}}\n", 1)
}

func TestGRL12SnapshotFiltersOnRealEnrichProcedure(t *testing.T) {
	t.Run("default filter set from the event", func(t *testing.T) {
		run := a3u2StartEnrich(t, string(shippedYAML(t)), "T-a3u2-default", map[string]any{"client_id": `a"b`})
		snapshots, modules := a3u2SnapshotCommands(t, run)
		if len(snapshots) != 1 {
			t.Fatalf("snapshot commands = %d, published %v", len(snapshots), modules)
		}
		params := snapshots[0].Args["params"].(map[string]any)
		want := `{"category":"latency","kubernetes_cluster_name":"example-primary","team":"example"}`
		if got := a3u2JSON(t, params["matchers"]); got != want {
			t.Fatalf("default snapshot matchers:\n got %s\nwant %s", got, want)
		}
	})
	t.Run("declared filter list replaces the default and keeps raw values", func(t *testing.T) {
		run := a3u2StartEnrich(t, a3u2PatchedSettings(t, "[team, kubernetes_cluster_name, data_type]"), "T-a3u2-custom",
			map[string]any{"data_type": `q"x`})
		snapshots, modules := a3u2SnapshotCommands(t, run)
		if len(snapshots) != 1 {
			t.Fatalf("snapshot commands = %d, published %v", len(snapshots), modules)
		}
		params := snapshots[0].Args["params"].(map[string]any)
		want := `{"data_type":"q\"x","kubernetes_cluster_name":"example-primary","team":"example"}`
		if got := a3u2JSON(t, params["matchers"]); got != want {
			t.Fatalf("custom snapshot matchers:\n got %s\nwant %s", got, want)
		}
	})
	t.Run("absent declared filter label omits the item with missing_label", func(t *testing.T) {
		run := a3u2StartEnrich(t, a3u2PatchedSettings(t, "[team, kubernetes_cluster_name, data_type]"), "T-a3u2-missing", nil)
		snapshots, modules := a3u2SnapshotCommands(t, run)
		if len(snapshots) != 0 {
			t.Fatalf("snapshot planned without its filter label: %#v", snapshots[0].Args)
		}
		if len(modules) == 0 {
			t.Fatal("the other items of the plan were not started")
		}
		a3u2RequireMissingLabel(t, run, "T-a3u2-missing")
	})
	t.Run("absent default filter label omits the item with missing_label", func(t *testing.T) {
		run := a3u2StartEnrich(t, string(shippedYAML(t)), "T-a3u2-nocat", map[string]any{"category": nil})
		snapshots, modules := a3u2SnapshotCommands(t, run)
		if len(snapshots) != 0 {
			t.Fatalf("snapshot planned without category: %#v", snapshots[0].Args)
		}
		if len(modules) == 0 {
			t.Fatal("the other items of the plan were not started")
		}
		a3u2RequireMissingLabel(t, run, "T-a3u2-nocat")
	})
	for _, filter := range []string{"[kubernetes_cluster_name]", "[team]", "[team, category]"} {
		t.Run("filter "+filter+" lacking team or cluster disables enrich", func(t *testing.T) {
			loaded := loadProductionEnrich(t, a3u2PatchedSettings(t, filter))
			reason := productionDisabled(t, loaded)
			if !strings.Contains(reason, "active_alerts.filter_labels") {
				t.Fatalf("disable reason = %q", reason)
			}
		})
	}
}

// a3u2RequireMissingLabel checks that the enrich record carries the omitted
// alerts item with empty prepared text and note "missing_label", and that no
// plan item named alerts was planned.
func a3u2RequireMissingLabel(t *testing.T, run a3u2EnrichRun, ticket string) {
	t.Helper()
	entry, err := run.store.Get(context.Background(), "proc.enrich."+effectrt.ProcessID("enrich", ticket))
	if err != nil {
		t.Fatal(err)
	}
	var record struct {
		Data struct {
			Pending map[string]struct {
				Outcome string `json:"outcome"`
				Text    string `json:"text"`
				Note    string `json:"note"`
			} `json:"pending"`
			Plans map[string]struct {
				Items []struct {
					ID string `json:"id"`
				} `json:"items"`
			} `json:"plans"`
		} `json:"data"`
	}
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	if got := record.Data.Pending["alerts"]; got.Text != "" || got.Note != "missing_label" || got.Outcome != "complete" {
		t.Fatalf("alerts pending = %#v, want empty prepared text with the missing_label note", got)
	}
	full, ok := record.Data.Plans["full"]
	if !ok || len(full.Items) == 0 {
		t.Fatalf("no full plan items: %#v", record.Data.Plans)
	}
	for _, item := range full.Items {
		if item.ID == "alerts" {
			t.Fatal("alerts item planned although its filter label is absent")
		}
	}
}
