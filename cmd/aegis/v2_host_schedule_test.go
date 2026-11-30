package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// writeReconcileGateProcess writes a minimal reconcile_gate definition whose
// schedule carries the default cron literal, plus its settings file. cron
// selects the reconcile.cron value of the settings document.
func writeReconcileGateProcess(t *testing.T, cron string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "settings"), 0o700); err != nil {
		t.Fatal(err)
	}
	definition := `kind: process
name: reconcile_gate
initial: idle
start:
  - subject: aegis.reconcile.request
    key: 'has(event.data.scope) ? event.data.scope : "all"'
settings:
  file: reconcile.yaml
  schema: reconcile.yaml
lifetime: open
idle_timeout: 144h
schedules:
  - name: cron
    cron: 17 */6 * * *
    key: all
states:
  idle: {}
transitions:
  start: '{"state":"idle","data":{}}'
`
	if err := os.WriteFile(filepath.Join(dir, "processes", "reconcile_gate.yaml"), []byte(definition), 0o600); err != nil {
		t.Fatal(err)
	}
	settings := "{}"
	if cron != "" {
		settings = `{"cron": "` + cron + `"}`
	}
	if err := os.WriteFile(filepath.Join(dir, "settings", "reconcile.yaml"), []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestV2SchedulesFollowReconcileCronSetting pins RCN-1 through the extracted
// schedule construction: the recurring schedule named "cron" of a definition
// that loaded a settings document uses the reconcile.cron member instead of
// the definition literal, and falls back to the literal without the member.
func TestV2SchedulesFollowReconcileCronSetting(t *testing.T) {
	t.Run("setting_overrides_the_literal", func(t *testing.T) {
		dir := writeReconcileGateProcess(t, "23 */3 * * *")
		loaded, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		schedules := v2Schedules(loaded.Definitions)
		if len(schedules) != 1 {
			t.Fatalf("schedules = %+v, want the single cron schedule", schedules)
		}
		if schedules[0].Type != "reconcile_gate" || schedules[0].Name != "cron" || schedules[0].Key != "all" {
			t.Fatalf("schedule identity = %+v", schedules[0])
		}
		if schedules[0].Cron != "23 */3 * * *" {
			t.Fatalf("schedule cron = %q, want the loaded reconcile.cron setting", schedules[0].Cron)
		}
	})
	t.Run("literal_without_the_setting", func(t *testing.T) {
		dir := writeReconcileGateProcess(t, "")
		loaded, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		schedules := v2Schedules(loaded.Definitions)
		if len(schedules) != 1 || schedules[0].Cron != "17 */6 * * *" {
			t.Fatalf("schedules = %+v, want the definition literal", schedules)
		}
	})
}

// TestV2ReconcileCronSettingStoredUnderCronReconcileGate drives the schedule
// construction of buildV2Host through the production cron.Ensure against a
// loopback server: a non-default reconcile.cron is the expression stored
// under cron.reconcile_gate.cron in aegis_timers.
func TestV2ReconcileCronSettingStoredUnderCronReconcileGate(t *testing.T) {
	server := testnats.Start(t)
	dir := writeReconcileGateProcess(t, "23 */3 * * *")
	cfg := roleTestConfig(t, server.URL(), dir)
	conn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("create stores: %v", err)
	}
	defer conn.Close()
	timers, err := conn.Store(store.KindTimers)
	if err != nil {
		t.Fatal(err)
	}
	locks, err := conn.Store(store.KindLocks)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	registryStore, err := conn.Store(store.KindRegistry)
	if err != nil {
		t.Fatal(err)
	}
	mapper, err := host.NewSubjectMapper(cfg.Host.Mode)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	publisher := schedulerPublisher(conn.BusV2(), mapper)
	oneShot, err := scheduler.New(scheduler.Config{
		Timers: timers, Locks: locks, Publisher: publisher, Holder: "schedule-test",
		ServerNow: conn.ServerTime, Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	cron, err := scheduler.NewCron(scheduler.CronConfig{
		Timers: timers, Catalog: catalog, Registry: registryStore, Publisher: publisher,
		Lease: oneShot.Lease(), Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := loadV2Definitions(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := cron.Ensure(context.Background(), v2Schedules(loaded.Definitions)); err != nil {
		t.Fatal(err)
	}
	entry, err := timers.Get(context.Background(), "cron.reconcile_gate.cron")
	if err != nil {
		t.Fatal(err)
	}
	var record struct {
		Cron string `json:"cron"`
	}
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	if record.Cron != "23 */3 * * *" {
		t.Fatalf("cron.reconcile_gate.cron = %q, want the non-default reconcile.cron setting", record.Cron)
	}
}

// TestV2SchedulesCronOverrideOnlyForReconcileGate pins F-152: a schedule named
// cron of another definition keeps its literal even when its settings carry a
// cron member, because RCN-1's placeholder belongs to reconcile_gate only.
func TestV2SchedulesCronOverrideOnlyForReconcileGate(t *testing.T) {
	catalog := effectrt.Catalog{
		"other": &effectrt.Definition{
			Name: "other", DefinitionRev: "rev-other",
			Schedules: []effectrt.Schedule{{Name: "cron", Cron: "5 * * * *", Key: "all"}},
			Settings:  map[string]any{"cron": "7 * * * *"},
		},
		"reconcile_gate": &effectrt.Definition{
			Name: "reconcile_gate", DefinitionRev: "rev-gate",
			Schedules: []effectrt.Schedule{{Name: "cron", Cron: "17 */6 * * *", Key: "all"}},
			Settings:  map[string]any{"cron": "23 */3 * * *"},
		},
	}
	got := map[string]string{}
	for _, schedule := range v2Schedules(catalog) {
		got[schedule.Type] = schedule.Cron
	}
	if got["other"] != "5 * * * *" {
		t.Fatalf("other schedule cron = %q, want its literal", got["other"])
	}
	if got["reconcile_gate"] != "23 */3 * * *" {
		t.Fatalf("reconcile_gate schedule cron = %q, want the reconcile.cron setting", got["reconcile_gate"])
	}
}
