package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effectors/youtrack"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func writeAGG1Procedures(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	for _, relative := range []string{
		"processes/aggregate.yaml", "processes/ticket.yaml",
		"settings/aggregate.yaml", "settings/ticket.yaml", "settings/ticket.schema.json",
	} {
		data, err := os.ReadFile(filepath.Join("../../procedures", relative))
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, relative)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

type agg1Scheduler struct{ timers map[string]effectrt.Timer }

func (s *agg1Scheduler) Arm(_ context.Context, timer effectrt.Timer) error {
	s.timers[timer.TimerID] = timer
	return nil
}

func (s *agg1Scheduler) Cancel(_ context.Context, id string) error {
	delete(s.timers, id)
	return nil
}

func waitAGG1(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

func aggregateTestDelivery(command map[string]any, key string, issuedAt time.Time) effectrt.Delivery {
	data, _ := json.Marshal(command)
	return effectrt.Delivery{Type: "aggregate", Subject: "aegis.cmd.proc.aggregate", Data: data, MsgID: "cmd:" + fmt.Sprint(command["cmd_id"]), Seq: 100, StreamTime: issuedAt}
}

func aggregateTestCommand(family, key, itemKey string, payload, sinkArgs map[string]any, at time.Time) map[string]any {
	id := "agg1-" + itemKey
	return map[string]any{
		"v": 1, "kind": "command", "cmd_id": id, "effect_key": strings.Repeat("a", 40), "corr": "caller." + id,
		"target": "proc", "op": "aggregate", "caller": map[string]any{"type": "ticket", "pid": strings.Repeat("b", 32), "slot": "comment.0", "gen": 1, "depth": 2},
		"reply_to": "aegis.res.ticket", "args": map[string]any{"family": family, "key": family + ":" + key, "item_key": itemKey, "payload": payload, "sink_args": sinkArgs},
		"issued_at": at.Format(time.RFC3339Nano), "not_after": at.Add(time.Hour).Format(time.RFC3339Nano),
		"retry": map[string]any{"max_attempts": 3, "backoff": "1s", "backoff_max": "30s"}, "key": family + ":" + key,
	}
}

func TestAGG1ProductionCompositionWithoutGrafana(t *testing.T) {
	ctx := context.Background()
	server := testnats.Start(t)
	root := writeAGG1Procedures(t)
	cfg := roleTestConfig(t, server.URL(), root)
	logger := slog.New(slog.DiscardHandler)
	conn, err := openV2Host(ctx, cfg, false, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	effects, err := conn.Store(store.KindEffects)
	if err != nil {
		t.Fatal(err)
	}
	locks, err := conn.Store(store.KindLocks)
	if err != nil {
		t.Fatal(err)
	}
	external, err := youtrack.New(youtrack.Config{
		BaseURL: "http://127.0.0.1:1", Effects: effects, Locks: locks,
		Projects: []string{"ITI"}, CreateGrace: 10 * time.Second, RepeatMax: 1, RepeatMaxSet: true,
		Instance: "yt-agg1", Version: "2.0.0", Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal(registryManifest(external.Manifest()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Create(ctx, "manifest.youtrack", manifest); err != nil {
		t.Fatal(err)
	}

	offline, err := loadV2Definitions(cfg)
	if err != nil {
		t.Fatal(err)
	}
	halts := effectrt.NewHaltSet()
	facade, err := host.NewRegistryFacade(conn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: time.Second, Clock: connectionClock{conn: conn}, Logger: logger,
	}, "host-agg1", "2.0.0", time.Now().UTC(), halts, host.RegistryTypes(offline))
	if err != nil {
		t.Fatal(err)
	}
	if err := facade.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer facade.DeleteInstance(ctx)
	waitAGG1(t, "the YouTrack catalog watch", func() bool {
		return facade.RuntimeView().Resolve("youtrack.comment").State != registry.Unknown
	})
	loaded, err := loadV2DefinitionsWithOperations(cfg, facade.OperationRegistered(ctx))
	if err != nil {
		t.Fatal(err)
	}
	facade.ReplaceTypes(host.RegistryTypes(loaded))
	for _, name := range []string{"aggregate", "ticket"} {
		if reason := loaded.Disabled[name]; reason != "" {
			t.Fatalf("%s disabled without Grafana: %s", name, reason)
		}
	}
	families := loaded.Definitions["aggregate"].Settings.(map[string]any)["families"].(map[string]any)
	if _, present := families["render_coalesce"]; present || families["yt_repeat"] == nil {
		t.Fatalf("aggregate family selection without Grafana = %#v", families)
	}

	proc, err := conn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	timers := map[string]effectrt.Timer{}
	scheduler := &agg1Scheduler{timers: timers}
	runtimeSet, err := host.BuildRuntime(loaded, host.RuntimeEnvironment{
		ProceduresDir: root, Proc: proc, Data: conn.Data(), Catalog: catalog, Bus: conn.BusV2(),
		Scheduler: scheduler,
		Registry:  facade.RuntimeView(), Halts: halts, Clock: conn.ServerTime, Logger: logger, Instance: "host-agg1",
	})
	if err != nil {
		t.Fatal(err)
	}
	driver := host.NewEffectConsumerDriver(conn.JetStream(), "AEGIS", conn.Bus(), runtimeSet.Consumers, logger)
	defer driver.Close()
	mapper, err := host.NewSubjectMapper(host.NormalMode)
	if err != nil {
		t.Fatal(err)
	}
	for _, definition := range runtimeSet.Types {
		if definition.Name != "aggregate" && definition.Name != "ticket" {
			continue
		}
		spec, err := host.ProcessConsumer(mapper, definition, cfg.Host.Type(definition.Name))
		if err != nil {
			t.Fatal(err)
		}
		if err := driver.Ensure(ctx, spec); err != nil {
			t.Fatal(err)
		}
		if definition.Name == "aggregate" {
			if err := facade.RegisterModule(ctx, host.ModuleRegistration{
				Type: definition.Name, Instance: "host-agg1", DefinitionRev: definition.DefinitionRev,
				SettingsRevision: definition.SettingsRevision, Callable: definition.Callable, Keyed: definition.Keyed,
				Targets: definition.Targets, DynamicTargets: definition.DynamicTargets,
				ArgsSchema: definition.ArgsSchema, OutputSchema: definition.OutputSchema,
			}); err != nil {
				t.Fatal(err)
			}
			waitAGG1(t, "the aggregate module registration", func() bool {
				return facade.RuntimeView().Resolve("aggregate").State == registry.Available
			})
		}
		if err := facade.EnsureType(ctx, definition); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"aggregate", "ticket"} {
		if !facade.Running(name) {
			t.Fatalf("%s did not run without Grafana: %#v", name, facade.View().Snapshot)
		}
	}

	messages := make(chan bus.Message, 32)
	if err := conn.Bus().Consume(ctx, bus.ConsumerSpec{Name: "agg1-observer", Subject: "aegis.>", Concurrency: 4, MaxAckPending: 32}, func(_ context.Context, message bus.Message) error {
		messages <- message
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	engine := runtimeSet.Consumers["aggregate"].Engine
	at := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	command := aggregateTestCommand("yt_repeat", "ITI-AGG1", "repeat:1", map[string]any{"text": "one"}, map[string]any{"issue": "ITI-AGG1"}, at)
	if err := engine.Handle(ctx, aggregateTestDelivery(command, "yt_repeat:ITI-AGG1", at)); err != nil {
		t.Fatal(err)
	}
	var flush *effectrt.Timer
	for _, timer := range timers {
		if timer.Name == "flush" {
			copy := timer
			flush = &copy
			break
		}
	}
	if flush == nil {
		t.Fatal("yt_repeat did not arm its window flush")
	}
	if err := engine.Handle(ctx, effectrt.Delivery{Type: "aggregate", Subject: "aegis.timer.aggregate", Data: flush.Data, MsgID: flush.MsgID, Seq: 101, StreamTime: flush.Due}); err != nil {
		t.Fatal(err)
	}
	waitAGG1(t, "the YouTrack count call", func() bool {
		for len(messages) != 0 {
			message := <-messages
			if message.Subject() == "aegis.cmd.youtrack.count_comments" {
				return true
			}
		}
		return false
	})

	render := aggregateTestCommand("render_coalesce", "panel-1", "render:1", map[string]any{}, map[string]any{
		"uid": "dashboard", "panel_id": 7, "from_ms": 1000, "to_ms": 2000, "vars": map[string]any{}, "size": "m", "theme": "light",
	}, at)
	if err := engine.Handle(ctx, aggregateTestDelivery(render, "render_coalesce:panel-1", at)); err != nil {
		t.Fatal(err)
	}
	var unknown *effectrt.Result
	waitAGG1(t, "the unknown_family reply", func() bool {
		for len(messages) != 0 {
			message := <-messages
			if message.Subject() == "aegis.cmd.grafana.render_panel" {
				t.Fatal("an unknown Grafana family emitted a render command")
			}
			if message.Subject() != "aegis.res.ticket" {
				continue
			}
			var result effectrt.Result
			if json.Unmarshal(message.Data(), &result) == nil && result.CmdID == "agg1-render:1" {
				unknown = &result
				return true
			}
		}
		return false
	})
	if unknown == nil || unknown.Status != "failed" || unknown.Error == nil || unknown.Error.Class != "precondition" || unknown.Error.Code != "unknown_family" {
		t.Fatalf("render reply = %#v", unknown)
	}
}
