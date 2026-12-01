package effectrt

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
)

// This file pins two requirements on the engine path the binary runs:
//
//   - EFR-3 (F-202): settings are immutable on the real load path. The
//     definitions load through LoadDefinitions, the settings file then changes
//     on disk, and a later event still evaluates against the loaded revision.
//
//   - PRC-25 (F-243): a transition evaluation that runs past the CEL cost limit
//     ends in exactly one failed transition_error record (and therefore exactly
//     one acknowledgement), and an event payload larger than 256 KiB is dropped
//     reason too_large without a transition.

func TestWFEFR3LoadedSettingsStayImmutableWhileRunning(t *testing.T) {
	dir := t.TempDir()
	text := strings.Replace(rootYAML(`  start: '{"state":"working","data":{"window":settings.window,"rev":settings_revision}}'
  signal: '{"state":"working","data":{"window":settings.window,"rev":settings_revision}}'`), "max_slots: 8", "settings: {file: enrichment.yaml, schema: enrichment.schema.json}\nmax_slots: 8", 1)
	writeFixture(t, dir, "processes/enrich.yaml", text)
	writeFixture(t, dir, "settings/enrichment.yaml", "window: 10\n")
	writeFixture(t, dir, "settings/enrichment.schema.json", `{"type":"object","properties":{"window":{"type":"integer"}},"required":["window"],"additionalProperties":false}`)
	loaded, err := LoadDefinitions(dir, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	definition := loaded.Definitions["enrich"]
	if definition == nil || definition.SettingsRevision == "" {
		t.Fatalf("loaded definition: %#v", definition)
	}
	revision := definition.SettingsRevision
	logger := &syncBuffer{}
	engine, err := New(definition, Dependencies{Proc: newMemStore(), Data: newMemStore(), Catalog: newMemStore(),
		Publisher: &publicationLog{}, Scheduler: newSchedulerLog(), Modules: Catalog{"enrich": definition},
		Clock: newFakeClock().Now, Logger: slog.New(slog.NewJSONHandler(logger, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	if err != nil {
		t.Fatal(err)
	}
	startEvent(t, engine, "OPS-12", "m1", nil)
	started := loadedRecord(t, engine, "OPS-12")
	if number(started.Data["window"]) != 10 || started.Data["rev"] != revision {
		t.Fatalf("loaded settings did not reach the transition: %#v", started.Data)
	}
	// The file on disk changes underneath the running host; no reload happens.
	writeFixture(t, dir, "settings/enrichment.yaml", "window: 20\n")
	if err := signalEvent(engine, "aegis.ticket", "OPS-12", "m2", 2); err != nil {
		t.Fatal(err)
	}
	later := loadedRecord(t, engine, "OPS-12")
	if number(later.Data["window"]) != 10 || later.Data["rev"] != revision {
		t.Fatalf("a later event saw reloaded settings: %#v", later.Data)
	}
}

func TestWFPRC25EngineEvaluationLimits(t *testing.T) {
	t.Run("Cost_limit_runaway_fails_once_and_is_acknowledged", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"x":settings.map(x, settings.map(y, [x, y]))}}'`))
		settings := make([]any, 2000)
		for i := range settings {
			settings[i] = "secret-canary"
		}
		r.def.Settings = settings
		r.def.SettingsRevision = "cost-rev-1"
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket",
			Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m1", Seq: 1}); err != nil {
			t.Fatalf("the cost-limit failure must settle the delivery: %v", err)
		}
		record := currentRecord(t, r, "OPS-12")
		if record.Status != "failed" || record.Class != "transition_error" {
			t.Fatalf("runaway evaluation did not fail the process: %#v", record)
		}
		if envelope, _ := record.Result["error"].(map[string]any); envelope["class"] != "transition_error" || envelope["message"] != "transition_error" {
			t.Fatalf("error envelope = %v", envelope)
		}
		if failures := strings.Count(r.logger.String(), `"msg":"process failed"`); failures != 1 {
			t.Fatalf("process failed logged %d times, want exactly one", failures)
		}
		if strings.Contains(r.logger.String(), "secret-canary") || strings.Contains(recordJSON(t, r), "secret-canary") {
			t.Fatal("the cost-limit failure leaked a settings value")
		}
		revision := record.Revision()
		// The redelivered event is acknowledged as a terminal drop; no second
		// failure record is committed.
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket",
			Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m1", Seq: 1, NumDelivered: 2}); err != nil {
			t.Fatalf("the terminal drop must settle the delivery: %v", err)
		}
		after := currentRecord(t, r, "OPS-12")
		if after.Revision() != revision || after.Transitions != record.Transitions {
			t.Fatalf("redelivery changed the failed record: %d -> %d", revision, after.Revision())
		}
		assertLogContains(t, r, "event dropped", "terminal_process")
	})

	t.Run("Event_above_256KiB_is_dropped_too_large_without_a_transition", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'`))
		payload := bytes.Repeat([]byte("a"), MaxEventBytes+1)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket",
			Data: payload, MsgID: "m-big", Seq: 1}); err != nil {
			t.Fatalf("an oversized event must be acknowledged: %v", err)
		}
		assertLogContains(t, r, "event dropped", "too_large")
		entries, err := r.proc.List(context.Background(), "proc.")
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("oversized event created records: %d", len(entries))
		}
	})
}

func loadedRecord(t *testing.T, engine *Engine, key string) *Record {
	t.Helper()
	location, err := engine.locationFor(key, ProcessID(engine.Definition().Name, key))
	if err != nil {
		t.Fatal(err)
	}
	record, err := engine.loadAt(context.Background(), location)
	if err != nil {
		t.Fatal(err)
	}
	if record == nil {
		t.Fatalf("record %s is absent", location.key)
	}
	return record
}

func recordJSON(t *testing.T, r *rig) string {
	t.Helper()
	entries, err := r.proc.List(context.Background(), "proc.")
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	for _, entry := range entries {
		out.Write(entry.Value)
	}
	return out.String()
}
