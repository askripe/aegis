package effectrt

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func writeFixture(t *testing.T, root, relative, content string) {
	t.Helper()
	path := filepath.Join(root, relative)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestEFR01ProcessFileKind(t *testing.T) {
	t.Run("Process type name collides", func(t *testing.T) {
		root := t.TempDir()
		writeFixture(t, root, "processes/a.yaml", rootYAML("  start: '{\"state\":\"idle\"}'"))
		writeFixture(t, root, "processes/b.yaml", rootYAML("  start: '{\"state\":\"idle\"}'"))
		_, err := LoadDefinitions(root, LoadOptions{})
		if err == nil || !strings.Contains(err.Error(), "a.yaml") || !strings.Contains(err.Error(), "b.yaml") {
			t.Fatalf("collision error must name both files: %v", err)
		}
	})
	t.Run("Settings file is not a process definition", func(t *testing.T) {
		root := t.TempDir()
		text := rootYAML("  start: '{\"state\":\"idle\"}'")
		text = strings.Replace(text, "max_slots: 8", "settings: {file: enrichment.yaml, schema: enrichment.schema.json}\nmax_slots: 8", 1)
		writeFixture(t, root, "processes/enrich.yaml", text)
		writeFixture(t, root, "settings/enrichment.yaml", "window: 10\n")
		writeFixture(t, root, "settings/enrichment.schema.json", `{"type":"object","required":["window"],"properties":{"window":{"type":"integer"}},"additionalProperties":false}`)
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(loaded.Definitions) != 1 || loaded.Definitions["enrich"] == nil {
			t.Fatalf("settings scanned as a definition: %#v", loaded.Definitions)
		}
		def := loaded.Definitions["enrich"]
		if def.Settings.(map[string]any)["window"] != int64(10) {
			t.Fatalf("settings not loaded: %#v", def.Settings)
		}
		sum := sha256.Sum256([]byte(`{"window":10}`))
		if def.SettingsRevision != fmt.Sprintf("%x", sum) {
			t.Fatalf("settings revision %q, want %x", def.SettingsRevision, sum)
		}
	})
	t.Run("Unknown target does not stop the host", func(t *testing.T) {
		root := t.TempDir()
		writeFixture(t, root, "processes/a.yaml", strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "name: enrich", "name: a", 1))
		textB := strings.ReplaceAll(rootYAML("  start: '{\"state\":\"idle\"}'"), "name: enrich", "name: b")
		textB = strings.Replace(textB, "targets: [grafana.render_panel]", "targets: []", 1)
		writeFixture(t, root, "processes/b.yaml", textB)
		resolver := ResolverFunc(func(context.Context, string) (TargetResolution, error) {
			return TargetResolution{Status: "unknown"}, nil
		})
		loaded, err := LoadDefinitions(root, LoadOptions{Resolver: resolver})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(loaded.Disabled["a"], "target_unknown") {
			t.Fatalf("a is not blocked: %#v", loaded.Disabled)
		}
		if _, blocked := loaded.Disabled["b"]; blocked {
			t.Fatalf("valid b was blocked: %#v", loaded.Disabled)
		}
	})
	t.Run("Loaded file definitions execute through the loader path", func(t *testing.T) {
		root := t.TempDir()
		writeFixture(t, root, "processes/enrich.yaml", `kind: process
name: enrich
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
targets: []
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
states:
  idle:
    start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'
  done:
    terminal: true
`)
		set, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if _, disabled := set.Disabled["enrich"]; disabled {
			t.Fatalf("loaded definition was disabled: %s", set.Disabled["enrich"])
		}
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		engine, err := New(set.Definitions["enrich"], Dependencies{Proc: r.proc, Data: r.data,
			Catalog: r.catalog, Publisher: r.publisher, Scheduler: r.scheduler, Modules: set.Definitions,
			Clock: r.clock.Now, Group: GroupOptions{StepWait: time.Minute}})
		if err != nil {
			t.Fatal(err)
		}
		startEvent(t, engine, "OPS-12", "m1", nil)
		if currentRecord(t, r, "OPS-12").Status != "completed" {
			t.Fatalf("loaded definition's transition did not execute: %#v logs=%s", currentRecord(t, r, "OPS-12"), r.logger.String())
		}
	})
	t.Run("Closed fields names and CEL are validated", func(t *testing.T) {
		cases := map[string]string{
			"reserved proc":  strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "name: enrich", "name: proc", 1),
			"unknown field":  rootYAML("  start: '{\"state\":\"idle\"}'") + "\nunknown: true\n",
			"regexp refused": rootYAML("  start: 'event.data.ticket.matches(\"x\")'"),
			"bad name":       strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "name: enrich", "name: Enrich", 1),
		}
		for name, text := range cases {
			t.Run(name, func(t *testing.T) {
				if _, err := ParseDefinition([]byte(text), name+".yaml"); err == nil {
					t.Fatal("invalid definition was accepted")
				}
			})
		}
	})
	t.Run("Absent processes directory means no definitions", func(t *testing.T) {
		loaded, err := LoadDefinitions(t.TempDir(), LoadOptions{})
		if err != nil {
			t.Fatalf("absent processes directory was fatal: %v", err)
		}
		if len(loaded.Definitions) != 0 || len(loaded.Disabled) != 0 || len(loaded.Files) != 0 {
			t.Fatalf("absent directory produced definitions: %#v", loaded)
		}
	})
}

func TestEFR02ProcessEntryPoints(t *testing.T) {
	t.Run("Root process consumer", func(t *testing.T) {
		def, err := ParseDefinition([]byte(rootYAML("  start: '{\"state\":\"idle\"}'")), "enrich.yaml")
		if err != nil {
			t.Fatal(err)
		}
		cfg := ProcessConsumerConfig(def, 0)
		want := []string{"aegis.res.enrich", "aegis.sig.enrich", "aegis.ticket", "aegis.ticket.closed", "aegis.ticket.repeat", "aegis.timer.enrich", "aegis.wait.enrich"}
		if fmt.Sprint(cfg.FilterSubjects) != fmt.Sprint(want) {
			t.Fatalf("filters %v, want %v", cfg.FilterSubjects, want)
		}
		if cfg.Durable != "proc-enrich" {
			t.Fatalf("durable %q", cfg.Durable)
		}
	})
	t.Run("Old NATS server", func(t *testing.T) {
		if err := CheckNATSVersion("2.9.25"); err == nil || !strings.Contains(err.Error(), "2.9.25") {
			t.Fatalf("old version accepted: %v", err)
		}
		if err := CheckNATSVersion("2.10.0"); err != nil {
			t.Fatalf("minimum version rejected: %v", err)
		}
	})
	t.Run("Two hosts one consumer", func(t *testing.T) {
		server := testnats.Start(t)
		nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
		if err != nil {
			t.Fatal(err)
		}
		defer nc.Close()
		js, err := jetstream.New(nc)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "AEGIS", Subjects: []string{"aegis.>"}}); err != nil {
			t.Fatal(err)
		}
		oldYAML := strings.ReplaceAll(rootYAML("  start: '{\"state\":\"idle\"}'"), "enrich", "closure")
		oldDef, err := ParseDefinition([]byte(oldYAML), "closure-old.yaml")
		if err != nil {
			t.Fatal(err)
		}
		oldDef.Settings = map[string]any{"window": int64(10)}
		oldDef.SettingsRevision = "settings-old"
		newYAML := strings.Replace(oldYAML, "max_transitions: 1000", "max_transitions: 999", 1)
		newDef, err := ParseDefinition([]byte(newYAML), "closure-new.yaml")
		if err != nil {
			t.Fatal(err)
		}
		newDef.Settings = map[string]any{"window": int64(20)}
		newDef.SettingsRevision = "settings-new"
		if oldDef.Name != "closure" || newDef.Name != oldDef.Name {
			t.Fatalf("mixed rollout changed the process name: old=%q new=%q", oldDef.Name, newDef.Name)
		}
		if oldDef.DefinitionRev == newDef.DefinitionRev || oldDef.SettingsRevision == newDef.SettingsRevision {
			t.Fatalf("mixed rollout revisions did not change: old=%q/%q new=%q/%q", oldDef.DefinitionRev, oldDef.SettingsRevision, newDef.DefinitionRev, newDef.SettingsRevision)
		}
		first, err := EnsureProcessConsumer(context.Background(), js, "AEGIS", oldDef, 32, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		second, err := EnsureProcessConsumer(context.Background(), js, "AEGIS", newDef, 32, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if first.CachedInfo().Config.Durable != "proc-closure" || second.CachedInfo().Config.Durable != "proc-closure" {
			t.Fatalf("different consumers: %#v %#v", first.CachedInfo(), second.CachedInfo())
		}
		stream, err := js.Stream(context.Background(), "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		names := []string{}
		for name := range stream.ConsumerNames(context.Background()).Name() {
			names = append(names, name)
		}
		if len(names) != 1 || names[0] != "proc-closure" {
			t.Fatalf("consumer names %v", names)
		}
	})
	t.Run("Key expressions must return text", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":12}`), Seq: 9})
		if err == nil || !strings.Contains(err.Error(), "non-empty string") {
			t.Fatalf("non-string key accepted: %v", err)
		}
	})
}

func TestEFR03PureTransitionInput(t *testing.T) {
	t.Run("Redelivered event sees the same time", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"first":event.at,"start":start_at}}'
  signal: '{"state":"working","data":{"first":data.first,"start":data.start,"again":event.at}}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		r.clock.Advance(5 * time.Minute)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m2", Seq: 2, StreamTime: time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)}); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "OPS-12")
		if record.Data["first"] != record.Data["again"] || record.Data["first"] != "2026-11-22T10:00:00Z" {
			t.Fatalf("event time changed: %#v", record.Data)
		}
		if record.Data["start"] != record.Data["first"] {
			t.Fatalf("start_at changed: %#v", record.Data)
		}
	})
	t.Run("Transition reads settings", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"r1":settings_revision,"value":settings.value}}'
  signal: '{"state":"working","data":{"r1":data.r1,"value":data.value,"r2":settings_revision}}'`))
		r.def.Settings = map[string]any{"value": "immutable"}
		r.def.SettingsRevision = "revision-R"
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m2", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "OPS-12")
		if record.Data["r1"] != "revision-R" || record.Data["r2"] != "revision-R" || record.Data["value"] != "immutable" {
			t.Fatalf("settings changed: %#v", record.Data)
		}
	})
	t.Run("Deferred work retains trace and hook headers", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}],"timers":[{"name":"repeat","after":"1s"}]}'`))
		headers := map[string]string{"traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01", "tracestate": "vendor=value", "Aegis-Hook-At": "2026-11-22T10:00:00.000Z"}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m1", Seq: 1, Headers: headers}); err != nil {
			t.Fatal(err)
		}
		command := latestCommand(t, r)
		_ = command
		for _, publication := range r.publisher.bySubject("aegis.cmd.grafana.render_panel") {
			for key, want := range headers {
				if publication.Headers[key] != want {
					t.Fatalf("command header %s=%q, want %q", key, publication.Headers[key], want)
				}
			}
		}
		timers, _ := r.scheduler.snapshot()
		if len(timers) != 3 {
			t.Fatalf("expected lifetime, slot and domain timers: %#v", timers)
		}
		for _, timer := range timers {
			for key, want := range headers {
				if timer.Headers[key] != want {
					t.Fatalf("timer %s header %s=%q, want %q", timer.Name, key, timer.Headers[key], want)
				}
			}
		}
	})
	t.Run("Clock and module-only roots are absent", func(t *testing.T) {
		for _, expression := range []string{"now()", "random()", "params"} {
			_, err := ParseDefinition([]byte(rootYAML("  start: '"+expression+"'")), "bad.yaml")
			if err == nil {
				t.Fatalf("expression %q was accepted", expression)
			}
		}
	})
}

func TestEFR04TransitionOutput(t *testing.T) {
	t.Run("Call list is not a list", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"working\",\"calls\":{\"slot\":\"x\"}}'"))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		record := currentRecord(t, r, "OPS-12")
		if record.Status != "failed" || record.Class != "transition_error" || len(r.publisher.bySubject("aegis.cmd.grafana.render_panel")) != 0 {
			t.Fatalf("invalid calls committed side effects: %#v", record)
		}
	})
	t.Run("Transition explains a suppressed repeat", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{}}'
  signal: '{"state":"idle","note":"repeat_suppressed_interval"}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket.repeat", Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m2", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "OPS-12")
		if _, stored := record.Data["note"]; stored {
			t.Fatal("note was stored in data")
		}
		encoded, _ := json.Marshal(record)
		if strings.Contains(string(encoded), "repeat_suppressed_interval") {
			t.Fatal("note was stored in record")
		}
		assertLogContains(t, r, "process transition", "repeat_suppressed_interval")
	})
	t.Run("Declined start", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"decline\":\"not_firing\"}'"))
		startEvent(t, r.engine, "OPS-12", "m1", map[string]any{"status": "resolved"})
		location, _ := r.engine.locationFor("OPS-12", ProcessID("enrich", "OPS-12"))
		record, err := r.engine.loadAt(context.Background(), location)
		if err != nil || record != nil {
			t.Fatalf("declined record exists: %#v %v", record, err)
		}
		if len(r.publisher.snapshot()) != 0 {
			t.Fatal("declined start published")
		}
		assertLogContains(t, r, "event dropped", "declined:not_firing")
	})
	t.Run("Published event carries transition message id", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","publish":[{"subject":"aegis.link","data":{"n":1},"msg_id":"linking:42"}]}'
  signal: '{"state":"working"}'`))
		attempts := []string{}
		r.publisher.hook = func(p Publication) error {
			if p.Subject == "aegis.link" {
				attempts = append(attempts, p.MsgID)
				if len(attempts) == 1 {
					return fmt.Errorf("crash after commit")
				}
			}
			return nil
		}
		startEventNoFail(t, r.engine, "OPS-12", "m1")
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m2", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(attempts) != "[linking:42 linking:42]" {
			t.Fatalf("replay IDs %v", attempts)
		}
	})
	t.Run("Publish on reserved subject is refused", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"done","result":{},"publish":[{"subject":"aegis.cmd.youtrack.comment","data":{},"msg_id":"x:1"}]}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m2", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "OPS-12")
		if record.State != "working" || record.Class != "transition_error" || len(r.publisher.bySubject("aegis.cmd.youtrack.comment")) != 0 {
			t.Fatalf("forbidden publish changed intended state: %#v", record)
		}
	})
	t.Run("Side write outside allowed keys is refused", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","puts":[{"bucket_alias":"proc","key":"proc.link.H2","value":{},"mode":"put"}]}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if currentRecord(t, r, "OPS-12").Class != "transition_error" || len(r.data.entries)+len(r.proc.entries) != 1 {
			t.Fatal("invalid side write escaped the process record")
		}
	})
	t.Run("Ticket index gains a second link", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		if _, err := r.data.Create(context.Background(), "ticket.OPS-40", []byte(`{"link":"link.K","links":["link.K"]}`)); err != nil {
			t.Fatal(err)
		}
		put := Put{BucketAlias: "data", Key: "ticket.OPS-40", Mode: "add_link", Value: map[string]any{"link": "link.H"}}
		for i := 0; i < 2; i++ {
			if err := r.engine.applyPut(context.Background(), put); err != nil {
				t.Fatal(err)
			}
		}
		entry, _ := r.data.Get(context.Background(), "ticket.OPS-40")
		var value map[string]any
		_ = json.Unmarshal(entry.Value, &value)
		if value["link"] != "link.K" || fmt.Sprint(value["links"]) != "[link.K link.H]" {
			t.Fatalf("ticket index changed incorrectly: %#v", value)
		}
	})
	t.Run("v1 ticket index without links keeps its link", func(t *testing.T) {
		// YT-5/MIG-1: a v1 value {"link": X} reads as links = [X], so adding Y
		// through a committed transition never loses X.
		r := newRig(t, rootYAML(`  start: '{"state":"idle","puts":[{"bucket_alias":"data","key":"ticket.OPS-41","value":{"link":"link.H"},"mode":"add_link"}]}'
  signal: '{"state":"idle","puts":[{"bucket_alias":"data","key":"ticket.OPS-41","value":{"link":"link.H"},"mode":"add_link"}]}'`))
		if _, err := r.data.Create(context.Background(), "ticket.OPS-41", []byte(`{"link":"link.K"}`)); err != nil {
			t.Fatal(err)
		}
		startEvent(t, r.engine, "OPS-41", "m1", nil)
		entry, _ := r.data.Get(context.Background(), "ticket.OPS-41")
		var value map[string]any
		_ = json.Unmarshal(entry.Value, &value)
		if value["link"] != "link.K" || fmt.Sprint(value["links"]) != "[link.K link.H]" {
			t.Fatalf("v1 ticket index lost its link: %s", entry.Value)
		}
		// A replay of the same link is a no-op.
		if err := signalEvent(r.engine, "aegis.ticket", "OPS-41", "m2", 2); err != nil {
			t.Fatal(err)
		}
		again, _ := r.data.Get(context.Background(), "ticket.OPS-41")
		if again.Revision != entry.Revision || string(again.Value) != string(entry.Value) {
			t.Fatalf("replayed add_link changed the index: %s", again.Value)
		}
		// Adding the v1 link itself to a v1 value leaves it unchanged: it already reads as [link].
		if _, err := r.data.Create(context.Background(), "ticket.OPS-42", []byte(`{"link":"link.K"}`)); err != nil {
			t.Fatal(err)
		}
		if err := r.engine.applyPut(context.Background(), Put{BucketAlias: "data", Key: "ticket.OPS-42", Mode: "add_link", Value: map[string]any{"link": "link.K"}}); err != nil {
			t.Fatal(err)
		}
		same, _ := r.data.Get(context.Background(), "ticket.OPS-42")
		if string(same.Value) != `{"link":"link.K"}` {
			t.Fatalf("v1 value with its own link rewritten: %s", same.Value)
		}
	})
	t.Run("Compaction item replayed", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		_, _ = r.data.Create(context.Background(), "memberc.H.42", []byte(`{"first":true}`))
		_, _ = r.data.Create(context.Background(), "member.H.42.a.0", []byte(`{"a":1}`))
		_, _ = r.data.Create(context.Background(), "member.H.42.b.1", []byte(`{"b":2}`))
		item := PendingItem{Kind: "compact", Compact: &Compact{Link: "H", Episode: "42", Value: []byte(`{"replacement":true}`)}}
		for i := 0; i < 2; i++ {
			if err := r.engine.applyPending(context.Background(), item); err != nil {
				t.Fatal(err)
			}
		}
		compacted, _ := r.data.Get(context.Background(), "memberc.H.42")
		if string(compacted.Value) != `{"first":true}` {
			t.Fatalf("compaction overwrote first value: %s", compacted.Value)
		}
		remaining, _ := r.data.List(context.Background(), "member.H.42.")
		if len(remaining) != 0 {
			t.Fatalf("members remain: %#v", remaining)
		}
	})
	t.Run("Output and note boundaries", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		base := map[string]any{"state": "idle", "note": strings.Repeat("x", 200)}
		if _, err := parseTransitionOutput(r.def, base, Event{Kind: "signal"}, true); err != nil {
			t.Fatalf("200-character note rejected: %v", err)
		}
		base["note"] = base["note"].(string) + "x"
		if _, err := parseTransitionOutput(r.def, base, Event{Kind: "signal"}, true); err == nil {
			t.Fatal("201-character note accepted")
		}
		for _, subject := range []string{"aegis.cmd.x", "aegis.res.x", "aegis.wait.x", "aegis.timer.x", "aegis.dlq.x", "aegis.in.other"} {
			value := map[string]any{"state": "idle", "publish": []any{map[string]any{"subject": subject, "data": map[string]any{}, "msg_id": "x"}}}
			if _, err := parseTransitionOutput(r.def, value, Event{Kind: "signal"}, true); err == nil {
				t.Fatalf("reserved subject %s accepted", subject)
			}
		}
		compact := map[string]any{"state": "idle", "compact": []any{map[string]any{"link": "H", "episode": "42", "value": map[string]any{}}}}
		if _, err := parseTransitionOutput(r.def, compact, Event{Kind: "signal"}, true); err == nil {
			t.Fatal("non-link process was allowed to compact membership")
		}
	})
}

func startEventNoFail(t *testing.T, engine *Engine, key, msgID string) {
	t.Helper()
	_ = engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"` + key + `"}`), MsgID: msgID, Seq: 1})
}

func TestEFR05ProcessIdentity(t *testing.T) {
	t.Run("Duplicate start event", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"n":1}}'
  signal: '{"state":"working","data":{"n":2}}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		startEvent(t, r.engine, "OPS-12", "different-message", nil)
		entries, _ := r.proc.List(context.Background(), "proc.enrich.")
		n, _ := asInt(currentRecord(t, r, "OPS-12").Data["n"])
		if len(entries) != 1 || n != 2 {
			t.Fatalf("duplicate start created another process: %#v", entries)
		}
	})
	t.Run("Link record in data bucket", func(t *testing.T) {
		text := strings.Replace(rootYAML("  start: '{\"state\":\"idle\",\"data\":{\"ticket\":null,\"episode\":1}}'"), "name: enrich", "name: link", 1)
		text = strings.Replace(text, "max_slots: 8", "record: {bucket: data, key: 'link.{key}', mirror: [ticket, episode]}\nmax_slots: 8", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "abc123", "m1", nil)
		entry, err := r.data.Get(context.Background(), "link.abc123")
		if err != nil {
			t.Fatal(err)
		}
		var value map[string]any
		_ = json.Unmarshal(entry.Value, &value)
		if ticket, present := value["ticket"]; !present || ticket != nil || value["episode"] != float64(1) {
			t.Fatalf("explicit mirrors are wrong: %#v", value)
		}
		if entries, _ := r.proc.List(context.Background(), "proc.link."); len(entries) != 0 {
			t.Fatalf("default process record also written: %#v", entries)
		}
	})
	t.Run("Foreign member kept", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","data":{"v":1}}'
  signal: '{"state":"working","data":{"v":2}}'`), "name: enrich", "name: link", 1)
		text = strings.Replace(text, "max_slots: 8", "record: {bucket: data, key: 'link.{key}'}\nmax_slots: 8", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "H", "m1", nil)
		entry, _ := r.data.Get(context.Background(), "link.H")
		var raw map[string]any
		_ = json.Unmarshal(entry.Value, &raw)
		raw["legacy_note"] = "preserve me"
		_, _ = r.data.Update(context.Background(), "link.H", mustJSON(t, raw), entry.Revision)
		startEvent(t, r.engine, "H", "m2", nil)
		entry, _ = r.data.Get(context.Background(), "link.H")
		_ = json.Unmarshal(entry.Value, &raw)
		if raw["legacy_note"] != "preserve me" {
			t.Fatalf("foreign member lost: %#v", raw)
		}
	})
	t.Run("Location outside allowed prefixes", func(t *testing.T) {
		text := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "record: {bucket: data", "record: {bucket: data", 1)
		text = strings.Replace(text, "max_slots: 8", "record: {bucket: data, key: 'foo.{key}'}\nmax_slots: 8", 1)
		root := t.TempDir()
		writeFixture(t, root, "processes/enrich.yaml", text)
		_, err := LoadDefinitions(root, LoadOptions{})
		if err == nil || !strings.Contains(err.Error(), "foo.{key}") || !strings.Contains(err.Error(), "enrich") {
			t.Fatalf("bad location accepted: %v", err)
		}
	})
	t.Run("Duplicate prefixes and runtime mirrors are rejected", func(t *testing.T) {
		root := t.TempDir()
		first := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "name: enrich", "name: link", 1)
		first = strings.Replace(first, "max_slots: 8", "record: {bucket: data, key: 'link.{key}'}\nmax_slots: 8", 1)
		second := strings.Replace(first, "name: link", "name: other", 1)
		writeFixture(t, root, "processes/first.yaml", first)
		writeFixture(t, root, "processes/second.yaml", second)
		_, err := LoadDefinitions(root, LoadOptions{})
		if err == nil || !strings.Contains(err.Error(), "collides") ||
			!strings.Contains(err.Error(), "type link (") || !strings.Contains(err.Error(), "type other (") ||
			!strings.Contains(err.Error(), "first.yaml") || !strings.Contains(err.Error(), "second.yaml") {
			t.Fatalf("collision error must name both types and files: %v", err)
		}
		mirror := strings.Replace(first, "key: 'link.{key}'", "key: 'link.{key}', mirror: [state]", 1)
		if _, err := ParseDefinition([]byte(mirror), "mirror.yaml"); err == nil {
			t.Fatal("runtime-owned mirror member accepted")
		}
	})
	t.Run("Shipped link definition carries no idle timer", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join("..", "..", "procedures", "processes", "link.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		def, err := ParseDefinition(raw, "link.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if !def.Lifetime.Open || def.Lifetime.IdleTimeout != nil {
			t.Fatalf("shipped link lifetime %#v: an open link must carry idle_timeout none", def.Lifetime)
		}
	})
	t.Run("Composite E-8 placeholders and identity vectors", func(t *testing.T) {
		key, err := RecordKey(&RecordRef{Bucket: "data", Key: "tkr.{key.0}.{key.1}"}, "abc:42")
		if err != nil || key != "tkr.abc.42" {
			t.Fatalf("composite key %q %v", key, err)
		}
		for _, invalid := range []string{"abc", "abc:", ":42", "abc:42:extra"} {
			if _, err := RecordKey(&RecordRef{Bucket: "data", Key: "tkr.{key.0}.{key.1}"}, invalid); err == nil {
				t.Errorf("composite key %q was accepted with the wrong arity or an empty part", invalid)
			}
		}
		if _, err := RecordKey(&RecordRef{Bucket: "data", Key: "tkr.{key.0}"}, "abc:42"); err == nil {
			t.Fatal("single-part template accepted a composite key with an extra component")
		}
		wantPID := fmt.Sprintf("%x", sha256.Sum256([]byte("enrich\nOPS-12")))[:32]
		if got := ProcessID("enrich", "OPS-12"); got != wantPID {
			t.Fatalf("pid %s, want %s", got, wantPID)
		}
		if got := KeyedModuleID("aggregate", "yt_repeat:ITI-42"); got != fmt.Sprintf("%x", sha256.Sum256([]byte("aggregate\nyt_repeat:ITI-42")))[:32] {
			t.Fatalf("keyed pid %s", got)
		}
	})
}

func TestEFR19ProcessConsumerSettings(t *testing.T) {
	t.Run("Consumer-wide bound and creation", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		cfg := ProcessConsumerConfig(r.def, 32)
		if cfg.AckWait != 30*time.Second || cfg.MaxDeliver != 20 || cfg.MaxAckPending != 32 || cfg.AckPolicy != jetstream.AckExplicitPolicy || cfg.DeliverPolicy != jetstream.DeliverNewPolicy {
			t.Fatalf("consumer settings %#v", cfg)
		}
		// Four hosts with concurrency 16 do not multiply this durable setting.
		for host := 0; host < 4; host++ {
			other := ProcessConsumerConfig(r.def, 32)
			if other.MaxAckPending != 32 {
				t.Fatal("per-host concurrency changed consumer-wide bound")
			}
		}
	})
	t.Run("Start event exhausted", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		msg := &fakeJSMsg{subject: "aegis.ticket", data: []byte(`not-json`), metadata: &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: 44}, NumDelivered: 20}, headers: nats.Header{}}
		settleProcessMessage(context.Background(), r.engine, "proc-"+r.engine.def.Name, msg, nil)
		if msg.terms != 1 || msg.acks != 0 {
			t.Fatalf("exhausted delivery not terminated: ack=%d term=%d", msg.acks, msg.terms)
		}
		letters := r.publisher.bySubject("aegis.dlq.proc.enrich")
		if len(letters) != 1 || letters[0].MsgID != "dlq:seq:44" {
			t.Fatalf("dead letters %#v", letters)
		}
		var body map[string]any
		_ = json.Unmarshal(letters[0].Data, &body)
		if body["event"] != "not-json" || body["subject"] != "aegis.ticket" || body["reason"] != "exhausted" {
			t.Fatalf("dead letter body %#v", body)
		}
		// IF-12 record fields are asserted by TestIF12ProcessConsumerAbandonmentRecord.
		assertLogContains(t, r, "message abandoned", "")
	})
	t.Run("Dead letter publication failure does not terminate delivery", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		r.publisher.hook = func(p Publication) error {
			if p.Subject == "aegis.dlq.proc.enrich" {
				return errors.New("loopback publish failure")
			}
			return nil
		}
		msg := &fakeJSMsg{subject: "aegis.ticket", data: []byte(`not-json`), metadata: &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: 45}, NumDelivered: 20}, headers: nats.Header{}}
		settleProcessMessage(context.Background(), r.engine, "proc-"+r.engine.def.Name, msg, nil)
		if msg.terms != 0 || msg.naks != 1 || msg.acks != 0 {
			t.Fatalf("failed dead letter was settled incorrectly: ack=%d term=%d nak=%d", msg.acks, msg.terms, msg.naks)
		}
	})
}

func TestEFR20ProcessOutcomeRecords(t *testing.T) {
	t.Run("Stale result is logged", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"render","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		command := latestCommand(t, r)
		command.Caller.Gen--
		result := Result{V: 1, Kind: "result", CmdID: command.CmdID, Corr: command.Corr, Caller: command.Caller, Status: "ok", FinishedAt: formatTime(r.clock.Now())}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.res.enrich", Data: mustJSON(t, result), MsgID: "late", Seq: 3}); err != nil {
			t.Fatal(err)
		}
		assertLogContains(t, r, "result dropped", "stale_generation")
		if !strings.Contains(r.logger.String(), `"slot":"render"`) || !strings.Contains(r.logger.String(), `"gen":0`) {
			t.Fatalf("stale log lacks fields: %s", r.logger.String())
		}
	})
	t.Run("Result transition names slot, generation and command", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"render","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		command := latestCommand(t, r)
		if err := respondToCommand(t, r.engine, command, "ok", 3); err != nil {
			t.Fatal(err)
		}
		lines := logcheck.Find(r.logger.String(), "process transition")
		if len(lines) != 2 {
			t.Fatalf("transition records %d in %s", len(lines), r.logger.String())
		}
		// The start transition carries no result or command fields.
		if start := lines[0]; start.String("slot") != "" || start.String("cmd_id") != "" || start.String("gen") != "" {
			t.Fatalf("start transition record %v", start.Fields)
		}
		result := lines[1]
		if result.String("type") != "enrich" || result.String("pid") != ProcessID("enrich", "OPS-12") || result.String("state") != "working" ||
			result.String("slot") != "render" || result.String("gen") != fmt.Sprint(command.Caller.Gen) || result.String("cmd_id") != command.CmdID {
			t.Fatalf("result transition record %v, command %s gen %d", result.Fields, command.CmdID, command.Caller.Gen)
		}
	})
	t.Run("Waiting transition names slot, generation and command", func(t *testing.T) {
		text := rootYAML(`  start: '{"state":"working","calls":[{"slot":"render","target":"grafana.render_panel","args":{},"timeout":"10m"}]}'
  result: '{"state":"working"}'`)
		text = strings.Replace(text, "max_slots: 8", "on_waiting: '{\"state\":\"working\",\"note\":\"waiting_seen\"}'\nmax_slots: 8", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		command := latestCommand(t, r)
		payload := map[string]any{"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
			"target": command.Target, "op": command.Op, "caller": command.Caller, "seq": 1,
			"at": "2026-11-22T10:02:00.000Z", "reason": "local_limit"}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.wait.enrich", Data: mustJSON(t, payload),
			MsgID: "wait:" + command.CmdID + ":1", Seq: 11}); err != nil {
			t.Fatal(err)
		}
		lines := logcheck.Find(r.logger.String(), "process transition")
		if len(lines) != 2 {
			t.Fatalf("transition records %d in %s", len(lines), r.logger.String())
		}
		waiting := lines[1]
		if waiting.String("reason") != "waiting_seen" || waiting.String("slot") != "render" ||
			waiting.String("gen") != fmt.Sprint(command.Caller.Gen) || waiting.String("cmd_id") != command.CmdID {
			t.Fatalf("waiting transition record %v, command %s gen %d", waiting.Fields, command.CmdID, command.Caller.Gen)
		}
	})
	t.Run("Slot expiry transition names slot, generation and command", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"render","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		command := latestCommand(t, r)
		timers, _ := r.scheduler.snapshot()
		var deadline Timer
		for _, timer := range timers {
			if timer.Name == "slot:render" {
				deadline = timer
			}
		}
		if deadline.TimerID == "" {
			t.Fatal("slot deadline timer not armed")
		}
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, deadline)); err != nil {
			t.Fatal(err)
		}
		lines := logcheck.Find(r.logger.String(), "process transition")
		if len(lines) != 2 {
			t.Fatalf("transition records %d in %s", len(lines), r.logger.String())
		}
		expired := lines[1]
		if expired.String("slot") != "render" || expired.String("gen") != fmt.Sprint(deadline.Gen) ||
			deadline.Gen != command.Caller.Gen || expired.String("cmd_id") != command.CmdID {
			t.Fatalf("slot expiry transition record %v, timer gen %d, command %s gen %d", expired.Fields, deadline.Gen, command.CmdID, command.Caller.Gen)
		}
	})
	t.Run("Module start names its command", func(t *testing.T) {
		r := newRig(t, callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'`))
		command := moduleCommand(r.def, "C7", "", 1)
		if err := deliverCommand(r.engine, command, 1); err != nil {
			t.Fatal(err)
		}
		started := logcheck.Find(r.logger.String(), "process started")
		if len(started) != 1 || started[0].String("pid") != ModuleID("C7") || started[0].String("cmd_id") != "C7" {
			t.Fatalf("process started records %v", started)
		}
		transitions := logcheck.Find(r.logger.String(), "process transition")
		if len(transitions) != 1 || transitions[0].String("cmd_id") != "C7" {
			t.Fatalf("module transition records %v", transitions)
		}
		if _, hasSlot := transitions[0].Fields["slot"]; hasSlot {
			t.Fatalf("module command leaked caller slot: %v", transitions[0].Fields)
		}
		if _, hasGen := transitions[0].Fields["gen"]; hasGen {
			t.Fatalf("module command leaked caller generation: %v", transitions[0].Fields)
		}
	})
	t.Run("Transition note is logged and values stay secret", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"secret":"canary-token"},"note":"cap_reached"}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		assertLogContains(t, r, "process transition", "cap_reached")
		if strings.Contains(r.logger.String(), "canary-token") || strings.Contains(r.logger.String(), `"data"`) {
			t.Fatalf("secret/data leaked: %s", r.logger.String())
		}
	})
}

func TestEFR22ProcessSettingsInput(t *testing.T) {
	t.Run("Invalid settings on one host", func(t *testing.T) {
		makeRoot := func(valid bool) string {
			root := t.TempDir()
			text := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "max_slots: 8", "settings: {file: enrichment.yaml, schema: enrichment.schema.json}\nmax_slots: 8", 1)
			writeFixture(t, root, "processes/enrich.yaml", text)
			value := "window: 10\n"
			if !valid {
				value = "window: wrong\n"
			}
			writeFixture(t, root, "settings/enrichment.yaml", value)
			writeFixture(t, root, "settings/enrichment.schema.json", `{"type":"object","properties":{"window":{"type":"integer"}},"required":["window"]}`)
			return root
		}
		a, errA := LoadDefinitions(makeRoot(false), LoadOptions{})
		b, errB := LoadDefinitions(makeRoot(true), LoadOptions{})
		if errA != nil || errB != nil {
			t.Fatalf("settings failures were fatal: %v %v", errA, errB)
		}
		if _, disabled := a.Disabled["enrich"]; !disabled {
			t.Fatal("invalid host enabled enrich")
		}
		if _, disabled := b.Disabled["enrich"]; disabled {
			t.Fatal("valid host disabled enrich")
		}
	})
	t.Run("Settings rejection blocks dependent types", func(t *testing.T) {
		root := t.TempDir()
		child := callableYAML("child", "grafana.render_panel", "  start: '{\"state\":\"working\"}'")
		child = strings.Replace(child, "max_slots: 8", "settings: {file: child.yaml, schema: child.schema.json}\nmax_slots: 8", 1)
		writeFixture(t, root, "processes/child.yaml", child)
		parent := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "targets: [grafana.render_panel]", "targets: [child]", 1)
		parent = strings.Replace(parent, "name: enrich", "name: parent", 1)
		writeFixture(t, root, "processes/parent.yaml", parent)
		writeFixture(t, root, "settings/child.yaml", "value: wrong\n")
		writeFixture(t, root, "settings/child.schema.json", `{"type":"object","properties":{"value":{"type":"integer"}}}`)
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(loaded.Disabled["parent"], "target_disabled") {
			t.Fatalf("dependent type was not blocked: %#v", loaded.Disabled)
		}
	})
	t.Run("Settings changed without restart", func(t *testing.T) {
		root := t.TempDir()
		text := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "max_slots: 8", "settings: {file: enrichment.yaml, schema: enrichment.schema.json}\nmax_slots: 8", 1)
		writeFixture(t, root, "processes/enrich.yaml", text)
		writeFixture(t, root, "settings/enrichment.yaml", "window: 10\n")
		writeFixture(t, root, "settings/enrichment.schema.json", `{"type":"object","properties":{"window":{"type":"integer"}}}`)
		first, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		r1 := first.Definitions["enrich"].SettingsRevision
		writeFixture(t, root, "settings/enrichment.yaml", "window: 20\n")
		if first.Definitions["enrich"].SettingsRevision != r1 || first.Definitions["enrich"].Settings.(map[string]any)["window"] != int64(10) {
			t.Fatal("running definition reloaded settings")
		}
		second, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if second.Definitions["enrich"].SettingsRevision == r1 {
			t.Fatal("restart did not activate new settings revision")
		}
	})
	t.Run("Exact one MiB boundary", func(t *testing.T) {
		for _, over := range []bool{false, true} {
			root := t.TempDir()
			text := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "max_slots: 8", "settings: {file: enrichment.yaml, schema: enrichment.schema.json}\nmax_slots: 8", 1)
			writeFixture(t, root, "processes/enrich.yaml", text)
			prefix, suffix := "value: \"", "\"\n"
			size := maxSettingsBytes
			if over {
				size++
			}
			writeFixture(t, root, "settings/enrichment.yaml", prefix+strings.Repeat("a", size-len(prefix)-len(suffix))+suffix)
			writeFixture(t, root, "settings/enrichment.schema.json", `{"type":"object","properties":{"value":{"type":"string"}}}`)
			loaded, err := LoadDefinitions(root, LoadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			_, disabled := loaded.Disabled["enrich"]
			if disabled != over {
				t.Fatalf("over=%v disabled=%v", over, disabled)
			}
		}
	})
}

func TestEFR23ProcessRecordSizeCap(t *testing.T) {
	t.Run("Record too large", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"blob":event.data.chunk}}'
  signal: '{"state":"working","data":{"blob":data.blob+event.data.chunk},"calls":size(data.blob) > 500000 ? [{"slot":"render","target":"grafana.render_panel","args":{},"timeout":"1m"}] : []}'`))
		chunk := strings.Repeat("x", 200*1024)
		startEvent(t, r.engine, "OPS-12", "m1", map[string]any{"chunk": chunk})
		for i := 0; i < 3; i++ {
			if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: mustJSON(t, map[string]any{"ticket": "OPS-12", "chunk": chunk}), MsgID: fmt.Sprintf("m%d", i+2), Seq: uint64(i + 2)}); err != nil {
				t.Fatal(err)
			}
		}
		record := currentRecord(t, r, "OPS-12")
		if record.Status != "failed" || record.Class != "transition_error" {
			t.Fatalf("oversize record did not fail safely: status=%s class=%s", record.Status, record.Class)
		}
		if len(r.publisher.bySubject("aegis.cmd.grafana.render_panel")) != 0 {
			t.Fatalf("oversize transition published a command: %d", len(r.publisher.bySubject("aegis.cmd.grafana.render_panel")))
		}
		encoded, err := r.engine.encodeRecord(record)
		if err != nil || len(encoded) > MaxRecordBytes {
			t.Fatalf("failed record does not fit: %d %v", len(encoded), err)
		}
	})
	t.Run("Exact encoded cap", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		record := eRecordForSize(r, "OPS-12")
		record.Data["blob"] = ""
		encoded, _ := json.Marshal(record)
		record.Data["blob"] = strings.Repeat("x", MaxRecordBytes-len(encoded))
		encoded, err := r.engine.encodeRecord(record)
		if err != nil || len(encoded) != MaxRecordBytes {
			t.Fatalf("exact cap: len=%d err=%v", len(encoded), err)
		}
		record.Data["blob"] = record.Data["blob"].(string) + "x"
		if _, err := r.engine.encodeRecord(record); err == nil {
			t.Fatal("cap+1 was accepted")
		}
	})
	t.Run("Failure record fits when prior record is at exact cap", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"working","calls":{"slot":"invalid"}}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		record := currentRecord(t, r, "OPS-12")
		record.Data["blob"] = ""
		encoded, _ := json.Marshal(record)
		record.Data["blob"] = strings.Repeat("x", MaxRecordBytes-len(encoded))
		if err := r.engine.saveRecord(context.Background(), record); err != nil {
			t.Fatalf("save exact-cap running record: %v", err)
		}
		if err := signalEvent(r.engine, "aegis.ticket", "OPS-12", "m2", 2); err != nil {
			t.Fatalf("transition error at cap was not acknowledged: %v", err)
		}
		failed := currentRecord(t, r, "OPS-12")
		encoded, err := r.engine.encodeRecord(failed)
		if err != nil || len(encoded) > MaxRecordBytes || failed.Class != "transition_error" {
			t.Fatalf("failure record does not fit: len=%d err=%v class=%s", len(encoded), err, failed.Class)
		}
	})
}

func eRecordForSize(r *rig, key string) *Record {
	location, _ := r.engine.locationFor(key, ProcessID(r.def.Name, key))
	return r.engine.newRecord(Event{PID: ProcessID(r.def.Name, key), Key: key, At: r.clock.Now()}, location)
}

func TestEFR26DynamicCallByName(t *testing.T) {
	t.Run("Command module calls a module by name", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"lost","target":"lost_check","args":{},"timeout":"1m"}]}'`), "targets: [grafana.render_panel]", "dynamic_targets: [proc.*]\ndynamic_targets_ack: true\ntargets: []", 1)
		r := newRig(t, text)
		module, err := ParseDefinition([]byte(callableYAML("lost_check", "grafana.render_panel", `  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'`)), "lost.yaml")
		if err != nil {
			t.Fatal(err)
		}
		r.modules["lost_check"] = module
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		commands := r.publisher.bySubject("aegis.cmd.proc.lost_check")
		if len(commands) != 1 {
			t.Fatalf("dynamic command was not published: %#v", r.publisher.snapshot())
		}
	})
	t.Run("Name outside patterns", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"render","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`), "targets: [grafana.render_panel]", "dynamic_targets: [youtrack.*]\ntargets: []", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if currentRecord(t, r, "OPS-12").Class != "transition_error" || len(r.publisher.snapshot()) != 0 {
			t.Fatal("target outside dynamic patterns was published")
		}
	})
	t.Run("Pattern acknowledgement boundary", func(t *testing.T) {
		nine := "dynamic_targets: [a.*, b.*, c.*, d.*, e.*, f.*, g.*, h.*, i.*]\ntargets: []"
		text := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "targets: [grafana.render_panel]", nine, 1)
		if _, err := ParseDefinition([]byte(text), "nine.yaml"); err == nil {
			t.Fatal("nine patterns without acknowledgement accepted")
		}
		text = strings.Replace(text, "targets: []", "dynamic_targets_ack: true\ntargets: []", 1)
		if _, err := ParseDefinition([]byte(text), "nine.yaml"); err != nil {
			t.Fatalf("acknowledged patterns rejected: %v", err)
		}
	})
}

func callableYAML(name, target, transitions string) string {
	return `kind: process
name: ` + name + `
initial: idle
callable: true
targets: [` + target + `]
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
states:
  idle: {}
  working: {}
  done: {terminal: true}
transitions:
` + transitions
}

type fakeJSMsg struct {
	subject  string
	data     []byte
	metadata *jetstream.MsgMetadata
	headers  nats.Header
	acks     int
	terms    int
	naks     int
	delays   []time.Duration
}

func (m *fakeJSMsg) Metadata() (*jetstream.MsgMetadata, error) { return m.metadata, nil }
func (m *fakeJSMsg) Data() []byte                              { return m.data }
func (m *fakeJSMsg) Headers() nats.Header                      { return m.headers }
func (m *fakeJSMsg) Subject() string                           { return m.subject }
func (m *fakeJSMsg) Reply() string                             { return "" }
func (m *fakeJSMsg) Ack() error                                { m.acks++; return nil }
func (m *fakeJSMsg) DoubleAck(context.Context) error           { m.acks++; return nil }
func (m *fakeJSMsg) Nak() error                                { m.naks++; return nil }
func (m *fakeJSMsg) NakWithDelay(d time.Duration) error {
	m.naks++
	m.delays = append(m.delays, d)
	return nil
}
func (m *fakeJSMsg) InProgress() error           { return nil }
func (m *fakeJSMsg) Term() error                 { m.terms++; return nil }
func (m *fakeJSMsg) TermWithReason(string) error { m.terms++; return nil }
