package grafanalib

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

type aggregateEffects struct {
	commands []effectrt.Command
	results  []effectrt.Result
}

type localAggregateRig struct {
	def       *effectrt.Definition
	engine    *effectrt.Engine
	store     *memoryStore
	bus       *memoryBus
	now       time.Time
	timers    map[string]effectrt.Timer
	cancelled map[string]bool
	sinks     []effectrt.Command
}

func newLocalAggregateRig(t *testing.T) *localAggregateRig {
	t.Helper()
	root := t.TempDir()
	for _, dir := range []string{"processes", "settings"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"aggregate.yaml"} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "procedures", "processes", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "processes", name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		raw, err = os.ReadFile(filepath.Join("..", "..", "procedures", "settings", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "settings", name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	def := loaded.Definitions["aggregate"]
	if def == nil || loaded.Disabled["aggregate"] != "" {
		t.Fatalf("aggregate disabled: %#v", loaded.Disabled)
	}
	r := &localAggregateRig{def: def, store: newMemoryStore(), bus: &memoryBus{}, now: runtimeTestTime, timers: map[string]effectrt.Timer{}, cancelled: map[string]bool{}}
	engine, err := effectrt.New(def, effectrt.Dependencies{
		Proc: r.store, Publisher: r.bus,
		Scheduler: SchedulerFuncs{
			ArmFunc:    func(_ context.Context, timer effectrt.Timer) error { r.timers[timer.TimerID] = timer; return nil },
			CancelFunc: func(_ context.Context, id string) error { r.cancelled[id] = true; return nil },
		},
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available", Queue: true}, nil
		}),
		Modules: effectrt.Catalog{"aggregate": def}, Clock: func() time.Time { return r.now },
	})
	if err != nil {
		t.Fatal(err)
	}
	r.engine = engine
	return r
}

func (r *localAggregateRig) add(t *testing.T, cmd effectrt.Command) aggregateEffects {
	t.Helper()
	r.bus.reset()
	pid := effectrt.KeyedModuleID("aggregate", cmd.Key)
	entry, err := r.store.Get(context.Background(), "proc.aggregate."+pid)
	if err == nil {
		var record effectrt.Record
		if json.Unmarshal(entry.Value, &record) == nil && record.Status == "running" {
			var data map[string]any
			raw, _ := json.Marshal(cmd)
			if err := json.Unmarshal(raw, &data); err != nil {
				t.Fatal(err)
			}
			data["_record_revision"] = 48213
			if err := r.engine.Apply(context.Background(), effectrt.Event{Kind: "call", ID: "cmd:" + cmd.CmdID, Subject: "aegis.cmd.proc.aggregate", At: r.now, Data: data, Key: cmd.Key, PID: pid, Command: &cmd}); err != nil {
				t.Fatalf("add existing aggregate item: %v", err)
			}
			return r.effects(t)
		}
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	var data map[string]any
	if err := json.Unmarshal(raw, &data); err != nil {
		t.Fatal(err)
	}
	data["_record_revision"] = 48213
	raw, err = json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.engine.Handle(context.Background(), effectrt.Delivery{Subject: "aegis.cmd.proc.aggregate", Data: raw, MsgID: "cmd:" + cmd.CmdID, StreamTime: r.now}); err != nil {
		t.Fatalf("start aggregate item: %v", err)
	}
	return r.effects(t)
}

func (r *localAggregateRig) effects(t *testing.T) aggregateEffects {
	t.Helper()
	out := aggregateEffects{}
	for _, p := range r.bus.allPublications() {
		switch {
		case strings.HasPrefix(p.Subject, "aegis.cmd."):
			var cmd effectrt.Command
			if err := json.Unmarshal(p.Data, &cmd); err != nil {
				t.Fatal(err)
			}
			out.commands = append(out.commands, cmd)
			r.sinks = append(r.sinks, cmd)
		case strings.HasPrefix(p.Subject, "aegis.res."):
			var result effectrt.Result
			if err := json.Unmarshal(p.Data, &result); err != nil {
				t.Fatal(err)
			}
			out.results = append(out.results, result)
		}
	}
	return out
}

func (r *localAggregateRig) fire(t *testing.T, name string) aggregateEffects {
	t.Helper()
	candidates := []effectrt.Timer{}
	for id, timer := range r.timers {
		if timer.Name == name && !r.cancelled[id] {
			candidates = append(candidates, timer)
		}
	}
	if len(candidates) == 0 {
		t.Fatalf("no armed %s timer: %#v", name, r.timers)
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].Due.Before(candidates[j].Due) })
	timer := candidates[0]
	r.cancelled[timer.TimerID] = true
	r.now = timer.Due
	r.bus.reset()
	if err := r.engine.Handle(context.Background(), effectrt.Delivery{Subject: "aegis.timer.aggregate", Data: timer.Data, MsgID: timer.MsgID, StreamTime: timer.Due}); err != nil {
		t.Fatalf("fire aggregate timer: %v", err)
	}
	return r.effects(t)
}

func (r *localAggregateRig) answer(t *testing.T, command effectrt.Command, output map[string]any) aggregateEffects {
	t.Helper()
	result := effectrt.Result{V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey, Corr: command.Corr, Target: command.Target, Op: command.Op, Caller: command.Caller, Status: "ok", Output: output, Attempts: 1, FinishedAt: r.now.Format(time.RFC3339Nano)}
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	r.bus.reset()
	if err := r.engine.Handle(context.Background(), effectrt.Delivery{Subject: "aegis.res.aggregate", Data: raw, MsgID: "res:" + command.CmdID, StreamTime: r.now}); err != nil {
		t.Fatalf("answer aggregate sink: %v", err)
	}
	return r.effects(t)
}

func oneSink(t *testing.T, effects aggregateEffects, target string) effectrt.Command {
	t.Helper()
	matches := []effectrt.Command{}
	for _, cmd := range effects.commands {
		if cmd.Target+"."+cmd.Op == target {
			matches = append(matches, cmd)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("got %d %s sinks, want one: %#v", len(matches), target, effects.commands)
	}
	return matches[0]
}

func testGRL9RealAggregateCoalescing(t *testing.T) {
	r1, r2 := newModuleRig(t, "panel_render_attach"), newModuleRig(t, "panel_render_attach")
	a1, a2 := renderArgs(), renderArgs()
	a2["params"].(map[string]any)["ticket"] = "OPS-13"
	a2["params"].(map[string]any)["attachment"] = "aegis-fedcba0987654321-p-flow.png"
	a2["plan_key"] = "other:full"
	r1.start(t, a1)
	r2.start(t, a2)
	c1 := requireOneCommand(t, r1, "aggregate", "render")
	c2 := requireOneCommand(t, r2, "aggregate", "render")
	aggregate := newLocalAggregateRig(t)
	aggregate.add(t, c1.Command)
	aggregate.add(t, c2.Command)
	effects := aggregate.fire(t, "flush")
	sink := oneSink(t, effects, "grafana.render_panel")
	blob := map[string]any{"bucket": "aegis_blobs", "key": "render/shared.png", "content_type": "image/png", "sha256": "abc"}
	effects = aggregate.answer(t, sink, map[string]any{"outcome": "ok", "blob": blob})
	if len(effects.results) != 2 {
		t.Fatalf("two contributors received %d answers: %#v", len(effects.results), effects.results)
	}
	for _, result := range effects.results {
		switch result.CmdID {
		case c1.Command.CmdID:
			r1.deliverResult(t, result)
		case c2.Command.CmdID:
			r2.deliverResult(t, result)
		default:
			t.Fatalf("unknown contributor result: %#v", result)
		}
	}
	a1Attach := requireOneCommand(t, r1, "youtrack.attach", "attach")
	a2Attach := requireOneCommand(t, r2, "youtrack.attach", "attach")
	if a1Attach.Command.Args["issue"] != "OPS-12" || a2Attach.Command.Args["issue"] != "OPS-13" {
		t.Fatalf("attachments went to wrong tickets: %#v / %#v", a1Attach.Command.Args, a2Attach.Command.Args)
	}
	if !jsonEqual(a1Attach.Command.Args["blob"], blob) || !jsonEqual(a2Attach.Command.Args["blob"], blob) {
		t.Fatal("contributors did not receive the shared blob")
	}
	physical := 0
	for _, cmd := range aggregate.sinks {
		if cmd.Target+"."+cmd.Op == "grafana.render_panel" {
			physical++
		}
	}
	if physical != 1 {
		t.Fatalf("physical renders = %d, want one", physical)
	}
}

func testGRL14RealSliceAggregation(t *testing.T) {
	r1, r2 := newModuleRig(t, "ticket_comment_once"), newModuleRig(t, "ticket_comment_once")
	a1, a2 := commentArgs(), commentArgs()
	a1["params"].(map[string]any)["text"] = "summary\n[runbook](https://yt.example/articles/example-latency)\n![panel](attachment:aegis-0123456789abcdef-p-flow.png)"
	a2["params"].(map[string]any)["text"] = "second slice"
	a2["params"].(map[string]any)["marker"] = "Aegis-Enrichment-ID: v1:0123456789abcdef:slice-1"
	r1.start(t, a1)
	r2.start(t, a2)
	c1 := requireOneCommand(t, r1, "aggregate", "comment")
	c2 := requireOneCommand(t, r2, "aggregate", "comment")
	aggregate := newLocalAggregateRig(t)
	aggregate.add(t, c1.Command)
	aggregate.add(t, c2.Command)
	effects := aggregate.fire(t, "flush")
	sink := oneSink(t, effects, "youtrack.comment")
	text, _ := sink.Args["text"].(string)
	if !strings.Contains(text, "summary") || !strings.Contains(text, "second slice") {
		t.Fatalf("merged comment lacks both slices: %q", text)
	}
	if !strings.Contains(text, "[runbook](https://yt.example/articles/example-latency)") ||
		!strings.Contains(text, "![panel](attachment:aegis-0123456789abcdef-p-flow.png)") ||
		strings.Contains(text, "\\[runbook\\]") || strings.Contains(text, "\\!\\[panel\\]") {
		t.Fatalf("merged comment did not retain prepared Markdown: %q", text)
	}
	marker, _ := sink.Args["marker"].(string)
	if !strings.HasPrefix(marker, "v2:agg:yt_slices.") || strings.Contains(text, "Aegis-Enrichment-ID:") {
		t.Fatalf("batch marker/text = %q / %q", marker, text)
	}
	effects = aggregate.answer(t, sink, map[string]any{"outcome": "ok", "comment_id": "4-2", "reused": false})
	if len(effects.results) != 2 {
		t.Fatalf("slice replies = %#v", effects.results)
	}
	for _, result := range effects.results {
		if result.Status != "ok" || result.Output["external_id"] != "4-2" {
			t.Fatalf("slice answer = %#v", result)
		}
		switch result.CmdID {
		case c1.Command.CmdID:
			r1.deliverResult(t, result)
		case c2.Command.CmdID:
			r2.deliverResult(t, result)
		}
	}
	if item := terminalItem(t, r1, 0); item["outcome"] != "complete" {
		t.Fatalf("first slice = %#v", item)
	}
	if item := terminalItem(t, r2, 0); item["outcome"] != "complete" {
		t.Fatalf("second slice = %#v", item)
	}

	// A re-armed contributor uses a new command ID but the same item_key. The
	// aggregate must return batch 2's answer without another external comment.
	r3 := newModuleRig(t, "ticket_comment_once")
	r3.seq = 1
	r3.start(t, a1)
	c3 := requireOneCommand(t, r3, "aggregate", "comment")
	if c3.Command.CmdID == c1.Command.CmdID || c3.Command.Args["item_key"] != c1.Command.Args["item_key"] {
		t.Fatalf("redelivery identities = %#v / %#v", c3.Command, c1.Command)
	}
	effects = aggregate.add(t, c3.Command)
	if len(effects.commands) != 0 || len(effects.results) != 1 || effects.results[0].Output["external_id"] != "4-2" {
		t.Fatalf("redelivered item effects = %#v", effects)
	}
	r3.deliverResult(t, effects.results[0])
	if item := terminalItem(t, r3, 0); item["outcome"] != "complete" {
		t.Fatalf("redelivered slice = %#v", item)
	}
	comments := 0
	for _, cmd := range aggregate.sinks {
		if cmd.Target+"."+cmd.Op == "youtrack.comment" {
			comments++
		}
	}
	if comments != 1 {
		t.Fatalf("external comments = %d, want one", comments)
	}
}

func jsonEqual(a, b any) bool {
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return string(ja) == string(jb)
}
