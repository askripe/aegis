package grafanalib

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

type commandRefreshRig struct {
	engine *effectrt.Engine
	bus    *memoryBus
	now    time.Time
}

func newCommandRefreshRig(t *testing.T) *commandRefreshRig {
	t.Helper()
	root := t.TempDir()
	for _, dir := range []string{"processes", "settings"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	process, err := os.ReadFile(filepath.Join("..", "..", "procedures", "processes", "command.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "processes", "command.yaml"), process, 0o600); err != nil {
		t.Fatal(err)
	}
	settingsRaw, err := os.ReadFile(filepath.Join("..", "..", "procedures", "settings", "commands.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var settings map[string]any
	if err := json.Unmarshal(settingsRaw, &settings); err != nil {
		t.Fatal(err)
	}
	settings["self"].(map[string]any)["youtrack_login"] = "aegis-bot"
	for verb, raw := range settings["verbs"].(map[string]any) {
		allow := []any{"ivanov"}
		if verb == "help" || verb == "status" {
			allow = []any{"*"}
		}
		raw.(map[string]any)["allow"] = allow
	}
	settingsRaw, err = json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "settings", "commands.yaml"), settingsRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
		return effectrt.TargetResolution{Status: "available"}, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	def := loaded.Definitions["command"]
	if def == nil || loaded.Disabled["command"] != "" {
		t.Fatalf("command disabled: %#v", loaded.Disabled)
	}
	r := &commandRefreshRig{bus: &memoryBus{}, now: time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC)}
	proc, data, catalog := newMemoryStore(), newMemoryStore(), newMemoryStore()
	engine, err := effectrt.New(def, effectrt.Dependencies{
		Proc: proc, Data: data, Catalog: catalog, Publisher: r.bus,
		Scheduler: SchedulerFuncs{ArmFunc: func(context.Context, effectrt.Timer) error { return nil }, CancelFunc: func(context.Context, string) error { return nil }},
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available"}, nil
		}),
		Clock: func() time.Time { return r.now }, Group: effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	r.engine = engine
	return r
}

func (r *commandRefreshRig) deliver(t *testing.T, subject, id string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.engine.Handle(context.Background(), effectrt.Delivery{Type: "command", Subject: subject, Data: raw, MsgID: id, StreamTime: r.now}); err != nil {
		t.Fatalf("deliver %s: %v", subject, err)
	}
}

func (r *commandRefreshRig) answerStore(t *testing.T, call publishedCommand, value any) {
	t.Helper()
	cmd := call.Command
	result := effectrt.Result{V: 1, Kind: "result", CmdID: cmd.CmdID, EffectKey: cmd.EffectKey, Corr: cmd.Corr, Target: cmd.Target, Op: cmd.Op, Caller: cmd.Caller, Status: "ok", Output: map[string]any{"outcome": "found", "value": value, "revision": 7}, Attempts: 1, FinishedAt: r.now.Format(time.RFC3339Nano)}
	r.deliver(t, "aegis.res.command", "res:"+cmd.CmdID, result)
}

func takeStoreGet(t *testing.T, bus *memoryBus) publishedCommand {
	t.Helper()
	calls := bus.takeCommands(t)
	if len(calls) != 1 || calls[0].Command.Target+"."+calls[0].Command.Op != "store.get" {
		t.Fatalf("store calls = %#v", calls)
	}
	return calls[0]
}

func testCommandRefreshNoDirectLibraryCall(t *testing.T) {
	r := newCommandRefreshRig(t)
	r.deliver(t, "aegis.in.youtrack.comment", "in:ytc:8-125", map[string]any{
		"v": 1, "kind": "hook", "source": "youtrack", "type": "comment", "dedup_key": "ytc:8-125",
		"received_at": r.now.Format(time.RFC3339Nano), "ingress": "test-ingress", "principal": "youtrack-workflow",
		"body": map[string]any{"issue": "OPS-12", "comment_id": "8-125", "author_login": "ivanov", "text": "/aegis refresh\n> Aegis-Comment-ID: v2:command:8-124\n> end quote", "created_ms": r.now.UnixMilli()},
	})
	index := takeStoreGet(t, r.bus)
	r.answerStore(t, index, map[string]any{"link": "link.H", "links": []string{"link.H"}})
	link := takeStoreGet(t, r.bus)
	r.answerStore(t, link, map[string]any{"state": "open", "ticket": "OPS-12", "episode": "4868"})
	enrich := takeStoreGet(t, r.bus)
	r.answerStore(t, enrich, map[string]any{"status": "running", "state": "open"})
	refresh := 0
	for _, p := range r.bus.allPublications() {
		if p.Subject == "aegis.cmd.proc.context_alert" {
			t.Fatal("command issued a direct context_alert call")
		}
		if p.Subject != "aegis.enrich.refresh" {
			continue
		}
		refresh++
		var data map[string]any
		if err := json.Unmarshal(p.Data, &data); err != nil {
			t.Fatal(err)
		}
		if data["ticket"] != "OPS-12" || data["by"] != "ivanov" {
			t.Fatalf("refresh data = %#v", data)
		}
	}
	if refresh != 1 {
		t.Fatalf("refresh publications = %d, want one; subjects = %s", refresh, publicationSubjects(r.bus.allPublications()))
	}
}

func publicationSubjects(pubs []effectrt.Publication) string {
	parts := []string{}
	for _, p := range pubs {
		parts = append(parts, p.Subject)
	}
	return strings.Join(parts, ",")
}
