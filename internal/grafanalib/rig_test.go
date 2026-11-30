package grafanalib

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"gopkg.in/yaml.v3"
)

var runtimeTestTime = time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)

type memoryEntry struct {
	value    []byte
	revision uint64
}

type memoryStore struct {
	mu      sync.Mutex
	entries map[string]memoryEntry
	next    uint64
}

func newMemoryStore() *memoryStore { return &memoryStore{entries: map[string]memoryEntry{}, next: 1} }

func (s *memoryStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	revision := s.next
	s.next++
	s.entries[key] = memoryEntry{value: append([]byte(nil), value...), revision: revision}
	return revision, nil
}

func (s *memoryStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: append([]byte(nil), entry.value...), Revision: entry.revision, Created: runtimeTestTime}, nil
}

func (s *memoryStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	revision := s.next
	s.next++
	s.entries[key] = memoryEntry{value: append([]byte(nil), value...), revision: revision}
	return revision, nil
}

func (s *memoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return 0, store.ErrNotFound
	}
	if entry.revision != revision {
		return 0, store.ErrRevision
	}
	next := s.next
	s.next++
	s.entries[key] = memoryEntry{value: append([]byte(nil), value...), revision: next}
	return next, nil
}

func (s *memoryStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.ErrNotFound
	}
	if entry.revision != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	return nil
}

type memoryBus struct {
	mu       sync.Mutex
	pub      []effectrt.Publication
	consumed int
}

func (b *memoryBus) Publish(_ context.Context, p effectrt.Publication) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	p.Data = append([]byte(nil), p.Data...)
	b.pub = append(b.pub, p)
	return nil
}

func (b *memoryBus) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pub = nil
	b.consumed = 0
}

type publishedCommand struct {
	Subject string
	MsgID   string
	Command effectrt.Command
}

func (b *memoryBus) takeCommands(t *testing.T) []publishedCommand {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	out := []publishedCommand{}
	for _, p := range b.pub[b.consumed:] {
		if !strings.HasPrefix(p.Subject, "aegis.cmd.") {
			continue
		}
		var cmd effectrt.Command
		if err := json.Unmarshal(p.Data, &cmd); err != nil {
			t.Fatalf("decode published command on %s: %v\n%s", p.Subject, err, p.Data)
		}
		out = append(out, publishedCommand{Subject: p.Subject, MsgID: p.MsgID, Command: cmd})
	}
	b.consumed = len(b.pub)
	return out
}

func (b *memoryBus) allPublications() []effectrt.Publication {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]effectrt.Publication(nil), b.pub...)
}

type moduleRig struct {
	name    string
	def     *effectrt.Definition
	engine  *effectrt.Engine
	store   *memoryStore
	bus     *memoryBus
	cmdID   string
	pid     string
	seq     int
	clock   time.Time
	eventAt time.Time
	timers  []effectrt.Timer
	logs    *bytes.Buffer
}

func parseLibraryDefinition(t *testing.T, name string) *effectrt.Definition {
	t.Helper()
	path := filepath.Join("..", "..", "procedures", "processes", name+".yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// layer/calls are CI metadata required by GRL-1. The currently shared
	// runtime loader does not expose them; remove only those two metadata keys
	// after celcheck has validated them, leaving every executable field intact.
	var top map[string]any
	if err := yaml.Unmarshal(raw, &top); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	delete(top, "layer")
	delete(top, "calls")
	executable, err := yaml.Marshal(top)
	if err != nil {
		t.Fatal(err)
	}
	def, err := effectrt.ParseDefinition(executable, path)
	if err != nil {
		t.Fatalf("load executable definition %s: %v", name, err)
	}
	return def
}

func newModuleRig(t *testing.T, name string) *moduleRig {
	t.Helper()
	return newModuleRigAt(t, name, runtimeTestTime, runtimeTestTime)
}

func newModuleRigAt(t *testing.T, name string, clock, eventAt time.Time) *moduleRig {
	t.Helper()
	def := parseLibraryDefinition(t, name)
	catalog := effectrt.Catalog{}
	for target := range AllowedCalls[name] {
		if strings.Contains(target, ".") {
			continue
		}
		module := &effectrt.Definition{Name: target, Callable: true}
		if target == "aggregate" {
			module.Keyed = true
			module.Depth = "transparent"
		}
		catalog[target] = module
	}
	memory := newMemoryStore()
	bus := &memoryBus{}
	r := &moduleRig{name: name, def: def, store: memory, bus: bus, clock: clock, eventAt: eventAt, logs: &bytes.Buffer{}}
	scheduler := SchedulerFuncs{
		ArmFunc: func(_ context.Context, timer effectrt.Timer) error {
			r.timers = append(r.timers, timer)
			return nil
		},
		CancelFunc: func(context.Context, string) error { return nil },
	}
	resolver := ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
		return effectrt.TargetResolution{Status: "available", Queue: true}, nil
	})
	engine, err := effectrt.New(def, effectrt.Dependencies{
		Proc: memory, Publisher: bus, Scheduler: scheduler, Resolver: resolver,
		Modules: catalog, Clock: func() time.Time { return r.clock },
		Logger: slog.New(slog.NewJSONHandler(r.logs, nil)),
	})
	if err != nil {
		t.Fatalf("new %s engine: %v", name, err)
	}
	r.engine = engine
	return r
}

func (r *moduleRig) start(t *testing.T, args map[string]any) {
	t.Helper()
	r.startAtDepth(t, args, 1)
}

func (r *moduleRig) startAtDepth(t *testing.T, args map[string]any, depth int) {
	t.Helper()
	r.startAtDepthAndDeadline(t, args, depth, r.eventAt.Add(15*time.Minute))
}

func (r *moduleRig) startWithDeadline(t *testing.T, args map[string]any, deadline time.Time) {
	t.Helper()
	r.startAtDepthAndDeadline(t, args, 1, deadline)
}

func (r *moduleRig) startAtDepthAndDeadline(t *testing.T, args map[string]any, depth int, deadline time.Time) {
	t.Helper()
	r.seq++
	r.cmdID = fmt.Sprintf("test-%s-%d", r.name, r.seq)
	r.pid = effectrt.ModuleID(r.cmdID)
	cmd := effectrt.Command{
		V: 1, Kind: "command", CmdID: r.cmdID, EffectKey: "effect-" + r.cmdID,
		Corr: "corr-" + r.cmdID, Target: "proc", Op: r.name,
		Caller:  effectrt.Caller{Type: "caller", PID: "caller-pid", Slot: "item", Gen: 1, Depth: depth},
		ReplyTo: "aegis.res.caller", Args: args,
		IssuedAt: r.eventAt.Format(time.RFC3339Nano), NotAfter: deadline.Format(time.RFC3339Nano),
		Retry: effectrt.RetryPolicy{MaxAttempts: 1, Backoff: time.Second, BackoffMax: time.Second},
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.engine.Handle(context.Background(), effectrt.Delivery{Subject: "aegis.cmd.proc." + r.name, Data: raw, MsgID: "cmd:" + r.cmdID, StreamTime: r.eventAt}); err != nil {
		t.Fatalf("start %s: %v", r.name, err)
	}
}

func (r *moduleRig) record(t *testing.T) effectrt.Record {
	t.Helper()
	entry, err := r.store.Get(context.Background(), "proc."+r.name+"."+r.pid)
	if err != nil {
		t.Fatalf("load %s record: %v", r.name, err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	return record
}

func (r *moduleRig) reply(t *testing.T, call publishedCommand, status string, output map[string]any, failure *effectrt.Error) {
	t.Helper()
	cmd := call.Command
	result := effectrt.Result{
		V: 1, Kind: "result", CmdID: cmd.CmdID, EffectKey: cmd.EffectKey, Corr: cmd.Corr,
		Target: cmd.Target, Op: cmd.Op, Caller: cmd.Caller, Status: status, Output: output,
		Error: failure, Attempts: 1, FinishedAt: r.eventAt.Add(time.Second).Format(time.RFC3339Nano),
	}
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.engine.Handle(context.Background(), effectrt.Delivery{Subject: "aegis.res." + r.name, Data: raw, MsgID: "res:" + cmd.CmdID, StreamTime: r.eventAt.Add(time.Second)}); err != nil {
		t.Fatalf("reply to %s slot %s: %v\n%s", r.name, cmd.Caller.Slot, err, raw)
	}
}

func (r *moduleRig) deliverResult(t *testing.T, result effectrt.Result) {
	t.Helper()
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.engine.Handle(context.Background(), effectrt.Delivery{Subject: "aegis.res." + r.name, Data: raw, MsgID: "res:" + result.CmdID, StreamTime: r.eventAt.Add(time.Second)}); err != nil {
		t.Fatalf("deliver aggregate result to %s: %v\n%s", r.name, err, raw)
	}
}

func (r *moduleRig) terminalResult(t *testing.T) effectrt.Result {
	t.Helper()
	record := r.record(t)
	if record.TerminalResult == nil {
		t.Fatalf("%s has no terminal result; state=%s status=%s result=%#v", r.name, record.State, record.Status, record.Result)
	}
	return *record.TerminalResult
}

func terminalItem(t *testing.T, r *moduleRig, index int) map[string]any {
	t.Helper()
	output := r.terminalResult(t).Output
	raw, ok := output["items"].([]any)
	if !ok || len(raw) <= index {
		t.Fatalf("output items = %#v", output["items"])
	}
	item, ok := raw[index].(map[string]any)
	if !ok {
		t.Fatalf("item %d has type %T", index, raw[index])
	}
	return item
}

func terminalError(t *testing.T, item map[string]any) (string, string) {
	t.Helper()
	failure, ok := item["error"].(map[string]any)
	if !ok {
		t.Fatalf("item has no error: %#v", item)
	}
	class, _ := failure["class"].(string)
	code, _ := failure["code"].(string)
	return class, code
}

func libraryArgs(params map[string]any) map[string]any {
	return map[string]any{
		"params": params, "plan_key": "instance:full",
		"window": map[string]any{"from_ms": int64(1_700_000_000_000), "to_ms": int64(1_700_000_060_000)},
		"budget": map[string]any{"max_renders": int64(1)},
	}
}

func outputItem(key, kind, outcome string) map[string]any {
	return map[string]any{"key": key, "kind": kind, "outcome": outcome}
}

func moduleOutput(outcome string, items []map[string]any, renders, calls int64) map[string]any {
	return map[string]any{"outcome": outcome, "items": items, "cost": map[string]any{"renders": renders, "calls": calls}}
}

func integerValue(t *testing.T, value any) int64 {
	t.Helper()
	switch n := value.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	case json.Number:
		v, err := n.Int64()
		if err == nil {
			return v
		}
	}
	t.Fatalf("value %#v (%T) is not an integer", value, value)
	return 0
}

func requireNoCommands(t *testing.T, r *moduleRig) {
	t.Helper()
	if calls := r.bus.takeCommands(t); len(calls) != 0 {
		t.Fatalf("unexpected %d command(s): %#v", len(calls), calls)
	}
}

func requireOneCommand(t *testing.T, r *moduleRig, target, slot string) publishedCommand {
	t.Helper()
	calls := r.bus.takeCommands(t)
	if len(calls) != 1 {
		t.Fatalf("got %d commands, want one %s; record=%#v", len(calls), target, r.record(t))
	}
	call := calls[0]
	if call.Command.Op != target && call.Command.Target+"."+call.Command.Op != target {
		t.Fatalf("target = %s.%s, want %s", call.Command.Target, call.Command.Op, target)
	}
	if call.Command.Caller.Slot != slot {
		t.Fatalf("slot = %s, want %s", call.Command.Caller.Slot, slot)
	}
	return call
}

func TestLibraryDefinitionRigIsExecutable(t *testing.T) {
	for name := range ModuleLayers {
		t.Run(name, func(t *testing.T) {
			if _, err := os.Stat(filepath.Join("..", "..", "procedures", "processes", name+".yaml")); err != nil {
				t.Fatal(err)
			}
			_ = parseLibraryDefinition(t, name)
		})
	}
}

func TestMemoryStoreContract(t *testing.T) {
	ctx := context.Background()
	s := newMemoryStore()
	if _, err := s.Create(ctx, "k", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, "k", []byte("v2")); !errors.Is(err, store.ErrExists) {
		t.Fatalf("second create error = %v", err)
	}
	entry, err := s.Get(ctx, "k")
	if err != nil || string(entry.Value) != "v1" {
		t.Fatalf("entry = %#v, %v", entry, err)
	}
	if _, err := s.Update(ctx, "k", []byte("v2"), entry.Revision+1); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("CAS error = %v", err)
	}
}
