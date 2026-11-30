package enrich

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

type memoryEntry struct {
	value    []byte
	revision uint64
	created  time.Time
}

type memoryStore struct {
	mu      sync.Mutex
	entries map[string]memoryEntry
	rev     uint64
	clock   func() time.Time
}

func newMemoryStore(clock func() time.Time) *memoryStore {
	return &memoryStore{entries: map[string]memoryEntry{}, clock: clock}
}

func (s *memoryStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.rev++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), revision: s.rev, created: s.clock()}
	return s.rev, nil
}

func (s *memoryStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Created: entry.created}, nil
}

func (s *memoryStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rev++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), revision: s.rev, created: s.clock()}
	return s.rev, nil
}

func (s *memoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists || entry.revision != revision {
		return 0, store.ErrRevision
	}
	s.rev++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), revision: s.rev, created: s.clock()}
	return s.rev, nil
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
	s.rev++
	return nil
}

func (s *memoryStore) List(_ context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []store.Entry{}
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			out = append(out, store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Created: entry.created})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

type publicationMemory struct {
	mu       sync.Mutex
	items    []effectrt.Publication
	failNext int
	seen     map[string]bool
}

func (p *publicationMemory) Publish(_ context.Context, publication effectrt.Publication) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failNext > 0 {
		p.failNext--
		return errors.New("injected publication failure")
	}
	if publication.MsgID != "" {
		if p.seen == nil {
			p.seen = map[string]bool{}
		}
		if p.seen[publication.MsgID] {
			return nil
		}
		p.seen[publication.MsgID] = true
	}
	publication.Data = bytes.Clone(publication.Data)
	p.items = append(p.items, publication)
	return nil
}

func (p *publicationMemory) snapshot() []effectrt.Publication {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]effectrt.Publication(nil), p.items...)
}

type schedulerMemory struct {
	mu      sync.Mutex
	timers  map[string]effectrt.Timer
	cancels []string
}

func newSchedulerMemory() *schedulerMemory {
	return &schedulerMemory{timers: map[string]effectrt.Timer{}}
}

func (s *schedulerMemory) Arm(_ context.Context, timer effectrt.Timer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.timers[timer.TimerID]; !exists {
		s.timers[timer.TimerID] = timer
	}
	return nil
}

func (s *schedulerMemory) Cancel(_ context.Context, timerID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.timers, timerID)
	s.cancels = append(s.cancels, timerID)
	return nil
}

func (s *schedulerMemory) snapshot() map[string]effectrt.Timer {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]effectrt.Timer{}
	for id, timer := range s.timers {
		out[id] = timer
	}
	return out
}

type lockedClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *lockedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *lockedClock) Set(value time.Time) {
	c.mu.Lock()
	c.now = value
	c.mu.Unlock()
}

type lockedLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type enrichRig struct {
	t             *testing.T
	def           *effectrt.Definition
	engine        *effectrt.Engine
	proc          *memoryStore
	publisher     *publicationMemory
	scheduler     *schedulerMemory
	clock         *lockedClock
	logs          *lockedLog
	settings      map[string]any
	revision      string
	commandCursor int
}

func newEnrichRig(t *testing.T, settings map[string]any) *enrichRig {
	t.Helper()
	clock := &lockedClock{now: mustTime(t, "2026-11-22T10:00:00Z")}
	r := &enrichRig{t: t, publisher: &publicationMemory{}, scheduler: newSchedulerMemory(), clock: clock, logs: &lockedLog{}, revision: "0123456789abcdefR4"}
	r.proc = newMemoryStore(clock.Now)
	r.restartWithSettings(settings, "0123456789abcdefR4")
	return r
}

var (
	baseDefinitionOnce sync.Once
	baseDefinition     *effectrt.Definition
	baseDefinitionErr  error
)

// loadShippedDefinition loads one shipped process definition through the
// production loader over a procedures root that holds only that definition
// and the shipped variables modules, so its imports are attached exactly as
// the binary attaches them (LoadDefinitions; settings and targets are not
// needed and may leave the type disabled in this root).
func loadShippedDefinition(name string) (*effectrt.Definition, error) {
	root, err := os.MkdirTemp("", "enrich-definition-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(root)
	files := map[string]string{
		"processes/" + name + ".yaml": "../../../procedures/processes/" + name + ".yaml",
		"variables/grafana.yaml":      "../../../procedures/variables/grafana.yaml",
	}
	for relative, source := range files {
		raw, err := os.ReadFile(source)
		if err != nil {
			return nil, err
		}
		path := root + "/" + relative
		if err := os.MkdirAll(path[:strings.LastIndex(path, "/")], 0o755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			return nil, err
		}
	}
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
	if err != nil {
		return nil, err
	}
	definition, ok := loaded.Definitions[name]
	if !ok {
		return nil, fmt.Errorf("definition %s was not loaded", name)
	}
	return definition, nil
}

func loadBaseDefinition() (*effectrt.Definition, error) {
	baseDefinitionOnce.Do(func() {
		baseDefinition, baseDefinitionErr = loadShippedDefinition("enrich")
	})
	return baseDefinition, baseDefinitionErr
}

func (r *enrichRig) restartWithSettings(settings map[string]any, revision string) {
	r.t.Helper()
	base, err := loadBaseDefinition()
	if err != nil {
		r.t.Fatalf("parse enrich definition: %v", err)
	}
	defCopy := base.Module()
	def := &defCopy
	def.Settings = settings
	def.SettingsRevision = revision
	r.def = def
	r.settings = settings
	r.revision = revision
	r.engine, err = effectrt.New(def, effectrt.Dependencies{
		Proc: r.proc, Publisher: r.publisher, Scheduler: r.scheduler, Clock: r.clock.Now,
		Logger: slog.New(slog.NewJSONHandler(r.logs, nil)),
		Group:  effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		r.t.Fatalf("new enrich engine: %v", err)
	}
}

func (r *enrichRig) newEngine() *effectrt.Engine {
	r.t.Helper()
	engine, err := effectrt.New(r.def, effectrt.Dependencies{
		Proc: r.proc, Publisher: r.publisher, Scheduler: r.scheduler, Clock: r.clock.Now,
		Logger: slog.New(slog.NewJSONHandler(r.logs, nil)),
		Group:  effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return engine
}

func mustTime(t *testing.T, value string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func jsonBytes(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func jsonEquivalent(t *testing.T, left, right any) bool {
	t.Helper()
	return string(jsonBytes(t, left)) == string(jsonBytes(t, right))
}

func eventTime(t *testing.T, data map[string]any, fallback time.Time) time.Time {
	t.Helper()
	if value, ok := data["created_at"].(string); ok {
		return mustTime(t, value)
	}
	return fallback
}

func (r *enrichRig) deliver(subject, id string, data map[string]any, at time.Time) error {
	r.t.Helper()
	return r.engine.Handle(context.Background(), effectrt.Delivery{
		Type: "enrich", Subject: subject, Data: jsonBytes(r.t, data), MsgID: id,
		StreamTime: eventTime(r.t, data, at),
	})
}

func (r *enrichRig) mustDeliver(subject, id string, data map[string]any, at time.Time) {
	r.t.Helper()
	if err := r.deliver(subject, id, data, at); err != nil {
		r.t.Fatalf("deliver %s %s: %v", subject, id, err)
	}
}

func (r *enrichRig) mustApplyStart(subject, id, key string, data map[string]any, at time.Time) {
	r.t.Helper()
	event := effectrt.Event{Kind: "start", Subject: subject, ID: id, Data: data, At: at,
		Key: key, PID: effectrt.ProcessID("enrich", key)}
	if err := r.engine.Apply(context.Background(), event); err != nil {
		r.t.Fatalf("apply start %s %s: %v", subject, id, err)
	}
}

func (r *enrichRig) fireTimer(name string) {
	r.t.Helper()
	for _, timer := range r.scheduler.snapshot() {
		if timer.Name != name {
			continue
		}
		r.clock.Set(timer.Due)
		if err := r.engine.Handle(context.Background(), effectrt.Delivery{Type: "enrich", Subject: "aegis.timer.enrich",
			Data: timer.Data, MsgID: timer.MsgID, StreamTime: timer.Due}); err != nil {
			r.t.Fatalf("fire timer %s: %v", name, err)
		}
		return
	}
	r.t.Fatalf("timer %s is not armed", name)
}

func (r *enrichRig) sendWaiting(command effectrt.Command, expectedStart time.Time, at time.Time, sequence int) {
	r.t.Helper()
	// A full RLM-9 content frame, as the grafana effector would publish it:
	// reason local_limit (a rate-limited bucket), the strictest key's rate,
	// the deferral and queue counters, and the command bounds.
	payload := map[string]any{
		"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
		"target": command.Target, "op": command.Op, "caller": command.Caller,
		"seq": sequence, "at": at.Format(time.RFC3339Nano),
		"reason": "local_limit", "limiter_keys": []string{"grafana.render_panel"},
		"expected_start": expectedStart.Format(time.RFC3339Nano),
		"wait_ms":        expectedStart.Sub(at).Milliseconds(),
		"deferrals":      1, "queued_ahead": 2,
		"rate":      map[string]any{"per_second": 0.5, "burst": 2},
		"not_after": command.NotAfter, "effect_key": command.EffectKey,
	}
	if err := r.engine.Handle(context.Background(), effectrt.Delivery{Type: "enrich", Subject: "aegis.wait.enrich",
		Data: jsonBytes(r.t, payload), MsgID: "wait:" + command.CmdID + ":" + fmt.Sprint(sequence), StreamTime: at}); err != nil {
		r.t.Fatalf("waiting %s: %v", command.Caller.Slot, err)
	}
}

func (r *enrichRig) record(ticket string) *effectrt.Record {
	r.t.Helper()
	pid := effectrt.ProcessID("enrich", ticket)
	entry, err := r.proc.Get(context.Background(), "proc.enrich."+pid)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		r.t.Fatal(err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		r.t.Fatal(err)
	}
	record.Data = normalizeIntegral(record.Data).(map[string]any)
	return &record
}

func number64(value any) int64 {
	switch value := value.(type) {
	case int:
		return int64(value)
	case int64:
		return value
	case float64:
		return int64(value)
	case json.Number:
		parsed, _ := value.Int64()
		return parsed
	default:
		return 0
	}
}

func normalizeIntegral(value any) any {
	switch value := value.(type) {
	case float64:
		if math.Trunc(value) == value && value >= math.MinInt64 && value <= math.MaxInt64 {
			return int(value)
		}
		return value
	case map[string]any:
		for key, child := range value {
			value[key] = normalizeIntegral(child)
		}
		return value
	case []any:
		for i, child := range value {
			value[i] = normalizeIntegral(child)
		}
		return value
	default:
		return value
	}
}

func (r *enrichRig) requireRecord(ticket string) *effectrt.Record {
	r.t.Helper()
	record := r.record(ticket)
	if record == nil {
		r.t.Fatalf("enrich record for %s is absent; logs: %s", ticket, r.logs.String())
	}
	return record
}

func (r *enrichRig) seedRecord(ticket, state, status string, data map[string]any, slots map[string]*effectrt.Slot) {
	r.t.Helper()
	pid := effectrt.ProcessID("enrich", ticket)
	if slots == nil {
		slots = map[string]*effectrt.Slot{}
	}
	record := effectrt.Record{Type: "enrich", PID: pid, Key: ticket, Status: status, State: state,
		Data: data, StartAt: r.clock.Now(), Slots: slots, Timers: map[string]*effectrt.Timer{},
		Pending: []effectrt.PendingItem{}, EventIDs: []string{}}
	key := "proc.enrich." + pid
	encoded := jsonBytes(r.t, record)
	if _, err := r.proc.Create(context.Background(), key, encoded); err != nil {
		r.t.Fatal(err)
	}
}

func (r *enrichRig) commands() []effectrt.Command {
	r.t.Helper()
	var commands []effectrt.Command
	for _, publication := range r.publisher.snapshot() {
		if !strings.HasPrefix(publication.Subject, "aegis.cmd.") {
			continue
		}
		var command effectrt.Command
		if err := json.Unmarshal(publication.Data, &command); err != nil {
			r.t.Fatal(err)
		}
		commands = append(commands, command)
	}
	return commands
}

func (r *enrichRig) takeCommands() []effectrt.Command {
	r.t.Helper()
	commands := r.commands()
	if r.commandCursor > len(commands) {
		r.t.Fatalf("command cursor %d beyond %d", r.commandCursor, len(commands))
	}
	out := append([]effectrt.Command(nil), commands[r.commandCursor:]...)
	r.commandCursor = len(commands)
	return out
}

func commandModule(command effectrt.Command) string {
	if command.Target == "proc" {
		return command.Op
	}
	return command.Target + "." + command.Op
}

func (r *enrichRig) respond(command effectrt.Command, status string, output map[string]any, effectError *effectrt.Error, at time.Time) error {
	r.t.Helper()
	result := effectrt.Result{V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey,
		Corr: command.Corr, Target: command.Target, Op: command.Op, Caller: command.Caller,
		Status: status, Output: output, Error: effectError, Attempts: 1, FinishedAt: at.Format(time.RFC3339Nano)}
	return r.engine.Handle(context.Background(), effectrt.Delivery{Type: "enrich", Subject: command.ReplyTo,
		Data: jsonBytes(r.t, result), MsgID: "res:" + command.CmdID, StreamTime: at})
}

func (r *enrichRig) mustRespond(command effectrt.Command, status string, output map[string]any, effectError *effectrt.Error, at time.Time) {
	r.t.Helper()
	if err := r.respond(command, status, output, effectError, at); err != nil {
		r.t.Fatalf("respond %s %s: %v", commandModule(command), command.CmdID, err)
	}
}

func completeOutput(command effectrt.Command) map[string]any {
	params, _ := command.Args["params"].(map[string]any)
	switch commandModule(command) {
	case "ticket_note":
		return map[string]any{"outcome": "complete", "items": []any{map[string]any{"key": "note", "kind": "comment", "outcome": "complete"}}, "cost": map[string]any{"renders": 0, "calls": 1}}
	case "snapshot_active_alerts":
		return map[string]any{"outcome": "complete", "items": []any{map[string]any{"key": "alerts", "kind": "active_alerts", "outcome": "complete", "text": "critical: one alert"}}, "cost": map[string]any{"renders": 0, "calls": 1}}
	case "compare_past_period":
		rawItems, _ := params["items"].([]any)
		items := []any{}
		for _, raw := range rawItems {
			item, _ := raw.(map[string]any)
			id, _ := item["id"].(string)
			if attachment, ok := item["attachment"].(string); ok {
				items = append(items, map[string]any{"key": id, "kind": "panel", "outcome": "complete", "attachment": attachment})
			} else {
				items = append(items, map[string]any{"key": id, "kind": "query", "outcome": "complete", "text": "past summary for " + id})
			}
		}
		return map[string]any{"outcome": "complete", "items": items, "cost": map[string]any{"renders": 1, "calls": len(items)}}
	default:
		item, _ := params["item"].(map[string]any)
		if panel, ok := item["panel"].(map[string]any); ok {
			attachment, _ := params["attachment"].(string)
			return map[string]any{"outcome": "complete", "items": []any{map[string]any{"key": "panel", "kind": "panel", "outcome": "complete", "attachment": attachment, "note": panel["title"]}}, "cost": map[string]any{"renders": 1, "calls": 2}}
		}
		return map[string]any{"outcome": "complete", "items": []any{map[string]any{"key": "query", "kind": "query", "outcome": "complete", "text": "query summary"}}, "cost": map[string]any{"renders": 0, "calls": 1}}
	}
}

func (r *enrichRig) completeCommands(commands []effectrt.Command, at time.Time) {
	r.t.Helper()
	for _, command := range commands {
		r.mustRespond(command, "ok", completeOutput(command), nil, at)
	}
}

func (r *enrichRig) completePlan(ticket string, at time.Time) {
	r.t.Helper()
	commands := r.takeCommands()
	if len(commands) == 0 {
		r.t.Fatal("no commands to complete")
	}
	r.completeCommands(commands, at)
	remaining := r.takeCommands()
	if len(remaining) == 1 && commandModule(remaining[0]) == "ticket_note" {
		r.completeCommands(remaining, at.Add(time.Second))
	} else if len(remaining) != 0 {
		r.t.Fatalf("unexpected commands after item completion: %#v", remaining)
	}
}

func planFor(t *testing.T, record *effectrt.Record, seq string) map[string]any {
	t.Helper()
	plans, _ := record.Data["plans"].(map[string]any)
	raw, ok := plans[seq]
	if !ok {
		t.Fatalf("plan %s is absent from %#v", seq, plans)
	}
	plan, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("plan %s has type %T", seq, raw)
	}
	return plan
}

func requireDecision(t *testing.T, record *effectrt.Record, decision, reason string) {
	t.Helper()
	raw, ok := record.Data["decision"].(map[string]any)
	if !ok {
		t.Fatalf("decision absent: %#v", record.Data)
	}
	if raw["decision"] != decision || raw["reason"] != reason {
		t.Fatalf("decision = %#v, want %s/%s", raw, decision, reason)
	}
}

func requireLogReason(t *testing.T, r *enrichRig, message, reason string) {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSpace(r.logs.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		if entry["msg"] == message && entry["reason"] == reason {
			return
		}
	}
	t.Fatalf("log %s reason %s absent: %s", message, reason, r.logs.String())
}

func createdEvent(ticket string) map[string]any {
	return testCreated(ticket)
}

func cloneSettings(t *testing.T, settings map[string]any) map[string]any {
	t.Helper()
	var clone map[string]any
	if err := json.Unmarshal(jsonBytes(t, settings), &clone); err != nil {
		t.Fatal(err)
	}
	return normalizeIntegral(clone).(map[string]any)
}

func repeatEvent(ticket, id, createdAt string) map[string]any {
	event := testCreated(ticket)
	event["status"] = "firing"
	event["created_at"] = createdAt
	return event
}

func repeatAt(t *testing.T, ticket, id string, at time.Time) map[string]any {
	t.Helper()
	return repeatEvent(ticket, id, at.Format(time.RFC3339))
}

func sortedCommandModules(commands []effectrt.Command) []string {
	out := make([]string, 0, len(commands))
	for _, command := range commands {
		out = append(out, commandModule(command))
	}
	sort.Strings(out)
	return out
}

func requireNoNewCommands(t *testing.T, r *enrichRig) {
	t.Helper()
	if commands := r.takeCommands(); len(commands) != 0 {
		t.Fatalf("unexpected commands: %v", sortedCommandModules(commands))
	}
}

func commandBySlot(commands []effectrt.Command, slot string) effectrt.Command {
	for _, command := range commands {
		if command.Caller.Slot == slot {
			return command
		}
	}
	return effectrt.Command{}
}

func planItemIDs(plan map[string]any) []string {
	items, _ := plan["items"].([]any)
	out := make([]string, 0, len(items))
	for _, raw := range items {
		item, _ := raw.(map[string]any)
		out = append(out, fmt.Sprint(item["id"]))
	}
	return out
}

func requirePendingItem(t *testing.T, record *effectrt.Record, id string) map[string]any {
	t.Helper()
	pending, ok := record.Data["pending"].(map[string]any)
	if !ok {
		t.Fatalf("pending map is absent for item %s: %#v", id, record.Data)
	}
	raw, exists := pending[id]
	if !exists {
		t.Fatalf("pending item %s is absent: %#v", id, pending)
	}
	item, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("pending item %s has type %T", id, raw)
	}
	return item
}
