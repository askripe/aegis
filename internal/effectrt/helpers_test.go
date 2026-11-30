package effectrt

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

type memEntry struct {
	value    []byte
	revision uint64
	created  time.Time
}

type memWatcher struct {
	prefix string
	out    chan *store.Entry
	stop   func()
}

func (w *memWatcher) Updates() <-chan *store.Entry { return w.out }
func (w *memWatcher) Stop() error                  { w.stop(); return nil }

type memStore struct {
	mu           sync.Mutex
	entries      map[string]memEntry
	revision     uint64
	watchers     map[int]chan *store.Entry
	watchSeq     int
	failUpdates  int
	failCreates  int
	beforeUpdate func(string, uint64)
	beforeCreate func(string)
	// updateErr, when set, is consulted after beforeUpdate: a non-nil error
	// is returned by Update without touching the entry (a non-CAS failure).
	updateErr func(string) error
}

func newMemStore() *memStore {
	return &memStore{entries: map[string]memEntry{}, watchers: map[int]chan *store.Entry{}}
}

func (s *memStore) nextRevision() uint64 { s.revision++; return s.revision }

func (s *memStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.beforeCreate != nil {
		s.beforeCreate(key)
	}
	if s.failCreates > 0 {
		s.failCreates--
		return 0, store.ErrExists
	}
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	rev := s.nextRevision()
	s.entries[key] = memEntry{value: bytes.Clone(value), revision: rev, created: time.Now()}
	s.broadcastLocked(key, store.OperationPut)
	return rev, nil
}

func (s *memStore) Get(ctx context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Created: entry.created, Operation: store.OperationPut}, nil
}

func (s *memStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rev := s.nextRevision()
	s.entries[key] = memEntry{value: bytes.Clone(value), revision: rev, created: time.Now()}
	s.broadcastLocked(key, store.OperationPut)
	return rev, nil
}

func (s *memStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	hook, fail := s.beforeUpdate, s.updateErr
	s.mu.Unlock()
	// Hooks run before the store lock so a test can complete a competing CAS
	// operation and deterministically force this update to conflict.
	if hook != nil {
		hook(key, revision)
	}
	if fail != nil {
		if err := fail(key); err != nil {
			return 0, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failUpdates > 0 {
		s.failUpdates--
		return 0, store.ErrRevision
	}
	entry, exists := s.entries[key]
	if !exists || entry.revision != revision {
		return 0, store.ErrRevision
	}
	rev := s.nextRevision()
	s.entries[key] = memEntry{value: bytes.Clone(value), revision: rev, created: time.Now()}
	s.broadcastLocked(key, store.OperationPut)
	return rev, nil
}

func (s *memStore) Delete(ctx context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.ErrRevision
	}
	if entry.revision != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	s.revision++
	s.broadcastLocked(key, store.OperationDelete)
	return nil
}

func TestSTR2MemStoreDeleteConformance(t *testing.T) {
	ctx := context.Background()
	s := newMemStore()
	key := "proc.delete-conformance"
	if err := s.Delete(ctx, key, 1); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("Delete absent key: %v, want ErrRevision", err)
	}
	stale, err := s.Create(ctx, key, []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	current, err := s.Update(ctx, key, []byte("second"), stale)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(ctx, key, stale); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("Delete stale revision: %v, want ErrRevision", err)
	}
	if err := s.Delete(ctx, key, current); err != nil {
		t.Fatalf("Delete current revision: %v", err)
	}
	if err := s.Delete(ctx, key, current); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("replay Delete: %v, want ErrRevision", err)
	}
}

func (s *memStore) List(ctx context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []store.Entry{}
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			out = append(out, store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Created: entry.created, Operation: store.OperationPut})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (s *memStore) Watch(ctx context.Context, prefix string) (store.Watch, error) {
	s.mu.Lock()
	s.watchSeq++
	id := s.watchSeq
	ch := make(chan *store.Entry, 256)
	s.watchers[id] = ch
	entries := []store.Entry{}
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			entries = append(entries, store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Created: entry.created, Operation: store.OperationPut})
		}
	}
	s.mu.Unlock()
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	for _, entry := range entries {
		copy := entry
		ch <- &copy
	}
	ch <- nil
	w := &memWatcher{prefix: prefix, out: ch}
	w.stop = func() {
		s.mu.Lock()
		if _, exists := s.watchers[id]; exists {
			delete(s.watchers, id)
			close(ch)
		}
		s.mu.Unlock()
	}
	context.AfterFunc(ctx, w.stop)
	return w, nil
}

func (s *memStore) broadcastLocked(key string, operation store.Operation) {
	entry := s.entries[key]
	for _, ch := range s.watchers {
		copy := store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Created: entry.created, Operation: operation}
		select {
		case ch <- &copy:
		default:
		}
	}
}

type publicationLog struct {
	mu    sync.Mutex
	items []Publication
	hook  func(Publication) error
}

func (p *publicationLog) Publish(ctx context.Context, publication Publication) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.hook != nil {
		if err := p.hook(publication); err != nil {
			return err
		}
	}
	publication.Data = bytes.Clone(publication.Data)
	p.items = append(p.items, publication)
	return nil
}

func (p *publicationLog) snapshot() []Publication {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Publication(nil), p.items...)
}

func (p *publicationLog) bySubject(subject string) []Publication {
	out := []Publication{}
	for _, item := range p.snapshot() {
		if item.Subject == subject {
			out = append(out, item)
		}
	}
	return out
}

type schedulerLog struct {
	mu      sync.Mutex
	timers  map[string]Timer
	cancels []string
	armHook func(Timer) error
}

func newSchedulerLog() *schedulerLog { return &schedulerLog{timers: map[string]Timer{}} }

func (s *schedulerLog) Arm(ctx context.Context, timer Timer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.armHook != nil {
		if err := s.armHook(timer); err != nil {
			return err
		}
	}
	if _, exists := s.timers[timer.TimerID]; !exists {
		s.timers[timer.TimerID] = timer
	}
	return nil
}

func (s *schedulerLog) Cancel(ctx context.Context, timerID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.timers, timerID)
	s.cancels = append(s.cancels, timerID)
	return nil
}

func (s *schedulerLog) snapshot() (map[string]Timer, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]Timer{}
	for id, timer := range s.timers {
		out[id] = timer
	}
	return out, append([]string(nil), s.cancels...)
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)}
}
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}
func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}
func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

type rig struct {
	def           *Definition
	proc          *memStore
	data          *memStore
	catalog       *memStore
	publisher     *publicationLog
	scheduler     *schedulerLog
	clock         *fakeClock
	engine        *Engine
	logger        *syncBuffer
	modules       Catalog
	halts         *HaltSet
	groupOutcomes []string
	haltedGauge   map[string]bool
	metricsMu     sync.Mutex
}

func newRig(t *testing.T, yamlText string) *rig {
	t.Helper()
	def, err := ParseDefinition([]byte(yamlText), "test.yaml")
	if err != nil {
		t.Fatalf("ParseDefinition: %v", err)
	}
	r := &rig{def: def, proc: newMemStore(), data: newMemStore(), catalog: newMemStore(),
		publisher: &publicationLog{}, scheduler: newSchedulerLog(), clock: newFakeClock(),
		logger: &syncBuffer{}, halts: NewHaltSet(), haltedGauge: map[string]bool{}}
	r.modules = Catalog{def.Name: def}
	r.engine, err = New(def, Dependencies{Proc: r.proc, Data: r.data, Catalog: r.catalog,
		Publisher: r.publisher, Scheduler: r.scheduler, Modules: r.modules, Clock: r.clock.Now,
		Logger: slog.New(slog.NewJSONHandler(r.logger, &slog.HandlerOptions{Level: slog.LevelDebug})), Metrics: r.metrics(), Group: GroupOptions{StepWait: time.Minute, HaltAfter: 3}, Halts: r.halts})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func (r *rig) newEngine(t *testing.T) *Engine {
	t.Helper()
	engine, err := New(r.def, Dependencies{Proc: r.proc, Data: r.data, Catalog: r.catalog,
		Publisher: r.publisher, Scheduler: r.scheduler, Modules: r.modules, Clock: r.clock.Now,
		Logger: slog.New(slog.NewJSONHandler(r.logger, &slog.HandlerOptions{Level: slog.LevelDebug})), Metrics: r.metrics(), Group: GroupOptions{StepWait: time.Minute, HaltAfter: 3}, Halts: r.halts})
	if err != nil {
		t.Fatalf("New second engine: %v", err)
	}
	return engine
}

func (r *rig) metrics() Metrics {
	return MetricsFuncs{
		GroupOutcomeFunc: func(processType, kind, outcome string) {
			r.metricsMu.Lock()
			defer r.metricsMu.Unlock()
			r.groupOutcomes = append(r.groupOutcomes, processType+":"+kind+":"+outcome)
		},
		ModuleHaltedFunc: func(processType string, halted bool) {
			r.metricsMu.Lock()
			defer r.metricsMu.Unlock()
			r.haltedGauge[processType] = halted
		},
	}
}

func (r *rig) haltedMetric(processType string) bool {
	r.metricsMu.Lock()
	defer r.metricsMu.Unlock()
	return r.haltedGauge[processType]
}

func rootYAML(transitions string) string {
	return `kind: process
name: enrich
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
signals:
  - {subject: aegis.ticket, key: 'data.ticket'}
  - {subject: aegis.ticket.repeat, key: 'data.ticket'}
  - {subject: aegis.ticket.closed, key: 'data.ticket'}
targets: [grafana.render_panel]
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
states:
  idle: {}
  working: {}
  failed: {}
  done: {terminal: true}
transitions:
` + transitions
}

func startEvent(t *testing.T, engine *Engine, key, msgID string, data map[string]any) {
	t.Helper()
	if data == nil {
		data = map[string]any{}
	}
	data["ticket"] = key
	if err := engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: mustJSON(t, data), MsgID: msgID, Seq: 1, StreamTime: time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)}); err != nil {
		t.Fatalf("start %s: %v", key, err)
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("json: %v", err)
	}
	return data
}

func decodePublication[T any](t *testing.T, publication Publication) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(publication.Data, &value); err != nil {
		t.Fatalf("decode %s: %v\n%s", publication.Subject, err, publication.Data)
	}
	return value
}

func currentRecord(t *testing.T, r *rig, key string) *Record {
	t.Helper()
	location, err := r.engine.locationFor(key, ProcessID(r.def.Name, key))
	if err != nil {
		t.Fatal(err)
	}
	record, err := r.engine.loadAt(context.Background(), location)
	if err != nil {
		t.Fatal(err)
	}
	if record == nil {
		t.Fatalf("record %s is absent", location.key)
	}
	return record
}

func respondToCommand(t *testing.T, engine *Engine, command Command, status string, sequence uint64) error {
	t.Helper()
	result := Result{V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey,
		Corr: command.Corr, Target: command.Target, Op: command.Op, Caller: command.Caller,
		Status: status, Attempts: 1, FinishedAt: formatTime(time.Date(2026, 11, 22, 10, 1, 0, 0, time.UTC))}
	if status == "ok" {
		result.Output = map[string]any{"outcome": "ok"}
	} else {
		result.Error = &Error{Class: "permanent", Code: "failed"}
	}
	return engine.Handle(context.Background(), Delivery{Subject: command.ReplyTo, Data: mustJSON(t, result), MsgID: "res:" + command.CmdID, Seq: sequence})
}

func latestCommand(t *testing.T, r *rig) Command {
	t.Helper()
	for i := len(r.publisher.items) - 1; i >= 0; i-- {
		if strings.HasPrefix(r.publisher.items[i].Subject, "aegis.cmd.") {
			return decodePublication[Command](t, r.publisher.items[i])
		}
	}
	t.Fatal("no command publication")
	return Command{}
}

func timerDelivery(t *testing.T, r *rig, timer Timer) Delivery {
	t.Helper()
	r.scheduler.mu.Lock()
	delete(r.scheduler.timers, timer.TimerID)
	r.scheduler.mu.Unlock()
	return Delivery{Subject: "aegis.timer." + r.def.Name, Data: timer.Data, MsgID: timer.MsgID, Seq: 100, StreamTime: timer.Due}
}

func assertLogContains(t *testing.T, r *rig, message, reason string) {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSpace(r.logger.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid JSON log %q: %v", line, err)
		}
		if entry["msg"] == message && (reason == "" || entry["reason"] == reason) {
			return
		}
	}
	t.Fatalf("log %q reason %q absent in %s", message, reason, r.logger.String())
}
