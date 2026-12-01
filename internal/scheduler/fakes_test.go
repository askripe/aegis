package scheduler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type memoryStore struct {
	mu      sync.Mutex
	entries map[string]store.Entry
	rev     uint64
	now     func() time.Time
	before  func(op, key string, revision uint64) error
	after   func(op, key string)
	gets    map[string]int
}

func newMemoryStore(now func() time.Time) *memoryStore {
	return &memoryStore{entries: make(map[string]store.Entry), now: now, gets: make(map[string]int)}
}

func (s *memoryStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	if s.before != nil {
		if err := s.before("create", key, 0); err != nil {
			return 0, err
		}
	}
	s.mu.Lock()
	if _, ok := s.entries[key]; ok {
		s.mu.Unlock()
		return 0, store.ErrExists
	}
	s.rev++
	entry := store.Entry{Key: key, Value: bytes.Clone(value), Revision: s.rev, Created: s.now(), Operation: store.OperationPut}
	s.entries[key] = entry
	s.mu.Unlock()
	if s.after != nil {
		s.after("create", key)
	}
	return entry.Revision, nil
}

func (s *memoryStore) Get(ctx context.Context, key string) (store.Entry, error) {
	if s.before != nil {
		if err := s.before("get", key, 0); err != nil {
			return store.Entry{}, err
		}
	}
	s.mu.Lock()
	s.gets[key]++
	entry, ok := s.entries[key]
	s.mu.Unlock()
	if !ok {
		return store.Entry{}, store.ErrNotFound
	}
	entry.Value = bytes.Clone(entry.Value)
	if s.after != nil {
		s.after("get", key)
	}
	return entry, nil
}

func (s *memoryStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	if s.before != nil {
		if err := s.before("put", key, 0); err != nil {
			return 0, err
		}
	}
	s.mu.Lock()
	s.rev++
	entry := store.Entry{Key: key, Value: bytes.Clone(value), Revision: s.rev, Created: s.now(), Operation: store.OperationPut}
	s.entries[key] = entry
	s.mu.Unlock()
	if s.after != nil {
		s.after("put", key)
	}
	return entry.Revision, nil
}

func (s *memoryStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if s.before != nil {
		if err := s.before("update", key, revision); err != nil {
			return 0, err
		}
	}
	s.mu.Lock()
	current, ok := s.entries[key]
	if !ok {
		s.mu.Unlock()
		return 0, store.ErrNotFound
	}
	if current.Revision != revision {
		s.mu.Unlock()
		return 0, store.ErrRevision
	}
	s.rev++
	entry := store.Entry{Key: key, Value: bytes.Clone(value), Revision: s.rev, Created: s.now(), Operation: store.OperationPut}
	s.entries[key] = entry
	s.mu.Unlock()
	if s.after != nil {
		s.after("update", key)
	}
	return entry.Revision, nil
}

func (s *memoryStore) Delete(ctx context.Context, key string, revision uint64) error {
	if s.before != nil {
		if err := s.before("delete", key, revision); err != nil {
			return err
		}
	}
	s.mu.Lock()
	current, ok := s.entries[key]
	if !ok {
		s.mu.Unlock()
		return store.ErrRevision
	}
	if current.Revision != revision {
		s.mu.Unlock()
		return store.ErrRevision
	}
	delete(s.entries, key)
	s.rev++
	s.mu.Unlock()
	if s.after != nil {
		s.after("delete", key)
	}
	return nil
}

func TestSTR2MemoryStoreDeleteConformance(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	s := newMemoryStore(clock.Now)
	key := "t.delete-conformance"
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

func (s *memoryStore) List(ctx context.Context, prefix string) ([]store.Entry, error) {
	if s.before != nil {
		if err := s.before("list", prefix, 0); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	out := make([]store.Entry, 0)
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			entry.Value = bytes.Clone(entry.Value)
			out = append(out, entry)
		}
	}
	s.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func seed(t *testing.T, s *memoryStore, key string, value any) store.Entry {
	t.Helper()
	var data []byte
	switch v := value.(type) {
	case []byte:
		data = v
	case string:
		data = []byte(v)
	default:
		var err error
		data, err = json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Put(context.Background(), key, data); err != nil {
		t.Fatal(err)
	}
	entry, err := s.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

type recordedPublication struct {
	Publication bus.Publication
	Accepted    bool
	Err         error
}

type fakePublisher struct {
	mu       sync.Mutex
	calls    []recordedPublication
	nextCall int
	seen     map[string]time.Time
	window   time.Duration
	now      func() time.Time
	hook     func(call int, publication bus.Publication) (published bool, err error)
}

func newFakePublisher(now func() time.Time) *fakePublisher {
	return &fakePublisher{seen: make(map[string]time.Time), window: 2 * time.Minute, now: now}
}

func (p *fakePublisher) PublishMessage(ctx context.Context, publication bus.Publication) (bus.PublishResult, error) {
	p.mu.Lock()
	p.nextCall++
	call := p.nextCall
	p.mu.Unlock()
	published, err := true, error(nil)
	if p.hook != nil {
		published, err = p.hook(call, publication)
	}
	duplicate := false
	if published {
		p.mu.Lock()
		if at, ok := p.seen[publication.MsgID]; ok && p.now().Sub(at) <= p.window {
			duplicate = true
		} else {
			p.seen[publication.MsgID] = p.now()
		}
		p.mu.Unlock()
	}
	publication.Data = bytes.Clone(publication.Data)
	p.mu.Lock()
	p.calls = append(p.calls, recordedPublication{Publication: publication, Accepted: published && !duplicate, Err: err})
	p.mu.Unlock()
	if err != nil {
		return bus.PublishResult{}, err
	}
	return bus.PublishResult{Sequence: uint64(call), Duplicate: duplicate}, nil
}

func (p *fakePublisher) Calls() []recordedPublication {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]recordedPublication, len(p.calls))
	copy(out, p.calls)
	return out
}

func (p *fakePublisher) Accepted() []bus.Publication {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]bus.Publication, 0)
	for _, call := range p.calls {
		if call.Accepted {
			out = append(out, call.Publication)
		}
	}
	return out
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func testLogger() (*slog.Logger, *lockedBuffer) {
	buffer := &lockedBuffer{}
	return slog.New(slog.NewJSONHandler(io.Writer(buffer), nil)), buffer
}

// mustDomainTimer builds the durable value of a one-shot timer the way the
// effect runtime does (internal/effectrt armNamedTimer/armSlotTimer): the id is
// the runtime's TimerID, the subject aegis.timer.<type>, the message id
// timer:<id>, and the data the eight-member SCH-4 event.
func mustDomainTimer(t *testing.T, pid, processType, name string, generation uint64, due time.Time) scheduler.Timer {
	t.Helper()
	id := effectrt.TimerID(pid, name, int(generation))
	data, err := json.Marshal(map[string]any{
		"v": 1, "kind": "timer", "timer_id": id, "name": name, "pid": pid,
		"type": processType, "gen": generation, "due": due.UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		t.Fatal(err)
	}
	return scheduler.Timer{Due: due.UTC(), Subject: "aegis.timer." + processType, MsgID: "timer:" + id, Data: data}
}

func newTestScheduler(t *testing.T, holder string, timers, locks *memoryStore, publisher *fakePublisher, clock *fakeClock) *scheduler.Scheduler {
	t.Helper()
	logger, _ := testLogger()
	instance, err := scheduler.New(scheduler.Config{Timers: timers, Locks: locks, Publisher: publisher, Holder: holder,
		Now: clock.Now, ServerNow: clock.Now, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	return instance
}

func commandBytes(t *testing.T, id string) []byte {
	t.Helper()
	value := map[string]any{
		"v": 1, "kind": "command", "cmd_id": id, "effect_key": "effect-" + id,
		"corr": "pid.q.1", "target": "youtrack", "op": "comment",
		"caller":   map[string]any{"type": "ticket", "pid": "pid", "slot": "q", "gen": 1, "depth": 1},
		"reply_to": "aegis.res.ticket", "args": map[string]any{"issue": "OPS-1"},
		"issued_at": "2026-01-02T02:00:00.000Z", "not_after": "2026-01-02T04:00:00.000Z",
		"retry": map[string]any{"max_attempts": 3, "backoff": "1s", "backoff_max": "10s"},
	}
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type fakeBridgeBackend struct {
	mu       sync.Mutex
	loaded   scheduler.LoadedCommand
	ackWait  time.Duration
	loads    int
	ackReads int
}

func (b *fakeBridgeBackend) LoadCommand(context.Context, string, uint64) (scheduler.LoadedCommand, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.loads++
	return b.loaded, nil
}

func (b *fakeBridgeBackend) AckWait(context.Context, string, string) (time.Duration, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ackReads++
	return b.ackWait, nil
}

func newTestBridge(t *testing.T, effects *memoryStore, publisher *fakePublisher, backend *fakeBridgeBackend, clock *fakeClock) *scheduler.Bridge {
	t.Helper()
	logger, _ := testLogger()
	bridge, err := scheduler.NewBridge(scheduler.BridgeConfig{Effects: effects, Publisher: publisher, Backend: backend,
		Now: clock.Now, Wait: func(context.Context, time.Duration) error { return nil }, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	return bridge
}

func decodeResult(t *testing.T, data []byte) scheduler.Result {
	t.Helper()
	var result scheduler.Result
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	return result
}

var errInjected = errors.New("injected failure")

type fakeAdvisorySource struct {
	subject string
	handler func(context.Context, []byte) error
}

func (s *fakeAdvisorySource) Subscribe(ctx context.Context, subject string, handler func(context.Context, []byte) error) error {
	s.subject = subject
	s.handler = handler
	return nil
}
