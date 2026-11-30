package effector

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

var testNow = time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)

type memoryEntry struct {
	value   []byte
	rev     uint64
	created time.Time
}

type memoryStore struct {
	mu       sync.Mutex
	entries  map[string]memoryEntry
	rev      uint64
	watchers map[*memoryWatch]struct{}
	hook     func(op, key string) error
	now      func() time.Time
}

func newMemoryStore() *memoryStore {
	return &memoryStore{entries: make(map[string]memoryEntry), watchers: make(map[*memoryWatch]struct{}), now: time.Now}
}

func (s *memoryStore) created() time.Time {
	if s.now == nil {
		return time.Now()
	}
	return s.now()
}

// contextStore and contextPublisher make cancellation visible like the real
// bounded NATS adapters, proving finalization uses its settlement context.
type contextStore struct{ *memoryStore }

func (s contextStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return s.memoryStore.Create(ctx, key, value)
}
func (s contextStore) Get(ctx context.Context, key string) (store.Entry, error) {
	if err := ctx.Err(); err != nil {
		return store.Entry{}, err
	}
	return s.memoryStore.Get(ctx, key)
}
func (s contextStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return s.memoryStore.Put(ctx, key, value)
}
func (s contextStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return s.memoryStore.Update(ctx, key, value, revision)
}
func (s contextStore) Delete(ctx context.Context, key string, revision uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.memoryStore.Delete(ctx, key, revision)
}

type contextPublisher struct{ *memoryPublisher }

func (p contextPublisher) Publish(ctx context.Context, subject, id string, data []byte) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return p.memoryPublisher.Publish(ctx, subject, id, data)
}

func (s *memoryStore) runHook(op, key string) error {
	s.mu.Lock()
	hook := s.hook
	s.mu.Unlock()
	if hook != nil {
		return hook(op, key)
	}
	return nil
}

func (s *memoryStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := s.runHook("create", key); err != nil {
		return 0, err
	}
	s.mu.Lock()
	if _, exists := s.entries[key]; exists {
		s.mu.Unlock()
		return 0, store.ErrExists
	}
	s.rev++
	entry := memoryEntry{value: bytes.Clone(value), rev: s.rev, created: s.created()}
	s.entries[key] = entry
	s.mu.Unlock()
	s.broadcast(store.Entry{Key: key, Value: bytes.Clone(value), Revision: entry.rev, Created: entry.created, Operation: store.OperationPut})
	return entry.rev, nil
}

func (s *memoryStore) Get(ctx context.Context, key string) (store.Entry, error) {
	if err := s.runHook("get", key); err != nil {
		return store.Entry{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Created: entry.created, Operation: store.OperationPut}, nil
}

func (s *memoryStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := s.runHook("put", key); err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.rev++
	entry := memoryEntry{value: bytes.Clone(value), rev: s.rev, created: s.created()}
	s.entries[key] = entry
	s.mu.Unlock()
	s.broadcast(store.Entry{Key: key, Value: bytes.Clone(value), Revision: entry.rev, Created: entry.created, Operation: store.OperationPut})
	return entry.rev, nil
}

func (s *memoryStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if err := s.runHook("update", key); err != nil {
		return 0, err
	}
	s.mu.Lock()
	entry, exists := s.entries[key]
	if !exists {
		s.mu.Unlock()
		return 0, store.ErrNotFound
	}
	if entry.rev != revision {
		s.mu.Unlock()
		return 0, store.ErrRevision
	}
	s.rev++
	entry = memoryEntry{value: bytes.Clone(value), rev: s.rev, created: s.created()}
	s.entries[key] = entry
	s.mu.Unlock()
	s.broadcast(store.Entry{Key: key, Value: bytes.Clone(value), Revision: entry.rev, Created: entry.created, Operation: store.OperationPut})
	return entry.rev, nil
}

func (s *memoryStore) Delete(ctx context.Context, key string, revision uint64) error {
	if err := s.runHook("delete", key); err != nil {
		return err
	}
	s.mu.Lock()
	entry, exists := s.entries[key]
	if !exists {
		s.mu.Unlock()
		return store.ErrRevision
	}
	if entry.rev != revision {
		s.mu.Unlock()
		return store.ErrRevision
	}
	delete(s.entries, key)
	s.rev++
	rev := s.rev
	s.mu.Unlock()
	s.broadcast(store.Entry{Key: key, Revision: rev, Created: s.created(), Operation: store.OperationDelete})
	return nil
}

func TestSTR2MemoryStoreDeleteConformance(t *testing.T) {
	ctx := context.Background()
	s := newMemoryStore()
	key := "sent.delete-conformance"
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
	s.mu.Lock()
	entries := make([]store.Entry, 0)
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			entries = append(entries, store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Created: entry.created, Operation: store.OperationPut})
		}
	}
	s.mu.Unlock()
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return entries, nil
}

func (s *memoryStore) Watch(ctx context.Context, prefix string) (store.Watch, error) {
	return s.newWatch(ctx, prefix)
}

func (s *memoryStore) broadcast(entry store.Entry) {
	s.mu.Lock()
	watchers := make([]*memoryWatch, 0, len(s.watchers))
	for watcher := range s.watchers {
		watchers = append(watchers, watcher)
	}
	s.mu.Unlock()
	for _, watcher := range watchers {
		if strings.HasPrefix(entry.Key, watcher.prefix) {
			copy := entry
			select {
			case watcher.events <- &copy:
			case <-watcher.done:
			}
		}
	}
}

type memoryWatch struct {
	prefix string
	out    chan *store.Entry
	events chan *store.Entry
	done   chan struct{}
	once   sync.Once
}

func (w *memoryWatch) Updates() <-chan *store.Entry { return w.out }
func (w *memoryWatch) Stop() error {
	w.once.Do(func() { close(w.done) })
	return nil
}
func (w *memoryWatch) send(entry *store.Entry) bool {
	select {
	case w.out <- entry:
		return true
	case <-w.done:
		return false
	}
}

// watch construction is kept in one place so prefix filtering is race-safe.
func (s *memoryStore) newWatch(ctx context.Context, prefix string) (store.Watch, error) {
	w := &memoryWatch{prefix: prefix, out: make(chan *store.Entry, 128), events: make(chan *store.Entry, 128), done: make(chan struct{})}
	entries, _ := s.List(ctx, prefix)
	s.mu.Lock()
	s.watchers[w] = struct{}{}
	s.mu.Unlock()
	go func() {
		for _, entry := range entries {
			copy := entry
			if !w.send(&copy) {
				return
			}
		}
		if w.send(nil) {
			for {
				select {
				case event := <-w.events:
					if !w.send(event) {
						return
					}
				case <-w.done:
					return
				}
			}
		}
	}()
	return w, nil
}

type publishedMessage struct {
	subject string
	id      string
	data    []byte
}

type memoryPublisher struct {
	mu       sync.Mutex
	calls    []publishedMessage
	messages []publishedMessage
	ids      map[string]bool
	fail     map[string]error
}

func newMemoryPublisher() *memoryPublisher {
	return &memoryPublisher{ids: make(map[string]bool), fail: make(map[string]error)}
}

func (p *memoryPublisher) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, publishedMessage{subject: subject, id: msgID, data: bytes.Clone(data)})
	if err := p.fail[subject]; err != nil {
		return 0, err
	}
	if p.ids[msgID] {
		return uint64(len(p.calls)), nil
	}
	p.ids[msgID] = true
	p.messages = append(p.messages, publishedMessage{subject: subject, id: msgID, data: bytes.Clone(data)})
	return uint64(len(p.messages)), nil
}

func (p *memoryPublisher) bySubject(subject string) []publishedMessage {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []publishedMessage
	for _, message := range p.messages {
		if message.subject == subject {
			out = append(out, publishedMessage{subject: message.subject, id: message.id, data: bytes.Clone(message.data)})
		}
	}
	return out
}

func (p *memoryPublisher) allCalls() []publishedMessage {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]publishedMessage, len(p.calls))
	copy(out, p.calls)
	return out
}

type memoryDelivery struct {
	mu        sync.Mutex
	data      []byte
	seq       uint64
	delivered uint64
	acked     int
	termed    int
	nakDelays []time.Duration
	progress  int
	settleErr error
}

func (d *memoryDelivery) Data() []byte         { return bytes.Clone(d.data) }
func (d *memoryDelivery) Seq() uint64          { return d.seq }
func (d *memoryDelivery) NumDelivered() uint64 { return d.delivered }
func (d *memoryDelivery) InProgress(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.progress++
	return nil
}
func (d *memoryDelivery) Ack(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.acked++
	return d.settleErr
}
func (d *memoryDelivery) Term(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.termed++
	return d.settleErr
}
func (d *memoryDelivery) Nak(ctx context.Context, delay time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.nakDelays = append(d.nakDelays, delay)
	return d.settleErr
}
func (d *memoryDelivery) state() (ack, term int, naks []time.Duration, progress int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.acked, d.termed, append([]time.Duration(nil), d.nakDelays...), d.progress
}

func testCommand() Command {
	// cmd_id and effect_key are the identities the effect runtime derives for
	// pid p1, slot att.0, generation 1, youtrack.comment and these args
	// (EFR-11, internal/effectrt CommandIdentity), pinned as literals.
	return Command{V: 1, Kind: "command", CmdID: "9b3e12ef5cb7a3822ab1b65e89b017563bbbb3d8",
		EffectKey: "5dd1313d7f42f82c00d6d164f2b10783a8f3dc4e", Corr: "p1.att.0.1",
		Target: "youtrack", Op: "comment", Caller: Caller{Type: "ticket", PID: "p1", Slot: "att.0", Gen: 1, Depth: 1},
		ReplyTo: "aegis.res.ticket", Args: map[string]any{"marker": "v2:cmd:test"},
		IssuedAt: testNow.Add(-time.Second), NotAfter: testNow.Add(10 * time.Minute),
		Retry: Retry{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}}
}

func openSchema() map[string]any {
	return map[string]any{"type": "object", "additionalProperties": true}
}

func testOperationManifest(class OperationClass) OperationManifest {
	manifest := OperationManifest{Class: class, ArgsSchema: openSchema(), Outcomes: []string{"ok", "empty", "not_found", "complete", "partial", "skipped", "failed"},
		Limits: Limits{Concurrency: 2, MaxInFlight: 4, AttemptTimeout: 100 * time.Millisecond,
			MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second,
			RepeatMax: 3, DeferMax: 3, LockMax: 10}}
	if class != Read {
		manifest.Reconcile = &ReconcileSpec{Grace: 30 * time.Second}
	}
	if class == Read {
		manifest.Limits.RepeatMax = 0
	}
	return manifest
}

type testHarness struct {
	store *memoryStore
	pub   *memoryPublisher
	proc  *Processor
	cmd   Command
	now   *time.Time
}

func newHarness(t *testing.T, class OperationClass, handler Operation) *testHarness {
	t.Helper()
	now := testNow
	effects := newMemoryStore()
	effects.now = func() time.Time { return now }
	pub := newMemoryPublisher()
	manifest := testOperationManifest(class)
	proc, err := NewProcessor("youtrack", "comment", manifest, handler, effects, pub, slog.New(slog.NewJSONHandler(&syncBuffer{}, nil)))
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	proc.SetNow(func() time.Time { return now })
	return &testHarness{store: effects, pub: pub, proc: proc, cmd: testCommand(), now: &now}
}

func (h *testHarness) delivery(t *testing.T, delivered uint64) *memoryDelivery {
	t.Helper()
	encoded, err := EncodeCommand(h.cmd)
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	return &memoryDelivery{data: encoded, seq: 17, delivered: delivered}
}

func (h *testHarness) setNow(value time.Time) { *h.now = value }

func decodeTestResult(t *testing.T, data []byte) Result {
	t.Helper()
	result, err := DecodeResult(data)
	if err != nil {
		t.Fatalf("DecodeResult: %v\n%s", err, data)
	}
	return result
}

func requireResult(t *testing.T, pub *memoryPublisher, subject string, status Status, class ErrorClass, code string) Result {
	t.Helper()
	messages := pub.bySubject(subject)
	if len(messages) != 1 {
		t.Fatalf("got %d results on %s, want 1", len(messages), subject)
	}
	result := decodeTestResult(t, messages[0].data)
	if result.Status != status {
		t.Fatalf("status %s, want %s; error %#v", result.Status, status, result.Error)
	}
	if status != StatusOK {
		if result.Error == nil || result.Error.Class != class || result.Error.Code != code {
			t.Fatalf("error %#v, want %s/%s", result.Error, class, code)
		}
		if result.Output != nil {
			t.Fatalf("non-ok output is non-null")
		}
	} else if result.Error != nil {
		t.Fatalf("ok error %#v", result.Error)
	}
	return result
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

func rawJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func requireEventually(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition did not become true")
}

func assertNoUncertain(t *testing.T, result Result) {
	t.Helper()
	if result.Error != nil && result.Error.Class == ClassUncertain {
		t.Fatalf("v2 emitted uncertain: %#v", result.Error)
	}
}
