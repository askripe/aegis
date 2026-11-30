package limiter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

// RegistryViewFunc adapts a function to RegistryView in limiter tests.
type RegistryViewFunc func(target string) (count int, refreshedAt time.Time, ok bool)

// LiveInstances implements RegistryView.
func (f RegistryViewFunc) LiveInstances(target string) (int, time.Time, bool) {
	return f(target)
}

// NewPolicy constructs a test policy and defaults reserve_max to burst when the
// optional argument is omitted. An explicit zero reserve_max disables advance
// reservations.
func NewPolicy(keyTemplate string, rate float64, burst int, reserveMax ...int) (Policy, error) {
	if len(reserveMax) > 1 {
		return Policy{}, fmt.Errorf("%w: reserve_max has more than one value", ErrInvalidPolicy)
	}
	reserve := burst
	if len(reserveMax) == 1 {
		reserve = reserveMax[0]
	}
	p := Policy{KeyTemplate: keyTemplate, Rate: rate, Burst: burst, ReserveMax: reserve}
	if err := p.Validate(); err != nil {
		return Policy{}, err
	}
	return p, nil
}

// MustPolicy is NewPolicy for static test manifests. It panics only when the
// test-supplied static policy is invalid.
func MustPolicy(keyTemplate string, rate float64, burst int, reserveMax ...int) Policy {
	p, err := NewPolicy(keyTemplate, rate, burst, reserveMax...)
	if err != nil {
		panic(err)
	}
	return p
}

type memoryEntry struct {
	value   []byte
	rev     uint64
	created time.Time
}

type memoryStore struct {
	mu           sync.Mutex
	entries      map[string]memoryEntry
	revision     uint64
	now          func() time.Time
	getErrors    map[string][]error
	createErrors map[string][]error
	updateErrors map[string][]error
	deleteErrors map[string][]error
	beforeGet    func(string)
	beforeCreate func(string)
	beforeUpdate func(string, uint64)
	getCalls     map[string]int
	createCalls  map[string]int
	updateCalls  map[string]int
}

func newMemoryStore(now func() time.Time) *memoryStore {
	if now == nil {
		now = time.Now
	}
	return &memoryStore{
		entries: make(map[string]memoryEntry), now: now,
		getErrors: make(map[string][]error), createErrors: make(map[string][]error),
		updateErrors: make(map[string][]error), deleteErrors: make(map[string][]error),
		getCalls: make(map[string]int), createCalls: make(map[string]int), updateCalls: make(map[string]int),
	}
}

func (s *memoryStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.createCalls[key]++
	hook := s.beforeCreate
	err := popError(s.createErrors, key)
	s.mu.Unlock()
	if hook != nil {
		hook(key)
	}
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.revision++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), rev: s.revision, created: s.now()}
	return s.revision, nil
}

func (s *memoryStore) Get(ctx context.Context, key string) (store.Entry, error) {
	if err := ctx.Err(); err != nil {
		return store.Entry{}, err
	}
	s.mu.Lock()
	s.getCalls[key]++
	hook := s.beforeGet
	err := popError(s.getErrors, key)
	s.mu.Unlock()
	if hook != nil {
		hook(key)
	}
	if err != nil {
		return store.Entry{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Created: entry.created}, nil
}

func (s *memoryStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revision++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), rev: s.revision, created: s.now()}
	return s.revision, nil
}

func (s *memoryStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.updateCalls[key]++
	hook := s.beforeUpdate
	err := popError(s.updateErrors, key)
	s.mu.Unlock()
	if hook != nil {
		hook(key, revision)
	}
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return 0, store.ErrNotFound
	}
	if entry.rev != revision {
		return 0, store.ErrRevision
	}
	s.revision++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), rev: s.revision, created: s.now()}
	return s.revision, nil
}

func (s *memoryStore) Delete(ctx context.Context, key string, revision uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := popError(s.deleteErrors, key); err != nil {
		return err
	}
	entry, exists := s.entries[key]
	if !exists {
		return store.ErrRevision
	}
	if entry.rev != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	return nil
}

func TestSTR2MemoryStoreDeleteConformance(t *testing.T) {
	ctx := context.Background()
	s := newMemoryStore(nil)
	key := "rl.delete-conformance"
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

func popError(errorsByKey map[string][]error, key string) error {
	queue := errorsByKey[key]
	if len(queue) == 0 {
		return nil
	}
	err := queue[0]
	if len(queue) == 1 {
		delete(errorsByKey, key)
	} else {
		errorsByKey[key] = queue[1:]
	}
	return err
}

func (s *memoryStore) queueGetError(key string, err error) {
	s.mu.Lock()
	s.getErrors[key] = append(s.getErrors[key], err)
	s.mu.Unlock()
}

func (s *memoryStore) queueUpdateError(key string, err error) {
	s.mu.Lock()
	s.updateErrors[key] = append(s.updateErrors[key], err)
	s.mu.Unlock()
}

func (s *memoryStore) queueCreateError(key string, err error) {
	s.mu.Lock()
	s.createErrors[key] = append(s.createErrors[key], err)
	s.mu.Unlock()
}

func (s *memoryStore) seed(t *testing.T, key string, value any, created time.Time) uint64 {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revision++
	if created.IsZero() {
		created = s.now()
	}
	s.entries[key] = memoryEntry{value: data, rev: s.revision, created: created}
	return s.revision
}

func (s *memoryStore) read(t *testing.T, key string) store.Entry {
	t.Helper()
	entry, err := s.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return entry
}

func (s *memoryStore) absent(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.entries[key]
	return !exists
}

func (s *memoryStore) calls(key string) (gets, creates, updates int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getCalls[key], s.createCalls[key], s.updateCalls[key]
}

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	sleeps []time.Duration
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Set(value time.Time) {
	c.mu.Lock()
	c.now = value
	c.mu.Unlock()
}

func (c *fakeClock) Advance(value time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(value)
	c.mu.Unlock()
}

func (c *fakeClock) Sleep(ctx context.Context, value time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.sleeps = append(c.sleeps, value)
	c.now = c.now.Add(value)
	c.mu.Unlock()
	return nil
}

func (c *fakeClock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.sleeps...)
}

type publishedMessage struct {
	subject string
	id      string
	data    []byte
}

type fakePublisher struct {
	mu       sync.Mutex
	messages []publishedMessage
	err      error
}

func (p *fakePublisher) Publish(ctx context.Context, subject, id string, data []byte) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return 0, p.err
	}
	p.messages = append(p.messages, publishedMessage{subject: subject, id: id, data: bytes.Clone(data)})
	return uint64(len(p.messages)), nil
}

func (p *fakePublisher) Messages() []publishedMessage {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]publishedMessage(nil), p.messages...)
}

func testLimits() OperationLimits {
	return OperationLimits{
		HoldMax: 2 * time.Second, DeferMax: 3, WaitSignalAfter: 2 * time.Second,
		AttemptTimeout: 30 * time.Second, CallBound: time.Second,
		MaxAttempts: 5, RepeatMax: 3, Backoff: 2 * time.Second, BackoffMax: time.Minute,
	}
}

// youtrackTestPolicies is the literal YTE-12 policy pair (read 5/s burst 10,
// write 2/s burst 4) used as a fixture; the production defaults are asserted
// in TestRLM_1_ProductionDefaultPolicies.
func youtrackTestPolicies() []Policy {
	return []Policy{MustPolicy("youtrack.read", 5, 10), MustPolicy("youtrack.write", 2, 4)}
}

func testManifest(policies ...Policy) RateManifest {
	return RateManifest{Policies: policies}
}

func newTestLimiter(t *testing.T, rateStore, effectsStore store.Store, clock *fakeClock, manifest RateManifest) (*Limiter, *fakePublisher, *bytes.Buffer) {
	t.Helper()
	if clock == nil {
		clock = newFakeClock()
	}
	publisher := &fakePublisher{}
	var logs bytes.Buffer
	l, err := New(Config{
		Instance: "instance-a", Target: "grafana", RateStore: rateStore, EffectsStore: effectsStore,
		Rate: manifest, ReplicasMax: 3, Publisher: publisher, Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
		Now: clock.Now, Sleep: clock.Sleep, CASJitter: func(int) time.Duration { return 0 },
		DeferJitter: func(time.Duration) time.Duration { return 0 },
	})
	if err != nil {
		t.Fatal(err)
	}
	return l, publisher, &logs
}

func testAcquireRequest(clock *fakeClock, commandID string, keys ...KeyRequest) AcquireRequest {
	return AcquireRequest{
		CommandID: commandID, Keys: keys, Limits: testLimits(),
		NotAfter: clock.Now().Add(10 * time.Minute), AttemptDeadline: clock.Now().Add(30 * time.Second), NumDelivered: 1,
	}
}

func testWaitingInput(clock *fakeClock, commandID string) WaitingInput {
	threshold := 2000
	return WaitingInput{
		CommandID: commandID, Corr: "corr-1", Target: "youtrack", Op: "comment", CallerType: "ticket",
		Caller:    json.RawMessage(`{"type":"ticket","pid":"p1","slot":"1","gen":1,"depth":1}`),
		EffectKey: "effect-1", NotAfter: clock.Now().Add(10 * time.Minute), TakenAt: clock.Now(),
		NumDelivered: 1, WaitSignalAfterMS: &threshold, Kind: DecisionDefer,
	}
}

func decodeBucketForTest(t *testing.T, entry store.Entry) BucketRecord {
	t.Helper()
	var record BucketRecord
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	return record
}

func decodeDeferForTest(t *testing.T, entry store.Entry) DeferRecord {
	t.Helper()
	var record DeferRecord
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	return record
}
