package registry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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

var testStarted = time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)

type testClock struct {
	mu       sync.Mutex
	latest   time.Time
	observed time.Time
	local    time.Time
}

func newTestClock(local time.Time) *testClock { return &testClock{local: local} }
func (c *testClock) Observe(server time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.latest.IsZero() || server.After(c.latest) {
		c.latest = server
		c.observed = c.local
	}
}
func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.latest.IsZero() {
		return c.local
	}
	return c.latest.Add(c.local.Sub(c.observed))
}
func (c *testClock) Advance(duration time.Duration) {
	c.mu.Lock()
	c.local = c.local.Add(duration)
	c.mu.Unlock()
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(data)
}
func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}
func testLogger() (*slog.Logger, *lockedBuffer) {
	buffer := &lockedBuffer{}
	return slog.New(slog.NewJSONHandler(buffer, &slog.HandlerOptions{Level: slog.LevelDebug})), buffer
}

type memoryStore struct {
	mu          sync.Mutex
	entries     map[string]store.Entry
	revision    uint64
	now         func() time.Time
	watchers    map[int]*memoryWatch
	nextWatcher int
	failUpdate  error
	gets        int
	puts        int
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		entries: make(map[string]store.Entry), now: func() time.Time { return testStarted },
		watchers: make(map[int]*memoryWatch),
	}
}

func (s *memoryStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, present := s.entries[key]; present {
		return 0, store.ErrExists
	}
	return s.writeLocked(key, value, 0, false), nil
}
func (s *memoryStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets++
	entry, present := s.entries[key]
	if !present {
		return store.Entry{}, store.ErrNotFound
	}
	entry.Value = bytes.Clone(entry.Value)
	return entry, nil
}
func (s *memoryStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeLocked(key, value, 0, true), nil
}
func (s *memoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failUpdate != nil {
		return 0, s.failUpdate
	}
	current, present := s.entries[key]
	if !present {
		return 0, store.ErrNotFound
	}
	if current.Revision != revision {
		return 0, store.ErrRevision
	}
	return s.writeLocked(key, value, revision, true), nil
}
func (s *memoryStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, present := s.entries[key]
	if !present {
		return store.ErrRevision
	}
	if current.Revision != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	s.revision++
	s.emitLocked(store.Entry{Key: key, Revision: s.revision, Created: s.now(), Operation: store.OperationDelete})
	return nil
}

func TestSTR2MemoryStoreDeleteConformance(t *testing.T) {
	ctx := context.Background()
	s := newMemoryStore()
	key := "mod.delete-conformance"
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
func (s *memoryStore) writeLocked(key string, value []byte, _ uint64, _ bool) uint64 {
	s.revision++
	s.puts++
	entry := store.Entry{Key: key, Value: bytes.Clone(value), Revision: s.revision, Created: s.now(), Operation: store.OperationPut}
	s.entries[key] = entry
	s.emitLocked(entry)
	return s.revision
}
func (s *memoryStore) emitLocked(entry store.Entry) {
	for _, watcher := range s.watchers {
		if strings.HasPrefix(entry.Key, watcher.prefix) {
			copyEntry := entry
			copyEntry.Value = bytes.Clone(entry.Value)
			watcher.updates <- &copyEntry
		}
	}
}
func (s *memoryStore) List(_ context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := make([]store.Entry, 0)
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			entry.Value = bytes.Clone(entry.Value)
			entries = append(entries, entry)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return entries, nil
}
func (s *memoryStore) Watch(ctx context.Context, prefix string) (store.Watch, error) {
	s.mu.Lock()
	watch := &memoryWatch{owner: s, prefix: prefix, updates: make(chan *store.Entry)}
	s.nextWatcher++
	watch.id = s.nextWatcher
	s.watchers[watch.id] = watch
	entries := make([]store.Entry, 0)
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			entries = append(entries, entry)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	go func() {
		for _, entry := range entries {
			copyEntry := entry
			copyEntry.Value = bytes.Clone(entry.Value)
			watch.updates <- &copyEntry
		}
		watch.updates <- nil
	}()
	s.mu.Unlock()
	go func() {
		<-ctx.Done()
		_ = watch.Stop()
	}()
	return watch, nil
}

type memoryWatch struct {
	owner   *memoryStore
	id      int
	prefix  string
	updates chan *store.Entry
	once    sync.Once
}

func (w *memoryWatch) Updates() <-chan *store.Entry { return w.updates }
func (w *memoryWatch) Stop() error {
	w.once.Do(func() {
		w.owner.mu.Lock()
		delete(w.owner.watchers, w.id)
		close(w.updates)
		w.owner.mu.Unlock()
	})
	return nil
}

type memoryObject struct {
	info    ObjectInfo
	content []byte
}
type memoryObjects struct {
	mu      sync.Mutex
	objects map[string]memoryObject
	creates int
}

func newMemoryObjects() *memoryObjects { return &memoryObjects{objects: make(map[string]memoryObject)} }
func (s *memoryObjects) Info(_ context.Context, name string) (ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	object, present := s.objects[name]
	if !present {
		return ObjectInfo{}, ErrObjectNotFound
	}
	return cloneObjectInfo(object.info), nil
}
func (s *memoryObjects) Read(_ context.Context, name string) (ObjectInfo, []byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	object, present := s.objects[name]
	if !present {
		return ObjectInfo{}, nil, ErrObjectNotFound
	}
	return cloneObjectInfo(object.info), bytes.Clone(object.content), nil
}
func (s *memoryObjects) Create(_ context.Context, name string, content []byte, metadata map[string]string) (ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, present := s.objects[name]; present {
		return ObjectInfo{}, store.ErrExists
	}
	digest := sha256.Sum256(content)
	info := ObjectInfo{Name: name, Size: uint64(len(content)), SHA256: hex.EncodeToString(digest[:]), Metadata: cloneMetadata(metadata)}
	s.objects[name] = memoryObject{info: info, content: bytes.Clone(content)}
	s.creates++
	return cloneObjectInfo(info), nil
}
func (s *memoryObjects) createCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.creates
}
func cloneMetadata(input map[string]string) map[string]string {
	output := make(map[string]string, len(input))
	for key, value := range input {
		output[key] = value
	}
	return output
}
func cloneObjectInfo(input ObjectInfo) ObjectInfo {
	input.Metadata = cloneMetadata(input.Metadata)
	return input
}

func testConfig(clock Clock) Config {
	logger, _ := testLogger()
	return Config{Heartbeat: 10 * time.Second, TTL: 30 * time.Second, LoadGrace: time.Second, Clock: clock, Logger: logger}
}

func baseLimits() Limits {
	return Limits{
		Concurrency: 2, MaxInFlight: 4, AttemptTimeout: NewDuration(10 * time.Second),
		MaxAttempts: 5, Backoff: NewDuration(2 * time.Second), BackoffMax: NewDuration(60 * time.Second),
		DeferMax: 3, LockMax: 5, RepeatMax: 3, HoldMax: NewDuration(2 * time.Second),
		RateKeys: []string{}, Rate: nil,
	}
}

func schema(text string) json.RawMessage { return json.RawMessage(text) }

func testManifest(target, instance, version string) Manifest {
	readLimits := baseLimits()
	readLimits.RepeatMax = 0
	readLimits.RateKeys = []string{"youtrack.read"}
	readLimits.Rate = &RatePolicies{Policies: []RatePolicy{{KeyTemplate: "youtrack.read", Rate: 5, Burst: 10, ReserveMax: 10}}, PauseGroup: []string{"youtrack.read", "youtrack.write"}}
	writeLimits := baseLimits()
	writeLimits.RateKeys = []string{"youtrack.write"}
	writeLimits.Rate = &RatePolicies{Policies: []RatePolicy{{KeyTemplate: "youtrack.write", Rate: 2, Burst: 4, ReserveMax: 4}}, PauseGroup: []string{"youtrack.read", "youtrack.write"}}
	if target != "youtrack" {
		readLimits.RateKeys = []string{}
		readLimits.Rate = nil
		readLimits.HoldMax.Duration = 0
		writeLimits.RateKeys = []string{}
		writeLimits.Rate = nil
		writeLimits.HoldMax.Duration = 0
	}
	return Manifest{
		V: 1, Target: target, Version: version, Instance: instance, StartedAt: testStarted,
		ReplicasMax: 4, Identity: Identity{"youtrack_login": "aegis-bot"},
		Gates: map[string]string{"aegis_id_field": "open", "own_user": "known"},
		Ops: map[string]Operation{
			"comment": {
				Class:        ClassWriteNonidempotent,
				ArgsSchema:   schema(`{"type":"object","properties":{"issue":{"type":"string"},"text":{"type":"string"}},"required":["issue","text"],"additionalProperties":false}`),
				OutputSchema: schema(`{"type":"object"}`), Outcomes: []string{"ok"}, Errors: []ErrorDeclaration{},
				Limits: writeLimits, Reconcile: &Reconcile{Grace: NewDuration(30 * time.Second)},
			},
			"get_issue": {
				Class: ClassRead, ArgsSchema: schema(`{"type":"object","properties":{"issue":{"type":"string"}},"required":["issue"],"additionalProperties":false}`),
				OutputSchema: schema(`{"type":"object"}`), Outcomes: []string{"ok", "not_found"}, Errors: []ErrorDeclaration{}, Limits: readLimits,
			},
		},
	}
}

func simpleManifest(target, instance, operation string, class Class, argsSchema json.RawMessage) Manifest {
	manifest := testManifest(target, instance, "1.0.0")
	manifest.Ops = map[string]Operation{}
	limits := baseLimits()
	limits.RateKeys = []string{}
	limits.HoldMax.Duration = 0
	if class == ClassRead {
		limits.RepeatMax = 0
	}
	op := Operation{Class: class, ArgsSchema: argsSchema, OutputSchema: schema(`{"type":"object"}`), Outcomes: []string{"ok"}, Errors: []ErrorDeclaration{}, Limits: limits}
	if class != ClassRead {
		op.Reconcile = &Reconcile{Grace: NewDuration(30 * time.Second)}
	}
	manifest.Ops[operation] = op
	return manifest
}

func observeManifest(v *View, manifest Manifest, created time.Time, revision uint64) {
	data, err := json.Marshal(LiveManifest{Manifest: manifest, HeartbeatSeq: revision, Heartbeat: 10000})
	if err != nil {
		panic(err)
	}
	v.ObserveRegistry(store.Entry{Key: "eff." + manifest.Target + "." + manifest.Instance, Value: data, Revision: revision, Created: created, Operation: store.OperationPut})
}

func observeCatalogManifest(v *View, manifest Manifest, created time.Time, revision uint64) {
	data, err := json.Marshal(manifest)
	if err != nil {
		panic(err)
	}
	v.ObserveCatalog(store.Entry{Key: "manifest." + manifest.Target, Value: data, Revision: revision, Created: created, Operation: store.OperationPut})
}

func testModule(instance, moduleType string, callable, keyed bool) Module {
	return Module{
		V: 1, Type: moduleType, Instance: instance, DefRev: "6d44e4194c1e02a8",
		SettingsRevision: "settings-1", Callable: callable, Keyed: keyed,
		Targets: []string{}, DynamicTargets: []string{}, ArgsSchema: schema(`{"type":"object"}`), OutputSchema: schema(`{"type":"object"}`),
	}
}

func observeModule(v *View, module Module, created time.Time, revision uint64) {
	data, err := json.Marshal(LiveModule{Module: module, HeartbeatSeq: revision, Heartbeat: 10000})
	if err != nil {
		panic(err)
	}
	v.ObserveRegistry(store.Entry{Key: "mod." + module.Type + "." + module.Instance, Value: data, Revision: revision, Created: created, Operation: store.OperationPut})
}

func observeCatalogModule(v *View, module Module, created time.Time, revision uint64) {
	data, err := json.Marshal(module.Catalog())
	if err != nil {
		panic(err)
	}
	v.ObserveCatalog(store.Entry{Key: "module." + module.Type, Value: data, Revision: revision, Created: created, Operation: store.OperationPut})
}

func newUnitView(clock Clock) (*View, *memoryStore, *memoryStore) {
	registryStore := newMemoryStore()
	catalogStore := newMemoryStore()
	view, err := NewView(registryStore, catalogStore, testConfig(clock))
	if err != nil {
		panic(err)
	}
	return view, registryStore, catalogStore
}

func validateManifestThroughRegistration(t *testing.T, manifest Manifest) error {
	t.Helper()
	registryStore, catalogStore := newMemoryStore(), newMemoryStore()
	agent, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
	requireNoError(t, err)
	err = agent.RegisterEffector(context.Background(), manifest)
	requireNoError(t, agent.Close(context.Background()))
	return err
}

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func requireCallError(t *testing.T, err error, class, code string) {
	t.Helper()
	var callErr *CallError
	if !errors.As(err, &callErr) || callErr.Class != class || callErr.Code != code {
		t.Fatalf("error = %#v, want %s/%s", err, class, code)
	}
}

func assertContains(t *testing.T, text, part string) {
	t.Helper()
	if !strings.Contains(text, part) {
		t.Fatalf("%q does not contain %q", text, part)
	}
}
