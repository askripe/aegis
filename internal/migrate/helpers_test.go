package migrate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

type testEntry struct {
	value   []byte
	rev     uint64
	created time.Time
}

type testStore struct {
	mu              sync.Mutex
	entries         map[string]testEntry
	rev             uint64
	operations      []string
	updateRevisions []uint64
	beforeUpdate    func(string, uint64)
}

func newTestStore() *testStore { return &testStore{entries: map[string]testEntry{}} }

func (s *testStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.operations = append(s.operations, "create:"+key)
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.rev++
	s.entries[key] = testEntry{value: bytes.Clone(value), rev: s.rev, created: time.Now().UTC()}
	return s.rev, nil
}

func (s *testStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.operations = append(s.operations, "get:"+key)
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Created: entry.created, Operation: store.OperationPut}, nil
}

func (s *testStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.operations = append(s.operations, "put:"+key)
	s.rev++
	s.entries[key] = testEntry{value: bytes.Clone(value), rev: s.rev, created: time.Now().UTC()}
	return s.rev, nil
}

func (s *testStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.operations = append(s.operations, "update:"+key)
	s.updateRevisions = append(s.updateRevisions, revision)
	if s.beforeUpdate != nil {
		s.beforeUpdate(key, revision)
	}
	entry, exists := s.entries[key]
	if !exists {
		return 0, store.ErrNotFound
	}
	if entry.rev != revision {
		return 0, store.ErrRevision
	}
	s.rev++
	s.entries[key] = testEntry{value: bytes.Clone(value), rev: s.rev, created: time.Now().UTC()}
	return s.rev, nil
}

func (s *testStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.operations = append(s.operations, "delete:"+key)
	entry, exists := s.entries[key]
	if !exists {
		return store.ErrNotFound
	}
	if entry.rev != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	s.rev++
	return nil
}

func (s *testStore) List(_ context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.operations = append(s.operations, "list:"+prefix)
	out := []store.Entry{}
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			out = append(out, store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Created: entry.created, Operation: store.OperationPut})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (s *testStore) seed(key, value string) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rev++
	s.entries[key] = testEntry{value: []byte(value), rev: s.rev, created: time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)}
	return s.rev
}

func (s *testStore) raw(t *testing.T, key string) store.Entry {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		t.Fatalf("missing raw key %s", key)
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Created: entry.created}
}

func (s *testStore) snapshot(t *testing.T) map[string]store.Entry {
	t.Helper()
	entries, err := s.List(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]store.Entry{}
	for _, entry := range entries {
		out[entry.Key] = entry
	}
	return out
}

func (s *testStore) operationSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.operations...)
}

type testPublisher struct {
	mu    sync.Mutex
	items []effectrt.Publication
}

func (p *testPublisher) Publish(_ context.Context, publication effectrt.Publication) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	publication.Data = bytes.Clone(publication.Data)
	p.items = append(p.items, publication)
	return nil
}

func (p *testPublisher) all() []effectrt.Publication {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]effectrt.Publication(nil), p.items...)
}

func testLinkDefinition(t *testing.T) *effectrt.Definition {
	t.Helper()
	path := filepath.Join("..", "..", "procedures", "processes", "link.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	def, err := effectrt.ParseDefinition(raw, path)
	if err != nil {
		t.Fatal(err)
	}
	def.Settings = map[string]any{"compact_membership": false}
	return def
}

func testLinkEngine(t *testing.T, proc, data store.Store) (*effectrt.Engine, *testPublisher) {
	t.Helper()
	publisher := &testPublisher{}
	engine, err := effectrt.New(testLinkDefinition(t), effectrt.Dependencies{
		Proc: proc, Data: data, Catalog: newTestStore(), Publisher: publisher,
		Scheduler: SchedulerFuncs{
			ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
			CancelFunc: func(context.Context, string) error { return nil },
		},
		Clock:  func() time.Time { return time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC) },
		Logger: slog.New(slog.DiscardHandler), CompactDisabled: false, MemberTTL: 120 * 24 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	return engine, publisher
}

func testAlert(alertname string, alert int) []byte {
	value := map[string]any{
		"schema_version": 2, "record": "record.R", "alert": alert, "alertname": alertname,
		"status": "firing", "labels": map[string]any{"alertname": alertname},
		"starts_at": "2026-11-23T23:00:00Z", "runbook_url": "https://127.0.0.1/runbook",
	}
	raw, _ := json.Marshal(value)
	return raw
}

func testHash(alertname string) string {
	sum := sha256.Sum256([]byte(alertname))
	return hex.EncodeToString(sum[:])
}

func requireNotFound(t *testing.T, ctx context.Context, s store.Store, key string) {
	t.Helper()
	if _, err := s.Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("get %s = %v, want not found", key, err)
	}
}
