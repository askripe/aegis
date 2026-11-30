package dryrun_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

type memoryEntry struct {
	value []byte
	rev   uint64
}

type memoryStore struct {
	mu      sync.Mutex
	entries map[string]memoryEntry
	rev     uint64
}

func newMemoryStore() *memoryStore { return &memoryStore{entries: map[string]memoryEntry{}} }

func (s *memoryStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.rev++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), rev: s.rev}
	return s.rev, nil
}

func (s *memoryStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Operation: store.OperationPut}, nil
}

func (s *memoryStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rev++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), rev: s.rev}
	return s.rev, nil
}

func (s *memoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return 0, store.ErrNotFound
	}
	if entry.rev != revision {
		return 0, store.ErrRevision
	}
	s.rev++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), rev: s.rev}
	return s.rev, nil
}

func (s *memoryStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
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

func (s *memoryStore) List(_ context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []store.Entry{}
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			out = append(out, store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Operation: store.OperationPut})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (s *memoryStore) count(t *testing.T, prefix string) int {
	t.Helper()
	entries, err := s.List(context.Background(), prefix)
	if err != nil {
		t.Fatal(err)
	}
	return len(entries)
}

type shadowBus struct {
	mu       sync.Mutex
	queue    []effectrt.Publication
	all      []effectrt.Publication
	sequence uint64
}

func (b *shadowBus) publish(publication effectrt.Publication) error {
	if !strings.HasPrefix(publication.Subject, "aegis.shadow.") {
		return errors.New("production subject reached shadow bus: " + publication.Subject)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sequence++
	publication.Data = bytes.Clone(publication.Data)
	b.queue = append(b.queue, publication)
	b.all = append(b.all, publication)
	return nil
}

func (b *shadowBus) pop() (effectrt.Publication, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.queue) == 0 {
		return effectrt.Publication{}, false
	}
	publication := b.queue[0]
	b.queue = b.queue[1:]
	return publication, true
}

func (b *shadowBus) subjects(subject string) []effectrt.Publication {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := []effectrt.Publication{}
	for _, publication := range b.all {
		if publication.Subject == subject {
			out = append(out, publication)
		}
	}
	return out
}

type runtimePublisher struct{ bus *shadowBus }

func (p runtimePublisher) Publish(_ context.Context, publication effectrt.Publication) error {
	return p.bus.publish(publication)
}

type effectorPublisher struct{ bus *shadowBus }

func (p effectorPublisher) Publish(_ context.Context, subject, msgID string, data []byte) (uint64, error) {
	if err := p.bus.publish(effectrt.Publication{Subject: subject, MsgID: msgID, Data: data}); err != nil {
		return 0, err
	}
	p.bus.mu.Lock()
	defer p.bus.mu.Unlock()
	return p.bus.sequence, nil
}

type testDelivery struct {
	data        []byte
	seq         uint64
	delivered   uint64
	acks, terms int
	naks        []time.Duration
}

func (d *testDelivery) Data() []byte                     { return bytes.Clone(d.data) }
func (d *testDelivery) Seq() uint64                      { return d.seq }
func (d *testDelivery) NumDelivered() uint64             { return d.delivered }
func (d *testDelivery) InProgress(context.Context) error { return nil }
func (d *testDelivery) Ack(context.Context) error        { d.acks++; return nil }
func (d *testDelivery) Term(context.Context) error       { d.terms++; return nil }
func (d *testDelivery) Nak(_ context.Context, delay time.Duration) error {
	d.naks = append(d.naks, delay)
	return nil
}

func shadowCommand(t *testing.T, command effector.Command) []byte {
	t.Helper()
	raw, err := effector.EncodeCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	fields["reply_to"], _ = json.Marshal("aegis.shadow.res." + command.Caller.Type)
	raw, err = json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
