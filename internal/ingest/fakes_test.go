package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
)

type createHook func(context.Context, string, []byte, int) (uint64, error, bool)
type getHook func(context.Context, string, int) (store.Entry, error, bool)

type memoryStore struct {
	mu         sync.Mutex
	values     map[string][]byte
	revisions  map[string]uint64
	created    []string
	reads      []string
	operations []string
	create     createHook
	get        getHook
}

func newMemoryStore() *memoryStore {
	return &memoryStore{values: make(map[string][]byte), revisions: make(map[string]uint64)}
}

func (s *memoryStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	s.created = append(s.created, key)
	s.operations = append(s.operations, "create:start:"+key)
	attempt := len(s.created)
	hook := s.create
	s.mu.Unlock()
	if hook != nil {
		if revision, err, handled := hook(ctx, key, bytes.Clone(value), attempt); handled {
			return revision, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.values[key]; exists {
		s.operations = append(s.operations, "create:exists:"+key)
		return 0, store.ErrExists
	}
	s.revisions[key]++
	s.revisions[key] += uint64(len(s.values))
	s.values[key] = bytes.Clone(value)
	s.operations = append(s.operations, "create:ack:"+key)
	return s.revisions[key], nil
}

func (s *memoryStore) putExisting(key string, value []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values[key] = bytes.Clone(value)
	s.revisions[key] = 1
}

func (s *memoryStore) Get(ctx context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	s.reads = append(s.reads, key)
	attempt := len(s.reads)
	hook := s.get
	s.mu.Unlock()
	if hook != nil {
		if entry, err, handled := hook(ctx, key, attempt); handled {
			return entry, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	value, exists := s.values[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(value), Revision: s.revisions[key], Created: time.Unix(1, 0), Operation: store.OperationPut}, nil
}

func (s *memoryStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values[key] = bytes.Clone(value)
	s.revisions[key]++
	return s.revisions[key], nil
}

func (s *memoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.revisions[key] != revision {
		return 0, store.ErrRevision
	}
	s.values[key] = bytes.Clone(value)
	s.revisions[key]++
	return s.revisions[key], nil
}

func (s *memoryStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.revisions[key] != revision {
		return store.ErrRevision
	}
	delete(s.values, key)
	delete(s.revisions, key)
	return nil
}

func (s *memoryStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.values)
}

func (s *memoryStore) value(key string) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.values[key])
}

func (s *memoryStore) has(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.values[key]
	return ok
}

type stagePublishHook func(context.Context, bus.Publication, int) (bus.PublishResult, error, bool)

type stageBus struct {
	mu         sync.Mutex
	stored     []bus.Publication
	attempts   []bus.Publication
	sequences  map[string]uint64
	hook       stagePublishHook
	operations []string
	spec       bus.ConsumerSpec
	handler    bus.Handler
}

func newStageBus() *stageBus { return &stageBus{sequences: make(map[string]uint64)} }

func cloneStagePublication(p bus.Publication) bus.Publication {
	p.Data = bytes.Clone(p.Data)
	if p.Headers != nil {
		headers := p.Headers
		p.Headers = make(map[string]string, len(headers))
		for key, value := range headers {
			p.Headers[key] = value
		}
	}
	return p
}

func (b *stageBus) PublishMessage(ctx context.Context, p bus.Publication) (bus.PublishResult, error) {
	b.mu.Lock()
	p = cloneStagePublication(p)
	b.attempts = append(b.attempts, p)
	attempt := len(b.attempts)
	hook := b.hook
	b.operations = append(b.operations, "publish:start:"+p.MsgID)
	b.mu.Unlock()
	if hook != nil {
		if result, err, handled := hook(ctx, p, attempt); handled {
			b.mu.Lock()
			b.operations = append(b.operations, "publish:return:"+p.MsgID)
			b.mu.Unlock()
			return result, err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if p.ExpectedLastSequence != nil && *p.ExpectedLastSequence != uint64(len(b.stored)) {
		return bus.PublishResult{}, errors.New("test stream tail changed")
	}
	result := b.persistLocked(p)
	b.operations = append(b.operations, "publish:ack:"+p.MsgID)
	return result, nil
}

func (b *stageBus) persist(p bus.Publication) bus.PublishResult {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.persistLocked(p)
}

func (b *stageBus) persistLocked(p bus.Publication) bus.PublishResult {
	if sequence, exists := b.sequences[p.MsgID]; exists {
		return bus.PublishResult{Sequence: sequence, Duplicate: true}
	}
	b.stored = append(b.stored, cloneStagePublication(p))
	sequence := uint64(len(b.stored))
	b.sequences[p.MsgID] = sequence
	return bus.PublishResult{Sequence: sequence}
}

func (b *stageBus) StreamHead(context.Context) (bus.StreamHead, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bus.StreamHead{Name: "AEGIS", Created: time.Unix(1, 0), LastSequence: uint64(len(b.stored))}, nil
}

func (b *stageBus) StoredMessage(_ context.Context, sequence uint64) (bus.StoredMessage, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sequence == 0 || sequence > uint64(len(b.stored)) {
		return bus.StoredMessage{}, false, nil
	}
	p := b.stored[sequence-1]
	return bus.StoredMessage{Subject: p.Subject, MsgID: p.MsgID, Data: bytes.Clone(p.Data)}, true, nil
}

func (b *stageBus) Publish(ctx context.Context, subject, id string, data []byte) (uint64, error) {
	result, err := b.PublishMessage(ctx, bus.Publication{Subject: subject, MsgID: id, Data: data})
	return result.Sequence, err
}

func (b *stageBus) Consume(_ context.Context, spec bus.ConsumerSpec, handler bus.Handler) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.spec = spec
	b.handler = handler
	return nil
}

func (b *stageBus) Saturation(context.Context) (bus.Saturation, error) {
	return bus.Saturation{}, nil
}

func (b *stageBus) snapshot() ([]bus.Publication, []bus.Publication) {
	b.mu.Lock()
	defer b.mu.Unlock()
	stored := make([]bus.Publication, len(b.stored))
	attempts := make([]bus.Publication, len(b.attempts))
	for i := range b.stored {
		stored[i] = cloneStagePublication(b.stored[i])
	}
	for i := range b.attempts {
		attempts[i] = cloneStagePublication(b.attempts[i])
	}
	return stored, attempts
}

func (b *stageBus) alerts() []bus.Publication {
	stored, _ := b.snapshot()
	var out []bus.Publication
	for _, p := range stored {
		if p.Subject == "aegis.alert" {
			out = append(out, p)
		}
	}
	return out
}

func (b *stageBus) deadLetters() []bus.Publication {
	stored, _ := b.snapshot()
	var out []bus.Publication
	for _, p := range stored {
		if p.Subject == "aegis.dlq.stage.ingest" {
			out = append(out, p)
		}
	}
	return out
}

type fakeMessage struct {
	subject   string
	data      []byte
	sequence  uint64
	delivered uint64
	trace     bus.TraceContext
}

func (m *fakeMessage) Subject() string      { return m.subject }
func (m *fakeMessage) Data() []byte         { return bytes.Clone(m.data) }
func (m *fakeMessage) Seq() uint64          { return m.sequence }
func (m *fakeMessage) NumDelivered() uint64 { return m.delivered }
func (m *fakeMessage) InProgress(context.Context) error {
	return nil
}
func (m *fakeMessage) TraceContext() bus.TraceContext { return m.trace }

func makeHook(t interface{ Fatal(...any) }, sequence uint64, dedup string, received string, body []byte) *fakeMessage {
	envelope := HookEnvelope{Version: 1, Kind: "hook", Source: "alertmanager", Type: "notification", DedupKey: dedup, ReceivedAt: received, Ingress: "ingress-1", Principal: "none", Body: body}
	data, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	return &fakeMessage{subject: "aegis.in.alertmanager.notification", data: data, sequence: sequence, delivered: 1}
}

func newTestStage(records *memoryStore, publisher *stageBus) (*Stage, error) {
	return New(records, newMemoryStore(), publisher, Options{Concurrency: 2, NakDelay: time.Millisecond}, nil)
}

func decodeRecord(data []byte) (Record, error) {
	var record Record
	err := json.Unmarshal(data, &record)
	return record, err
}

var errStageStore = errors.New("stage store failure")

func requireMessageID(got bus.Publication, recordKey string, index int) error {
	want := fmt.Sprintf("alertmanager:%s:%d", recordKey[len("record."):], index)
	if got.MsgID != want {
		return fmt.Errorf("message id %q, want %q", got.MsgID, want)
	}
	return nil
}
