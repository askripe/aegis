package runner

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
)

// hookedMessage is one delivered message carrying the hook-path headers (as
// hook-path transports do), plus one without them.
type hookedMessage struct {
	*fakeMsg
	hookAt, hookSource string
}

func (m *hookedMessage) HookAt() string     { return m.hookAt }
func (m *hookedMessage) HookSource() string { return m.hookSource }

type captureV2 struct {
	publications []bus.Publication
}

func (c *captureV2) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	result, err := c.PublishMessage(ctx, bus.Publication{Subject: subject, MsgID: msgID, Data: data})
	return result.Sequence, err
}

func (c *captureV2) PublishMessage(_ context.Context, publication bus.Publication) (bus.PublishResult, error) {
	publication.Data = bytes.Clone(publication.Data)
	c.publications = append(c.publications, publication)
	return bus.PublishResult{Sequence: uint64(len(c.publications))}, nil
}

func (c *captureV2) Consume(context.Context, bus.ConsumerSpec, bus.Handler) error {
	return nil
}

func (c *captureV2) Saturation(context.Context) (bus.Saturation, error) {
	return bus.Saturation{}, nil
}

// TestWFC2_OutboxCarriesHookHeaders pins the hook-age header carry-over of
// deferred outbox publications: an emit staged while handling a hook-path
// delivery keeps Aegis-Hook-At and Aegis-Hook-Source in the entry and the relay
// publishes them with the entry; entries of non-hook deliveries stay bare.
func TestWFC2_OutboxCarriesHookHeaders(t *testing.T) {
	const procedureText = `name: ticket
listen: {subject: aegis.link}
steps:
  - do: emit
    name: emitted
    key: '"ticket_created.SRE-12"'
    subject: aegis.ticket
    msg_id: '"ticket-created:SRE-12"'
    data: '{"link":"link.H"}'
`
	set := loadFiles(t, map[string]string{"ticket.yaml": procedureText})
	e, outbox := emitEnv(t, set)

	hooked := &hookedMessage{fakeMsg: &fakeMsg{r: e.r, data: []byte(`{}`), seq: 9},
		hookAt: "1764835200123", hookSource: "alertmanager"}
	if err := e.rn.RunBus(context.Background(), e.proc("ticket"), hooked); err != nil {
		t.Fatal(err)
	}
	entry := outbox.entries["ticket_created.SRE-12"]
	if entry.Headers[natsx.HookAtHeader] != "1764835200123" || entry.Headers[natsx.HookSourceHeader] != "alertmanager" {
		t.Fatalf("staged entry headers = %v, want the hook-age headers", entry.Headers)
	}

	// The relay publishes the staged headers with the entry. The entry is
	// staged through the production StoreOutbox on a revision-accurate store
	// (fakeStore entries always read revision 0), so the relay drives its own
	// staged -> ready -> published lifecycle.
	store := newMemoryOutboxStore()
	bus := &captureV2{}
	publisher := NewStoreOutbox(store, bus, nil)
	// The emit run already marked its entry ready through the fake outbox; the
	// relay under test stages its own copy from the staged state.
	entry.State = OutboxStaged
	if err := publisher.Stage(context.Background(), "ticket_created.SRE-12", entry); err != nil {
		t.Fatal(err)
	}
	if err := publisher.MarkReady(context.Background(), "ticket_created.SRE-12"); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Flush(context.Background(), "ticket_created.SRE-12"); err != nil {
		t.Fatal(err)
	}
	if len(bus.publications) != 1 {
		t.Fatalf("outbox publications = %d, want one", len(bus.publications))
	}
	published := bus.publications[0]
	if published.Subject != "aegis.ticket" || published.MsgID != "ticket-created:SRE-12" {
		t.Fatalf("publication = %+v", published)
	}
	if published.Headers[natsx.HookAtHeader] != "1764835200123" || published.Headers[natsx.HookSourceHeader] != "alertmanager" {
		t.Fatalf("published headers = %v, want the hook-age headers carried with the entry", published.Headers)
	}

	// A delivery without hook headers stages an entry that publishes bare.
	e2, outbox2 := emitEnv(t, set)
	if _, err := e2.run("ticket", `{}`, 10); err != nil {
		t.Fatal(err)
	}
	if headers := outbox2.entries["ticket_created.SRE-12"].Headers; len(headers) != 0 {
		t.Fatalf("non-hook entry staged headers %v, want none", headers)
	}
}

// memoryOutboxStore is the minimal revision-accurate store of the outbox
// staging path.
type memoryOutboxStore struct {
	mu       sync.Mutex
	entries  map[string]memoryOutboxValue
	revision uint64
}

type memoryOutboxValue struct {
	value    []byte
	revision uint64
}

func newMemoryOutboxStore() *memoryOutboxStore {
	return &memoryOutboxStore{entries: map[string]memoryOutboxValue{}}
}

func (s *memoryOutboxStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.revision++
	s.entries[key] = memoryOutboxValue{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *memoryOutboxStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Operation: store.OperationPut}, nil
}

func (s *memoryOutboxStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revision++
	s.entries[key] = memoryOutboxValue{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *memoryOutboxStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return 0, store.ErrNotFound
	}
	if entry.revision != revision {
		return 0, store.ErrRevision
	}
	s.revision++
	s.entries[key] = memoryOutboxValue{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *memoryOutboxStore) Delete(_ context.Context, key string, revision uint64) error {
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
	s.revision++
	return nil
}

func (s *memoryOutboxStore) List(context.Context, string) ([]store.Entry, error) {
	return nil, errors.New("zz: list is not used by the outbox staging path")
}

var _ bus.V2 = (*captureV2)(nil)
var _ store.Store = (*memoryOutboxStore)(nil)
