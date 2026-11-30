package closure_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/runner"
	"github.com/askripe/aegis/internal/store"
)

type orderedMessage struct {
	subject string
	data    []byte
}

func (m orderedMessage) Subject() string                  { return m.subject }
func (m orderedMessage) Data() []byte                     { return m.data }
func (m orderedMessage) Seq() uint64                      { return 1 }
func (m orderedMessage) NumDelivered() uint64             { return 1 }
func (m orderedMessage) InProgress(context.Context) error { return nil }

type orderedStore struct {
	*memoryStore
	ops *[]string
}

func (s orderedStore) Get(ctx context.Context, key string) (store.Entry, error) {
	*s.ops = append(*s.ops, "get:"+key)
	return s.memoryStore.Get(ctx, key)
}

func (s orderedStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	*s.ops = append(*s.ops, "put:"+key)
	return s.memoryStore.Put(ctx, key, value)
}

type orderedOutbox struct {
	ops       *[]string
	entries   map[string]runner.OutboxEntry
	events    []runner.OutboxEntry
	failStage bool
}

func (o *orderedOutbox) Stage(_ context.Context, key string, entry runner.OutboxEntry) error {
	*o.ops = append(*o.ops, "stage:"+key)
	if o.failStage {
		return errInjected
	}
	if _, exists := o.entries[key]; !exists {
		o.entries[key] = entry
	}
	return nil
}

func (o *orderedOutbox) MarkReady(_ context.Context, key string) error {
	*o.ops = append(*o.ops, "ready:"+key)
	entry, exists := o.entries[key]
	if !exists {
		return errors.New("staged entry is absent")
	}
	entry.State = runner.OutboxReady
	o.entries[key] = entry
	return nil
}

func (o *orderedOutbox) Flush(_ context.Context, key string) error {
	*o.ops = append(*o.ops, "flush:"+key)
	entry, exists := o.entries[key]
	if !exists || entry.State != runner.OutboxReady {
		return errors.New("entry is not ready")
	}
	o.events = append(o.events, entry)
	return nil
}

type orderedClosure struct {
	handler func(context.Context, orderedMessage) error
	store   orderedStore
	outbox  *orderedOutbox
	ops     []string
}

func newOrderedClosure(t *testing.T) *orderedClosure {
	t.Helper()
	set, err := procedure.Load("../../../procedures/now")
	if err != nil {
		t.Fatalf("load v1 procedures: %v", err)
	}
	proc := set.Procedure("closure")
	if proc == nil {
		t.Fatal("v1 closure procedure is absent")
	}
	fixture := &orderedClosure{outbox: &orderedOutbox{entries: map[string]runner.OutboxEntry{}}}
	fixture.store = orderedStore{memoryStore: newMemoryStore(), ops: &fixture.ops}
	fixture.outbox.ops = &fixture.ops
	now := time.Date(2026, time.November, 24, 2, 3, 4, 5_000_000, time.UTC)
	base := runner.New(set, runner.Deps{
		Data: fixture.store, Outbox: fixture.outbox,
		Logger: slog.New(slog.DiscardHandler), Now: func() time.Time { return now },
	})
	handler := base.BusHandler(proc)
	fixture.handler = func(ctx context.Context, message orderedMessage) error {
		return handler(ctx, message)
	}
	return fixture
}

func (f *orderedClosure) seed(t *testing.T) {
	t.Helper()
	f.store.seed(t, "ticket.T1", map[string]any{"link": "link.H"})
	f.store.seed(t, "link.H", map[string]any{"state": "open", "ticket": "T1", "episode": "7"})
	f.ops = nil
}

func (f *orderedClosure) run(payload string) error {
	return f.handler(context.Background(), orderedMessage{subject: "aegis.youtrack", data: []byte(payload)})
}

func TestV1GuardedTicketClosedEmit(t *testing.T) {
	t.Run("stages before exactly one close and flushes after it", func(t *testing.T) {
		f := newOrderedClosure(t)
		f.seed(t)
		if err := f.run(`{"issue":"T1","resolved":true}`); err != nil {
			t.Fatalf("ordered closure: %v", err)
		}
		want := []string{"get:ticket.T1", "get:link.H", "stage:ticket_closed.T1.7", "put:link.H", "ready:ticket_closed.T1.7", "flush:ticket_closed.T1.7"}
		if strings.Join(f.ops, ",") != strings.Join(want, ",") {
			t.Fatalf("operation order = %#v, want %#v", f.ops, want)
		}
		entry, err := f.store.Get(context.Background(), "link.H")
		if err != nil {
			t.Fatal(err)
		}
		var link map[string]any
		if err := json.Unmarshal(entry.Value, &link); err != nil {
			t.Fatal(err)
		}
		if len(link) != 3 || link["state"] != "closed" || link["ticket"] != "T1" || link["episode"] != "7" {
			t.Fatalf("closed v1 link = %#v", link)
		}
		staged := f.outbox.entries["ticket_closed.T1.7"]
		if staged.Subject != "aegis.ticket.closed" || staged.MsgID != "ticket-closed:T1:7" {
			t.Fatalf("outbox identity = %#v", staged)
		}
		if staged.Guard == nil || staged.Guard.Store != "data" || staged.Guard.Key != "link.H" || staged.Guard.Member != "state" || staged.Guard.Equals != "closed" {
			t.Fatalf("outbox guard = %#v", staged.Guard)
		}
		var event map[string]any
		if err := json.Unmarshal(staged.Data, &event); err != nil {
			t.Fatal(err)
		}
		if event["schema_version"] != float64(1) || event["ticket"] != "T1" || event["link"] != "link.H" || event["episode"] != "7" || event["created_at"] != "2026-11-24T02:03:04.005Z" {
			t.Fatalf("ticket-closed event = %#v", event)
		}
		if len(f.outbox.events) != 1 {
			t.Fatalf("published %d ticket-closed events", len(f.outbox.events))
		}
	})

	t.Run("redelivery after success does not rewrite or publish again", func(t *testing.T) {
		f := newOrderedClosure(t)
		f.seed(t)
		if err := f.run(`{"issue":"T1","resolved":true}`); err != nil {
			t.Fatalf("first ordered closure: %v", err)
		}
		before, err := f.store.Get(context.Background(), "link.H")
		if err != nil {
			t.Fatal(err)
		}
		f.ops = nil
		if err := f.run(`{"issue":"T1","resolved":true}`); err != nil {
			t.Fatalf("redelivered ordered closure: %v", err)
		}
		after, err := f.store.Get(context.Background(), "link.H")
		if err != nil {
			t.Fatal(err)
		}
		if after.Revision != before.Revision || len(f.outbox.events) != 1 {
			t.Fatalf("redelivery rewrote the link or repeated TEV-6: revisions %d/%d, events %d", before.Revision, after.Revision, len(f.outbox.events))
		}
		for _, op := range f.ops {
			if strings.HasPrefix(op, "put:") || strings.HasPrefix(op, "stage:") || strings.HasPrefix(op, "ready:") || strings.HasPrefix(op, "flush:") {
				t.Fatalf("redelivery repeated a write or outbox action: %#v", f.ops)
			}
		}
	})

	t.Run("outbox failure prevents link write", func(t *testing.T) {
		f := newOrderedClosure(t)
		f.seed(t)
		f.outbox.failStage = true
		if err := f.run(`{"issue":"T1","resolved":true}`); err == nil {
			t.Fatal("outbox staging failure was acknowledged")
		}
		for _, op := range f.ops {
			if strings.HasPrefix(op, "put:") || strings.HasPrefix(op, "ready:") || strings.HasPrefix(op, "flush:") {
				t.Fatalf("operation followed failed stage: %#v", f.ops)
			}
		}
		entry, err := f.store.Get(context.Background(), "link.H")
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(entry.Value), `"state":"open"`) {
			t.Fatalf("link changed after stage failure: %s", entry.Value)
		}
	})

	t.Run("close failure leaves false-guard staged entry unpublished", func(t *testing.T) {
		f := newOrderedClosure(t)
		f.seed(t)
		f.store.failNextPut = true
		if err := f.run(`{"issue":"T1","resolved":true}`); err == nil {
			t.Fatal("close-write failure was acknowledged")
		}
		if len(f.outbox.events) != 0 {
			t.Fatal("staged entry was published while its guard was false")
		}
		entry, err := f.store.Get(context.Background(), "link.H")
		if err != nil {
			t.Fatal(err)
		}
		var link map[string]any
		if err := json.Unmarshal(entry.Value, &link); err != nil {
			t.Fatal(err)
		}
		guard := f.outbox.entries["ticket_closed.T1.7"].Guard
		if guard == nil || link[guard.Member] == guard.Equals {
			t.Fatalf("guard unexpectedly holds after failed close: link=%#v guard=%#v", link, guard)
		}
		for _, op := range f.ops {
			if strings.HasPrefix(op, "ready:") || strings.HasPrefix(op, "flush:") {
				t.Fatalf("failed run marked or flushed outbox: %#v", f.ops)
			}
		}
	})

	t.Run("retry after close failure recovers the same staged entry", func(t *testing.T) {
		f := newOrderedClosure(t)
		f.seed(t)
		f.store.failNextPut = true
		if err := f.run(`{"issue":"T1","resolved":true}`); err == nil {
			t.Fatal("initial close-write failure was acknowledged")
		}
		f.ops = nil
		if err := f.run(`{"issue":"T1","resolved":true}`); err != nil {
			t.Fatalf("retry after close failure: %v", err)
		}
		gotOps := append([]string(nil), f.ops...)
		if len(f.outbox.entries) != 1 || len(f.outbox.events) != 1 {
			t.Fatalf("retry duplicated or lost outbox data: entries=%d events=%d", len(f.outbox.entries), len(f.outbox.events))
		}
		entry, err := f.store.Get(context.Background(), "link.H")
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(entry.Value), `"state":"closed"`) {
			t.Fatalf("retry did not close the link: %s", entry.Value)
		}
		want := []string{"get:ticket.T1", "get:link.H", "stage:ticket_closed.T1.7", "put:link.H", "ready:ticket_closed.T1.7", "flush:ticket_closed.T1.7"}
		if strings.Join(gotOps, ",") != strings.Join(want, ",") {
			t.Fatalf("retry operation order = %#v, want %#v", gotOps, want)
		}
	})

	t.Run("malformed payload emits nothing", func(t *testing.T) {
		f := newOrderedClosure(t)
		if err := f.run(`"resolved"`); err == nil {
			t.Fatal("malformed payload was acknowledged")
		}
		if len(f.outbox.entries) != 0 || len(f.outbox.events) != 0 {
			t.Fatal("malformed payload produced outbox data or an event")
		}
	})

	for _, tc := range []struct {
		name    string
		payload string
		link    map[string]any
		noIndex bool
	}{
		{name: "not resolved", payload: `{"issue":"T1","resolved":false}`},
		{name: "no index", payload: `{"issue":"T1","resolved":true}`, noIndex: true},
		{name: "no link", payload: `{"issue":"T1","resolved":true}`, link: nil},
		{name: "no ticket", payload: `{"issue":"T1","resolved":true}`, link: map[string]any{"state": "open", "episode": "7"}},
		{name: "other ticket", payload: `{"issue":"T1","resolved":true}`, link: map[string]any{"state": "open", "ticket": "T2", "episode": "7"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newOrderedClosure(t)
			if !tc.noIndex {
				f.store.seed(t, "ticket.T1", map[string]any{"link": "link.H"})
			}
			if tc.link != nil || tc.name == "not resolved" {
				link := tc.link
				if link == nil {
					link = map[string]any{"state": "open", "ticket": "T1", "episode": "7"}
				}
				f.store.seed(t, "link.H", link)
			}
			f.ops = nil
			if err := f.run(tc.payload); err != nil {
				t.Fatalf("skip case failed: %v", err)
			}
			if len(f.outbox.entries) != 0 || len(f.outbox.events) != 0 {
				t.Fatalf("skip case emitted outbox/event: entries=%#v events=%#v", f.outbox.entries, f.outbox.events)
			}
		})
	}
}
