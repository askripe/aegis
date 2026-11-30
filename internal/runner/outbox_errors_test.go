package runner

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/procedure"
)

func TestStoreOutboxValidationAndFailurePaths(t *testing.T) {
	valid := OutboxEntry{Subject: "aegis.x", MsgID: "x:1", Data: json.RawMessage(`{"x":1}`), CreatedAt: "2026-11-22T10:00:00.000Z", State: OutboxStaged}
	t.Run("missing dependencies", func(t *testing.T) {
		var outbox *StoreOutbox
		if err := outbox.Stage(context.Background(), "kind.x", valid); err == nil {
			t.Error("nil outbox staged")
		}
		if err := outbox.MarkReady(context.Background(), "kind.x"); err == nil {
			t.Error("nil outbox marked ready")
		}
		if err := outbox.Flush(context.Background(), "kind.x"); err == nil {
			t.Error("nil outbox flushed")
		}
	})

	t.Run("stage rejects malformed entries", func(t *testing.T) {
		memory := &firstRevisionStore{newFakeStore("outbox", &recorder{})}
		outbox := NewStoreOutbox(memory, &fakeBus{r: &recorder{}}, nil)
		for _, test := range []struct {
			name  string
			key   string
			entry OutboxEntry
		}{
			{"empty key", "", valid},
			{"key without kind and id", "unqualified", valid},
			{"empty message id", "kind.x", func() OutboxEntry { e := valid; e.MsgID = ""; return e }()},
			{"bad subject", "kind.x", func() OutboxEntry { e := valid; e.Subject = "other.x"; return e }()},
			{"bad data", "kind.x", func() OutboxEntry { e := valid; e.Data = json.RawMessage(`{"x":`); return e }()},
			{"empty time", "kind.x", func() OutboxEntry { e := valid; e.CreatedAt = ""; return e }()},
			{"bad time", "kind.x", func() OutboxEntry { e := valid; e.CreatedAt = "yesterday"; return e }()},
			{"offset time", "kind.x", func() OutboxEntry { e := valid; e.CreatedAt = "2026-11-22T11:00:00.000+01:00"; return e }()},
			{"sub-millisecond time", "kind.x", func() OutboxEntry { e := valid; e.CreatedAt = "2026-11-22T10:00:00.000001Z"; return e }()},
			{"empty subject suffix", "kind.x", func() OutboxEntry { e := valid; e.Subject = "aegis."; return e }()},
			{"wrong guard store", "kind.x", func() OutboxEntry {
				e := valid
				e.Guard = &OutboxGuard{Store: procedure.StoreRecords, Key: "link.H", Member: "state", Equals: "closed"}
				return e
			}()},
			{"empty guard key", "kind.x", func() OutboxEntry {
				e := valid
				e.Guard = &OutboxGuard{Store: procedure.StoreData, Member: "state", Equals: "closed"}
				return e
			}()},
			{"ready state", "kind.x", func() OutboxEntry { e := valid; e.State = OutboxReady; return e }()},
		} {
			t.Run(test.name, func(t *testing.T) {
				if err := outbox.Stage(context.Background(), test.key, test.entry); err == nil {
					t.Error("malformed entry accepted")
				}
			})
		}
	})

	t.Run("staged and orphaned entries cannot flush", func(t *testing.T) {
		memory := &firstRevisionStore{newFakeStore("outbox", &recorder{})}
		outbox := NewStoreOutbox(memory, &fakeBus{r: &recorder{}}, nil)
		if err := outbox.Stage(context.Background(), "kind.x", valid); err != nil {
			t.Fatal(err)
		}
		if err := outbox.Flush(context.Background(), "kind.x"); err == nil {
			t.Error("staged entry flushed")
		}
		memory.set("orphan", `{"subject":"aegis.x","msg_id":"x:1","data":null,"guard":null,"created_at":"2026-11-22T10:00:00.000Z","state":"orphaned"}`)
		if err := outbox.MarkReady(context.Background(), "orphan"); err == nil {
			t.Error("orphaned entry became ready")
		}
	})

	t.Run("missing bus and publication failure retain the entry", func(t *testing.T) {
		memory := &firstRevisionStore{newFakeStore("outbox", &recorder{})}
		outbox := NewStoreOutbox(memory, nil, nil)
		if err := outbox.Stage(context.Background(), "kind.x", valid); err != nil {
			t.Fatal(err)
		}
		if err := outbox.MarkReady(context.Background(), "kind.x"); err != nil {
			t.Fatal(err)
		}
		if err := outbox.Flush(context.Background(), "kind.x"); err == nil {
			t.Error("missing bus flushed")
		}
		if _, err := memory.Get(context.Background(), "kind.x"); err != nil {
			t.Fatalf("entry lost after missing bus: %v", err)
		}
	})

	t.Run("delete failure follows acknowledged publication", func(t *testing.T) {
		recorder := &recorder{}
		memory := &firstRevisionStore{newFakeStore("outbox", recorder)}
		memory.err["delete kind.x"] = errors.New("revision conflict")
		eventBus := &fakeBus{r: recorder}
		outbox := NewStoreOutbox(memory, eventBus, nil)
		if err := outbox.Stage(context.Background(), "kind.x", valid); err != nil {
			t.Fatal(err)
		}
		if err := outbox.MarkReady(context.Background(), "kind.x"); err != nil {
			t.Fatal(err)
		}
		if err := outbox.Flush(context.Background(), "kind.x"); err == nil || !strings.Contains(err.Error(), "revision conflict") {
			t.Fatalf("delete error: %v", err)
		}
		if len(eventBus.published()) != 1 {
			t.Fatal("acknowledged publication did not precede deletion")
		}
	})

	t.Run("malformed and trailing stored JSON is rejected", func(t *testing.T) {
		memory := &firstRevisionStore{newFakeStore("outbox", &recorder{})}
		outbox := NewStoreOutbox(memory, &fakeBus{r: &recorder{}}, nil)
		for _, value := range []string{`{"state":`, `{"state":"ready"} {}`, `{"state":"ready"} trailing`} {
			memory.set("bad", value)
			if err := outbox.MarkReady(context.Background(), "bad"); err == nil {
				t.Errorf("accepted stored value %q", value)
			}
		}
	})
}

func TestEmitGuardProgressAndConfigurationErrors(t *testing.T) {
	t.Run("guard is persisted and progress precedes staging", func(t *testing.T) {
		text := `name: guarded
listen: {subject: aegis.in.x}
steps:
  - do: emit
    key: '"guarded.one"'
    subject: aegis.guarded
    msg_id: '"guarded:one"'
    data: '{"value":true}'
    guard: {key: '"link.H"', member: '"state"', equals: '"closed"'}
    in_progress: '"progress failed: " + cause'
`
		set := loadFiles(t, map[string]string{"guarded.yaml": text})
		e, outbox := emitEnv(t, set)
		_, err := e.run("guarded", `{}`, 1)
		if err != nil {
			t.Fatal(err)
		}
		guard := outbox.entries["guarded.one"].Guard
		if guard == nil || guard.Store != procedure.StoreData || guard.Key != "link.H" || guard.Member != "state" || guard.Equals != "closed" {
			t.Fatalf("guard: %+v", guard)
		}
		events := e.r.events()
		if len(events) < 2 || events[0] != "inprogress" || events[1] != "stage guarded.one" {
			t.Fatalf("progress/stage order: %v", events)
		}
	})

	t.Run("missing outbox fails the emit step", func(t *testing.T) {
		set := loadFiles(t, map[string]string{"ticket.yaml": strings.Replace(emitProcedure, "REPLACE", "x", 1)})
		e := newEnv(t, set)
		e.rn = New(set, Deps{Records: e.records, Data: e.data, Bus: e.bus, Logger: newLogger(e.logs)})
		if _, err := e.run("ticket", `{}`, 1); err == nil || !strings.Contains(err.Error(), "no outbox") {
			t.Fatalf("got %v", err)
		}
	})

	t.Run("progress failure prevents staging", func(t *testing.T) {
		set := loadFiles(t, map[string]string{"ticket.yaml": strings.Replace(emitProcedure, "REPLACE", "x", 1)})
		e, outbox := emitEnv(t, set)
		msg := &fakeMsg{r: e.r, data: []byte(`{}`), seq: 1, failAt: 1, failErr: errors.New("progress refused")}
		if err := e.rn.RunBus(context.Background(), e.proc("ticket"), msg); err == nil {
			t.Fatal("progress failure did not fail the step")
		}
		if len(outbox.calls) != 0 {
			t.Fatalf("staged after progress failure: %v", outbox.calls)
		}
	})
}

func TestEmitBoundNegativeShapes(t *testing.T) {
	for _, value := range []any{
		"not an object",
		map[string]any{},
		map[string]any{"labels": "not an object"},
	} {
		bound := &procedure.EmitBound{Member: "labels", ValueMaxBytes: 10, TotalMaxBytes: 100}
		if err := applyEmitBound(value, bound, nil); err == nil {
			t.Errorf("accepted bound shape %#v", value)
		}
	}
	object := map[string]any{"labels": map[string]any{"a": "x"}}
	bound := &procedure.EmitBound{Member: "labels", ValueMaxBytes: 10, TotalMaxBytes: 100}
	if err := applyEmitBound(object, bound, nil); err != nil {
		t.Fatal(err)
	}
	if object["labels_truncated"] != false {
		t.Fatalf("untruncated bound set the wrong marker: %v", object)
	}
}
