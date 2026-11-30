package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/store"
)

type fakeOutbox struct {
	r        *recorder
	entries  map[string]OutboxEntry
	calls    []string
	stageErr error
	readyErr error
	flushErr error
}

func newFakeOutbox() *fakeOutbox { return &fakeOutbox{entries: map[string]OutboxEntry{}} }

func (o *fakeOutbox) Stage(_ context.Context, key string, entry OutboxEntry) error {
	if o.r != nil {
		o.r.add("stage " + key)
	}
	o.calls = append(o.calls, "stage:"+key)
	if o.stageErr != nil {
		return o.stageErr
	}
	if _, exists := o.entries[key]; !exists {
		o.entries[key] = entry
	}
	return nil
}

func (o *fakeOutbox) MarkReady(_ context.Context, key string) error {
	o.calls = append(o.calls, "ready:"+key)
	if o.readyErr != nil {
		return o.readyErr
	}
	entry := o.entries[key]
	entry.State = OutboxReady
	o.entries[key] = entry
	return nil
}

func (o *fakeOutbox) Flush(_ context.Context, key string) error {
	o.calls = append(o.calls, "flush:"+key)
	return o.flushErr
}

func emitEnv(t *testing.T, set *procedure.Set) (*env, *fakeOutbox) {
	t.Helper()
	e := newEnv(t, set)
	outbox := newFakeOutbox()
	outbox.r = e.r
	e.rn = New(set, Deps{
		Records: e.records, Data: e.data, Bus: e.bus, YouTrack: e.yt,
		Logger: newLogger(e.logs), Outbox: outbox,
		Now: func() time.Time { return time.Date(2026, 11, 22, 10, 0, 0, 123456789, time.UTC) },
	})
	return e, outbox
}

func loadProcedureFailure(t *testing.T, text string) error {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "procedure.yaml"), []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := procedure.Load(dir)
	return err
}

const emitProcedure = `name: ticket
listen: {subject: aegis.link}
steps:
  - do: emit
    name: emitted
    key: '"ticket_created.SRE-12"'
    subject: aegis.ticket
    msg_id: '"ticket-created:SRE-12"'
    data: '{"link":"link.H","labels":{"small":"x","large":"REPLACE"}}'
    bound: {member: labels, value_max_bytes: 1024, total_max_bytes: 16384}
`

func TestPRC9CurrentStepSetAndEmit(t *testing.T) {
	t.Run("unknown step type and emit inside a loop are rejected", func(t *testing.T) {
		if err := loadProcedureFailure(t, "name: bad\nlisten: {subject: aegis.in.x}\nsteps:\n  - do: unknown\n"); !errors.Is(err, procedure.ErrInvalid) {
			t.Fatalf("unknown step: %v", err)
		}
		loop := strings.Replace(emitProcedure, "    name: emitted", "    name: emitted\n    for_each: '[1]'", 1)
		if err := loadProcedureFailure(t, loop); !errors.Is(err, procedure.ErrInvalid) || !strings.Contains(err.Error(), "for_each") {
			t.Fatalf("emit loop: %v", err)
		}
	})

	t.Run("closed emit arguments", func(t *testing.T) {
		cases := []string{
			strings.Replace(emitProcedure, "    bound:", "    unexpected: true\n    bound:", 1),
			strings.Replace(emitProcedure, "value_max_bytes: 1024", "value_max_bytes: 0", 1),
			strings.Replace(emitProcedure, "value_max_bytes: 1024", "value_max_bytes: 'size(\"x\")'", 1),
			strings.Replace(emitProcedure, "subject: aegis.ticket", "subject: other.ticket", 1),
			strings.Replace(emitProcedure, "    msg_id: '\"ticket-created:SRE-12\"'\n", "", 1),
		}
		for _, text := range cases {
			if err := loadProcedureFailure(t, text); !errors.Is(err, procedure.ErrInvalid) {
				t.Errorf("accepted invalid emit: %v", err)
			}
		}
	})

	t.Run("emit bounds labels and injects created_at", func(t *testing.T) {
		text := strings.Replace(emitProcedure, "REPLACE", strings.Repeat("x", 3<<10), 1)
		set := loadFiles(t, map[string]string{"ticket.yaml": text})
		e, outbox := emitEnv(t, set)
		if _, err := e.run("ticket", `{}`, 7); err != nil {
			t.Fatal(err)
		}
		entry := outbox.entries["ticket_created.SRE-12"]
		var data map[string]any
		if err := json.Unmarshal(entry.Data, &data); err != nil {
			t.Fatal(err)
		}
		labels := data["labels"].(map[string]any)
		if _, present := labels["large"]; present {
			t.Fatal("3 KiB label was not omitted")
		}
		if labels["small"] != "x" || data["labels_truncated"] != true || data["created_at"] != "2026-11-22T10:00:00.123Z" {
			t.Fatalf("stored data: %s", entry.Data)
		}
		if entry.CreatedAt != "2026-11-22T10:00:00.123Z" || entry.State != OutboxReady || entry.MsgID != "ticket-created:SRE-12" {
			t.Fatalf("entry: %+v", entry)
		}
	})

	t.Run("descending lexical trimming and exact value boundary", func(t *testing.T) {
		text := `name: trim
listen: {subject: aegis.in.x}
steps:
  - do: emit
    key: '"trim.one"'
    subject: aegis.trim
    msg_id: '"trim:one"'
    data: '{"labels":{"a":"AAAA","b":"BBBB","c":"CCCC","a_exact":"1234567890"},"keep":true}'
    bound: {member: labels, value_max_bytes: 12, total_max_bytes: 125}
`
		set := loadFiles(t, map[string]string{"trim.yaml": text})
		e, outbox := emitEnv(t, set)
		if _, err := e.run("trim", `{}`, 1); err != nil {
			t.Fatal(err)
		}
		var data map[string]any
		if err := json.Unmarshal(outbox.entries["trim.one"].Data, &data); err != nil {
			t.Fatal(err)
		}
		labels := data["labels"].(map[string]any)
		if _, present := labels["c"]; present {
			t.Error("lexically greatest label c was not removed first")
		}
		if _, present := labels["b"]; present {
			t.Error("lexically next label b was not removed to fit")
		}
		if _, present := labels["a_exact"]; !present {
			t.Error("value whose 12-byte JSON encoding equals the cap was removed")
		}
		if data["labels_truncated"] != true || data["created_at"] == nil {
			t.Fatalf("trim metadata: %v", data)
		}
	})

	t.Run("total byte cap accepts exact fit and trims one byte over", func(t *testing.T) {
		exact := map[string]any{"labels": map[string]any{"a": "x"}, "labels_truncated": false}
		encoded, err := json.Marshal(exact)
		if err != nil {
			t.Fatal(err)
		}
		bound := &procedure.EmitBound{Member: "labels", ValueMaxBytes: 100, TotalMaxBytes: int64(len(encoded))}
		if err := applyEmitBound(exact, bound, nil); err != nil {
			t.Fatalf("exact encoded fit rejected: %v", err)
		}
		if len(exact["labels"].(map[string]any)) != 1 || exact["labels_truncated"] != false {
			t.Fatalf("exact fit changed the labels: %v", exact)
		}
		over := map[string]any{"labels": map[string]any{"a": "x"}, "labels_truncated": false}
		bound.TotalMaxBytes--
		if err := applyEmitBound(over, bound, nil); err != nil {
			t.Fatalf("one-byte-over trim failed: %v", err)
		}
		if len(over["labels"].(map[string]any)) != 0 || over["labels_truncated"] != true {
			t.Fatalf("one-byte-over input was not trimmed: %v", over)
		}
	})

	t.Run("unboundable data fails before staging", func(t *testing.T) {
		text := `name: large
listen: {subject: aegis.in.x}
steps:
  - do: emit
    key: '"large.one"'
    subject: aegis.large
    msg_id: '"large:one"'
    data: '{"labels":{},"blob":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}'
    bound: {member: labels, value_max_bytes: 10, total_max_bytes: 40}
`
		set := loadFiles(t, map[string]string{"large.yaml": text})
		e, outbox := emitEnv(t, set)
		if _, err := e.run("large", `{}`, 1); err == nil || !strings.Contains(err.Error(), "total_max_bytes") {
			t.Fatalf("got %v", err)
		}
		if len(outbox.calls) != 0 {
			t.Fatalf("staged after bound failure: %v", outbox.calls)
		}
	})
}

func TestPRC10OrderedRunAndRestart(t *testing.T) {
	t.Run("successful emit is ready and flushed before acknowledgement", func(t *testing.T) {
		set := loadFiles(t, map[string]string{"ticket.yaml": strings.Replace(emitProcedure, "REPLACE", "x", 1)})
		e, outbox := emitEnv(t, set)
		_, err := e.run("ticket", `{}`, 7)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"stage:ticket_created.SRE-12", "ready:ticket_created.SRE-12", "flush:ticket_created.SRE-12"}
		if strings.Join(outbox.calls, ",") != strings.Join(want, ",") {
			t.Fatalf("calls: %v", outbox.calls)
		}
	})

	t.Run("post-commit flush failure defers without redelivery", func(t *testing.T) {
		set := loadFiles(t, map[string]string{"ticket.yaml": strings.Replace(emitProcedure, "REPLACE", "x", 1)})
		e, outbox := emitEnv(t, set)
		outbox.flushErr = errors.New("publish unavailable")
		_, err := e.run("ticket", `{}`, 7)
		if err != nil {
			t.Fatalf("flush failure failed the run: %v", err)
		}
		if !strings.Contains(e.logs.String(), "outbox flush deferred") || !strings.Contains(e.logs.String(), "publish unavailable") {
			t.Fatalf("logs: %s", e.logs.String())
		}
	})

	t.Run("ready failure is also nonfatal and skips only publication", func(t *testing.T) {
		set := loadFiles(t, map[string]string{"ticket.yaml": strings.Replace(emitProcedure, "REPLACE", "x", 1)})
		e, outbox := emitEnv(t, set)
		outbox.readyErr = errors.New("revision conflict")
		_, err := e.run("ticket", `{}`, 7)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(strings.Join(outbox.calls, ","), "flush:") {
			t.Fatalf("flushed after ready failure: %v", outbox.calls)
		}
	})

	t.Run("failure after a write restarts the complete procedure", func(t *testing.T) {
		text := `name: retry
listen: {subject: aegis.in.x}
require:
  - that: input.data.ok
    error: '"bad payload"'
steps:
  - do: store_put
    store: data
    mode: create_or_keep
    key: '"same.domain.key"'
    value: '{"written":true}'
  - do: publish_event
    subject: aegis.retry
    raw: '"first attempt reaches this step"'
`
		set := loadFiles(t, map[string]string{"retry.yaml": text})
		e := newEnv(t, set)
		e.bus.err = errors.New("retry requested")
		for i := 0; i < 2; i++ {
			if _, err := e.run("retry", `{"ok":true}`, 7); err == nil {
				t.Fatal("publication failure did not request redelivery")
			}
		}
		events := e.r.events()
		if len(events) < 8 || events[1] != "create data same.domain.key" || events[5] != "create data same.domain.key" {
			t.Fatalf("second run did not restart at the first step: %v", events)
		}
		if got, _ := e.data.value("same.domain.key"); got != `{"written":true}` {
			t.Fatalf("domain idempotency changed the first write: %q", got)
		}
	})

	t.Run("redelivery keeps the first staged creation time and fixed publication", func(t *testing.T) {
		text := strings.Replace(emitProcedure, "REPLACE", "x", 1) + "  - do: publish_event\n    subject: aegis.retry\n    raw: '\"after emit\"'\n"
		set := loadFiles(t, map[string]string{"ticket.yaml": text})
		e := newEnv(t, set)
		memory := &firstRevisionStore{newFakeStore("outbox", e.r)}
		outbox := NewStoreOutbox(memory, e.bus, newLogger(e.logs))
		now := time.Date(2026, 11, 22, 10, 0, 0, 123456789, time.UTC)
		e.rn = New(set, Deps{Records: e.records, Data: e.data, Bus: e.bus, Logger: newLogger(e.logs), Outbox: outbox, Now: func() time.Time { return now }})
		e.bus.err = errors.New("retry requested")
		if _, err := e.run("ticket", `{}`, 7); err == nil {
			t.Fatal("failure after staging did not request redelivery")
		}
		stored, err := memory.Get(context.Background(), "ticket_created.SRE-12")
		if err != nil {
			t.Fatal(err)
		}
		var first OutboxEntry
		if err := json.Unmarshal(stored.Value, &first); err != nil {
			t.Fatal(err)
		}
		if first.CreatedAt != "2026-11-22T10:00:00.123Z" || first.State != OutboxStaged || !strings.Contains(string(first.Data), `"created_at":"2026-11-22T10:00:00.123Z"`) {
			t.Fatalf("first staged entry: %+v, data=%s", first, first.Data)
		}

		now = now.Add(time.Hour)
		e.bus.err = nil
		if _, err := e.run("ticket", `{}`, 7); err != nil {
			t.Fatal(err)
		}
		published := e.bus.published()
		if len(published) != 2 || published[1].id != "ticket-created:SRE-12" {
			t.Fatalf("fixed-ID publication: %+v", published)
		}
		if !strings.Contains(published[1].data, `"created_at":"2026-11-22T10:00:00.123Z"`) || strings.Contains(published[1].data, "11:00:00") {
			t.Fatalf("replay changed first creation time: %s", published[1].data)
		}
		if _, err := memory.Get(context.Background(), "ticket_created.SRE-12"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("flushed replay entry was not deleted: %v", err)
		}
	})
}

func TestPRC14EventPublication(t *testing.T) {
	t.Run("raw event bytes and acknowledged sequence", func(t *testing.T) {
		text := `name: raw
listen: {subject: aegis.in.x}
steps:
  - do: publish_event
    name: sequence
    subject: aegis.raw
    raw: input.raw
  - do: assert
    checks:
      - that: sequence == 101
        error: '"wrong sequence"'
`
		set := loadFiles(t, map[string]string{"raw.yaml": text})
		e := newEnv(t, set)
		payload := "{\"z\":1, \"raw\":  [true,null]}\n"
		if _, err := e.run("raw", payload, 7); err != nil {
			t.Fatal(err)
		}
		published := e.bus.published()
		if len(published) != 1 || published[0].data != payload || published[0].id != "raw:7" {
			t.Fatalf("publication: %+v", published)
		}
	})

	t.Run("loop message ids include the index", func(t *testing.T) {
		text := `name: raw
listen: {subject: aegis.in.x}
steps:
  - do: publish_event
    subject: aegis.raw
    raw: '"x"'
    for_each: input.data
`
		set := loadFiles(t, map[string]string{"raw.yaml": text})
		e := newEnv(t, set)
		if _, err := e.run("raw", `[0,1,2]`, 7); err != nil {
			t.Fatal(err)
		}
		published := e.bus.published()
		for i, want := range []string{"raw:7:0", "raw:7:1", "raw:7:2"} {
			if published[i].id != want || published[i].data != "x" {
				t.Errorf("publication %d: %+v", i, published[i])
			}
		}
	})

	t.Run("one publish_event and emit load together", func(t *testing.T) {
		text := strings.Replace(emitProcedure, "steps:", "steps:\n  - do: publish_event\n    subject: aegis.youtrack\n    raw: input.raw", 1)
		set := loadFiles(t, map[string]string{"ticket.yaml": strings.Replace(text, "REPLACE", "x", 1)})
		if got := len(set.Procedure("ticket").Publishes); got != 2 {
			t.Fatalf("publish_event and emit were not both retained: %d", got)
		}
	})
}

func TestPRC18RuntimeHTTPRetirement(t *testing.T) {
	set := &procedure.Set{}
	eventBus := &fakeBus{r: &recorder{}}
	runner := NewHost(set, Deps{Bus: eventBus})
	handler := runner.HTTPHandler(&procedure.Procedure{Name: "youtrack", HTTPPath: "/v1/youtrack"})
	for _, test := range []struct {
		name string
		size int
	}{{"YouTrack callback after v2", 16}, {"Body exceeds trigger limit", MaxBody + 1}} {
		t.Run(test.name, func(t *testing.T) {
			body := bytes.Repeat([]byte{' '}, test.size)
			req := httptest.NewRequest("POST", "/v1/youtrack", bytes.NewReader(body))
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			if response.Code != 404 {
				t.Errorf("body %d received status %d", test.size, response.Code)
			}
			if len(eventBus.published()) != 0 {
				t.Fatal("retired HTTP request executed a procedure and published an event")
			}
		})
	}
}

type extendedFakeBus struct {
	*fakeBus
	trace bus.TraceContext
}

func (b *extendedFakeBus) PublishMessage(_ context.Context, publication bus.Publication) (bus.PublishResult, error) {
	b.trace = publication.Trace
	sequence, err := b.Publish(context.Background(), publication.Subject, publication.MsgID, publication.Data)
	return bus.PublishResult{Sequence: sequence}, err
}

func (b *extendedFakeBus) Saturation(context.Context) (bus.Saturation, error) {
	return bus.Saturation{}, nil
}

type firstRevisionStore struct{ *fakeStore }

func (s *firstRevisionStore) Get(ctx context.Context, key string) (store.Entry, error) {
	entry, err := s.fakeStore.Get(ctx, key)
	entry.Revision = 1
	return entry, err
}

func TestStoreOutboxReplayCASAndTrace(t *testing.T) {
	recorder := &recorder{}
	memory := &firstRevisionStore{newFakeStore("outbox", recorder)}
	eventBus := &extendedFakeBus{fakeBus: &fakeBus{r: recorder}}
	outbox := NewStoreOutbox(memory, eventBus, newLogger(&logBuf{}))
	entry := OutboxEntry{
		Subject: "aegis.ticket", MsgID: "ticket-created:SRE-12", Data: json.RawMessage(`{"ticket":"SRE-12"}`),
		CreatedAt: "2026-11-22T10:00:00.000Z", State: OutboxStaged,
		Traceparent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01", Tracestate: "vendor=value",
	}
	if err := outbox.Stage(context.Background(), "ticket_created.SRE-12", entry); err != nil {
		t.Fatal(err)
	}
	replay := entry
	replay.Data = json.RawMessage(`{"changed":true}`)
	if err := outbox.Stage(context.Background(), "ticket_created.SRE-12", replay); err != nil {
		t.Fatal(err)
	}
	if err := outbox.MarkReady(context.Background(), "ticket_created.SRE-12"); err != nil {
		t.Fatal(err)
	}
	if err := outbox.MarkReady(context.Background(), "ticket_created.SRE-12"); err != nil {
		t.Fatal(err)
	}
	if err := outbox.Flush(context.Background(), "ticket_created.SRE-12"); err != nil {
		t.Fatal(err)
	}
	if _, err := memory.Get(context.Background(), "ticket_created.SRE-12"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("published entry was not deleted: %v", err)
	}
	published := eventBus.published()
	if len(published) != 1 || published[0].id != entry.MsgID || published[0].data != `{"ticket":"SRE-12"}` {
		t.Fatalf("publication: %+v", published)
	}
	if eventBus.trace.Traceparent != entry.Traceparent || eventBus.trace.Tracestate != entry.Tracestate {
		t.Fatalf("trace was not retained: %+v", eventBus.trace)
	}
}
