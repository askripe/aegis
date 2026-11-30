package closure_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

const linkProcessPath = "../../../procedures/processes/link.yaml"

type linkedProcess struct {
	engine    *effectrt.Engine
	data      *memoryStore
	publisher *capturePublisher
	scheduler *captureScheduler
	clock     *time.Time
	logs      *bytes.Buffer
}

func newLinkedProcess(t *testing.T, data *memoryStore, clock *time.Time) *linkedProcess {
	t.Helper()
	def, err := effectrt.ParseDefinition(readOwnedFile(t, linkProcessPath), linkProcessPath)
	if err != nil {
		t.Fatalf("parse link definition: %v", err)
	}
	def.Settings = map[string]any{"compact_membership": false}
	def.SettingsRevision = "test-link-settings"
	publisher := &capturePublisher{}
	scheduler := newCaptureScheduler()
	logs := &bytes.Buffer{}
	engine, err := effectrt.New(def, effectrt.Dependencies{
		Proc: newMemoryStore(), Data: data, Catalog: newMemoryStore(),
		Publisher: publisher, Scheduler: scheduler,
		Clock:  func() time.Time { return *clock },
		Logger: slog.New(slog.NewJSONHandler(logs, nil)),
	})
	if err != nil {
		t.Fatalf("new link engine: %v", err)
	}
	return &linkedProcess{engine: engine, data: data, publisher: publisher, scheduler: scheduler, clock: clock, logs: logs}
}

func (l *linkedProcess) seedOpen(t *testing.T, hash, ticket, episode string) {
	t.Helper()
	record := effectrt.Record{
		Type: "link", PID: effectrt.ProcessID("link", hash), Key: hash,
		Status: "running", State: "open",
		Data: map[string]any{
			"link": "link." + hash, "episode": episode, "ticket": ticket,
			"opened_seq": 42, "last_seq": 42, "members": 1,
		},
		StartAt: *l.clock, Slots: map[string]*effectrt.Slot{}, Timers: map[string]*effectrt.Timer{},
		Pending: []effectrt.PendingItem{}, EventIDs: []string{},
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.data.Create(context.Background(), "link."+hash, raw); err != nil {
		t.Fatalf("seed link.%s: %v", hash, err)
	}
}

func (l *linkedProcess) delivery(t *testing.T, publication effectrt.Publication) effectrt.Delivery {
	t.Helper()
	// The forward step is delivered verbatim: a close carrying op is a group
	// step of EFR-28 (LNM-8), and link holds TEV-6 until commit {op} (LNM-17).
	return effectrt.Delivery{
		Type: "link", Subject: "aegis.sig.link", Data: publication.Data,
		MsgID: publication.MsgID, StreamTime: *l.clock,
	}
}

func (l *linkedProcess) deliver(t *testing.T, publication effectrt.Publication) {
	t.Helper()
	if err := l.engine.Handle(context.Background(), l.delivery(t, publication)); err != nil {
		t.Fatalf("link delivery %s: %v", publication.MsgID, err)
	}
}

func (l *linkedProcess) record(t *testing.T, hash string) effectrt.Record {
	t.Helper()
	entry, err := l.data.Get(context.Background(), "link."+hash)
	if err != nil {
		t.Fatalf("read link.%s: %v", hash, err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	return record
}

func (h *closureHarness) serveLinkedClose(t *testing.T, links *linkedProcess, publication effectrt.Publication) {
	t.Helper()
	request := decodeObject(t, publication.Data)
	links.deliver(t, publication)
	if links.publisher.count("aegis.sig.closure") == 0 {
		t.Fatalf("link gave no close answer; record = %#v; logs = %s", links.record(t, request["key"].(string)), links.logs.String())
	}
	answerPublication := links.publisher.pop(t, "aegis.sig.closure")
	h.deliver(t, "aegis.sig.closure", answerPublication.MsgID, json.RawMessage(answerPublication.Data))
}

// requireLinkGroupSignal asserts the runtime's commit/undo control signal
// (EFR-28 rules 3-4, LNM-17): it is routed to link H by key, names the verb,
// comes from closure and carries the operation id.
func requireLinkGroupSignal(t *testing.T, publication effectrt.Publication, signal, hash string) {
	t.Helper()
	payload := decodeObject(t, publication.Data)
	op, _ := payload["op"].(string)
	if payload["signal"] != signal || payload["from"] != "closure" || payload["key"] != hash || op == "" {
		t.Fatalf("%s control signal for %s = %#v", signal, hash, payload)
	}
	if !strings.HasSuffix(publication.MsgID, ":"+signal) {
		t.Fatalf("%s control signal id = %s", signal, publication.MsgID)
	}
}

func (h *closureHarness) serveLinkedCommit(t *testing.T, links *linkedProcess, publication effectrt.Publication, hash string) {
	t.Helper()
	requireLinkGroupSignal(t, publication, "commit", hash)
	links.deliver(t, publication)
}

func (h *closureHarness) serveLinkedUndo(t *testing.T, links *linkedProcess, publication effectrt.Publication, hash string) {
	t.Helper()
	requireLinkGroupSignal(t, publication, "undo", hash)
	links.deliver(t, publication)
	answerPublication := links.publisher.pop(t, "aegis.sig.closure")
	h.deliver(t, "aegis.sig.closure", answerPublication.MsgID, json.RawMessage(answerPublication.Data))
}

func requireLinkState(t *testing.T, links *linkedProcess, hash, state, ticket, episode string) {
	t.Helper()
	record := links.record(t, hash)
	if record.State != state || record.Data["ticket"] != ticket || record.Data["episode"] != episode {
		t.Fatalf("link.%s = state %s, ticket %#v, episode %#v; want %s/%s/%s",
			hash, record.State, record.Data["ticket"], record.Data["episode"], state, ticket, episode)
	}
}
