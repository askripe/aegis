package closure_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

var errInjected = errors.New("injected test failure")

type memoryEntry struct {
	value    []byte
	revision uint64
}

type memoryStore struct {
	mu             sync.Mutex
	entries        map[string]memoryEntry
	revision       uint64
	failNextPut    bool
	failNextCAS    bool
	failNextCreate bool
}

func newMemoryStore() *memoryStore {
	return &memoryStore{entries: map[string]memoryEntry{}}
}

func (s *memoryStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failNextCreate {
		s.failNextCreate = false
		return 0, errInjected
	}
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.revision++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *memoryStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Operation: store.OperationPut}, nil
}

func (s *memoryStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failNextPut {
		s.failNextPut = false
		return 0, errInjected
	}
	s.revision++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *memoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failNextCAS {
		s.failNextCAS = false
		return 0, errInjected
	}
	entry, exists := s.entries[key]
	if !exists {
		return 0, store.ErrNotFound
	}
	if entry.revision != revision {
		return 0, store.ErrRevision
	}
	s.revision++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *memoryStore) Delete(_ context.Context, key string, revision uint64) error {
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
	return nil
}

func (s *memoryStore) List(_ context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.entries))
	for key := range s.entries {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	out := make([]store.Entry, 0, len(keys))
	for _, key := range keys {
		entry := s.entries[key]
		out = append(out, store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Operation: store.OperationPut})
	}
	return out, nil
}

func (s *memoryStore) seed(t *testing.T, key string, value any) uint64 {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := s.Create(context.Background(), key, raw)
	if err != nil {
		t.Fatalf("seed %s: %v", key, err)
	}
	return revision
}

type capturePublisher struct {
	mu           sync.Mutex
	publications []effectrt.Publication
	failSubject  string
}

func (p *capturePublisher) Publish(_ context.Context, publication effectrt.Publication) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failSubject != "" && publication.Subject == p.failSubject {
		p.failSubject = ""
		return errInjected
	}
	publication.Data = bytes.Clone(publication.Data)
	p.publications = append(p.publications, publication)
	return nil
}

func (p *capturePublisher) pop(t *testing.T, subject string) effectrt.Publication {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, publication := range p.publications {
		if publication.Subject == subject {
			p.publications = append(p.publications[:i], p.publications[i+1:]...)
			return publication
		}
	}
	t.Fatalf("no publication on %s; captured = %s", subject, p.subjectsLocked())
	return effectrt.Publication{}
}

func (p *capturePublisher) popCommand(t *testing.T, target string) (effectrt.Publication, effectrt.Command) {
	t.Helper()
	publication := p.pop(t, "aegis.cmd."+target)
	var command effectrt.Command
	if err := json.Unmarshal(publication.Data, &command); err != nil {
		t.Fatalf("decode %s command: %v", target, err)
	}
	return publication, command
}

func (p *capturePublisher) count(subject string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	count := 0
	for _, publication := range p.publications {
		if publication.Subject == subject {
			count++
		}
	}
	return count
}

func (p *capturePublisher) identities(subject string) map[string]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := map[string]int{}
	for _, publication := range p.publications {
		if publication.Subject == subject {
			out[publication.MsgID]++
		}
	}
	return out
}

func (p *capturePublisher) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publications = nil
}

func (p *capturePublisher) subjectsLocked() string {
	parts := []string{}
	for _, publication := range p.publications {
		parts = append(parts, publication.Subject+":"+publication.MsgID)
	}
	return strings.Join(parts, ", ")
}

type captureScheduler struct {
	mu      sync.Mutex
	armed   map[string]effectrt.Timer
	armLog  []effectrt.Timer
	cancels []string
}

func newCaptureScheduler() *captureScheduler {
	return &captureScheduler{armed: map[string]effectrt.Timer{}}
}

func (s *captureScheduler) Arm(_ context.Context, timer effectrt.Timer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	timer.Data = bytes.Clone(timer.Data)
	s.armed[timer.TimerID] = timer
	s.armLog = append(s.armLog, timer)
	return nil
}

func (s *captureScheduler) Cancel(_ context.Context, timerID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.armed, timerID)
	s.cancels = append(s.cancels, timerID)
	return nil
}

type closureHarness struct {
	engine    *effectrt.Engine
	proc      *memoryStore
	data      *memoryStore
	catalog   *memoryStore
	publisher *capturePublisher
	scheduler *captureScheduler
	clock     *time.Time
	logs      *bytes.Buffer
}

func newClosureHarness(t *testing.T) *closureHarness {
	t.Helper()
	def := loadClosureDefinition(t, "")
	h := &closureHarness{
		proc:      newMemoryStore(),
		data:      newMemoryStore(),
		catalog:   newMemoryStore(),
		publisher: &capturePublisher{},
		scheduler: newCaptureScheduler(),
		logs:      &bytes.Buffer{},
	}
	now := time.Date(2026, time.November, 24, 1, 0, 0, 0, time.UTC)
	h.clock = &now
	engine, err := effectrt.New(def, effectrt.Dependencies{
		Proc: h.proc, Data: h.data, Catalog: h.catalog,
		Publisher: h.publisher, Scheduler: h.scheduler,
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available"}, nil
		}),
		Clock:  func() time.Time { return *h.clock },
		Logger: slog.New(slog.NewJSONHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Group:  effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		t.Fatalf("new closure engine: %v", err)
	}
	h.engine = engine
	return h
}

func (h *closureHarness) deliver(t *testing.T, subject, messageID string, payload any) {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.engine.Handle(context.Background(), effectrt.Delivery{
		Type: "closure", Subject: subject, Data: raw, MsgID: messageID, StreamTime: *h.clock,
	}); err != nil {
		t.Fatalf("deliver %s %s: %v\nlogs: %s", subject, messageID, err, h.logs.String())
	}
}

func ticketCreated(ticket, link, episode string) map[string]any {
	return map[string]any{
		"schema_version": 1, "ticket": ticket, "link": link, "episode": episode,
		"record": "record-1", "alert": 0, "alertname": "Alert", "labels": map[string]any{},
		"labels_truncated": false, "starts_at": "2026-11-24T00:00:00.000Z", "runbook_url": "",
		"created_at": "2026-11-24T00:00:00.000Z",
	}
}

func stateHook(body any, principal, source string) map[string]any {
	// ING-3/ING-10: the envelope source of a state hook is always "youtrack";
	// the origin of a synthetic resolution (command, reconcile) is carried in
	// the body (body.source, D-31), never as an envelope member.
	if source != "youtrack" {
		if object, ok := body.(map[string]any); ok {
			object["source"] = source
		}
		source = "youtrack"
	}
	return map[string]any{
		"v": 1, "kind": "hook", "source": source, "type": "state",
		"dedup_key": "yts:test", "received_at": "2026-11-24T00:59:59.000Z",
		"ingress": "test-ingress", "principal": principal, "body": body,
	}
}

func resolutionBody(ticket string, resolved bool, changedAt any) map[string]any {
	body := map[string]any{"issue": ticket, "resolved": resolved}
	if changedAt != nil {
		body["changed_at"] = changedAt
	}
	return body
}

func (h *closureHarness) startKnown(t *testing.T, ticket, link, episode string) {
	t.Helper()
	h.deliver(t, "aegis.ticket", "ticket-created:"+ticket, ticketCreated(ticket, link, episode))
	h.publisher.reset()
}

func (h *closureHarness) startResolution(t *testing.T, ticket string, changedAt any) {
	t.Helper()
	h.deliver(t, "aegis.in.youtrack.state", "resolution:"+fmt.Sprint(changedAt),
		stateHook(resolutionBody(ticket, true, changedAt), "youtrack-workflow", "youtrack"))
}

func (h *closureHarness) beginClosing(t *testing.T, ticket string, changedAt int64) effectrt.Publication {
	t.Helper()
	h.startKnown(t, ticket, "link.H", "4868")
	h.startResolution(t, ticket, changedAt)
	_, command := h.publisher.popCommand(t, "store.get")
	h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
	return h.publisher.pop(t, "aegis.sig.link")
}

func (h *closureHarness) answerStore(t *testing.T, command effectrt.Command, output map[string]any) {
	t.Helper()
	result := effectrt.Result{
		V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey,
		Corr: command.Corr, Target: command.Target, Op: command.Op, Caller: command.Caller,
		Status: "ok", Output: output, Attempts: 1, FinishedAt: h.clock.Format(time.RFC3339Nano),
	}
	h.deliver(t, "aegis.res.closure", "res:"+command.CmdID, result)
}

func (h *closureHarness) failStore(t *testing.T, command effectrt.Command) {
	t.Helper()
	result := effectrt.Result{
		V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey,
		Corr: command.Corr, Target: command.Target, Op: command.Op, Caller: command.Caller,
		Status: "failed", Error: &effectrt.Error{Class: "transient", Code: "store_unavailable"},
		Attempts: 1, FinishedAt: h.clock.Format(time.RFC3339Nano),
	}
	h.deliver(t, "aegis.res.closure", "res:"+command.CmdID, result)
}

func (h *closureHarness) answerStoreIndex(t *testing.T, command effectrt.Command, index any) {
	t.Helper()
	output := map[string]any{"outcome": "absent"}
	if index != nil {
		output = map[string]any{"outcome": "found", "value": index, "revision": 7}
	}
	h.answerStore(t, command, output)
}

func (h *closureHarness) answerLink(t *testing.T, publication effectrt.Publication, status, reason string) {
	t.Helper()
	var signal map[string]any
	if err := json.Unmarshal(publication.Data, &signal); err != nil {
		t.Fatal(err)
	}
	answer := map[string]any{
		"signal": "close_result", "status": status, "ticket": signal["ticket"],
		"key": signal["key"], "op": signal["op"],
	}
	if reason != "" {
		answer["reason"] = reason
	}
	h.deliver(t, "aegis.sig.closure", "answer:"+publication.MsgID, answer)
}

func (h *closureHarness) record(t *testing.T, ticket string) effectrt.Record {
	t.Helper()
	pid := effectrt.ProcessID("closure", ticket)
	entry, err := h.proc.Get(context.Background(), "proc.closure."+pid)
	if err != nil {
		t.Fatalf("read closure %s: %v", ticket, err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	record.Data = normalizeRecordNumbers(record.Data).(map[string]any)
	return record
}

func normalizeRecordNumbers(value any) any {
	switch v := value.(type) {
	case float64:
		if v == math.Trunc(v) && v >= math.MinInt64 && v <= math.MaxInt64 {
			return int64(v)
		}
		return v
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, element := range v {
			out[key] = normalizeRecordNumbers(element)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, element := range v {
			out[i] = normalizeRecordNumbers(element)
		}
		return out
	default:
		return value
	}
}
func (h *closureHarness) recordExists(ticket string) bool {
	pid := effectrt.ProcessID("closure", ticket)
	_, err := h.proc.Get(context.Background(), "proc.closure."+pid)
	return err == nil
}

func (h *closureHarness) fireTimer(t *testing.T, ticket, name string) {
	t.Helper()
	record := h.record(t, ticket)
	timer := record.Timers[name]
	if timer == nil {
		t.Fatalf("timer %s is not armed; timers = %#v", name, record.Timers)
	}
	*h.clock = timer.Due
	if err := h.engine.Handle(context.Background(), effectrt.Delivery{
		Type: "closure", Subject: "aegis.timer.closure", Data: timer.Data,
		MsgID: timer.MsgID, StreamTime: timer.Due,
	}); err != nil {
		t.Fatalf("fire timer %s: %v", name, err)
	}
}

func (h *closureHarness) fireGroupTimer(t *testing.T, ticket string) {
	t.Helper()
	record := h.record(t, ticket)
	for name, timer := range record.Timers {
		if strings.HasPrefix(name, "group:") && timer.Status == "pending" {
			*h.clock = timer.Due
			if err := h.engine.Handle(context.Background(), effectrt.Delivery{
				Type: "closure", Subject: "aegis.timer.closure", Data: timer.Data,
				MsgID: timer.MsgID, StreamTime: timer.Due,
			}); err != nil {
				t.Fatalf("fire group timer: %v", err)
			}
			return
		}
	}
	t.Fatal("no pending group timer")
}

func decodeObject(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var value map[string]any
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatal(err)
	}
	return value
}

func requireOutcome(t *testing.T, record effectrt.Record, state, outcome string) {
	t.Helper()
	if record.State != state {
		t.Fatalf("state = %s, want %s; result = %#v", record.State, state, record.Result)
	}
	if got := record.Result["outcome"]; got != outcome {
		t.Fatalf("outcome = %#v, want %q; result = %#v", got, outcome, record.Result)
	}
}

func requireLog(t *testing.T, raw string, message, reason string) {
	t.Helper()
	foundMessage, foundReason := false, reason == ""
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		var entry map[string]any
		if json.Unmarshal([]byte(line), &entry) != nil {
			continue
		}
		if entry["msg"] == message {
			foundMessage = true
		}
		// effectrt currently emits outcome and transition reason in adjacent
		// records rather than carrying the reason on the domain outcome itself.
		if entry["reason"] == reason {
			foundReason = true
		}
	}
	if foundMessage && foundReason {
		return
	}
	t.Fatalf("log %q with transition reason %q not found in %s", message, reason, raw)
}
