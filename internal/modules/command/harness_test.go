package command

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

var errCommandTest = errors.New("injected command test failure")

type commandLogBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *commandLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}

func (b *commandLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

type commandMemoryEntry struct {
	value    []byte
	revision uint64
}

type commandMemoryStore struct {
	mu       sync.Mutex
	entries  map[string]commandMemoryEntry
	revision uint64
}

func newCommandMemoryStore() *commandMemoryStore {
	return &commandMemoryStore{entries: map[string]commandMemoryEntry{}}
}

func (s *commandMemoryStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.revision++
	s.entries[key] = commandMemoryEntry{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *commandMemoryStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Created: time.Unix(0, 0), Operation: store.OperationPut}, nil
}

func (s *commandMemoryStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revision++
	s.entries[key] = commandMemoryEntry{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *commandMemoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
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
	s.entries[key] = commandMemoryEntry{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *commandMemoryStore) Delete(_ context.Context, key string, revision uint64) error {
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

func (s *commandMemoryStore) List(_ context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := []string{}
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

func (s *commandMemoryStore) seed(t *testing.T, key string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(context.Background(), key, raw); err != nil {
		t.Fatalf("seed %s: %v", key, err)
	}
}

type commandPublisher struct {
	mu            sync.Mutex
	publications  []effectrt.Publication
	failNextTopic string
}

func (p *commandPublisher) Publish(_ context.Context, publication effectrt.Publication) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failNextTopic != "" && p.failNextTopic == publication.Subject {
		p.failNextTopic = ""
		return errCommandTest
	}
	publication.Data = bytes.Clone(publication.Data)
	p.publications = append(p.publications, publication)
	return nil
}

func (p *commandPublisher) pop(t *testing.T, subject string) effectrt.Publication {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, publication := range p.publications {
		if publication.Subject == subject {
			p.publications = append(p.publications[:i], p.publications[i+1:]...)
			return publication
		}
	}
	t.Fatalf("no publication on %s; captured %s", subject, p.subjectsLocked())
	return effectrt.Publication{}
}

func (p *commandPublisher) popCommand(t *testing.T, target string) (effectrt.Publication, effectrt.Command) {
	t.Helper()
	publication := p.pop(t, "aegis.cmd."+target)
	var command effectrt.Command
	if err := json.Unmarshal(publication.Data, &command); err != nil {
		t.Fatalf("decode %s command: %v", target, err)
	}
	return publication, command
}

func (p *commandPublisher) count(subject string) int {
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

func (p *commandPublisher) countMessageIDSuffix(suffix string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	count := 0
	for _, publication := range p.publications {
		if strings.HasSuffix(publication.MsgID, suffix) {
			count++
		}
	}
	return count
}

func (p *commandPublisher) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publications = nil
}

func (p *commandPublisher) subjectsLocked() string {
	parts := []string{}
	for _, publication := range p.publications {
		parts = append(parts, publication.Subject+":"+publication.MsgID)
	}
	return strings.Join(parts, ", ")
}

type commandScheduler struct {
	mu      sync.Mutex
	armed   map[string]effectrt.Timer
	cancels []string
}

func newCommandScheduler() *commandScheduler {
	return &commandScheduler{armed: map[string]effectrt.Timer{}}
}

func (s *commandScheduler) Arm(_ context.Context, timer effectrt.Timer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	timer.Data = bytes.Clone(timer.Data)
	s.armed[timer.TimerID] = timer
	return nil
}

func (s *commandScheduler) Cancel(_ context.Context, timerID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.armed, timerID)
	s.cancels = append(s.cancels, timerID)
	return nil
}

type commandHarness struct {
	engine    *effectrt.Engine
	proc      *commandMemoryStore
	data      *commandMemoryStore
	catalog   *commandMemoryStore
	publisher *commandPublisher
	scheduler *commandScheduler
	clock     *time.Time
	logs      *commandLogBuffer
	outcomes  *commandOutcomeLog
}

// commandOutcomeLog captures the domain outcomes the real engine reports to
// its metrics port; the operator command metric is derived from them.
type commandOutcomeLog struct {
	mu       sync.Mutex
	outcomes []effectrt.DomainOutcome
}

func (l *commandOutcomeLog) add(processType string, outcome effectrt.DomainOutcome) {
	if processType != "command" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.outcomes = append(l.outcomes, outcome)
}

func (l *commandOutcomeLog) all() []effectrt.DomainOutcome {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]effectrt.DomainOutcome(nil), l.outcomes...)
}

func commandSettingsWithAllow(t *testing.T) string {
	t.Helper()
	var document map[string]any
	if err := json.Unmarshal(readCommandFile(t, commandSettingsPath), &document); err != nil {
		t.Fatal(err)
	}
	verbs := document["verbs"].(map[string]any)
	document["self"].(map[string]any)["youtrack_login"] = "aegis-bot"
	for verb, raw := range verbs {
		allow := []any{"ivanov"}
		if verb == "help" || verb == "status" {
			allow = []any{"*"}
		}
		raw.(map[string]any)["allow"] = allow
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func loadCommandEngineDefinition(t *testing.T, settings string) *effectrt.Definition {
	t.Helper()
	loaded, err := effectrt.LoadDefinitions(commandTestDir(t, settings), effectrt.LoadOptions{
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available"}, nil
		}),
	})
	if err != nil {
		t.Fatalf("load command definition: %v", err)
	}
	definition := loaded.Definitions["command"]
	if definition == nil {
		t.Fatal("command definition is absent")
	}
	if reason, disabled := loaded.Disabled["command"]; disabled {
		t.Fatalf("command disabled: %s", reason)
	}
	return definition
}

func newCommandHarness(t *testing.T) *commandHarness {
	t.Helper()
	return newCommandHarnessWithSettings(t, commandSettingsWithAllow(t))
}

func newCommandHarnessWithSettings(t *testing.T, settings string) *commandHarness {
	t.Helper()
	h := &commandHarness{
		proc: newCommandMemoryStore(), data: newCommandMemoryStore(), catalog: newCommandMemoryStore(),
		publisher: &commandPublisher{}, scheduler: newCommandScheduler(), logs: &commandLogBuffer{},
		outcomes: &commandOutcomeLog{},
	}
	now := time.Date(2026, time.November, 24, 1, 0, 0, 0, time.UTC)
	h.clock = &now
	engine, err := effectrt.New(loadCommandEngineDefinition(t, settings), effectrt.Dependencies{
		Proc: h.proc, Data: h.data, Catalog: h.catalog,
		Publisher: h.publisher, Scheduler: h.scheduler,
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available"}, nil
		}),
		Clock:   func() time.Time { return *h.clock },
		Logger:  slog.New(slog.NewJSONHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Group:   effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
		Metrics: effectrt.MetricsFuncs{DomainOutcomeFunc: h.outcomes.add},
	})
	if err != nil {
		t.Fatalf("new command engine: %v", err)
	}
	h.engine = engine
	return h
}

func (h *commandHarness) deliver(t *testing.T, subject, messageID string, payload any) {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	h.deliverMessage(t, effectrt.Delivery{
		Type: "command", Subject: subject, Data: raw, MsgID: messageID, StreamTime: *h.clock,
	})
}

func (h *commandHarness) deliverMessage(t *testing.T, delivery effectrt.Delivery) {
	t.Helper()
	if err := h.engine.Handle(context.Background(), delivery); err != nil {
		t.Fatalf("deliver %s %s: %v\nlogs: %s", delivery.Subject, delivery.MsgID, err, h.logs.String())
	}
}

func (h *commandHarness) commentDelivery(t *testing.T, id, issue, author, text, hookID string) effectrt.Delivery {
	t.Helper()
	if hookID == "" {
		hookID = "in:ytc:" + id
	}
	raw, err := json.Marshal(map[string]any{
		"v": 1, "kind": "hook", "source": "youtrack", "type": "comment",
		"dedup_key": "ytc:" + id, "received_at": h.clock.Format(time.RFC3339Nano),
		"ingress": "test-ingress", "principal": "youtrack-workflow",
		"body": map[string]any{
			"issue": issue, "comment_id": id, "author_login": author,
			"text": text, "created_ms": h.clock.UnixMilli(),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return effectrt.Delivery{
		Type: "command", Subject: "aegis.in.youtrack.comment", Data: raw, MsgID: hookID, StreamTime: *h.clock,
	}
}

func (h *commandHarness) comment(t *testing.T, id, issue, author, text, hookID string) {
	t.Helper()
	h.deliverMessage(t, h.commentDelivery(t, id, issue, author, text, hookID))
}

func (h *commandHarness) oldComment(t *testing.T, id string, created time.Time, text string) {
	t.Helper()
	h.deliver(t, "aegis.in.youtrack.comment", "in:ytc:"+id, map[string]any{
		"v": 1, "kind": "hook", "source": "youtrack", "type": "comment",
		"dedup_key": "ytc:" + id, "received_at": h.clock.Format(time.RFC3339Nano),
		"ingress": "test-ingress", "principal": "youtrack-workflow",
		"body": map[string]any{
			"issue": "OPS-12", "comment_id": id, "author_login": "ivanov",
			"text": text, "created_ms": created.UnixMilli(),
		},
	})
}

func (h *commandHarness) answer(t *testing.T, command effectrt.Command, status string, output map[string]any, failure *effectrt.Error) {
	t.Helper()
	h.deliver(t, "aegis.res.command", "res:"+command.CmdID, effectrt.Result{
		V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey,
		Corr: command.Corr, Target: command.Target, Op: command.Op, Caller: command.Caller,
		Status: status, Output: output, Error: failure, Attempts: 1,
		FinishedAt: h.clock.Format(time.RFC3339Nano),
	})
}

func (h *commandHarness) answerStore(t *testing.T, command effectrt.Command, value any) {
	t.Helper()
	output := map[string]any{"outcome": "absent"}
	if value != nil {
		output = map[string]any{"outcome": "found", "value": value, "revision": 7}
	}
	h.answer(t, command, "ok", output, nil)
}

func (h *commandHarness) seedTicket(t *testing.T, issue string, links ...string) {
	t.Helper()
	if len(links) == 0 {
		links = []string{"link.H"}
	}
	h.data.seed(t, "ticket."+issue, map[string]any{"link": links[0], "links": links})
}

func commandLinkValue(ticket, episode string) map[string]any {
	return map[string]any{"state": "open", "ticket": ticket, "episode": episode}
}

func (h *commandHarness) finishIndexAndOneLink(t *testing.T, ticket, link, episode string) {
	t.Helper()
	_, index := h.publisher.popCommand(t, "store.get")
	h.answerStore(t, index, map[string]any{"link": "link." + link, "links": []string{"link." + link}})
	_, linkCommand := h.publisher.popCommand(t, "store.get")
	h.answerStore(t, linkCommand, commandLinkValue(ticket, episode))
}

// record returns the command process record the real engine wrote for one
// source comment. It is located by the comment_id the engine stored in the
// record data, never by a re-computed key: the key and pid themselves are
// asserted as literals in TestCMD01_ProcessType.
func (h *commandHarness) record(t *testing.T, commentID string) effectrt.Record {
	t.Helper()
	entries, err := h.proc.List(context.Background(), "proc.command.")
	if err != nil {
		t.Fatal(err)
	}
	var found []effectrt.Record
	for _, entry := range entries {
		var record effectrt.Record
		if err := json.Unmarshal(entry.Value, &record); err != nil {
			t.Fatalf("decode %s: %v", entry.Key, err)
		}
		if record.Data["comment_id"] == commentID {
			found = append(found, record)
		}
	}
	if len(found) != 1 {
		t.Fatalf("command records of comment %s = %d, want 1", commentID, len(found))
	}
	return found[0]
}

// requireNoCommandRecord asserts that the engine wrote no command process
// record at all (a declined start creates none).
func requireNoCommandRecord(t *testing.T, h *commandHarness) {
	t.Helper()
	entries, err := h.proc.List(context.Background(), "proc.command.")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		keys := []string{}
		for _, entry := range entries {
			keys = append(keys, entry.Key)
		}
		t.Fatalf("command records were written: %v", keys)
	}
}

func decodeCommandPublication(t *testing.T, publication effectrt.Publication) map[string]any {
	t.Helper()
	var data map[string]any
	if err := json.Unmarshal(publication.Data, &data); err != nil {
		t.Fatalf("decode %s: %v", publication.Subject, err)
	}
	return data
}

func commandGroupFromRecord(t *testing.T, record effectrt.Record) map[string]any {
	t.Helper()
	groups, ok := record.Data["groups"].(map[string]any)
	if !ok || len(groups) != 1 {
		t.Fatalf("record groups = %#v", record.Data["groups"])
	}
	for _, raw := range groups {
		return raw.(map[string]any)
	}
	return nil
}

func commandGroupOp(t *testing.T, record effectrt.Record) string {
	t.Helper()
	groups, ok := record.Data["groups"].(map[string]any)
	if !ok || len(groups) != 1 {
		t.Fatalf("record groups = %#v", record.Data["groups"])
	}
	for op := range groups {
		return op
	}
	return ""
}

func (h *commandHarness) answerGroup(t *testing.T, commentID, link, status, reason string) {
	t.Helper()
	record := h.record(t, commentID)
	key := record.Key
	group := commandGroupFromRecord(t, record)
	op := commandGroupOp(t, record)
	answer := "close_result"
	if group["kind"] == "relink" {
		answer = "relink_result"
	}
	if status == "undone" {
		answer = "undo_result"
	}
	data := map[string]any{
		"signal": answer, "key": link, "op": op, "reply_key": key,
		"status": status, "outcome": status,
	}
	if reason != "" {
		data["reason"] = reason
	}
	if err := h.engine.Apply(context.Background(), effectrt.Event{
		Kind: "signal", ID: "answer:" + status + ":" + link, Subject: "aegis.sig.command",
		At: *h.clock, Key: key, PID: record.PID, Data: data,
	}); err != nil {
		t.Fatalf("group answer %s %s: %v\nlogs: %s", link, status, err, h.logs.String())
	}
}

func (h *commandHarness) fireGroupWait(t *testing.T, commentID string) {
	t.Helper()
	record := h.record(t, commentID)
	for name, timer := range record.Timers {
		if strings.HasPrefix(name, "group:") {
			if err := h.engine.Apply(context.Background(), effectrt.Event{
				Kind: "timer", ID: "timer:" + timer.TimerID, Subject: "aegis.timer.command",
				At: timer.Due, Key: record.Key, PID: record.PID, TimerName: name, Gen: timer.Gen,
				Data: map[string]any{"name": name, "gen": timer.Gen, "due": timer.Due},
			}); err != nil {
				t.Fatalf("fire group wait %s: %v\nlogs: %s", name, err, h.logs.String())
			}
			return
		}
	}
	t.Fatalf("no group wait timer for %s", commentID)
}

func (h *commandHarness) completeGroupAt(t *testing.T, commentID, outcome string, changedAt any) {
	t.Helper()
	data := map[string]any{"op": "test-op", "outcome": outcome, "reason": "stale"}
	if changedAt != nil {
		data["changed_at"] = changedAt
	}
	h.applyGroupFinal(t, commentID, data)
}

// applyGroupFinal delivers one final group event with the given data to the
// command process of a comment, as the runtime does when a group ends.
func (h *commandHarness) applyGroupFinal(t *testing.T, commentID string, data map[string]any) {
	t.Helper()
	record := h.record(t, commentID)
	if err := h.engine.Apply(context.Background(), effectrt.Event{
		Kind: "group", ID: "test-group-" + fmt.Sprint(data["outcome"]), Subject: "aegis.sig.command",
		At: *h.clock, Key: record.Key, PID: record.PID, Data: data,
	}); err != nil {
		t.Fatalf("complete group %v: %v\nlogs: %s", data["outcome"], err, h.logs.String())
	}
}

func (h *commandHarness) waiting(t *testing.T, command effectrt.Command, expectedStart time.Time) {
	t.Helper()
	h.deliver(t, "aegis.wait.command", "wait:"+command.CmdID+":1", map[string]any{
		"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
		"target": command.Target, "op": command.Op, "caller": command.Caller,
		"seq": 1, "at": h.clock.Format(time.RFC3339Nano), "reason": "upstream_pause",
		"limiter_keys": []string{"youtrack.write"}, "expected_start": expectedStart.Format(time.RFC3339Nano),
		"wait_ms": expectedStart.Sub(*h.clock).Milliseconds(), "deferrals": 0,
		"queued_ahead": 1, "rate": 2, "not_after": command.NotAfter, "effect_key": command.EffectKey,
	})
}

func requireNoCommandEffects(t *testing.T, h *commandHarness) {
	t.Helper()
	if got := h.publisher.count("aegis.cmd.youtrack.comment"); got != 0 {
		t.Fatalf("unexpected YouTrack replies: %d", got)
	}
	if got := h.publisher.count("aegis.cmd.store.get"); got != 0 {
		t.Fatalf("unexpected store reads: %d", got)
	}
	if got := h.publisher.count("aegis.ticket.snooze"); got != 0 {
		t.Fatalf("unexpected snooze dispatch: %d", got)
	}
	if got := h.publisher.count("aegis.reconcile.request"); got != 0 {
		t.Fatalf("unexpected reconcile request: %d", got)
	}
}

func commandTestError(class, code string) *effectrt.Error {
	return &effectrt.Error{Class: class, Code: code}
}
