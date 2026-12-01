package ticket

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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

// MaxEventBytes is the common TEV-1 and TEV-5 encoded JSON limit.
const MaxEventBytes = 16 * 1024

type memoryEntry struct {
	value   []byte
	rev     uint64
	created time.Time
}

type memoryStore struct {
	mu      sync.Mutex
	entries map[string]memoryEntry
	rev     uint64
	fail    func(op, key string) error
}

func newMemoryStore() *memoryStore { return &memoryStore{entries: map[string]memoryEntry{}} }

func (s *memoryStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		if err := s.fail("create", key); err != nil {
			return 0, err
		}
	}
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.rev++
	s.entries[key] = memoryEntry{value: append([]byte(nil), value...), rev: s.rev, created: time.Now().UTC()}
	return s.rev, nil
}

func (s *memoryStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		if err := s.fail("get", key); err != nil {
			return store.Entry{}, err
		}
	}
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: append([]byte(nil), entry.value...), Revision: entry.rev, Created: entry.created, Operation: store.OperationPut}, nil
}

func (s *memoryStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		if err := s.fail("put", key); err != nil {
			return 0, err
		}
	}
	s.rev++
	s.entries[key] = memoryEntry{value: append([]byte(nil), value...), rev: s.rev, created: time.Now().UTC()}
	return s.rev, nil
}

func (s *memoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		if err := s.fail("update", key); err != nil {
			return 0, err
		}
	}
	entry, exists := s.entries[key]
	if !exists {
		return 0, store.ErrNotFound
	}
	if entry.rev != revision {
		return 0, store.ErrRevision
	}
	s.rev++
	s.entries[key] = memoryEntry{value: append([]byte(nil), value...), rev: s.rev, created: time.Now().UTC()}
	return s.rev, nil
}

func (s *memoryStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		if err := s.fail("delete", key); err != nil {
			return err
		}
	}
	entry, exists := s.entries[key]
	if !exists {
		return store.ErrNotFound
	}
	if entry.rev != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	return nil
}

func (s *memoryStore) List(_ context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []store.Entry{}
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			out = append(out, store.Entry{Key: key, Value: append([]byte(nil), entry.value...), Revision: entry.rev, Created: entry.created, Operation: store.OperationPut})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

type rig struct {
	t           *testing.T
	proc        *memoryStore
	data        *memoryStore
	def         *effectrt.Definition
	engine      *effectrt.Engine
	now         time.Time
	seq         uint64
	mu          sync.Mutex
	pubs        []effectrt.Publication
	stream      []effectrt.Publication
	seen        map[string]bool
	arms        []effectrt.Timer
	cancels     []string
	logs        bytes.Buffer
	publishHook func(effectrt.Publication) error
	// instance is the host instance the engine runs as; empty means
	// host-test-1.
	instance string
}

func newRig(t *testing.T, process string, settings map[string]any) *rig {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "processes", process+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	def, err := effectrt.ParseDefinition(raw, process+".yaml")
	if err != nil {
		t.Fatalf("parse %s: %v", process, err)
	}
	def.Settings = settings
	r := &rig{t: t, proc: newMemoryStore(), data: newMemoryStore(), def: def, seen: map[string]bool{}, now: time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)}
	r.engine = r.newEngine()
	return r
}

func newTicketRig(t *testing.T) *rig {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "settings", "ticket.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	settings, err := ParseSettings(raw)
	if err != nil {
		t.Fatal(err)
	}
	return newRig(t, "ticket", settings.Map())
}

func (r *rig) newEngine() *effectrt.Engine {
	r.t.Helper()
	logger := slog.New(slog.NewJSONHandler(&r.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	instance := r.instance
	if instance == "" {
		instance = "host-test-1"
	}
	engine, err := effectrt.New(r.def, effectrt.Dependencies{
		Proc: r.proc, Data: r.data, Catalog: newMemoryStore(),
		Instance: instance,
		Publisher: effectrt.PublisherFunc(func(_ context.Context, p effectrt.Publication) error {
			return r.publish(p)
		}),
		Scheduler: SchedulerFuncs{
			ArmFunc: func(_ context.Context, timer effectrt.Timer) error {
				r.mu.Lock()
				defer r.mu.Unlock()
				r.arms = append(r.arms, timer)
				return nil
			},
			CancelFunc: func(_ context.Context, id string) error {
				r.mu.Lock()
				defer r.mu.Unlock()
				r.cancels = append(r.cancels, id)
				return nil
			},
		},
		Resolver: ResolverFunc(func(_ context.Context, target string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available", Queue: true, Keyed: target == "aggregate", Transparent: target == "aggregate"}, nil
		}),
		Modules: effectrt.Catalog{
			"aggregate": {Kind: "process", Name: "aggregate", Callable: true, Keyed: true, Depth: "transparent"},
		},
		Clock: func() time.Time { return r.now }, Logger: logger,
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return engine
}

func (r *rig) publish(p effectrt.Publication) error {
	r.mu.Lock()
	r.pubs = append(r.pubs, p)
	hook := r.publishHook
	r.mu.Unlock()
	var err error
	if hook != nil {
		err = hook(p)
	}
	if err == nil {
		r.mu.Lock()
		key := p.Subject + "\x00" + p.MsgID
		if p.MsgID == "" || !r.seen[key] {
			r.seen[key] = true
			r.stream = append(r.stream, p)
		}
		r.mu.Unlock()
	}
	return err
}

func (r *rig) deliver(subject string, payload any, msgID string) error {
	r.t.Helper()
	r.seq++
	r.now = r.now.Add(time.Second)
	raw, err := json.Marshal(payload)
	if err != nil {
		r.t.Fatal(err)
	}
	return r.engine.Handle(context.Background(), effectrt.Delivery{
		Subject: subject, Data: raw, MsgID: msgID, Seq: r.seq, StreamTime: r.now,
	})
}

func (r *rig) route(p effectrt.Publication) error {
	r.seq++
	r.now = r.now.Add(time.Second)
	return r.engine.Handle(context.Background(), effectrt.Delivery{
		Subject: p.Subject, Data: p.Data, MsgID: p.MsgID, Seq: r.seq, StreamTime: r.now,
	})
}

func (r *rig) mustDeliver(subject string, payload any, msgID string) {
	r.t.Helper()
	if err := r.deliver(subject, payload, msgID); err != nil {
		r.t.Fatalf("deliver %s: %v\nlogs: %s", subject, err, r.logs.String())
	}
}

func (r *rig) publications(subject string) []effectrt.Publication {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []effectrt.Publication
	for _, pub := range r.pubs {
		if pub.Subject == subject {
			out = append(out, pub)
		}
	}
	return out
}

func (r *rig) streamPublications(subject string) []effectrt.Publication {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []effectrt.Publication
	for _, pub := range r.stream {
		if pub.Subject == subject {
			out = append(out, pub)
		}
	}
	return out
}

func (r *rig) clearPublications() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pubs = nil
}

func (r *rig) command(target, op string) effectrt.Command {
	r.t.Helper()
	subject := "aegis.cmd." + target + "." + op
	if target == "proc" {
		subject = "aegis.cmd.proc." + op
	}
	pubs := r.publications(subject)
	if len(pubs) == 0 {
		r.t.Fatalf("no command on %s\nlogs: %s", subject, r.logs.String())
	}
	var cmd effectrt.Command
	if err := json.Unmarshal(pubs[len(pubs)-1].Data, &cmd); err != nil {
		r.t.Fatal(err)
	}
	return cmd
}

func (r *rig) commands(target, op string) []effectrt.Command {
	r.t.Helper()
	subject := "aegis.cmd." + target + "." + op
	if target == "proc" {
		subject = "aegis.cmd.proc." + op
	}
	var out []effectrt.Command
	for _, pub := range r.publications(subject) {
		var cmd effectrt.Command
		if err := json.Unmarshal(pub.Data, &cmd); err != nil {
			r.t.Fatal(err)
		}
		out = append(out, cmd)
	}
	return out
}

func (r *rig) result(cmd effectrt.Command, status string, output map[string]any, failure *effectrt.Error) {
	r.t.Helper()
	if err := r.resultDelivery(cmd, status, output, failure); err != nil {
		r.t.Fatalf("result for %s: %v\nlogs: %s", cmd.CmdID, err, r.logs.String())
	}
}

func (r *rig) resultDelivery(cmd effectrt.Command, status string, output map[string]any, failure *effectrt.Error) error {
	r.t.Helper()
	if output == nil {
		output = map[string]any{}
	}
	result := effectrt.Result{
		V: 1, Kind: "result", CmdID: cmd.CmdID, EffectKey: cmd.EffectKey,
		Corr: cmd.Corr, Target: cmd.Target, Op: cmd.Op, Caller: cmd.Caller,
		Status: status, Output: output, Error: failure, Attempts: 1,
		FinishedAt: r.now.Add(time.Second).UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	return r.deliver(cmd.ReplyTo, result, "res:"+cmd.CmdID)
}

func (r *rig) fireTimer(name string) {
	r.t.Helper()
	r.mu.Lock()
	var raw json.RawMessage
	for i := len(r.arms) - 1; i >= 0; i-- {
		if r.arms[i].Name == name {
			raw = r.arms[i].Data
			break
		}
	}
	r.mu.Unlock()
	if len(raw) == 0 {
		r.t.Fatalf("timer %s was never armed", name)
	}
	var payload any
	if err := json.Unmarshal(raw, &payload); err != nil {
		r.t.Fatal(err)
	}
	r.mustDeliver("aegis.timer."+r.def.Name, payload, "timer-test:"+name+fmt.Sprint(r.seq))
}

func (r *rig) record(key string) effectrt.Record {
	r.t.Helper()
	entry, err := r.data.Get(context.Background(), key)
	if err != nil {
		r.t.Fatalf("record %s: %v\nlogs: %s", key, err, r.logs.String())
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		r.t.Fatal(err)
	}
	return record
}

func (r *rig) seedRecord(t *testing.T, key string, record effectrt.Record) {
	t.Helper()
	if record.Slots == nil {
		record.Slots = map[string]*effectrt.Slot{}
	}
	if record.Timers == nil {
		record.Timers = map[string]*effectrt.Timer{}
	}
	if record.Pending == nil {
		record.Pending = []effectrt.PendingItem{}
	}
	if record.EventIDs == nil {
		record.EventIDs = []string{}
	}
	if record.Data == nil {
		record.Data = map[string]any{}
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.data.Create(context.Background(), key, raw); err != nil {
		t.Fatal(err)
	}
}

func (r *rig) requireRunning(key string) effectrt.Record {
	r.t.Helper()
	record := r.record(key)
	if record.Status != "running" {
		r.t.Fatalf("record is %s/%s: %+v\nlogs: %s", record.Status, record.Class, record, r.logs.String())
	}
	return record
}

func (r *rig) outcome(name string) bool {
	return strings.Contains(r.logs.String(), `"msg":"`+name+`"`)
}

func (r *rig) outcomeRecord(name string) map[string]any {
	r.t.Helper()
	for _, line := range strings.Split(strings.TrimSpace(r.logs.String()), "\n") {
		var record map[string]any
		if json.Unmarshal([]byte(line), &record) != nil || record["msg"] != name {
			continue
		}
		return record
	}
	r.t.Fatalf("outcome %q is absent from logs: %s", name, r.logs.String())
	return nil
}

func linkEvent(hash string) map[string]any {
	return map[string]any{
		"schema_version": 2,
		"link":           "link." + hash,
		"episode":        "4868",
		"opened":         false,
		"ticket":         "",
		"record":         "R",
		"alert":          0,
		"alertname":      "CbRtOrderExecLatency",
		"status":         "firing",
		"labels":         map[string]any{"alertname": "CbRtOrderExecLatency", "team": "example"},
		"starts_at":      "2026-11-22T10:00:00Z",
		"runbook_url":    "https://yt.example/articles/example-latency",
		"externalURL":    "http://am.example/#/alerts?receiver=aegis",
	}
}

const testHash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func startTicket(t *testing.T, r *rig) effectrt.Command {
	t.Helper()
	r.mustDeliver("aegis.link", linkEvent(testHash), "linking:4868")
	return r.command("youtrack", "create_issue")
}

func createAndAttach(t *testing.T, r *rig, issue string, reused bool) {
	t.Helper()
	cmd := startTicket(t, r)
	r.result(cmd, "ok", map[string]any{"issue": issue, "id": "internal-1", "reused": reused, "duplicates": []any{}}, nil)
	pubs := r.publications("aegis.sig.link")
	if len(pubs) != 1 {
		t.Fatalf("attach publications = %d, want 1", len(pubs))
	}
}

func openExisting(t *testing.T, r *rig, issue string) effectrt.Command {
	t.Helper()
	event := linkEvent(testHash)
	event["ticket"] = issue
	r.mustDeliver("aegis.link", event, "linking:812")
	return r.command("youtrack", "get_issue")
}

func assertMarker(t *testing.T, cmd effectrt.Command) {
	t.Helper()
	const want = "aegis2iaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaae4868"
	if cmd.Args["marker"] != want {
		t.Fatalf("marker = %v, want %s", cmd.Args["marker"], want)
	}
}

func noCommand(r *rig, target, op string) bool {
	return len(r.commands(target, op)) == 0
}

func dataInt(value any) int64 {
	switch n := value.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	case json.Number:
		v, _ := n.Int64()
		return v
	default:
		return -1
	}
}
