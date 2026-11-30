package link

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"gopkg.in/yaml.v3"
)

// Pinned link identities (LNK-4): the lower-case hex SHA-256 of the
// alertname, written out as literals so that no Go copy of the key formulas
// serves as the oracle (F-954). The link, member, memberc and ticket index
// keys of the tests are literal strings built on these.
const (
	aegisRouteHash = "a342201e582c323e808bd6bdce2b2ef1d5df111020afc711ca05ba31a0a0e269"
	peerAlertHash  = "f93b403665134ebaeba781904bad9f8299f63fcf72c6f9876323bb2aa45ecedc"
)

var pinnedIdentity = map[string]string{"AegisRoute": aegisRouteHash, "PeerAlert": peerAlertHash}

type memoryEntry struct {
	value   []byte
	rev     uint64
	created time.Time
	expires time.Time
}

type memoryStore struct {
	mu           sync.Mutex
	entries      map[string]memoryEntry
	revision     uint64
	now          func() time.Time
	memberTTL    time.Duration
	beforeCreate func(string, []byte) error
	beforeUpdate func(string, []byte, uint64) error
	gets         []string
}

func newMemoryStore() *memoryStore {
	return &memoryStore{entries: map[string]memoryEntry{}, now: func() time.Time {
		return time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)
	}}
}

func (s *memoryStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	if s.beforeCreate != nil {
		if err := s.beforeCreate(key, value); err != nil {
			return 0, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked(key)
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.revision++
	entry := memoryEntry{value: bytes.Clone(value), rev: s.revision, created: s.now()}
	if s.memberTTL > 0 && (strings.HasPrefix(key, "member.") || strings.HasPrefix(key, "memberc.")) {
		entry.expires = s.now().Add(s.memberTTL)
	}
	s.entries[key] = entry
	return entry.rev, nil
}

func (s *memoryStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets = append(s.gets, key)
	s.expireLocked(key)
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Created: entry.created}, nil
}

func (s *memoryStore) Put(context.Context, string, []byte) (uint64, error) {
	return 0, store.ErrCASRequired
}

func (s *memoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if s.beforeUpdate != nil {
		if err := s.beforeUpdate(key, value, revision); err != nil {
			return 0, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked(key)
	entry, exists := s.entries[key]
	if !exists {
		return 0, store.ErrNotFound
	}
	if entry.rev != revision {
		return 0, store.ErrRevision
	}
	s.revision++
	entry.value = bytes.Clone(value)
	entry.rev = s.revision
	s.entries[key] = entry
	return entry.rev, nil
}

func (s *memoryStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked(key)
	entry, exists := s.entries[key]
	if !exists {
		return store.ErrNotFound
	}
	if entry.rev != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	s.revision++
	return nil
}

func (s *memoryStore) List(_ context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.entries))
	for key := range s.entries {
		s.expireLocked(key)
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	out := make([]store.Entry, 0, len(keys))
	for _, key := range keys {
		entry := s.entries[key]
		out = append(out, store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Created: entry.created})
	}
	return out, nil
}

func (s *memoryStore) expireLocked(key string) {
	entry, exists := s.entries[key]
	if exists && !entry.expires.IsZero() && !s.now().Before(entry.expires) {
		delete(s.entries, key)
	}
}

func (s *memoryStore) getJSON(t *testing.T, key string) map[string]any {
	t.Helper()
	entry, err := s.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	var value map[string]any
	if err := json.Unmarshal(entry.Value, &value); err != nil {
		t.Fatalf("decode %s: %v", key, err)
	}
	if value["type"] == "link" {
		if ticket, present := value["ticket"]; present && ticket == nil {
			t.Fatalf("%s contains a null mirrored ticket: %+v", key, value)
		}
	}
	return value
}

func (s *memoryStore) keys(t *testing.T, prefix string) []string {
	t.Helper()
	entries, err := s.List(context.Background(), prefix)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, len(entries))
	for i, entry := range entries {
		out[i] = entry.Key
	}
	return out
}

type capturedPublication struct {
	subject string
	msgID   string
	data    map[string]any
	raw     []byte
}

type capturePublisher struct {
	mu     sync.Mutex
	items  []capturedPublication
	before func(effectrt.Publication) error
}

func (p *capturePublisher) Publish(_ context.Context, publication effectrt.Publication) error {
	if p.before != nil {
		if err := p.before(publication); err != nil {
			return err
		}
	}
	var data map[string]any
	if len(publication.Data) != 0 {
		if err := json.Unmarshal(publication.Data, &data); err != nil {
			return err
		}
	}
	p.mu.Lock()
	p.items = append(p.items, capturedPublication{subject: publication.Subject, msgID: publication.MsgID, data: data, raw: bytes.Clone(publication.Data)})
	p.mu.Unlock()
	return nil
}

func (p *capturePublisher) all() []capturedPublication {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]capturedPublication(nil), p.items...)
}

func (p *capturePublisher) subject(subject string) []capturedPublication {
	all := p.all()
	out := []capturedPublication{}
	for _, item := range all {
		if item.subject == subject {
			out = append(out, item)
		}
	}
	return out
}

type schedulerCapture struct {
	mu      sync.Mutex
	armed   []effectrt.Timer
	removed []string
}

func (s *schedulerCapture) arm(_ context.Context, timer effectrt.Timer) error {
	s.mu.Lock()
	s.armed = append(s.armed, timer)
	s.mu.Unlock()
	return nil
}

func (s *schedulerCapture) cancel(_ context.Context, id string) error {
	s.mu.Lock()
	s.removed = append(s.removed, id)
	s.mu.Unlock()
	return nil
}

type linkRig struct {
	def       *effectrt.Definition
	proc      *memoryStore
	data      *memoryStore
	catalog   *memoryStore
	publisher *capturePublisher
	scheduler *schedulerCapture
	logs      *bytes.Buffer
	now       time.Time
}

func proceduresRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", "..", "procedures"))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

// canonicalLinkDefinition loads the shipped link.yaml through the one file
// loader, so the rig's direct parse and the file path agree on the declaration.
func canonicalLinkDefinition(t *testing.T) *effectrt.Definition {
	t.Helper()
	root := t.TempDir()
	for _, dir := range []string{"processes", "settings"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"processes/link.yaml", "settings/linking.yaml"} {
		raw, err := os.ReadFile(filepath.Join(proceduresRoot(t), name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
	if err != nil {
		t.Fatalf("canonical load link definition: %v", err)
	}
	return loaded.Definitions["link"]
}

func parseLinkDefinition(t *testing.T) *effectrt.Definition {
	t.Helper()
	path := filepath.Join(proceduresRoot(t), "processes", "link.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Compile a test-only call alias so group steps can submit the production op
	// payload through Engine.Apply and exercise domain CEL, CAS and pending effects.
	raw = bytes.Replace(raw, []byte("  signal: |-\n"), []byte("  signal: &link_signal |-\n"), 1)
	raw = append(raw, []byte("  call: *link_signal\n")...)
	def, err := effectrt.ParseDefinition(raw, path)
	if err != nil {
		t.Fatalf("parse link definition: %v", err)
	}
	// effectrt currently defaults a declared zero to 16; restore the normative
	// link value so the tests exercise the declaration rather than that default.
	def.MaxSlots = 0
	return def
}

func newLinkRig(t *testing.T) *linkRig {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(proceduresRoot(t), "settings", "linking.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	settings := map[string]any{}
	if err := yaml.Unmarshal(raw, &settings); err != nil {
		t.Fatalf("parse linking settings: %v", err)
	}
	return newLinkRigWithSettings(t, settings)
}

func newLinkRigWithSettings(t *testing.T, settings map[string]any) *linkRig {
	t.Helper()
	def := parseLinkDefinition(t)
	def.Settings = settings
	def.SettingsRevision = "test-settings"
	rig := &linkRig{
		def: def, proc: newMemoryStore(), data: newMemoryStore(), catalog: newMemoryStore(),
		publisher: &capturePublisher{}, scheduler: &schedulerCapture{}, logs: &bytes.Buffer{},
		now: time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC),
	}
	return rig
}

func (r *linkRig) engine(t *testing.T) *effectrt.Engine {
	t.Helper()
	return r.engineWithStores(t, r.proc, r.data, r.publisher)
}

func (r *linkRig) engineWithStores(t *testing.T, proc, data *memoryStore, publisher *capturePublisher) *effectrt.Engine {
	t.Helper()
	engine, err := effectrt.New(r.def, effectrt.Dependencies{
		Proc: proc, Data: data, Catalog: r.catalog, Publisher: publisher,
		Scheduler:       SchedulerFuncs{ArmFunc: r.scheduler.arm, CancelFunc: r.scheduler.cancel},
		Clock:           func() time.Time { return r.now },
		Logger:          slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		CompactDisabled: false, MemberTTL: 120 * 24 * time.Hour,
	})
	if err != nil {
		t.Fatalf("new link engine: %v", err)
	}
	return engine
}

func alertEvent(alertname, status string, alert int) map[string]any {
	return map[string]any{
		"schema_version": 2,
		"record":         "record.R",
		"alert":          alert,
		"alertname":      alertname,
		"status":         status,
		"labels":         map[string]any{"alertname": alertname, "severity": "critical"},
		"starts_at":      "2026-11-23T23:00:00Z",
		"runbook_url":    "https://127.0.0.1/runbook",
	}
}

func (r *linkRig) alert(t *testing.T, engine *effectrt.Engine, id string, seq uint64, payload map[string]any) error {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return engine.Handle(context.Background(), effectrt.Delivery{
		Type: "link", Subject: "aegis.alert", Data: raw, MsgID: id, Seq: seq,
		StreamTime: time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC),
	})
}

func (r *linkRig) signal(t *testing.T, engine *effectrt.Engine, id, hash string, payload map[string]any) error {
	t.Helper()
	payload["key"] = hash
	at := time.Date(2026, 11, 24, 0, 1, 0, 0, time.UTC)
	if _, groupStep := payload["op"]; groupStep {
		return engine.Apply(context.Background(), effectrt.Event{
			Kind: "call", ID: id, Subject: "aegis.sig.link", Data: payload, At: at,
			Key: hash, PID: effectrt.ProcessID("link", hash),
		})
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return engine.Handle(context.Background(), effectrt.Delivery{
		Type: "link", Subject: "aegis.sig.link", Data: raw, MsgID: id, Seq: 1,
		StreamTime: at,
	})
}

func (r *linkRig) open(t *testing.T, engine *effectrt.Engine, alertname string, seq uint64) string {
	t.Helper()
	if err := r.alert(t, engine, "open-"+strconv.FormatUint(seq, 10), seq, alertEvent(alertname, "firing", 0)); err != nil {
		t.Fatalf("open %s at %d: %v", alertname, seq, err)
	}
	hash, ok := pinnedIdentity[alertname]
	if !ok {
		t.Fatalf("no pinned identity for alertname %q", alertname)
	}
	return "link." + hash
}

func (r *linkRig) seedLink(t *testing.T, hash, state, episode, ticket string, lastSeq, members int64) {
	t.Helper()
	data := map[string]any{
		"link": "link." + hash, "episode": episode, "opened_seq": lastSeq,
		"last_seq": lastSeq, "members": members,
	}
	record := map[string]any{
		"type": "link", "pid": effectrt.ProcessID("link", hash), "key": hash,
		"status": "running", "state": state, "data": data,
		"start_at": "2026-11-24T00:00:00Z", "transitions": 1,
		"slots": map[string]any{}, "timers": map[string]any{}, "pending": []any{}, "event_ids": []any{},
		"episode": episode,
	}
	if ticket != "" {
		data["ticket"] = ticket
		record["ticket"] = ticket
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.data.Create(context.Background(), "link."+hash, raw); err != nil {
		t.Fatal(err)
	}
}

func (r *linkRig) attach(t *testing.T, engine *effectrt.Engine, hash, ticket, episode string, snapshot map[string]any) error {
	t.Helper()
	return r.signal(t, engine, "attach-"+ticket, hash, map[string]any{
		"signal": "attach", "from": "ticket", "ticket": ticket, "episode": episode, "alert": snapshot,
	})
}

func requireSubjects(t *testing.T, publisher *capturePublisher, subject string, count int) []capturedPublication {
	t.Helper()
	items := publisher.subject(subject)
	if len(items) != count {
		t.Fatalf("%s publications = %d, want %d: %+v", subject, len(items), count, publisher.all())
	}
	return items
}

func requireMember(t *testing.T, data *memoryStore, hash, episode, record string, alert int) map[string]any {
	t.Helper()
	value := data.getJSON(t, "member."+hash+"."+episode+"."+record+"."+strconv.Itoa(alert))
	if value["link"] != "link."+hash || value["episode"] != episode || value["record"] != record {
		t.Fatalf("wrong membership value: %+v", value)
	}
	if int(value["alert"].(float64)) != alert {
		t.Fatalf("wrong membership alert: %+v", value)
	}
	if len(value) != 4 {
		t.Fatalf("membership has extra fields: %+v", value)
	}
	return value
}

func requireNoKey(t *testing.T, data *memoryStore, key string) {
	t.Helper()
	if _, err := data.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("get %s = %v, want not found", key, err)
	}
}

func requireRecordState(t *testing.T, data *memoryStore, key, state, episode string) map[string]any {
	t.Helper()
	record := data.getJSON(t, key)
	if record["state"] != state || record["episode"] != episode {
		t.Fatalf("record state = %+v, want %s/%s", record, state, episode)
	}
	return record
}

func requireLogContains(t *testing.T, logs *bytes.Buffer, text string) {
	t.Helper()
	if !strings.Contains(logs.String(), text) {
		t.Fatalf("log %q does not contain %q", logs.String(), text)
	}
}

func requireNoLabelsOrBodies(t *testing.T, value map[string]any) {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"labels", "alertname", "runbook_url", "starts_at", "member_keys"} {
		if bytes.Contains(encoded, []byte(`"`+forbidden+`"`)) {
			t.Fatalf("record contains %s: %s", forbidden, encoded)
		}
	}
}

func testError(text string) error { return fmt.Errorf("%s", text) }
