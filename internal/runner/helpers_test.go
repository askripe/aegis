package runner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// nowDir is the directory of the active procedure files.
const nowDir = "../../procedures/now"

// errBoom is the made-up failure of a fake call.
var errBoom = errors.New("boom")

// recorder keeps the external calls and InProgress calls of one run in order.
type recorder struct {
	mu sync.Mutex
	ev []string
}

func (r *recorder) add(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ev = append(r.ev, s)
}

func (r *recorder) events() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.ev...)
}

// fakeStore is a store.Store in memory; err[op+" "+key] fails that call,
// block makes every call wait for the end of its context, blockOps only the
// calls of the named operations ("get", "put", "create").
type fakeStore struct {
	name     string
	r        *recorder
	mu       sync.Mutex
	m        map[string][]byte
	err      map[string]error
	block    bool
	blockOps map[string]bool
	// budgets records, for every blocked call, the time left until the
	// deadline of its context when the call began (-1 without a deadline).
	budgets []time.Duration
	// delay is the duration of every call; active and maxActive count the
	// calls running at the same time.
	delay     time.Duration
	active    int
	maxActive int
}

func newFakeStore(name string, r *recorder) *fakeStore {
	return &fakeStore{name: name, r: r, m: map[string][]byte{}, err: map[string]error{}}
}

func (s *fakeStore) call(ctx context.Context, op, key string) error {
	s.r.add(op + " " + s.name + " " + key)
	if s.delay > 0 {
		s.mu.Lock()
		s.active++
		if s.active > s.maxActive {
			s.maxActive = s.active
		}
		s.mu.Unlock()
		time.Sleep(s.delay)
		s.mu.Lock()
		s.active--
		s.mu.Unlock()
	}
	if s.block || s.blockOps[op] {
		s.mu.Lock()
		s.budgets = append(s.budgets, budget(ctx))
		s.mu.Unlock()
		<-ctx.Done()
		return ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err[op+" "+key]
}

func (s *fakeStore) Create(ctx context.Context, k string, v []byte) (uint64, error) {
	if err := s.call(ctx, "create", k); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[k]; ok {
		return 0, store.ErrExists
	}
	s.m[k] = append([]byte(nil), v...)
	return 1, nil
}

func (s *fakeStore) Get(ctx context.Context, k string) (store.Entry, error) {
	if err := s.call(ctx, "get", k); err != nil {
		return store.Entry{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.m[k]
	if !ok {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: k, Value: append([]byte(nil), v...)}, nil
}

func (s *fakeStore) Put(ctx context.Context, k string, v []byte) (uint64, error) {
	if err := s.call(ctx, "put", k); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[k] = append([]byte(nil), v...)
	return 1, nil
}

func (s *fakeStore) Update(ctx context.Context, k string, v []byte, revision uint64) (uint64, error) {
	if err := s.call(ctx, "update", k); err != nil {
		return 0, err
	}
	if revision != 1 {
		return 0, store.ErrRevision
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[k]; !ok {
		return 0, store.ErrNotFound
	}
	s.m[k] = append([]byte(nil), v...)
	return 1, nil
}

func (s *fakeStore) Delete(ctx context.Context, k string, revision uint64) error {
	if err := s.call(ctx, "delete", k); err != nil {
		return err
	}
	if revision != 1 {
		return store.ErrRevision
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[k]; !ok {
		return store.ErrNotFound
	}
	delete(s.m, k)
	return nil
}

func (s *fakeStore) set(k, v string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[k] = []byte(v)
}

func (s *fakeStore) value(k string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.m[k]
	return string(v), ok
}

// pub is one published event.
type pub struct{ subject, id, data string }

// fakeBus records the publishes; err fails them, block makes them wait for
// the end of the context.
type fakeBus struct {
	r     *recorder
	mu    sync.Mutex
	pubs  []pub
	err   error
	block bool
	// budgets: as fakeStore.budgets, for every blocked publish.
	budgets []time.Duration
}

// budget is the time left until the deadline of ctx, or -1 without one.
func budget(ctx context.Context) time.Duration {
	dl, ok := ctx.Deadline()
	if !ok {
		return -1
	}
	return time.Until(dl)
}

// wantBudget fails the test unless budgets holds exactly one entry and the
// context of that call ended at most limit after the call began and not more
// than 500 ms earlier than limit (the deadline is set right before the call,
// in the same goroutine, so load hardly moves it), so a longer or missing per-call bound is caught.
func wantBudget(t *testing.T, budgets []time.Duration, limit time.Duration) {
	t.Helper()
	if len(budgets) != 1 {
		t.Fatalf("blocked calls %v, want one", budgets)
	}
	if b := budgets[0]; b > limit || b < limit-500*time.Millisecond {
		t.Errorf("the call's context had %s left when it began, want at most %s (and above %s)", b, limit, limit-500*time.Millisecond)
	}
}

func (b *fakeBus) Publish(ctx context.Context, subject, id string, data []byte) (uint64, error) {
	b.r.add("publish " + subject + " " + id)
	if b.block {
		b.mu.Lock()
		b.budgets = append(b.budgets, budget(ctx))
		b.mu.Unlock()
		<-ctx.Done()
		return 0, ctx.Err()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return 0, b.err
	}
	b.pubs = append(b.pubs, pub{subject, id, string(data)})
	return uint64(100 + len(b.pubs)), nil
}

func (b *fakeBus) Consume(context.Context, bus.ConsumerSpec, bus.Handler) error {
	return errors.New("fakeBus: no consume")
}

func (b *fakeBus) published() []pub {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]pub(nil), b.pubs...)
}

// fakeMsg is a bus.Message; its failAt-th InProgress call fails with
// failErr (0 = never).
type fakeMsg struct {
	r       *recorder
	data    []byte
	seq     uint64
	n       int
	failAt  int
	failErr error
}

func (m *fakeMsg) Subject() string      { return "" }
func (m *fakeMsg) Data() []byte         { return m.data }
func (m *fakeMsg) Seq() uint64          { return m.seq }
func (m *fakeMsg) NumDelivered() uint64 { return 1 }
func (m *fakeMsg) InProgress(context.Context) error {
	m.n++
	m.r.add("inprogress")
	if m.n == m.failAt {
		return m.failErr
	}
	return nil
}

// fakeYT is the test-side YouTrack client; err[method] fails that method.
type fakeYT struct {
	r        *recorder
	mu       sync.Mutex
	resolved bool
	id       string
	err      map[string]error
	created  []string
	comments []string
}

func (f *fakeYT) fail(m string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err[m]
}

func (f *fakeYT) Resolve(_ context.Context, s string) (string, error) {
	f.r.add("resolve " + s)
	if err := f.fail("resolve"); err != nil {
		return "", err
	}
	return "0-1", nil
}

func (f *fakeYT) Create(_ context.Context, p, s, d string) (string, error) {
	f.r.add("create " + p)
	if err := f.fail("create"); err != nil {
		return "", err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created = append(f.created, s+"\n--\n"+d)
	return f.id, nil
}

func (f *fakeYT) Comment(_ context.Context, i, t string) error {
	f.r.add("comment " + i)
	if err := f.fail("comment"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.comments = append(f.comments, i+": "+t)
	return nil
}

func (f *fakeYT) Poll(_ context.Context, i string) (bool, error) {
	f.r.add("poll " + i)
	if err := f.fail("poll"); err != nil {
		return false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resolved, nil
}

// logBuf is a concurrency-safe buffer for a JSON log handler.
type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

// lines returns the log lines without the time key.
func (l *logBuf) lines() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := []string{}
	for _, s := range strings.Split(strings.TrimSpace(l.b.String()), "\n") {
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func (l *logBuf) String() string { return strings.Join(l.lines(), "\n") }

// newLogger returns a JSON logger on buf without the time key.
func newLogger(buf *logBuf) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{ReplaceAttr: func(g []string, a slog.Attr) slog.Attr {
		if len(g) == 0 && a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	}}))
}

// env is a runner over fakes.
type env struct {
	t       *testing.T
	set     *procedure.Set
	r       *recorder
	records *fakeStore
	data    *fakeStore
	bus     *fakeBus
	yt      *fakeYT
	outbox  *fakeOutbox
	logs    *logBuf
	rn      *Runner
}

func newEnv(t *testing.T, set *procedure.Set) *env {
	t.Helper()
	r := &recorder{}
	e := &env{t: t, set: set, r: r, records: newFakeStore("records", r), data: newFakeStore("data", r),
		bus: &fakeBus{r: r}, yt: &fakeYT{r: r, id: "OPS-1", err: map[string]error{}}, logs: &logBuf{}, outbox: newFakeOutbox()}
	e.outbox.r = r
	e.rn = New(set, Deps{Records: e.records, Data: e.data, Bus: e.bus, YouTrack: e.yt, Logger: newLogger(e.logs), Outbox: e.outbox,
		Now: func() time.Time { return time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC) }})
	return e
}

// proc returns the procedure name of the set.
func (e *env) proc(name string) *procedure.Procedure {
	e.t.Helper()
	p := e.set.Procedure(name)
	if p == nil {
		e.t.Fatalf("no procedure %s", name)
	}
	return p
}

// run runs the bus procedure name on payload with sequence seq.
func (e *env) run(name, payload string, seq uint64) (*fakeMsg, error) {
	e.t.Helper()
	m := &fakeMsg{r: e.r, data: []byte(payload), seq: seq}
	return m, e.rn.RunBus(context.Background(), e.proc(name), m)
}

// loadNow loads the active procedure files.
func loadNow(t *testing.T) *procedure.Set {
	t.Helper()
	set, err := procedure.Load(nowDir)
	if err != nil {
		t.Fatal(err)
	}
	return set
}

// loadFiles writes files (relative path -> text) into a temporary procedures
// directory and loads it.
func loadFiles(t *testing.T, files map[string]string) *procedure.Set {
	t.Helper()
	dir := t.TempDir()
	for rel, text := range files {
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	set, err := procedure.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	return set
}

// hash is the hexadecimal SHA-256 of s.
func hash(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

// Fixed values: record N1 with one firing alert Disk, its link
// key and the open link of T1.
const (
	recordKey  = "N1"
	alertName  = "Disk"
	externalU  = "http://am.example"
	startsAt   = "2026-01-01T00:00:00Z"
	goodRecord = `{"body":{"externalURL":"http://am.example","alerts":[{"status":"firing","labels":{"alertname":"Disk"},"startsAt":"2026-01-01T00:00:00Z"}]}}`
	openLinkT1 = `{"state":"open","ticket":"T1","episode":"7"}`
)

var linkKey = "link." + hash(alertName)

// recordWith returns a record whose body is body.
func recordWith(body string) string { return `{"body":` + body + `}` }

// alertRecord returns a record with one element alert.
func alertRecord(alert string) string {
	return recordWith(`{"externalURL":"http://am.example","alerts":[` + alert + `]}`)
}

// want fails the test when err is not exactly text.
func wantErr(t *testing.T, what string, err error, text string) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error, want %q", what, text)
		return
	}
	if err.Error() != text {
		t.Errorf("%s: error\n got  %q\n want %q", what, err.Error(), text)
	}
}

// lineWith reports the first log line that holds every part, in order.
func lineWith(lines []string, parts ...string) (string, bool) {
	for _, l := range lines {
		rest, ok := l, true
		for _, p := range parts {
			i := strings.Index(rest, p)
			if i < 0 {
				ok = false
				break
			}
			rest = rest[i+len(p):]
		}
		if ok {
			return l, true
		}
	}
	return "", false
}

func q(s string) string { return fmt.Sprintf("%q", s) }

// embedded is an embedded server with the core's connection.
type embedded struct {
	srv  *testnats.Server
	conn *natsx.Conn
	logs *logBuf
}

// Names of the stream and the buckets on the embedded server (the values
// of the deployed configuration).
const (
	streamName    = "AEGIS"
	dataBucket    = "aegis"
	recordsBucket = "aegis_records"
)

func startEmbedded(t *testing.T) *embedded {
	t.Helper()
	srv := testnats.Start(t)
	logs := &logBuf{}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := natsx.Open(ctx, natsx.Config{URL: srv.URL(), User: testnats.User, Password: testnats.Password,
		Stream: streamName, KVBucket: dataBucket, RecordsBucket: recordsBucket, Logger: newLogger(logs)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	return &embedded{srv: srv, conn: conn, logs: logs}
}

// streamMsg is one stream message read by the JetStream API.
type streamMsg struct {
	Subject string
	Data    string
	MsgID   string
}

func (e *embedded) msg(t *testing.T, seq uint64) streamMsg {
	t.Helper()
	var out struct {
		Message struct {
			Subject string `json:"subject"`
			Data    []byte `json:"data"`
			Hdrs    []byte `json:"hdrs"`
		} `json:"message"`
	}
	if err := e.srv.JS("STREAM.MSG.GET."+streamName, map[string]uint64{"seq": seq}, &out); err != nil {
		t.Fatal(err)
	}
	id := ""
	for _, l := range strings.Split(string(out.Message.Hdrs), "\r\n") {
		if v, ok := strings.CutPrefix(l, "Nats-Msg-Id: "); ok {
			id = v
		}
	}
	return streamMsg{out.Message.Subject, string(out.Message.Data), id}
}

// waitFor polls cond every 50 ms until it holds or d passes.
func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for !cond() {
		if time.Now().After(end) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
