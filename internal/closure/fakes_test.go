package closure

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"regexp"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
)

// Fakes for the closure handler: a fake data
// store (Create, Get, Put; each call recorded in one ordered call list with
// kind, key and value; any call can be set to return a given error or to
// block until its context ends) and a fake bus.Message (Data and Seq set by
// the test; every InProgress call recorded in the same call list, the k-th
// able to fail). The handler takes no bus or YouTrack client, so no call of
// either kind can appear in the list.

type call struct {
	kind  string // "in_progress", "get", "put", "create"
	key   string
	value []byte
}

func (c call) String() string {
	if c.kind == "in_progress" {
		return c.kind
	}
	return fmt.Sprintf("%s %s %s", c.kind, c.key, c.value)
}

type callList struct {
	mu  sync.Mutex
	log []call
}

func (l *callList) add(c call) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log = append(l.log, c)
}

func (l *callList) list() []call {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]call(nil), l.log...)
}

func (l *callList) String() string {
	var out string
	for _, c := range l.list() {
		out += c.String() + "\n"
	}
	return out
}

// fakeStore is the data store of the test.
type fakeStore struct {
	calls *callList
	mu    sync.Mutex
	rev   uint64
	keys  map[string][]byte
	fail  func(op, key string) error
	block func(op, key string) bool
}

func newFakeStore(calls *callList) *fakeStore {
	return &fakeStore{calls: calls, keys: map[string][]byte{}}
}

func (s *fakeStore) seed(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys[key] = []byte(value)
}

func (s *fakeStore) value(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.keys[key]
	return v, ok
}

func (s *fakeStore) before(ctx context.Context, op, key string, value []byte) error {
	s.calls.add(call{kind: op, key: key, value: bytes.Clone(value)})
	if !validKey.MatchString(key) {
		return store.ErrInvalidKey
	}
	if s.block != nil && s.block(op, key) {
		<-ctx.Done()
		return fmt.Errorf("fake %s: blocked until the context ended: %w", op, context.Cause(ctx))
	}
	if s.fail != nil {
		return s.fail(op, key)
	}
	return nil
}

func (s *fakeStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := s.before(ctx, "create", key, value); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.keys[key]; ok {
		return 0, store.ErrExists
	}
	s.rev++
	s.keys[key] = bytes.Clone(value)
	return s.rev, nil
}

func (s *fakeStore) Get(ctx context.Context, key string) (store.Entry, error) {
	if err := s.before(ctx, "get", key, nil); err != nil {
		return store.Entry{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.keys[key]
	if !ok {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(v)}, nil
}

func (s *fakeStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := s.before(ctx, "put", key, value); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rev++
	s.keys[key] = bytes.Clone(value)
	return s.rev, nil
}

// fakeMessage is the bus.Message of the test.
type fakeMessage struct {
	data    []byte
	seq     uint64
	calls   *callList
	mu      sync.Mutex
	n       int
	failAt  int
	failErr error
}

var _ bus.Message = (*fakeMessage)(nil)

func (m *fakeMessage) Subject() string      { return "aegis.youtrack" }
func (m *fakeMessage) Data() []byte         { return m.data }
func (m *fakeMessage) Seq() uint64          { return m.seq }
func (m *fakeMessage) NumDelivered() uint64 { return 1 }

func (m *fakeMessage) InProgress(context.Context) error {
	m.mu.Lock()
	m.n++
	n := m.n
	m.mu.Unlock()
	m.calls.add(call{kind: "in_progress"})
	if n == m.failAt {
		return m.failErr
	}
	return nil
}

type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func (l *logBuf) logger() *slog.Logger { return slog.New(slog.NewJSONHandler(l, nil)) }

// Fixed values: N1, H(N1), T1, T2, the open link and
// the index of issue T1.
const (
	N1 = "rb-n1"
	T1 = "T1"
	T2 = "T2"
)

func h(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

var (
	linkKey   = "link." + h(N1)
	indexKey  = "ticket." + T1
	openLink  = `{"state":"open","ticket":"T1","episode":"7"}`
	indexT1   = `{"link":"` + linkKey + `"}`
	eventT1   = `{"issue":"T1","resolved":true}`
	ipCall    = call{kind: "in_progress"}
	getIndex  = call{kind: "get", key: indexKey}
	getLink   = call{kind: "get", key: linkKey}
	putLink   = call{kind: "put", key: linkKey}
	writeRow  = []call{ipCall, getIndex, ipCall, getLink, ipCall, putLink}
	readsOnly = []call{ipCall, getIndex, ipCall, getLink}
)

// env is one closure handler under test with its fakes.
type env struct {
	calls *callList
	data  *fakeStore
	log   *logBuf
	h     bus.Handler
}

func newEnv(t *testing.T) *env {
	t.Helper()
	calls := &callList{}
	e := &env{calls: calls, data: newFakeStore(calls), log: &logBuf{}}
	e.h = newHandler(t, e.data, e.log.logger())
	t.Cleanup(func() {
		for _, err := range logcheck.CheckAll(e.log.String()) {
			t.Errorf("log line not in the IF-20 table: %v", err)
		}
	})
	return e
}

func (e *env) message(payload string, seq uint64) *fakeMessage {
	return &fakeMessage{data: []byte(payload), seq: seq, calls: e.calls}
}

func (e *env) run(m *fakeMessage) error { return e.h(context.Background(), m) }

// wantCalls fails unless the recorded calls are exactly want (kind and key).
func wantCalls(t *testing.T, got *callList, want []call) {
	t.Helper()
	list := got.list()
	if len(list) != len(want) {
		t.Fatalf("calls:\n%s\nwant %d calls:\n%v", got, len(want), want)
	}
	for i, w := range want {
		if list[i].kind != w.kind || list[i].key != w.key {
			t.Fatalf("call %d = %s, want %s;\ngot:\n%s", i, list[i], w, got)
		}
	}
}

func jsonEqual(t *testing.T, what string, got []byte, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("%s is not JSON %q: %v", what, got, err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("%s want-value is not JSON: %v", what, err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("%s = %s, want %s", what, got, want)
	}
}

// lines returns the msgs of the log.
func lines(lb *logBuf) []string { return logcheck.Msgs(lb.String()) }

// validKey is the KV key grammar the fake store applies: tokens of
// [-/_=a-zA-Z0-9] separated by single dots, no leading or trailing dot.
var validKey = regexp.MustCompile(`^[-/_=a-zA-Z0-9]+(\.[-/_=a-zA-Z0-9]+)*$`)
