package linker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
)

// Fakes for the linking handler: a fake data store and a fake records
// store (Create, Get, Put; each call recorded in one ordered call list with
// kind, key and value; any call can be set to return a given error or to block
// until its context ends), a fake bus (Publish recorded with subject, message
// id and payload, returning increasing sequences or a set error; Consume
// returns a set error) and a fake bus.Message (Subject, Data, Seq, NumDelivered
// set by the test; every InProgress call recorded in the same call list and
// able to return a set error).

// call is one recorded call of the fakes: the kind, the store ("records" or
// "data") for a store call, the key and value, the subject and message id for
// a publish.
type call struct {
	kind    string // "in_progress", "get", "create", "put", "publish"
	store   string
	key     string
	value   []byte
	subject string
	msgID   string
}

// String is the short form used in failure messages.
func (c call) String() string {
	switch c.kind {
	case "in_progress":
		return "in_progress"
	case "publish":
		return fmt.Sprintf("publish %s %s %s", c.subject, c.msgID, c.value)
	default:
		return fmt.Sprintf("%s %s %s %s", c.kind, c.store, c.key, c.value)
	}
}

// callsEqual reports whether a and b agree on everything but the value.
func callsEqual(a, b call) bool {
	return a.kind == b.kind && a.store == b.store && a.key == b.key &&
		a.subject == b.subject && a.msgID == b.msgID
}

// callList is the one ordered call list of the fakes.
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

// String renders the whole list, one call per line.
func (l *callList) String() string {
	var out string
	for _, c := range l.list() {
		out += c.String() + "\n"
	}
	return out
}

// blockUntilCtx ends when a call is set to block: it
// returns an error wrapping the context's cause.
func blockUntilCtx(ctx context.Context, what string) error {
	<-ctx.Done()
	return fmt.Errorf("fake %s: blocked until the context ended: %w", what, context.Cause(ctx))
}

// fakeStore is one store.Store of the test: name is "records" or "data". Any
// call can be set to return a given error (fail) or to block until its
// context ends (block).
type fakeStore struct {
	name  string
	calls *callList
	mu    sync.Mutex
	rev   uint64
	keys  map[string][]byte
	revs  map[string]uint64
	fail  func(op, key string) error
	block func(op, key string) bool
}

func newFakeStore(name string, calls *callList) *fakeStore {
	return &fakeStore{name: name, calls: calls, keys: map[string][]byte{}, revs: map[string]uint64{}}
}

// seed stores key without recording a call, so a test can set the inputs.
func (s *fakeStore) seed(key string, value []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rev++
	s.keys[key] = bytes.Clone(value)
	s.revs[key] = s.rev
}

// remove drops key without recording a call, so a test can make a link absent.
func (s *fakeStore) remove(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.keys, key)
	delete(s.revs, key)
}

// value returns the stored value of key.
func (s *fakeStore) value(key string) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keys[key]
}

func (s *fakeStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	blocked := s.block != nil && s.block("create", key)
	s.mu.Lock()
	s.calls.add(call{kind: "create", store: s.name, key: key, value: bytes.Clone(value)})
	s.mu.Unlock()
	if blocked {
		return 0, blockUntilCtx(ctx, s.name+" create")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		if err := s.fail("create", key); err != nil {
			return 0, err
		}
	}
	if _, ok := s.keys[key]; ok {
		return 0, store.ErrExists
	}
	s.rev++
	s.keys[key] = bytes.Clone(value)
	s.revs[key] = s.rev
	return s.rev, nil
}

func (s *fakeStore) Get(ctx context.Context, key string) (store.Entry, error) {
	blocked := s.block != nil && s.block("get", key)
	s.mu.Lock()
	s.calls.add(call{kind: "get", store: s.name, key: key})
	s.mu.Unlock()
	if blocked {
		return store.Entry{}, blockUntilCtx(ctx, s.name+" get")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		if err := s.fail("get", key); err != nil {
			return store.Entry{}, err
		}
	}
	value, ok := s.keys[key]
	if !ok {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(value), Revision: s.revs[key]}, nil
}

func (s *fakeStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	blocked := s.block != nil && s.block("put", key)
	s.mu.Lock()
	s.calls.add(call{kind: "put", store: s.name, key: key, value: bytes.Clone(value)})
	s.mu.Unlock()
	if blocked {
		return 0, blockUntilCtx(ctx, s.name+" put")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		if err := s.fail("put", key); err != nil {
			return 0, err
		}
	}
	s.rev++
	s.keys[key] = bytes.Clone(value)
	s.revs[key] = s.rev
	return s.rev, nil
}

func (s *fakeStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.revs[key]
	if !ok {
		return 0, store.ErrNotFound
	}
	if current != revision {
		return 0, store.ErrRevision
	}
	s.rev++
	s.keys[key] = bytes.Clone(value)
	s.revs[key] = s.rev
	return s.rev, nil
}

func (s *fakeStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.revs[key]
	if !ok {
		return store.ErrNotFound
	}
	if current != revision {
		return store.ErrRevision
	}
	delete(s.keys, key)
	delete(s.revs, key)
	return nil
}

// errFakeConsume is what the fake bus answers to Consume, which the handler
// function never calls.
var errFakeConsume = errors.New("fake bus: consume")

// fakeBus is the bus.Bus of the test: Publish is recorded and returns
// increasing sequences; fail and block decide each call.
type fakeBus struct {
	calls *callList
	mu    sync.Mutex
	seq   uint64
	fail  func(subject, msgID string) error
	block func(subject, msgID string) bool
}

func (b *fakeBus) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	blocked := b.block != nil && b.block(subject, msgID)
	b.mu.Lock()
	b.calls.add(call{kind: "publish", subject: subject, msgID: msgID, value: bytes.Clone(data)})
	b.mu.Unlock()
	if blocked {
		return 0, blockUntilCtx(ctx, "bus publish")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fail != nil {
		if err := b.fail(subject, msgID); err != nil {
			return 0, err
		}
	}
	b.seq++
	return b.seq, nil
}

func (b *fakeBus) Consume(context.Context, bus.ConsumerSpec, bus.Handler) error {
	return errFakeConsume
}

// fakeMessage is the bus.Message of the test: Subject
// returns aegis.alert, Data, Seq and NumDelivered are set by the test, every
// InProgress call is recorded in the same call list, and the k-th call can be
// set to fail.
type fakeMessage struct {
	subject   string
	data      []byte
	seq       uint64
	delivered uint64
	calls     *callList
	mu        sync.Mutex
	n         int
	failAt    int
	failErr   error
}

func (m *fakeMessage) Subject() string      { return m.subject }
func (m *fakeMessage) Data() []byte         { return m.data }
func (m *fakeMessage) Seq() uint64          { return m.seq }
func (m *fakeMessage) NumDelivered() uint64 { return m.delivered }

func (m *fakeMessage) InProgress(context.Context) error {
	m.mu.Lock()
	m.n++
	n := m.n
	failAt, failErr := m.failAt, m.failErr
	m.mu.Unlock()
	m.calls.add(call{kind: "in_progress"})
	if n == failAt {
		return failErr
	}
	return nil
}

// logBuf is a concurrency-safe sink of JSON log lines.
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

// env is one handler under test with its fakes and log.
type env struct {
	calls   *callList
	records *fakeStore
	data    *fakeStore
	bus     *fakeBus
	log     *logBuf
	h       bus.Handler
}

// newEnv builds the linking procedure handler on the fakes; at the end of the test every
// log line is checked against the structured-log table and for the marker.
func newEnv(t *testing.T) *env {
	t.Helper()
	calls := &callList{}
	e := &env{
		calls:   calls,
		records: newFakeStore("records", calls),
		data:    newFakeStore("data", calls),
		bus:     &fakeBus{calls: calls},
		log:     &logBuf{},
	}
	e.h = newHandler(t, e.records, e.data, e.bus, e.log.logger())
	t.Cleanup(func() {
		for _, err := range logcheck.CheckAll(e.log.String()) {
			t.Errorf("log line not in the IF-20 table: %v", err)
		}
		if strings.Contains(e.log.String(), logMarker) {
			t.Errorf("the log holds the marker %q:\n%s", logMarker, e.log)
		}
	})
	return e
}

// message returns one aegis.alert message of the test.
func (e *env) message(payload string, seq uint64) *fakeMessage {
	return &fakeMessage{subject: "aegis.alert", data: []byte(payload), seq: seq, delivered: 1, calls: e.calls}
}

// run runs the handler for one message with a background context.
func (e *env) run(t *testing.T, m *fakeMessage) error {
	t.Helper()
	return e.h(context.Background(), m)
}

// Fixed inputs: N1 and N2 are alertname values,
// record.<A> and record.<B> are fixed record keys, and H(N) is the lowercase
// hexadecimal SHA-256 of N computed by the test.
const (
	N0 = "lt-n0"
	N1 = "lt-n1"
	N2 = "lt-n2"
	// recA..recD are 26-character ULIDs.
	recA = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	recB = "01ARZ3NDEKTSV4RRFFQ69G5FAW"
	recC = "01ARZ3NDEKTSV4RRFFQ69G5FAX"
	recD = "01ARZ3NDEKTSV4RRFFQ69G5FAY"
	// logMarker is put into the labels and annotations of input alerts; no log
	// line may hold it.
	logMarker = "log-marker-9c2f"
)

// keyA and keyB are the fixed record keys of the tests.
var (
	keyA = "record." + recA
	keyB = "record." + recB
)

// h is H(N), the lowercase hexadecimal SHA-256 of the identity.
func h(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

// linkKey is the link key of an alertname.
func linkKey(name string) string { return "link." + h(name) }

// memberKey is the membership key of one alert.
func memberKey(name, episode, record string, alert int) string {
	return fmt.Sprintf("member.%s.%s.%s.%d", h(name), episode, record, alert)
}

// eventPayload is one aegis.alert payload.
func eventPayload(record string, alert int) string {
	return fmt.Sprintf(`{"record":%q,"alert":%d}`, record, alert)
}

// recordValue is one stored record whose body holds alerts; an alert
// written {"status":"<s>","alertname":"N"} stands for
// {"status":"<s>","labels":{"alertname":"N"}}).
func recordValue(id, alerts string) string {
	return fmt.Sprintf(`{"id":%q,"received_at":"2026-11-05T10:00:00Z","path":"/v1/alertmanager","body":{"alerts":[%s]}}`, id, alerts)
}

// alertJSON is one alert of the record body: the status, the alertname label
// and, so the log test can check lines hold no label, a marker in another label
// and in the annotations.
func alertJSON(status, name string) string {
	return fmt.Sprintf(`{"status":%q,"labels":{"alertname":%q,"note":"%s"},"annotations":{"note":"%s"}}`, status, name, logMarker, logMarker)
}

// alertPlain is one alert of the record body with only status and alertname.
func alertPlain(status, name string) string {
	return fmt.Sprintf(`{"status":%q,"labels":{"alertname":%q}}`, status, name)
}

// jsonEqual fails the test unless got and want are the same JSON value.
func jsonEqual(t *testing.T, what string, got, want []byte) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("%s is not JSON %q: %v", what, got, err)
	}
	if err := json.Unmarshal(want, &w); err != nil {
		t.Fatalf("%s want-value is not JSON %q: %v", what, want, err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("%s = %s, want the JSON value %s", what, got, want)
	}
}

// wantCalls fails unless the recorded calls are exactly want, comparing kind,
// store, key, subject and message id (the values are checked separately,
// JSON-equal where requested).
func wantCalls(t *testing.T, got *callList, want []call) {
	t.Helper()
	list := got.list()
	if len(list) != len(want) {
		t.Fatalf("calls:\n%s\nwant %d calls:\n%s", got, len(want), callStrings(want))
	}
	for i, w := range want {
		if !callsEqual(list[i], w) {
			t.Fatalf("call %d = %s, want %s;\ngot:\n%s\nwant:\n%s", i, list[i], w, got, callStrings(want))
		}
	}
}

// callValue returns the recorded value of the call with kind and key (or
// subject), failing when there is not exactly one.
func callValue(t *testing.T, got *callList, kind, name string) []byte {
	t.Helper()
	var values [][]byte
	for _, c := range got.list() {
		if c.kind == kind && (c.key == name || c.subject == name) {
			values = append(values, c.value)
		}
	}
	if len(values) != 1 {
		t.Fatalf("%d %s calls for %s, want 1:\n%s", len(values), kind, name, got)
	}
	return values[0]
}

func callStrings(calls []call) string {
	var out string
	for _, c := range calls {
		out += c.String() + "\n"
	}
	return out
}
