package ticket

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
)

func init() {
	// OBX-8 extends the retained v1 IF-20 vocabulary tested by this package.
	logcheck.Table["outbox published"] = logcheck.Row{Level: "INFO", Keys: []string{"subject", "msg_id"}, Optional: []string{"key", "pid"}}
	logcheck.Table["outbox flush deferred"] = logcheck.Row{Level: "WARN", Keys: []string{"error"}, Optional: []string{"key", "pid"}}
	logcheck.Table["outbox orphaned"] = logcheck.Row{Level: "WARN", Keys: []string{"key", "age_s"}}
}

// Fakes for the ticket handler: a fake data store and a fake records
// store (Create, Get, Put; each call recorded in one ordered call list with
// kind, key and value; any call can be set to return a given error or to block
// until its context ends), a fake bus.Message (Subject, Data, Seq,
// NumDelivered set by the test; every InProgress call recorded in the same
// call list and able to return a set error) and a fake YouTrack client that
// records every call (kind — resolve, create, comment — and arguments) and
// answers per call with a settable result: a readable issue id (the project id
// of a resolve), an HTTP status with a body, a transport error, or a delay —
// a delayed call returns when its context ends or the delay elapses,
// whichever comes first. The fourth client call kind is poll (argument: the
// issue id; default answer not resolved)
// and the fake bus whose Publish calls go into the same call list.

// call is one recorded call of the fakes: the kind, the store ("records" or
// "data") and the key and value of a store call, and the arguments of a
// client call.
type call struct {
	kind  string // "in_progress", "get", "create", "put"; a client call: "resolve", "create", "comment"
	store string // "" for a client call
	key   string
	value []byte
	// the arguments of a client call.
	shortName   string
	project     string
	summary     string
	description string
	issue       string
	text        string
	// the arguments of a bus publish.
	subject string
	msgID   string
}

// String is the short form used in failure messages.
func (c call) String() string {
	switch {
	case c.kind == "in_progress":
		return "in_progress"
	case c.kind == "resolve":
		return fmt.Sprintf("resolve %s", c.shortName)
	case c.kind == "create" && c.store == "":
		return fmt.Sprintf("create %s %s %s", c.project, c.summary, c.description)
	case c.kind == "comment":
		return fmt.Sprintf("comment %s %s", c.issue, c.text)
	case c.kind == "poll":
		return fmt.Sprintf("poll %s", c.issue)
	case c.kind == "publish":
		return fmt.Sprintf("publish %s %s %s", c.subject, c.msgID, c.value)
	default:
		return fmt.Sprintf("%s %s %s %s", c.kind, c.store, c.key, c.value)
	}
}

// callsEqual reports whether a and b agree on everything but the value.
func callsEqual(a, b call) bool {
	return a.kind == b.kind && a.store == b.store && a.key == b.key &&
		a.shortName == b.shortName && a.project == b.project && a.summary == b.summary &&
		a.description == b.description && a.issue == b.issue && a.text == b.text &&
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
	blocked := s.block != nil && s.block("update", key)
	s.mu.Lock()
	s.calls.add(call{kind: "update", store: s.name, key: key, value: bytes.Clone(value)})
	s.mu.Unlock()
	if blocked {
		return 0, blockUntilCtx(ctx, s.name+" update")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		if err := s.fail("update", key); err != nil {
			return 0, err
		}
	}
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

func (s *fakeStore) Delete(ctx context.Context, key string, revision uint64) error {
	blocked := s.block != nil && s.block("delete", key)
	s.mu.Lock()
	s.calls.add(call{kind: "delete", store: s.name, key: key})
	s.mu.Unlock()
	if blocked {
		return blockUntilCtx(ctx, s.name+" delete")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		if err := s.fail("delete", key); err != nil {
			return err
		}
	}
	current, ok := s.revs[key]
	if !ok {
		return store.ErrRevision
	}
	if current != revision {
		return store.ErrRevision
	}
	delete(s.keys, key)
	delete(s.revs, key)
	return nil
}

func TestSTR2FakeStoreDeleteConformance(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore("data", &callList{})
	key := "link.delete-conformance"
	if err := s.Delete(ctx, key, 1); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("Delete absent key: %v, want ErrRevision", err)
	}
	stale, err := s.Create(ctx, key, []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	current, err := s.Update(ctx, key, []byte("second"), stale)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(ctx, key, stale); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("Delete stale revision: %v, want ErrRevision", err)
	}
	if err := s.Delete(ctx, key, current); err != nil {
		t.Fatalf("Delete current revision: %v", err)
	}
	if err := s.Delete(ctx, key, current); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("replay Delete: %v, want ErrRevision", err)
	}
}

// fakeMessage is the bus.Message of the test: Subject
// returns aegis.link, Data, Seq and NumDelivered are set by the test, every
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

// ytResult is what one call of the fake YouTrack client answers: a readable
// issue id (the project id of a resolve), an HTTP
// status with a body, a transport error, or a delay served before the result.
type ytResult struct {
	id     string        // the id of a plain success (create: the readable id; resolve: the project id)
	status int           // an HTTP answer of this status with body (0 = none)
	body   string        // the answer body of an HTTP answer
	err    error         // a transport error
	delay  time.Duration // served before the result
}

// fakeClient is the YouTrack client of the test: every call is recorded with
// its kind and arguments; each call of one kind is answered from a settable
// list of results, consumed in order with the last one repeating, an empty
// list answering the default success of the kind (resolve PID, create T1,
// comment nil).
type fakeClient struct {
	calls *callList
	mu    sync.Mutex
	n     map[string]int
	pid   string
	set   map[string][]ytResult
}

func newFakeClient(calls *callList) *fakeClient {
	return &fakeClient{calls: calls, n: map[string]int{}, pid: PID, set: map[string][]ytResult{}}
}

// answer returns the next result of kind.
func (c *fakeClient) answer(kind string) ytResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	i := c.n[kind]
	c.n[kind]++
	as := c.set[kind]
	if i >= len(as) {
		i = len(as) - 1
	}
	if i < 0 {
		return ytResult{}
	}
	return as[i]
}

// delay waits the delay of r and reports whether the context ended first.
func delay(ctx context.Context, r ytResult, kind string) error {
	if r.delay <= 0 {
		return nil
	}
	t := time.NewTimer(r.delay)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("fake client %s: delayed until the context ended: %w", kind, context.Cause(ctx))
	}
}

func (c *fakeClient) resolve(ctx context.Context, shortName string) (string, error) {
	c.calls.add(call{kind: "resolve", shortName: shortName})
	r := c.answer("resolve")
	if err := delay(ctx, r, "resolve"); err != nil {
		return "", err
	}
	method, path := resolveRequest(shortName)
	if r.err != nil {
		return "", r.err
	}
	if r.status != 0 {
		if r.status < 200 || r.status > 299 {
			return "", statusError(method, path, r.status)
		}
		var out struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal([]byte(r.body), &out); err != nil {
			return "", fmt.Errorf("answer is not JSON: %w", err)
		}
		if out.ID == "" {
			return "", errors.New("answer carries no project id")
		}
		return out.ID, nil
	}
	if r.id != "" {
		return r.id, nil
	}
	return c.pid, nil // the default success: the fixed PID
}

func (c *fakeClient) create(ctx context.Context, projectID, summary, description string) (string, error) {
	c.calls.add(call{kind: "create", project: projectID, summary: summary, description: description})
	r := c.answer("create")
	if err := delay(ctx, r, "create"); err != nil {
		return "", err
	}
	method, path := createRequest()
	if r.err != nil {
		return "", r.err
	}
	if r.status != 0 {
		if r.status < 200 || r.status > 299 {
			return "", statusError(method, path, r.status)
		}
		var out map[string]json.RawMessage
		if err := json.Unmarshal([]byte(r.body), &out); err != nil {
			return "", fmt.Errorf("ticket: %s %s: decode answer: %w", method, path, err)
		}
		id, err := readableID(out)
		if err != nil {
			return "", fmt.Errorf("ticket: %s %s: %w", method, path, err)
		}
		return id, nil
	}
	if r.id != "" {
		return r.id, nil
	}
	return T1, nil // the default success: the fixed readable id
}

func (c *fakeClient) comment(ctx context.Context, issue, text string) error {
	c.calls.add(call{kind: "comment", issue: issue, text: text})
	r := c.answer("comment")
	if err := delay(ctx, r, "comment"); err != nil {
		return err
	}
	if r.err != nil {
		return r.err
	}
	if r.status != 0 && (r.status < 200 || r.status > 299) {
		_, path := commentRequest(issue)
		return statusError(http.MethodPost, path, r.status)
	}
	return nil
}

// Poll results of the fake client: resolved, not
// resolved (the default), or any ytResult — an HTTP status with a body read as
// the adapter reads it, a transport error, or a delay.
var (
	pollResolvedAnswer    = ytResult{status: http.StatusOK, body: `{"resolved":1794311449708,"idReadable":"T1","$type":"Issue"}`}
	pollNotResolvedAnswer = ytResult{status: http.StatusOK, body: `{"resolved":null,"idReadable":"T1","$type":"Issue"}`}
)

func (c *fakeClient) poll(ctx context.Context, issue string) (bool, error) {
	c.calls.add(call{kind: "poll", issue: issue})
	r := c.answer("poll")
	if err := delay(ctx, r, "poll"); err != nil {
		return false, err
	}
	method, path := pollRequest(issue)
	if r.err != nil {
		return false, r.err
	}
	if r.status != 0 {
		if r.status < 200 || r.status > 299 {
			return false, statusError(method, path, r.status)
		}
		ok, err := pollResolved([]byte(r.body))
		if err != nil {
			return false, fmt.Errorf("ticket: %s %s: %w", method, path, err)
		}
		return ok, nil
	}
	return false, nil // default: not resolved
}

// fakeBus is the test bus: each
// Publish is recorded in the call list with subject, message id and data and
// returns increasing sequences; fail sets an error and block blocks until the
// context ends.
type fakeBus struct {
	calls *callList
	mu    sync.Mutex
	seq   uint64
	fail  func(subject, msgID string) error
	block func(subject, msgID string) bool
}

func (b *fakeBus) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	blocked := b.block != nil && b.block(subject, msgID)
	b.calls.add(call{kind: "publish", subject: subject, msgID: msgID, value: bytes.Clone(data)})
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
	return fmt.Errorf("fake bus: consume")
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
	client  *fakeClient
	bus     *fakeBus
	log     *logBuf
	h       bus.Handler
}

// newEnv builds the handler of ticket.yaml on the fakes; at the end of the test every
// log line is checked against the structured-log table and for the marker.
func newEnv(t *testing.T) *env {
	t.Helper()
	calls := &callList{}
	e := &env{
		calls:   calls,
		records: newFakeStore("records", calls),
		data:    newFakeStore("data", calls),
		client:  newFakeClient(calls),
		bus:     &fakeBus{calls: calls},
		log:     &logBuf{},
	}
	e.h = newHandler(t, e.records, e.data, e.bus, e.client, e.log.logger())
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

// message returns one aegis.link message of the test.
func (e *env) message(payload string, seq uint64) *fakeMessage {
	return &fakeMessage{subject: "aegis.link", data: []byte(payload), seq: seq, delivered: 1, calls: e.calls}
}

// run runs the handler for one message with a background context.
func (e *env) run(t *testing.T, m *fakeMessage) error {
	t.Helper()
	return e.h(context.Background(), m)
}

// Fixed inputs: N1 and N2 are alertname values,
// record.<A> and record.<B> are fixed record keys, H(N) is the lowercase
// hexadecimal SHA-256 of N computed by the test, T1 and T2 are the
// fixed readable issue ids the fake YouTrack answers with (such as A-5 or
// PRJ-123), PID is the fixed internal project id its resolve answer carries,
// E is a fixed externalURL of the record body, and a fixed startsAt stands in
// the alert fields.
const (
	N1 = "bt-n1"
	N2 = "bt-n2"
	// recA and recB are 26-character ULIDs.
	recA = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	recB = "01ARZ3NDEKTSV4RRFFQ69G5FAW"
	// T1 and T2 are the fixed readable issue ids; PID the fixed project id.
	T1  = "SRE-101"
	T2  = "SRE-102"
	PID = "0-1-2"
	// externalURL and startsAt are fixed field values of the record and the
	// alert.
	externalURL = "http://alertmanager-test.invalid:9093"
	startsAt    = "2026-11-08T08:04:38.131039403Z"
	// logMarker is put into the labels and annotations of the input alerts and
	// into the record's externalURL; no log line may hold it.
	logMarker = "log-marker-8b71"
	// ytToken is a made-up YouTrack token, not a secret.
	ytToken = "test-youtrack-token-not-secret"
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

// eventPayload is one aegis.link payload.
func eventPayload(link, record string, alert int) string {
	return fmt.Sprintf(`{"link":%q,"record":%q,"alert":%d}`, link, record, alert)
}

// recordValue is one stored record whose body is the webhook body
// — holds the fixed externalURL and the alerts (an alert
// written {"status":"<s>","alertname":"N"} stands for {"status":"<s>",
// "labels":{"alertname":"N"},"startsAt":"<the fixed timestamp>"}).
func recordValue(id, alerts string) string {
	return fmt.Sprintf(`{"id":%q,"received_at":"2026-11-08T10:00:00Z","path":"/v1/alertmanager","body":{"externalURL":%q,"alerts":[%s]}}`,
		id, externalURL, alerts)
}

// alertJSON is one alert of the record body: the status, the alertname label,
// the fixed startsAt and, so the log test can check lines hold no label, a marker
// in another label and in the annotations.
func alertJSON(status, name string) string {
	return fmt.Sprintf(`{"status":%q,"startsAt":%q,"labels":{"alertname":%q,"note":"%s"},"annotations":{"note":"%s"}}`,
		status, startsAt, name, logMarker, logMarker)
}

// alertPlain is one alert of the record body with status, alertname and the
// fixed startsAt.
func alertPlain(status, name string) string {
	return fmt.Sprintf(`{"status":%q,"startsAt":%q,"labels":{"alertname":%q}}`, status, startsAt, name)
}

// summary is the exact issue summary for an episode and alertname.
func summary(episode, name string) string {
	return expSummary(episode, name)
}

// description is the exact issue description for an alert of recordValue.
func description(status, name string) string {
	return expDescription(externalURL, status, name, startsAt)
}

// comment is the exact existing-ticket comment text.
func comment(status, name string) string {
	return expComment(status, name, startsAt)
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
// store, key and the client arguments (the values are checked separately,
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

// callValue returns the recorded value of the call with kind and key, failing
// when there is not exactly one.
func callValue(t *testing.T, got *callList, kind, name string) []byte {
	t.Helper()
	var values [][]byte
	for _, c := range got.list() {
		if c.kind == kind && c.key == name {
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
