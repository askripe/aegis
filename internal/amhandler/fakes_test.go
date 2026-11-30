package amhandler

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
)

// calls is the ordered record of the fake store and bus calls of one test.
type calls struct {
	mu  sync.Mutex
	log []call
}

type call struct {
	kind    string // "create" or "publish"
	key     string // create: key; publish: subject
	msgID   string
	data    []byte
	ctxErr  error // the context's error when the call ended
	started time.Time
	ended   time.Time
}

func (c *calls) add(cl call) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.log = append(c.log, cl)
}

func (c *calls) list() []call {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]call(nil), c.log...)
}

func (c *calls) of(kind string) []call {
	var out []call
	for _, cl := range c.list() {
		if cl.kind == kind {
			out = append(out, cl)
		}
	}
	return out
}

// fakeStore is a store.Store; create decides each Create (nil = success).
type fakeStore struct {
	calls  *calls
	mu     sync.Mutex
	n      int
	create func(ctx context.Context, n int, key string) error
}

func (s *fakeStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	start := time.Now()
	s.mu.Lock()
	s.n++
	n := s.n
	s.mu.Unlock()
	var err error
	if s.create != nil {
		err = s.create(ctx, n, key)
	}
	s.calls.add(call{kind: "create", key: key, data: append([]byte(nil), value...), ctxErr: ctx.Err(), started: start, ended: time.Now()})
	if err != nil {
		return 0, err
	}
	return uint64(n), nil
}

func (s *fakeStore) Get(context.Context, string) (store.Entry, error) {
	return store.Entry{}, store.ErrNotFound
}

// Put implements the mutable store operation; ingestion tests do not call it,
// and the fake answers like Create.
func (s *fakeStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	return s.Create(ctx, key, value)
}

func (s *fakeStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	return s.Create(ctx, key, value)
}

func (s *fakeStore) Delete(context.Context, string, uint64) error {
	return store.ErrDeleteNotAllowed
}

// fakeBus is a bus.Bus; publish decides each Publish (nil = success) and the
// sequences start at 100.
type fakeBus struct {
	calls   *calls
	mu      sync.Mutex
	n       int
	publish func(ctx context.Context, n int) error
}

func (b *fakeBus) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	start := time.Now()
	b.mu.Lock()
	b.n++
	n := b.n
	b.mu.Unlock()
	var err error
	if b.publish != nil {
		err = b.publish(ctx, n)
	}
	b.calls.add(call{kind: "publish", key: subject, msgID: msgID, data: append([]byte(nil), data...), ctxErr: ctx.Err(), started: start, ended: time.Now()})
	if err != nil {
		return 0, err
	}
	return uint64(99 + n), nil
}

func (b *fakeBus) Consume(context.Context, bus.ConsumerSpec, bus.Handler) error { return nil }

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

// env is one handler under test with its fakes and log.
type env struct {
	calls *calls
	store *fakeStore
	bus   *fakeBus
	log   *logBuf
	h     http.Handler
	srv   *httptest.Server
}

// newEnv builds the routing table of New on fakes and serves it on 127.0.0.1.
// At the end of the test every log line is checked against the structured-log table and
// for the markers of bodies and headers.
func newEnv(t *testing.T) *env {
	t.Helper()
	cl := &calls{}
	e := &env{calls: cl, store: &fakeStore{calls: cl}, bus: &fakeBus{calls: cl}, log: &logBuf{}}
	e.h = New(e.store, e.bus, slog.New(slog.NewJSONHandler(e.log, nil)))
	e.srv = httptest.NewServer(e.h)
	t.Cleanup(func() {
		e.srv.Close()
		for _, err := range logcheck.CheckAll(e.log.String()) {
			t.Errorf("log line not in the IF-20 table: %v", err)
		}
		for _, marker := range []string{bodyMarker, headerMarker} {
			if strings.Contains(e.log.String(), marker) {
				t.Errorf("the log holds a request body or header value (%s):\n%s", marker, e.log)
			}
		}
	})
	return e
}

// bodyMarker and headerMarker are put into request bodies and headers; no log
// line may hold them.
const (
	bodyMarker   = "body-marker-5b1e"
	headerMarker = "header-marker-c07d"
)

// do sends one request through the test server and returns status, header and body.
func (e *env) do(t *testing.T, method, path, body string, hdr map[string]string) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequest(method, e.srv.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := e.srv.Client().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, string(b)
}

// raw sends raw bytes on a new TCP connection and reads one response.
func (e *env) raw(t *testing.T, request string) (int, http.Header, string) {
	t.Helper()
	conn, err := net.Dial("tcp", e.srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, string(b)
}

// wantPlain fails unless a non-200 answer is exactly the plain-text status text.
func wantPlain(t *testing.T, status int, hdr http.Header, body string, wantStatus int) {
	t.Helper()
	if status != wantStatus {
		t.Fatalf("status %d, want %d (body %q)", status, wantStatus, body)
	}
	if ct := hdr.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("status %d: Content-Type %q, want text/plain", status, ct)
	}
	if want := http.StatusText(wantStatus) + "\n"; body != want {
		t.Fatalf("status %d: body %q, want %q", status, body, want)
	}
}

// alerts returns an Alertmanager-like body with n alerts.
func alerts(n int) string {
	var a []string
	for i := range n {
		a = append(a, fmt.Sprintf(`{"status":"firing","labels":{"alertname":"A%d","note":"%s"}}`, i, bodyMarker))
	}
	return `{"version":"4","status":"firing","alerts":[` + strings.Join(a, ",") + `]}`
}
