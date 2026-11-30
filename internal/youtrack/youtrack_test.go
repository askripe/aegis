package youtrack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/oklog/ulid/v2"
)

// errReader is a request body whose read fails.
type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("test: body read failed") }

// countingReader serves n bytes of 'a' and counts what was read.
type countingReader struct {
	left int64
	read atomic.Int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	if r.left <= 0 {
		return 0, io.EOF
	}
	n := int64(len(p))
	if n > r.left {
		n = r.left
	}
	for i := range n {
		p[i] = 'a'
	}
	r.left -= n
	r.read.Add(n)
	return int(n), nil
}

// serve runs the listener on one request through httptest.NewRecorder.
func serve(l http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	l.ServeHTTP(w, r)
	return w
}

// TestWebhookInput verifies body limits, read failures, and refusal outcome logs.
// See openspec/specs/reverse-channel/spec.md, RV-2 and RV-28.
func TestYouTrackBody(t *testing.T) {
	cases := []struct {
		name   string
		body   func() io.Reader
		status int
	}{
		{"not_utf8", func() io.Reader { return strings.NewReader("\"\xff\xfe\"") }, 400},
		{"not_json", func() io.Reader { return strings.NewReader("not json " + marker) }, 400},
		{"empty", func() io.Reader { return strings.NewReader("") }, 400},
		{"read_fails", func() io.Reader { return errReader{} }, 400},
		{"over_4MiB", func() io.Reader { return strings.NewReader(strings.Repeat("a", MaxBody+1)) }, 413},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b, lb, l := newListener(t)
			r := httptest.NewRequest(http.MethodPost, Path, c.body())
			w := serve(l, r)
			if w.Code != c.status {
				t.Fatalf("status %d, want %d", w.Code, c.status)
			}
			wantPlain(t, c.status, w.Header().Get("Content-Type"), w.Body.String())
			if n := len(b.list()); n != 0 {
				t.Fatalf("%d Publish calls, want 0", n)
			}
			wantRefusedLines(t, lb, 1, fmt.Sprint(c.status))
		})
	}
	t.Run("5MiB_counting", func(t *testing.T) {
		b, lb, l := newListener(t)
		cr := &countingReader{left: MaxBody + 1<<20}
		r := httptest.NewRequest(http.MethodPost, Path, cr)
		w := serve(l, r)
		if w.Code != 413 {
			t.Fatalf("status %d, want 413", w.Code)
		}
		wantPlain(t, 413, w.Header().Get("Content-Type"), w.Body.String())
		if n := cr.read.Load(); n > MaxBody+1 {
			t.Fatalf("%d bytes read, want at most %d", n, MaxBody+1)
		}
		if n := len(b.list()); n != 0 {
			t.Fatalf("%d Publish calls, want 0", n)
		}
		wantRefusedLines(t, lb, 1, "413")
	})
}

// jsonValue decodes s into a Go value for a JSON-equal comparison.
func jsonValue(t *testing.T, s []byte) any {
	t.Helper()
	var v any
	if err := json.Unmarshal(s, &v); err != nil {
		t.Fatalf("not JSON %q: %v", s, err)
	}
	return v
}

// TestWebhookPublish verifies raw publication, identity, progress, and outcome logs.
// See openspec/specs/reverse-channel/spec.md, RV-3, RV-4, RV-5 and RV-28.
func TestYouTrackPublish(t *testing.T) {
	bodies := []string{`{"issue":"T1","resolved":true}`, `{"a":1}`, `[1,2]`, `"x"`, `5`, `null`, `true`, " {\"a\" : 1 } "}
	for _, body := range bodies {
		t.Run(body, func(t *testing.T) {
			b, lb, l := newListener(t)
			var ids []string
			for range 2 {
				r := httptest.NewRequest(http.MethodPost, Path, strings.NewReader(body))
				r.Header.Set("X-Marker", marker)
				r.SetBasicAuth("youtrack", marker)
				w := serve(l, r)
				if w.Code != 200 || w.Body.Len() != 0 {
					t.Fatalf("answer %d %q, want 200 with an empty body", w.Code, w.Body)
				}
			}
			calls := b.list()
			if len(calls) != 2 {
				t.Fatalf("%d Publish calls, want 2 (one per request)", len(calls))
			}
			for _, c := range calls {
				if c.subject != Subject {
					t.Fatalf("subject %s, want %s", c.subject, Subject)
				}
				if !reflect.DeepEqual(jsonValue(t, c.data), jsonValue(t, []byte(body))) {
					t.Fatalf("data %s, want the JSON value of %s", c.data, body)
				}
				if strings.Contains(string(c.data), marker) {
					t.Fatalf("data holds the marker: %s", c.data)
				}
				id, ok := strings.CutPrefix(c.msgID, "youtrack:")
				if !ok || len(id) != 26 {
					t.Fatalf("message id %q, want youtrack:<26-character ULID>", c.msgID)
				}
				if _, err := ulid.ParseStrict(id); err != nil {
					t.Fatalf("message id %q: %v", c.msgID, err)
				}
				ids = append(ids, id)
			}
			if ids[0] == ids[1] {
				t.Fatalf("two requests share the id %s", ids[0])
			}
			if b.other != 0 {
				t.Fatalf("%d bus calls other than Publish", b.other)
			}
			lines := logcheck.Find(lb.String(), "youtrack webhook published")
			if len(lines) != 2 {
				t.Fatalf("%d youtrack webhook published lines, want 2:\n%s", len(lines), lb)
			}
			for i, ln := range lines {
				if ln.Level != "INFO" || ln.String("status") != "200" || ln.String("event") != fmt.Sprint(101+i) {
					t.Fatalf("published line %v, want INFO status 200 event %d", ln.Fields, 101+i)
				}
			}
			if lb2 := logcheck.Find(lb.String(), "webhook stored"); len(lb2) != 0 {
				t.Fatalf("a webhook stored line: %v", lb2)
			}
			if n := len(logcheck.Lines(lb.String())); n != 2 {
				t.Fatalf("%d lines, want exactly one per success:\n%s", n, lb)
			}
		})
	}
	for _, perr := range []error{errors.New("test: publish failed"), context.DeadlineExceeded} {
		t.Run("error_"+perr.Error(), func(t *testing.T) {
			b, lb, l := newListener(t)
			b.err = perr
			w := serve(l, httptest.NewRequest(http.MethodPost, Path, strings.NewReader(`{"issue":"T1","resolved":true}`)))
			if w.Code != 500 {
				t.Fatalf("status %d, want 500", w.Code)
			}
			wantPlain(t, 500, w.Header().Get("Content-Type"), w.Body.String())
			wantRefusedLines(t, lb, 1, "500")
			if n := len(logcheck.Find(lb.String(), "youtrack webhook published")); n != 0 {
				t.Fatalf("%d published lines, want 0", n)
			}
		})
	}
}

// rawPostAndHangUp sends a POST of body to addr and closes the connection
// right after sending it.
func rawPostAndHangUp(t *testing.T, addr, body string) {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(c, "POST %s HTTP/1.1\r\nHost: aegis\r\nContent-Length: %d\r\n\r\n%s", Path, len(body), body)
	time.Sleep(100 * time.Millisecond)
	_ = c.Close()
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("not reached within %s: %s", d, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestWebhookCancellation verifies route handling and detached publication during shutdown.
// See openspec/specs/reverse-channel/spec.md, RV-1, RV-2, RV-3 and RV-28.
// See openspec/specs/process-lifecycle/spec.md, RV-6.
// See openspec/specs/ingestion/spec.md, IF-23.
func TestYouTrackDetached(t *testing.T) {
	const body = `{"issue":"T1","resolved":true}`
	t.Run("client_hangs_up", func(t *testing.T) {
		b, lb, l := newListener(t)
		b.delay = time.Second
		srv := httptest.NewServer(l)
		defer srv.Close()
		rawPostAndHangUp(t, srv.Listener.Addr().String(), body)
		waitFor(t, 5*time.Second, "the published line", func() bool {
			return len(logcheck.Find(lb.String(), "youtrack webhook published")) == 1
		})
		b.mu.Lock()
		defer b.mu.Unlock()
		if len(b.ctxErrAt) != 1 || b.ctxErrAt[0] != nil {
			t.Fatalf("publish context errors %v, want one publish with a context not cancelled", b.ctxErrAt)
		}
	})
	t.Run("drain", func(t *testing.T) {
		b, _, l := newListener(t)
		b.delay = time.Second
		srv := httptest.NewServer(l)
		defer srv.Close()
		got := make(chan int, 1)
		go func() {
			resp, err := http.Post(srv.URL+Path, "application/json", strings.NewReader(body))
			if err != nil {
				got <- 0
				return
			}
			resp.Body.Close()
			got <- resp.StatusCode
		}()
		waitFor(t, 5*time.Second, "the request in flight", func() bool { return len(b.list()) == 1 })
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Config.Shutdown(ctx); err != nil {
			t.Fatalf("shutdown: %v", err)
		}
		if st := <-got; st != 200 {
			t.Fatalf("status %d, want 200 after the drain", st)
		}
	})
	t.Run("two_at_once", func(t *testing.T) {
		b, _, l := newListener(t)
		b.delay = time.Second
		srv := httptest.NewServer(l)
		defer srv.Close()
		var wg sync.WaitGroup
		statuses := make([]int, 2)
		for i := range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := http.Post(srv.URL+Path, "application/json", strings.NewReader(body))
				if err != nil {
					return
				}
				resp.Body.Close()
				statuses[i] = resp.StatusCode
			}()
		}
		wg.Wait()
		if b.max() != 2 {
			t.Fatalf("at most %d Publish calls at once, want both inside before either returns", b.max())
		}
		if statuses[0] != 200 || statuses[1] != 200 {
			t.Fatalf("statuses %v, want both 200", statuses)
		}
	})
	t.Run("error_after_hang_up", func(t *testing.T) {
		b, lb, l := newListener(t)
		b.delay = time.Second
		b.err = errors.New("test: connection closed after the drain")
		srv := httptest.NewServer(l)
		defer srv.Close()
		rawPostAndHangUp(t, srv.Listener.Addr().String(), body)
		waitFor(t, 5*time.Second, "the refused line", func() bool {
			return len(logcheck.Find(lb.String(), "webhook refused")) == 1
		})
		wantRefusedLines(t, lb, 1, "500")
		if n := len(logcheck.Find(lb.String(), "youtrack webhook published")); n != 0 {
			t.Fatalf("%d published lines, want 0", n)
		}
	})
}
