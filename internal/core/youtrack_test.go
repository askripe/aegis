package core

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/askripe/aegis/internal/testyt"
)

// rawAnswer is one answer read off a raw connection.
type rawAnswer struct {
	status int
	header http.Header
	body   string
}

// rawRequest sends method and path as raw bytes, so no client cleans the path,
// and omits Content-Type.
func rawRequest(t *testing.T, addr, method, path, body string) rawAnswer {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	fmt.Fprintf(c, "%s %s HTTP/1.1\r\nHost: aegis\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", method, path, len(body), body)
	resp, err := http.ReadResponse(bufio.NewReader(c), &http.Request{Method: method})
	if err != nil {
		t.Fatalf("%s %s: read answer: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return rawAnswer{status: resp.StatusCode, header: resp.Header, body: string(b)}
}

// youtrackMsgs is the number of aegis.youtrack messages of stream AEGIS.
func youtrackMsgs(t *testing.T, s *testnats.Server) uint64 {
	t.Helper()
	var out struct {
		State struct {
			Subjects map[string]uint64 `json:"subjects"`
		} `json:"state"`
	}
	if err := s.JS("STREAM.INFO.AEGIS", map[string]any{"subjects_filter": "aegis.youtrack"}, &out); err != nil {
		t.Fatalf("stream info: %v", err)
	}
	return out.State.Subjects["aegis.youtrack"]
}

// wantPlainText fails unless the answer's body is the plain-text status text.
func wantPlainText(t *testing.T, what string, a rawAnswer) {
	t.Helper()
	if !strings.HasPrefix(a.header.Get("Content-Type"), "text/plain") || strings.TrimSpace(a.body) != http.StatusText(a.status) {
		t.Fatalf("%s: Content-Type %q body %q, want the plain-text status text only", what, a.header.Get("Content-Type"), a.body)
	}
}

// TestYouTrackRouting verifies that the shared listener preserves the exact
// reverse endpoint boundary and refuses unclean route forms.
// See openspec/specs/reverse-channel/spec.md, RV-1, RV-2 and RV-26.
// See openspec/specs/process-lifecycle/spec.md, IF-19.
func TestYouTrackRouting(t *testing.T) {
	s := testnats.Start(t)
	r := startCore(t, testConfig(s, "127.0.0.1:0"), Options{})
	addr := strings.TrimPrefix(r.base, "http://")
	const event = `{"issue":"T1","resolved":true}`

	if a := rawRequest(t, addr, "POST", "/v1/youtrack", event); a.status != 200 || a.body != "" {
		t.Fatalf("POST /v1/youtrack: %d %q, want 200 with an empty body", a.status, a.body)
	}
	if a := rawRequest(t, addr, "POST", "/v1/youtrack?a=1&b=2", event); a.status != 200 {
		t.Fatalf("POST /v1/youtrack with a query: %d, want 200 (query ignored)", a.status)
	}
	eventually(t, 10*time.Second, "two events stored", func() bool { return youtrackMsgs(t, s) == 2 })
	before := youtrackMsgs(t, s)

	for _, m := range []string{"GET", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"} {
		a := rawRequest(t, addr, m, "/v1/youtrack", "")
		if a.status != 405 || a.header.Get("Allow") != "POST" {
			t.Fatalf("%s /v1/youtrack: %d Allow %q, want 405 Allow POST", m, a.status, a.header.Get("Allow"))
		}
		if m != "HEAD" {
			wantPlainText(t, m+" /v1/youtrack", a)
		}
	}
	for _, p := range []string{"/v1/youtrack/", "/v1//youtrack", "/v1/./youtrack", "/V1/youtrack", "/v1/%79outrack", "/v1/youtrack/x"} {
		a := rawRequest(t, addr, "POST", p, event)
		if a.status != 404 {
			t.Fatalf("POST %s: %d, want 404", p, a.status)
		}
		wantPlainText(t, "POST "+p, a)
	}
	if n := youtrackMsgs(t, s); n != before {
		t.Fatalf("%d aegis.youtrack messages after the refusals, want still %d", n, before)
	}
	if a := rawRequest(t, addr, "POST", "/v1/alertmanager", `{"alerts":[]}`); a.status != 200 {
		t.Fatalf("POST /v1/alertmanager: %d, want 200", a.status)
	}
	if a := rawRequest(t, addr, "GET", "/v1/alertmanager", ""); a.status != 405 {
		t.Fatalf("GET /v1/alertmanager: %d, want 405", a.status)
	}
}

// TestYouTrackStartStop verifies shared startup readiness and graceful reverse
// listener shutdown without reverse-specific configuration.
// See openspec/specs/process-lifecycle/spec.md, IF-15, RV-6 and RV-25.
func TestYouTrackStartStop(t *testing.T) {
	s := testnats.Start(t)
	yt := testyt.Start(t)
	var (
		addr   string
		cancel context.CancelCauseFunc
		done   chan error
		fa     ytFirst
	)
	// freePort closes its listener, so a parallel test binary can take the
	// port before the core binds it. The core then fails to listen with
	// «address already in use»; the attempt is dropped and repeated with a new
	// port.
	for attempt := 1; ; attempt++ {
		var retry bool
		addr, _, cancel, done, fa, retry = startYouTrackCore(t, s, yt)
		if !retry {
			break
		}
		if attempt == 5 {
			t.Fatal("the core could not bind a free port in 5 attempts")
		}
	}
	if fa.status != 200 {
		t.Fatalf("first answer %d, want 200", fa.status)
	}
	msgs := logcheck.Msgs(fa.log)
	listening, published := -1, -1
	for i, m := range msgs {
		if m == "listening" && listening < 0 {
			listening = i
		}
		if m == "youtrack webhook published" && published < 0 {
			published = i
		}
	}
	if listening < 0 {
		t.Fatalf("the first answer came before the listening line:\n%s", fa.log)
	}
	if published >= 0 && published < listening {
		t.Fatalf("a youtrack webhook published line stands before listening:\n%s", fa.log)
	}
	if fa.ytReqs != 0 {
		t.Fatalf("the fake YouTrack recorded %d requests at the start, want 0", fa.ytReqs)
	}

	cancel(Stop{Signal: "SIGTERM"})
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err == nil {
		c.Close()
		t.Fatal("a new connection was accepted after the stop")
	}
	if !strings.Contains(err.Error(), "refused") {
		t.Fatalf("dial after the stop: %v, want connection refused", err)
	}
}

// ytFirst is the first answer the startup client gets and the state then.
type ytFirst struct {
	status int
	log    string
	ytReqs int
}

// startYouTrackCore starts the core on a fresh freePort while a client sends
// POST /v1/youtrack in a loop from before startup and
// records the log as it stood at its first answer. retry is true when the
// core could not listen because another process took the port first.
func startYouTrackCore(t *testing.T, s *testnats.Server, yt *testyt.Server) (addr string, lb *logBuf, cancel context.CancelCauseFunc, done chan error, fa ytFirst, retry bool) {
	t.Helper()
	addr = freePort(t)
	cfg := testConfig(s, addr)
	cfg.YouTrackBaseURL = yt.URL()
	cfg.YouTrackToken = "test-youtrack-token-not-secret"
	lb = &logBuf{}

	stop := make(chan struct{})
	firstAnswer := make(chan ytFirst, 1)
	go func() {
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			select {
			case <-stop:
				close(firstAnswer)
				return
			default:
			}
			c, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				time.Sleep(2 * time.Millisecond)
				continue
			}
			body := `{"issue":"T1","resolved":true}`
			fmt.Fprintf(c, "POST /v1/youtrack HTTP/1.1\r\nHost: aegis\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(body), body)
			resp, err := http.ReadResponse(bufio.NewReader(c), nil)
			if err != nil {
				c.Close()
				continue
			}
			resp.Body.Close()
			c.Close()
			firstAnswer <- ytFirst{status: resp.StatusCode, log: lb.String(), ytReqs: len(yt.Requests())}
			return
		}
		close(firstAnswer)
	}()

	var ctx context.Context
	ctx, cancel = context.WithCancelCause(context.Background())
	done = make(chan error, 1)
	go func() { done <- Run(ctx, cfg, Options{Logger: slog.New(slog.NewJSONHandler(lb, nil))}) }()

	inUse := func(err error) bool {
		return err != nil && strings.Contains(err.Error(), "address already in use")
	}
	select {
	case err := <-done:
		close(stop)
		<-firstAnswer
		cancel(nil)
		if inUse(err) {
			return addr, lb, cancel, done, fa, true
		}
		t.Cleanup(func() { checkLog(t, lb) })
		t.Fatalf("Run returned before the first answer: %v", err)
	case a, ok := <-firstAnswer:
		if !ok {
			t.Fatal("no answer within 30 s")
		}
		fa = a
	}
	// An answer other than 200 may come from the process that took the port;
	// the core then stops with «address already in use».
	if fa.status != 200 {
		select {
		case err := <-done:
			cancel(nil)
			if inUse(err) {
				return addr, lb, cancel, done, fa, true
			}
			done <- err
		case <-time.After(5 * time.Second):
		}
	}
	t.Cleanup(func() { checkLog(t, lb) })
	return addr, lb, cancel, done, fa, false
}
