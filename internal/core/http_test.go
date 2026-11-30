package core

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// cb21Proc is a listen.http test procedure with a check that fails
// on a member "fail", a records read whose key the body may name (the test
// store holds it while the test wants), and the publish of the body.
const cb21Proc = `name: cb21
listen:
  http: /v1/cb21
steps:
  - do: assert
    checks:
      - that: '!has(input.data.fail)'
        error: '"cb21 run failed"'
  - name: held
    do: store_get
    store: records
    key: 'has(input.data.key) ? input.data.key : "cb21.none"'
  - name: event
    do: publish_event
    subject: aegis.cb21
    raw: 'input.raw'
    error: '"publish: " + cause'
`

// holdStore holds a Get of a key with the prefix "cb21.hold" until release is
// closed, and reports the context error the held call saw.
type holdStore struct {
	store.Store
	entered chan string
	release chan struct{}
	ctxErr  chan error
}

func (h *holdStore) Get(ctx context.Context, key string) (store.Entry, error) {
	if strings.HasPrefix(key, "cb21.hold") {
		h.entered <- key
		select {
		case <-h.release:
		case <-ctx.Done():
		}
		h.ctxErr <- ctx.Err()
	}
	return h.Store.Get(ctx, key)
}

// switchEntropy switches ULID entropy between crypto/rand and a failure.
type switchEntropy struct{ fail atomic.Bool }

func (e *switchEntropy) Read(p []byte) (int, error) {
	if e.fail.Load() {
		return 0, errors.New("test: entropy failed")
	}
	return rand.Read(p)
}

// TestHTTPTrigger verifies the procedure HTTP trigger's routing, body boundary,
// response mapping, and refusal paths.
// See openspec/specs/procedure-runtime/spec.md, PRC-18.
func TestHTTPTrigger(t *testing.T) {
	s := testnats.Start(t)
	cfg := testConfig(s, "127.0.0.1:0")
	cfg.ProceduresDir = writeProcs(t, map[string]string{"cb21.yaml": cb21Proc})
	hold := &holdStore{entered: make(chan string, 4), release: make(chan struct{}), ctxErr: make(chan error, 4)}
	ent := &switchEntropy{}
	c := startCore(t, cfg, Options{
		WrapRecords: func(st store.Store) store.Store { hold.Store = st; return hold },
		Entropy:     ent,
	})
	addr := strings.TrimPrefix(c.base, "http://")
	client := &http.Client{Timeout: 30 * time.Second}

	send := func(method, path, body string) (int, http.Header, string) {
		t.Helper()
		req, err := http.NewRequest(method, c.base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, resp.Header, string(b)
	}
	refusals := func() []logcheck.Line { return logcheck.Find(c.log.String(), "webhook refused") }
	// wantRefused: the status, the plain status text, and exactly one new
	// webhook refused line with the status and the error text.
	wantRefused := func(name string, before, status int, body string, errText func(string) bool) {
		t.Helper()
		if body != http.StatusText(status)+"\n" {
			t.Fatalf("%s: body %q, want the plain status text %q", name, body, http.StatusText(status))
		}
		ls := refusals()
		if len(ls) != before+1 {
			t.Fatalf("%s: %d new webhook refused lines, want 1:\n%s", name, len(ls)-before, c.log)
		}
		l := ls[len(ls)-1]
		if l.Level != "WARN" || l.String("status") != fmt.Sprint(status) || !errText(l.String("error")) {
			t.Fatalf("%s: webhook refused line %v (level %s)", name, l.Fields, l.Level)
		}
	}
	is := func(want string) func(string) bool { return func(s string) bool { return s == want } }
	events := func() uint64 { return msgs(t, s, "AEGIS") }

	t.Run("method", func(t *testing.T) {
		n := len(refusals())
		st, h, body := send(http.MethodGet, "/v1/cb21", "")
		if st != 405 || h.Get("Allow") != "POST" {
			t.Fatalf("GET: %d Allow %q, want 405 Allow POST", st, h.Get("Allow"))
		}
		wantRefused("GET", n, 405, body, is("method not allowed"))
	})
	t.Run("too_large", func(t *testing.T) {
		n := len(refusals())
		st, _, body := send(http.MethodPost, "/v1/cb21", strings.Repeat("a", maxBody+1))
		if st != 413 {
			t.Fatalf("over 4 MiB: %d, want 413", st)
		}
		wantRefused("over 4 MiB", n, 413, body, is("body over 4194304 bytes"))
	})
	t.Run("body_read", func(t *testing.T) {
		n := len(refusals())
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
		// The announced body is longer than what is sent: the read fails.
		fmt.Fprintf(conn, "POST /v1/cb21 HTTP/1.1\r\nHost: aegis\r\nContent-Length: 100\r\n\r\n{\"a\":1}")
		_ = conn.(*net.TCPConn).CloseWrite()
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatalf("read the answer: %v", err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 400 {
			t.Fatalf("failing body read: %d, want 400", resp.StatusCode)
		}
		wantRefused("body read", n, 400, string(b), is("body read: unexpected EOF"))
	})
	t.Run("not_utf8", func(t *testing.T) {
		n := len(refusals())
		st, _, body := send(http.MethodPost, "/v1/cb21", "\"\xff\"")
		if st != 400 {
			t.Fatalf("non-UTF-8: %d, want 400", st)
		}
		wantRefused("non-UTF-8", n, 400, body, is("body is not valid UTF-8"))
	})
	t.Run("not_json", func(t *testing.T) {
		n := len(refusals())
		st, _, body := send(http.MethodPost, "/v1/cb21", `{"a":1} x`)
		if st != 400 {
			t.Fatalf("not JSON: %d, want 400", st)
		}
		wantRefused("not JSON", n, 400, body, is("body is not valid JSON"))
	})
	t.Run("number_out_of_range_before_input_id", func(t *testing.T) {
		ent.fail.Store(true) // the parse comes before input.id: still 400
		defer ent.fail.Store(false)
		n, ev := len(refusals()), events()
		st, _, body := send(http.MethodPost, "/v1/cb21", `{"n":1e400}`)
		if st != 400 {
			t.Fatalf("1e400: %d, want 400", st)
		}
		wantRefused("1e400", n, 400, body, is("json: cannot unmarshal number 1e400 into Go value of type float64"))
		if events() != ev {
			t.Fatal("1e400 published an event")
		}
	})
	t.Run("input_id", func(t *testing.T) {
		ent.fail.Store(true)
		defer ent.fail.Store(false)
		n, ev := len(refusals()), events()
		st, _, body := send(http.MethodPost, "/v1/cb21", `{"a":1}`)
		if st != 500 {
			t.Fatalf("failing input.id: %d, want 500", st)
		}
		wantRefused("input id", n, 500, body, func(e string) bool {
			return strings.HasPrefix(e, "cb21: input id: ") && strings.Contains(e, "test: entropy failed")
		})
		if events() != ev {
			t.Fatal("a failing input.id published an event")
		}
	})
	t.Run("run_failed", func(t *testing.T) {
		n, ev := len(refusals()), events()
		st, _, body := send(http.MethodPost, "/v1/cb21", `{"fail":true}`)
		if st != 500 {
			t.Fatalf("failed run: %d, want 500", st)
		}
		wantRefused("failed run", n, 500, body, is("cb21 run failed"))
		if events() != ev {
			t.Fatal("a failed run published an event")
		}
	})
	t.Run("publish_too_large", func(t *testing.T) {
		n, ev := len(refusals()), events()
		st, _, body := send(http.MethodPost, "/v1/cb21", `{"pad":"`+strings.Repeat("a", 2<<20)+`"}`)
		if st != 413 {
			t.Fatalf("publish refused for size: %d, want 413", st)
		}
		wantRefused("publish for size", n, 413, body, func(e string) bool {
			return strings.HasPrefix(e, "publish: ") && strings.Contains(e, "nats: maximum payload exceeded")
		})
		if events() != ev {
			t.Fatal("a refused publish stored an event")
		}
	})
	t.Run("success", func(t *testing.T) {
		n, ev := len(refusals()), events()
		st, _, body := send(http.MethodPost, "/v1/cb21", `{"a":1}`)
		if st != 200 || body != "" {
			t.Fatalf("success: %d %q, want 200 with an empty body", st, body)
		}
		if len(refusals()) != n {
			t.Fatal("a success wrote webhook refused")
		}
		if events() != ev+1 {
			t.Fatalf("a success stored %d events, want 1", events()-ev)
		}
	})
	t.Run("exact_path", func(t *testing.T) {
		ev := events()
		for _, p := range []string{"/v1/cb21/", "/v1/%63b21", "/v1/cb21x", "/v1"} {
			n := len(refusals())
			st, _, body := send(http.MethodPost, p, `{"a":1}`)
			if st != 404 {
				t.Fatalf("POST %s: %d, want the router's 404", p, st)
			}
			wantRefused("POST "+p, n, 404, body, func(string) bool { return true })
		}
		if events() != ev {
			t.Fatal("a path other than the procedure's ran the procedure")
		}
		// Every other path goes to the Alertmanager router.
		st, body := post(t, c.base, oneAlert)
		if st != 200 {
			t.Fatalf("POST /v1/alertmanager: %d %q, want 200", st, body)
		}
		if a := decodeAnswer(t, body); a.Record == "" || len(a.Events) != 1 {
			t.Fatalf("Alertmanager answer %+v", a)
		}
	})
	t.Run("concurrent", func(t *testing.T) {
		ev := events()
		var wg sync.WaitGroup
		sts := make([]int, 2)
		for i := range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req, _ := http.NewRequest(http.MethodPost, c.base+"/v1/cb21", strings.NewReader(fmt.Sprintf(`{"key":"cb21.hold.%d"}`, i)))
				resp, err := client.Do(req)
				if err != nil {
					return
				}
				resp.Body.Close()
				sts[i] = resp.StatusCode
			}()
		}
		// Both runs are inside the held read at the same time.
		for i := range 2 {
			select {
			case <-hold.entered:
			case <-time.After(4 * time.Second):
				t.Fatalf("%d of 2 runs entered the read: the runs are not concurrent", i)
			}
		}
		hold.release <- struct{}{}
		hold.release <- struct{}{}
		wg.Wait()
		for range 2 {
			if err := <-hold.ctxErr; err != nil {
				t.Fatalf("held read ended with %v", err)
			}
		}
		if sts[0] != 200 || sts[1] != 200 || events() != ev+2 {
			t.Fatalf("concurrent runs: %v, %d events, want 200 200 and 2", sts, events()-ev)
		}
	})
	t.Run("detached", func(t *testing.T) {
		ev := events()
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		b := `{"key":"cb21.hold.detached"}`
		fmt.Fprintf(conn, "POST /v1/cb21 HTTP/1.1\r\nHost: aegis\r\nContent-Length: %d\r\n\r\n%s", len(b), b)
		select {
		case <-hold.entered:
		case <-time.After(4 * time.Second):
			t.Fatal("the run did not reach the held read")
		}
		conn.Close() // the client goes away during the run
		time.Sleep(300 * time.Millisecond)
		hold.release <- struct{}{}
		if err := <-hold.ctxErr; err != nil {
			t.Fatalf("the run's context ended with the client: %v", err)
		}
		eventually(t, 5*time.Second, "the detached run published its event", func() bool { return events() == ev+1 })
	})
}
