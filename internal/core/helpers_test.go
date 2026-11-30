package core

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
)

func init() {
	// OBX-8 extends the retained v1 IF-20 vocabulary tested by this package.
	logcheck.Table["outbox published"] = logcheck.Row{Level: "INFO", Keys: []string{"subject", "msg_id"}, Optional: []string{"key", "pid"}}
	logcheck.Table["outbox flush deferred"] = logcheck.Row{Level: "WARN", Keys: []string{"error"}, Optional: []string{"key", "pid"}}
	logcheck.Table["outbox orphaned"] = logcheck.Row{Level: "WARN", Keys: []string{"key", "age_s"}}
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

func (l *logBuf) has(msg string) bool { return len(logcheck.Find(l.String(), msg)) > 0 }

func testConfig(s *testnats.Server, listen string) config.Config {
	return config.Config{
		NATSURL:           s.URL(),
		NATSUser:          testnats.User,
		NATSStream:        "AEGIS",
		NATSKVBucket:      "aegis",
		NATSRecordsBucket: "aegis_records",
		HTTPListen:        listen,
		NATSPassword:      testnats.Password,
		ProceduresDir:     nowDir,
	}
}

// running is a core started by startCore.
type running struct {
	base string // http://127.0.0.1:<port>
	log  *logBuf
	stop func() error
}

// addrListener reports the bound address of the wrapped listener.
func addrListener(addrs chan<- net.Addr) func(net.Listener) net.Listener {
	return func(ln net.Listener) net.Listener {
		addrs <- ln.Addr()
		return ln
	}
}

// startCore runs Run in a goroutine with the binary's JSON logger and waits for
// the listener. The core is stopped when the test ends, and its log is then
// checked against the structured-log table.
func startCore(t *testing.T, cfg config.Config, opts Options) *running {
	t.Helper()
	lb := &logBuf{}
	opts.Logger = slog.New(slog.NewJSONHandler(lb, nil))
	addrs := make(chan net.Addr, 1)
	opts.WrapListener = addrListener(addrs)
	ctx, cancel := context.WithCancelCause(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg, opts) }()
	var once sync.Once
	var runErr error
	stop := func() error {
		once.Do(func() {
			cancel(Stop{Signal: "SIGTERM"})
			runErr = <-done
		})
		return runErr
	}
	t.Cleanup(func() {
		_ = stop()
		checkLog(t, lb)
	})
	select {
	case a := <-addrs:
		return &running{base: "http://" + a.String(), log: lb, stop: stop}
	case err := <-done:
		t.Fatalf("Run returned before listening: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("the core did not listen within 20 s")
	}
	return nil
}

// checkLog fails for every line outside the structured-log table and for a
// password in the log.
func checkLog(t *testing.T, lb *logBuf) {
	t.Helper()
	for _, err := range logcheck.CheckAll(lb.String()) {
		t.Errorf("log line not in the IF-20 table: %v", err)
	}
	if strings.Contains(lb.String(), testnats.Password) {
		t.Errorf("the log holds the NATS password")
	}
}

// post sends a webhook and returns the status and body.
func post(t *testing.T, base, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/v1/alertmanager", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

type answer struct {
	Record string   `json:"record"`
	Events []uint64 `json:"events"`
}

func decodeAnswer(t *testing.T, body string) answer {
	t.Helper()
	var a answer
	if err := json.Unmarshal([]byte(body), &a); err != nil {
		t.Fatalf("200 body %q: %v", body, err)
	}
	return a
}

// msgs is the number of messages of a stream on the server.
func msgs(t *testing.T, s *testnats.Server, stream string) uint64 {
	t.Helper()
	si, err := s.Stream(stream)
	if err != nil {
		t.Fatalf("stream %s: %v", stream, err)
	}
	return si.State.Msgs
}

func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("not reached within %s: %s", d, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// freePort returns a 127.0.0.1 address whose port nothing listens on.
func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}
