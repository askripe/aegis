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

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
)

const oneAlert = `{"version":"4","status":"firing","alerts":[{"status":"firing","labels":{"alertname":"T"}}]}`

// TestStartOrder verifies that the listener opens only after dependencies and
// consumers are ready.
// See openspec/specs/process-lifecycle/spec.md, IF-15.
func TestStartOrder(t *testing.T) {
	s := testnats.Start(t)
	addr := freePort(t)
	cfg := testConfig(s, addr)

	// Dial the listen address from before the start until the first connection.
	type firstConn struct {
		failures int
		streams  []error
		consumer bool
	}
	first := make(chan firstConn, 1)
	started := make(chan struct{})
	go func() {
		close(started)
		var fails int
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			c, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				fails++
				time.Sleep(2 * time.Millisecond)
				continue
			}
			// The listener accepted its first connection: read the server state now.
			fc := firstConn{failures: fails}
			for _, name := range []string{"AEGIS", "KV_aegis", "KV_aegis_records", "KV_aegis_outbox"} {
				_, err := s.Stream(name)
				fc.streams = append(fc.streams, err)
			}
			fc.consumer = s.ConsumerExists("AEGIS", "bc12")
			c.Close()
			first <- fc
			return
		}
		close(first)
	}()
	<-started

	lb := &logBuf{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, cfg, Options{
			Logger:    slog.New(slog.NewJSONHandler(lb, nil)),
			Consumers: []Consumer{{Spec: bus.ConsumerSpec{Name: "bc12", Subject: "aegis.bc12"}, Handler: func(context.Context, bus.Message) error { return nil }}},
		})
	}()
	fc, ok := <-first
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	checkLog(t, lb)
	if !ok {
		t.Fatal("the listener never accepted a connection")
	}
	if fc.failures == 0 {
		t.Fatal("the first dial already succeeded: the check did not start before the listener")
	}
	for i, err := range fc.streams {
		if err != nil {
			t.Fatalf("store %d did not exist at the first accepted connection: %v", i, err)
		}
	}
	if !fc.consumer {
		t.Fatal("the test consumer did not exist at the first accepted connection")
	}
	// The log shows the same order: connect, stores, consumer, then listening.
	msgs := logcheck.Msgs(lb.String())
	idx := func(m string) int {
		for i, x := range msgs {
			if x == m {
				return i
			}
		}
		return -1
	}
	order := []string{"NATS connected", "store ready", "consumer started", "listening"}
	for i := 1; i < len(order); i++ {
		if idx(order[i-1]) < 0 || idx(order[i-1]) > idx(order[i]) {
			t.Fatalf("log order %v, want %v", msgs, order)
		}
	}
	var ready int
	for _, m := range msgs[:idx("listening")] {
		if m == "store ready" {
			ready++
		}
	}
	if ready != 4 {
		t.Fatalf("%d store ready lines before listening, want 4", ready)
	}
}

// TestNATSLost verifies terminal NATS loss and refusal of subsequent ingestion.
// See openspec/specs/process-lifecycle/spec.md, IF-17.
// See openspec/specs/ingestion/spec.md, MOD-12.
func TestNATSLost(t *testing.T) {
	s := testnats.Start(t)
	r := startCore(t, testConfig(s, "127.0.0.1:0"), Options{})

	s.Stop()
	start := time.Now()
	status, body := post(t, r.base, oneAlert)
	elapsed := time.Since(start)
	if status != http.StatusInternalServerError {
		t.Fatalf("webhook with the server stopped: %d %q, want 500", status, body)
	}
	if elapsed > 10*time.Second {
		t.Fatalf("the 500 came %s after the request, want at most 10 s", elapsed)
	}

	s.Restart()
	eventually(t, 20*time.Second, "NATS connection restored", func() bool { return r.log.has("NATS connection restored") })
	if !r.log.has("NATS connection lost") {
		t.Fatal("no NATS connection lost line")
	}
	// Nothing of the refused request was written later.
	time.Sleep(time.Second)
	if n := msgs(t, s, "KV_aegis_records"); n != 0 {
		t.Fatalf("%d records after the refused webhook, want 0", n)
	}
	// Count only aegis.alert: linking also writes aegis.link into AEGIS.
	if n := alertMsgs(t, s); n != 0 {
		t.Fatalf("%d events after the refused webhook, want 0", n)
	}

	// The next webhook succeeds.
	status, body = post(t, r.base, oneAlert)
	if status != http.StatusOK {
		t.Fatalf("webhook after the reconnect: %d %q, want 200", status, body)
	}
	a := decodeAnswer(t, body)
	if len(a.Events) != 1 {
		t.Fatalf("answer %+v, want one event", a)
	}
	if n := msgs(t, s, "KV_aegis_records"); n != 1 {
		t.Fatalf("%d records, want 1", n)
	}
	if n := alertMsgs(t, s); n != 1 {
		t.Fatalf("%d events, want 1", n)
	}
	refused := logcheck.Find(r.log.String(), "webhook refused")
	if len(refused) != 1 || refused[0].String("status") != "500" {
		t.Fatalf("webhook refused lines %v, want one with status 500", refused)
	}
}

// TestHTTPServerLimits verifies the shared HTTP server's bounded request and
// idle handling.
// See openspec/specs/process-lifecycle/spec.md, IF-19.
func TestHTTPServerLimits(t *testing.T) {
	t.Run("only_header_timeout", func(t *testing.T) {
		srv := newServer(http.NotFoundHandler(), slog.New(slog.DiscardHandler))
		if srv.ReadHeaderTimeout != 10*time.Second || srv.ReadTimeout != 0 || srv.WriteTimeout != 0 || srv.IdleTimeout != 0 {
			t.Fatalf("server timeouts: header %s, read %s, write %s, idle %s; want 10s and no other",
				srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
		}
		if !srv.DisableGeneralOptionsHandler {
			t.Fatal("net/http's general OPTIONS handler is on")
		}
	})

	s := testnats.Start(t)
	r := startCore(t, testConfig(s, "127.0.0.1:0"), Options{})
	addr := strings.TrimPrefix(r.base, "http://")

	t.Run("options_star_not_found", func(t *testing.T) {
		t.Parallel()
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(10 * time.Second))
		// Sent raw: "OPTIONS *" reaches the router, which knows no path "*".
		if _, err := io.WriteString(c, "OPTIONS * HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") {
			t.Fatalf("OPTIONS *: status %d, Content-Type %q, body %q; want 404 plain text", resp.StatusCode, resp.Header.Get("Content-Type"), b)
		}
		eventually(t, 5*time.Second, "a webhook refused line with status 404", func() bool {
			for _, l := range logcheck.Find(r.log.String(), "webhook refused") {
				if l.String("status") == "404" {
					return true
				}
			}
			return false
		})
	})

	t.Run("incomplete_header_disconnected", func(t *testing.T) {
		t.Parallel()
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		start := time.Now()
		if _, err := io.WriteString(c, "POST /v1/alertmanager HTTP/1.1\r\nHost: test\r\n"); err != nil {
			t.Fatal(err)
		}
		_ = c.SetReadDeadline(time.Now().Add(20 * time.Second))
		_, err = io.ReadAll(c) // returns when the server closes the connection
		elapsed := time.Since(start)
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Fatalf("not disconnected within 20 s")
		}
		if elapsed < 9*time.Second || elapsed > 13*time.Second {
			t.Fatalf("disconnected after %s, want the 10 s header timeout", elapsed)
		}
	})

	t.Run("slow_body_answered", func(t *testing.T) {
		t.Parallel()
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		body := oneAlert
		if _, err := fmt.Fprintf(c, "POST /v1/alertmanager HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n", len(body)); err != nil {
			t.Fatal(err)
		}
		// The body in 16 pieces, one per second: 15 s from the first to the last.
		const pieces = 16
		step := (len(body) + pieces - 1) / pieces
		start := time.Now()
		for i := 0; i < len(body); i += step {
			if i > 0 {
				time.Sleep(time.Second)
			}
			if _, err := io.WriteString(c, body[i:min(i+step, len(body))]); err != nil {
				t.Fatalf("write after %s: %v", time.Since(start), err)
			}
		}
		if took := time.Since(start); took < 14*time.Second {
			t.Fatalf("the body took only %s to send", took)
		}
		br := bufio.NewReader(c)
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("slow body: status %d, want 200", resp.StatusCode)
		}

		// No idle timeout either: the same connection still serves after 12 s.
		time.Sleep(12 * time.Second)
		if _, err := fmt.Fprintf(c, "POST /v1/alertmanager HTTP/1.1\r\nHost: test\r\nContent-Length: %d\r\n\r\n%s", len(body), body); err != nil {
			t.Fatalf("second request: %v", err)
		}
		resp, err = http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("second response after an idle connection: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("second request: status %d, want 200", resp.StatusCode)
		}
	})
}
