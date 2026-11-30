package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/askripe/aegis/internal/testyt"
	"github.com/nats-io/nats-server/v2/server"
)

// TestMain runs the binary instead of the tests in a child process (envChild).
func TestMain(m *testing.M) {
	if os.Getenv(envChild) == "1" {
		childMain()
		return
	}
	os.Exit(m.Run())
}

// scenario is one run of the binary that a test asserts; it returns the output
// so the structured-log test can check every line.
type scenario func(t *testing.T) string

// --- NATS unreachable ------------------------------------------------------

func scenarioNoNATS(t *testing.T) string {
	port := closedPort(t)
	url := fmt.Sprintf("nats://127.0.0.1:%d", port)
	c := startChild(t, childOpts{config: writeConfig(t, url, "127.0.0.1:0")})
	e := c.wait(60 * time.Second)
	c.wantEnd(e, 1, "start failed")
	// An unreachable NATS startup fails with exit 1 within 45 seconds.
	// See openspec/specs/process-lifecycle/spec.md, IF-16 and IF-21.
	if e.after > 45*time.Second {
		t.Fatalf("exit after %s, want at most 45 s", e.after)
	}
	l := logcheck.Find(c.out.String(), "start failed")[0]
	if !strings.Contains(l.String("error"), url) {
		t.Fatalf("start failed line %v does not name the URL %s", l.Fields, url)
	}
	if n := c.count("NATS connect attempt failed"); n < 2 {
		t.Fatalf("%d connect attempts, want one every 2 s", n)
	}
	if strings.Contains(c.out.String(), testnats.Password) {
		t.Fatalf("the output holds the password:\n%s", c.out)
	}
	return c.out.String()
}

// TestBinaryNATSUnreachable verifies bounded startup failure and exit status.
// See openspec/specs/process-lifecycle/spec.md, IF-16 and IF-21.
func TestStartNoNATS(t *testing.T) {
	t.Parallel()
	scenarioNoNATS(t)
}

// --- Stop during startup ---------------------------------------------------

// scenarioStopDuring sends sig while the start is in phase: "connect" (the
// connect loop, "ensure" for storage setup, or "consumer" for consumer creation.
func scenarioStopDuring(phase string, sig syscall.Signal) scenario {
	return func(t *testing.T) string {
		o := childOpts{}
		var proxy *natsProxy
		switch phase {
		case "connect":
			o.config = writeConfig(t, fmt.Sprintf("nats://127.0.0.1:%d", closedPort(t)), "127.0.0.1:0")
		case "ensure", "consumer":
			s := testnats.Start(t)
			stallOn := "$JS.API.STREAM.INFO."
			if phase == "consumer" {
				stallOn = "$JS.API.CONSUMER.CREATE."
				o.consumer = &childConsumer{Name: "bc17", Subject: "aegis.bc17"}
			}
			proxy = startProxy(t, hostPort(s.URL()), stallOn)
			o.config = writeConfig(t, proxy.url(), "127.0.0.1:0")
		}
		c := startChild(t, o)
		if phase == "connect" {
			c.waitLine(10*time.Second, "NATS connect attempt failed")
		} else {
			proxy.waitStalled(10 * time.Second)
		}
		c.signal(sig)
		e := c.wait(10 * time.Second)
		c.wantEnd(e, 0, "stopped before start completed")
		name := map[syscall.Signal]string{syscall.SIGTERM: "SIGTERM", syscall.SIGINT: "SIGINT"}[sig]
		if l := logcheck.Find(c.out.String(), "stopped before start completed")[0]; l.String("signal") != name {
			t.Fatalf("line %v, want signal %s", l.Fields, name)
		}
		if c.count("start failed") != 0 || c.count("listening") != 0 {
			t.Fatalf("a start failed or listening line after a stop during %s:\n%s", phase, c.out)
		}
		return c.out.String()
	}
}

func stopDuringScenarios() map[string]scenario {
	out := map[string]scenario{}
	for _, phase := range []string{"connect", "ensure", "consumer"} {
		for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
			out[phase+"_"+map[syscall.Signal]string{syscall.SIGTERM: "SIGTERM", syscall.SIGINT: "SIGINT"}[sig]] = scenarioStopDuring(phase, sig)
		}
	}
	return out
}

// TestBinaryStopDuringStartup verifies that a stop interrupts every startup phase.
// See openspec/specs/process-lifecycle/spec.md, IF-21.
func TestStopDuringConnect(t *testing.T) {
	t.Parallel()
	runAll(t, stopDuringScenarios())
}

// --- Startup failures ------------------------------------------------------

func exitScenarios() map[string]scenario {
	return map[string]scenario{
		"bad_flag": func(t *testing.T) string {
			c := startChild(t, childOpts{args: []string{"-nope"}})
			e := c.wait(20 * time.Second)
			c.wantEnd(e, 1, "start failed")
			l := logcheck.Find(c.out.String(), "start failed")[0]
			if !strings.Contains(l.String("error"), "flag provided but not defined: -nope") {
				t.Fatalf("start failed line %v does not carry the flag error", l.Fields)
			}
			if lines := logcheck.Lines(c.out.String()); len(lines) != 1 || strings.Contains(c.out.String(), "Usage") {
				t.Fatalf("output besides the start failed line (no plain-text usage):\n%s", c.out)
			}
			return c.out.String()
		},
		"extra_argument": func(t *testing.T) string {
			c := startChild(t, childOpts{args: []string{"secret-extra-arg", "-config", "/nonexistent/aegis.yaml"}})
			e := c.wait(20 * time.Second)
			c.wantEnd(e, 1, "start failed")
			l := logcheck.Find(c.out.String(), "start failed")[0]
			if l.String("error") != "command line: unexpected argument" || strings.Contains(c.out.String(), "secret-extra-arg") {
				t.Fatalf("start failed line %v, want 'command line: unexpected argument' without the value", l.Fields)
			}
			return c.out.String()
		},
		"config_error": func(t *testing.T) string {
			// The two youtrack lines of writeConfig are part of the config, so
			// that the assertion — the start failed line names nats.user —
			// does not rest on the order in which Load checks the required
			// values, so the assertion does not depend on validation order.
			cfg := writeFile(t, "nats:\n  url: nats://127.0.0.1:4222\n  stream: AEGIS\n  kv_bucket: aegis\n  records_bucket: aegis_records\nhttp:\n  listen: \":0\"\nyoutrack:\n  base_url: https://youtrack.invalid\nprocedures:\n  dir: "+nowDir(t)+"\n")
			c := startChild(t, childOpts{config: cfg})
			e := c.wait(20 * time.Second)
			c.wantEnd(e, 1, "start failed")
			if l := logcheck.Find(c.out.String(), "start failed")[0]; !strings.Contains(l.String("error"), "nats.user") {
				t.Fatalf("start failed line %v does not name the key nats.user", l.Fields)
			}
			return c.out.String()
		},
		"store_mismatch": func(t *testing.T) string {
			s := testnats.Start(t)
			// aegis_records created beforehand without TTL.
			pre, err := natsx.Open(context.Background(), natsx.Config{URL: s.URL(), User: testnats.User, Password: testnats.Password,
				Stream: "AEGIS", KVBucket: "aegis_records", RecordsBucket: "aegis_other", Logger: slog.New(slog.DiscardHandler)})
			if err != nil {
				t.Fatal(err)
			}
			pre.Close()
			c := startChild(t, childOpts{config: writeConfig(t, s.URL(), "127.0.0.1:0")})
			e := c.wait(30 * time.Second)
			c.wantEnd(e, 1, "start failed")
			if l := logcheck.Find(c.out.String(), "start failed")[0]; !strings.Contains(l.String("error"), "aegis_records") || !strings.Contains(l.String("error"), "ttl") {
				t.Fatalf("start failed line %v does not name the store and the property", l.Fields)
			}
			return c.out.String()
		},
		"listen_failure": func(t *testing.T) string {
			s := testnats.Start(t)
			busy, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer busy.Close()
			c := startChild(t, childOpts{config: writeConfig(t, s.URL(), busy.Addr().String())})
			e := c.wait(30 * time.Second)
			c.wantEnd(e, 1, "start failed")
			if l := logcheck.Find(c.out.String(), "start failed")[0]; !strings.Contains(l.String("error"), busy.Addr().String()) {
				t.Fatalf("start failed line %v does not name the listen address", l.Fields)
			}
			return c.out.String()
		},
		"consumer_creation_failure": func(t *testing.T) string {
			s := testnats.Start(t)
			// A durable name with a dot is an invalid consumer configuration.
			c := startChild(t, childOpts{config: writeConfig(t, s.URL(), "127.0.0.1:0"), consumer: &childConsumer{Name: "bc18.bad", Subject: "aegis.bc18"}})
			e := c.wait(30 * time.Second)
			c.wantEnd(e, 1, "start failed")
			if l := logcheck.Find(c.out.String(), "start failed")[0]; !strings.Contains(l.String("error"), "bc18") {
				t.Fatalf("start failed line %v does not name the consumer", l.Fields)
			}
			return c.out.String()
		},
		"serve_ends": func(t *testing.T) string {
			s := testnats.Start(t)
			c := startChild(t, childOpts{config: writeConfig(t, s.URL(), "127.0.0.1:0"), breakLn: true})
			addr := c.listenAddr()
			if conn, err := net.Dial("tcp", addr); err == nil {
				conn.Close()
			}
			e := c.wait(30 * time.Second)
			c.wantEnd(e, 1, "stopped on error")
			m := c.msgs()
			if i := slices.Index(m, "HTTP serve"); i < 0 || i != len(m)-2 {
				t.Fatalf("lines %v, want ERROR HTTP serve right before stopped on error", m)
			}
			if l := logcheck.Find(c.out.String(), "HTTP serve")[0]; l.Level != "ERROR" {
				t.Fatalf("HTTP serve line %v, want ERROR", l.Fields)
			}
			return c.out.String()
		},
		"fifo_signal_before_config": func(t *testing.T) string {
			skipWhenX86Emulated(t)
			fifo := filepath.Join(t.TempDir(), "aegis.yaml")
			if err := syscall.Mkfifo(fifo, 0o600); err != nil {
				t.Fatal(err)
			}
			c := startChild(t, childOpts{config: fifo})
			time.Sleep(time.Second) // the binary blocks in reading the configuration
			c.signal(syscall.SIGTERM)
			e := c.wait(10 * time.Second)
			if !e.signaled || e.sig != syscall.SIGTERM {
				t.Fatalf("exit %+v, want death by SIGTERM; output:\n%s", e, c.out)
			}
			if c.out.String() != "" {
				t.Fatalf("output %q, want none", c.out)
			}
			return c.out.String()
		},
		"sigterm_after_start": func(t *testing.T) string {
			s := testnats.Start(t)
			c := startChild(t, childOpts{config: writeConfig(t, s.URL(), "127.0.0.1:0")})
			c.listenAddr()
			c.signal(syscall.SIGTERM)
			e := c.wait(20 * time.Second)
			c.wantEnd(e, 0, "stopped")
			m := c.msgs()
			if len(m) < 2 || m[len(m)-2] != "stopping" {
				t.Fatalf("lines %v, want stopping then stopped", m)
			}
			if l := logcheck.Find(c.out.String(), "stopping")[0]; l.String("signal") != "SIGTERM" {
				t.Fatalf("stopping line %v, want signal SIGTERM", l.Fields)
			}
			return c.out.String()
		},
	}
}

// TestBinaryStartupFailures verifies fatal startup errors and exit status.
// See openspec/specs/process-lifecycle/spec.md, IF-21.
func TestExitStatus(t *testing.T) {
	t.Parallel()
	runAll(t, exitScenarios())
}

// --- Runtime failure -------------------------------------------------------

func runFailureScenarios() map[string]scenario {
	return map[string]scenario{
		"consumer_deleted": func(t *testing.T) string {
			s := testnats.Start(t)
			c := startChild(t, childOpts{config: writeConfig(t, s.URL(), "127.0.0.1:0"), consumer: &childConsumer{Name: "bc19", Subject: "aegis.bc19"}})
			c.listenAddr()
			if err := s.DeleteConsumer("AEGIS", "bc19"); err != nil {
				t.Fatal(err)
			}
			e := c.wait(30 * time.Second)
			c.wantEnd(e, 1, "stopped on error")
			l := c.waitLine(time.Second, "consumer loop stopped")
			if l.String("consumer") != "bc19" || !strings.Contains(l.String("error"), "consumer deleted") {
				t.Fatalf("consumer loop stopped line %v does not name the cause", l.Fields)
			}
			return c.out.String()
		},
		"password_changed": func(t *testing.T) string {
			s := testnats.Start(t)
			c := startChild(t, childOpts{config: writeConfig(t, s.URL(), "127.0.0.1:0")})
			c.listenAddr()
			s.RestartWith(testnats.Users("another-password-not-secret", nil))
			e := c.wait(60 * time.Second)
			c.wantEnd(e, 1, "stopped on error")
			if l := logcheck.Find(c.out.String(), "stopped on error")[0]; !strings.Contains(strings.ToLower(l.String("error")), "authorization") {
				t.Fatalf("stopped on error line %v does not name the repeated auth error", l.Fields)
			}
			return c.out.String()
		},
		"unknown_err": func(t *testing.T) string {
			s := testnats.Start(t)
			p := startProxy(t, hostPort(s.URL()), "")
			c := startChild(t, childOpts{config: writeConfig(t, p.url(), "127.0.0.1:0")})
			c.listenAddr()
			p.inject("-ERR 'x'\r\n")
			e := c.wait(30 * time.Second)
			c.wantEnd(e, 1, "stopped on error")
			return c.out.String()
		},
		"stop_with_consumer": func(t *testing.T) string {
			s := testnats.Start(t)
			c := startChild(t, childOpts{config: writeConfig(t, s.URL(), "127.0.0.1:0"), consumer: &childConsumer{Name: "bc19s", Subject: "aegis.bc19s"}})
			c.listenAddr()
			c.signal(syscall.SIGTERM)
			e := c.wait(20 * time.Second)
			c.wantEnd(e, 0, "stopped")
			if n := c.count("consumer loop stopped"); n != 0 {
				t.Fatalf("a deliberate stop wrote %d consumer loop stopped lines", n)
			}
			return c.out.String()
		},
	}
}

// TestBinaryRuntimeFailure verifies terminal runtime failure handling.
// See openspec/specs/process-lifecycle/spec.md, IF-17 and IF-22.
func TestRunFailureExit(t *testing.T) {
	t.Parallel()
	runAll(t, runFailureScenarios())
}

// --- Graceful stop ---------------------------------------------------------

func scenarioStopRefusesNew(t *testing.T) string {
	s := testnats.Start(t)
	dir := t.TempDir()
	const short, long = 3 * time.Second, 14 * time.Second
	c := startChild(t, childOpts{
		config: writeConfig(t, s.URL(), "127.0.0.1:0"),
		slow:   &childSlowStore{Dir: dir, Delays: map[string]int64{"slow-short": short.Milliseconds(), "slow-long": long.Milliseconds()}},
	})
	addr := c.listenAddr()
	type result struct {
		status int
		err    error
		at     time.Time
	}
	send := func(marker string) chan result {
		ch := make(chan result, 1)
		go func() {
			st, _, err := post(addr, "/v1/alertmanager", `{"alerts":[],"m":"`+marker+`"}`, nil)
			ch <- result{st, err, time.Now()}
		}()
		return ch
	}
	waitFile := func(name string) {
		deadline := time.Now().Add(10 * time.Second)
		for {
			if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the request %s did not reach the store", name)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	shortRes := send("slow-short")
	longRes := send("slow-long")
	waitFile("entered-slow-short")
	waitFile("entered-slow-long")

	c.signal(syscall.SIGTERM)
	sigAt := time.Now()
	c.waitLine(5*time.Second, "stopping")
	// A new TCP connection is refused at once.
	for {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			break
		}
		conn.Close()
		if time.Since(sigAt) > time.Second {
			t.Fatalf("new connections still accepted %s after SIGTERM", time.Since(sigAt))
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The request in flight finishes within the drain and gets its answer.
	r := <-shortRes
	if r.err != nil || r.status != 200 {
		t.Fatalf("request in flight: status %d, error %v; want 200", r.status, r.err)
	}
	if d := r.at.Sub(sigAt); d > 10*time.Second {
		t.Fatalf("request in flight answered %s after SIGTERM, after the 10 s drain", d)
	}
	// The request still open at 10 s is cut.
	r = <-longRes
	if r.err == nil || r.status != 0 {
		t.Fatalf("request open at 10 s: status %d, error %v; want the connection cut", r.status, r.err)
	}
	if d := r.at.Sub(sigAt); d < 9*time.Second || d > 13*time.Second {
		t.Fatalf("request open at 10 s cut %s after SIGTERM, want about 10 s", d)
	}
	e := c.wait(30 * time.Second)
	c.wantEnd(e, 0, "stopped")
	if l := c.waitLine(time.Second, "HTTP shutdown"); l.Level != "WARN" {
		t.Fatalf("HTTP shutdown line %v, want WARN", l.Fields)
	}
	return c.out.String()
}

// TestBinaryGracefulStop verifies listener drain and the shutdown deadline.
// See openspec/specs/process-lifecycle/spec.md, IF-21.
func TestStopRefusesNew(t *testing.T) {
	t.Parallel()
	scenarioStopRefusesNew(t)
}

// --- Structured logs -------------------------------------------------------

// scenarioRich runs the binary through consumer, store, ingestion, and
// runtime log kinds: a failing consumer, stores whose other properties
// differ, every webhook answer, one temporary Accept error of the test listener,
// which net/http writes to its error log, NATS lost and restored, and the stop.
func scenarioRich(t *testing.T) string {
	s := testnats.Start(t)
	if err := s.JS("STREAM.CREATE.AEGIS", map[string]any{"name": "AEGIS", "subjects": []string{"aegis.>"}, "storage": "file",
		"duplicate_window": int64(time.Minute), "max_msgs": 1000}, nil); err != nil {
		t.Fatal(err)
	}
	c := startChild(t, childOpts{config: writeConfig(t, s.URL(), "127.0.0.1:0"),
		consumer: &childConsumer{Name: "bc23", Subject: "aegis.alert", AckWaitMS: 1000, MaxDeliver: 2, Fail: true}, acceptErr: true})
	addr := c.listenAddr()
	if conn, err := net.Dial("tcp", addr); err == nil {
		conn.Close()
	}
	if l := c.waitLine(10*time.Second, "HTTP server error"); l.Level != "WARN" || !strings.Contains(l.String("error"), "http: Accept error") {
		t.Fatalf("HTTP server error line %v", l.Fields)
	}
	if n := c.count("store property differs"); n != 2 {
		t.Fatalf("%d store property differs lines, want 2", n)
	}
	hdr := map[string]string{"Content-Type": "application/json", "X-Test-Header": headerMarker, "Authorization": "Basic " + headerMarker}
	want := func(status int, method, path, body string) {
		t.Helper()
		got, b, err := request(addr, method, path, body, hdr, 30*time.Second)
		if err != nil || got != status {
			t.Fatalf("%s %s: %d %q %v, want %d", method, path, got, b, err, status)
		}
	}
	want(200, "POST", "/v1/alertmanager", oneAlert)
	c.waitLine(20*time.Second, "message abandoned")
	want(400, "POST", "/v1/alertmanager", "not json "+bodyMarker)
	want(404, "POST", "/v1/youtrack/", oneAlert)
	want(405, "GET", "/v1/alertmanager", "")
	_, _, _ = request(addr, "POST", "/v1/alertmanager", strings.Repeat("a", 4<<20+1), hdr, 30*time.Second)
	c.waitLine(10*time.Second, "webhook refused", "status", "413")
	want(200, "POST", "/v1/alertmanager?a=1&b="+headerMarker, `{"alerts":[]}`)
	if n := c.count("HTTP server error"); n != 1 {
		t.Fatalf("%d HTTP server error lines, want 1", n)
	}

	s.Stop()
	c.waitLine(10*time.Second, "NATS connection lost")
	want(500, "POST", "/v1/alertmanager", oneAlert)
	s.Restart()
	c.waitLine(20*time.Second, "NATS connection restored")
	want(200, "POST", "/v1/alertmanager", `{"alerts":[]}`)

	c.signal(syscall.SIGTERM)
	e := c.wait(20 * time.Second)
	c.wantEnd(e, 0, "stopped")
	return c.out.String()
}

// scenarioAsyncError publishes on a subject the user may not publish to; the
// server reports the permission violation through the asynchronous error callback.
func scenarioAsyncError(t *testing.T) string {
	s := testnats.StartWith(t, server.Options{Users: testnats.Users(testnats.Password,
		&server.Permissions{Publish: &server.SubjectPermission{Deny: []string{"aegis.alert"}}})})
	c := startChild(t, childOpts{config: writeConfig(t, s.URL(), "127.0.0.1:0")})
	addr := c.listenAddr()
	if st, b, err := post(addr, "/v1/alertmanager", oneAlert, nil); err != nil || st != 500 {
		t.Fatalf("webhook on a denied subject: %d %q %v, want 500", st, b, err)
	}
	l := c.waitLine(10*time.Second, "NATS async error")
	if l.Level != "WARN" || !strings.Contains(l.String("error"), "aegis.alert") {
		t.Fatalf("NATS async error line %v", l.Fields)
	}
	c.signal(syscall.SIGTERM)
	e := c.wait(20 * time.Second)
	c.wantEnd(e, 0, "stopped")
	if n := c.count("NATS async error"); n != 1 {
		t.Fatalf("%d NATS async error lines, want 1", n)
	}
	return c.out.String()
}

// scenarioLinking runs the binary with the real linking consumer (no test
// consumer): a firing alert whose labels carry an alertname writes the
// "alert linked" line with opened true, and a resolved
// alert of another alertname with no open link writes "alert not linked". The
// binary therefore writes both linking outcomes required by the structured-log
// check. The alerts carry a fingerprint, although linking reads only alertname.
// See openspec/specs/linking/spec.md, LNK-1, LNK-2, LNK-3, LNK-11 and LNK-18.
func scenarioLinking(t *testing.T) string {
	s := testnats.Start(t)
	c := startChild(t, childOpts{config: writeConfig(t, s.URL(), "127.0.0.1:0")})
	addr := c.listenAddr()
	firing := `{"alerts":[{"status":"firing","fingerprint":"5f3a1c0d9b2e8f47","labels":{"alertname":"L1"}}]}`
	resolved := `{"alerts":[{"status":"resolved","fingerprint":"0a1b2c3d4e5f6071","labels":{"alertname":"L2"}}]}`
	if st, b, err := post(addr, "/v1/alertmanager", firing, nil); err != nil || st != 200 {
		t.Fatalf("firing webhook: %d %q %v, want 200", st, b, err)
	}
	l := c.waitLine(10*time.Second, "alert linked")
	if l.String("consumer") != "linking" || l.String("opened") != "true" {
		t.Fatalf("alert linked line %v, want consumer linking and opened true", l.Fields)
	}
	if st, b, err := post(addr, "/v1/alertmanager", resolved, nil); err != nil || st != 200 {
		t.Fatalf("resolved webhook: %d %q %v, want 200", st, b, err)
	}
	nl := c.waitLine(10*time.Second, "alert not linked")
	if nl.String("consumer") != "linking" || nl.String("state") != "absent" {
		t.Fatalf("alert not linked line %v, want consumer linking and state absent", nl.Fields)
	}
	c.signal(syscall.SIGTERM)
	e := c.wait(20 * time.Second)
	c.wantEnd(e, 0, "stopped")
	return c.out.String()
}

// scenarioTicket runs the binary with youtrack.base_url pointed at the fake
// YouTrack server of internal/testyt: a firing alert of a fresh alertname runs
// the creation branch and writes "ticket created", the same alert again runs
// the comment branch and writes "comment added", and a link in another state
// writes "ticket skipped", so the table check covers all ticketing outcomes.
// See openspec/specs/ticketing/spec.md, YT-11 and YT-19.
// The planted link and the published aegis.link event go through a
// second connection of the test, as the store-mismatch scenario does.
func scenarioTicket(t *testing.T) string {
	s := testnats.Start(t)
	yt := testyt.Start(t)
	yt.Set("/api/admin/projects/SRE?fields=id", testyt.Answer{Status: 200, Body: `{"id":"0-4-4"}`})
	yt.Set("/api/issues?fields=idReadable", testyt.Answer{Status: 200, Body: `{"idReadable":"SRE-144"}`})
	yt.Set("/api/issues/SRE-144/comments", testyt.Answer{Status: 200, Body: `{}`})
	// Ticketing polls before the comment; an unresolved answer still permits it.
	// See openspec/specs/ticketing/spec.md, RV-16 and RV-18.
	yt.Set("/api/issues/SRE-144?fields=resolved", testyt.Answer{Status: 200, Body: `{"resolved":null}`})
	cfg := writeFile(t, fmt.Sprintf(`nats:
  url: %s
  user: core
  stream: AEGIS
  kv_bucket: aegis
  records_bucket: aegis_records
http:
  listen: "127.0.0.1:0"
youtrack:
  base_url: %s
procedures:
  dir: %s
`, s.URL(), yt.URL(), nowDir(t)))
	c := startChild(t, childOpts{config: cfg})
	addr := c.listenAddr()

	// A firing alert of a fresh alertname: linking opens the link and
	// publishes aegis.link; the ticket handler resolves, creates, indexes and
	// writes the ticket id into the link, and writes ticket created. The
	// webhook body carries every field needed to build issue and comment text.
	// See openspec/specs/ticketing/spec.md, YT-7, YT-8, YT-9 and YT-10.
	firing := `{"externalURL":"http://alertmanager-bc23.invalid:9093","alerts":[{"status":"firing","fingerprint":"9d2e5b1a4c7f8306","labels":{"alertname":"TK1"},"startsAt":"2026-11-08T08:04:38.131039403Z"}]}`
	if st, b, err := post(addr, "/v1/alertmanager", firing, nil); err != nil || st != 200 {
		t.Fatalf("firing webhook: %d %q %v, want 200", st, b, err)
	}
	l := c.waitLine(20*time.Second, "ticket created")
	if l.String("consumer") != "ticket" || l.String("ticket") != "SRE-144" {
		t.Fatalf("ticket created line %v, want consumer ticket and the readable id", l.Fields)
	}
	// The same alert again: the open link now holds the ticket id, so the
	// handler comments and writes comment added.
	if st, b, err := post(addr, "/v1/alertmanager", firing, nil); err != nil || st != 200 {
		t.Fatalf("second webhook: %d %q %v, want 200", st, b, err)
	}
	if l := c.waitLine(20*time.Second, "comment added"); l.String("consumer") != "ticket" {
		t.Fatalf("comment added line %v, want consumer ticket", l.Fields)
	}
	if n := len(yt.RequestsOf("/api/issues?fields=idReadable")); n != 1 {
		t.Fatalf("%d create requests, want 1", n)
	}
	if n := len(yt.RequestsOf("/api/issues/SRE-144/comments")); n != 1 {
		t.Fatalf("%d comment requests, want 1", n)
	}

	// A YouTrack webhook for reopening
	// form writes youtrack webhook published (the listener) and closure
	// skipped with state not resolved (the closure consumer), in either
	// order; then the same alert a third time with the poll answering
	// resolved writes closure published (ticket) and link closed (closure),
	// in either order.
	// See openspec/specs/reverse-channel/spec.md, RV-28.
	if st, b, err := post(addr, "/v1/youtrack", `{"issue":"SRE-144","resolved":false}`, nil); err != nil || st != 200 {
		t.Fatalf("youtrack webhook: %d %q %v, want 200", st, b, err)
	}
	c.waitLine(20*time.Second, "youtrack webhook published", "status", "200")
	c.waitLine(20*time.Second, "closure skipped", "state", "not resolved")
	yt.Set("/api/issues/SRE-144?fields=resolved", testyt.Answer{Status: 200, Body: `{"resolved":1794311449708}`})
	if st, b, err := post(addr, "/v1/alertmanager", firing, nil); err != nil || st != 200 {
		t.Fatalf("third webhook: %d %q %v, want 200", st, b, err)
	}
	if l := c.waitLine(20*time.Second, "closure published"); l.String("consumer") != "ticket" || l.String("ticket") != "SRE-144" {
		t.Fatalf("closure published line %v, want consumer ticket and the readable id", l.Fields)
	}
	if l := c.waitLine(20*time.Second, "link closed"); l.String("consumer") != "closure" || l.String("ticket") != "SRE-144" {
		t.Fatalf("link closed line %v, want consumer closure and the readable id", l.Fields)
	}
	if n := len(yt.RequestsOf("/api/issues/SRE-144/comments")); n != 1 {
		t.Fatalf("%d comment requests after the resolved poll, want still 1", n)
	}

	// A link in another state: the scenario plants link.<h2> — the hash of a
	// second alertname the scenario never sends as an alert — with a state
	// string linking never writes, and publishes an aegis.link event naming it and
	// the record the scenario's own POST created, its alert 0 (the reads of
	// input reads run whatever the link state is, so the record must exist for
	// the run to reach the skipped-state branch).
	reader, err := natsx.Open(context.Background(), natsx.Config{URL: s.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records", Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reader.Close)
	sum := sha256.Sum256([]byte("TK2"))
	h2 := hex.EncodeToString(sum[:])
	planted := "link." + h2
	if _, err := reader.Data().Create(context.Background(), planted, []byte(`{"state":"pending","episode":"7"}`)); err != nil {
		t.Fatalf("plant %s: %v", planted, err)
	}
	record := logcheck.Find(c.out.String(), "webhook stored")[0].String("record")
	payload := fmt.Sprintf(`{"link":%q,"record":%q,"alert":0}`, planted, record)
	if _, err := reader.Bus().Publish(context.Background(), "aegis.link", "bc23:skip", []byte(payload)); err != nil {
		t.Fatal(err)
	}
	sl := c.waitLine(20*time.Second, "ticket skipped")
	if sl.String("consumer") != "ticket" || sl.String("state") != "pending" {
		t.Fatalf("ticket skipped line %v, want consumer ticket and state pending", sl.Fields)
	}

	// The token value appears in no output line.
	// See openspec/specs/process-lifecycle/spec.md, IF-20.
	if strings.Contains(c.out.String(), ytToken) {
		t.Fatalf("the output holds the YouTrack token:\n%s", c.out)
	}
	c.signal(syscall.SIGTERM)
	e := c.wait(20 * time.Second)
	c.wantEnd(e, 0, "stopped")
	return c.out.String()
}

// TestBinaryLogs verifies the closed structured-log surface and secret safety.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
func TestLogLines(t *testing.T) {
	t.Parallel()
	all := map[string]scenario{
		"bc13_no_nats":      scenarioNoNATS,
		"bc21_stop":         scenarioStopRefusesNew,
		"rich_bc8_to_bc20":  scenarioRich,
		"nats_async_error":  scenarioAsyncError,
		"linking_log_lines": scenarioLinking,
		"ticket_log_lines":  scenarioTicket,
	}
	for name, sc := range stopDuringScenarios() {
		all["bc17_"+name] = sc
	}
	for name, sc := range exitScenarios() {
		all["bc18_"+name] = sc
	}
	for name, sc := range runFailureScenarios() {
		all["bc19_"+name] = sc
	}
	var mu sync.Mutex
	seen := map[string]bool{}
	t.Run("scenarios", func(t *testing.T) {
		for name, sc := range all {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				out := sc(t)
				for _, err := range logcheck.CheckAll(out) {
					t.Errorf("%v", err)
				}
				for _, secret := range []string{testnats.Password, bodyMarker, headerMarker} {
					if strings.Contains(out, secret) {
						t.Errorf("the output holds %q:\n%s", secret, out)
					}
				}
				mu.Lock()
				for _, m := range logcheck.Msgs(out) {
					seen[m] = true
				}
				mu.Unlock()
			})
		}
	})
	// Every pre-existing row of the table was written by the binary, except the
	// four consumer-loop lines produced with fake messages and iterators. The
	// deferred and orphan records belong to outbox failure/relay paths rather
	// than these successful binary scenarios; successful publication is seen.
	notInBinaryScenarios := []string{
		"consumer pull error", "consumer message without metadata", "consumer ack failed", "consumer term failed",
		"outbox flush deferred", "outbox orphaned",
	}
	for msg := range logcheck.Table {
		if !seen[msg] && !slices.Contains(notInBinaryScenarios, msg) {
			t.Errorf("no scenario wrote the line %q", msg)
		}
	}
}

// runAll runs every scenario as a parallel subtest.
func runAll(t *testing.T, scs map[string]scenario) {
	for name, sc := range scs {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sc(t)
		})
	}
}
