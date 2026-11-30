package main

import (
	"bytes"
	"context"
	"debug/elf"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func init() {
	// OBX-8 extends the retained v1 IF-20 vocabulary tested by this package.
	logcheck.Table["outbox published"] = logcheck.Row{Level: "INFO", Keys: []string{"subject", "msg_id"}, Optional: []string{"key", "pid"}}
	logcheck.Table["outbox flush deferred"] = logcheck.Row{Level: "WARN", Keys: []string{"error"}, Optional: []string{"key", "pid"}}
	logcheck.Table["outbox orphaned"] = logcheck.Row{Level: "WARN", Keys: []string{"key", "age_s"}}
}

// skipWhenX86Emulated skips the pre-config signal scenario when an emulated
// kernel cannot deliver the system shell's native default signal action.
func skipWhenX86Emulated(t *testing.T) {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		return
	}
	testImage, err := elf.Open(executable)
	if err != nil {
		return
	}
	defer testImage.Close()
	shell, err := elf.Open("/bin/sh")
	if err != nil {
		return
	}
	defer shell.Close()
	if testImage.Machine != shell.Machine {
		t.Skipf("test image machine %s differs from /bin/sh machine %s", testImage.Machine, shell.Machine)
	}
}

// The environment of a child process: the test binary re-executed so that it
// runs the binary's own run() (TestMain), with test-only options.
const (
	envChild         = "AEGIS_TEST_CHILD"          // "1": run the binary
	envArgs          = "AEGIS_TEST_ARGS"           // JSON list of command-line arguments
	envConsumer      = "AEGIS_TEST_CONSUMER"       // JSON childConsumer: a test consumer registered before the start
	envSlowStore     = "AEGIS_TEST_SLOW_STORE"     // JSON childSlowStore: records store whose Create blocks
	envBreakListener = "AEGIS_TEST_BREAK_LISTENER" // "1": the listener fails on its first connection
	envAcceptError   = "AEGIS_TEST_ACCEPT_ERROR"   // "1": the first connection gives one temporary Accept error
)

// childConsumer is the test consumer of a child.
type childConsumer struct {
	Name       string `json:"name"`
	Subject    string `json:"subject"`
	AckWaitMS  int    `json:"ack_wait_ms"`
	MaxDeliver int    `json:"max_deliver"`
	Fail       bool   `json:"fail"`
}

// childSlowStore makes Create block for Delays[marker] when the record value
// holds marker; on entering, it creates the file Dir/entered-<marker>.
type childSlowStore struct {
	Dir    string           `json:"dir"`
	Delays map[string]int64 `json:"delays_ms"`
}

// childMain is the child process: the binary's run() with the options the
// environment asks for. Nothing but the binary writes to stderr.
func childMain() {
	var args []string
	if a := os.Getenv(envArgs); a != "" {
		if err := json.Unmarshal([]byte(a), &args); err != nil {
			os.Exit(97)
		}
	}
	var opts core.Options
	if c := os.Getenv(envConsumer); c != "" {
		var cc childConsumer
		if err := json.Unmarshal([]byte(c), &cc); err != nil {
			os.Exit(97)
		}
		opts.Consumers = []core.Consumer{{
			Spec: bus.ConsumerSpec{Name: cc.Name, Subject: cc.Subject, AckWait: time.Duration(cc.AckWaitMS) * time.Millisecond, MaxDeliver: cc.MaxDeliver},
			Handler: func(context.Context, bus.Message) error {
				if cc.Fail {
					return errors.New("test consumer failure")
				}
				return nil
			},
		}}
	}
	if s := os.Getenv(envSlowStore); s != "" {
		var ss childSlowStore
		if err := json.Unmarshal([]byte(s), &ss); err != nil {
			os.Exit(97)
		}
		opts.WrapRecords = func(st store.Store) store.Store { return slowStore{Store: st, cfg: ss} }
	}
	if os.Getenv(envBreakListener) == "1" {
		opts.WrapListener = func(ln net.Listener) net.Listener { return breakingListener{ln} }
	}
	if os.Getenv(envAcceptError) == "1" {
		opts.WrapListener = func(ln net.Listener) net.Listener { return &flakyListener{Listener: ln} }
	}
	os.Exit(run(append([]string{"aegis"}, args...), os.Getenv, os.Stderr, opts))
}

type slowStore struct {
	store.Store
	cfg childSlowStore
}

func (s slowStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	for marker, ms := range s.cfg.Delays {
		if bytes.Contains(value, []byte(marker)) {
			_ = os.WriteFile(filepath.Join(s.cfg.Dir, "entered-"+marker), nil, 0o600)
			time.Sleep(time.Duration(ms) * time.Millisecond)
		}
	}
	return s.Store.Create(ctx, key, value)
}

// breakingListener ends the serve loop on its first connection with an error
// that is not temporary (net/http then returns from Serve).
type breakingListener struct{ net.Listener }

func (l breakingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	_ = c.Close()
	return nil, errors.New("test: listener broken")
}

// flakyListener turns its first connection into one temporary Accept error,
// which net/http writes to its error log and retries.
type flakyListener struct {
	net.Listener
	once sync.Once
}

func (l *flakyListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	fail := false
	l.once.Do(func() { fail = true })
	if fail {
		_ = c.Close()
		return nil, tempError{}
	}
	return c, nil
}

type tempError struct{}

func (tempError) Error() string   { return "test: temporary accept failure" }
func (tempError) Timeout() bool   { return false }
func (tempError) Temporary() bool { return true }

// lockedBuf is a concurrency-safe output sink.
type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// child is one running binary.
type child struct {
	t       *testing.T
	cmd     *exec.Cmd
	out     *lockedBuf
	started time.Time
	done    chan struct{}
	err     error
}

// ytToken is the made-up YouTrack token of every child process, not a secret.
const ytToken = "test-youtrack-token-not-secret"

// childOpts are the settings of one child.
type childOpts struct {
	args      []string // command-line arguments; nil = -config <config>
	config    string
	password  *string // nil = testnats.Password
	consumer  *childConsumer
	slow      *childSlowStore
	breakLn   bool
	acceptErr bool
	token     *string // nil = ytToken
	noToken   bool    // YOUTRACK_TOKEN not set at all
}

// startChild starts the binary; it is killed when the test ends if it still runs.
func startChild(t *testing.T, o childOpts) *child {
	t.Helper()
	args := o.args
	if args == nil {
		args = []string{"-config", o.config}
	}
	a, _ := json.Marshal(args)
	var env []string
	for _, kv := range os.Environ() { // the child's secrets come from the test only
		if !strings.HasPrefix(kv, "YOUTRACK_TOKEN=") && !strings.HasPrefix(kv, "NATS_PASSWORD=") {
			env = append(env, kv)
		}
	}
	env = append(env, envChild+"=1", envArgs+"="+string(a))
	password := testnats.Password
	if o.password != nil {
		password = *o.password
	}
	env = append(env, "NATS_PASSWORD="+password)
	token := ytToken
	if o.token != nil {
		token = *o.token
	}
	if !o.noToken {
		env = append(env, "YOUTRACK_TOKEN="+token)
	}
	if o.consumer != nil {
		b, _ := json.Marshal(o.consumer)
		env = append(env, envConsumer+"="+string(b))
	}
	if o.slow != nil {
		b, _ := json.Marshal(o.slow)
		env = append(env, envSlowStore+"="+string(b))
	}
	if o.breakLn {
		env = append(env, envBreakListener+"=1")
	}
	if o.acceptErr {
		env = append(env, envAcceptError+"=1")
	}
	cmd := exec.Command(os.Args[0])
	cmd.Env = env
	out := &lockedBuf{}
	cmd.Stdout = out
	cmd.Stderr = out
	c := &child{t: t, cmd: cmd, out: out, done: make(chan struct{})}
	c.started = time.Now()
	if err := cmd.Start(); err != nil {
		t.Fatalf("start the binary: %v", err)
	}
	go func() {
		c.err = cmd.Wait()
		close(c.done)
	}()
	t.Cleanup(func() {
		select {
		case <-c.done:
		default:
			_ = cmd.Process.Kill()
			<-c.done
		}
	})
	return c
}

// waitLine waits until a line with msg (and every key=value of kv) is written.
func (c *child) waitLine(d time.Duration, msg string, kv ...string) logcheck.Line {
	c.t.Helper()
	deadline := time.Now().Add(d)
	for {
		for _, l := range logcheck.Find(c.out.String(), msg) {
			ok := true
			for i := 0; i+1 < len(kv); i += 2 {
				if !strings.Contains(l.String(kv[i]), kv[i+1]) {
					ok = false
				}
			}
			if ok {
				return l
			}
		}
		select {
		case <-c.done:
			c.t.Fatalf("the binary ended without a %q line: %v; output:\n%s", msg, c.err, c.out)
		default:
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("no %q line within %s; output:\n%s", msg, d, c.out)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// listenAddr waits for the line "listening" and returns its address.
func (c *child) listenAddr() string {
	c.t.Helper()
	return c.waitLine(30*time.Second, "listening").String("address")
}

func (c *child) signal(sig syscall.Signal) {
	c.t.Helper()
	if err := c.cmd.Process.Signal(sig); err != nil {
		c.t.Fatalf("signal %s: %v", sig, err)
	}
}

// exit is how a child ended.
type exit struct {
	code     int // -1 when killed by a signal
	signaled bool
	sig      syscall.Signal
	after    time.Duration // since the start
}

// wait waits at most d for the end of the binary.
func (c *child) wait(d time.Duration) exit {
	c.t.Helper()
	select {
	case <-c.done:
	case <-time.After(d):
		_ = c.cmd.Process.Kill()
		<-c.done
		c.t.Fatalf("the binary did not end within %s; output:\n%s", d, c.out)
	}
	ws := c.cmd.ProcessState.Sys().(syscall.WaitStatus)
	e := exit{code: c.cmd.ProcessState.ExitCode(), after: time.Since(c.started)}
	if ws.Signaled() {
		e.signaled, e.sig = true, ws.Signal()
	}
	return e
}

// lines returns the msgs of the output.
func (c *child) msgs() []string { return logcheck.Msgs(c.out.String()) }

// last is the msg of the last line.
func (c *child) last() string {
	m := c.msgs()
	if len(m) == 0 {
		return ""
	}
	return m[len(m)-1]
}

// wantEnd fails unless the binary ended with code and the last line msg.
func (c *child) wantEnd(e exit, code int, msg string) {
	c.t.Helper()
	if e.signaled || e.code != code {
		c.t.Fatalf("exit %+v, want status %d; output:\n%s", e, code, c.out)
	}
	if got := c.last(); got != msg {
		c.t.Fatalf("last line %q, want %q; output:\n%s", got, msg, c.out)
	}
}

// count is the number of lines with msg.
func (c *child) count(msg string) int { return len(logcheck.Find(c.out.String(), msg)) }

// writeConfig writes an aegis.yaml for the NATS URL and listen address.
func writeConfig(t *testing.T, natsURL, listen string) string {
	t.Helper()
	return writeConfigWith(t, natsURL, listen, "youtrack:\n  base_url: https://youtrack.invalid\n", nowDir(t))
}

// writeConfigWith writes an aegis.yaml with the youtrack section youtrack
// (whole lines, "" = none) and procedures.dir dir.
func writeConfigWith(t *testing.T, natsURL, listen, youtrack, dir string) string {
	t.Helper()
	return writeFile(t, fmt.Sprintf(`nats:
  url: %s
  user: core
  stream: AEGIS
  kv_bucket: aegis
  records_bucket: aegis_records
http:
  listen: "%s"
%sprocedures:
  dir: %s
`, natsURL, listen, youtrack, dir))
}

// nowDir is the absolute path of procedures/now, used as procedures.dir by
// every child process.
func nowDir(t *testing.T) string {
	t.Helper()
	d, err := filepath.Abs(filepath.Join("..", "..", "procedures", "now"))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func writeFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "aegis.yaml")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// closedPort returns a 127.0.0.1 port on which no NATS server answers: the
// port stays bound for the test's life, so no other test binary can take it,
// and every connection to it is closed at once, so a NATS connect attempt
// fails.
func closedPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		<-done
	})
	return ln.Addr().(*net.TCPAddr).Port
}

// natsProxy is a fake TCP NATS server in front of a real one: it forwards both
// directions, can stop forwarding the client's data once it holds a pattern
// (so that a request of the start never gets its answer), and can send its
// own protocol lines to the client (for example -ERR).
type natsProxy struct {
	t        *testing.T
	ln       net.Listener
	upstream string
	stallOn  string
	stalled  chan struct{}
	once     sync.Once
	mu       sync.Mutex
	clients  []*proxyClient
}

type proxyClient struct {
	mu   sync.Mutex
	conn net.Conn
}

func (pc *proxyClient) write(p []byte) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	_, err := pc.conn.Write(p)
	return err
}

// startProxy starts a proxy to the server at upstream (host:port) on 127.0.0.1.
func startProxy(t *testing.T, upstream, stallOn string) *natsProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &natsProxy{t: t, ln: ln, upstream: upstream, stallOn: stallOn, stalled: make(chan struct{})}
	go p.serve()
	t.Cleanup(p.close)
	return p
}

func (p *natsProxy) url() string { return "nats://" + p.ln.Addr().String() }

func (p *natsProxy) serve() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		up, err := net.Dial("tcp", p.upstream)
		if err != nil {
			_ = c.Close()
			continue
		}
		pc := &proxyClient{conn: c}
		p.mu.Lock()
		p.clients = append(p.clients, pc)
		p.mu.Unlock()
		go func() { // server -> client
			buf := make([]byte, 32<<10)
			for {
				n, err := up.Read(buf)
				if n > 0 && pc.write(buf[:n]) != nil {
					break
				}
				if err != nil {
					break
				}
			}
			_ = c.Close()
		}()
		go func() { // client -> server
			buf := make([]byte, 32<<10)
			var window []byte
			stalled := false
			for {
				n, err := c.Read(buf)
				if n > 0 && !stalled {
					window = append(window, buf[:n]...)
					if p.stallOn != "" && bytes.Contains(window, []byte(p.stallOn)) {
						stalled = true
						p.once.Do(func() { close(p.stalled) })
					} else {
						if _, werr := up.Write(buf[:n]); werr != nil {
							break
						}
						if len(window) > len(p.stallOn) {
							window = window[len(window)-len(p.stallOn):]
						}
					}
				}
				if err != nil {
					break
				}
			}
			_ = up.Close()
		}()
	}
}

// inject writes s to every client connection.
func (p *natsProxy) inject(s string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pc := range p.clients {
		_ = pc.write([]byte(s))
	}
}

func (p *natsProxy) close() {
	_ = p.ln.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pc := range p.clients {
		_ = pc.conn.Close()
	}
}

// waitStalled waits until the proxy holds back the client's data.
func (p *natsProxy) waitStalled(d time.Duration) {
	p.t.Helper()
	select {
	case <-p.stalled:
	case <-time.After(d):
		p.t.Fatalf("the proxy did not see %q within %s", p.stallOn, d)
	}
}

// hostPort is the host:port of a nats:// URL.
func hostPort(url string) string { return strings.TrimPrefix(url, "nats://") }

// post sends one webhook and returns the status (0 on a transport error) and body.
func post(addr, path, body string, hdr map[string]string) (int, string, error) {
	return request(addr, "POST", path, body, hdr, 30*time.Second)
}

func request(addr, method, path, body string, hdr map[string]string, timeout time.Duration) (int, string, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return 0, "", err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s HTTP/1.1\r\nHost: aegis\r\nContent-Length: %d\r\nConnection: close\r\n", method, path, len(body))
	for k, v := range hdr {
		fmt.Fprintf(&b, "%s: %s\r\n", k, v)
	}
	b.WriteString("\r\n")
	b.WriteString(body)
	if _, err := io.WriteString(conn, b.String()); err != nil {
		return 0, "", err
	}
	resp, err := io.ReadAll(conn)
	text := string(resp)
	if !strings.HasPrefix(text, "HTTP/1.1 ") {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return 0, text, err
	}
	var status int
	fmt.Sscanf(text[len("HTTP/1.1 "):], "%d", &status)
	if i := strings.Index(text, "\r\n\r\n"); i >= 0 {
		text = text[i+4:]
	}
	return status, text, nil
}

const oneAlert = `{"version":"4","status":"firing","alerts":[{"status":"firing","labels":{"alertname":"T","note":"` + bodyMarker + `"}}]}`

// bodyMarker and headerMarker are sent in request bodies and headers; no log
// line may hold them.
const (
	bodyMarker   = "body-marker-3d9a"
	headerMarker = "header-marker-e71f"
)
