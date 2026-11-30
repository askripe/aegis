package main

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
)

// cb6Valid is a valid procedure file; cb6Broken is the same file with an
// unknown top-level field, as
// TestLoadProcedureErrors/unknown_top-level_field).
const (
	cb6Valid = `name: cb6
listen:
  subject: aegis.cb6
steps:
  - name: seen
    do: compute
    value: 'input.id'
`
	cb6Broken = `name: cb6
when: 'true'
listen:
  subject: aegis.cb6
steps:
  - name: seen
    do: compute
    value: 'input.id'
`
)

// proxyClients is the number of client connections the proxy has accepted.
func (p *natsProxy) proxyClients() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.clients)
}

// TestBinaryProcedureLoad verifies that invalid procedures stop startup before
// the listener opens and produce a fatal process exit.
// See openspec/specs/procedure-runtime/spec.md, PRC-1.
// See openspec/specs/process-lifecycle/spec.md, IF-15 and IF-21.
func TestLoadStopsStart(t *testing.T) {
	s := testnats.Start(t)
	// Every connection to the embedded server passes the proxy, which counts it.
	proxy := startProxy(t, hostPort(s.URL()), "")

	for _, tc := range []struct {
		name  string
		setup func(t *testing.T) (dir, names string)
	}{
		{"load_error", func(t *testing.T) (string, string) {
			dir := t.TempDir()
			f := filepath.Join(dir, "cb6.yaml")
			if err := os.WriteFile(f, []byte(cb6Broken), 0o600); err != nil {
				t.Fatal(err)
			}
			return dir, f
		}},
		{"missing_directory", func(t *testing.T) (string, string) {
			dir := filepath.Join(t.TempDir(), "absent-procedures")
			return dir, dir
		}},
		{"unreadable_entry", func(t *testing.T) (string, string) {
			// A directory named <name>.yaml: its read as a file fails for
			// whoever runs the test, root included.
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "cb6.yaml"), []byte(cb6Valid), 0o600); err != nil {
				t.Fatal(err)
			}
			entry := filepath.Join(dir, "entry.yaml")
			if err := os.Mkdir(entry, 0o755); err != nil {
				t.Fatal(err)
			}
			return dir, entry
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, names := tc.setup(t)
			before := proxy.proxyClients()
			listen := freeAddr(t)
			cfg := writeConfigWith(t, proxy.url(), listen, "youtrack:\n  base_url: https://youtrack.invalid\n", dir)
			c := startChild(t, childOpts{config: cfg})
			e := c.wait(20 * time.Second)
			c.wantEnd(e, 1, "start failed")
			l := logcheck.Find(c.out.String(), "start failed")[0]
			if l.Level != "ERROR" || !strings.Contains(l.String("error"), names) {
				t.Fatalf("start failed line %v (level %s), want an error naming %s", l.Fields, l.Level, names)
			}
			for _, secret := range []string{testnats.Password, ytToken} {
				if strings.Contains(c.out.String(), secret) {
					t.Fatalf("the output holds a secret:\n%s", c.out)
				}
			}
			for _, msg := range []string{"NATS connect attempt failed", "NATS connected", "listening"} {
				if c.count(msg) != 0 {
					t.Fatalf("a %q line before the load error:\n%s", msg, c.out)
				}
			}
			if n := proxy.proxyClients() - before; n != 0 {
				t.Fatalf("the embedded server saw %d client connections, want none", n)
			}
			// No listener was opened: the address is still free.
			ln, err := net.Listen("tcp", listen)
			if err != nil {
				t.Fatalf("the listen address is taken: %v", err)
			}
			ln.Close()
			for _, err := range logcheck.CheckAll(c.out.String()) {
				t.Errorf("line not in the IF-20 table: %v", err)
			}
		})
	}

	t.Run("fixed", func(t *testing.T) {
		dir := t.TempDir()
		f := filepath.Join(dir, "cb6.yaml")
		if err := os.WriteFile(f, []byte(cb6Broken), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg := writeConfigWith(t, proxy.url(), "127.0.0.1:0", "youtrack:\n  base_url: https://youtrack.invalid\n", dir)
		c := startChild(t, childOpts{config: cfg})
		c.wantEnd(c.wait(20*time.Second), 1, "start failed")
		// The same directory, fixed: the core starts.
		if err := os.WriteFile(f, []byte(cb6Valid), 0o600); err != nil {
			t.Fatal(err)
		}
		before := proxy.proxyClients()
		c = startChild(t, childOpts{config: cfg})
		c.listenAddr()
		if proxy.proxyClients() == before { // the count of the cases above is live
			t.Fatal("the started core did not pass the counting proxy")
		}
		if c.waitLine(5*time.Second, "consumer started").String("consumer") != "cb6" {
			t.Fatalf("no consumer cb6:\n%s", c.out)
		}
		c.signal(syscall.SIGTERM)
		c.wantEnd(c.wait(20*time.Second), 0, "stopped")
	})
}

// freeAddr returns a 127.0.0.1 address whose port nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}
