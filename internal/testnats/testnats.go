// Package testnats is a test helper only: it starts, stops and restarts an
// embedded nats-server v2.11.4 with JetStream on a temporary store directory,
// listening on 127.0.0.1 only. Request uses a raw socket so tests outside
// internal/natsx can inspect and change server state without importing nats.go.
package testnats

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

// User and Password are the core's user of the embedded servers; the password
// is a made-up literal, not a secret.
const (
	User     = "core"
	Password = "test-password-not-secret"
)

// readyTimeout bounds the wait for a server to accept connections.
const readyTimeout = 10 * time.Second

// Server is one embedded server; Restart reuses its store directory and port.
type Server struct {
	t    testing.TB
	opts server.Options
	srv  *server.Server
}

// Start starts a JetStream server with the user User / Password; it is shut
// down when the test ends.
func Start(t testing.TB) *Server {
	t.Helper()
	return StartWith(t, server.Options{Users: Users(Password, nil)})
}

// Users is the user list with the core's user, its password and permissions
// (nil = everything allowed).
func Users(password string, perms *server.Permissions) []*server.User {
	return []*server.User{{Username: User, Password: password, Permissions: perms}}
}

// StartWith is Start with the given options. Host is always 127.0.0.1 and
// JetStream is on; Port defaults to a random one and StoreDir to t.TempDir().
func StartWith(t testing.TB, o server.Options) *Server {
	t.Helper()
	o.Host = "127.0.0.1"
	if o.Port == 0 {
		o.Port = -1
	}
	o.JetStream = true
	if o.StoreDir == "" {
		o.StoreDir = t.TempDir()
	}
	o.NoSigs = true
	o.NoLog = true
	s := &Server{t: t, opts: o}
	s.srv = s.run(s.opts)
	if s.srv == nil {
		t.Fatalf("testnats: server not ready within %s", readyTimeout)
	}
	s.opts.Port = s.srv.Addr().(*net.TCPAddr).Port // a restart listens on the same port
	t.Cleanup(s.Stop)
	return s
}

func (s *Server) run(o server.Options) *server.Server {
	s.t.Helper()
	srv, err := server.NewServer(&o)
	if err != nil {
		s.t.Fatalf("testnats: new server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(readyTimeout) {
		srv.Shutdown()
		srv.WaitForShutdown()
		return nil
	}
	return srv
}

// URL is the client URL of the server, nats://127.0.0.1:<port>.
func (s *Server) URL() string { return "nats://127.0.0.1:" + strconv.Itoa(s.opts.Port) }

// Port is the server's client port.
func (s *Server) Port() int { return s.opts.Port }

// Stop shuts the server down and waits until it has stopped; a second Stop is a no-op.
func (s *Server) Stop() {
	if s.srv == nil {
		return
	}
	s.srv.Shutdown()
	s.srv.WaitForShutdown()
	s.srv = nil
}

// Restart starts a new server on the same store directory and port.
func (s *Server) Restart() { s.RestartWith(s.opts.Users) }

// RestartWith is Restart with another user list (for example another password).
func (s *Server) RestartWith(users []*server.User) {
	s.t.Helper()
	s.Stop()
	s.opts.Users = users
	deadline := time.Now().Add(readyTimeout)
	for {
		if srv := s.run(s.opts); srv != nil {
			s.srv = srv
			return
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("testnats: restarted server not ready within %s", readyTimeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Request sends one request with the user User / Password over a raw socket and
// returns the reply payload: for example a JetStream API call such as
// $JS.API.STREAM.INFO.<name>.
func (s *Server) Request(subject string, payload []byte) ([]byte, error) {
	return Request(s.URL(), User, Password, subject, payload)
}

// Request is the raw-socket request of Server.Request against any server URL
// nats://host:port.
func Request(url, user, password, subject string, payload []byte) ([]byte, error) {
	conn, err := net.DialTimeout("tcp", strings.TrimPrefix(url, "nats://"), 5*time.Second)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	r := bufio.NewReader(conn)
	if line, err := r.ReadString('\n'); err != nil || !strings.HasPrefix(line, "INFO ") {
		return nil, fmt.Errorf("testnats: no INFO: %q %v", line, err)
	}
	connect, _ := json.Marshal(map[string]any{"verbose": false, "pedantic": false, "user": user, "pass": password, "protocol": 1})
	const inbox = "_INBOX.testnats"
	msg := fmt.Sprintf("CONNECT %s\r\nSUB %s 1\r\nPUB %s %s %d\r\n%s\r\nPING\r\n", connect, inbox, subject, inbox, len(payload), payload)
	if _, err := io.WriteString(conn, msg); err != nil {
		return nil, err
	}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("testnats: read: %w", err)
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(line, "-ERR"):
			return nil, fmt.Errorf("testnats: %s", line)
		case line == "PING":
			_, _ = io.WriteString(conn, "PONG\r\n")
		case strings.HasPrefix(line, "MSG "):
			f := strings.Fields(line)
			n, err := strconv.Atoi(f[len(f)-1])
			if err != nil {
				return nil, fmt.Errorf("testnats: bad MSG line %q", line)
			}
			buf := make([]byte, n+2)
			if _, err := io.ReadFull(r, buf); err != nil {
				return nil, err
			}
			return buf[:n], nil
		}
	}
}

// JS sends a JetStream API request (subject $JS.API.<api>) and decodes the
// reply into out; an API error in the reply is returned as an error.
func (s *Server) JS(api string, req any, out any) error {
	var payload []byte
	if req != nil {
		b, err := json.Marshal(req)
		if err != nil {
			return err
		}
		payload = b
	}
	reply, err := s.Request("$JS.API."+api, payload)
	if err != nil {
		return err
	}
	var apiErr struct {
		Error *struct {
			Code        int    `json:"code"`
			Description string `json:"description"`
		} `json:"error"`
	}
	if err := json.Unmarshal(reply, &apiErr); err != nil {
		return fmt.Errorf("testnats: reply %q: %w", reply, err)
	}
	if apiErr.Error != nil {
		return fmt.Errorf("testnats: %s: %d %s", api, apiErr.Error.Code, apiErr.Error.Description)
	}
	if out != nil {
		return json.Unmarshal(reply, out)
	}
	return nil
}

// StreamInfo is the part of a stream's info the tests read.
type StreamInfo struct {
	Config struct {
		Name       string        `json:"name"`
		Subjects   []string      `json:"subjects"`
		Storage    string        `json:"storage"`
		MaxAge     time.Duration `json:"max_age"`
		Duplicates time.Duration `json:"duplicate_window"`
	} `json:"config"`
	State struct {
		Msgs     uint64 `json:"messages"`
		LastSeq  uint64 `json:"last_seq"`
		Subjects int    `json:"num_subjects"`
	} `json:"state"`
}

// Stream returns the info of stream name.
func (s *Server) Stream(name string) (StreamInfo, error) {
	var si StreamInfo
	err := s.JS("STREAM.INFO."+name, nil, &si)
	return si, err
}

// ConsumerExists reports whether the durable consumer exists on stream.
func (s *Server) ConsumerExists(stream, name string) bool {
	return s.JS("CONSUMER.INFO."+stream+"."+name, nil, nil) == nil
}

// DeleteConsumer deletes the consumer on the server.
func (s *Server) DeleteConsumer(stream, name string) error {
	return s.JS("CONSUMER.DELETE."+stream+"."+name, nil, nil)
}
