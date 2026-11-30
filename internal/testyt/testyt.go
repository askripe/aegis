// Package testyt is a test helper only: it starts a fake YouTrack server on
// 127.0.0.1 that records every request (method, path with query, headers,
// body) in order and answers per path with settable statuses, bodies and
// delays. Tests point youtrack.base_url at it; it stands in for YouTrack, it
// is not one.
package testyt

import (
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"
)

// Request is one recorded request, in arrival order.
type Request struct {
	Method string      // the HTTP method
	Path   string      // the path with its query
	Header http.Header // every header of the request
	Body   []byte      // the request body
}

// Answer is what the server answers requests of one path with: a status, a
// body and a delay served before the answer. A path set with several answers
// serves them in order, and the last one repeats.
type Answer struct {
	Status int           // 0 counts as 200
	Body   string        // the answer body
	Header http.Header   // optional response headers, cloned before use
	Delay  time.Duration // served before the answer; the request ends when its context does
}

// Server is one fake YouTrack server listening on 127.0.0.1.
type Server struct {
	ln      net.Listener
	mu      sync.Mutex
	reqs    []Request
	answers map[string][]Answer
}

// Start starts the server on a port of 127.0.0.1; it is closed when the test
// ends.
func Start(t testing.TB) *Server {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("testyt: listen: %v", err)
	}
	s := &Server{ln: ln, answers: map[string][]Answer{}}
	srv := &http.Server{Handler: s, ReadHeaderTimeout: 10 * time.Second}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		<-done
	})
	return s
}

// URL is the base URL of the server in the form http://127.0.0.1:<port>.
func (s *Server) URL() string { return "http://" + s.ln.Addr().String() }

// Set sets the answers of path (with its query), served in order, the last one
// repeating; a path never set answers 200 with the body "{}".
func (s *Server) Set(path string, as ...Answer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answers[path] = as
}

// Requests returns the recorded requests in order.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Request(nil), s.reqs...)
}

// RequestsOf returns the recorded requests of one path, in order.
func (s *Server) RequestsOf(path string) []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Request
	for _, r := range s.reqs {
		if r.Path == path {
			out = append(out, r)
		}
	}
	return out
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body []byte
	if r.Body != nil {
		// The bodies of the requests the handler sends are small and known;
		// the limit only keeps a runaway body from filling the memory.
		b, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err == nil {
			body = b
		}
	}
	uri := r.URL.RequestURI()
	s.mu.Lock()
	s.reqs = append(s.reqs, Request{Method: r.Method, Path: uri, Header: r.Header.Clone(), Body: body})
	as := s.answers[uri]
	var a Answer
	if len(as) > 0 {
		a = as[0]
		if len(as) > 1 {
			s.answers[uri] = as[1:]
		}
	}
	s.mu.Unlock()
	if a.Delay > 0 {
		t := time.NewTimer(a.Delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-r.Context().Done():
			return // the client is gone; the request stays recorded
		}
	}
	status := a.Status
	if status == 0 {
		status = http.StatusOK
	}
	if a.Body == "" {
		a.Body = "{}"
	}
	for key, values := range a.Header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(status)
	_, _ = w.Write([]byte(a.Body))
}
