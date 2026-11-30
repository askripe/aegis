package youtrack

import (
	"context"
	"io"
	"net/http"
	"sync"
	"time"
)

// boundTransport bounds only the requests whose path with query is listed,
// so the requests a test expects to succeed carry no short timeout. limit is
// the number of requests of a listed path that are bounded (counted per path,
// in arrival order); a negative limit bounds every request of that path.
type boundTransport struct {
	timeout time.Duration
	limit   int
	paths   map[string]bool
	mu      sync.Mutex
	seen    map[string]int
}

func (b *boundTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	path := req.URL.RequestURI()
	bound := false
	if b.paths[path] {
		b.mu.Lock()
		b.seen[path]++
		bound = b.limit < 0 || b.seen[path] <= b.limit
		b.mu.Unlock()
	}
	if !bound {
		return http.DefaultTransport.RoundTrip(req)
	}
	ctx, cancel := context.WithTimeout(req.Context(), b.timeout)
	resp, err := http.DefaultTransport.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel()
		return nil, err
	}
	resp.Body = &cancelOnClose{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

func newBoundClient(timeout time.Duration, limit int, paths []string) *http.Client {
	set := make(map[string]bool, len(paths))
	for _, path := range paths {
		set[path] = true
	}
	return &http.Client{Transport: &boundTransport{timeout: timeout, limit: limit, paths: set, seen: map[string]int{}}}
}

// boundOnly returns a client with no overall timeout that bounds every
// request of the listed paths by timeout.
func boundOnly(timeout time.Duration, paths ...string) *http.Client {
	return newBoundClient(timeout, -1, paths)
}

// boundFirst returns a client with no overall timeout that bounds only the
// first request of each listed path by timeout (for a path whose first answer
// is delayed and whose later answers are not).
func boundFirst(timeout time.Duration, paths ...string) *http.Client {
	return newBoundClient(timeout, 1, paths)
}
