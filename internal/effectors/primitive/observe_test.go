package primitive

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type upstreamCall struct {
	marker   any
	status   int
	err      error
	duration time.Duration
}

type upstreamLog struct {
	mu    sync.Mutex
	calls []upstreamCall
}

func (l *upstreamLog) observe(ctx context.Context, status int, err error, duration time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, upstreamCall{marker: ctx.Value(markerKey{}), status: status, err: err, duration: duration})
}

type markerKey struct{}

func observedClient(t *testing.T, server *httptest.Server, tokens TokenSource, log *upstreamLog) *HTTPClient {
	t.Helper()
	client, err := NewHTTPClient(HTTPConfig{BaseURL: server.URL, Tokens: tokens, Observe: log.observe})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestOBS9_EveryUpstreamCallIsObserved(t *testing.T) {
	var mu sync.Mutex
	statuses := []int{http.StatusOK, http.StatusTooManyRequests}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		status := statuses[0]
		statuses = statuses[1:]
		mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()
	log := &upstreamLog{}
	client := observedClient(t, server, &testTokens{token: "secret"}, log)
	ctx := context.WithValue(context.Background(), markerKey{}, "op-1")
	for range 2 {
		if _, failure := client.Do(ctx, HTTPRequest{Method: http.MethodGet, Path: "/api/x"}, 1<<10, time.Second); failure != nil {
			t.Fatal(failure)
		}
	}
	if len(log.calls) != 2 || log.calls[0].status != 200 || log.calls[1].status != 429 {
		t.Fatalf("calls = %+v", log.calls)
	}
	for _, call := range log.calls {
		if call.marker != "op-1" || call.err != nil || call.duration < 0 {
			t.Fatalf("call lost its context or timing: %+v", call)
		}
	}
}

func TestOBS9_TokenRetryIsTwoObservedCalls(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer rotated" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()
	log := &upstreamLog{}
	client := observedClient(t, server, &testTokens{token: "old", next: "rotated"}, log)
	if _, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/api/x"}, 1<<10, time.Second); failure != nil {
		t.Fatal(failure)
	}
	if len(log.calls) != 2 || log.calls[0].status != 401 || log.calls[1].status != 200 {
		t.Fatalf("calls = %+v", log.calls)
	}
}

func TestOBS9_TimeoutAndConnectErrorsAreObserved(t *testing.T) {
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer slow.Close()
	defer close(release)
	log := &upstreamLog{}
	client := observedClient(t, slow, nil, log)
	if _, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/api/x"}, 1<<10, 50*time.Millisecond); failure == nil || failure.Code != CodeTimeout {
		t.Fatalf("failure = %+v, want timeout", failure)
	}
	if len(log.calls) != 1 || log.calls[0].status != 0 || !errors.Is(log.calls[0].err, context.DeadlineExceeded) {
		t.Fatalf("timeout call = %+v", log.calls)
	}

	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := closed.URL
	closed.Close()
	refused := &upstreamLog{}
	client, err := NewHTTPClient(HTTPConfig{BaseURL: url, Observe: refused.observe})
	if err != nil {
		t.Fatal(err)
	}
	if _, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/api/x"}, 1<<10, time.Second); failure == nil || failure.Code != CodeConnect {
		t.Fatalf("failure = %+v, want connect", failure)
	}
	if len(refused.calls) != 1 || refused.calls[0].status != 0 || refused.calls[0].err == nil || errors.Is(refused.calls[0].err, context.DeadlineExceeded) {
		t.Fatalf("connect call = %+v", refused.calls)
	}
}

func TestOBS9_ClientWithoutObserver(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{}`)) }))
	defer server.Close()
	client, err := NewHTTPClient(HTTPConfig{BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/api/x"}, 1<<10, time.Second); failure != nil {
		t.Fatal(failure)
	}
}
