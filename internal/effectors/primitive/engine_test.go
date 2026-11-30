package primitive

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
)

func TestPRIM_3_ErrorClassificationAndCodes(t *testing.T) {
	t.Run("Upstream unavailable", func(t *testing.T) {
		response := &HTTPResponse{Status: 503, Header: make(http.Header)}
		failure := ClassifyHTTP(response, http.MethodGet, "/api/dashboards/uid/{uid}", testNow)
		requireFailure(t, failure, ClassTransient, CodeHTTP5xx)
		delay, retry := retryDelay(failure, 1, grafanaRetry, testNow.Add(time.Minute))
		if !retry || delay != 2*time.Second {
			t.Fatalf("delay = %v retry = %v", delay, retry)
		}
	})

	t.Run("Rate limited with hint", func(t *testing.T) {
		response := &HTTPResponse{Status: 429, Header: http.Header{"Retry-After": []string{"7"}}}
		failure := ClassifyHTTP(response, http.MethodPost, "/api/issues/{issue}/comments", testNow)
		requireFailure(t, failure, ClassTransient, CodeRateLimited)
		if failure.RetryAfter != 7*time.Second {
			t.Fatalf("Retry-After hint = %v, want 7s", failure.RetryAfter)
		}
		delay, retry := retryDelay(failure, 1, grafanaRetry, testNow.Add(60*time.Second))
		if !retry || delay != 7*time.Second {
			t.Fatalf("delay = %v retry = %v, want the Retry-After hint", delay, retry)
		}
	})

	t.Run("Retry-After beyond not_after", func(t *testing.T) {
		failure := &Error{Class: ClassTransient, Code: CodeRateLimited, Message: CodeRateLimited, RetryAfter: 600 * time.Second}
		// The command's own retry raises backoff_max to 300 s; the 600 s hint
		// is capped there and then at not_after, 40 s away.
		delay, retry := retryDelay(failure, 1, effector.Retry{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 300 * time.Second}, testNow.Add(40*time.Second))
		if !retry || delay != 40*time.Second {
			t.Fatalf("delay = %v retry = %v", delay, retry)
		}
	})

	t.Run("Retry-After HTTP date and overflow boundaries", func(t *testing.T) {
		date := testNow.Add(10 * time.Second).Format(http.TimeFormat)
		if got := ParseRetryAfter(date, testNow); got != 10*time.Second {
			t.Fatalf("HTTP-date delay = %v", got)
		}
		failure := &Error{Class: ClassTransient, Code: CodeRateLimited, Message: CodeRateLimited,
			RetryAfter: ParseRetryAfter("9223372036854775807", testNow)}
		if failure.RetryAfter <= 0 {
			t.Fatal("large Retry-After overflowed")
		}
		delay, _ := retryDelay(failure, 1, grafanaRetry, testNow.Add(time.Hour))
		if delay != 60*time.Second {
			t.Fatalf("capped delay = %v", delay)
		}
	})

	t.Run("Closed taxonomy excludes uncertain", func(t *testing.T) {
		for class, codes := range validCodes {
			for code := range codes {
				if !(&Error{Class: class, Code: code}).Validate() {
					t.Fatalf("declared code rejected: %s/%s", class, code)
				}
			}
		}
		if (&Error{Class: "uncertain", Code: "unreconciled"}).Validate() {
			t.Fatal("uncertain/unreconciled is still accepted")
		}
	})
}

func TestPRIM_13_CallBoundsAndInInstanceConcurrency(t *testing.T) {
	t.Run("Render timeout", func(t *testing.T) {
		if got := CallBudget("grafana", "render_panel", false); got != 25*time.Second {
			t.Fatalf("render budget = %v", got)
		}
		cancelled := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
				close(cancelled)
			case <-time.After(time.Second):
			}
		}))
		defer server.Close()
		client := testHTTPClient(t, server, nil, true)
		started := time.Now()
		_, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/render/d-solo/abc/_", RouteTemplate: "/render/d-solo/{uid}/_"}, PNGCap, 20*time.Millisecond)
		requireFailure(t, failure, ClassTimeout, CodeTimeout)
		if time.Since(started) > 500*time.Millisecond {
			t.Fatal("call was not cancelled inside its bound")
		}
		select {
		case <-cancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream request context was not cancelled")
		}
	})

	t.Run("Response body timeout", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "image/png")
			w.WriteHeader(200)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(time.Second):
			}
		}))
		defer server.Close()
		client := testHTTPClient(t, server, nil, true)
		_, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/render/d-solo/abc/_", RouteTemplate: "/render/d-solo/{uid}/_"}, PNGCap, 20*time.Millisecond)
		requireFailure(t, failure, ClassTimeout, CodeTimeout)
	})

	t.Run("Render policy default", func(t *testing.T) {
		policy := DefaultRatePolicies()["grafana.render_panel"]
		if policy.Burst != 2 || policy.Rate != 0.5 || time.Duration(float64(time.Second)/policy.Rate) != 2*time.Second {
			t.Fatalf("render policy = %#v", policy)
		}
	})
}

// TestPRIM_22 production 401 refresh is asserted in token_test.go; the stale
// 401-reread helper of this file was removed (F-208). The invalid-argument
// validation of PRIM-2 stays with the production GrafanaService.
func TestPRIM_2_InvalidArgumentsValidateBeforeRequests(t *testing.T) {
	t.Run("Invalid argument", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		grafana := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet())
		_, failure := grafana.Dashboard(context.Background(), "../admin")
		requireFailure(t, failure, ClassInvalid, CodeBadUID)
		if requests.Load() != 0 {
			t.Fatalf("requests = %d", requests.Load())
		}
	})
}
