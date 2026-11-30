package effector_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectors/primitive"
)

// TestEFC_4_ProductionHTTPClassification asserts the EFC-3/EFC-4 HTTP status
// taxonomy on primitive.ClassifyHTTP, the classifier the binary runs for every
// upstream answer (internal/effectors/youtrack/client.go, the Grafana and
// metrics primitives). It lives in the external test package so that this
// directory's tests can name the production classifier. Expected classes and
// codes are the literal values of EFC-3 and EFC-4.
func TestEFC_4_ProductionHTTPClassification(t *testing.T) {
	now := time.Date(2026, time.November, 24, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		status     int
		retryAfter string
		class      string
		code       string
		delay      time.Duration
	}{
		// EFC-3 "Failed result": HTTP 400 is class permanent.
		{name: "Failed result 400", status: 400, class: "permanent", code: "http_4xx"},
		{name: "Workflow 422", status: 422, class: "permanent", code: "http_4xx"},
		// EFC-4 "Unauthorized is not retried": 401 is terminal unauthorized http_401.
		{name: "Unauthorized 401", status: 401, class: "unauthorized", code: "http_401"},
		// EFC-4: 403 is terminal unauthorized http_403.
		{name: "Forbidden 403", status: 403, class: "unauthorized", code: "http_403"},
		// EFC-4 "Rate limited": 429 is transient rate_limited carrying Retry-After 7 s.
		{name: "Rate limited 429", status: 429, retryAfter: "7", class: "transient", code: "rate_limited", delay: 7 * time.Second},
		{name: "Redirect 302", status: 302, class: "unauthorized", code: "redirect"},
		{name: "Upstream 503 with Retry-After", status: 503, retryAfter: "3", class: "transient", code: "http_5xx", delay: 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := make(http.Header)
			if tc.retryAfter != "" {
				header.Set("Retry-After", tc.retryAfter)
			}
			failure := primitive.ClassifyHTTP(&primitive.HTTPResponse{Status: tc.status, Header: header,
				Body: []byte(`{"error":"secret upstream body"}`)}, http.MethodGet, "/api/issues/{issue}", now)
			if failure == nil {
				t.Fatalf("status %d classified as success", tc.status)
			}
			if string(failure.Class) != tc.class || failure.Code != tc.code || failure.RetryAfter != tc.delay {
				t.Fatalf("status %d = %s/%s retry_after %s, want %s/%s retry_after %s",
					tc.status, failure.Class, failure.Code, failure.RetryAfter, tc.class, tc.code, tc.delay)
			}
			if strings.Contains(failure.Message, "secret") {
				t.Fatalf("upstream body entered the failure message %q", failure.Message)
			}
			if failure.Status != tc.status || failure.Route != "/api/issues/{issue}" {
				t.Fatalf("failure route/status = %q/%d", failure.Route, failure.Status)
			}
		})
	}
	t.Run("Success is not a failure", func(t *testing.T) {
		if failure := primitive.ClassifyHTTP(&primitive.HTTPResponse{Status: 200, Header: make(http.Header)}, http.MethodGet, "/api/issues/{issue}", now); failure != nil {
			t.Fatalf("200 classified as %#v", failure)
		}
	})
}
