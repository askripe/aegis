package ingress

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
)

type recordedRequest struct {
	source   string
	code     int
	duration time.Duration
}

type recordingMetrics struct {
	mu         sync.Mutex
	requests   []recordedRequest
	rejections []string
}

func (m *recordingMetrics) IngressRequest(source string, code int, duration time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, recordedRequest{source: source, code: code, duration: duration})
}

func (m *recordingMetrics) IngressRejected(source, reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rejections = append(m.rejections, source+":"+reason)
}

func newMeteredServer(t *testing.T, b *fakeBus, sources map[string]config.SourceConfig) (*Server, *recordingMetrics) {
	t.Helper()
	recorder := &recordingMetrics{}
	options := testOptions(sources)
	options.Metrics = recorder
	options.MaxPayload = 64 << 10
	s, err := New(b, options, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, recorder
}

func TestOBS9_10_11_IngressRequestAndRejectionMetrics(t *testing.T) {
	b := newFakeBus()
	sources := map[string]config.SourceConfig{
		"alertmanager": {AuthKind: "bearer", Secrets: map[string]string{"am": "secret"}, MaxBody: 1 << 10},
		"youtrack":     {AuthKind: "none"},
	}
	s, recorder := newMeteredServer(t, b, sources)
	auth := map[string]string{"Authorization": "Bearer secret"}
	for _, tc := range []struct {
		name    string
		method  string
		path    string
		body    []byte
		headers map[string]string
		code    int
		source  string
		reason  string
	}{
		{"accepted", http.MethodPost, AlertmanagerPath, []byte(`{"alerts":[]}`), auth, http.StatusOK, "alertmanager", ""},
		{"duplicate accepted", http.MethodPost, AlertmanagerPath, []byte(`{"alerts":[]}`), auth, http.StatusOK, "alertmanager", ""},
		{"unauthenticated", http.MethodPost, AlertmanagerPath, []byte(`{"alerts":[]}`), nil, http.StatusUnauthorized, "alertmanager", "auth"},
		{"body too large", http.MethodPost, AlertmanagerPath, bytes.Repeat([]byte("a"), 2<<10), auth, http.StatusRequestEntityTooLarge, "alertmanager", "body_too_large"},
		{"not json", http.MethodPost, AlertmanagerPath, []byte(`{`), auth, http.StatusBadRequest, "alertmanager", "invalid"},
		{"method", http.MethodGet, AlertmanagerPath, nil, auth, http.StatusMethodNotAllowed, "alertmanager", "invalid"},
		{"comment without fields", http.MethodPost, CommentPath, []byte(`{}`), nil, http.StatusBadRequest, "youtrack", "invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(recorder.rejections)
			w := performRequest(s, tc.method, tc.path, tc.body, tc.headers)
			if w.Code != tc.code {
				t.Fatalf("status = %d, want %d: %s", w.Code, tc.code, w.Body.String())
			}
			last := recorder.requests[len(recorder.requests)-1]
			if last.source != tc.source || last.code != tc.code || last.duration < 0 {
				t.Fatalf("request metric = %+v", last)
			}
			if tc.reason == "" {
				if len(recorder.rejections) != before {
					t.Fatalf("accepted request counted as rejection: %v", recorder.rejections)
				}
				return
			}
			if len(recorder.rejections) != before+1 || recorder.rejections[before] != tc.source+":"+tc.reason {
				t.Fatalf("rejections = %v, want %s:%s", recorder.rejections, tc.source, tc.reason)
			}
		})
	}
	performRequest(s, http.MethodGet, "/livez", nil, nil)
	performRequest(s, http.MethodGet, "/readyz", nil, nil)
	performRequest(s, http.MethodPost, "/v1/unknown", []byte(`{}`), nil)
	if len(recorder.requests) != 7 {
		t.Fatalf("health and unknown routes must not be counted as hook requests: %+v", recorder.requests)
	}
}

func TestOBS11_IngressPublishFailureMetric(t *testing.T) {
	b := newFakeBus()
	b.hook = func(context.Context, bus.Publication, int) (bus.PublishResult, error, bool) {
		return bus.PublishResult{}, errors.New("nats down"), true
	}
	s, recorder := newMeteredServer(t, b, noneSources())
	w := performRequest(s, http.MethodPost, AlertmanagerPath, []byte(`{"alerts":[]}`), nil)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", w.Code)
	}
	if len(recorder.requests) != 1 || recorder.requests[0].code != http.StatusServiceUnavailable {
		t.Fatalf("requests = %+v", recorder.requests)
	}
	if len(recorder.rejections) != 1 || recorder.rejections[0] != "alertmanager:publish_failed" {
		t.Fatalf("rejections = %v", recorder.rejections)
	}
}

func TestOBS11_OversizedBodyStillClosesTheConnection(t *testing.T) {
	b := newFakeBus()
	sources := map[string]config.SourceConfig{"alertmanager": {AuthKind: "none", MaxBody: 16}}
	s, _ := newMeteredServer(t, b, sources)
	server := httptest.NewServer(s)
	defer server.Close()
	response, err := http.Post(server.URL+AlertmanagerPath, "application/json", bytes.NewReader(bytes.Repeat([]byte("a"), 1<<10)))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusRequestEntityTooLarge || !response.Close {
		t.Fatalf("status = %d close = %v, want 413 with connection close", response.StatusCode, response.Close)
	}
}

func TestOBS11_RejectionReasonMapping(t *testing.T) {
	for internal, want := range map[string]string{
		"":               "",
		"authentication": "auth",
		"body_limit":     "body_too_large",
		"message_limit":  "body_too_large",
		"publish_failed": "publish_failed",
		"utf8":           "invalid",
		"json":           "invalid",
		"dedup_fields":   "invalid",
		"body_read":      "invalid",
		"envelope":       "invalid",
		"method":         "invalid",
	} {
		if got := rejectionReason(internal); got != want {
			t.Errorf("rejectionReason(%q) = %q, want %q", internal, got, want)
		}
	}
	recorder := &statusRecorder{ResponseWriter: httptest.NewRecorder()}
	if recorder.code() != http.StatusOK {
		t.Fatal("an unwritten response is a 200")
	}
	_, _ = recorder.Write([]byte("ok"))
	recorder.WriteHeader(http.StatusTeapot)
	if recorder.code() != http.StatusOK {
		t.Fatalf("status after implicit 200 = %d", recorder.code())
	}
}
