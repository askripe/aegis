package primitive

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/telemetry"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// traceTokenSource is a fixed TokenSource so the span-leak assertion can look
// for the exact token value.
type traceTokenSource struct{ token string }

func (s traceTokenSource) Token() string       { return s.token }
func (traceTokenSource) Reload() (bool, error) { return false, nil }

// TestOBS6UpstreamSpanExported proves one bounded upstream call starts one
// upstream CLIENT span of the target and route (F-82) against a loopback
// upstream: it records the status code and duration and never records the
// token or any request or response data (OBS-6, PRIM-18).
func TestOBS6UpstreamSpanExported(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	exporter := tracetest.NewInMemoryExporter()
	traceRuntime, err := telemetry.NewWithExporter(context.Background(), telemetry.Options{
		Config: telemetry.Config{Exporter: "otlp", SampleRatio: 1}, Kind: "effector",
		InstanceID: "aegis-effector-trace-1", QueueSize: 64, ExportTimeout: time.Second,
	}, exporter)
	if err != nil {
		t.Fatalf("telemetry: %v", err)
	}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = traceRuntime.Shutdown(shutdownCtx)
	})
	tokens := traceTokenSource{token: "secret-token-do-not-record"}
	client, err := NewHTTPClient(HTTPConfig{BaseURL: server.URL, Tokens: tokens,
		Target: "youtrack", Telemetry: traceRuntime, Now: func() time.Time { return time.Unix(1764000000, 0).UTC() }})
	if err != nil {
		t.Fatal(err)
	}
	response, failure := client.Do(metrics.WithOperation(context.Background(), "youtrack", "comment", time.Now()), HTTPRequest{
		Method: http.MethodGet, Path: "/api/issues", RouteTemplate: "/api/issues/{issue}",
	}, 1<<20, time.Second)
	if failure != nil {
		t.Fatalf("upstream call failed: %s/%s", failure.Class, failure.Code)
	}
	if response.Status != http.StatusOK {
		t.Fatalf("status = %d", response.Status)
	}
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	if err := traceRuntime.ForceFlush(flushCtx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want one upstream span", len(spans))
	}
	span := spans[0]
	if span.Name != "upstream youtrack.comment" {
		t.Fatalf("span name = %q, want upstream youtrack.comment", span.Name)
	}
	if span.SpanKind != trace.SpanKindClient {
		t.Fatalf("span kind = %v, want CLIENT", span.SpanKind)
	}
	if got := spanAttribute(t, span, "aegis.target"); got != "youtrack" {
		t.Fatalf("aegis.target = %q", got)
	}
	if got := spanAttribute(t, span, "aegis.op"); got != "comment" {
		t.Fatalf("aegis.op = %q", got)
	}
	if got := spanAttributeEmitted(t, span, "http.response.status_code"); got != "200" {
		t.Fatalf("http.response.status_code = %q, want 200", got)
	}
	for _, pair := range span.Attributes {
		value := pair.Value.AsString()
		if value == "secret-token-do-not-record" || value == `{"ok":true}` || value == "/api/issues" {
			t.Fatalf("span leaked PRIM-18 data: %s=%s", pair.Key, value)
		}
	}
}

// TestOBS6UpstreamSpanFailureOutcome proves a transport failure records the
// classified outcome without copying the error message (F-82, PRIM-18).
func TestOBS6UpstreamSpanFailureOutcome(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	traceRuntime, err := telemetry.NewWithExporter(context.Background(), telemetry.Options{
		Config: telemetry.Config{Exporter: "otlp", SampleRatio: 1}, Kind: "effector",
		InstanceID: "aegis-effector-trace-1", QueueSize: 64, ExportTimeout: time.Second,
	}, exporter)
	if err != nil {
		t.Fatalf("telemetry: %v", err)
	}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = traceRuntime.Shutdown(shutdownCtx)
	})
	client, err := NewHTTPClient(HTTPConfig{BaseURL: "http://127.0.0.1:1",
		Target: "youtrack", Telemetry: traceRuntime, Now: func() time.Time { return time.Unix(1764000000, 0).UTC() }})
	if err != nil {
		t.Fatal(err)
	}
	if _, failure := client.Do(context.Background(), HTTPRequest{
		Method: http.MethodGet, Path: "/api/issues", RouteTemplate: "comment",
	}, 1<<20, time.Second); failure == nil {
		t.Fatal("unreachable upstream succeeded")
	}
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	if err := traceRuntime.ForceFlush(flushCtx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want one upstream span", len(spans))
	}
	span := spans[0]
	// Without a marked operation the bounded route template is the op.
	if span.Name != "upstream youtrack.comment" {
		t.Fatalf("span name = %q, want upstream youtrack.comment", span.Name)
	}
	if got := spanAttribute(t, span, "aegis.outcome"); got != "error" {
		t.Fatalf("aegis.outcome = %q, want error", got)
	}
	if got := spanAttribute(t, span, "aegis.error.class"); got != string(ClassTransient) {
		t.Fatalf("aegis.error.class = %q, want transient", got)
	}
	for _, pair := range span.Attributes {
		if len(pair.Value.AsString()) > 64 {
			t.Fatalf("span attribute %s carries free text", pair.Key)
		}
	}
}

// TestOBS2UpstreamWithoutTelemetry proves calls succeed unchanged without a
// telemetry runtime (OBS-2).
func TestOBS2UpstreamWithoutTelemetry(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client, err := NewHTTPClient(HTTPConfig{BaseURL: server.URL, Now: func() time.Time { return time.Unix(1764000000, 0).UTC() }})
	if err != nil {
		t.Fatal(err)
	}
	if _, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/api/health"}, 1<<20, time.Second); failure != nil {
		t.Fatalf("call failed: %s/%s", failure.Class, failure.Code)
	}
}

func spanAttribute(t *testing.T, span tracetest.SpanStub, key string) string {
	t.Helper()
	for _, pair := range span.Attributes {
		if string(pair.Key) == key {
			return pair.Value.AsString()
		}
	}
	t.Fatalf("span %s has no attribute %s", span.Name, key)
	return ""
}

// spanAttributeEmitted renders any attribute value type.
func spanAttributeEmitted(t *testing.T, span tracetest.SpanStub, key string) string {
	t.Helper()
	for _, pair := range span.Attributes {
		if string(pair.Key) == key {
			return pair.Value.Emit()
		}
	}
	t.Fatalf("span %s has no attribute %s", span.Name, key)
	return ""
}
