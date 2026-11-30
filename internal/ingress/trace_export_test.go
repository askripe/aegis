package ingress

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/telemetry"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// newTraceTelemetry builds the ingress role's telemetry over an in-memory
// exporter (OBS-1, OBS-6).
func newTraceTelemetry(t *testing.T, kind string) (*telemetry.Telemetry, *tracetest.InMemoryExporter) {
	t.Helper()
	exporter := tracetest.NewInMemoryExporter()
	traceRuntime, err := telemetry.NewWithExporter(context.Background(), telemetry.Options{
		Config: telemetry.Config{Exporter: "otlp", SampleRatio: 1}, Kind: kind,
		InstanceID: "aegis-" + kind + "-trace-1", QueueSize: 64, ExportTimeout: time.Second,
	}, exporter)
	if err != nil {
		t.Fatalf("telemetry: %v", err)
	}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = traceRuntime.Shutdown(shutdownCtx)
	})
	return traceRuntime, exporter
}

// traceparentOf extracts the W3C trace id of one traceparent value.
func traceIDOf(t *testing.T, traceparent string) string {
	t.Helper()
	parts := strings.Split(traceparent, "-")
	if len(parts) != 4 || len(parts[1]) != 32 {
		t.Fatalf("traceparent %q is not W3C shaped", traceparent)
	}
	return parts[1]
}

// TestOBS6IngressReceiveSpanExported proves the composition fix of F-77: with
// the role's Telemetry passed into ingress.Options, an accepted hook exports
// exactly one ingress.receive SERVER span (OBS-6) and continues the caller's
// trace, and the published hook carries that trace id (OBS-3, OBS-4).
func TestOBS6IngressReceiveSpanExported(t *testing.T) {
	b := newFakeBus()
	opts := testOptions(noneSources())
	traceRuntime, exporter := newTraceTelemetry(t, "ingress")
	opts.Telemetry = traceRuntime
	s, err := New(b, opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	caller := bus.NewTraceContext(bus.TraceContext{})
	w := performRequest(s, "POST", AlertmanagerPath, []byte(`{"receiver":"team","alerts":[{"status":"firing"}]}`),
		map[string]string{"traceparent": caller.Traceparent})
	if w.Code != 200 {
		t.Fatalf("status = %d: %s", w.Code, w.Body.String())
	}
	stored, _ := b.snapshot()
	if len(stored) != 1 {
		t.Fatalf("publications = %d, want 1", len(stored))
	}
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	if err := traceRuntime.ForceFlush(flushCtx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want exactly one ingress.receive", len(spans))
	}
	span := spans[0]
	if span.Name != "ingress.receive" {
		t.Fatalf("span name = %q, want ingress.receive", span.Name)
	}
	if span.SpanKind != trace.SpanKindServer {
		t.Fatalf("span kind = %v, want SERVER", span.SpanKind)
	}
	if got := traceIDOf(t, caller.Traceparent); span.SpanContext.TraceID().String() != got {
		t.Fatalf("span trace %s does not continue the caller trace %s", span.SpanContext.TraceID(), got)
	}
	if published := traceIDOf(t, stored[0].Trace.Traceparent); published != span.SpanContext.TraceID().String() {
		t.Fatalf("hook trace %s is not the ingress span trace %s", published, span.SpanContext.TraceID())
	}
}

// TestOBS6IngressReceiveSpanRootWithoutCaller proves a hook without a valid
// traceparent starts a new root trace instead of being rejected (OBS-4).
func TestOBS6IngressReceiveSpanRootWithoutCaller(t *testing.T) {
	b := newFakeBus()
	opts := testOptions(noneSources())
	traceRuntime, exporter := newTraceTelemetry(t, "ingress")
	opts.Telemetry = traceRuntime
	s, err := New(b, opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if w := performRequest(s, "POST", AlertmanagerPath, []byte(`{"receiver":"team","alerts":[{"status":"firing"}]}`), nil); w.Code != 200 {
		t.Fatalf("status = %d: %s", w.Code, w.Body.String())
	}
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	if err := traceRuntime.ForceFlush(flushCtx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want 1", len(spans))
	}
	if !spans[0].SpanContext.TraceID().IsValid() {
		t.Fatal("root span has no valid trace id")
	}
	if spans[0].Parent.SpanID().IsValid() {
		t.Fatalf("span has parent %s without a caller traceparent", spans[0].Parent.SpanID())
	}
	stored, _ := b.snapshot()
	if traceIDOf(t, stored[0].Trace.Traceparent) != spans[0].SpanContext.TraceID().String() {
		t.Fatal("hook does not carry the new root trace")
	}
}
