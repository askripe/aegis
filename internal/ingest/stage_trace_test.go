package ingest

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

// spanAttribute returns one string attribute of an exported span stub.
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

// newStageTelemetry builds the host role's telemetry over an in-memory
// exporter (OBS-1, OBS-6).
func newStageTelemetry(t *testing.T) (*telemetry.Telemetry, *tracetest.InMemoryExporter) {
	t.Helper()
	exporter := tracetest.NewInMemoryExporter()
	traceRuntime, err := telemetry.NewWithExporter(context.Background(), telemetry.Options{
		Config: telemetry.Config{Exporter: "otlp", SampleRatio: 1}, Kind: "host",
		InstanceID: "aegis-host-trace-1", QueueSize: 64, ExportTimeout: time.Second,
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

func stageTraceID(t *testing.T, traceparent string) string {
	t.Helper()
	parts := strings.Split(traceparent, "-")
	if len(parts) != 4 || len(parts[1]) != 32 {
		t.Fatalf("traceparent %q is not W3C shaped", traceparent)
	}
	return parts[1]
}

// TestOBS6StageIngestSpanExported proves the composition fix of F-78: with the
// host role's Telemetry passed into ingest.Options, one handled hook exports
// exactly one stage.ingest CONSUMER span (OBS-6) that continues the stored
// hook's trace (OBS-3), and the fan-out alerts carry that trace (OBS-4).
func TestOBS6StageIngestSpanExported(t *testing.T) {
	records, publisher := newMemoryStore(), newStageBus()
	traceRuntime, exporter := newStageTelemetry(t)
	stage, err := New(records, publisher, Options{Concurrency: 2, NakDelay: time.Millisecond, Telemetry: traceRuntime}, nil)
	if err != nil {
		t.Fatal(err)
	}
	hookTrace := bus.NewTraceContext(bus.TraceContext{})
	message := makeHook(t, 41, "am:trace", testReceived, []byte(`{"alerts":[{},{}]}`))
	message.trace = hookTrace
	if err := stage.Handle(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	if err := traceRuntime.ForceFlush(flushCtx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want exactly one stage.ingest", len(spans))
	}
	span := spans[0]
	if span.Name != "stage.ingest" {
		t.Fatalf("span name = %q, want stage.ingest", span.Name)
	}
	if span.SpanKind != trace.SpanKindConsumer {
		t.Fatalf("span kind = %v, want CONSUMER", span.SpanKind)
	}
	if got := stageTraceID(t, hookTrace.Traceparent); span.SpanContext.TraceID().String() != got {
		t.Fatalf("span trace %s does not continue the hook trace %s", span.SpanContext.TraceID(), got)
	}
	if got := spanAttribute(t, span, "messaging.system"); got != "nats" {
		t.Fatalf("messaging.system = %q, want nats", got)
	}
	if got := spanAttribute(t, span, "messaging.destination.name"); got != "aegis.in.alertmanager.notification" {
		t.Fatalf("messaging.destination.name = %q, want the hook subject", got)
	}
	for index, alert := range publisher.alerts() {
		if stageTraceID(t, alert.Trace.Traceparent) != span.SpanContext.TraceID().String() {
			t.Fatalf("alert %d does not carry the stage trace", index)
		}
	}
}

// TestOBS2StageIngestWithoutTelemetry proves the no-op path: without a
// telemetry runtime the stage still processes the hook and propagates the
// stored trace unchanged (OBS-2).
func TestOBS2StageIngestWithoutTelemetry(t *testing.T) {
	records, publisher := newMemoryStore(), newStageBus()
	stage, err := newTestStage(records, publisher)
	if err != nil {
		t.Fatal(err)
	}
	hookTrace := bus.NewTraceContext(bus.TraceContext{})
	message := makeHook(t, 42, "am:notrace", testReceived, []byte(`{"alerts":[{}]}`))
	message.trace = hookTrace
	if err := stage.Handle(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	alerts := publisher.alerts()
	if len(alerts) != 1 {
		t.Fatalf("alerts = %d, want 1", len(alerts))
	}
	if stageTraceID(t, alerts[0].Trace.Traceparent) != stageTraceID(t, hookTrace.Traceparent) {
		t.Fatalf("trace id changed without telemetry: %q", alerts[0].Trace.Traceparent)
	}
}
