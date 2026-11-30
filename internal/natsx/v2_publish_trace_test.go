package natsx

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/telemetry"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// TestOBS6BusPublishSpanExported proves the wiring fix of F-83: with the role's
// Telemetry installed on the connection, every publication starts one
// bus.publish PRODUCER span of the subject family (OBS-6) that continues the
// publication's carried context, and the message headers carry the span's own
// traceparent so the consumer continues the same trace (OBS-4, OBS-5).
func TestOBS6BusPublishSpanExported(t *testing.T) {
	c, _, _ := openV2Test(t, RoleHost, nil)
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
	c.SetTelemetry(traceRuntime)

	parent := validTestTrace(31)
	result := publishV2(t, c, bus.Publication{
		Subject: "aegis.cmd.youtrack.comment", MsgID: "trace:publish", Data: []byte("command"), Trace: parent,
	})
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	if err := traceRuntime.ForceFlush(flushCtx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want one bus.publish", len(spans))
	}
	span := spans[0]
	if span.Name != "bus.publish aegis.cmd.youtrack.comment" {
		t.Fatalf("span name = %q, want bus.publish aegis.cmd.youtrack.comment", span.Name)
	}
	if span.SpanKind != trace.SpanKindProducer {
		t.Fatalf("span kind = %v, want PRODUCER", span.SpanKind)
	}
	if got := spanAttribute(t, span, "messaging.system"); got != "nats" {
		t.Fatalf("messaging.system = %q", got)
	}
	if got := spanAttribute(t, span, "messaging.destination.name"); got != "aegis.cmd.youtrack.comment" {
		t.Fatalf("messaging.destination.name = %q", got)
	}
	if got := spanAttribute(t, span, "messaging.message.id"); got != "trace:publish" {
		t.Fatalf("messaging.message.id = %q", got)
	}
	if got := spanAttribute(t, span, "aegis.outcome"); got != "published" {
		t.Fatalf("aegis.outcome = %q, want published", got)
	}
	if span.SpanContext.TraceID().String() != parent.TraceID() {
		t.Fatalf("span trace %s does not continue the carried trace %s", span.SpanContext.TraceID(), parent.TraceID())
	}

	stream, err := c.js.Stream(context.Background(), "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	message, err := stream.GetMsg(context.Background(), result.Sequence)
	if err != nil {
		t.Fatal(err)
	}
	published := bus.TraceContext{Traceparent: message.Header.Get("traceparent"), Tracestate: message.Header.Get("tracestate")}
	if !bus.ValidTraceparent(published.Traceparent) {
		t.Fatalf("injected traceparent %q is not valid", published.Traceparent)
	}
	if published.TraceID() != span.SpanContext.TraceID().String() {
		t.Fatalf("message trace %s is not the publish span trace %s", published.TraceID(), span.SpanContext.TraceID())
	}
	parentSpanID := published.Traceparent[36:52]
	if parentSpanID != span.SpanContext.SpanID().String() {
		t.Fatalf("message parent %s is not the publish span %s", parentSpanID, span.SpanContext.SpanID())
	}
	if published.Tracestate != parent.Tracestate {
		t.Fatalf("tracestate = %q, want the carried %q", published.Tracestate, parent.Tracestate)
	}
}

// TestOBS4BusPublishSpanFamilyBounded proves an unbounded subject token is
// replaced by the placeholder in the span name (OBS-6).
func TestOBS4BusPublishSpanFamilyBounded(t *testing.T) {
	c, _, _ := openV2Test(t, RoleHost, nil)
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
	c.SetTelemetry(traceRuntime)
	publishV2(t, c, bus.Publication{Subject: "aegis.res.ticket", MsgID: "trace:bounded", Data: []byte("result")})
	publishV2(t, c, bus.Publication{Subject: "aegis.ticket.SRE-1258", MsgID: "trace:unbounded", Data: []byte("signal")})
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	if err := traceRuntime.ForceFlush(flushCtx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	names := map[string]bool{}
	for _, span := range exporter.GetSpans() {
		names[span.Name] = true
	}
	if !names["bus.publish aegis.res.ticket"] {
		t.Fatalf("bounded family missing: %v", names)
	}
	if !names["bus.publish aegis.ticket.<id>"] {
		t.Fatalf("variable token was not replaced by the placeholder: %v", names)
	}
}

// TestOBS2BusPublishWithoutTelemetry proves publication keeps its exact prior
// behaviour without a telemetry runtime: the carried trace goes to the headers
// unchanged and no span exists (OBS-2).
func TestOBS2BusPublishWithoutTelemetry(t *testing.T) {
	c, _, _ := openV2Test(t, RoleHost, nil)
	parent := validTestTrace(41)
	result := publishV2(t, c, bus.Publication{Subject: "aegis.link", MsgID: "trace:plain", Data: []byte("link"), Trace: parent})
	stream, err := c.js.Stream(context.Background(), "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	message, err := stream.GetMsg(context.Background(), result.Sequence)
	if err != nil {
		t.Fatal(err)
	}
	got := bus.TraceContext{Traceparent: message.Header.Get("traceparent"), Tracestate: message.Header.Get("tracestate")}
	if got.Traceparent != parent.Traceparent || got.Tracestate != parent.Tracestate {
		t.Fatalf("headers = %+v, want the carried trace unchanged", got)
	}
}

func spanAttribute(t *testing.T, span tracetest.SpanStub, key string) string {
	t.Helper()
	for _, pair := range span.Attributes {
		if string(pair.Key) == key {
			return pair.Value.Emit()
		}
	}
	t.Fatalf("span %s has no attribute %s", span.Name, key)
	return ""
}
