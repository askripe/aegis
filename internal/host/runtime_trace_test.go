package host

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/telemetry"
	"go.opentelemetry.io/otel/trace"
)

// TestOBS7HostHandlingContextCarriesTrace proves the F-84 fix: the host's
// handling context restores the delivery's W3C trace into an OpenTelemetry
// span context beside the bus trace value, so every host log record of the
// handling carries trace_id and span_id (OBS-7) also without a telemetry
// runtime (OBS-2), while the bus trace value stays unchanged.
func TestOBS7HostHandlingContextCarriesTrace(t *testing.T) {
	delivery := bus.NewTraceContext(bus.TraceContext{})
	ctx := hostHandlingContext(context.Background(), delivery)

	restored := trace.SpanContextFromContext(ctx)
	if !restored.IsValid() {
		t.Fatal("handling context carries no OpenTelemetry span context")
	}
	if restored.TraceID().String() != delivery.TraceID() {
		t.Fatalf("restored trace %s is not the delivery trace %s", restored.TraceID(), delivery.TraceID())
	}
	parentSpanID := delivery.Traceparent[36:52]
	if restored.SpanID().String() != parentSpanID {
		t.Fatalf("restored span %s is not the delivery parent %s", restored.SpanID(), parentSpanID)
	}
	carried := bus.TraceFromContext(ctx)
	if carried.Traceparent != delivery.Traceparent {
		t.Fatalf("bus trace = %q, want %q", carried.Traceparent, delivery.Traceparent)
	}

	var logs bytes.Buffer
	logger := slog.New(telemetry.NewContextHandler(slog.NewJSONHandler(&logs, nil)))
	logger.InfoContext(ctx, "host handling")
	var record map[string]any
	if err := json.Unmarshal([]byte(strings.SplitN(logs.String(), "\n", 2)[0]), &record); err != nil {
		t.Fatal(err)
	}
	if record["trace_id"] != delivery.TraceID() {
		t.Fatalf("log trace_id = %v, want %s", record["trace_id"], delivery.TraceID())
	}
	if record["span_id"] != parentSpanID {
		t.Fatalf("log span_id = %v, want %s", record["span_id"], parentSpanID)
	}
}

// TestOBS7HostHandlingContextWithoutTrace proves a delivery without a valid
// traceparent leaves no stale identifiers on host log records (OBS-7).
func TestOBS7HostHandlingContextWithoutTrace(t *testing.T) {
	ctx := hostHandlingContext(context.Background(), bus.TraceContext{})
	if trace.SpanContextFromContext(ctx).IsValid() {
		t.Fatal("empty delivery trace produced a span context")
	}
	var logs bytes.Buffer
	logger := slog.New(telemetry.NewContextHandler(slog.NewJSONHandler(&logs, nil)))
	logger.InfoContext(ctx, "host handling")
	if strings.Contains(logs.String(), "trace_id") {
		t.Fatalf("record outside a trace carries identifiers: %s", logs.String())
	}
}
