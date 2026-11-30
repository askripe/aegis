package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/telemetry"
)

// tracedBusMessage is a bus.Message carrying the W3C headers of a delivery.
type tracedBusMessage struct {
	bus.Message
	trace bus.TraceContext
}

func (m tracedBusMessage) TraceContext() bus.TraceContext { return m.trace }

// TestOBS7EffectorDeliveryContextCarriesTrace proves the F-85 fix: the
// effector's delivery context restores the delivery's W3C trace into an
// OpenTelemetry span context, so an effector log line written while handling
// the delivery carries trace_id and span_id (OBS-7), also with exporter none.
func TestOBS7EffectorDeliveryContextCarriesTrace(t *testing.T) {
	delivery := bus.NewTraceContext(bus.TraceContext{})
	ctx := restoredTraceContext(context.Background(), delivery)

	carried := bus.TraceFromContext(ctx)
	if carried.TraceID() != delivery.TraceID() {
		t.Fatalf("bus trace = %q, want the delivery trace %s", carried.Traceparent, delivery.TraceID())
	}
	var logs bytes.Buffer
	logger := slog.New(telemetry.NewContextHandler(slog.NewJSONHandler(&logs, nil)))
	logger.WarnContext(ctx, "effector settlement failed", "error", "delivery retry after 1s")
	var record map[string]any
	if err := json.Unmarshal([]byte(strings.SplitN(logs.String(), "\n", 2)[0]), &record); err != nil {
		t.Fatal(err)
	}
	if record["trace_id"] != delivery.TraceID() {
		t.Fatalf("log trace_id = %v, want %s", record["trace_id"], delivery.TraceID())
	}
	if record["span_id"] != delivery.Traceparent[36:52] {
		t.Fatalf("log span_id = %v, want the delivery parent", record["span_id"])
	}
}

// TestOBS7DryrunDeliveryContextCarriesTrace proves the F-86 fix: the dry-run
// effector's handling context restores the message's trace the same way, so a
// dry-run log line carries trace_id and span_id (OBS-7).
func TestOBS7DryrunDeliveryContextCarriesTrace(t *testing.T) {
	message := tracedBusMessage{trace: bus.NewTraceContext(bus.TraceContext{})}
	ctx := restoredDeliveryContext(context.Background(), message)

	var logs bytes.Buffer
	logger := slog.New(telemetry.NewContextHandler(slog.NewJSONHandler(&logs, nil)))
	logger.InfoContext(ctx, "dry-run effect done")
	var record map[string]any
	if err := json.Unmarshal([]byte(strings.SplitN(logs.String(), "\n", 2)[0]), &record); err != nil {
		t.Fatal(err)
	}
	if record["trace_id"] != message.trace.TraceID() {
		t.Fatalf("log trace_id = %v, want %s", record["trace_id"], message.trace.TraceID())
	}
	if record["span_id"] != message.trace.Traceparent[36:52] {
		t.Fatalf("log span_id = %v, want the delivery parent", record["span_id"])
	}
}

// TestOBS7DeliveryContextWithoutTrace proves a delivery without a valid
// traceparent starts clean: no stale identifiers on its log records (OBS-7)
// and the bus trace value stays valid for publication.
func TestOBS7DeliveryContextWithoutTrace(t *testing.T) {
	ctx := restoredDeliveryContext(context.Background(), tracedBusMessage{})
	if !bus.ValidTraceparent(bus.TraceFromContext(ctx).Traceparent) {
		t.Fatal("bus trace value was not regenerated")
	}
	var logs bytes.Buffer
	logger := slog.New(telemetry.NewContextHandler(slog.NewJSONHandler(&logs, nil)))
	logger.InfoContext(ctx, "untraced handling")
	if strings.Contains(logs.String(), "trace_id") {
		t.Fatalf("record outside a trace carries identifiers: %s", logs.String())
	}
}
