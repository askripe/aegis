package effector

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/telemetry"
)

// restoredDeliveryContext mirrors the production effector consume loop
// (cmd/aegis v2_effector.go consumeLoop): the delivery's W3C trace is restored
// as an OpenTelemetry context and attached as the bus handling trace before
// Processor.Handle settles the delivery.
func restoredDeliveryContext(ctx context.Context, trace bus.TraceContext) context.Context {
	ctx = telemetry.Restore(ctx, telemetry.Metadata{Traceparent: trace.Traceparent, Tracestate: trace.Tracestate})
	return bus.ContextWithTrace(ctx, bus.NewTraceContext(trace))
}

// TestOBS4RedeliveredDeliveryKeepsTrace proves the OBS-4 redelivery rule on the
// production effector path: a delivery that fails and is negatively
// acknowledged is redelivered with the same NATS trace headers, and every
// effector.execute span of the command stays inside that one trace.
func TestOBS4RedeliveredDeliveryKeepsTrace(t *testing.T) {
	var attempts atomic.Int32
	h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
		attempts.Add(1)
		if request.Attempt == 1 {
			return AttemptResult{Failure: Failure(ClassTransient, CodeHTTP5xx)}
		}
		return AttemptResult{Output: map[string]any{"outcome": "ok"}}
	}})
	traceRuntime, exporter := newEffectorTelemetry(t)
	h.proc.SetTelemetry(traceRuntime)
	// The delivered message keeps these headers across the NAK redelivery.
	delivered := bus.TraceContext{Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", Tracestate: "vendor=state"}
	first := h.delivery(t, 1)
	if err := h.proc.Handle(restoredDeliveryContext(context.Background(), delivered), first); err != nil {
		t.Fatal(err)
	}
	if _, _, naks, _ := first.state(); len(naks) != 1 {
		t.Fatalf("first delivery was not redeliverable: %v", naks)
	}
	second := h.delivery(t, 2)
	if err := h.proc.Handle(restoredDeliveryContext(context.Background(), delivered), second); err != nil {
		t.Fatal(err)
	}
	requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
	if attempts.Load() != 2 {
		t.Fatalf("attempts=%d, want one failed and one successful", attempts.Load())
	}
	spans := flushedSpans(t, traceRuntime, exporter)
	if len(spans) != 2 {
		t.Fatalf("exported spans = %d, want one per delivery", len(spans))
	}
	const wantTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	for _, span := range spans {
		if got := span.SpanContext.TraceID().String(); got != wantTraceID {
			t.Fatalf("span %s trace = %s, want the delivered trace %s", span.Name, got, wantTraceID)
		}
	}
	if spans[0].SpanContext.SpanID() == spans[1].SpanContext.SpanID() {
		t.Fatal("redelivery reused the first attempt's span id")
	}
	if got := spanAttribute(t, spans[0], "aegis.outcome"); got != "retry" {
		t.Fatalf("first attempt outcome = %q, want retry", got)
	}
	if got := spanAttribute(t, spans[1], "aegis.outcome"); got != "ok" {
		t.Fatalf("redelivered attempt outcome = %q, want ok", got)
	}
}
