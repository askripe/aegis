package ingress

import (
	"context"
	"net/http"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/telemetry"
)

// startHookTrace starts the configured SERVER span. Without a telemetry
// runtime it retains the bus's valid non-exported propagation fallback.
func (s *Server) startHookTrace(ctx context.Context, request *http.Request, receivedAt time.Time) (context.Context, bus.TraceContext, func()) {
	parent := bus.TraceContext{Traceparent: request.Header.Get("traceparent"), Tracestate: request.Header.Get("tracestate")}
	if s.opts.Telemetry == nil {
		return ctx, bus.NewTraceContext(parent), func() {}
	}
	extracted := s.opts.Telemetry.Extract(ctx, request.Header)
	extracted = telemetry.WithHookAccepted(extracted, receivedAt)
	spanContext, span := s.opts.Telemetry.StartSpan(extracted, telemetry.IngressReceive())
	metadata := telemetry.Capture(spanContext)
	trace := bus.TraceContext{Traceparent: metadata.Traceparent, Tracestate: metadata.Tracestate}
	if !bus.ValidTraceparent(trace.Traceparent) {
		trace = bus.NewTraceContext(parent)
	}
	return spanContext, trace, func() { span.End() }
}
