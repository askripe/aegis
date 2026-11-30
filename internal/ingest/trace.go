package ingest

import (
	"context"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/telemetry"
)

// startStageTrace makes stage.ingest a CONSUMER child of the stored hook. A
// missing or malformed context starts a new root without rejecting the hook.
func (s *Stage) startStageTrace(ctx context.Context, message bus.Message) (context.Context, bus.TraceContext, func()) {
	parent := bus.TraceFromMessage(message)
	if s.opts.Telemetry == nil {
		return ctx, bus.NewTraceContext(parent), func() {}
	}
	restored := telemetry.Restore(ctx, telemetry.Metadata{Traceparent: parent.Traceparent, Tracestate: parent.Tracestate})
	spec := telemetry.StageIngest()
	spec.Destination = message.Subject()
	spanContext, span := s.opts.Telemetry.StartSpan(restored, spec)
	metadata := telemetry.Capture(spanContext)
	trace := bus.TraceContext{Traceparent: metadata.Traceparent, Tracestate: metadata.Tracestate}
	if !bus.ValidTraceparent(trace.Traceparent) {
		trace = bus.NewTraceContext(parent)
	}
	return spanContext, trace, func() { span.End() }
}
