package effectrt

import (
	"context"
	"strings"

	"github.com/askripe/aegis/internal/telemetry"
)

// headerMap adapts a plain string map to the telemetry Header interface.
type headerMap map[string]string

func (h headerMap) Get(key string) string { return h[key] }
func (h headerMap) Set(key, value string) { h[key] = value }

// beginTransitionSpan starts the proc.transition CONSUMER span of one delivery
// (OBS-6), parented on the delivery's restored W3C context. A missing or
// malformed traceparent starts a new root trace; a nil Telemetry keeps the
// caller's context unchanged. The returned span context becomes the handling
// context, so log records and publications of the transition carry its trace.
// The returned finish function records the transition outcome and marks a
// failed transition ERROR (telemetry.Finish).
func (e *Engine) beginTransitionSpan(ctx context.Context, event Event) (context.Context, func(outcome string, failed bool)) {
	if e.telemetry == nil {
		return ctx, func(string, bool) {}
	}
	if len(event.Headers) != 0 {
		ctx = telemetry.Restore(ctx, telemetry.MetadataFromHeaders(headerMap(event.Headers)))
	}
	spec := telemetry.Transition(e.def.Name, transitionEntry(event.Kind))
	spec.Destination = event.Subject
	spec.MessageID = event.ID
	spec.PID = event.PID
	spanContext, span := e.telemetry.StartSpan(ctx, spec)
	return spanContext, func(outcome string, failed bool) {
		telemetry.Finish(span, outcome, "", "", failed)
	}
}

// traceHeaders completes an absent W3C context of one publication from the
// active handling span (OBS-2): a transition caused by no hook, for example a
// self-rooted timer (OBS-3), still publishes traced messages. Headers that
// already carry a traceparent are returned unchanged.
func (e *Engine) traceHeaders(ctx context.Context, headers map[string]string) map[string]string {
	out := cloneHeaders(headers)
	if e.telemetry == nil {
		return out
	}
	for name := range out {
		if strings.EqualFold(name, telemetry.TraceparentHeader) {
			return out
		}
	}
	captured := telemetry.Capture(ctx).Headers()
	if captured[telemetry.TraceparentHeader] == "" {
		return out
	}
	if out == nil {
		out = map[string]string{}
	}
	for name, value := range captured {
		if _, exists := out[name]; !exists {
			out[name] = value
		}
	}
	return out
}
