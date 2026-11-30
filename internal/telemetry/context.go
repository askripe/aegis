package telemetry

import (
	"context"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	TraceparentHeader = "traceparent"
	TracestateHeader  = "tracestate"
	HookAtHeader      = "Aegis-Hook-At"
	HookSourceHeader  = "Aegis-Hook-Source"
)

// Header is implemented by both http.Header and nats.Header.
type Header interface {
	Get(string) string
	Set(string, string)
}

type headerCarrier struct{ header Header }

func (c headerCarrier) Get(key string) string { return c.header.Get(key) }
func (c headerCarrier) Set(key, value string) { c.header.Set(key, value) }
func (c headerCarrier) Keys() []string        { return nil }

var w3c = propagation.TraceContext{}

// Inject writes traceparent and, when present, tracestate from the causing span.
// Payloads and message IDs are deliberately not inputs.
func (t *Telemetry) Inject(ctx context.Context, header Header) {
	w3c.Inject(ctx, headerCarrier{header: header})
}

// Extract restores valid W3C context. Missing or malformed input leaves ctx
// unchanged so the next span starts a new root and the message is not rejected.
func (t *Telemetry) Extract(ctx context.Context, header Header) context.Context {
	return w3c.Extract(withoutActiveSpan(ctx), headerCarrier{header: header})
}

func withoutActiveSpan(ctx context.Context) context.Context {
	// Incoming transport context replaces any ambient instrumentation parent.
	// If it is absent or malformed, the next span must be a genuinely new root.
	return trace.ContextWithSpanContext(ctx, trace.SpanContext{})
}

type hookAcceptedKey struct{}

// WithHookAccepted carries ingress acceptance time beside trace context.
func WithHookAccepted(ctx context.Context, accepted time.Time) context.Context {
	return context.WithValue(ctx, hookAcceptedKey{}, accepted.UTC().UnixMilli())
}

// HookAccepted returns the carried acceptance timestamp in milliseconds.
func HookAccepted(ctx context.Context) (int64, bool) {
	value, ok := ctx.Value(hookAcceptedKey{}).(int64)
	return value, ok && value >= 0
}

type hookSourceKey struct{}

// WithHookSource carries the source of the accepted hook beside its
// acceptance time (D-24). An empty source leaves ctx unchanged.
func WithHookSource(ctx context.Context, source string) context.Context {
	if source == "" {
		return ctx
	}
	return context.WithValue(ctx, hookSourceKey{}, source)
}

// HookSource returns the carried hook source.
func HookSource(ctx context.Context) (string, bool) {
	value, ok := ctx.Value(hookSourceKey{}).(string)
	return value, ok && value != ""
}

// Metadata is the durable representation copied through pending commands,
// outbox entries, one-shot timers and eventual effector outcomes.
type Metadata struct {
	Traceparent string `json:"traceparent"`
	Tracestate  string `json:"tracestate,omitempty"`
	HookAtMS    int64  `json:"hook_at_ms,omitempty"`
	HookSource  string `json:"hook_source,omitempty"`
}

type mapCarrier map[string]string

func (c mapCarrier) Get(key string) string { return c[key] }
func (c mapCarrier) Set(key, value string) { c[key] = value }
func (c mapCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}

// Capture stores the current W3C context and hook acceptance metadata.
func Capture(ctx context.Context) Metadata {
	carrier := mapCarrier{}
	w3c.Inject(ctx, carrier)
	metadata := Metadata{Traceparent: carrier[TraceparentHeader], Tracestate: carrier[TracestateHeader]}
	if accepted, ok := HookAccepted(ctx); ok {
		metadata.HookAtMS = accepted
	}
	if source, ok := HookSource(ctx); ok {
		metadata.HookSource = source
	}
	return metadata
}

// Headers returns a fresh header map suitable for immediate or deferred publish.
func (m Metadata) Headers() map[string]string {
	headers := make(map[string]string, 4)
	if m.Traceparent != "" {
		headers[TraceparentHeader] = m.Traceparent
	}
	if m.Tracestate != "" {
		headers[TracestateHeader] = m.Tracestate
	}
	if m.HookAtMS > 0 {
		headers[HookAtHeader] = strconv.FormatInt(m.HookAtMS, 10)
	}
	if m.HookSource != "" {
		headers[HookSourceHeader] = m.HookSource
	}
	return headers
}

// MetadataFromHeaders copies only trace, hook-time and hook-source headers. Invalid hook
// timestamps are ignored rather than rejecting the associated message.
func MetadataFromHeaders(header Header) Metadata {
	metadata := Metadata{Traceparent: header.Get(TraceparentHeader), Tracestate: header.Get(TracestateHeader)}
	if raw := header.Get(HookAtHeader); raw != "" {
		if value, err := strconv.ParseInt(raw, 10, 64); err == nil && value >= 0 {
			metadata.HookAtMS = value
		}
	}
	metadata.HookSource = header.Get(HookSourceHeader)
	return metadata
}

// Restore extracts stored context and acceptance time. It does not create a
// span; the consumer's StartSpan establishes the child or new root as required.
func Restore(ctx context.Context, metadata Metadata) context.Context {
	ctx = w3c.Extract(withoutActiveSpan(ctx), mapCarrier(metadata.Headers()))
	if metadata.HookAtMS > 0 {
		ctx = WithHookAccepted(ctx, time.UnixMilli(metadata.HookAtMS))
	}
	ctx = WithHookSource(ctx, metadata.HookSource)
	return ctx
}
