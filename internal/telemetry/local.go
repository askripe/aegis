package telemetry

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"sync/atomic"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// localProvider supplies non-recording spans with valid IDs when export is
// disabled. Unlike the default no-op provider, its contexts remain useful for
// W3C propagation and trace-aware logs.
type localProvider struct {
	trace.TracerProvider
	sampler sdktrace.Sampler
}

func (p *localProvider) Tracer(string, ...trace.TracerOption) trace.Tracer {
	return localTracer{Tracer: p.TracerProvider.Tracer("local"), sampler: p.sampler}
}

type localTracer struct {
	trace.Tracer
	sampler sdktrace.Sampler
}

func (t localTracer) Start(ctx context.Context, name string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	config := trace.NewSpanStartConfig(options...)
	parent := trace.SpanContextFromContext(ctx)
	var traceID trace.TraceID
	if parent.IsValid() {
		traceID = parent.TraceID()
	} else {
		traceID = newTraceID()
	}
	result := t.sampler.ShouldSample(sdktrace.SamplingParameters{
		ParentContext: ctx, TraceID: traceID, Name: name, Kind: config.SpanKind(),
		Attributes: config.Attributes(), Links: config.Links(),
	})
	flags := trace.TraceFlags(0)
	if result.Decision == sdktrace.RecordAndSample {
		flags = trace.FlagsSampled
	}
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: newSpanID(), TraceFlags: flags, TraceState: parent.TraceState(),
	})
	ctx = trace.ContextWithSpanContext(ctx, spanContext)
	return ctx, trace.SpanFromContext(ctx)
}

var fallbackIDCounter atomic.Uint64

func newTraceID() trace.TraceID {
	var id trace.TraceID
	for {
		if _, err := rand.Read(id[:]); err == nil && id.IsValid() {
			return id
		} else if err != nil {
			seed := make([]byte, 16)
			binary.BigEndian.PutUint64(seed, uint64(time.Now().UnixNano()))
			binary.BigEndian.PutUint64(seed[8:], fallbackIDCounter.Add(1))
			digest := sha256.Sum256(seed)
			copy(id[:], digest[:16])
			if id.IsValid() {
				return id
			}
		}
	}
}

func newSpanID() trace.SpanID {
	var id trace.SpanID
	for {
		if _, err := rand.Read(id[:]); err == nil && id.IsValid() {
			return id
		} else if err != nil {
			seed := make([]byte, 16)
			binary.BigEndian.PutUint64(seed, uint64(time.Now().UnixNano()))
			binary.BigEndian.PutUint64(seed[8:], fallbackIDCounter.Add(1))
			digest := sha256.Sum256(seed)
			copy(id[:], digest[:8])
			if id.IsValid() {
				return id
			}
		}
	}
}
