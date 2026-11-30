package limiter

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/telemetry"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// TestOBS6LimiterAcquireSpanExported proves token acquisition runs inside one
// limiter.acquire INTERNAL span of the target (F-81) carrying the closed OBS-6
// attribute set, with the refusal reason as the outcome of a denied request.
func TestOBS6LimiterAcquireSpanExported(t *testing.T) {
	rate := newMemoryStore(nil)
	clock := newFakeClock()
	l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
	exporter := tracetest.NewInMemoryExporter()
	traceRuntime, err := telemetry.NewWithExporter(context.Background(), telemetry.Options{
		Config: telemetry.Config{Exporter: "otlp", SampleRatio: 1}, Kind: "effector",
		InstanceID: "aegis-effector-trace-1", QueueSize: 64, ExportTimeout: time.Second,
	}, exporter)
	if err != nil {
		t.Fatalf("telemetry: %v", err)
	}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = traceRuntime.Shutdown(shutdownCtx)
	})
	l.SetTelemetry(traceRuntime)

	granted, err := l.Acquire(context.Background(), testAcquireRequest(clock, "cmd-trace-1", KeyRequest{Key: "youtrack.write"}))
	if err != nil {
		t.Fatal(err)
	}
	if granted.Grant == nil {
		t.Fatal("first acquisition was refused")
	}
	// Drain the bucket so the next acquisition is refused with local_limit.
	for i := 0; i < 3; i++ {
		if result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "cmd-trace-2", KeyRequest{Key: "youtrack.write", N: 2})); err != nil {
			t.Fatal(err)
		} else if result.Refusal != nil {
			break
		}
	}
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	if err := traceRuntime.ForceFlush(flushCtx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	spans := exporter.GetSpans()
	if len(spans) < 2 {
		t.Fatalf("exported spans = %d, want at least granted and refused acquisitions", len(spans))
	}
	for _, span := range spans {
		if span.Name != "limiter.acquire grafana" {
			t.Fatalf("span name = %q, want limiter.acquire grafana", span.Name)
		}
		if span.SpanKind != trace.SpanKindInternal {
			t.Fatalf("span kind = %v, want INTERNAL", span.SpanKind)
		}
		if got := spanAttribute(t, span, "aegis.target"); got != "grafana" {
			t.Fatalf("aegis.target = %q, want grafana", got)
		}
	}
	outcomes := map[string]bool{}
	for _, span := range spans {
		outcomes[spanAttribute(t, span, "aegis.outcome")] = true
	}
	if !outcomes["granted"] {
		t.Fatalf("no granted outcome in %v", outcomes)
	}
	if !outcomes[ReasonLocalLimit] && !outcomes[ReasonContention] {
		t.Fatalf("no refusal outcome in %v", outcomes)
	}
	cmdIDs := map[string]bool{}
	for _, span := range spans {
		cmdIDs[spanAttribute(t, span, "aegis.cmd_id")] = true
	}
	if !cmdIDs["cmd-trace-1"] || !cmdIDs["cmd-trace-2"] {
		t.Fatalf("cmd ids = %v", cmdIDs)
	}
}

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

// TestOBS2LimiterWithoutTelemetry proves acquisition still settles unchanged
// without a telemetry runtime (OBS-2).
func TestOBS2LimiterWithoutTelemetry(t *testing.T) {
	rate := newMemoryStore(nil)
	clock := newFakeClock()
	l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
	result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "cmd-plain", KeyRequest{Key: "youtrack.write"}))
	if err != nil {
		t.Fatal(err)
	}
	if result.Grant == nil {
		t.Fatal("acquisition was refused")
	}
}
