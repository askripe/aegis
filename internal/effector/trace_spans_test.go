package effector

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// newEffectorTelemetry builds the effector role's telemetry over an in-memory
// exporter (OBS-1, OBS-6).
func newEffectorTelemetry(t *testing.T) (*telemetry.Telemetry, *tracetest.InMemoryExporter) {
	t.Helper()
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
	return traceRuntime, exporter
}

func flushedSpans(t *testing.T, runtime *telemetry.Telemetry, exporter *tracetest.InMemoryExporter) []tracetest.SpanStub {
	t.Helper()
	flushCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := runtime.ForceFlush(flushCtx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	return exporter.GetSpans()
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

// TestOBS6EffectorExecuteSpanExported proves the effector processor starts one
// effector.execute CONSUMER span per delivery (F-80): the successful read
// exports the span with the closed OBS-6 attribute set and outcome ok, and a
// transient failure records outcome retry without an error status.
func TestOBS6EffectorExecuteSpanExported(t *testing.T) {
	t.Run("success records outcome ok", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Output: map[string]any{"outcome": "ok"}}
		}})
		traceRuntime, exporter := newEffectorTelemetry(t)
		h.proc.SetTelemetry(traceRuntime)
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		spans := flushedSpans(t, traceRuntime, exporter)
		if len(spans) != 1 {
			t.Fatalf("exported spans = %d, want one effector.execute", len(spans))
		}
		span := spans[0]
		if span.Name != "effector.execute youtrack.comment" {
			t.Fatalf("span name = %q", span.Name)
		}
		if span.SpanKind != trace.SpanKindConsumer {
			t.Fatalf("span kind = %v, want CONSUMER", span.SpanKind)
		}
		if got := spanAttribute(t, span, "aegis.target"); got != "youtrack" {
			t.Fatalf("aegis.target = %q", got)
		}
		if got := spanAttribute(t, span, "aegis.op"); got != "comment" {
			t.Fatalf("aegis.op = %q", got)
		}
		if got := spanAttribute(t, span, "aegis.cmd_id"); got != h.cmd.CmdID {
			t.Fatalf("aegis.cmd_id = %q, want %q", got, h.cmd.CmdID)
		}
		if got := spanAttribute(t, span, "aegis.outcome"); got != "ok" {
			t.Fatalf("aegis.outcome = %q, want ok", got)
		}
		if span.Status.Code == codes.Error {
			t.Fatal("successful execution marked ERROR")
		}
	})

	t.Run("transient failure records outcome retry", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassTransient, CodeHTTP5xx)}
		}})
		traceRuntime, exporter := newEffectorTelemetry(t)
		h.proc.SetTelemetry(traceRuntime)
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		spans := flushedSpans(t, traceRuntime, exporter)
		if len(spans) != 1 {
			t.Fatalf("exported spans = %d, want one effector.execute", len(spans))
		}
		span := spans[0]
		if got := spanAttribute(t, span, "aegis.outcome"); got != "retry" {
			t.Fatalf("aegis.outcome = %q, want retry", got)
		}
		if span.Status.Code == codes.Error {
			t.Fatal("retry outcome must not mark the span ERROR")
		}
	})

	t.Run("final failure records outcome failed with error status", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassPermanent, CodeOperationFailed)}
		}})
		traceRuntime, exporter := newEffectorTelemetry(t)
		h.proc.SetTelemetry(traceRuntime)
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassPermanent, CodeOperationFailed)
		spans := flushedSpans(t, traceRuntime, exporter)
		if len(spans) != 1 {
			t.Fatalf("exported spans = %d, want one effector.execute", len(spans))
		}
		span := spans[0]
		if got := spanAttribute(t, span, "aegis.outcome"); got != "failed" {
			t.Fatalf("aegis.outcome = %q, want failed", got)
		}
		if got := spanAttribute(t, span, "aegis.error.class"); got != string(ClassPermanent) {
			t.Fatalf("aegis.error.class = %q", got)
		}
		if got := spanAttribute(t, span, "aegis.error.code"); got != CodeOperationFailed {
			t.Fatalf("aegis.error.code = %q", got)
		}
		if span.Status.Code != codes.Error {
			t.Fatal("final effector failure must mark the span ERROR")
		}
	})
}

// TestOBS6EffectorReconcileSpanExported proves the marker search of a sent
// write runs inside one effector.reconcile INTERNAL span (F-80) that continues
// the delivery trace and records the found outcome.
func TestOBS6EffectorReconcileSpanExported(t *testing.T) {
	h := newHarness(t, WriteNonIdempotent, OperationFuncs{
		ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassTimeout, CodeTimeout)}
		},
		ReconcileFunc: func(context.Context, Request) ReconcileResult {
			return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
		},
	})
	traceRuntime, exporter := newEffectorTelemetry(t)
	h.proc.SetTelemetry(traceRuntime)
	putSentForTest(t, h, 1, testNow.Add(-2*time.Minute))
	if err := h.proc.Handle(context.Background(), h.delivery(t, 2)); err != nil {
		t.Fatal(err)
	}
	requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
	spans := flushedSpans(t, traceRuntime, exporter)
	if len(spans) != 2 {
		t.Fatalf("exported spans = %d, want effector.execute and effector.reconcile", len(spans))
	}
	var execute, reconcile tracetest.SpanStub
	for _, span := range spans {
		switch span.Name {
		case "effector.execute youtrack.comment":
			execute = span
		case "effector.reconcile youtrack.comment":
			reconcile = span
		default:
			t.Fatalf("unexpected span %q", span.Name)
		}
	}
	if execute.Name == "" || reconcile.Name == "" {
		t.Fatalf("missing spans: %+v", spans)
	}
	if reconcile.SpanKind != trace.SpanKindInternal {
		t.Fatalf("reconcile kind = %v, want INTERNAL", reconcile.SpanKind)
	}
	if got := spanAttribute(t, reconcile, "aegis.cmd_id"); got != h.cmd.CmdID {
		t.Fatalf("reconcile aegis.cmd_id = %q", got)
	}
	if got := spanAttribute(t, reconcile, "aegis.outcome"); got != "found" {
		t.Fatalf("reconcile aegis.outcome = %q, want found", got)
	}
	if reconcile.SpanContext.TraceID() != execute.SpanContext.TraceID() {
		t.Fatal("reconcile does not share the delivery trace")
	}
	if _, has := attributeValue(reconcile, "aegis.pid"); has {
		t.Fatal("reconcile carries an attribute outside the OBS-6 set")
	}
}

func attributeValue(span tracetest.SpanStub, key string) (attribute.Value, bool) {
	for _, pair := range span.Attributes {
		if string(pair.Key) == key {
			return pair.Value, true
		}
	}
	return attribute.Value{}, false
}

// TestOBS2EffectorWithoutTelemetry proves deliveries settle unchanged without
// a telemetry runtime (OBS-2).
func TestOBS2EffectorWithoutTelemetry(t *testing.T) {
	h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
		return AttemptResult{Output: map[string]any{"outcome": "ok"}}
	}})
	if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
		t.Fatal(err)
	}
	requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
}
