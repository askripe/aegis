package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/telemetry"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// wfParseLog decodes every line of a captured JSON logger into one object;
// a line that is not a single JSON object fails the test.
func wfParseLog(t *testing.T, output string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line %q is not one JSON object: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

// wfRecordsWithMsg keeps the captured records of one message.
func wfRecordsWithMsg(records []map[string]any, msg string) []map[string]any {
	var found []map[string]any
	for _, record := range records {
		if record["msg"] == msg {
			found = append(found, record)
		}
	}
	return found
}

// wfNewTracedServer builds a server whose telemetry exports over an in-memory
// exporter and whose logger is wrapped by the trace-aware handler, the way
// runV2Roles wraps it for the ingress role. It returns the server, the
// telemetry runtime and the exporter.
func wfNewTracedServer(t *testing.T, b *fakeBus, output *bytes.Buffer, sources map[string]config.SourceConfig) (*Server, *telemetry.Telemetry, *tracetest.InMemoryExporter) {
	t.Helper()
	traceRuntime, exporter := newTraceTelemetry(t, "ingress")
	opts := testOptions(sources)
	opts.Telemetry = traceRuntime
	s, err := New(b, opts, slog.New(telemetry.NewContextHandler(slog.NewJSONHandler(output, nil))))
	if err != nil {
		t.Fatal(err)
	}
	return s, traceRuntime, exporter
}

// wfFlushIngressSpan flushes the exporter, requires exactly the one
// ingress.receive span of the request, requires it to continue the caller's
// trace (OBS-6) and returns its span id.
func wfFlushIngressSpan(t *testing.T, runtime *telemetry.Telemetry, exporter *tracetest.InMemoryExporter, callerTraceparent string) string {
	t.Helper()
	flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := runtime.ForceFlush(flushCtx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want exactly one ingress.receive", len(spans))
	}
	span := spans[0]
	if span.Name != "ingress.receive" {
		t.Fatalf("span name = %q, want ingress.receive", span.Name)
	}
	if want := traceIDOf(t, callerTraceparent); span.SpanContext.TraceID().String() != want {
		t.Fatalf("span trace %s does not continue the caller trace %s", span.SpanContext.TraceID(), want)
	}
	return span.SpanContext.SpanID().String()
}

// wfRequireTraceID fails the test unless the record carries the given trace id
// and span id.
func wfRequireTraceID(t *testing.T, record map[string]any, traceID, spanID string) {
	t.Helper()
	if record["trace_id"] != traceID {
		t.Errorf("record trace_id = %v, want %s", record["trace_id"], traceID)
	}
	if record["span_id"] != spanID {
		t.Errorf("record span_id = %v, want %s", record["span_id"], spanID)
	}
}

// TestOBS7HookLogRecordsCarryTraceID proves F-257: the per-hook ingress
// records are logged with the request context, so the trace-aware handler adds
// the active ingress.receive span's trace_id and span_id (OBS-7) while the
// span runs, and the logs of one hook path join by the hook trace id.
func TestOBS7HookLogRecordsCarryTraceID(t *testing.T) {
	const hookBody = `{"receiver":"team","alerts":[{"status":"firing"}]}`

	t.Run("hook published carries the hook trace id", func(t *testing.T) {
		var output bytes.Buffer
		b := newFakeBus()
		s, runtime, exporter := wfNewTracedServer(t, b, &output, noneSources())
		caller := bus.NewTraceContext(bus.TraceContext{})
		if w := performRequest(s, http.MethodPost, AlertmanagerPath, []byte(hookBody), map[string]string{"traceparent": caller.Traceparent}); w.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", w.Code, w.Body.String())
		}
		traceID := traceIDOf(t, caller.Traceparent)
		spanID := wfFlushIngressSpan(t, runtime, exporter, caller.Traceparent)
		published := wfRecordsWithMsg(wfParseLog(t, output.String()), "hook published")
		if len(published) != 1 {
			t.Fatalf("hook published records = %d, want 1: %s", len(published), output.String())
		}
		wfRequireTraceID(t, published[0], traceID, spanID)
	})

	t.Run("hook publish failed carries the hook trace id", func(t *testing.T) {
		var output bytes.Buffer
		b := newFakeBus()
		b.hook = func(context.Context, bus.Publication, int) (bus.PublishResult, error, bool) {
			return bus.PublishResult{}, bus.ErrStreamFull, true
		}
		s, runtime, exporter := wfNewTracedServer(t, b, &output, noneSources())
		caller := bus.NewTraceContext(bus.TraceContext{})
		w := performRequest(s, http.MethodPost, AlertmanagerPath, []byte(hookBody), map[string]string{"traceparent": caller.Traceparent})
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d: %s", w.Code, w.Body.String())
		}
		traceID := traceIDOf(t, caller.Traceparent)
		spanID := wfFlushIngressSpan(t, runtime, exporter, caller.Traceparent)
		failed := wfRecordsWithMsg(wfParseLog(t, output.String()), "hook publish failed")
		if len(failed) != 1 {
			t.Fatalf("hook publish failed records = %d, want 1: %s", len(failed), output.String())
		}
		if failed[0]["error_class"] != "stream_full" {
			t.Errorf("error_class = %v, want stream_full", failed[0]["error_class"])
		}
		wfRequireTraceID(t, failed[0], traceID, spanID)
	})

	t.Run("webhook refused inside the span carries the hook trace id", func(t *testing.T) {
		var output bytes.Buffer
		b := newFakeBus()
		sources := noneSources()
		sources["alertmanager"] = config.SourceConfig{AuthKind: "bearer", Secrets: map[string]string{"am": "right-token"}}
		s, runtime, exporter := wfNewTracedServer(t, b, &output, sources)
		caller := bus.NewTraceContext(bus.TraceContext{})
		w := performRequest(s, http.MethodPost, AlertmanagerPath, []byte(hookBody),
			map[string]string{"traceparent": caller.Traceparent, "Authorization": "Bearer wrong-token"})
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d: %s", w.Code, w.Body.String())
		}
		traceID := traceIDOf(t, caller.Traceparent)
		spanID := wfFlushIngressSpan(t, runtime, exporter, caller.Traceparent)
		refused := wfRecordsWithMsg(wfParseLog(t, output.String()), "webhook refused")
		if len(refused) != 1 {
			t.Fatalf("webhook refused records = %d, want 1: %s", len(refused), output.String())
		}
		if refused[0]["status"] != float64(http.StatusUnauthorized) || refused[0]["reason"] != "authentication" {
			t.Errorf("refusal record = %+v, want status 401 reason authentication", refused[0])
		}
		wfRequireTraceID(t, refused[0], traceID, spanID)
	})

	t.Run("webhook refused before the span carries no stale trace id", func(t *testing.T) {
		var output bytes.Buffer
		b := newFakeBus()
		s, _, _ := wfNewTracedServer(t, b, &output, noneSources())
		if w := performRequest(s, http.MethodPost, "/v1/unknown", []byte(hookBody), nil); w.Code != http.StatusNotFound {
			t.Fatalf("status = %d: %s", w.Code, w.Body.String())
		}
		refused := wfRecordsWithMsg(wfParseLog(t, output.String()), "webhook refused")
		if len(refused) != 1 {
			t.Fatalf("webhook refused records = %d, want 1: %s", len(refused), output.String())
		}
		if _, ok := refused[0]["trace_id"]; ok {
			t.Errorf("refusal outside a span acquired trace_id: %+v", refused[0])
		}
		if _, ok := refused[0]["span_id"]; ok {
			t.Errorf("refusal outside a span acquired span_id: %+v", refused[0])
		}
	})

	t.Run("hook published carries the trace id with exporter none", func(t *testing.T) {
		var output bytes.Buffer
		b := newFakeBus()
		traceRuntime, err := telemetry.New(context.Background(), telemetry.Options{
			Config: telemetry.Config{Exporter: "none", SampleRatio: 1}, Kind: "ingress", InstanceID: "aegis-ingress-none-1",
		})
		if err != nil {
			t.Fatal(err)
		}
		opts := testOptions(noneSources())
		opts.Telemetry = traceRuntime
		s, err := New(b, opts, slog.New(telemetry.NewContextHandler(slog.NewJSONHandler(&output, nil))))
		if err != nil {
			t.Fatal(err)
		}
		caller := bus.NewTraceContext(bus.TraceContext{})
		if w := performRequest(s, http.MethodPost, AlertmanagerPath, []byte(hookBody), map[string]string{"traceparent": caller.Traceparent}); w.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", w.Code, w.Body.String())
		}
		published := wfRecordsWithMsg(wfParseLog(t, output.String()), "hook published")
		if len(published) != 1 {
			t.Fatalf("hook published records = %d, want 1: %s", len(published), output.String())
		}
		if published[0]["trace_id"] != traceIDOf(t, caller.Traceparent) {
			t.Errorf("hook published trace_id = %v, want the caller trace of %s with exporter none", published[0]["trace_id"], caller.Traceparent)
		}
		if spanID, _ := published[0]["span_id"].(string); spanID == "" {
			t.Errorf("hook published record has no span_id: %+v", published[0])
		}
	})
}
