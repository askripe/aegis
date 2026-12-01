package effectrt

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/telemetry"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// spanSink collects exported OTLP spans of one test.
type spanSink struct {
	mu    sync.Mutex
	spans []*tracepb.Span
}

func (s *spanSink) add(spans []*tracepb.Span) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.spans = append(s.spans, spans...)
}

func (s *spanSink) snapshot() []*tracepb.Span {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*tracepb.Span(nil), s.spans...)
}

func (s *spanSink) find(t *testing.T, name string) *tracepb.Span {
	t.Helper()
	for _, span := range s.snapshot() {
		if span.Name == name {
			return span
		}
	}
	t.Fatalf("span %q absent; exported %d spans", name, len(s.snapshot()))
	return nil
}

func (s *spanSink) attribute(span *tracepb.Span, key string) string {
	for _, attribute := range span.Attributes {
		if attribute.Key == key {
			return attribute.Value.GetStringValue()
		}
	}
	return ""
}

// startSpanSink serves an OTLP HTTP collector that records every exported span
// and returns a Telemetry wired to it.
func startSpanSink(t *testing.T) (*spanSink, *telemetry.Telemetry) {
	t.Helper()
	sink := &spanSink{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read OTLP request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		request := &coltracepb.ExportTraceServiceRequest{}
		if err := proto.Unmarshal(body, request); err != nil {
			t.Errorf("decode OTLP request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for _, resourceSpans := range request.ResourceSpans {
			for _, scopeSpans := range resourceSpans.ScopeSpans {
				sink.add(scopeSpans.Spans)
			}
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	t.Cleanup(server.Close)
	tele, err := telemetry.New(context.Background(), telemetry.Options{
		Config: telemetry.Config{Exporter: "otlp", Protocol: "http", Endpoint: server.URL, SampleRatio: 1, ServiceName: "aegis-test"},
		Kind:   "host", InstanceID: "span-test", Version: "test",
	})
	if err != nil {
		t.Fatalf("telemetry: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = tele.Shutdown(ctx)
	})
	return sink, tele
}

// newTracedRig builds a rig whose engine carries telemetry and, optionally, a
// replacement logger.
func newTracedRig(t *testing.T, yamlText string, tele *telemetry.Telemetry, logger *slog.Logger) *rig {
	t.Helper()
	def, err := ParseDefinition([]byte(yamlText), "test.yaml")
	if err != nil {
		t.Fatalf("ParseDefinition: %v", err)
	}
	r := &rig{def: def, proc: newMemStore(), data: newMemStore(), catalog: newMemStore(),
		publisher: &publicationLog{}, scheduler: newSchedulerLog(), clock: newFakeClock(),
		logger: &syncBuffer{}, halts: NewHaltSet(), haltedGauge: map[string]bool{}}
	r.modules = Catalog{def.Name: def}
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(r.logger, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	r.engine, err = New(def, Dependencies{Proc: r.proc, Data: r.data, Catalog: r.catalog,
		Publisher: r.publisher, Scheduler: r.scheduler, Modules: r.modules, Clock: r.clock.Now,
		Logger: logger, Telemetry: tele, Metrics: r.metrics(),
		Group: GroupOptions{StepWait: time.Minute, HaltAfter: 3}, Halts: r.halts})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func flushTelemetry(t *testing.T, tele *telemetry.Telemetry) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := tele.ForceFlush(ctx); err != nil {
		t.Fatalf("ForceFlush: %v", err)
	}
}

func traceIDOf(traceparent string) string {
	parts := strings.Split(traceparent, "-")
	if len(parts) != 4 {
		return ""
	}
	return parts[1]
}

// TestOBSSixTransitionSpan covers the proc.transition CONSUMER span (F-79):
// attributes of a committed and a failed transition, ERROR status for the
// failure, and the restored W3C parent of the delivery.
func TestOBSSixTransitionSpan(t *testing.T) {
	t.Run("committed transition", func(t *testing.T) {
		sink, tele := startSpanSink(t)
		r := newTracedRig(t, rootYAML("  start: '{\"state\":\"working\"}'"), tele, nil)
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		flushTelemetry(t, tele)
		span := sink.find(t, "proc.transition enrich")
		if span.Kind != tracepb.Span_SPAN_KIND_CONSUMER {
			t.Fatalf("span kind = %v, want CONSUMER", span.Kind)
		}
		for key, want := range map[string]string{
			"aegis.type": "enrich", "aegis.entry": "start", "aegis.outcome": "committed",
			"messaging.system": "nats", "messaging.destination.name": "aegis.ticket",
		} {
			if got := sink.attribute(span, key); got != want {
				t.Fatalf("span %s = %q, want %q", key, got, want)
			}
		}
		if got := sink.attribute(span, "aegis.pid"); got != ProcessID("enrich", "OPS-12") {
			t.Fatalf("span aegis.pid = %q", got)
		}
		if span.Status.Code == tracepb.Status_STATUS_CODE_ERROR {
			t.Fatal("committed transition marked ERROR")
		}
	})

	t.Run("failed transition is ERROR", func(t *testing.T) {
		sink, tele := startSpanSink(t)
		r := newTracedRig(t, rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"done","result":{},"publish":[{"subject":"aegis.cmd.youtrack.comment","data":{},"msg_id":"x:1"}]}'`), tele, nil)
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m2", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		flushTelemetry(t, tele)
		var span *tracepb.Span
		for _, candidate := range sink.snapshot() {
			if candidate.Name == "proc.transition enrich" && sink.attribute(candidate, "messaging.message.id") == "m2" {
				span = candidate
			}
		}
		if span == nil {
			t.Fatalf("span of the failing delivery absent: %d spans", len(sink.snapshot()))
		}
		if got := sink.attribute(span, "aegis.outcome"); got != "failed" {
			t.Fatalf("span outcome = %q, want failed", got)
		}
		if span.Status.Code != tracepb.Status_STATUS_CODE_ERROR {
			t.Fatalf("failed transition status = %v, want ERROR", span.Status.Code)
		}
	})

	t.Run("span is parented on the delivery trace context", func(t *testing.T) {
		sink, tele := startSpanSink(t)
		r := newTracedRig(t, rootYAML("  start: '{\"state\":\"working\"}'"), tele, nil)
		traceparent := "00-" + strings.Repeat("ab", 16) + "-" + strings.Repeat("cd", 8) + "-01"
		err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket",
			Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m1", Seq: 1,
			Headers: map[string]string{"traceparent": traceparent}})
		if err != nil {
			t.Fatal(err)
		}
		flushTelemetry(t, tele)
		span := sink.find(t, "proc.transition enrich")
		if got := hex.EncodeToString(span.TraceId); got != traceIDOf(traceparent) {
			t.Fatalf("span trace id = %s, want the delivery's %s", got, traceIDOf(traceparent))
		}
		if got := hex.EncodeToString(span.ParentSpanId); got != strings.Repeat("cd", 8) {
			t.Fatalf("span parent = %s, want the delivery's span id", got)
		}
	})
}

// TestOBSThreeSelfRootedTimerBranch covers the ticket poll branch (F-87,
// RV-19): a declared root_trace timer is armed without the arming hook's trace
// headers, its firing starts a new root trace, and the branch's commands and
// publications carry a trace id different from the hook's.
func TestOBSThreeSelfRootedTimerBranch(t *testing.T) {
	tele, err := telemetry.New(context.Background(), telemetry.Options{
		Config: telemetry.Config{Exporter: "none", SampleRatio: 1, ServiceName: "aegis-test"},
		Kind:   "host", InstanceID: "root-trace-test", Version: "test",
	})
	if err != nil {
		t.Fatalf("telemetry: %v", err)
	}
	logs := &syncBuffer{}
	logger := slog.New(telemetry.NewContextHandler(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	yamlText := `kind: process
name: enrich
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
signals:
  - {subject: aegis.ticket, key: 'data.ticket'}
timers:
  - name: state_poll
    root_trace: true
targets: [grafana.render_panel]
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
states:
  idle: {}
  working: {}
  done: {terminal: true}
transitions:
  start: '{"state":"working","calls":[{"slot":"first","target":"grafana.render_panel","args":{},"timeout":"60s"}],"timers":[{"name":"state_poll","after":"3600s"},{"name":"keep_trace","after":"3600s"}]}'
  timer: '{"state":"working","calls":[{"slot":"poll","target":"grafana.render_panel","args":{},"timeout":"60s"}]}'
`
	r := newTracedRig(t, yamlText, tele, logger)
	hookTraceparent := "00-" + strings.Repeat("12", 16) + "-" + strings.Repeat("34", 8) + "-01"
	err = r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket",
		Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m1", Seq: 1,
		Headers: map[string]string{"traceparent": hookTraceparent}})
	if err != nil {
		t.Fatal(err)
	}
	// The hook-caused command publication carries the hook's trace.
	commands := r.publisher.bySubject("aegis.cmd.grafana.render_panel")
	if len(commands) != 1 || commands[0].Headers["traceparent"] != hookTraceparent {
		t.Fatalf("hook-path command headers = %+v", commands)
	}
	timers, _ := r.scheduler.snapshot()
	var poll Timer
	for _, timer := range timers {
		switch timer.Name {
		case "state_poll":
			poll = timer
			if len(timer.Headers) != 0 {
				t.Fatalf("self-rooted timer armed with inherited headers: %+v", timer.Headers)
			}
		case "keep_trace":
			if timer.Headers["traceparent"] != hookTraceparent {
				t.Fatalf("undeclared timer lost the arming trace: %+v", timer.Headers)
			}
		}
	}
	if poll.TimerID == "" {
		t.Fatal("state_poll timer was not armed")
	}
	// The timer fires without a trace of its own: the delivery carries none.
	if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.timer.enrich",
		Data: poll.Data, MsgID: poll.MsgID, Seq: 2, StreamTime: poll.Due}); err != nil {
		t.Fatal(err)
	}
	commands = r.publisher.bySubject("aegis.cmd.grafana.render_panel")
	if len(commands) != 2 || commands[1].Headers["traceparent"] == "" {
		t.Fatalf("poll branch command carries no trace: %+v", commands)
	}
	if got := traceIDOf(commands[1].Headers["traceparent"]); got == "" || got == traceIDOf(hookTraceparent) {
		t.Fatalf("poll branch command trace %q inherits the hook trace %q", got, traceIDOf(hookTraceparent))
	}
	// The handling context of the poll branch carries the new root trace, so
	// its log records carry a trace id different from the hook's.
	hookTrace := traceIDOf(hookTraceparent)
	sawNewRoot := false
	for _, line := range strings.Split(logs.String(), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid JSON log %q: %v", line, err)
		}
		traceID, _ := entry["trace_id"].(string)
		if entry["msg"] == "process transition" && traceID != "" && traceID != hookTrace {
			sawNewRoot = true
		}
	}
	if !sawNewRoot {
		t.Fatalf("no poll-branch log record under a new root trace: %s", logs.String())
	}
}
