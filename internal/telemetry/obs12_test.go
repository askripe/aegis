package telemetry

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// DefaultConfig returns tracing disabled with the remaining OBS-1 defaults.
func DefaultConfig() Config {
	return Config{Exporter: "none", Protocol: "grpc", SampleRatio: 1, ServiceName: "aegis"}
}

func flushTelemetry(t *testing.T, telemetry *Telemetry) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := telemetry.ForceFlush(ctx); err != nil {
		t.Fatalf("ForceFlush: %v", err)
	}
}

func TestOBS1TraceExportEveryProcessKind(t *testing.T) {
	for _, protocol := range []string{"grpc", "http"} {
		for _, kind := range []string{"ingress", "host", "effector"} {
			t.Run(protocol+"/"+kind, func(t *testing.T) {
				endpoint, sink := startOTLPSink(t, protocol)
				telemetry, err := New(context.Background(), Options{
					Config: Config{Exporter: "otlp", Endpoint: endpoint, Protocol: protocol, SampleRatio: 1, ServiceName: "aegis-test"},
					Kind:   kind, InstanceID: kind + "-instance-7", Version: "2.1.0", QueueSize: 4,
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				_, span := telemetry.StartSpan(context.Background(), EffectorExecute("youtrack", "comment"))
				span.End()
				flushTelemetry(t, telemetry)
				shutdownTelemetry(t, telemetry)
				requests, paths := sink.snapshot()
				if len(requests) != 1 {
					t.Fatalf("OTLP requests = %d, want 1", len(requests))
				}
				if protocol == "http" && (len(paths) != 1 || paths[0] != "/v1/traces") {
					t.Fatalf("OTLP HTTP paths = %v", paths)
				}
				resourceSpans := requests[0].ResourceSpans
				if len(resourceSpans) != 1 || len(resourceSpans[0].ScopeSpans) != 1 || len(resourceSpans[0].ScopeSpans[0].Spans) != 1 {
					t.Fatalf("unexpected OTLP shape: %+v", resourceSpans)
				}
				attributes := make(map[string]string)
				for _, item := range resourceSpans[0].Resource.Attributes {
					attributes[item.Key] = item.Value.GetStringValue()
				}
				for key, want := range map[string]string{
					"service.name": "aegis-test", "service.version": "2.1.0",
					"service.instance.id": kind + "-instance-7", "aegis.kind": kind,
				} {
					if attributes[key] != want {
						t.Errorf("resource %s = %q, want %q (all %+v)", key, attributes[key], want, attributes)
					}
				}
				exportedSpan := resourceSpans[0].ScopeSpans[0].Spans[0]
				if exportedSpan.Name != "effector.execute youtrack.comment" || exportedSpan.Kind != tracepb.Span_SPAN_KIND_CONSUMER {
					t.Fatalf("exported span = %s, %s", exportedSpan.Name, exportedSpan.Kind)
				}
			})
		}
	}

	t.Run("zero ratio exports nothing", func(t *testing.T) {
		exporter := &testExporter{}
		opts := testOptions("host", nil)
		opts.Config.SampleRatio = 0
		telemetry, err := NewWithExporter(context.Background(), opts, exporter)
		if err != nil {
			t.Fatal(err)
		}
		_, span := telemetry.StartSpan(context.Background(), StageIngest())
		span.End()
		flushTelemetry(t, telemetry)
		shutdownTelemetry(t, telemetry)
		spans, _ := exporter.snapshot()
		if len(spans) != 0 {
			t.Fatalf("sample ratio zero exported %d spans", len(spans))
		}
	})

	t.Run("defaults and validation", func(t *testing.T) {
		defaults := DefaultConfig()
		if defaults.Exporter != "none" || defaults.Protocol != "grpc" || defaults.SampleRatio != 1 || defaults.ServiceName != "aegis" {
			t.Fatalf("DefaultConfig = %+v", defaults)
		}
		zeroConfig, err := New(context.Background(), Options{Kind: "host", InstanceID: "zero-config"})
		if err != nil {
			t.Fatalf("New with zero Config: %v", err)
		}
		_, zeroSpan := zeroConfig.StartSpan(context.Background(), StageIngest())
		if zeroSpan.SpanContext().IsSampled() {
			t.Fatal("zero Config changed the historical zero sample ratio")
		}
		zeroSpan.End()
		shutdownTelemetry(t, zeroConfig)
		for _, opts := range []Options{
			{Config: Config{Exporter: "bad", Protocol: "grpc", SampleRatio: 1}, Kind: "host", InstanceID: "h"},
			{Config: Config{Exporter: "otlp", Protocol: "bad", SampleRatio: 1}, Kind: "host", InstanceID: "h"},
			{Config: Config{Exporter: "otlp", Protocol: "grpc", SampleRatio: -0.1}, Kind: "host", InstanceID: "h"},
			{Config: Config{Exporter: "otlp", Protocol: "grpc", SampleRatio: 1}, Kind: "bad", InstanceID: "h"},
			{Config: Config{Exporter: "otlp", Protocol: "grpc", SampleRatio: 1}, Kind: "host", InstanceID: ""},
			{Config: Config{Exporter: "otlp", Protocol: "grpc", SampleRatio: 1}, Kind: "host", InstanceID: "h"},
			{Config: Config{Exporter: "otlp", Protocol: "grpc", SampleRatio: 1, Endpoint: "http://user:secret@127.0.0.1:4318"}, Kind: "host", InstanceID: "h"},
		} {
			if _, err := New(context.Background(), opts); err == nil {
				t.Errorf("New(%+v) succeeded, want validation error", opts)
			} else if strings.Contains(err.Error(), "secret") {
				t.Errorf("error exposes endpoint credentials: %v", err)
			}
		}
	})
}

func TestOBS2DisabledOrFailingExporterIsNoOp(t *testing.T) {
	t.Run("tracing off still forwards context", func(t *testing.T) {
		exporter := &testExporter{}
		opts := testOptions("host", nil)
		opts.Config.Exporter = "none"
		telemetry, err := NewWithExporter(context.Background(), opts, exporter)
		if err != nil {
			t.Fatal(err)
		}
		incoming := http.Header{}
		incoming.Set(TraceparentHeader, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
		incoming.Set(TracestateHeader, "vendor=value")
		ctx := telemetry.Extract(context.Background(), incoming)
		ctx, span := telemetry.StartSpan(ctx, BusPublish("aegis.cmd.youtrack.comment", "cmd:c1"))
		if span.IsRecording() || !span.SpanContext().IsValid() || span.SpanContext().TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
			t.Fatalf("disabled span context = %+v, recording %v", span.SpanContext(), span.IsRecording())
		}
		outgoing := nats.Header{}
		telemetry.Inject(ctx, outgoing)
		if outgoing.Get(TraceparentHeader) != "00-4bf92f3577b34da6a3ce929d0e0e4736-"+span.SpanContext().SpanID().String()+"-01" {
			t.Fatalf("outgoing traceparent = %q", outgoing.Get(TraceparentHeader))
		}
		if outgoing.Get(TracestateHeader) != "vendor=value" {
			t.Fatalf("tracestate = %q", outgoing.Get(TracestateHeader))
		}
		span.End()
		shutdownTelemetry(t, telemetry)
		_, calls := exporter.snapshot()
		if calls != 0 {
			t.Fatalf("disabled exporter was constructed or called %d times", calls)
		}
	})

	t.Run("full queue drops without delaying domain work", func(t *testing.T) {
		exporter := &testExporter{block: make(chan struct{})}
		drops := newDropRecorder()
		opts := testOptions("host", drops)
		opts.QueueSize = 1
		opts.ExportTimeout = 100 * time.Millisecond
		telemetry, err := NewWithExporter(context.Background(), opts, exporter)
		if err != nil {
			t.Fatal(err)
		}
		var releaseOnce sync.Once
		releaseExporter := func() { releaseOnce.Do(func() { close(exporter.block) }) }
		t.Cleanup(releaseExporter)
		total := DefaultBatchSize + opts.QueueSize + 6
		committed := 0
		done := make(chan struct{})
		go func() {
			for i := 0; i < total; i++ {
				_, span := telemetry.StartSpan(context.Background(), Transition("ticket", "start"))
				span.End()
				committed++
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			releaseExporter()
			t.Fatal("span completion blocked behind exporter")
		}
		deadline := time.Now().Add(2 * time.Second)
		for drops.count("host") < 6 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if drops.count("host") < 6 {
			t.Fatalf("saturated queue dropped %d spans, want at least 6", drops.count("host"))
		}
		releaseExporter()
		flushTelemetry(t, telemetry)
		shutdownTelemetry(t, telemetry)
		if committed != total || drops.count("host") < 6 || drops.count("host") > total {
			t.Fatalf("committed %d, drops %d, want %d committed and 6 <= drops <= %d", committed, drops.count("host"), total, total)
		}
		if exporter.snapshotCalls() < 1 {
			t.Fatal("blocked exporter never received a batch")
		}
	})

	t.Run("export errors drop every ended span without retries", func(t *testing.T) {
		exporter := &testExporter{err: errors.New("collector unavailable")}
		drops := newDropRecorder()
		opts := testOptions("effector", drops)
		opts.QueueSize = 1
		telemetry, err := NewWithExporter(context.Background(), opts, exporter)
		if err != nil {
			t.Fatal(err)
		}
		committed := 0
		for i := 0; i < 12; i++ {
			_, span := telemetry.StartSpan(context.Background(), EffectorExecute("youtrack", "comment"))
			span.End()
			committed++
		}
		flushTelemetry(t, telemetry)
		shutdownTelemetry(t, telemetry)
		if committed != 12 || drops.count("effector") != 12 {
			t.Fatalf("committed %d, dropped %d, want 12 each", committed, drops.count("effector"))
		}
	})

	t.Run("unreachable official exporter does not affect readiness", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		endpoint := "http://" + listener.Addr().String()
		_ = listener.Close()
		drops := newDropRecorder()
		telemetry, err := New(context.Background(), Options{
			Config: Config{Exporter: "otlp", Endpoint: endpoint, Protocol: "http", SampleRatio: 1, ServiceName: "aegis"},
			Kind:   "host", InstanceID: "host-down-collector", QueueSize: 1, ExportTimeout: 50 * time.Millisecond, Drops: drops,
		})
		if err != nil {
			t.Fatal(err)
		}
		committed := 0
		for i := 0; i < 8; i++ {
			_, span := telemetry.StartSpan(context.Background(), Transition("link", "start"))
			span.End()
			committed++
		}
		flushTelemetry(t, telemetry)
		shutdownTelemetry(t, telemetry)
		if committed != 8 || drops.count("host") == 0 {
			t.Fatalf("committed %d, drops %d", committed, drops.count("host"))
		}
	})
}

// TestOBS2SDKDefaultLimits pins the processor numbers of E-24 / F-15
// (amendment P-20): the OTel SDK defaults OTEL_BSP_* — queue 2048 spans, batch
// up to 512, batch delay 5 s, export timeout 30 s — are constants, not
// configuration, and a span that does not fit the queue is dropped and counted
// in aegis_trace_spans_dropped_total.
func TestOBS2SDKDefaultLimits(t *testing.T) {
	if DefaultQueueSize != 2048 || DefaultBatchSize != 512 {
		t.Fatalf("queue/batch limits = %d/%d, want 2048/512", DefaultQueueSize, DefaultBatchSize)
	}
	if DefaultBatchDelay != 5*time.Second || DefaultExportTimeout != 30*time.Second {
		t.Fatalf("batch delay / export timeout = %s/%s, want 5s/30s", DefaultBatchDelay, DefaultExportTimeout)
	}

	exporter := &testExporter{block: make(chan struct{})}
	drops := newDropRecorder()
	opts := testOptions("host", drops)
	opts.QueueSize = 2
	opts.ExportTimeout = 100 * time.Millisecond
	telemetry, err := NewWithExporter(context.Background(), opts, exporter)
	if err != nil {
		t.Fatal(err)
	}
	var releaseOnce sync.Once
	releaseExporter := func() { releaseOnce.Do(func() { close(exporter.block) }) }
	t.Cleanup(releaseExporter)
	// The worker fills a DefaultBatchSize batch and blocks in the exporter;
	// the queue then fills, so at least the final six spans drop without
	// delaying domain work.
	total := DefaultBatchSize + opts.QueueSize + 6
	committed := 0
	done := make(chan struct{})
	go func() {
		for i := 0; i < total; i++ {
			_, span := telemetry.StartSpan(context.Background(), Transition("ticket", "start"))
			span.End()
			committed++
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		releaseExporter()
		t.Fatal("span completion blocked behind exporter")
	}
	deadline := time.Now().Add(2 * time.Second)
	for drops.total() < 6 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if drops.total() < 6 {
		t.Fatalf("saturated queue dropped %d spans, want at least 6", drops.total())
	}
	releaseExporter()
	shutdownTelemetry(t, telemetry)
	if committed != total {
		t.Fatalf("committed %d spans, want %d", committed, total)
	}
	if got := drops.total(); got < 6 || got > total {
		t.Fatalf("dropped spans counted %d, want 6 <= drops <= %d", got, total)
	}
	if exporter.snapshotCalls() < 1 {
		t.Fatalf("blocked exporter never received a batch")
	}
}
