package telemetry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

func NewLogger(output io.Writer, options *slog.HandlerOptions) *slog.Logger {
	return slog.New(NewContextHandler(slog.NewJSONHandler(output, options)))
}

type testExporter struct {
	mu     sync.Mutex
	spans  []sdktrace.ReadOnlySpan
	calls  int
	err    error
	block  chan struct{}
	closed int
}

func (e *testExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	if e.block != nil {
		select {
		case <-e.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	e.spans = append(e.spans, spans...)
	return e.err
}

func (e *testExporter) Shutdown(context.Context) error {
	e.mu.Lock()
	e.closed++
	e.mu.Unlock()
	return nil
}

func (e *testExporter) snapshot() ([]sdktrace.ReadOnlySpan, int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]sdktrace.ReadOnlySpan(nil), e.spans...), e.calls
}

type dropRecorder struct {
	mu     sync.Mutex
	counts map[string]int
}

func newDropRecorder() *dropRecorder { return &dropRecorder{counts: make(map[string]int)} }

func (d *dropRecorder) RecordDroppedSpans(kind string, count int) {
	d.mu.Lock()
	d.counts[kind] += count
	d.mu.Unlock()
}

func (d *dropRecorder) count(kind string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.counts[kind]
}

func testOptions(kind string, drops DropCounter) Options {
	return Options{
		Config: Config{Exporter: "otlp", Protocol: "grpc", SampleRatio: 1, ServiceName: "aegis-test"},
		Kind:   kind, InstanceID: kind + "-instance", Version: "2.0.0-test",
		QueueSize: 16, ExportTimeout: time.Second, Drops: drops,
	}
}

func shutdownTelemetry(t *testing.T, telemetry *Telemetry) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := telemetry.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown: %v", err)
	}
}

type otlPSink struct {
	mu       sync.Mutex
	requests []*coltracepb.ExportTraceServiceRequest
	paths    []string
}

func (s *otlPSink) add(request *coltracepb.ExportTraceServiceRequest, path string) {
	s.mu.Lock()
	s.requests = append(s.requests, request)
	s.paths = append(s.paths, path)
	s.mu.Unlock()
}

func (s *otlPSink) snapshot() ([]*coltracepb.ExportTraceServiceRequest, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*coltracepb.ExportTraceServiceRequest(nil), s.requests...), append([]string(nil), s.paths...)
}

type traceService struct {
	coltracepb.UnimplementedTraceServiceServer
	sink *otlPSink
}

func (s traceService) Export(_ context.Context, request *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	s.sink.add(request, "grpc")
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

func startOTLPSink(t *testing.T, protocol string) (endpoint string, sink *otlPSink) {
	t.Helper()
	sink = &otlPSink{}
	if protocol == "http" {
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
			sink.add(request, r.URL.Path)
			response, err := proto.Marshal(&coltracepb.ExportTraceServiceResponse{})
			if err != nil {
				t.Errorf("encode OTLP response: %v", err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(response)
		}))
		t.Cleanup(server.Close)
		return server.URL, sink
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	coltracepb.RegisterTraceServiceServer(server, traceService{sink: sink})
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("gRPC collector: %v", err)
		}
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})
	return "http://" + listener.Addr().String(), sink
}

func (e *testExporter) snapshotCalls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func (d *dropRecorder) total() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	total := 0
	for _, count := range d.counts {
		total += count
	}
	return total
}
