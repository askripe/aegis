// Package telemetry provides role-independent W3C context, official OTLP
// exporters, nonblocking asynchronous export and trace-aware structured logs.
package telemetry

import (
	"context"
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const (
	// E-24 / F-15 (amendment P-20): the processor keeps the OTel SDK default
	// limits (OTEL_BSP_*): a queue of 2048 spans, batches of up to 512 spans,
	// a 5 s batch delay and a 30 s export timeout; the numbers are not
	// configurable (IF-18 does not grow).
	DefaultQueueSize     = 2048
	DefaultBatchSize     = 512
	DefaultBatchDelay    = 5 * time.Second
	DefaultExportTimeout = 30 * time.Second
)

// Config is the validated telemetry subset of IF-18.
type Config struct {
	Exporter    string
	Endpoint    string
	Protocol    string
	SampleRatio float64
	ServiceName string
}

// DropCounter receives the number of spans dropped on queue saturation or
// export failure. metrics.Registry implements this interface.
type DropCounter interface {
	RecordDroppedSpans(kind string, count int)
}

// Options configures one role's telemetry.
type Options struct {
	Config        Config
	Kind          string
	InstanceID    string
	Version       string
	QueueSize     int
	ExportTimeout time.Duration
	Drops         DropCounter

	exporter sdktrace.SpanExporter
}

// Telemetry owns a tracer provider and its asynchronous exporter lifecycle.
type Telemetry struct {
	provider trace.TracerProvider
	sdk      *sdktrace.TracerProvider
}

// New constructs telemetry without opening an exporter connection for none.
func New(ctx context.Context, opts Options) (*Telemetry, error) {
	return newTelemetry(ctx, opts)
}

func newTelemetry(ctx context.Context, opts Options) (*Telemetry, error) {
	cfg := opts.Config
	if cfg.Exporter == "" {
		cfg.Exporter = "none"
	}
	if cfg.Protocol == "" {
		cfg.Protocol = "grpc"
	}
	if cfg.ServiceName == "" {
		cfg.ServiceName = "aegis"
	}
	if opts.Version == "" {
		opts.Version = "unknown"
	}
	if cfg.Exporter != "none" && cfg.Exporter != "otlp" {
		return nil, fmt.Errorf("telemetry: unsupported exporter")
	}
	if cfg.Protocol != "grpc" && cfg.Protocol != "http" {
		return nil, fmt.Errorf("telemetry: unsupported protocol")
	}
	if math.IsNaN(cfg.SampleRatio) || math.IsInf(cfg.SampleRatio, 0) || cfg.SampleRatio < 0 || cfg.SampleRatio > 1 {
		return nil, fmt.Errorf("telemetry: sample ratio is outside 0..1")
	}
	if opts.Kind != "ingress" && opts.Kind != "host" && opts.Kind != "effector" {
		return nil, fmt.Errorf("telemetry: invalid process kind")
	}
	if strings.TrimSpace(opts.InstanceID) == "" {
		return nil, fmt.Errorf("telemetry: instance id is required")
	}
	if opts.QueueSize == 0 {
		opts.QueueSize = DefaultQueueSize
	}
	if opts.QueueSize < 0 {
		return nil, fmt.Errorf("telemetry: invalid exporter queue size")
	}
	if opts.ExportTimeout == 0 {
		opts.ExportTimeout = DefaultExportTimeout
	}
	if opts.ExportTimeout < 0 {
		return nil, fmt.Errorf("telemetry: invalid export timeout")
	}
	sampler := sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))
	t := &Telemetry{}
	if cfg.Exporter == "none" {
		t.provider = &localProvider{TracerProvider: trace.NewNoopTracerProvider(), sampler: sampler}
		return t, nil
	}
	if strings.TrimSpace(cfg.Endpoint) == "" && opts.exporter == nil {
		return nil, fmt.Errorf("telemetry: OTLP endpoint is required")
	}
	exporter := opts.exporter
	var err error
	if exporter == nil {
		exporter, err = newOTLPExporter(ctx, cfg)
		if err != nil {
			return nil, err
		}
	}
	processor := newAsyncProcessor(exporter, opts.QueueSize, opts.ExportTimeout, opts.Kind, opts.Drops)
	res := resource.NewSchemaless(
		attribute.String("service.name", cfg.ServiceName),
		attribute.String("service.version", opts.Version),
		attribute.String("service.instance.id", opts.InstanceID),
		attribute.String("aegis.kind", opts.Kind),
	)
	t.sdk = sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sampler), sdktrace.WithResource(res), sdktrace.WithSpanProcessor(processor),
	)
	t.provider = t.sdk
	return t, nil
}

func newOTLPExporter(ctx context.Context, cfg Config) (sdktrace.SpanExporter, error) {
	endpoint, err := endpointURL(cfg.Endpoint, cfg.Protocol)
	if err != nil {
		return nil, err
	}
	if cfg.Protocol == "http" {
		return otlptracehttp.New(ctx,
			otlptracehttp.WithEndpointURL(endpoint),
			otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}),
			otlptracehttp.WithTimeout(DefaultExportTimeout),
		)
	}
	return otlptracegrpc.New(ctx,
		otlptracegrpc.WithEndpointURL(endpoint),
		otlptracegrpc.WithRetry(otlptracegrpc.RetryConfig{Enabled: false}),
		otlptracegrpc.WithTimeout(DefaultExportTimeout),
	)
}

func endpointURL(endpoint, protocol string) (string, error) {
	if strings.TrimSpace(endpoint) != endpoint || endpoint == "" || strings.ContainsAny(endpoint, "\r\n\t") {
		return "", fmt.Errorf("telemetry: invalid OTLP endpoint")
	}
	candidate := endpoint
	if !strings.Contains(candidate, "://") {
		candidate = "http://" + candidate
	}
	u, err := url.Parse(candidate)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
		return "", fmt.Errorf("telemetry: invalid OTLP endpoint")
	}
	if protocol == "http" && (u.Path == "" || u.Path == "/") {
		u.Path = "/v1/traces"
	}
	return u.String(), nil
}

// NewWithExporter constructs telemetry over a caller-supplied exporter instead
// of an OTLP connection. It is exported for tests in other packages because Go
// does not export declarations from _test.go files. The remaining Options are
// validated unchanged.
func NewWithExporter(ctx context.Context, opts Options, exporter sdktrace.SpanExporter) (*Telemetry, error) {
	if exporter == nil {
		return nil, fmt.Errorf("telemetry: exporter is required")
	}
	opts.exporter = exporter
	return newTelemetry(ctx, opts)
}

// Tracer returns a tracer from this role's provider.
func (t *Telemetry) Tracer(name string) trace.Tracer {
	return t.provider.Tracer(name)
}

// Shutdown drains ended spans within ctx. It never performs domain retries.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	if t.sdk == nil {
		return nil
	}
	return t.sdk.Shutdown(ctx)
}

// ForceFlush requests export of currently queued spans without changing domain
// behavior. The asynchronous processor honors the supplied deadline.
func (t *Telemetry) ForceFlush(ctx context.Context) error {
	if t.sdk == nil {
		return nil
	}
	return t.sdk.ForceFlush(ctx)
}
