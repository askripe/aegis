package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/secret"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestOBS6SpanNamesKindsAndAttributes(t *testing.T) {
	exporter := &testExporter{}
	telemetry, err := NewWithExporter(context.Background(), testOptions("effector", nil), exporter)
	if err != nil {
		t.Fatal(err)
	}
	publish := BusPublish("aegis.cmd.youtrack.comment", "cmd:c1")
	publish.Type = "ticket"
	publish.Entry = "start"
	publish.Target = "youtrack"
	publish.Op = "comment"
	publish.PID = "pid-high-cardinality-allowed-in-spans"
	publish.CmdID = "cmd-high-cardinality-allowed-in-spans"
	publish.Source = "youtrack"
	tests := []struct {
		spec SpanSpec
		name string
		kind trace.SpanKind
	}{
		{IngressReceive(), "ingress.receive", trace.SpanKindServer},
		{publish, "bus.publish aegis.cmd.youtrack.comment", trace.SpanKindProducer},
		{StageIngest(), "stage.ingest", trace.SpanKindConsumer},
		{Transition("ticket", "result"), "proc.transition ticket", trace.SpanKindConsumer},
		{SpanSpec{Name: "proc.helper project_lookup", Kind: trace.SpanKindInternal}, "proc.helper project_lookup", trace.SpanKindInternal},
		{EffectorExecute("youtrack", "comment"), "effector.execute youtrack.comment", trace.SpanKindConsumer},
		{EffectorReconcile("youtrack", "comment"), "effector.reconcile youtrack.comment", trace.SpanKindInternal},
		{LimiterAcquire("youtrack"), "limiter.acquire youtrack", trace.SpanKindInternal},
		{Upstream("youtrack", "comment", 201), "upstream youtrack.comment", trace.SpanKindClient},
		{SpanSpec{Name: "kv aegis_proc get", Kind: trace.SpanKindClient, Destination: "aegis_proc"}, "kv aegis_proc get", trace.SpanKindClient},
	}
	for _, tc := range tests {
		_, span := telemetry.StartSpan(context.Background(), tc.spec)
		span.End()
	}
	_, failed := telemetry.StartSpan(context.Background(), SpanSpec{
		Name: "proc.transition ticket", Kind: trace.SpanKindConsumer, ErrorClass: "store_error", ErrorCode: "connect",
	})
	Finish(failed, "failed", "store_error", "connect", true)
	flushTelemetry(t, telemetry)
	shutdownTelemetry(t, telemetry)
	spans, _ := exporter.snapshot()
	if len(spans) != len(tests)+1 {
		t.Fatalf("spans = %d, want %d", len(spans), len(tests)+1)
	}
	byName := make(map[string]sdktrace.ReadOnlySpan)
	for _, span := range spans {
		byName[span.Name()] = span
	}
	allowedAttributes := map[string]bool{
		"messaging.system": true, "messaging.destination.name": true, "messaging.message.id": true,
		"aegis.type": true, "aegis.entry": true, "aegis.target": true, "aegis.op": true,
		"aegis.pid": true, "aegis.cmd_id": true, "aegis.source": true, "aegis.outcome": true,
		"aegis.error.class": true, "aegis.error.code": true, "http.response.status_code": true,
	}
	for _, tc := range tests {
		span := byName[tc.name]
		if span == nil || span.SpanKind() != tc.kind {
			t.Errorf("span %q kind = %v, want %v", tc.name, span.SpanKind(), tc.kind)
			continue
		}
		for _, item := range span.Attributes() {
			if !allowedAttributes[string(item.Key)] {
				t.Errorf("span %s has forbidden attribute %s", tc.name, item.Key)
			}
			for _, canary := range []string{"secret-token", "comment body canary", "description canary", "Authorization", "query-label-canary"} {
				if strings.Contains(item.Value.AsString(), canary) {
					t.Errorf("span %s exposes %q", tc.name, canary)
				}
			}
		}
		if len(span.Events()) != 0 {
			t.Errorf("span %s has unexpected payload-bearing events", tc.name)
		}
	}
	publishSpan := byName[publish.Name]
	if publishSpan == nil {
		t.Fatal("producer span is missing")
	} else {
		attributes := make(map[string]string)
		for _, item := range publishSpan.Attributes() {
			attributes[string(item.Key)] = item.Value.AsString()
		}
		for key, want := range map[string]string{
			"messaging.system": "nats", "messaging.destination.name": "aegis.cmd.youtrack.comment",
			"messaging.message.id": "cmd:c1", "aegis.type": "ticket", "aegis.entry": "start",
			"aegis.target": "youtrack", "aegis.op": "comment", "aegis.pid": "pid-high-cardinality-allowed-in-spans",
			"aegis.cmd_id": "cmd-high-cardinality-allowed-in-spans", "aegis.source": "youtrack",
		} {
			if got := attributes[key]; got != want {
				t.Errorf("producer attribute %s = %q, want %q", key, got, want)
			}
		}
	}
	upstream := byName["upstream youtrack.comment"]
	if upstream == nil || upstream.EndTime().Before(upstream.StartTime()) {
		t.Fatalf("upstream span has no valid duration")
	}
	statusFound := false
	for _, item := range upstream.Attributes() {
		if item.Key == attribute.Key("http.response.status_code") {
			statusFound = true
			if item.Value.AsInt64() != 201 {
				t.Errorf("upstream status = %d, want 201", item.Value.AsInt64())
			}
		}
	}
	if !statusFound {
		t.Error("upstream span lacks http.response.status_code")
	}
	if byName["proc.transition ticket"].Status().Code != codes.Error {
		t.Error("failed transition did not have ERROR status")
	}

	t.Run("subject families exclude identifiers", func(t *testing.T) {
		for input, want := range map[string]string{
			"aegis.cmd.youtrack.comment":                 "aegis.cmd.youtrack.comment",
			"aegis.cmd.youtrack.OPS-123":                 "aegis.cmd.youtrack.<id>",
			"aegis.dlq.proc.ticket":                      "aegis.dlq.proc.ticket",
			"aegis.shadow.cmd.youtrack.comment":          "aegis.shadow.cmd.youtrack.comment",
			"aegis.res.4bf92f3577b34da6a3ce929d0e0e4736": "aegis.res.<id>",
			"aegis.res.<type>":                           "aegis.res.<type>",
		} {
			if got := SubjectFamily(input); got != want {
				t.Errorf("SubjectFamily(%q) = %q, want %q", input, got, want)
			}
		}
	})
}

func TestOBS7TraceIDsInLogs(t *testing.T) {
	var output bytes.Buffer
	logger := NewLogger(&output, nil)
	opts := testOptions("host", nil)
	opts.Config.Exporter = "none"
	telemetry, err := NewWithExporter(context.Background(), opts, &testExporter{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, span := telemetry.StartSpan(context.Background(), Transition("ticket", "start"))
	logger.InfoContext(ctx, "transition committed", "type", "ticket")
	logger.Info("outside active span")
	_, other := telemetry.StartSpan(context.Background(), Transition("link", "start"))
	logger.InfoContext(trace.ContextWithSpan(context.Background(), other), "other transition")
	span.End()
	other.End()
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("log lines = %d, want 3", len(lines))
	}
	var first, outside, third map[string]any
	for i, target := range []*map[string]any{&first, &outside, &third} {
		if err := json.Unmarshal([]byte(lines[i]), target); err != nil {
			t.Fatalf("line %d is not one JSON object: %v", i, err)
		}
	}
	if first["trace_id"] != span.SpanContext().TraceID().String() || first["span_id"] != span.SpanContext().SpanID().String() {
		t.Fatalf("active log = %+v, span %+v", first, span.SpanContext())
	}
	if _, ok := outside["trace_id"]; ok {
		t.Fatalf("outside log acquired stale trace id: %+v", outside)
	}
	if _, ok := outside["span_id"]; ok {
		t.Fatalf("outside log acquired stale span id: %+v", outside)
	}
	if third["trace_id"] == first["trace_id"] {
		t.Fatalf("independent roots share trace id: %+v", third)
	}

	t.Run("three role logs join by restored trace", func(t *testing.T) {
		var joined bytes.Buffer
		joinedLogger := NewLogger(&joined, nil)
		_, root := telemetry.StartSpan(context.Background(), IngressReceive())
		metadata := Capture(trace.ContextWithSpan(context.Background(), root))
		for _, kind := range []string{"ingress", "host", "effector"} {
			ctx := Restore(context.Background(), metadata)
			_, roleSpan := telemetry.StartSpan(ctx, Transition("ticket", "start"))
			joinedLogger.InfoContext(trace.ContextWithSpan(context.Background(), roleSpan), "role record", "kind", kind)
			roleSpan.End()
		}
		root.End()
		records := strings.Split(strings.TrimSpace(joined.String()), "\n")
		if len(records) != 3 {
			t.Fatalf("joined records = %d", len(records))
		}
		for _, line := range records {
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatal(err)
			}
			if record["trace_id"] != root.SpanContext().TraceID().String() {
				t.Errorf("record did not join hook trace: %+v", record)
			}
		}
	})
}

func TestIF20StructuredAndSecretSafeLogs(t *testing.T) {
	t.Run("configuration fails with a secret present", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "aegis.yaml")
		content := `nats:
  user: core
  stream: AEGIS
  kv_bucket: aegis
  records_bucket: aegis_records
admin:
  listen: "127.0.0.1:0"
procedures:
  dir: /etc/aegis/procedures
unknown: secret-config-value
`
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		_, loadErr := config.LoadV2(path, []config.Role{config.RoleHost}, func(key string) string {
			if key == config.PasswordEnv {
				return "test-nats-password"
			}
			return "secret-token-value"
		})
		if loadErr == nil {
			t.Fatal("invalid configuration loaded")
		}
		var output bytes.Buffer
		logger := NewLogger(&output, nil)
		logger.ErrorContext(context.Background(), "configuration rejected", "error", loadErr)
		lines := strings.Split(strings.TrimSpace(output.String()), "\n")
		if len(lines) != 1 {
			t.Fatalf("configuration log lines = %d", len(lines))
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
			t.Fatal(err)
		}
		if record["level"] != "ERROR" || record["msg"] != "configuration rejected" || !strings.Contains(record["error"].(string), "nats.url") {
			t.Fatalf("configuration record = %+v", record)
		}
		for _, canary := range []string{"secret-config-value", "secret-token-value", "test-nats-password", "secret-file-value"} {
			if strings.Contains(output.String(), canary) {
				t.Fatalf("configuration log exposed %q: %s", canary, output.String())
			}
		}
	})

	t.Run("token file reload fails without content", func(t *testing.T) {
		var output bytes.Buffer
		logger := NewLogger(&output, nil)
		path := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(path, []byte("last-good-secret"), 0o600); err != nil {
			t.Fatal(err)
		}
		source, err := secret.NewSource("youtrack.token_file", "", path, logger, secret.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("bad-first-line\nbad-second-line"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := source.Reload(); err == nil {
			t.Fatal("invalid token reload succeeded")
		}
		if source.Token() != "last-good-secret" {
			t.Fatal("last valid token was not retained")
		}
		for _, canary := range []string{"last-good-secret", "bad-first-line", "bad-second-line"} {
			if strings.Contains(output.String(), canary) {
				t.Fatalf("token reload log exposed %q: %s", canary, output.String())
			}
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(strings.TrimSpace(output.String())), &record); err != nil {
			t.Fatal(err)
		}
		if record["level"] != "WARN" || record["msg"] != "token reload failed" || record["key"] != "youtrack.token_file" {
			t.Fatalf("token reload record = %+v", record)
		}
	})

	t.Run("slog levels and custom fields remain structured", func(t *testing.T) {
		var output bytes.Buffer
		logger := NewLogger(&output, &slog.HandlerOptions{Level: slog.LevelInfo})
		logger.Debug("not emitted")
		logger.Info("fixed message", "count", 3, "duration", 25*time.Millisecond)
		lines := strings.Split(strings.TrimSpace(output.String()), "\n")
		if len(lines) != 1 {
			t.Fatalf("structured lines = %d", len(lines))
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] != "fixed message" || record["level"] != "INFO" || record["count"] != float64(3) {
			t.Fatalf("structured record = %+v", record)
		}
	})
}
