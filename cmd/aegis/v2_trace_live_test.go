package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// copyShippedProcessSet copies the shipped process definitions and their
// settings files into a procedures directory a live role composition loads.
func copyShippedProcessSet(t *testing.T, processes ...string) string {
	t.Helper()
	_, source, _, _ := runtime.Caller(0)
	root := filepath.Clean(filepath.Join(filepath.Dir(source), "..", ".."))
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "settings"), 0o700); err != nil {
		t.Fatal(err)
	}
	settingsOf := map[string][]string{
		"aggregate": {"aggregate.yaml"},
		"link":      {"linking.yaml", "linking.schema.json"},
		"ticket":    {"ticket.yaml", "ticket.schema.json"},
	}
	for _, name := range processes {
		data, err := os.ReadFile(filepath.Join(root, "procedures", "processes", name+".yaml"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "processes", name+".yaml"), data, 0o600); err != nil {
			t.Fatal(err)
		}
		for _, settingsName := range settingsOf[name] {
			data, err := os.ReadFile(filepath.Join(root, "procedures", "settings", settingsName))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "settings", settingsName), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	return dir
}

// recordingExporter is the in-memory span exporter of the live role rig. It
// keeps every recorded span stub across Shutdown, so spans stay assertable
// after the role lifecycle has flushed and closed its telemetry.
type recordingExporter struct {
	mu    sync.Mutex
	stubs []tracetest.SpanStub
}

func (e *recordingExporter) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, span := range spans {
		e.stubs = append(e.stubs, tracetest.SpanStubFromReadOnlySpan(span))
	}
	return nil
}

func (e *recordingExporter) Shutdown(context.Context) error { return nil }

func (e *recordingExporter) snapshot() []tracetest.SpanStub {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]tracetest.SpanStub(nil), e.stubs...)
}

type liveTraceEntry struct {
	subject string
	traceID string
}

type liveTraceObserver struct {
	mu      sync.Mutex
	entries []liveTraceEntry
}

func (o *liveTraceObserver) add(message bus.Message) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.entries = append(o.entries, liveTraceEntry{subject: message.Subject(), traceID: bus.TraceFromMessage(message).TraceID()})
}

func (o *liveTraceObserver) find(subject string) (liveTraceEntry, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, entry := range o.entries {
		if entry.subject == subject {
			return entry, true
		}
	}
	return liveTraceEntry{}, false
}

// spanSet indexes the recorded span stubs of one in-memory exporter for the
// trace and parent-chain assertions of OBS-3 and OBS-6.
type spanSet struct {
	stubs []tracetest.SpanStub
	byID  map[oteltrace.SpanID]tracetest.SpanStub
}

func newSpanSet(stubs []tracetest.SpanStub) *spanSet {
	set := &spanSet{stubs: stubs, byID: make(map[oteltrace.SpanID]tracetest.SpanStub, len(stubs))}
	for _, stub := range stubs {
		set.byID[stub.SpanContext.SpanID()] = stub
	}
	return set
}

func (s *spanSet) named(name string) []tracetest.SpanStub {
	var out []tracetest.SpanStub
	for _, stub := range s.stubs {
		if stub.Name == name {
			out = append(out, stub)
		}
	}
	return out
}

func (s *spanSet) namedInTrace(name, traceID string) []tracetest.SpanStub {
	var out []tracetest.SpanStub
	for _, stub := range s.named(name) {
		if stub.SpanContext.TraceID().String() == traceID {
			out = append(out, stub)
		}
	}
	return out
}

func spanAttr(stub tracetest.SpanStub, key string) (string, bool) {
	for _, item := range stub.Attributes {
		if string(item.Key) == key {
			return item.Value.AsString(), true
		}
	}
	return "", false
}

func spanIntAttr(stub tracetest.SpanStub, key string) (int64, bool) {
	for _, item := range stub.Attributes {
		if string(item.Key) == key {
			return item.Value.AsInt64(), true
		}
	}
	return 0, false
}

func spanResourceAttr(stub tracetest.SpanStub, key string) (string, bool) {
	if stub.Resource == nil {
		return "", false
	}
	for _, item := range stub.Resource.Attributes() {
		if string(item.Key) == key {
			return item.Value.AsString(), true
		}
	}
	return "", false
}

// TestV2LiveOneTracePerHookPath drives one Alertmanager hook end to end through
// the real role composition (ingress, host, effector:youtrack) with the shipped
// link and ticket definitions, an in-memory span exporter and a JSON log
// capture. It asserts OBS-3 (one trace over the whole hook path with the
// ingress -> stage -> link -> ticket -> effector -> result chain), the OBS-6
// span names, kinds and attributes of the production paths, the OBS-7 trace
// ids in host and effector log records, the OBS-1 resource attributes, and
// that work not caused by the hook (aegis.host.started) starts its own root.
func TestV2LiveOneTracePerHookPath(t *testing.T) {
	var created atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ytToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case r.URL.Path == "/api/admin/projects/OPS/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Aegis ID"}}]`)
		case r.URL.Path == "/api/admin/projects/OPS":
			_, _ = io.WriteString(w, `{"id":"project-1"}`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodGet:
			_, _ = io.WriteString(w, `[]`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodPost:
			created.Add(1)
			_, _ = io.WriteString(w, `{"id":"1","idReadable":"OPS-1"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	// The shipped aggregate module is a declared target of ticket, and the
	// grafana effector is a declared target of aggregate; the host's target
	// gate unblocks the ticket consumers only when both resolve. Grafana is
	// never called on this hook path, so an unreachable upstream suffices.
	grafanaUpstream := httptest.NewServer(http.NotFoundHandler())
	defer grafanaUpstream.Close()
	server := testnats.Start(t)
	definitionsDir := copyShippedProcessSet(t, "link", "ticket", "aggregate")
	// The shipped ticket settings ("fields": {}) run as shipped: YTE-8 makes
	// the fields argument optional, so a create carries only the Aegis ID
	// marker field.
	cfg := roleTestConfig(t, server.URL(), definitionsDir)
	cfg.Telemetry = config.TelemetryConfig{Exporter: "otlp", Protocol: "grpc", SampleRatio: 1, ServiceName: "aegis"}
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	cfg.Effectors = map[string]*config.EffectorConfig{
		"grafana": {Target: "grafana", Grafana: &config.GrafanaConfig{BaseURL: grafanaUpstream.URL, Token: "test-grafana-token-not-secret"}},
	}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	observer := &liveTraceObserver{}
	if err := checkConn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "trace-live-observer", Subject: "aegis.>"}, func(_ context.Context, message bus.Message) error {
		observer.add(message)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	exporter := &recordingExporter{}
	productionTelemetry := v2RoleTelemetry
	v2RoleTelemetry = func(ctx context.Context, opts telemetry.Options) (*telemetry.Telemetry, error) {
		return telemetry.NewWithExporter(ctx, opts, exporter)
	}
	t.Cleanup(func() { v2RoleTelemetry = productionTelemetry })
	var output lockedBuf
	logger := newTraceRigLogger(&output)
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	roles := []config.Role{config.RoleIngress, config.RoleHost, config.EffectorRole("youtrack"), config.EffectorRole("grafana")}
	go func() { result <- runV2Roles(ctx, cfg, roles, logger) }()
	hook := waitAdminAddress(t, &output, "ingress", result)
	admin := waitAdminAddress(t, &output, "admin", result)
	readyResponse := getEventually(t, "http://"+admin+"/readyz")
	readyResponse.Body.Close()
	if readyResponse.StatusCode != http.StatusOK {
		t.Fatalf("trace rig readyz status = %d", readyResponse.StatusCode)
	}
	const traceID = "abcdef0123456789abcdef0123456789"
	body := `{"externalURL":"http://am.example","alerts":[` +
		`{"status":"firing","labels":{"alertname":"AegisTrace","severity":"critical","instance":"a"},"startsAt":"2026-11-24T00:00:00.000Z"},` +
		`{"status":"firing","labels":{"alertname":"AegisTrace","severity":"warning","instance":"b"},"startsAt":"2026-11-24T00:00:00.000Z"}]}`
	request, err := http.NewRequest(http.MethodPost, "http://"+hook+"/v1/alertmanager", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("traceparent", "00-"+traceID+"-0123456789abcdef-01")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("trace rig hook status = %d", response.StatusCode)
	}
	deadline := time.Now().Add(25 * time.Second)
	for !ticketRecordOpen(checkConn.Data()) && time.Now().Before(deadline) {
		select {
		case err := <-result:
			t.Fatalf("role process ended early: %v; data=%s output=%s", err, dumpCmdStore(checkConn.Data(), ""), output.String())
		default:
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !ticketRecordOpen(checkConn.Data()) {
		t.Fatalf("shipped link and ticket definitions did not reach the open ticket state; data=%s output=%s",
			dumpCmdStore(checkConn.Data(), ""), output.String())
	}
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	spans := newSpanSet(exporter.snapshot())
	if len(spans.stubs) == 0 {
		t.Fatal("no spans were exported by the role composition")
	}
	if created.Load() != 1 {
		t.Fatalf("YouTrack create calls = %d, want exactly one", created.Load())
	}
	// mustSpan returns the single span of name inside the hook trace; a missing
	// or duplicated span fails the subtest that asked for it.
	mustSpan := func(t *testing.T, name string) tracetest.SpanStub {
		t.Helper()
		found := spans.namedInTrace(name, traceID)
		if len(found) != 1 {
			t.Fatalf("%s spans in hook trace = %d, want exactly one", name, len(found))
		}
		return found[0]
	}

	t.Run("OBS-3 one trace over the full hook path", func(t *testing.T) {
		ingressSpan := mustSpan(t, "ingress.receive")
		hookPublish := mustSpan(t, "bus.publish aegis.in.alertmanager.notification")
		stageSpan := mustSpan(t, "stage.ingest")
		// The head of the path is direct parentage: the hook publication is a
		// child of the ingress span, the stage span is a child of the hook
		// publication, and the alert publications are children of the stage
		// span. Across the later bus hops the delivery context carries a fresh
		// span id of the same trace (bus.NewTraceContext), so the link,
		// ticket, effector and result hops are chained by the shared trace id.
		if hookPublish.Parent.SpanID() != ingressSpan.SpanContext.SpanID() {
			t.Errorf("the hook publication is not a child of the ingress span: parent %v", hookPublish.Parent)
		}
		if stageSpan.Parent.SpanID() != hookPublish.SpanContext.SpanID() {
			t.Errorf("stage.ingest is not a child of the hook publication: parent %v", stageSpan.Parent)
		}
		alertPublishes := spans.namedInTrace("bus.publish aegis.alert", traceID)
		if len(alertPublishes) != 2 {
			t.Fatalf("alert publications = %d, want one per alert", len(alertPublishes))
		}
		for _, stub := range alertPublishes {
			if stub.Parent.SpanID() != stageSpan.SpanContext.SpanID() {
				t.Errorf("bus.publish aegis.alert is not a child of stage.ingest: parent %v", stub.Parent)
			}
		}
		linkSpans := spans.namedInTrace("proc.transition link", traceID)
		if len(linkSpans) < 2 {
			t.Fatalf("proc.transition link spans in trace = %d, want at least the two alert transitions", len(linkSpans))
		}
		ticketStarts, resultHandling, attachHandling := 0, 0, 0
		for _, stub := range spans.namedInTrace("proc.transition ticket", traceID) {
			entry, _ := spanAttr(stub, "aegis.entry")
			destination, _ := spanAttr(stub, "messaging.destination.name")
			switch {
			case entry == "start":
				ticketStarts++
			case entry == "result" && destination == "aegis.res.ticket":
				resultHandling++
			case entry == "signal" && destination == "aegis.sig.ticket":
				attachHandling++
			}
		}
		if ticketStarts < 1 {
			t.Error("no ticket start transition in the hook trace")
		}
		if resultHandling < 1 {
			t.Error("no ticket result-handling transition in the hook trace")
		}
		if attachHandling < 1 {
			t.Error("no ticket attach-signal transition was recorded in the hook trace")
		}
		if len(spans.namedInTrace("effector.execute youtrack.create_issue", traceID)) != 1 {
			t.Errorf("effector.execute spans in trace = %d, want exactly one successful execution", len(spans.namedInTrace("effector.execute youtrack.create_issue", traceID)))
		}
		for _, stub := range spans.stubs {
			if stub.SpanContext.TraceID().String() != traceID {
				continue
			}
			if !stub.Parent.SpanID().IsValid() || stub.Parent.TraceID().String() != traceID {
				t.Errorf("span %s is parented outside the hook trace: %v", stub.Name, stub.Parent)
			}
		}
	})

	t.Run("OBS-3 hook path spans recorded", func(t *testing.T) {
		for _, name := range []string{
			"ingress.receive", "stage.ingest", "proc.transition link", "proc.transition ticket",
			"effector.execute youtrack.create_issue",
		} {
			if len(spans.namedInTrace(name, traceID)) == 0 {
				t.Errorf("no %s span in the hook trace", name)
			}
		}
	})

	t.Run("OBS-3 work not caused by the hook roots its own trace", func(t *testing.T) {
		started := spans.named("bus.publish aegis.host.started")
		if len(started) == 0 {
			t.Fatal("the host start publication produced no span")
		}
		for _, stub := range started {
			if stub.SpanContext.TraceID().String() == traceID {
				t.Errorf("aegis.host.started joined the hook trace %s", traceID)
			}
			if stub.Parent.SpanID().IsValid() {
				t.Errorf("aegis.host.started is not a root span: parent %v", stub.Parent)
			}
		}
	})

	t.Run("OBS-6 span names kinds and attributes", func(t *testing.T) {
		ingress := mustSpan(t, "ingress.receive")
		if ingress.SpanKind != oteltrace.SpanKindServer {
			t.Errorf("ingress.receive kind = %v, want SERVER", ingress.SpanKind)
		}
		stage := mustSpan(t, "stage.ingest")
		if stage.SpanKind != oteltrace.SpanKindConsumer {
			t.Errorf("stage.ingest kind = %v, want CONSUMER", stage.SpanKind)
		}
		if system, _ := spanAttr(stage, "messaging.system"); system != "nats" {
			t.Errorf("stage.ingest messaging.system = %q, want nats", system)
		}
		for _, subject := range []string{
			"aegis.in.alertmanager.notification", "aegis.alert", "aegis.link",
			"aegis.cmd.youtrack.create_issue", "aegis.res.ticket",
		} {
			published := spans.namedInTrace("bus.publish "+subject, traceID)
			if len(published) == 0 {
				t.Errorf("no bus.publish %s span in the hook trace", subject)
				continue
			}
			for _, stub := range published {
				if stub.SpanKind != oteltrace.SpanKindProducer {
					t.Errorf("bus.publish %s kind = %v, want PRODUCER", subject, stub.SpanKind)
				}
				for key, want := range map[string]string{
					"messaging.system":           "nats",
					"messaging.destination.name": subject,
				} {
					if got, _ := spanAttr(stub, key); got != want {
						t.Errorf("bus.publish %s %s = %q, want %q", subject, key, got, want)
					}
				}
				if id, _ := spanAttr(stub, "messaging.message.id"); id == "" {
					t.Errorf("bus.publish %s has no messaging.message.id", subject)
				}
			}
		}
		for _, stub := range spans.namedInTrace("proc.transition link", traceID) {
			if stub.SpanKind != oteltrace.SpanKindConsumer {
				t.Errorf("proc.transition link kind = %v, want CONSUMER", stub.SpanKind)
			}
			if typ, _ := spanAttr(stub, "aegis.type"); typ != "link" {
				t.Errorf("proc.transition link aegis.type = %q, want link", typ)
			}
			if entry, _ := spanAttr(stub, "aegis.entry"); entry == "" {
				t.Errorf("proc.transition link span has no aegis.entry")
			}
			if outcome, _ := spanAttr(stub, "aegis.outcome"); outcome == "" {
				t.Errorf("proc.transition link (entry %q) has no aegis.outcome", spanAttrOr(stub, "aegis.entry"))
			}
		}
		execute := mustSpan(t, "effector.execute youtrack.create_issue")
		if execute.SpanKind != oteltrace.SpanKindConsumer {
			t.Errorf("effector.execute kind = %v, want CONSUMER", execute.SpanKind)
		}
		for key, want := range map[string]string{
			"aegis.target": "youtrack", "aegis.op": "create_issue", "aegis.outcome": "ok",
		} {
			if got, _ := spanAttr(execute, key); got != want {
				t.Errorf("effector.execute %s = %q, want %q", key, got, want)
			}
		}
		if cmdID, _ := spanAttr(execute, "aegis.cmd_id"); cmdID == "" {
			t.Error("effector.execute has no aegis.cmd_id")
		}
		limiterSpans := spans.namedInTrace("limiter.acquire youtrack", traceID)
		if len(limiterSpans) == 0 {
			t.Fatal("no limiter.acquire youtrack span was recorded from the youtrack command path")
		}
		for _, stub := range limiterSpans {
			if stub.SpanKind != oteltrace.SpanKindInternal {
				t.Errorf("limiter.acquire kind = %v, want INTERNAL", stub.SpanKind)
			}
			if target, _ := spanAttr(stub, "aegis.target"); target != "youtrack" {
				t.Errorf("limiter.acquire aegis.target = %q, want youtrack", target)
			}
		}
		upstreamSpans := spans.namedInTrace("upstream youtrack.create_issue", traceID)
		if len(upstreamSpans) == 0 {
			t.Fatal("no upstream youtrack.create_issue span was recorded from the create call")
		}
		for _, stub := range upstreamSpans {
			if stub.SpanKind != oteltrace.SpanKindClient {
				t.Errorf("upstream kind = %v, want CLIENT", stub.SpanKind)
			}
			if !stub.EndTime.After(stub.StartTime) {
				t.Errorf("upstream span has no duration")
			}
			for key, want := range map[string]string{"aegis.target": "youtrack", "aegis.op": "create_issue", "aegis.outcome": "ok"} {
				if got, _ := spanAttr(stub, key); got != want {
					t.Errorf("upstream %s = %q, want %q", key, got, want)
				}
			}
			status, ok := spanIntAttr(stub, "http.response.status_code")
			if !ok || status != 200 {
				t.Errorf("upstream http.response.status_code = %d (found %t), want 200", status, ok)
			}
			for _, item := range stub.Attributes {
				if strings.Contains(item.Value.AsString(), ytToken) {
					t.Errorf("upstream span attribute %s exposes the token", item.Key)
				}
			}
		}
	})

	t.Run("OBS-1 resource attributes per role", func(t *testing.T) {
		firstOf := func(name string) tracetest.SpanStub {
			found := spans.namedInTrace(name, traceID)
			if len(found) == 0 {
				t.Fatalf("no %s span in the hook trace", name)
			}
			return found[0]
		}
		for _, stub := range []tracetest.SpanStub{
			mustSpan(t, "ingress.receive"),
			firstOf("proc.transition link"),
			mustSpan(t, "effector.execute youtrack.create_issue"),
		} {
			for key, want := range map[string]string{
				"service.name": "aegis", "service.version": buildVersion,
			} {
				if got, _ := spanResourceAttr(stub, key); got != want {
					t.Errorf("%s resource %s = %q, want %q", stub.Name, key, got, want)
				}
			}
			if instance, _ := spanResourceAttr(stub, "service.instance.id"); instance == "" {
				t.Errorf("%s resource has no service.instance.id", stub.Name)
			}
		}
		kindOf := func(name string) string {
			stub := firstOf(name)
			kind, _ := spanResourceAttr(stub, "aegis.kind")
			return kind
		}
		for name, want := range map[string]string{
			"ingress.receive":                        "ingress",
			"proc.transition link":                   "host",
			"effector.execute youtrack.create_issue": "effector",
		} {
			if got := kindOf(name); got != want {
				t.Errorf("%s resource aegis.kind = %q, want %q", name, got, want)
			}
		}
	})

	t.Run("OBS-7 trace ids in production log records", func(t *testing.T) {
		records := parseJSONLogLines(t, output.String())
		var hostLine, effectorLine map[string]any
		for _, record := range records {
			if hostLine == nil && record["msg"] == "process started" && record["type"] == "link" {
				hostLine = record
			}
			if effectorLine == nil && record["msg"] == "effect done" && record["target"] == "youtrack" && record["op"] == "create_issue" {
				effectorLine = record
			}
		}
		if hostLine == nil {
			t.Fatalf("no host process-started record was logged: %s", output.String())
		}
		if hostLine["trace_id"] != traceID {
			t.Errorf("host log trace_id = %v, want the hook trace %s", hostLine["trace_id"], traceID)
		}
		pid, _ := hostLine["pid"].(string)
		matched := false
		for _, stub := range spans.namedInTrace("proc.transition link", traceID) {
			spanPID, _ := spanAttr(stub, "aegis.pid")
			if spanPID == pid && hostLine["span_id"] == stub.SpanContext.SpanID().String() {
				matched = true
			}
		}
		if !matched {
			t.Errorf("host log span_id %v does not match the proc.transition span of pid %q", hostLine["span_id"], pid)
		}
		if effectorLine == nil {
			t.Fatalf("no effector effect-done record was logged: %s", output.String())
		}
		if effectorLine["trace_id"] != traceID {
			t.Errorf("effector log trace_id = %v, want the hook trace %s", effectorLine["trace_id"], traceID)
		}
		cmdID, _ := effectorLine["cmd_id"].(string)
		spanMatched := false
		for _, stub := range spans.namedInTrace("effector.execute youtrack.create_issue", traceID) {
			spanCmd, _ := spanAttr(stub, "aegis.cmd_id")
			if spanCmd == cmdID && effectorLine["span_id"] == stub.SpanContext.SpanID().String() {
				spanMatched = true
			}
		}
		if !spanMatched {
			t.Errorf("effector log span_id %v does not match the effector.execute span of cmd %q", effectorLine["span_id"], cmdID)
		}
	})

	t.Run("OBS-4 hook trace carried in NATS headers", func(t *testing.T) {
		for _, subject := range []string{"aegis.in.alertmanager.notification", "aegis.alert", "aegis.cmd.youtrack.create_issue", "aegis.res.ticket"} {
			entry, ok := observer.find(subject)
			if !ok {
				t.Errorf("no %s message was observed", subject)
				continue
			}
			if entry.traceID != traceID {
				t.Errorf("%s message trace = %s, want %s", subject, entry.traceID, traceID)
			}
		}
	})
}

func spanAttrOr(stub tracetest.SpanStub, key string) string {
	value, _ := spanAttr(stub, key)
	return value
}

func newTraceRigLogger(output *lockedBuf) *slog.Logger {
	return slog.New(slog.NewJSONHandler(output, nil))
}

// ticketRecordOpen reports whether a shipped ticket record reached its open
// state, which happens only after the create result and the attach signal of
// the full hook path were handled. The shipped definitions store their process
// records in the data bucket under tkr.<link hash>.<episode>.
func ticketRecordOpen(data store.Store) bool {
	entries, err := store.List(context.Background(), data, "tkr.")
	if err != nil {
		return false
	}
	for _, entry := range entries {
		var record effectrt.Record
		if json.Unmarshal(entry.Value, &record) != nil {
			continue
		}
		if record.State == "open" {
			return true
		}
	}
	return false
}

func parseJSONLogLines(t *testing.T, output string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		records = append(records, record)
	}
	return records
}

// TestV2LiveIngressWritesNoKVStore proves the HST-8 THEN that was still
// unasserted for the combined-role process: the ingress role works exactly as
// across separate processes and never opens a KV or Object Store bucket. The
// stream and the stage consumer the ingress role checks for are seeded with a
// plain NATS client, so every store the process itself could open would appear
// in the server-side stream list as a KV_ or O_ backing stream.
func TestV2LiveIngressWritesNoKVStore(t *testing.T) {
	server := testnats.Start(t)
	seedIngressInfrastructure(t, server)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.RoleIngress}, logger) }()
	hook := waitAdminAddress(t, &output, "ingress", result)
	request, err := http.NewRequest(http.MethodPost, "http://"+hook+"/v1/alertmanager", strings.NewReader(`{"alerts":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("ingress hook status = %d", response.StatusCode)
	}
	waitCondition(t, 5*time.Second, func() bool {
		var info testnats.StreamInfo
		return server.JS("STREAM.INFO.AEGIS", nil, &info) == nil && info.State.LastSeq > 0
	}, "ingress did not publish the hook notification")
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	names, err := listServerStreamNames(t, server)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if name != "AEGIS" {
			t.Fatalf("the ingress-only process left the stream %q beside AEGIS; a KV or Object Store bucket was opened", name)
		}
	}
	if len(names) != 1 {
		t.Fatalf("streams after an ingress-only process = %v, want only AEGIS", names)
	}
}

// seedIngressInfrastructure creates the AEGIS stream and the stage-ingest
// consumer with a plain NATS client, mirroring the configuration natsx expects,
// without opening any aegis KV bucket.
func seedIngressInfrastructure(t *testing.T, server *testnats.Server) {
	t.Helper()
	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	manager, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := manager.CreateStream(ctx, jetstream.StreamConfig{
		Name:       "AEGIS",
		Subjects:   []string{"aegis.>"},
		Storage:    jetstream.FileStorage,
		MaxAge:     30 * 24 * time.Hour,
		MaxBytes:   6 << 30,
		Discard:    jetstream.DiscardNew,
		Duplicates: 10 * time.Minute,
		Replicas:   1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.CreateConsumer(ctx, "AEGIS", jetstream.ConsumerConfig{
		Durable:       "stage-ingest",
		FilterSubject: "aegis.in.alertmanager.notification",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		MaxDeliver:    -1,
		MaxAckPending: 32,
		DeliverPolicy: jetstream.DeliverNewPolicy,
	}); err != nil {
		t.Fatal(err)
	}
}

// listServerStreamNames asks the NATS server which streams exist. KV and Object
// Store buckets are backing streams named KV_<bucket> and O_<bucket>, so the
// server-side list is the honest witness of which role opened a bucket.
func listServerStreamNames(t *testing.T, server *testnats.Server) ([]string, error) {
	t.Helper()
	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		return nil, err
	}
	defer nc.Close()
	manager, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lister := manager.ListStreams(ctx)
	names := make([]string, 0, 4)
	for info := range lister.Info() {
		names = append(names, info.Config.Name)
	}
	if err := lister.Err(); err != nil {
		return nil, err
	}
	return names, nil
}
