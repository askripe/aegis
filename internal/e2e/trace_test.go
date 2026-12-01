package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/ingest"
	"github.com/askripe/aegis/internal/ingress"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

type traceEntry struct {
	subject     string
	traceID     string
	traceparent string
	data        string
}

type traceLog struct {
	mu      sync.Mutex
	entries []traceEntry
}

func (l *traceLog) add(message bus.Message) {
	trace := bus.TraceFromMessage(message)
	l.mu.Lock()
	l.entries = append(l.entries, traceEntry{subject: message.Subject(), traceID: trace.TraceID(), traceparent: trace.Traceparent, data: string(message.Data())})
	l.mu.Unlock()
}

func (l *traceLog) snapshot() []traceEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]traceEntry(nil), l.entries...)
}

func (l *traceLog) count(subject string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	count := 0
	for _, entry := range l.entries {
		if entry.subject == subject {
			count++
		}
	}
	return count
}

func runtimePublisher(publisher bus.V2) effectrt.Publisher {
	return effectrt.PublisherFunc(func(ctx context.Context, publication effectrt.Publication) error {
		headers := make(map[string]string)
		trace := bus.TraceFromContext(ctx)
		for key, value := range publication.Headers {
			switch strings.ToLower(key) {
			case "traceparent":
				trace.Traceparent = value
			case "tracestate":
				trace.Tracestate = value
			case "nats-msg-id":
				// Preserve the identity in the pending record, not as a user header.
			default:
				headers[key] = value
			}
		}
		_, err := publisher.PublishMessage(ctx, bus.Publication{
			Subject: publication.Subject, MsgID: publication.MsgID, Data: publication.Data,
			Headers: headers, Trace: trace,
		})
		return err
	})
}

type effectorTracePublisher struct{ publisher bus.V2 }

func (p effectorTracePublisher) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	result, err := p.publisher.PublishMessage(ctx, bus.Publication{Subject: subject, MsgID: msgID, Data: data, Trace: bus.TraceFromContext(ctx)})
	return result.Sequence, err
}

func groupDefinitions(t *testing.T) *effectrt.LoadResult {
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
	for _, name := range []string{"aggregate", "link", "ticket"} {
		copyTestFile(t, filepath.Join(root, "procedures", "processes", name+".yaml"), filepath.Join(dir, "processes", name+".yaml"))
	}
	for _, settingsName := range []string{"aggregate", "linking", "ticket"} {
		copyTestFile(t, filepath.Join(root, "procedures", "settings", settingsName+".yaml"), filepath.Join(dir, "settings", settingsName+".yaml"))
	}
	for _, name := range []string{"linking.schema.json", "ticket.schema.json"} {
		if err := os.WriteFile(filepath.Join(dir, "settings", name), []byte(`{"type":"object"}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	loaded, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"link", "ticket", "aggregate"} {
		if reason, disabled := loaded.Disabled[name]; disabled {
			t.Fatalf("%s disabled: %s", name, reason)
		}
	}
	return loaded
}

func copyTestFile(t *testing.T, source, destination string) {
	t.Helper()
	data, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(destination, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func deliverRuntime(ctx context.Context, engine *effectrt.Engine, processType string, message bus.Message) error {
	data := message.Data()
	trace := bus.NewTraceContext(bus.TraceFromMessage(message))
	ctx = bus.ContextWithTrace(ctx, trace)
	headers := map[string]string{"traceparent": trace.Traceparent}
	if trace.Tracestate != "" {
		headers["tracestate"] = trace.Tracestate
	}
	return engine.Handle(ctx, effectrt.Delivery{
		Type: processType, Subject: message.Subject(), Data: data, Seq: message.Seq(),
		NumDelivered: int(message.NumDelivered()), StreamTime: time.Now().UTC(), Headers: headers,
	})
}

type successfulCreate struct {
	mu     sync.Mutex
	writes int
}

func (s *successfulCreate) Execute(context.Context, effector.Request) effector.AttemptResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	return effector.AttemptResult{Output: map[string]any{"outcome": "ok", "issue": fmt.Sprintf("OPS-%d", s.writes)}}
}
func (s *successfulCreate) Reconcile(context.Context, effector.Request) effector.ReconcileResult {
	return effector.ReconcileResult{Failure: effector.Failure(effector.ClassPermanent, effector.CodeOperationFailed)}
}
func (s *successfulCreate) count() int { s.mu.Lock(); defer s.mu.Unlock(); return s.writes }

func traceDefinitions(t *testing.T) *effectrt.LoadResult {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "settings"), 0o700); err != nil {
		t.Fatal(err)
	}
	yaml := `kind: process
name: writer
initial: creating
start:
  - subject: aegis.alert
    key: 'event.data.record + ":" + string(event.data.alert)'
targets: [youtrack.create_issue]
max_slots: 1
states:
  creating: {}
  done:
    terminal: true
transitions:
  start: '{"state":"creating","data":{},"calls":[{"slot":"create","target":"youtrack.create_issue","args":{"project":"OPS","summary":"trace","description":"trace","marker":"aegis2i" + sha256(event.data.record + ":" + string(event.data.alert)) + "e42"},"timeout":duration("1m")}]}'
  result: 'slot == "create" && result.status == "ok" ? {"state":"done","data":{},"result":{"outcome":"accepted"}} : {"state":"done","data":{},"result":{"outcome":"failed"}}'
`
	if err := os.WriteFile(filepath.Join(dir, "processes", "writer.yaml"), []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if reason, disabled := loaded.Disabled["writer"]; disabled {
		t.Fatalf("writer disabled: %s", reason)
	}
	return loaded
}

func TestTask93OneTraceFullHookPath(t *testing.T) {
	loaded := traceDefinitions(t)
	server := testnats.Start(t)
	conn := openE2EHost(t, server.URL(), 1)
	proc, err := conn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	halts := effectrt.NewHaltSet()
	publisher := runtimePublisher(conn.BusV2())
	scheduler := SchedulerFuncs{
		ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
		CancelFunc: func(context.Context, string) error { return nil },
	}
	resolver := ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
		return effectrt.TargetResolution{Status: "available"}, nil
	})
	engine, err := effectrt.New(loaded.Definitions["writer"], effectrt.Dependencies{
		Proc: proc, Data: conn.Data(), Catalog: catalog, Publisher: publisher, Scheduler: scheduler,
		Resolver: resolver, Modules: loaded.Definitions, Halts: halts,
		Logger: slog.New(slog.DiscardHandler), Group: effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	log := &traceLog{}
	if err := conn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "trace-observer", Subject: "aegis.>", MaxAckPending: 256, Concurrency: 4}, func(_ context.Context, message bus.Message) error {
		log.add(message)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := conn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "trace-writer-alerts", Subject: "aegis.alert"}, func(ctx context.Context, message bus.Message) error {
		return deliverRuntime(ctx, engine, "writer", message)
	}); err != nil {
		t.Fatal(err)
	}
	if err := conn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "trace-writer-results", Subject: "aegis.res.writer"}, func(ctx context.Context, message bus.Message) error {
		return deliverRuntime(ctx, engine, "writer", message)
	}); err != nil {
		t.Fatal(err)
	}
	create := &successfulCreate{}
	effects, err := conn.Store(store.KindEffects)
	if err != nil {
		t.Fatal(err)
	}
	manifest := effector.OperationManifest{
		Class: effector.WriteNonIdempotent, ArgsSchema: map[string]any{"type": "object"}, Outcomes: []string{"ok"},
		Limits:    effector.Limits{Concurrency: 1, MaxInFlight: 4, AttemptTimeout: time.Second, MaxAttempts: 5, Backoff: time.Millisecond, BackoffMax: time.Millisecond, RepeatMax: 1},
		Reconcile: &effector.ReconcileSpec{Grace: time.Millisecond},
	}
	processor, err := effector.NewProcessor("youtrack", "create_issue", manifest, create, effects, effectorTracePublisher{conn.BusV2()}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "trace-effector-create", Subject: "aegis.cmd.youtrack.create_issue", MaxAckPending: 4, Concurrency: 2}, func(ctx context.Context, message bus.Message) error {
		trace := bus.NewTraceContext(bus.TraceFromMessage(message))
		ctx = bus.ContextWithTrace(ctx, trace)
		return processor.Handle(ctx, &testDelivery{data: message.Data(), seq: message.Seq(), delivered: message.NumDelivered()})
	}); err != nil {
		t.Fatal(err)
	}
	stage, err := ingest.New(conn.Records(), conn.Data(), conn.StreamPublisher(), ingest.Options{SubjectPrefix: "aegis.", ConsumerName: "stage-ingest", Concurrency: 1}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	// The host's consumer driver joins the durable with the spec cmd/aegis
	// passes as host.Options.Ingest.
	stageConsumer := stage.Consumer()
	if err := host.NewEffectConsumerDriver(nil, "AEGIS", conn.Bus(), nil, nil).Start(context.Background(), stageConsumer.Spec, stageConsumer.Handler); err != nil {
		t.Fatal(err)
	}
	ingressServer, err := ingress.New(conn.BusV2(), ingress.Options{
		InstanceID: "trace-ingress", SubjectPrefix: "aegis.",
		Sources: map[string]config.SourceConfig{"alertmanager": {AuthKind: "none", MaxBody: 1 << 20}},
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(ingressServer)
	defer httpServer.Close()
	body := []byte(`{"externalURL":"http://am.example","alerts":[{"status":"firing","labels":{"alertname":"AegisOne","severity":"critical"},"startsAt":"2026-11-24T00:00:00.000Z"},{"status":"firing","labels":{"alertname":"AegisTwo","severity":"warning"},"startsAt":"2026-11-24T00:00:00.000Z"}]}`)
	request, err := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/alertmanager", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	const traceID = "0123456789abcdef0123456789abcdef"
	request.Header.Set("traceparent", "00-"+traceID+"-0123456789abcdef-01")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	answer, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("ingress status = %d body=%s", response.StatusCode, answer)
	}
	acceptedWriters := func() int {
		entries, err := store.List(context.Background(), proc, "proc.writer.")
		if err != nil {
			return 0
		}
		accepted := 0
		for _, entry := range entries {
			var record effectrt.Record
			if err := json.Unmarshal(entry.Value, &record); err != nil {
				return 0
			}
			if record.Result["outcome"] == "accepted" {
				accepted++
			}
		}
		return accepted
	}
	waitE2E(t, 10*time.Second, func() bool {
		return create.count() == 2 && log.count("aegis.res.writer") == 2 && acceptedWriters() == 2
	}, func() string {
		return fmt.Sprintf("full path did not finish: writes=%d committed=%d entries=%+v", create.count(), acceptedWriters(), log.snapshot())
	})
	for subject, want := range map[string]int{
		"aegis.in.alertmanager.notification": 1, "aegis.alert": 2,
		"aegis.cmd.youtrack.create_issue": 2, "aegis.res.writer": 2,
	} {
		if got := log.count(subject); got != want {
			t.Errorf("%s messages = %d, want %d", subject, got, want)
		}
	}
	spanIDs := make(map[string]bool)
	for _, entry := range log.snapshot() {
		if entry.traceID != traceID {
			t.Errorf("%s trace = %s, want %s", entry.subject, entry.traceID, traceID)
		}
		parts := strings.Split(entry.traceparent, "-")
		if len(parts) == 4 {
			spanIDs[parts[2]] = true
		}
	}
	if len(spanIDs) < 2 {
		t.Fatalf("every hop reused one span context: %+v", log.snapshot())
	}
	entries, err := store.List(context.Background(), proc, "proc.writer.")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("writer process records = %d, want two committed transitions", len(entries))
	}
	for _, entry := range entries {
		var record effectrt.Record
		if err := json.Unmarshal(entry.Value, &record); err != nil {
			t.Fatal(err)
		}
		if record.Result["outcome"] != "accepted" {
			t.Errorf("writer result %s = %+v", entry.Key, record.Result)
		}
	}
}

func dumpStore(storage store.Store, prefix string) string {
	entries, err := store.List(context.Background(), storage, prefix)
	if err != nil {
		return err.Error()
	}
	var out strings.Builder
	for _, entry := range entries {
		fmt.Fprintf(&out, "%s=%s;", entry.Key, entry.Value)
	}
	return out.String()
}

func waitE2E(t *testing.T, timeout time.Duration, condition func() bool, failure func() string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal(failure())
		}
		time.Sleep(5 * time.Millisecond)
	}
}
