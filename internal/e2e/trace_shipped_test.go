package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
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
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
	"github.com/askripe/aegis/internal/testnats"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
)

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// recordingExporter is the in-memory span exporter of the composition rigs. It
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

// uncertainCreate lands its write but loses the first answer, so the real
// processor must run its marker-search reconciliation before the final result.
type uncertainCreate struct {
	mu     sync.Mutex
	writes int
}

func (o *uncertainCreate) Execute(context.Context, effector.Request) effector.AttemptResult {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.writes++
	if o.writes == 1 {
		return effector.AttemptResult{Failure: effector.Failure(effector.ClassTransient, effector.CodeOperationFailed)}
	}
	return effector.AttemptResult{Output: map[string]any{"issue": "SRE-1"}}
}

func (o *uncertainCreate) Reconcile(context.Context, effector.Request) effector.ReconcileResult {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.writes++
	return effector.ReconcileResult{Found: true, Output: map[string]any{"issue": "SRE-1"}}
}

func (o *uncertainCreate) count() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.writes
}

// nakDelivery settles through the real consumer loop: a NAK returns an error,
// so natsx negative-acknowledges the delivery and the server redelivers it.
type nakDelivery struct {
	message bus.Message
}

func (d *nakDelivery) Data() []byte                     { return d.message.Data() }
func (d *nakDelivery) Seq() uint64                      { return d.message.Seq() }
func (d *nakDelivery) NumDelivered() uint64             { return d.message.NumDelivered() }
func (d *nakDelivery) InProgress(context.Context) error { return nil }
func (d *nakDelivery) Ack(context.Context) error        { return nil }
func (d *nakDelivery) Term(context.Context) error       { return nil }
func (d *nakDelivery) Nak(context.Context, time.Duration) error {
	return errors.New("settle: nak for redelivery")
}

type shippedSpanSet struct {
	stubs []tracetest.SpanStub
	byID  map[oteltrace.SpanID]tracetest.SpanStub
}

func newShippedSpanSet(stubs []tracetest.SpanStub) *shippedSpanSet {
	set := &shippedSpanSet{stubs: stubs, byID: make(map[oteltrace.SpanID]tracetest.SpanStub, len(stubs))}
	for _, stub := range stubs {
		set.byID[stub.SpanContext.SpanID()] = stub
	}
	return set
}

func (s *shippedSpanSet) namedInTrace(name, traceID string) []tracetest.SpanStub {
	var out []tracetest.SpanStub
	for _, stub := range s.stubs {
		if stub.Name == name && stub.SpanContext.TraceID().String() == traceID {
			out = append(out, stub)
		}
	}
	return out
}

func shippedSpanAttr(stub tracetest.SpanStub, key string) (string, bool) {
	for _, item := range stub.Attributes {
		if string(item.Key) == key {
			return item.Value.AsString(), true
		}
	}
	return "", false
}

func (s *shippedSpanSet) descendsFrom(child, ancestor tracetest.SpanStub) bool {
	parentID := child.Parent.SpanID()
	for hops := 0; parentID.IsValid() && hops < 64; hops++ {
		if parentID == ancestor.SpanContext.SpanID() {
			return true
		}
		parent, ok := s.byID[parentID]
		if !ok {
			return false
		}
		parentID = parent.Parent.SpanID()
	}
	return false
}

// registerTraceYouTrack registers a live youtrack manifest through the real
// registry agent, so BuildRuntime's resolver accepts youtrack.create_issue
// exactly as it would with a running effector role.
func registerTraceYouTrack(t *testing.T, ctx context.Context, conn *natsx.Conn) *registry.Agent {
	t.Helper()
	agent, err := registry.NewAgentFromNATS(conn, registry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	manifest := registry.Manifest{
		V: 1, Target: "youtrack", Version: "1.0.0", Instance: "youtrack-trace-instance",
		StartedAt: time.Now().UTC(), ReplicasMax: 1, Gates: map[string]string{},
		Ops: map[string]registry.Operation{
			"create_issue": {
				Class:        registry.ClassWriteNonidempotent,
				ArgsSchema:   json.RawMessage(`{"type":"object"}`),
				OutputSchema: json.RawMessage(`{"type":"object"}`),
				Outcomes:     []string{"ok"},
				Errors:       []registry.ErrorDeclaration{},
				Limits: registry.Limits{
					Concurrency: 1, MaxInFlight: 4, MaxAttempts: 5, RepeatMax: 1,
					AttemptTimeout: registry.NewDuration(30 * time.Second),
					Backoff:        registry.NewDuration(time.Millisecond),
					BackoffMax:     registry.NewDuration(time.Millisecond),
					RateKeys:       []string{},
				},
				Reconcile: &registry.Reconcile{Grace: registry.NewDuration(time.Second)},
			},
		},
	}
	if err := agent.RegisterEffector(ctx, manifest); err != nil {
		t.Fatal(err)
	}
	return agent
}

// TestTask93OneTraceFullHookPathShippedModules runs task 9.3 through the
// shipped link and ticket definitions on host.BuildRuntime with the real
// effector processor and an in-memory span exporter. One Alertmanager hook
// with two alerts of one alertname travels ingress -> stage -> link -> ticket
// -> youtrack command -> marker reconciliation -> result -> attach, and every
// recorded span of the path shares the hook trace id (OBS-3). The first
// execution loses its upstream answer, so the redelivery and the
// effector.reconcile span of OBS-6 are exercised by the production processor.
func TestTask93OneTraceFullHookPathShippedModules(t *testing.T) {
	loaded := groupDefinitions(t)
	server := testnats.Start(t)
	ctx, stopConsumers := context.WithCancel(context.Background())
	defer stopConsumers()
	exporter := &recordingExporter{}
	newTelemetry := func(kind string) *telemetry.Telemetry {
		telemetryRuntime, err := telemetry.NewWithExporter(ctx, telemetry.Options{
			Config: telemetry.Config{Exporter: "otlp", Protocol: "grpc", SampleRatio: 1, ServiceName: "aegis-e2e"},
			Kind:   kind, InstanceID: kind + "-trace-instance", Version: "2.0.0-test",
			QueueSize: 64, ExportTimeout: 2 * time.Second,
		}, exporter)
		if err != nil {
			t.Fatal(err)
		}
		return telemetryRuntime
	}
	ingressTelemetry := newTelemetry("ingress")
	hostTelemetry := newTelemetry("host")
	effectorTelemetry := newTelemetry("effector")

	hostConn := openE2EHost(t, server.URL(), 1)
	hostConn.SetTelemetry(hostTelemetry)
	effectorConn, err := natsx.OpenRole(ctx, natsx.Config{
		URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", Replicas: 1, DuplicateWindow: 10 * time.Minute, Logger: discardLogger(),
	}, natsx.RoleEffector)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(effectorConn.Close)
	effectorConn.SetTelemetry(effectorTelemetry)
	ingressConn, err := natsx.OpenRole(ctx, natsx.Config{
		URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", Replicas: 1, DuplicateWindow: 10 * time.Minute,
		IngressDedupWindow: 10 * time.Minute, Logger: discardLogger(),
	}, natsx.RoleIngress)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ingressConn.Close)
	ingressConn.SetTelemetry(ingressTelemetry)

	agent := registerTraceYouTrack(t, ctx, hostConn)
	view, err := registry.NewViewFromNATS(hostConn, registry.Config{LoadGrace: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := view.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(view.Close)
	waitE2E(t, 10*time.Second, func() bool {
		return view.Resolve("youtrack.create_issue").State == registry.Available
	}, func() string { return "the youtrack manifest never became available in the registry view" })

	proc, err := hostConn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := hostConn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	halts := effectrt.NewHaltSet()
	runtimeSet, err := host.BuildRuntime(loaded, host.RuntimeEnvironment{
		ProceduresDir: t.TempDir(), Proc: proc, Data: hostConn.Data(), Catalog: catalog,
		Bus: hostConn.BusV2(), Scheduler: SchedulerFuncs{
			ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
			CancelFunc: func(context.Context, string) error { return nil },
		},
		Registry: view, Halts: halts, Logger: discardLogger(), Telemetry: hostTelemetry,
		Instance: "host-trace-instance",
	})
	if err != nil {
		t.Fatal(err)
	}
	consumeShipped := func(name, subject, processType string) {
		engine := runtimeSet.Consumers[processType].Engine
		if engine == nil {
			t.Fatalf("no engine was built for process type %s", processType)
		}
		if err := hostConn.Bus().Consume(ctx, bus.ConsumerSpec{Name: name, Subject: subject, Concurrency: 2, MaxAckPending: 16}, func(ctx context.Context, message bus.Message) error {
			return deliverRuntime(ctx, engine, processType, message)
		}); err != nil {
			t.Fatal(err)
		}
	}
	consumeShipped("trace2-link-alerts", "aegis.alert", "link")
	consumeShipped("trace2-link-signals", "aegis.sig.link", "link")
	consumeShipped("trace2-ticket-links", "aegis.link", "ticket")
	consumeShipped("trace2-ticket-signals", "aegis.sig.ticket", "ticket")
	consumeShipped("trace2-ticket-results", "aegis.res.ticket", "ticket")

	create := &uncertainCreate{}
	effects, err := effectorConn.Store(store.KindEffects)
	if err != nil {
		t.Fatal(err)
	}
	processor, err := effector.NewProcessor("youtrack", "create_issue", effector.OperationManifest{
		Class: effector.WriteNonIdempotent, ArgsSchema: map[string]any{"type": "object"},
		Outcomes:  []string{"ok"},
		Limits:    effector.Limits{Concurrency: 1, MaxInFlight: 4, AttemptTimeout: time.Second, MaxAttempts: 5, Backoff: time.Millisecond, BackoffMax: time.Millisecond, RepeatMax: 1},
		Reconcile: &effector.ReconcileSpec{Grace: time.Millisecond},
	}, create, effects, effectorTracePublisher{effectorConn.BusV2()}, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	processor.SetTelemetry(effectorTelemetry)
	if err := effectorConn.Bus().Consume(ctx, bus.ConsumerSpec{
		Name: "trace2-effector-create", Subject: "aegis.cmd.youtrack.create_issue",
		NakDelay: 25 * time.Millisecond, MaxDeliver: 8, Concurrency: 1, MaxAckPending: 4,
	}, func(ctx context.Context, message bus.Message) error {
		trace := bus.NewTraceContext(bus.TraceFromMessage(message))
		deliveryCtx := telemetry.Restore(ctx, telemetry.Metadata{Traceparent: trace.Traceparent, Tracestate: trace.Tracestate})
		deliveryCtx = bus.ContextWithTrace(deliveryCtx, trace)
		return processor.Handle(deliveryCtx, &nakDelivery{message: message})
	}); err != nil {
		t.Fatal(err)
	}

	stage, err := ingest.New(hostConn.Records(), hostConn.Data(), hostConn.StreamPublisher(), ingest.Options{
		SubjectPrefix: "aegis.", ConsumerName: "stage-ingest", Concurrency: 1, Telemetry: hostTelemetry,
	}, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	// The host's consumer driver joins the durable with the spec cmd/aegis
	// passes as host.Options.Ingest.
	stageConsumer := stage.Consumer()
	if err := host.NewEffectConsumerDriver(nil, "AEGIS", hostConn.Bus(), nil, nil).Start(ctx, stageConsumer.Spec, stageConsumer.Handler); err != nil {
		t.Fatal(err)
	}
	ingressServer, err := ingress.New(ingressConn.BusV2(), ingress.Options{
		InstanceID: "trace-ingress-2", SubjectPrefix: "aegis.",
		Sources:   map[string]config.SourceConfig{"alertmanager": {AuthKind: "none", MaxBody: 1 << 20}},
		Telemetry: ingressTelemetry,
	}, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(ingressServer)
	defer httpServer.Close()

	const traceID = "0123456789abcdef0123456789abcdef"
	body := []byte(`{"externalURL":"http://am.example","alerts":[` +
		`{"status":"firing","labels":{"alertname":"ShippedTrace","severity":"critical","instance":"a"},"startsAt":"2026-11-24T00:00:00.000Z"},` +
		`{"status":"firing","labels":{"alertname":"ShippedTrace","severity":"warning","instance":"b"},"startsAt":"2026-11-24T00:00:00.000Z"}]}`)
	request, err := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/alertmanager", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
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
	waitE2E(t, 25*time.Second, func() bool {
		return shippedTicketOpen(hostConn.Data())
	}, func() string {
		return "the shipped ticket process did not reach the open state; writes=" + strconv.Itoa(create.count()) +
			" proc=" + dumpStore(proc, "") + " data=" + dumpStore(hostConn.Data(), "")
	})
	// The ticket opens before its result and attach transition spans end. Export
	// both before stopping consumers so telemetry shutdown cannot discard them.
	var flushErr error
	waitE2E(t, 10*time.Second, func() bool {
		flushCtx, cancelFlush := context.WithTimeout(ctx, time.Second)
		flushErr = hostTelemetry.ForceFlush(flushCtx)
		cancelFlush()
		if flushErr != nil {
			return false
		}
		resultHandling := false
		attachHandling := false
		for _, stub := range newShippedSpanSet(exporter.snapshot()).namedInTrace("proc.transition ticket", traceID) {
			entry, _ := shippedSpanAttr(stub, "aegis.entry")
			destination, _ := shippedSpanAttr(stub, "messaging.destination.name")
			if entry == "result" && destination == "aegis.res.ticket" {
				resultHandling = true
			}
			if entry == "signal" && destination == "aegis.sig.ticket" {
				attachHandling = true
			}
		}
		return resultHandling && attachHandling
	}, func() string {
		return fmt.Sprintf("ticket result-handling and attach-signal spans were not exported before shutdown: flush error=%v spans=%v", flushErr, exporter.snapshot())
	})
	stopConsumers()
	if err := agent.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	view.Close()
	for _, telemetryRuntime := range []*telemetry.Telemetry{ingressTelemetry, hostTelemetry, effectorTelemetry} {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := telemetryRuntime.Shutdown(shutdownCtx); err != nil {
			t.Errorf("telemetry shutdown: %v", err)
		}
		cancel()
	}
	spans := newShippedSpanSet(exporter.snapshot())
	if len(spans.stubs) == 0 {
		t.Fatal("no spans were recorded through the shipped modules")
	}

	t.Run("one trace id over the whole hook path", func(t *testing.T) {
		for _, name := range []string{
			"ingress.receive", "stage.ingest", "proc.transition link", "proc.transition ticket",
			"bus.publish aegis.cmd.youtrack.create_issue", "effector.execute youtrack.create_issue",
			"bus.publish aegis.res.ticket",
		} {
			if len(spans.namedInTrace(name, traceID)) == 0 {
				t.Errorf("no %s span in the hook trace", name)
			}
		}
		resultHandling := 0
		attachHandling := 0
		for _, stub := range spans.namedInTrace("proc.transition ticket", traceID) {
			entry, _ := shippedSpanAttr(stub, "aegis.entry")
			destination, _ := shippedSpanAttr(stub, "messaging.destination.name")
			if entry == "result" && destination == "aegis.res.ticket" {
				resultHandling++
			}
			if entry == "signal" && destination == "aegis.sig.ticket" {
				attachHandling++
			}
		}
		if resultHandling < 1 {
			t.Errorf("ticket result-handling transitions = %d, want at least one", resultHandling)
		}
		if attachHandling < 1 {
			t.Errorf("ticket attach-signal transitions = %d, want at least one", attachHandling)
		}
		if len(spans.namedInTrace("proc.transition link", traceID)) < 2 {
			t.Errorf("proc.transition link spans = %d, want at least the two alert transitions", len(spans.namedInTrace("proc.transition link", traceID)))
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

	t.Run("parent chain through the shipped modules", func(t *testing.T) {
		// The recorded chain at the head of the path is direct parentage:
		// the hook publication is a child of the ingress span and the stage
		// span and the alert publications are children in turn. Across the
		// later bus hops the delivery context carries a fresh span id of the
		// same trace (bus.NewTraceContext), so the link, ticket, effector and
		// result hops are chained by the shared trace id asserted above.
		ingressSpans := spans.namedInTrace("ingress.receive", traceID)
		hookPublishes := spans.namedInTrace("bus.publish aegis.in.alertmanager.notification", traceID)
		stageSpans := spans.namedInTrace("stage.ingest", traceID)
		if len(ingressSpans) != 1 || len(hookPublishes) != 1 || len(stageSpans) != 1 {
			t.Fatalf("ingress spans = %d, hook publishes = %d, stage spans = %d, want one each", len(ingressSpans), len(hookPublishes), len(stageSpans))
		}
		if hookPublishes[0].Parent.SpanID() != ingressSpans[0].SpanContext.SpanID() {
			t.Errorf("the hook publication is not a child of the ingress span: parent %v", hookPublishes[0].Parent)
		}
		if stageSpans[0].Parent.SpanID() != hookPublishes[0].SpanContext.SpanID() {
			t.Errorf("stage.ingest is not a child of the hook publication: parent %v", stageSpans[0].Parent)
		}
		alertPublishes := spans.namedInTrace("bus.publish aegis.alert", traceID)
		if len(alertPublishes) != 2 {
			t.Fatalf("alert publications = %d, want one per alert", len(alertPublishes))
		}
		for _, stub := range alertPublishes {
			if stub.Parent.SpanID() != stageSpans[0].SpanContext.SpanID() {
				t.Errorf("bus.publish aegis.alert is not a child of stage.ingest: parent %v", stub.Parent)
			}
		}
		linkSpans := spans.namedInTrace("proc.transition link", traceID)
		if len(linkSpans) < 2 {
			t.Fatalf("link transitions = %d, want at least the two alert transitions", len(linkSpans))
		}
		ticketStarts := 0
		for _, stub := range spans.namedInTrace("proc.transition ticket", traceID) {
			if entry, _ := shippedSpanAttr(stub, "aegis.entry"); entry == "start" {
				ticketStarts++
			}
		}
		if ticketStarts < 1 {
			t.Error("no ticket start transition in the hook trace")
		}
		if len(spans.namedInTrace("effector.execute youtrack.create_issue", traceID)) == 0 {
			t.Error("no effector.execute span in the hook trace")
		}
	})

	t.Run("OBS-6 effector execute and reconcile from the production processor", func(t *testing.T) {
		executeSpans := spans.namedInTrace("effector.execute youtrack.create_issue", traceID)
		if len(executeSpans) < 2 {
			t.Fatalf("effector.execute spans = %d, want the first attempt and the reconciling redelivery", len(executeSpans))
		}
		for _, stub := range executeSpans {
			if stub.SpanKind != oteltrace.SpanKindConsumer {
				t.Errorf("effector.execute kind = %v, want CONSUMER", stub.SpanKind)
			}
			if target, _ := shippedSpanAttr(stub, "aegis.target"); target != "youtrack" {
				t.Errorf("effector.execute aegis.target = %q, want youtrack", target)
			}
			if op, _ := shippedSpanAttr(stub, "aegis.op"); op != "create_issue" {
				t.Errorf("effector.execute aegis.op = %q, want create_issue", op)
			}
			if cmdID, _ := shippedSpanAttr(stub, "aegis.cmd_id"); cmdID == "" {
				t.Error("effector.execute has no aegis.cmd_id")
			}
		}
		reconcileSpans := spans.namedInTrace("effector.reconcile youtrack.create_issue", traceID)
		if len(reconcileSpans) != 1 {
			t.Fatalf("effector.reconcile spans = %d, want exactly one marker search", len(reconcileSpans))
		}
		reconcile := reconcileSpans[0]
		if reconcile.SpanKind != oteltrace.SpanKindInternal {
			t.Errorf("effector.reconcile kind = %v, want INTERNAL", reconcile.SpanKind)
		}
		if outcome, _ := shippedSpanAttr(reconcile, "aegis.outcome"); outcome != "found" {
			t.Errorf("effector.reconcile aegis.outcome = %q, want found", outcome)
		}
		if cmdID, _ := shippedSpanAttr(reconcile, "aegis.cmd_id"); cmdID == "" {
			t.Error("effector.reconcile has no aegis.cmd_id")
		}
		insideExecution := false
		for _, stub := range executeSpans {
			if spans.descendsFrom(reconcile, stub) {
				insideExecution = true
			}
		}
		if !insideExecution {
			t.Error("effector.reconcile is not inside an effector.execute span")
		}
	})

	t.Run("OBS-4 redelivery keeps the hook trace", func(t *testing.T) {
		executeSpans := spans.namedInTrace("effector.execute youtrack.create_issue", traceID)
		if len(executeSpans) < 2 {
			t.Fatalf("effector.execute spans = %d, want a redelivered execution", len(executeSpans))
		}
		for _, stub := range executeSpans {
			if stub.SpanContext.TraceID().String() != traceID {
				t.Errorf("redelivered execution left the hook trace: %s", stub.SpanContext.TraceID())
			}
		}
	})
}

// shippedTicketOpen reports whether a shipped ticket record reached its open
// state. The shipped definitions store their process records in the data
// bucket under tkr.<link hash>.<episode>, and only the create result and the
// attach signal of the full hook path move the record there.
func shippedTicketOpen(data store.Store) bool {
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
