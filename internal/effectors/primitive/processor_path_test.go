package primitive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

// operationFuncs is the primitive test package's local operation adapter.
type operationFuncs struct {
	IdentifyFunc  func(effector.Command) (effector.Identity, *effector.Error)
	ExecuteFunc   func(context.Context, effector.Request) effector.AttemptResult
	ReconcileFunc func(context.Context, effector.Request) effector.ReconcileResult
}

func (o operationFuncs) Identify(cmd effector.Command) (effector.Identity, *effector.Error) {
	if o.IdentifyFunc != nil {
		return o.IdentifyFunc(cmd)
	}
	identity := effector.Identity{}
	identity.Issue, _ = cmd.Args["issue"].(string)
	identity.Project, _ = cmd.Args["project"].(string)
	identity.Name, _ = cmd.Args["name"].(string)
	identity.Marker, _ = cmd.Args["marker"].(string)
	if identity.Issue == "" && identity.Project == "" && identity.Name == "" && identity.Marker == "" {
		identity.Derived = cmd.EffectKey
	}
	return identity, nil
}

func (o operationFuncs) Execute(ctx context.Context, request effector.Request) effector.AttemptResult {
	if o.ExecuteFunc == nil {
		return effector.AttemptResult{Failure: effector.Failure(effector.ClassPermanent, effector.CodeOperationFailed)}
	}
	return o.ExecuteFunc(ctx, request)
}

func (o operationFuncs) Reconcile(ctx context.Context, request effector.Request) effector.ReconcileResult {
	if o.ReconcileFunc == nil {
		return effector.ReconcileResult{Failure: effector.Failure(effector.ClassTransient, effector.CodeOperationFailed)}
	}
	return o.ReconcileFunc(ctx, request)
}

// processorPathTests drive the production effector processor over the real
// Grafana/Query services, mirroring the composition in cmd/aegis: one
// effector.Processor per declared operation whose handler routes into
// primitive.QueryService (cmd/aegis v2_grafana.go grafanaOperation.execute).
type processorPathTests struct {
	t        *testing.T
	requests atomic.Int32
	server   *httptest.Server
	queries  *QueryService
}

func newProcessorPathTests(t *testing.T) *processorPathTests {
	t.Helper()
	h := &processorPathTests{t: t}
	h.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// One bounded success frame; the tests assert on the request count.
		h.requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
	}))
	t.Cleanup(h.server.Close)
	grafana := &GrafanaService{HTTP: testHTTPClient(t, h.server, &testTokens{token: "grafana-secret"}, true),
		OrgID: 1, RenderScale: 1, Datasources: map[string]string{"metrics": "prom_uid"}, Blobs: newMemoryBlobs(), Gates: NewGateSet(),
		Now: func() time.Time { return testNow }}
	aliases := map[string]string{"metrics": "prom_uid"}
	templates := NewTemplateRegistry(aliases)
	if err := templates.Register(Template{ID: "enrich.lp.empty", Kind: "metrics", Datasource: "metrics", Text: "vector(1)"}); err != nil {
		t.Fatal(err)
	}
	h.queries = &QueryService{Grafana: grafana, Templates: templates}
	return h
}

// executeCommand mirrors the production grafana operation adapter: the query
// family routes into QueryService, an undeclared verb never reaches it because
// the processor refuses the op before calling its handler.
func (h *processorPathTests) executeCommand(ctx context.Context, request effector.Request) effector.AttemptResult {
	h.t.Helper()
	switch request.Command.Op {
	case "query", "query_range":
		args, err := json.Marshal(request.Command.Args)
		if err != nil {
			h.t.Fatal(err)
		}
		output, failure := h.queries.Execute(ctx, Command{CmdID: request.Command.CmdID, Corr: request.Command.Corr,
			Target: request.Command.Target, Op: request.Command.Op, Args: args,
			NotAfter: request.Command.NotAfter, Attempt: request.Attempt})
		if failure != nil {
			return effector.AttemptResult{Failure: effector.Failure(effector.ErrorClass(failure.Class), failure.Code)}
		}
		return effector.AttemptResult{Output: output}
	default:
		return effector.AttemptResult{Failure: effector.Failure(effector.ClassInvalid, effector.CodeUnknownOperation)}
	}
}

func (h *processorPathTests) newProcessor(t *testing.T, op string) (*effector.Processor, *processorEffects, *processorPublisher) {
	t.Helper()
	effects := newProcessorEffects()
	publisher := newProcessorPublisher()
	manifest := effector.OperationManifest{Class: effector.Read,
		ArgsSchema: map[string]any{"type": "object", "additionalProperties": true},
		Outcomes:   []string{"ok", "empty", "not_found"},
		Limits: effector.Limits{Concurrency: 2, MaxInFlight: 4, AttemptTimeout: 5 * time.Second,
			MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second,
			RepeatMax: 0, DeferMax: 3, LockMax: 0, RateKeys: []string{"youtrack.read"}}}
	processor, err := effector.NewProcessor("metrics", op, manifest, operationFuncs{
		ExecuteFunc: h.executeCommand,
	}, effects, publisher, slog.New(slog.NewJSONHandler(&syncBuffer{}, nil)))
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	return processor, effects, publisher
}

func (h *processorPathTests) command(t *testing.T, op string) effector.Command {
	t.Helper()
	// The identities the effect runtime derives for the call (EFR-11).
	cmdID, effectKey, err := effectrt.CommandIdentity("p1", "att.0", 1, "metrics."+op, nil)
	if err != nil {
		t.Fatal(err)
	}
	corr := "p1.att.0.1"
	return effector.Command{V: 1, Kind: "command", CmdID: cmdID, EffectKey: effectKey, Corr: corr,
		Target: "metrics", Op: op, Caller: effector.Caller{Type: "ticket", PID: "p1", Slot: "att.0", Gen: 1, Depth: 1},
		ReplyTo: "aegis.res.ticket", Args: map[string]any{},
		IssuedAt: time.Now().Add(-time.Second), NotAfter: time.Now().Add(10 * time.Minute),
		Retry: effector.Retry{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}}
}

func (h *processorPathTests) queryCommand(t *testing.T, op string) effector.Command {
	t.Helper()
	command := h.command(t, op)
	command.Args = map[string]any{"template_id": "enrich.lp.empty", "matchers": map[string]string{},
		"params": map[string]float64{}, "datasource": "metrics", "window": map[string]any{"time_ms": 1700000000123}}
	return command
}

func (h *processorPathTests) delivery(t *testing.T, command effector.Command, delivered uint64) *processorDelivery {
	t.Helper()
	encoded, err := effector.EncodeCommand(command)
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	return &processorDelivery{data: encoded, seq: 17, delivered: delivered}
}

func (h *processorPathTests) result(t *testing.T, publisher *processorPublisher, command effector.Command) effector.Result {
	t.Helper()
	messages := publisher.bySubject(command.ReplyTo)
	if len(messages) != 1 {
		t.Fatalf("got %d results on %s, want 1", len(messages), command.ReplyTo)
	}
	result, err := effector.DecodeResult([]byte(messages[0]))
	if err != nil {
		t.Fatalf("DecodeResult: %v: %s", err, messages[0])
	}
	if result.CmdID != command.CmdID || result.Corr != command.Corr {
		t.Fatalf("result envelope cmd_id=%s corr=%s, want %s/%s", result.CmdID, result.Corr, command.CmdID, command.Corr)
	}
	return result
}

func requireResultStatus(t *testing.T, result effector.Result, status effector.Status, class effector.ErrorClass, code string) {
	t.Helper()
	if result.Status != status {
		t.Fatalf("status %s, want %s; error %#v", result.Status, status, result.Error)
	}
	if status != effector.StatusOK {
		if result.Error == nil || result.Error.Class != class || result.Error.Code != code {
			t.Fatalf("error %#v, want %s/%s", result.Error, class, code)
		}
		if result.Output != nil {
			t.Fatalf("non-ok output is non-null")
		}
	} else if result.Error != nil {
		t.Fatalf("ok error %#v", result.Error)
	}
}

// TestPRIM_1_GrafanaEffectorProcessorClosedSet is the production-path unknown
// operation check for a Grafana/query effector processor (F-210): a command
// whose op the manifest does not declare finishes with the unknown_operation
// failure before any handler or upstream code runs.
func TestPRIM_1_GrafanaEffectorProcessorClosedSet(t *testing.T) {
	h := newProcessorPathTests(t)
	t.Run("Unknown operation", func(t *testing.T) {
		processor, _, publisher := h.newProcessor(t, "query")
		// delete_dashboard is not declared by the manifest; the query op's
		// processor never hands such a command to the Grafana service.
		command := h.command(t, "delete_dashboard")
		delivery := h.delivery(t, command, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		requireResultStatus(t, h.result(t, publisher, command), effector.StatusFailed, effector.ClassInvalid, effector.CodeUnknownOperation)
		if h.requests.Load() != 0 {
			t.Fatalf("upstream requests = %d", h.requests.Load())
		}
		if _, term, _ := delivery.state(); term != 1 {
			t.Fatal("failed result was not terminated")
		}
	})

	t.Run("Manifest declares the verb", func(t *testing.T) {
		processor, _, publisher := h.newProcessor(t, "query")
		command := h.queryCommand(t, "query")
		delivery := h.delivery(t, command, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		result := h.result(t, publisher, command)
		if result.Status != effector.StatusOK || result.Output["outcome"] != "empty" {
			t.Fatalf("declared verb result = %#v", result)
		}
		if h.requests.Load() == 0 {
			t.Fatal("declared verb did not reach the upstream")
		}
	})
}

// TestPRIM_2_CommandAndResultEnvelopes covers PRIM-2 on the production
// processor path: expiry before any operation work, and the result envelope
// carrying cmd_id/corr with the operation outcome in its output.
func TestPRIM_2_CommandAndResultEnvelopes(t *testing.T) {
	h := newProcessorPathTests(t)

	t.Run("Not after passed", func(t *testing.T) {
		processor, _, publisher := h.newProcessor(t, "query")
		command := h.queryCommand(t, "query")
		command.NotAfter = time.Now().Add(-time.Nanosecond)
		delivery := h.delivery(t, command, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		requireResultStatus(t, h.result(t, publisher, command), effector.StatusExpired, effector.ClassExpired, effector.CodeExpired)
		if h.requests.Load() != 0 {
			t.Fatal("expired command reached operation")
		}
	})

	t.Run("Data outcome in output", func(t *testing.T) {
		processor, _, publisher := h.newProcessor(t, "query")
		command := h.queryCommand(t, "query")
		delivery := h.delivery(t, command, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		result := h.result(t, publisher, command)
		if result.Status != effector.StatusOK || result.Output["outcome"] != "empty" {
			t.Fatalf("result = %#v", result)
		}
	})
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

// slogForPrimitive is the silent JSON logger of the processor path tests.
func slogForPrimitive() *slog.Logger {
	return slog.New(slog.NewJSONHandler(&syncBuffer{}, nil))
}

// processorDelivery implements effector.Delivery for these tests.
type processorDelivery struct {
	data      []byte
	seq       uint64
	delivered uint64
	mu        sync.Mutex
	acked     int
	termed    int
	nakDelays []time.Duration
}

func (d *processorDelivery) Data() []byte         { return append([]byte(nil), d.data...) }
func (d *processorDelivery) Seq() uint64          { return d.seq }
func (d *processorDelivery) NumDelivered() uint64 { return d.delivered }
func (d *processorDelivery) InProgress(context.Context) error {
	return nil
}
func (d *processorDelivery) Ack(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.acked++
	return nil
}
func (d *processorDelivery) Term(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.termed++
	return nil
}
func (d *processorDelivery) Nak(ctx context.Context, delay time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.nakDelays = append(d.nakDelays, delay)
	return nil
}

func (d *processorDelivery) state() (ack, term int, naks []time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.acked, d.termed, append([]time.Duration(nil), d.nakDelays...)
}

// processorEffects is the bounded in-memory effects store of these tests.
type processorEffects struct {
	mu      sync.Mutex
	entries map[string]store.Entry
	rev     uint64
	now     func() time.Time
}

func newProcessorEffects() *processorEffects {
	return &processorEffects{entries: make(map[string]store.Entry), now: time.Now}
}

func (s *processorEffects) created() time.Time {
	if s.now == nil {
		return time.Now()
	}
	return s.now()
}

func (s *processorEffects) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.rev++
	entry := store.Entry{Key: key, Value: append([]byte(nil), value...), Revision: s.rev, Created: s.created(), Operation: store.OperationPut}
	s.entries[key] = entry
	return entry.Revision, nil
}

func (s *processorEffects) Get(ctx context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	entry.Value = append([]byte(nil), entry.Value...)
	return entry, nil
}

func (s *processorEffects) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	return s.Create(ctx, key, value)
}

func (s *processorEffects) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return 0, store.ErrNotFound
	}
	if entry.Revision != revision {
		return 0, store.ErrRevision
	}
	s.rev++
	entry = store.Entry{Key: key, Value: append([]byte(nil), value...), Revision: s.rev, Operation: store.OperationPut}
	s.entries[key] = entry
	return entry.Revision, nil
}

func (s *processorEffects) Delete(ctx context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.ErrRevision
	}
	if entry.Revision != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	return nil
}

func TestSTR2ProcessorEffectsDeleteConformance(t *testing.T) {
	ctx := context.Background()
	s := newProcessorEffects()
	key := "sent.delete-conformance"
	if err := s.Delete(ctx, key, 1); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("Delete absent key: %v, want ErrRevision", err)
	}
	stale, err := s.Create(ctx, key, []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	current, err := s.Update(ctx, key, []byte("second"), stale)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(ctx, key, stale); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("Delete stale revision: %v, want ErrRevision", err)
	}
	if err := s.Delete(ctx, key, current); err != nil {
		t.Fatalf("Delete current revision: %v", err)
	}
	if err := s.Delete(ctx, key, current); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("replay Delete: %v, want ErrRevision", err)
	}
}

func (s *processorEffects) List(ctx context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := make([]store.Entry, 0)
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			entries = append(entries, entry)
		}
	}
	return entries, nil
}

func (s *processorEffects) Watch(ctx context.Context, prefix string) (store.Watch, error) {
	return nil, errors.New("processor path tests do not watch")
}

// processorPublisher records every final result publication.
type processorPublisher struct {
	mu        sync.Mutex
	published map[string][]string
}

func newProcessorPublisher() *processorPublisher {
	return &processorPublisher{published: make(map[string][]string)}
}

func (p *processorPublisher) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.published[subject] = append(p.published[subject], string(data))
	return 1, nil
}

func (p *processorPublisher) bySubject(subject string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.published[subject]...)
}
