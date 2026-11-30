package effectrt

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type metricLog struct {
	mu       sync.Mutex
	events   []string
	outcomes []DomainOutcome
	inFlight []int
	limits   []int
}

func (l *metricLog) add(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, fmt.Sprintf(format, args...))
}

func (l *metricLog) has(event string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	count := 0
	for _, candidate := range l.events {
		if candidate == event {
			count++
		}
	}
	return count
}

func (l *metricLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

func (l *metricLog) metrics() MetricsFuncs {
	return MetricsFuncs{
		GroupOutcomeFunc: func(t, k, o string) { l.add("group %s %s %s", t, k, o) },
		ModuleHaltedFunc: func(t string, h bool) { l.add("halted %s %v", t, h) },
		TransitionFunc: func(t, entry, outcome string, d time.Duration) {
			if d < 0 {
				l.add("negative duration")
			}
			l.add("transition %s %s %s", t, entry, outcome)
		},
		TransitionErrorFunc:     func(t, class string) { l.add("error %s %s", t, class) },
		TargetCheckRejectedFunc: func(t, phase, target string) { l.add("rejected %s %s %s", t, phase, target) },
		DomainOutcomeFunc: func(t string, outcome DomainOutcome) {
			l.mu.Lock()
			l.outcomes = append(l.outcomes, outcome)
			l.mu.Unlock()
			l.add("outcome %s %q %q %q", t, outcome.Outcome, outcome.Note, outcome.Decline)
		},
		ConsumedFunc: func(consumer, outcome string) { l.add("consumed %s %s", consumer, outcome) },
		QueueWaitFunc: func(consumer string, n uint64, published, delivered time.Time) {
			l.add("queue %s %d %v", consumer, n, !published.IsZero() && !delivered.Before(published))
		},
		HookAgeFunc: func(unit, hookAt string, _ time.Time) { l.add("hook %s %s", unit, hookAt) },
		InFlightFunc: func(unit string, value int) {
			l.mu.Lock()
			l.inFlight = append(l.inFlight, value)
			l.mu.Unlock()
		},
		InFlightLimitFunc: func(unit string, value int) {
			l.mu.Lock()
			l.limits = append(l.limits, value)
			l.mu.Unlock()
		},
	}
}

type meteredEngine struct {
	engine *Engine
	log    *metricLog
	proc   *memStore
}

func newMeteredEngine(t *testing.T, yamlText string, proc store.Store, resolver Resolver) *meteredEngine {
	t.Helper()
	def, err := ParseDefinition([]byte(yamlText), "test.yaml")
	if err != nil {
		t.Fatalf("ParseDefinition: %v", err)
	}
	memory := newMemStore()
	if proc == nil {
		proc = memory
	}
	log := &metricLog{}
	engine, err := New(def, Dependencies{
		Proc: proc, Data: newMemStore(), Catalog: newMemStore(), Publisher: &publicationLog{},
		Scheduler: newSchedulerLog(), Modules: Catalog{def.Name: def}, Clock: newFakeClock().Now,
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), Metrics: log.metrics(), Resolver: resolver,
		Group: GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &meteredEngine{engine: engine, log: log, proc: memory}
}

func TestOBS10_TransitionCommittedIsCounted(t *testing.T) {
	m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle","data":{"n":1}}'
  signal: '{"state":"idle","data":{"n":2}}'`), nil, nil)
	startEvent(t, m.engine, "SRE-12", "m1", nil)
	if err := m.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket.repeat", Data: []byte(`{"ticket":"SRE-12"}`), MsgID: "m2", Seq: 2}); err != nil {
		t.Fatal(err)
	}
	if got := m.log.has("transition enrich start committed"); got != 1 {
		t.Fatalf("committed start transitions = %d; events %v", got, m.log.snapshot())
	}
	if got := m.log.has("transition enrich signal committed"); got != 1 {
		t.Fatalf("committed signal transitions = %d; events %v", got, m.log.snapshot())
	}
	if m.log.has("negative duration") != 0 {
		t.Fatal("a transition duration was negative")
	}
	if got := m.log.has("halted enrich false"); got != 1 {
		t.Fatalf("initial halt gauge = %d; events %v", got, m.log.snapshot())
	}
}

func TestOBS11_FailedTransitionsAreCountedByClass(t *testing.T) {
	for name, tc := range map[string]struct {
		transition string
		class      string
	}{
		"cel error":      {`  start: '{"state": event.data.missing_member}'`, "cel_error"},
		"invalid output": {`  start: '{"state":"not_declared"}'`, "invalid_output"},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMeteredEngine(t, rootYAML(tc.transition), nil, nil)
			startEvent(t, m.engine, "SRE-12", "m1", nil)
			if got := m.log.has("transition enrich start failed"); got != 1 {
				t.Fatalf("failed transitions = %d; events %v", got, m.log.snapshot())
			}
			if got := m.log.has("error enrich " + tc.class); got != 1 {
				t.Fatalf("transition errors of class %s = %d; events %v", tc.class, got, m.log.snapshot())
			}
		})
	}
}

func TestOBS11_CASExhaustionIsACASConflict(t *testing.T) {
	m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'
  signal: '{"state":"idle"}'`), nil, nil)
	startEvent(t, m.engine, "SRE-12", "m1", nil)
	m.proc.failUpdates = 1000
	err := m.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"SRE-12"}`), MsgID: "m2", Seq: 2})
	var retry *CASRetryError
	if !errors.As(err, &retry) {
		t.Fatalf("handle error = %v, want CAS exhaustion", err)
	}
	if got := m.log.has("error enrich cas_conflict"); got != 1 {
		t.Fatalf("cas conflicts = %d; events %v", got, m.log.snapshot())
	}
	if got := m.log.has("transition enrich signal committed"); got != 0 {
		t.Fatal("an uncommitted transition was counted")
	}
}

type failingGetStore struct {
	*memStore
	err error
}

func (s failingGetStore) Get(context.Context, string) (store.Entry, error) {
	return store.Entry{}, s.err
}

func TestOBS11_InfrastructureErrorsAreStoreErrorsOrTimeouts(t *testing.T) {
	for name, tc := range map[string]struct {
		err   error
		class string
	}{
		"store":   {errors.New("kv unavailable"), "store_error"},
		"timeout": {fmt.Errorf("kv get: %w", context.DeadlineExceeded), "timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'`), failingGetStore{memStore: newMemStore(), err: tc.err}, nil)
			if err := m.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"SRE-12"}`), MsgID: "m1", Seq: 1}); err == nil {
				t.Fatal("a failing store must fail the delivery")
			}
			if got := m.log.has("error enrich " + tc.class); got != 1 {
				t.Fatalf("class %s count = %d; events %v", tc.class, got, m.log.snapshot())
			}
		})
	}
	for _, err := range []error{ErrHalted, ErrNotProcessEvent, context.Canceled} {
		if class := infrastructureErrorClass(err); class != "" {
			t.Errorf("%v classified as %q, want not a transition error", err, class)
		}
	}
}

func TestOBS11_TransitionErrorClassification(t *testing.T) {
	for text, want := range map[string]string{
		"CEL evaluation failed":                            "cel_error",
		"invalid CEL input: x":                             "cel_error",
		"invalid slot input: x":                            "cel_error",
		"output conversion: x":                             "cel_error",
		"max_transitions 5 exceeded":                       "limit_exceeded",
		"max_slots 8 exceeded":                             "limit_exceeded",
		"encoded command exceeds 256 KiB":                  "limit_exceeded",
		"encoded process record is 9 bytes, above 768 KiB": "limit_exceeded",
		"timer t after 1h outside process bounds":          "limit_exceeded",
		"output state x is not declared":                   "invalid_output",
		"calls must be a list":                             "invalid_output",
	} {
		if got := transitionErrorClass(transitionError("%s", text)); got != want {
			t.Errorf("%q classified %q, want %q", text, got, want)
		}
	}
	for kind, want := range map[string]string{"start": "start", "signal": "signal", "result": "result", "waiting": "wait", "timer": "timer"} {
		if got := transitionEntry(kind); got != want {
			t.Errorf("entry(%q) = %q, want %q", kind, got, want)
		}
	}
}

func TestOBS10_DeclinedStartAndDomainOutcome(t *testing.T) {
	t.Run("declined", func(t *testing.T) {
		m := newMeteredEngine(t, rootYAML(`  start: '{"decline":"stale"}'`), nil, nil)
		startEvent(t, m.engine, "SRE-12", "m1", map[string]any{"body": map[string]any{"text": "/aegis close"}})
		if got := m.log.has("transition enrich start declined"); got != 1 {
			t.Fatalf("declined transitions = %d; events %v", got, m.log.snapshot())
		}
		if len(m.log.outcomes) != 1 || m.log.outcomes[0].Decline != "stale" || m.log.outcomes[0].Event["ticket"] != "SRE-12" {
			t.Fatalf("decline outcome = %+v", m.log.outcomes)
		}
	})
	t.Run("outcome", func(t *testing.T) {
		m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle","outcome":"command denied","note":"allowlist","data":{"verb":"close"}}'`), nil, nil)
		startEvent(t, m.engine, "SRE-12", "m1", nil)
		if len(m.log.outcomes) != 1 {
			t.Fatalf("domain outcomes = %+v", m.log.outcomes)
		}
		got := m.log.outcomes[0]
		if got.Outcome != "command denied" || got.Note != "allowlist" || got.Data["verb"] != "close" || got.Decline != "" {
			t.Fatalf("domain outcome = %+v", got)
		}
	})
	t.Run("no outcome member", func(t *testing.T) {
		m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'`), nil, nil)
		startEvent(t, m.engine, "SRE-12", "m1", nil)
		if len(m.log.outcomes) != 0 {
			t.Fatalf("domain outcomes = %+v, want none", m.log.outcomes)
		}
	})
}

func TestOBS11_RunTimeTargetRejectionIsCountedOnCommit(t *testing.T) {
	resolver := ResolverFunc(func(context.Context, string) (TargetResolution, error) {
		return TargetResolution{Status: "unknown"}, nil
	})
	m := newMeteredEngine(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"render","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`), nil, resolver)
	startEvent(t, m.engine, "SRE-12", "m1", nil)
	if got := m.log.has("rejected enrich run grafana.render_panel"); got != 1 {
		t.Fatalf("run-time rejections = %d; events %v", got, m.log.snapshot())
	}
	available := newMeteredEngine(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"render","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`), nil, nil)
	startEvent(t, available.engine, "SRE-12", "m1", nil)
	for _, event := range available.log.snapshot() {
		if strings.HasPrefix(event, "rejected ") {
			t.Fatalf("an available target was counted as rejected: %v", available.log.snapshot())
		}
	}
}

func TestOBS9_10_12_ProcessSettlementMetrics(t *testing.T) {
	published := time.Now().Add(-3 * time.Second)
	newMessage := func(data string, delivered uint64, headers nats.Header) *fakeJSMsg {
		return &fakeJSMsg{subject: "aegis.ticket", data: []byte(data), headers: headers,
			metadata: &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: 7}, NumDelivered: delivered, Timestamp: published}}
	}
	t.Run("ack with hook age", func(t *testing.T) {
		m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'`), nil, nil)
		settleProcessMessage(context.Background(), m.engine, "proc-enrich", newMessage(`{"ticket":"SRE-1"}`, 1, nats.Header{hookAtHeader: []string{"1800000000000"}}), nil)
		for _, want := range []string{"consumed proc-enrich ack", "queue proc-enrich 1 true", "hook enrich 1800000000000"} {
			if m.log.has(want) != 1 {
				t.Fatalf("missing %q; events %v", want, m.log.snapshot())
			}
		}
		if len(m.log.inFlight) != 2 || m.log.inFlight[0] != 1 || m.log.inFlight[1] != 0 {
			t.Fatalf("in-flight values = %v, want [1 0]", m.log.inFlight)
		}
	})
	t.Run("nak on failure", func(t *testing.T) {
		m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'`), failingGetStore{memStore: newMemStore(), err: errors.New("down")}, nil)
		settleProcessMessage(context.Background(), m.engine, "proc-enrich", newMessage(`{"ticket":"SRE-1"}`, 2, nats.Header{}), nil)
		if m.log.has("consumed proc-enrich nak") != 1 || m.log.has("queue proc-enrich 2 true") != 1 {
			t.Fatalf("events %v", m.log.snapshot())
		}
		for _, event := range m.log.snapshot() {
			if strings.HasPrefix(event, "hook ") {
				t.Fatalf("a nak must not finish the hook path: %v", m.log.snapshot())
			}
		}
	})
	t.Run("term on exhaustion", func(t *testing.T) {
		m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'`), nil, nil)
		settleProcessMessage(context.Background(), m.engine, "proc-enrich", newMessage(`not-json`, 20, nats.Header{}), nil)
		if m.log.has("consumed proc-enrich term") != 1 || m.log.has("hook enrich ") != 1 {
			t.Fatalf("events %v", m.log.snapshot())
		}
	})
	t.Run("missing metadata", func(t *testing.T) {
		m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'`), nil, nil)
		settleProcessMessage(context.Background(), m.engine, "proc-enrich", &metadataFailMsg{fakeJSMsg: newMessage(`{}`, 1, nats.Header{})}, nil)
		if m.log.has("consumed proc-enrich term") != 1 || len(m.log.inFlight) != 0 {
			t.Fatalf("events %v in-flight %v", m.log.snapshot(), m.log.inFlight)
		}
	})
}

type metadataFailMsg struct{ *fakeJSMsg }

func (m *metadataFailMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return nil, jetstream.ErrNotJSMessage
}

type oneBatch struct{ messages <-chan jetstream.Msg }

func (b oneBatch) Messages() <-chan jetstream.Msg { return b.messages }
func (b oneBatch) Error() error                   { return nil }

// batchConsumer serves one batch and then cancels the run, so that the
// consumer loop returns after settling exactly that batch.
type batchConsumer struct {
	jetstream.Consumer
	batch  oneBatch
	cancel context.CancelFunc
	served bool
}

func (c *batchConsumer) Fetch(int, ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	if c.served {
		c.cancel()
		empty := make(chan jetstream.Msg)
		close(empty)
		return oneBatch{messages: empty}, nil
	}
	c.served = true
	return c.batch, nil
}

func runBatch(t *testing.T, engine *Engine, run func(context.Context, jetstream.Consumer) error) {
	t.Helper()
	messages := make(chan jetstream.Msg, 1)
	messages <- &fakeJSMsg{subject: "aegis.ticket", data: []byte(`{"ticket":"SRE-1"}`), headers: nats.Header{},
		metadata: &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: 1}, NumDelivered: 1, Timestamp: time.Now()}}
	close(messages)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	consumer := &batchConsumer{batch: oneBatch{messages: messages}, cancel: cancel}
	if err := run(ctx, consumer); !errors.Is(err, context.Canceled) {
		t.Fatalf("run ended with %v, want cancellation", err)
	}
}

func TestOBS12_NamedProcessConsumerLabelsAndLimit(t *testing.T) {
	m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'`), nil, nil)
	runBatch(t, m.engine, func(ctx context.Context, consumer jetstream.Consumer) error {
		return RunNamedProcessConsumer(ctx, consumer, m.engine, 2, ProcessConsumerOptions{Name: "shadow-enrich", MaxInFlight: 64})
	})
	if m.log.has("consumed shadow-enrich ack") != 1 || m.log.has("queue shadow-enrich 1 true") != 1 {
		t.Fatalf("events %v", m.log.snapshot())
	}
	if len(m.log.limits) != 1 || m.log.limits[0] != 64 {
		t.Fatalf("in-flight limits = %v, want [64]", m.log.limits)
	}
	defaults := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'`), nil, nil)
	runBatch(t, defaults.engine, func(ctx context.Context, consumer jetstream.Consumer) error {
		return RunNamedProcessConsumer(ctx, consumer, defaults.engine, 0, ProcessConsumerOptions{})
	})
	if defaults.log.has("consumed proc-enrich ack") != 1 || len(defaults.log.limits) != 0 {
		t.Fatalf("default events %v limits %v", defaults.log.snapshot(), defaults.log.limits)
	}
}

func TestOBS_MetricsFuncsZeroValueIsSafe(t *testing.T) {
	var m MetricsFuncs
	m.GroupOutcome("a", "close", "committed")
	m.ModuleHalted("a", true)
	m.Transition("a", "start", "committed", time.Second)
	m.TransitionError("a", "cel_error")
	m.TargetCheckRejected("a", "run", "youtrack")
	m.DomainOutcome("a", DomainOutcome{})
	m.Consumed("proc-a", "ack")
	m.QueueWait("proc-a", 1, time.Now(), time.Now())
	m.HookAge("a", "1", time.Now())
	m.InFlight("a", 1)
	m.InFlightLimit("a", 1)
}

// TestREG5ConsumerGateStopsFetchingWithoutHeartbeat pins F-272 (REG-5):
// while the CanFetch gate is false the process consumer loop issues no Fetch
// at all, and the first fetch round happens only after the gate opens.
func TestREG5ConsumerGateStopsFetchingWithoutHeartbeat(t *testing.T) {
	m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'`), nil, nil)
	messages := make(chan jetstream.Msg, 1)
	messages <- &fakeJSMsg{subject: "aegis.ticket", data: []byte(`{"ticket":"SRE-1"}`), headers: nats.Header{},
		metadata: &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: 1}, NumDelivered: 1, Timestamp: time.Now()}}
	close(messages)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	consumer := &gatedBatchConsumer{batch: oneBatch{messages: messages}, cancel: cancel}
	gate := &atomicGate{}
	go func() {
		// The gate stays closed long enough for a poll round to pass: no
		// fetch may happen while it is closed.
		time.Sleep(600 * time.Millisecond)
		gate.open()
	}()
	start := time.Now()
	if err := RunNamedProcessConsumer(ctx, consumer, m.engine, 1, ProcessConsumerOptions{Name: "gated-enrich", CanFetch: gate.allow}); !errors.Is(err, context.Canceled) {
		t.Fatalf("run ended with %v, want cancellation", err)
	}
	if consumer.fetchesWhileClosed != 0 {
		t.Fatalf("consumer fetched %d times while the heartbeat gate was closed", consumer.fetchesWhileClosed)
	}
	if elapsed := time.Since(start); elapsed < 500*time.Millisecond {
		t.Fatalf("run did not wait for the gate: %s", elapsed)
	}
	if m.log.has("consumed gated-enrich ack") != 1 {
		t.Fatalf("message not consumed after the gate opened: %v", m.log.snapshot())
	}
}

type atomicGate struct{ allowed atomic.Bool }

func (g *atomicGate) allow() bool { return g.allowed.Load() }

func (g *atomicGate) open() { g.allowed.Store(true) }

// gatedBatchConsumer records fetches made while the gate is closed.
type gatedBatchConsumer struct {
	jetstream.Consumer
	batch              oneBatch
	cancel             context.CancelFunc
	served             bool
	fetchesWhileClosed int32
}

func (c *gatedBatchConsumer) Fetch(int, ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	if !c.served {
		c.served = true
		return c.batch, nil
	}
	c.cancel()
	empty := make(chan jetstream.Msg)
	close(empty)
	return oneBatch{messages: empty}, nil
}
