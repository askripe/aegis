package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/testecho"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

// The loopback target test.echo of add-alert-enrichment task 2.7 runs here end
// to end over a real JetStream server: the echo manifest is registered through
// the normal registry path (registry.Agent.RegisterEffector over the registry
// and catalog KV buckets), the process runtime resolves test.echo through the
// registry view exactly as a host does, the effector processor consumes
// aegis.cmd.test.echo from the stream, and every command, result, module start
// and cancel signal crosses the stream.

const (
	echoStream          = "AEGIS"
	echoEffectorVersion = "0.1.0"
	echoInstance        = "testecho-e2e-1"
)

// echoResolver adapts the registry view to the effect runtime boundary, the
// same reduction host.registryRuntimeResolver performs for a host.
type echoResolver struct {
	view *registry.View
}

func (r echoResolver) ResolveTarget(_ context.Context, target string) (effectrt.TargetResolution, error) {
	resolution := r.view.Resolve(target)
	out := effectrt.TargetResolution{Status: string(resolution.State), Queue: resolution.State == registry.Unavailable}
	schemas := resolution.Schemas()
	if len(schemas) == 1 {
		compiled, err := effectrt.ParseSchema(schemas[0])
		if err != nil {
			return out, err
		}
		out.ArgsSchema = compiled
	}
	return out, nil
}

// echoEffectorPublisher adapts bus.V2 to the effector processor publisher.
type echoEffectorPublisher struct{ bus bus.V2 }

func (p echoEffectorPublisher) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	result, err := p.bus.PublishMessage(ctx, bus.Publication{Subject: subject, MsgID: msgID, Data: data})
	return result.Sequence, err
}

// echoProcessPublisher adapts bus.V2 to the process runtime publisher. The
// reserved identity and trace headers are kept out of the application headers,
// exactly as host.runtimePublisher does.
type echoProcessPublisher struct{ bus bus.V2 }

func (p echoProcessPublisher) Publish(ctx context.Context, publication effectrt.Publication) error {
	headers := make(map[string]string)
	trace := bus.TraceFromContext(ctx)
	for key, value := range publication.Headers {
		switch strings.ToLower(key) {
		case "traceparent":
			trace.Traceparent = value
		case "tracestate":
			trace.Tracestate = value
		case "nats-msg-id":
		default:
			headers[key] = value
		}
	}
	_, err := p.bus.PublishMessage(ctx, bus.Publication{
		Subject: publication.Subject, MsgID: publication.MsgID, Data: publication.Data,
		Headers: headers, Trace: trace,
	})
	return err
}

// echoDelivery adapts one JetStream message to the explicit effector
// settlement interface, the reduction cmd/aegis performs for its consumers.
type echoDelivery struct {
	message jetstream.Msg
}

func (d *echoDelivery) Data() []byte { return append([]byte(nil), d.message.Data()...) }
func (d *echoDelivery) InProgress(ctx context.Context) error {
	return d.message.InProgress()
}
func (d *echoDelivery) Ack(ctx context.Context) error  { return d.message.Ack() }
func (d *echoDelivery) Term(ctx context.Context) error { return d.message.Term() }
func (d *echoDelivery) Nak(ctx context.Context, delay time.Duration) error {
	if delay > 0 {
		return d.message.NakWithDelay(delay)
	}
	return d.message.Nak()
}
func (d *echoDelivery) Seq() uint64 {
	meta, err := d.message.Metadata()
	if err != nil {
		return 0
	}
	return meta.Sequence.Stream
}
func (d *echoDelivery) NumDelivered() uint64 {
	meta, err := d.message.Metadata()
	if err != nil {
		return 0
	}
	return meta.NumDelivered
}

// echoRig is one loopback end-to-end rig: server, host connection, registered
// echo target, echo processor consumer and the process engines of the supplied
// definitions, all on real durable consumers of the shared stream.
type echoRig struct {
	t        *testing.T
	ctx      context.Context
	conn     *natsx.Conn
	view     *registry.View
	agent    *registry.Agent
	external *testecho.Effector
	proc     store.Store
	effects  store.Store
	defs     *effectrt.LoadResult
	engines  map[string]*effectrt.Engine

	mu     sync.Mutex
	timers map[string]effectrt.Timer
}

func newEchoRig(t *testing.T, processFiles map[string]string) *echoRig {
	t.Helper()
	server := testnats.Start(t)
	conn := openE2EHost(t, server.URL(), 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	rig := &echoRig{
		t: t, ctx: ctx, conn: conn, engines: map[string]*effectrt.Engine{},
		timers: map[string]effectrt.Timer{},
	}
	registryStore, err := conn.Store(store.KindRegistry)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	// The normal target registration path: validate the declared manifest,
	// contend the instance id, write manifest.test to the catalog bucket and
	// start the live heartbeat.
	startedAt := time.Now().UTC()
	agent, err := registry.NewAgent(registryStore, catalog, registry.Config{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.RegisterEffector(rig.ctx, testecho.Manifest(echoInstance, echoEffectorVersion, startedAt)); err != nil {
		t.Fatalf("register test.echo: %v", err)
	}
	t.Cleanup(func() { _ = agent.Close(context.Background()) })
	rig.agent = agent
	view, err := registry.NewView(registryStore, catalog, registry.Config{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if err := view.Start(rig.ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(view.Close)
	rig.view = view
	if err := waitFor(func() bool {
		resolution := view.Resolve(testecho.Target + "." + testecho.Op)
		return resolution.State == registry.Available && resolution.LiveInstances == 1
	}, "registered test.echo live in the registry view"); err != nil {
		t.Fatalf("test.echo did not resolve through the registered manifest: %v", err)
	}

	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, text := range processFiles {
		if err := os.WriteFile(filepath.Join(dir, "processes", name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	loaded, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{Resolver: echoResolver{view: view}})
	if err != nil {
		t.Fatalf("load definitions: %v", err)
	}
	for name, reason := range loaded.Disabled {
		t.Fatalf("process %s disabled: %s", name, reason)
	}
	rig.defs = loaded
	// Hosts register their callable modules through the same agent; the module
	// heartbeat is what makes the module target resolvable at run time.
	modules := make([]registry.Module, 0, len(loaded.Definitions))
	for _, name := range sortedKeys(loaded.Definitions) {
		definition := loaded.Definitions[name]
		if !definition.Callable {
			continue
		}
		defRev := definition.DefinitionRev
		if len(defRev) > 16 {
			defRev = defRev[:16]
		}
		modules = append(modules, registry.Module{
			V: 1, Type: name, Instance: "testecho-e2e-host", DefRev: defRev,
			Callable: true, Keyed: definition.Keyed,
			Targets:        append([]string{}, definition.Targets...),
			DynamicTargets: append([]string{}, definition.DynamicTargets...),
		})
	}
	if len(modules) > 0 {
		if err := agent.RegisterModules(rig.ctx, modules); err != nil {
			t.Fatalf("register modules: %v", err)
		}
	}
	if err := waitFor(func() bool {
		for _, module := range modules {
			if view.Resolve(module.Type).State != registry.Available {
				return false
			}
		}
		return true
	}, "registered modules live in the registry view"); err != nil {
		t.Fatal(err)
	}

	rig.proc, err = conn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	rig.effects, err = conn.Store(store.KindEffects)
	if err != nil {
		t.Fatal(err)
	}
	data, err := conn.Store(store.KindData)
	if err != nil {
		t.Fatal(err)
	}
	halts := effectrt.NewHaltSet()
	// The loopback effector target: one processor on the shared durable
	// consumer derived from the operation manifest, as an effector role runs it.
	rig.external = testecho.New()
	operation := testecho.OperationManifest()
	processor, err := effector.NewProcessor(testecho.Target, testecho.Op, operation, rig.external, rig.effects, echoEffectorPublisher{bus: conn.BusV2()}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	spec := effector.OperationConsumerSpec(testecho.Target, testecho.Op, operation)
	echoConsumer, err := ensureEchoConsumer(rig.ctx, conn.JetStream(), spec)
	if err != nil {
		t.Fatal(err)
	}
	go runEchoConsumer(rig.ctx, echoConsumer, processor)
	// The process engines on their own durable consumers, ensured and fetched
	// through host.EffectConsumerDriver exactly as cmd/aegis runs a host.
	runtimes := make(map[string]host.RuntimeConsumer, len(loaded.Definitions))
	for _, name := range sortedKeys(loaded.Definitions) {
		definition := loaded.Definitions[name]
		engine, err := effectrt.New(definition, effectrt.Dependencies{
			Proc: rig.proc, Data: data, Catalog: catalog,
			Publisher: echoProcessPublisher{bus: conn.BusV2()}, Scheduler: rig,
			Resolver: echoResolver{view: view}, Modules: loaded.Definitions, Halts: halts,
			Clock: conn.ServerTime, Logger: slog.New(slog.DiscardHandler),
		})
		if err != nil {
			t.Fatalf("engine %s: %v", name, err)
		}
		runtimes[name] = host.RuntimeConsumer{Definition: definition, Engine: engine}
		rig.engines[name] = engine
	}
	driver := host.NewEffectConsumerDriver(conn.JetStream(), echoStream, conn.Bus(), runtimes, slog.New(slog.DiscardHandler))
	driverCtx, stopDriver := context.WithCancel(rig.ctx)
	t.Cleanup(func() {
		stopDriver()
		driver.Close()
	})
	mapper, err := host.NewSubjectMapper(host.NormalMode)
	if err != nil {
		t.Fatal(err)
	}
	unused := func(context.Context, bus.Message) error { return nil }
	for _, projection := range host.RegistryTypes(loaded) {
		projection.Handler = unused
		spec, err := host.ProcessConsumer(mapper, projection, config.HostTypeConfig{Concurrency: 8, MaxInFlight: 8})
		if err != nil {
			t.Fatalf("consumer spec %s: %v", projection.Name, err)
		}
		if err := driver.Start(driverCtx, spec, unused); err != nil {
			t.Fatalf("consumer %s: %v", projection.Name, err)
		}
	}
	return rig
}

func sortedKeys[V any](input map[string]V) []string {
	out := make([]string, 0, len(input))
	for key := range input {
		out = append(out, key)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// ensureEchoConsumer mirrors the effector role's consumer creation.
func ensureEchoConsumer(ctx context.Context, manager jetstream.JetStream, spec effector.ConsumerSpec) (jetstream.Consumer, error) {
	config := jetstream.ConsumerConfig{
		Durable: spec.Name, FilterSubject: spec.FilterSubject, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: spec.AckWait, MaxDeliver: spec.MaxDeliver, MaxAckPending: spec.MaxAckPending,
		DeliverPolicy: jetstream.DeliverNewPolicy,
	}
	consumer, err := manager.Consumer(ctx, echoStream, spec.Name)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		consumer, err = manager.CreateConsumer(ctx, echoStream, config)
	}
	return consumer, err
}

// runEchoConsumer fetches deliveries and settles each in its own goroutine, so
// a held execution never delays the commands behind it.
func runEchoConsumer(ctx context.Context, consumer jetstream.Consumer, processor *effector.Processor) {
	var workers sync.WaitGroup
	defer workers.Wait()
	for ctx.Err() == nil {
		batch, err := consumer.Fetch(8, jetstream.FetchMaxWait(100*time.Millisecond))
		if err != nil {
			if ctx.Err() == nil {
				time.Sleep(50 * time.Millisecond)
			}
			continue
		}
		for message := range batch.Messages() {
			workers.Add(1)
			go func(message jetstream.Msg) {
				defer workers.Done()
				delivery := &echoDelivery{message: message}
				if err := processor.Handle(ctx, delivery); err != nil && ctx.Err() == nil {
					_ = message.Nak()
				}
			}(message)
		}
	}
}

// Arm implements effectrt.Scheduler: the rig keeps armed timers in memory and
// the test fires the ones it needs over the bus.
func (r *echoRig) Arm(_ context.Context, timer effectrt.Timer) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	timer.Data = bytes.Clone(timer.Data)
	r.timers[timer.TimerID] = timer
	return nil
}

// Cancel implements effectrt.Scheduler.
func (r *echoRig) Cancel(_ context.Context, timerID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.timers, timerID)
	return nil
}

// fireTimer publishes one armed timer message on the bus, as the scheduler
// does at the timer's due time.
func (r *echoRig) fireTimer(timerID string) error {
	r.mu.Lock()
	timer, armed := r.timers[timerID]
	delete(r.timers, timerID)
	r.mu.Unlock()
	if !armed {
		return fmt.Errorf("timer %s is not armed", timerID)
	}
	_, err := r.conn.BusV2().PublishMessage(r.ctx, bus.Publication{
		Subject: timer.Subject, MsgID: timer.MsgID, Data: timer.Data,
	})
	return err
}

// fireSlotTimer fires the deadline timer of one slot generation.
func (r *echoRig) fireSlotTimer(processType, slot string, gen int) error {
	r.mu.Lock()
	var timerID string
	for id, timer := range r.timers {
		if timer.Name == "slot:"+slot && timer.Gen == gen {
			timerID = id
			break
		}
	}
	r.mu.Unlock()
	if timerID == "" {
		return fmt.Errorf("no armed slot timer %s gen %d of %s", slot, gen, processType)
	}
	return r.fireTimer(timerID)
}

func (r *echoRig) publish(subject, msgID string, payload any) {
	r.t.Helper()
	data, err := json.Marshal(payload)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.conn.BusV2().PublishMessage(r.ctx, bus.Publication{Subject: subject, MsgID: msgID, Data: data}); err != nil {
		r.t.Fatal(err)
	}
}

// record reads the stored process record of one key.
func (r *echoRig) record(processType, key string) (effectrt.Record, bool) {
	r.t.Helper()
	entry, err := r.proc.Get(r.ctx, "proc."+processType+"."+effectrt.ProcessID(processType, key))
	if errors.Is(err, store.ErrNotFound) {
		return effectrt.Record{}, false
	}
	if err != nil {
		r.t.Fatalf("read %s record: %v", processType, err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		r.t.Fatal(err)
	}
	return record, true
}

// waitRecord polls until the record of one key satisfies want.
func (r *echoRig) waitRecord(processType, key string, want func(effectrt.Record) bool, describe string) effectrt.Record {
	r.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		record, exists := r.record(processType, key)
		if exists && want(record) {
			return record
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("%s record never reached %s: %+v", processType, describe, record)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// countDeadLetters runs one durable consumer on a dead-letter subject and
// returns a function reporting how many dead letters arrived.
func (r *echoRig) countDeadLetters(subject string) func() int {
	r.t.Helper()
	var mu sync.Mutex
	count := 0
	name := "test-dlq-" + strings.ReplaceAll(strings.TrimPrefix(subject, "aegis.dlq."), ".", "-")
	err := r.conn.Bus().Consume(r.ctx, bus.ConsumerSpec{Name: name, Subject: subject, AckWait: 2 * time.Second}, func(context.Context, bus.Message) error {
		mu.Lock()
		count++
		mu.Unlock()
		return nil
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return func() int {
		mu.Lock()
		defer mu.Unlock()
		return count
	}
}

func waitFor(condition func() bool, what string) error {
	deadline := time.Now().Add(30 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			return fmt.Errorf("condition not reached: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

// faninProcess is the fan-in process of the EFR-7 scenario: one start event
// arms six render slots on the loopback target and the six results are applied
// concurrently to one waiting record.
func faninProcess() string {
	calls := make([]string, 6)
	for i := range calls {
		calls[i] = fmt.Sprintf(`{"slot":"render.%d","target":"test.echo","args":{"name":event.data.key+"-render-%d"},"timeout":duration("60s")}`, i, i)
	}
	return fmt.Sprintf(`kind: process
name: fanin
initial: rendering
start:
  - subject: aegis.test.fanin
    key: event.data.key
targets: [test.echo]
max_slots: 8
states:
  rendering: {}
  done: {terminal: true}
transitions:
  start: >-
    {"state":"rendering","data":{"echoes":[]},"calls":[%s]}
  result: >-
    {"state":(size(data.echoes) + 1 == 6 ? "done" : "rendering"),
     "data":{"echoes":data.echoes + [result.output.echo_of]},
     "result":(size(data.echoes) + 1 == 6
       ? {"outcome":"fanned_in","names":data.echoes + [result.output.echo_of]}
       : {"outcome":"collected"})}
`, strings.Join(calls, ","))
}

// TestTask27FanInOverJetStream drives the EFR-7 scenario "Six results fan in
// at once" through the loopback target on a real JetStream server: the six
// echo commands of one process are answered concurrently, the six results
// conflict on the record revision of the single waiting process, and every
// result is applied exactly once with no dead letter.
func TestTask27FanInOverJetStream(t *testing.T) {
	rig := newEchoRig(t, map[string]string{"fanin.yaml": faninProcess()})
	deadLetters := rig.countDeadLetters("aegis.dlq.proc.fanin")
	rig.publish("aegis.test.fanin", "fanin-start-1", map[string]any{"key": "fanin-e2e-1"})

	record := rig.waitRecord("fanin", "fanin-e2e-1", func(record effectrt.Record) bool {
		return record.Status == "completed" && record.State == "done"
	}, "terminal done")

	// THEN each result was applied exactly once: six distinct echoed names for
	// the six slots and exactly one start plus six result transitions.
	names := map[string]int{}
	for _, name := range record.Data["echoes"].([]any) {
		names[fmt.Sprint(name)]++
	}
	if len(names) != 6 {
		t.Fatalf("echoed names = %v, want six distinct", names)
	}
	for i := range 6 {
		if names[fmt.Sprintf("fanin-e2e-1-render-%d", i)] != 1 {
			t.Fatalf("render.%d echoed %d times, names = %v", i, names[fmt.Sprintf("fanin-e2e-1-render-%d", i)], names)
		}
	}
	for i := range 6 {
		slot := record.Slots[fmt.Sprintf("render.%d", i)]
		if slot == nil || slot.Status != "completed" || slot.Gen != 1 {
			t.Fatalf("slot render.%d = %+v, want completed generation 1", i, slot)
		}
	}
	if record.Transitions != 7 {
		t.Fatalf("transitions = %d, want exactly one start plus six results", record.Transitions)
	}
	if result, _ := record.Result["names"].([]any); len(result) != 6 {
		t.Fatalf("terminal result names = %#v", record.Result)
	}
	if err := waitFor(func() bool {
		return len(rig.external.Executions()) == 6
	}, "six loopback executions"); err != nil {
		t.Fatal(err)
	}
	if count := deadLetters(); count != 0 {
		t.Fatalf("%d dead letters published for exhausted deliveries", count)
	}
	// The sixth acknowledgement may still be in flight when the terminal
	// result is observed (F-285): settle the consumer state with the same
	// eventually helper the sibling assertions use, instead of one read.
	var state *jetstream.ConsumerInfo
	if err := waitFor(func() bool {
		info, err := rig.conn.JetStream().Consumer(rig.ctx, echoStream, "proc-fanin")
		if err != nil {
			return false
		}
		state, err = info.Info(rig.ctx)
		if err != nil {
			return false
		}
		return state.NumPending == 0 && state.NumAckPending == 0
	}, "proc-fanin settled"); err != nil {
		t.Fatalf("proc-fanin left pending=%d ack-pending=%d", state.NumPending, state.NumAckPending)
	}
	if state.Config.MaxAckPending != 8 || state.Config.MaxDeliver != 20 {
		t.Fatalf("proc-fanin bounds = ack-pending %d max-deliver %d, want 8 and 20", state.Config.MaxAckPending, state.Config.MaxDeliver)
	}
}

// rearmProcesses are the two levels of the re-arm scenario: the root calls the
// echo_worker module, which calls the loopback target. The external identity
// (the name in args) is derived from the start event, so a re-arm of the
// root's module slot creates a new child pid and new command identities while
// the echoed identity stays the same (EFC-11).
func rearmProcesses() map[string]string {
	return map[string]string{
		"rearm.yaml": `kind: process
name: rearm
initial: waiting
start:
  - subject: aegis.test.rearm
    key: event.data.key
targets: [echo_worker]
max_slots: 4
states:
  waiting: {}
  done: {terminal: true}
  failed: {terminal: true}
transitions:
  start: >-
    {"state":"waiting","data":{"name":event.data.key+"-latency.png","rearms":0},
     "calls":[{"slot":"worker","target":"echo_worker","args":{"name":event.data.key+"-latency.png"},"timeout":duration("6s")}]}
  result: >-
    result.status == "ok"
      ? {"state":"done","result":{"outcome":"echoed","name":result.output.echo_of}}
      : (data.rearms == 0
          ? {"state":"waiting","data":{"name":data.name,"rearms":1},
             "calls":[{"slot":"worker","target":"echo_worker","args":{"name":data.name},"timeout":duration("6s")}]}
          : {"state":"failed","result":{"outcome":"worker_failed","status":result.status}})
`,
		"echo_worker.yaml": `kind: process
name: echo_worker
callable: true
initial: calling
targets: [test.echo]
max_slots: 2
states:
  calling: {}
  finished: {terminal: true}
transitions:
  start: >-
    {"state":"calling","calls":[{"slot":"echo","target":"test.echo","args":{"name":params.name},"timeout":duration("60s")}]}
  result: >-
    {"state":"finished","result":{"output":{"echo_of":result.output.echo_of}}}
`,
	}
}

// TestTask27ReArmAboveTheCallerOverJetStream drives the EFC-11 scenario
// "Re-arm two levels up does not duplicate the attachment" with the loopback
// target: the root's module slot times out while the first child's echo
// command is held, the root re-arms above the caller, and the second child
// issues a new command with a new cmd_id and a new effect_key while the
// external identity supplied in args is reused and echoed unchanged.
func TestTask27ReArmAboveTheCallerOverJetStream(t *testing.T) {
	rig := newEchoRig(t, rearmProcesses())
	const identity = "rearm-e2e-1-latency.png"
	// Hold every echo answer until both generations of the command arrived, so
	// the root's slot deadline fires while the first child still waits.
	rig.external.Hold()
	rig.publish("aegis.test.rearm", "rearm-start-1", map[string]any{"key": "rearm-e2e-1"})

	if err := waitFor(func() bool { return len(rig.external.Arrivals()) == 1 }, "first echo command"); err != nil {
		t.Fatal(err)
	}
	// The root's slot worker deadline timer fires: the slot times out, the
	// first child is cancelled and the root re-arms the slot above the caller.
	if err := rig.fireSlotTimer("rearm", "worker", 1); err != nil {
		t.Fatal(err)
	}
	if err := waitFor(func() bool { return len(rig.external.Arrivals()) == 2 }, "re-armed echo command"); err != nil {
		t.Fatalf("second generation command never arrived; arrivals = %+v", rig.external.Arrivals())
	}
	arrivals := rig.external.Arrivals()
	if arrivals[0].CmdID == arrivals[1].CmdID {
		t.Fatalf("re-armed command reused cmd_id %s", arrivals[0].CmdID)
	}
	if arrivals[0].EffectKey == arrivals[1].EffectKey {
		t.Fatalf("re-armed command kept effect_key %s although the child pid changed", arrivals[0].EffectKey)
	}
	for _, arrival := range arrivals {
		if arrival.Name != identity {
			t.Fatalf("command %s identity = %q, want %q", arrival.CmdID, arrival.Name, identity)
		}
	}
	// Both generations carried the same external identity; let them answer.
	rig.external.Release()

	record := rig.waitRecord("rearm", "rearm-e2e-1", func(record effectrt.Record) bool {
		return record.Status == "completed" && record.State == "done"
	}, "terminal done after re-arm")

	slot := record.Slots["worker"]
	if slot == nil || slot.Gen != 2 || slot.Status != "completed" {
		t.Fatalf("worker slot = %+v, want completed generation 2", slot)
	}
	if rearms, _ := record.Data["rearms"].(int64); rearms != 1 {
		t.Fatalf("rearms = %#v, want exactly one re-arm", record.Data["rearms"])
	}
	if record.Result["name"] != identity {
		t.Fatalf("terminal result = %#v, want the echoed identity %q", record.Result, identity)
	}
	if err := waitFor(func() bool { return len(rig.external.Executions()) == 2 }, "both echo executions"); err != nil {
		t.Fatal(err)
	}
	executions := rig.external.Executions()
	for _, execution := range executions {
		if execution.Name != identity || execution.Output["echo_of"] != identity {
			t.Fatalf("execution %s echoed %#v, want identity %q", execution.CmdID, execution.Output, identity)
		}
	}
	if executions[0].CmdID == executions[1].CmdID {
		t.Fatalf("executions share cmd_id %s", executions[0].CmdID)
	}
	// The generation-2 module slot completed through the second child: that
	// child's echo command is the one the slot's ChildPID names.
	if slot.Module != "echo_worker" || slot.ChildPID == "" {
		t.Fatalf("worker slot = %+v, want the echo_worker module call", slot)
	}
	if arrivals[0].CallerPID == arrivals[1].CallerPID {
		t.Fatalf("both echo commands came from child %s; the re-arm did not happen above the caller", arrivals[0].CallerPID)
	}
	if arrivals[1].CallerPID != slot.ChildPID {
		t.Fatalf("second child %s does not match the completed slot child %s", arrivals[1].CallerPID, slot.ChildPID)
	}
	// Both command generations settled with their own done record: cmd_id is
	// the matching identity, the echoed name is the external identity.
	for _, arrival := range arrivals {
		entry, err := rig.effects.Get(rig.ctx, "done."+arrival.CmdID)
		if err != nil {
			t.Fatalf("done record of %s: %v", arrival.CmdID, err)
		}
		var result effector.Result
		if err := json.Unmarshal(entry.Value, &result); err != nil {
			t.Fatal(err)
		}
		if result.Status != effector.StatusOK || result.Output["echo_of"] != identity {
			t.Fatalf("done record of %s = %+v", arrival.CmdID, result)
		}
	}
}
