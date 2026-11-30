package host

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
)

type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(event string) {
	l.mu.Lock()
	l.events = append(l.events, event)
	l.mu.Unlock()
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

type fakeRegistry struct {
	log        *eventLog
	updates    chan struct{}
	mu         sync.Mutex
	view       RegistryView
	admissions map[string]Admission
	startErr   error
	deleteErr  error
	// initial is closed when the initial view counts as delivered; a new fake
	// registry delivers it at once.
	initial chan struct{}
}

func newFakeRegistry(log *eventLog) *fakeRegistry {
	initial := make(chan struct{})
	close(initial)
	return &fakeRegistry{log: log, initial: initial, updates: make(chan struct{}, 32), admissions: make(map[string]Admission), view: RegistryView{Halted: make(map[string]Halt), Snapshot: map[string]any{"targets": []any{}}}}
}

func (r *fakeRegistry) Start(context.Context) error {
	r.log.add("registry.start")
	return r.startErr
}

func (r *fakeRegistry) InitialView() <-chan struct{} { return r.initial }

func (r *fakeRegistry) RegisterModule(_ context.Context, registration ModuleRegistration) error {
	r.log.add("registry.register." + registration.Type)
	r.mu.Lock()
	r.view.Modules = append(r.view.Modules, ModuleHeartbeat{Type: registration.Type, Instance: registration.Instance, DefinitionRev: registration.DefinitionRev, Live: true})
	r.mu.Unlock()
	return nil
}

func (r *fakeRegistry) Updates() <-chan struct{} { return r.updates }
func (r *fakeRegistry) View() RegistryView {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.view
	out.Modules = append([]ModuleHeartbeat(nil), r.view.Modules...)
	out.Halted = make(map[string]Halt, len(r.view.Halted))
	for name, halt := range r.view.Halted {
		out.Halted[name] = halt
	}
	return out
}
func (r *fakeRegistry) Admission(processType string) Admission {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.admissions[processType]
}
func (r *fakeRegistry) DeleteInstance(context.Context) error {
	r.log.add("registry.delete")
	return r.deleteErr
}
func (r *fakeRegistry) setAdmission(name string, admission Admission) {
	r.mu.Lock()
	r.admissions[name] = admission
	r.mu.Unlock()
}
func (r *fakeRegistry) setModules(modules []ModuleHeartbeat) {
	r.mu.Lock()
	r.view.Modules = append([]ModuleHeartbeat(nil), modules...)
	r.mu.Unlock()
}
func (r *fakeRegistry) changed() { r.updates <- struct{}{} }

type startedConsumer struct {
	spec    ConsumerSpec
	handler bus.Handler
	ctx     context.Context
}

type fakeDriver struct {
	log      *eventLog
	mu       sync.Mutex
	ensured  []ConsumerSpec
	started  map[string]startedConsumer
	startErr map[string]error
}

func newFakeDriver(log *eventLog) *fakeDriver {
	return &fakeDriver{log: log, started: make(map[string]startedConsumer), startErr: make(map[string]error)}
}
func (d *fakeDriver) Ensure(_ context.Context, spec ConsumerSpec) error {
	d.log.add("consumer.ensure." + spec.Name)
	d.mu.Lock()
	d.ensured = append(d.ensured, spec)
	d.mu.Unlock()
	return nil
}
func (d *fakeDriver) Start(ctx context.Context, spec ConsumerSpec, handler bus.Handler) error {
	d.log.add("consumer.start." + spec.Name)
	d.mu.Lock()
	if err := d.startErr[spec.Name]; err != nil {
		d.mu.Unlock()
		return err
	}
	d.started[spec.Name] = startedConsumer{spec: spec, handler: handler, ctx: ctx}
	d.mu.Unlock()
	return nil
}

// setStartErr makes the next starts of consumer name fail with err (nil clears).
func (d *fakeDriver) setStartErr(name string, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err == nil {
		delete(d.startErr, name)
		return
	}
	d.startErr[name] = err
}

func (d *fakeDriver) consumer(name string) (startedConsumer, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	consumer, ok := d.started[name]
	return consumer, ok
}

// ensuredSpecs snapshots the specs of every consumer created without fetching.
func (d *fakeDriver) ensuredSpecs() []ConsumerSpec {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]ConsumerSpec(nil), d.ensured...)
}
func (d *fakeDriver) startCount(name string) int {
	count := 0
	for _, event := range d.log.snapshot() {
		if event == "consumer.start."+name {
			count++
		}
	}
	return count
}

type fakeComponent struct {
	name     string
	log      *eventLog
	failures chan error
	startErr error
	stopErr  error
}

func (c *fakeComponent) Name() string { return c.name }
func (c *fakeComponent) Start(context.Context) error {
	c.log.add(c.name + ".start")
	return c.startErr
}
func (c *fakeComponent) Stop(context.Context) error {
	c.log.add(c.name + ".stop")
	return c.stopErr
}
func (c *fakeComponent) Failures() <-chan error { return c.failures }

type fakeFlush struct {
	log *eventLog
	err error
}

func (f fakeFlush) Flush(context.Context) error {
	f.log.add("pending.flush")
	return f.err
}

type fakePublication struct {
	publication bus.Publication
	ctx         context.Context
}

type fakePublisher struct {
	mu           sync.Mutex
	publications []fakePublication
	failures     []error
	calls        int
	notify       chan struct{}
}

func newFakePublisher() *fakePublisher { return &fakePublisher{notify: make(chan struct{}, 64)} }
func (p *fakePublisher) Publish(ctx context.Context, subject, id string, data []byte) (uint64, error) {
	result, err := p.PublishMessage(ctx, bus.Publication{Subject: subject, MsgID: id, Data: data})
	return result.Sequence, err
}
func (p *fakePublisher) PublishMessage(ctx context.Context, publication bus.Publication) (bus.PublishResult, error) {
	p.mu.Lock()
	p.calls++
	call := p.calls
	index := call - 1
	var err error
	if index < len(p.failures) {
		err = p.failures[index]
	}
	if err == nil {
		p.publications = append(p.publications, fakePublication{publication: publication, ctx: ctx})
	}
	p.mu.Unlock()
	p.notify <- struct{}{}
	if err != nil {
		return bus.PublishResult{}, err
	}
	return bus.PublishResult{Sequence: uint64(call)}, nil
}
func (p *fakePublisher) Consume(context.Context, bus.ConsumerSpec, bus.Handler) error {
	return errors.New("not implemented")
}
func (p *fakePublisher) Saturation(context.Context) (bus.Saturation, error) {
	return bus.Saturation{}, nil
}
func (p *fakePublisher) snapshot() ([]fakePublication, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]fakePublication(nil), p.publications...), p.calls
}

type fakeMessage struct {
	subject string
	data    []byte
	seq     uint64
}

func (m fakeMessage) Subject() string                  { return m.subject }
func (m fakeMessage) Data() []byte                     { return m.data }
func (m fakeMessage) Seq() uint64                      { return m.seq }
func (m fakeMessage) NumDelivered() uint64             { return 1 }
func (m fakeMessage) InProgress(context.Context) error { return nil }

type serviceFixture struct {
	opts      Options
	log       *eventLog
	registry  *fakeRegistry
	driver    *fakeDriver
	publisher *fakePublisher
	bridge    *fakeComponent
	scheduler *fakeComponent
	sweep     *fakeComponent
}

func newServiceFixture(t *testing.T, types []Type) serviceFixture {
	t.Helper()
	if types == nil {
		types = []Type{testType("closure")}
	}
	log := &eventLog{}
	registry := newFakeRegistry(log)
	driver := newFakeDriver(log)
	publisher := newFakePublisher()
	bridge := &fakeComponent{name: "bridge", log: log, failures: make(chan error)}
	scheduler := &fakeComponent{name: "scheduler", log: log, failures: make(chan error)}
	sweep := &fakeComponent{name: "sweep", log: log, failures: make(chan error)}
	return serviceFixture{
		log: log, registry: registry, driver: driver, publisher: publisher,
		bridge: bridge, scheduler: scheduler, sweep: sweep,
		opts: Options{
			Instance: "host-a", Host: config.HostConfig{Enable: []string{"*"}, Drain: time.Second, RegistryLoadGrace: 3 * time.Second},
			Registry: registry, Driver: driver, Publisher: publisher, Types: types,
			Ingest: &Consumer{Spec: ConsumerSpec{Subjects: []string{"aegis.in.>"}}, Handler: noopHandler},
			Bridge: bridge, Scheduler: scheduler, Sweep: sweep,
			Logger: slog.New(slog.DiscardHandler), RetryInterval: time.Millisecond,
			Now: func() time.Time { return time.Date(2026, 11, 24, 1, 2, 3, 456789000, time.FixedZone("test", 3600)) },
		},
	}
}

func testType(name string) Type {
	return Type{
		Name: name, DefinitionRev: "0123456789abcdef", SettingsRevision: "settings-r1",
		Subjects: []string{"aegis.start." + name}, Handler: noopHandler,
	}
}

func noopHandler(context.Context, bus.Message) error { return nil }

func stopService(t *testing.T, service *Service) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := service.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func waitCondition(t *testing.T, timeout time.Duration, condition func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal(message)
		}
		time.Sleep(time.Millisecond)
	}
}

func decodePublication(t *testing.T, publication fakePublication) map[string]any {
	t.Helper()
	var value map[string]any
	if err := json.Unmarshal(publication.publication.Data, &value); err != nil {
		t.Fatal(err)
	}
	return value
}
