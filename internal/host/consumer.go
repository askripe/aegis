package host

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/nats-io/nats.go/jetstream"
)

// RuntimeConsumer binds one immutable definition to its real process engine.
type RuntimeConsumer struct {
	Definition       *effectrt.Definition
	Engine           *effectrt.Engine
	RegisteredDefRev func() string
}

// EffectConsumerDriver composes effectrt's real multi-subject durable manager
// and fetch loop. Legacy stage/procedure consumers use the shared natsx bus.
type EffectConsumerDriver struct {
	Manager effectrt.ConsumerManager
	Stream  string
	Legacy  bus.Bus
	Types   map[string]RuntimeConsumer
	Logger  *slog.Logger

	mu        sync.Mutex
	consumers map[string]jetstream.Consumer
	running   map[string]bool
	workers   sync.WaitGroup
	failures  chan error
	canFetch  func() bool
	inFlight  atomic.Int64
}

func NewEffectConsumerDriver(manager effectrt.ConsumerManager, stream string, legacy bus.Bus, types map[string]RuntimeConsumer, logger *slog.Logger) *EffectConsumerDriver {
	if logger == nil {
		logger = slog.Default()
	}
	return &EffectConsumerDriver{
		Manager: manager, Stream: stream, Legacy: legacy, Types: types, Logger: logger,
		consumers: make(map[string]jetstream.Consumer), running: make(map[string]bool), failures: make(chan error, 1),
	}
}

// SetCanFetch installs the REG-5 fetch gate of this host's registry agent: an
// instance whose heartbeat is older than registry.ttl stops fetching new
// deliveries until a heartbeat succeeds.
func (d *EffectConsumerDriver) SetCanFetch(canFetch func() bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.canFetch = canFetch
}

func (d *EffectConsumerDriver) Failures() <-chan error { return d.failures }

func (d *EffectConsumerDriver) runtimeType(spec ConsumerSpec) (string, RuntimeConsumer, bool) {
	name := strings.TrimPrefix(spec.Name, "proc-")
	name = strings.TrimPrefix(name, "shadow-")
	runtime, ok := d.Types[name]
	return name, runtime, ok
}

// Ensure delegates idempotent creation and authority-gated updates to effectrt.
// The manager adapter only maps the already-derived spec to normal or shadow.
func (d *EffectConsumerDriver) Ensure(ctx context.Context, spec ConsumerSpec) error {
	name, runtime, ok := d.runtimeType(spec)
	if !ok {
		return fmt.Errorf("host: no runtime engine for consumer %s", spec.Name)
	}
	if d.Manager == nil {
		return fmt.Errorf("host: JetStream consumer manager is required for %s", spec.Name)
	}
	definition := *runtime.Definition
	if len(definition.DefinitionRev) > 16 {
		definition.DefinitionRev = definition.DefinitionRev[:16]
	}
	registered := ""
	if runtime.RegisteredDefRev != nil {
		registered = runtime.RegisteredDefRev()
		if len(registered) > 16 {
			registered = registered[:16]
		}
	}
	consumer, err := effectrt.EnsureProcessConsumer(ctx, mappedConsumerManager{manager: d.Manager, spec: spec}, d.Stream, &definition, spec.MaxAckPending, registered, d.Logger)
	if err != nil {
		return err
	}
	d.mu.Lock()
	d.consumers[name] = consumer
	d.mu.Unlock()
	return nil
}

func (d *EffectConsumerDriver) Start(ctx context.Context, spec ConsumerSpec, handler bus.Handler) error {
	name, runtime, ok := d.runtimeType(spec)
	if !ok {
		if d.Legacy == nil || len(spec.Subjects) != 1 {
			return fmt.Errorf("host: legacy consumer %s requires exactly one subject", spec.Name)
		}
		legacySpec := bus.ConsumerSpec{
			Name: spec.Name, Subject: spec.Subjects[0], AckWait: spec.AckWait, MaxDeliver: spec.MaxDeliver,
			MaxAckPending: spec.MaxAckPending, Concurrency: spec.Concurrency, DeadLetterSubject: spec.DeadLetterSubject,
			NakDelay: spec.NakDelay,
		}
		return d.Legacy.Consume(ctx, legacySpec, handler)
	}
	d.mu.Lock()
	if d.running[name] {
		d.mu.Unlock()
		return fmt.Errorf("host: consumer %s is already fetching", spec.Name)
	}
	consumer := d.consumers[name]
	d.mu.Unlock()
	if consumer == nil {
		if err := d.Ensure(ctx, spec); err != nil {
			return err
		}
		d.mu.Lock()
		consumer = d.consumers[name]
		d.mu.Unlock()
	}
	runCtx, cancel := context.WithCancel(ctx)
	d.mu.Lock()
	d.running[name] = true
	canFetch := d.canFetch
	d.workers.Add(1)
	d.mu.Unlock()
	ended := make(chan struct{})
	go func() {
		defer d.workers.Done()
		defer close(ended)
		defer cancel()
		err := effectrt.RunNamedProcessConsumer(runCtx, consumer, runtime.Engine, spec.Concurrency, effectrt.ProcessConsumerOptions{
			Name: spec.Name, MaxInFlight: spec.MaxAckPending, CanFetch: canFetch, Subject: deliverySubjectMap(spec), Track: d.track,
		})
		d.mu.Lock()
		d.running[name] = false
		d.mu.Unlock()
		if err != nil && runCtx.Err() == nil {
			select {
			case d.failures <- fmt.Errorf("host: consumer %s ended: %w", spec.Name, err):
			default:
			}
		}
	}()
	if err := d.waitFirstFetch(ctx, consumer); err != nil {
		// The consumer did not start: end its fetch loop and wait for it, so a
		// later start of the same type is not refused as already fetching
		// (HST-6 as amended by P-62).
		cancel()
		<-ended
		return err
	}
	return nil
}

// track counts one fetched process delivery until its settlement ends.
func (d *EffectConsumerDriver) track() func() {
	d.inFlight.Add(1)
	return func() { d.inFlight.Add(-1) }
}

// InFlight reports the process deliveries whose settlement has not ended; the
// host's drain waits for it (HST-6).
func (d *EffectConsumerDriver) InFlight() int64 { return d.inFlight.Load() }

// deliverySubjectMap restores the subject a definition declares from the wire
// subject of its durable's deliveries (HST-9: the shadow prefix exists only on
// the wire, so the runtime consumer applies the same unmapping the legacy
// runtimeHandler applies). Misrouted subjects are rejected, never silently
// rewritten across the isolation boundary.
func deliverySubjectMap(spec ConsumerSpec) func(string) (string, error) {
	shadow := false
	for _, subject := range spec.Subjects {
		if strings.HasPrefix(subject, "aegis.shadow.") {
			shadow = true
			break
		}
	}
	if shadow {
		return func(subject string) (string, error) {
			if !strings.HasPrefix(subject, "aegis.shadow.") {
				return "", fmt.Errorf("host: shadow consumer received non-shadow subject")
			}
			return "aegis." + strings.TrimPrefix(subject, "aegis.shadow."), nil
		}
	}
	return func(subject string) (string, error) {
		if strings.HasPrefix(subject, "aegis.shadow.") {
			return "", fmt.Errorf("host: normal consumer received shadow subject")
		}
		return subject, nil
	}
}

func (d *EffectConsumerDriver) waitFirstFetch(ctx context.Context, consumer jetstream.Consumer) error {
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		info, err := consumer.Info(ctx)
		if err == nil && info.NumWaiting >= 1 {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-deadline.C:
			return &FirstFetchError{Err: err}
		case <-ticker.C:
		}
	}
}

// FirstFetchError reports that the server did not hold a first pull of a
// process consumer within 5 s (HST-6 as amended by P-62). At startup it fails
// the start; for a type that becomes eligible while the host runs, the host
// logs WARN `process start deferred` and retries at the next registry update.
type FirstFetchError struct {
	// Err is the last consumer info error, nil when the info was read but
	// reported no waiting pull.
	Err error
}

func (e *FirstFetchError) Error() string {
	if e.Err != nil {
		return "host: first process fetch: " + e.Err.Error()
	}
	return "host: first process fetch was not held by the server"
}

func (e *FirstFetchError) Unwrap() error { return e.Err }

// Close waits for every runtime fetch loop after its caller has cancelled the
// corresponding contexts. The NATS connection is closed by the composition root.
func (d *EffectConsumerDriver) Close() { d.workers.Wait() }

// mappedConsumerManager lets effectrt compare its canonical desired settings
// while the actual durable carries the host-derived normal/shadow identity.
type mappedConsumerManager struct {
	manager effectrt.ConsumerManager
	spec    ConsumerSpec
}

func (m mappedConsumerManager) CreateConsumer(ctx context.Context, stream string, config jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	config.Durable = m.spec.Name
	config.FilterSubjects = append([]string(nil), m.spec.Subjects...)
	consumer, err := m.manager.CreateConsumer(ctx, stream, config)
	return mappedConsumer{Consumer: consumer, spec: m.spec}, err
}
func (m mappedConsumerManager) Consumer(ctx context.Context, stream, _ string) (jetstream.Consumer, error) {
	consumer, err := m.manager.Consumer(ctx, stream, m.spec.Name)
	return mappedConsumer{Consumer: consumer, spec: m.spec}, err
}
func (m mappedConsumerManager) UpdateConsumer(ctx context.Context, stream string, config jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	config.Durable = m.spec.Name
	config.FilterSubjects = append([]string(nil), m.spec.Subjects...)
	consumer, err := m.manager.UpdateConsumer(ctx, stream, config)
	return mappedConsumer{Consumer: consumer, spec: m.spec}, err
}

type mappedConsumer struct {
	jetstream.Consumer
	spec ConsumerSpec
}

func (c mappedConsumer) Info(ctx context.Context) (*jetstream.ConsumerInfo, error) {
	info, err := c.Consumer.Info(ctx)
	if info != nil {
		canonical := canonicalConsumerSpec(c.spec)
		info.Config.Durable = canonical.Name
		info.Config.FilterSubjects = canonical.Subjects
	}
	return info, err
}

func canonicalConsumerSpec(spec ConsumerSpec) ConsumerSpec {
	canonical := spec
	name := strings.TrimPrefix(spec.Name, "shadow-")
	canonical.Name = "proc-" + name
	canonical.Subjects = make([]string, len(spec.Subjects))
	for i, subject := range spec.Subjects {
		canonical.Subjects[i] = subject
		if strings.HasPrefix(subject, "aegis.shadow.") {
			canonical.Subjects[i] = "aegis." + strings.TrimPrefix(subject, "aegis.shadow.")
		}
	}
	return canonical
}

var _ ConsumerDriver = (*EffectConsumerDriver)(nil)
var _ FailureSource = (*EffectConsumerDriver)(nil)
