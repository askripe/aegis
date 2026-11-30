package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

var ErrStoppedBeforeStart = errors.New("host: stopped before start completed")

// errDrainEnded is the cause of the work context's cancellation at stop.
var errDrainEnded = errors.New("host: drain ended")

// inFlightReporter is implemented by a consumer driver whose process
// deliveries are handled outside the handler the host passes to Start (the
// effect runtime driver); the drain waits for them too.
type inFlightReporter interface {
	InFlight() int64
}

// Fetcher is a host participant that fetches its own deliveries outside the
// consumer driver: the core effector targets served inside the host. HST-6 as
// amended by P-117 applies to it as to the process consumers (F-1069): the
// host hands it the work context before the components start, stops its
// fetching when the stop begins, and counts its running handlers in the
// delivery drain, so they are cancelled only when they are done or host.drain
// ends.
type Fetcher interface {
	// SetWork hands over the context that bounds the handlers of the
	// deliveries it fetches.
	SetWork(work context.Context)
	// StopFetching ends every fetch loop and returns once none fetches any
	// more or ctx ends; deliveries already fetched keep running.
	StopFetching(ctx context.Context)
	// InFlight is the number of fetched deliveries whose handler still runs.
	InFlight() int64
}

// StartError identifies a failed startup step. Runtime failures after Activate
// use RunError, preserving the process exit-status distinction of IF-21/IF-22.
type StartError struct{ Err error }

func (e *StartError) Error() string { return e.Err.Error() }
func (e *StartError) Unwrap() error { return e.Err }

type RunError struct{ Err error }

func (e *RunError) Error() string { return e.Err.Error() }
func (e *RunError) Unwrap() error { return e.Err }

// ModuleRegistration is the REG-7 startup projection handed to the real
// registry package. The registry owns heartbeats, catalog CAS and liveness.
type ModuleRegistration struct {
	Type             string
	Instance         string
	DefinitionRev    string
	SettingsRevision string
	Callable         bool
	Keyed            bool
	Targets          []string
	DynamicTargets   []string
	ArgsSchema       any
	OutputSchema     any
}

// ModuleHeartbeat is the subset needed by definition-skew detection.
type ModuleHeartbeat struct {
	Type          string
	Instance      string
	DefinitionRev string
	Live          bool
}

// Halt is the current runtime-owned halt.<type> state.
type Halt struct {
	Failures int
	Halted   bool
	LastOp   string
}

// RegistryView is informational only: the monitor never evaluates a process
// transition from it. Snapshot supplies GET /v1/registry without exposing
// internal registry storage or credentials.
type RegistryView struct {
	Modules  []ModuleHeartbeat
	Halted   map[string]Halt
	Snapshot any
}

// Admission is the REG-8 decision for one enabled process type.
type Admission struct {
	UnknownTargets     []string
	UnavailableTargets []string
	// ReportedTargets are the entries of UnknownTargets that the registry's
	// load controller blocks on and has already logged as ERROR
	// `process blocked` (with its reason); the host logs the record only for
	// host-only reasons (load_not_ready, target_disabled:<t>).
	ReportedTargets []string
}

func (a Admission) Blocked() bool { return len(a.UnknownTargets) > 0 }

// TypeRegistrar is implemented by the real registry load controller adapter.
type TypeRegistrar interface {
	EnsureType(ctx context.Context, definition Type) error
}

// TypeDisabler is implemented by the registry facade: it records a type
// disabled while the host runs (EFR-22 after an EFC-15 registration
// rejection) so dependents are blocked target_disabled and the instance's
// mod.<type> entry is removed.
type TypeDisabler interface {
	DisableType(ctx context.Context, processType string, reason error) error
}

// RegistryRechecker recomputes admission after a registry/catalog change. It
// never evaluates a process transition.
type RegistryRechecker interface {
	Recheck(ctx context.Context) error
}

// Registry is the host's narrow integration contract with internal/registry.
type Registry interface {
	// Start starts watches, waits for their initial view or registry.load_grace
	// (IF-15), and returns only after the host's initial/core heartbeat has
	// succeeded. Readiness waits for delivery of the initial view (HST-6).
	Start(ctx context.Context) error
	// InitialView is closed once the initial registry and catalog view was
	// delivered, also when that happens after registry.load_grace.
	InitialView() <-chan struct{}
	// RegisterModule performs startup catalog registration and the first live
	// heartbeat for the module before returning.
	RegisterModule(ctx context.Context, registration ModuleRegistration) error
	Updates() <-chan struct{}
	View() RegistryView
	Admission(processType string) Admission
	// DeleteInstance deletes every registry key owned by this instance.
	DeleteInstance(ctx context.Context) error
}

// Component is one host participant. Start is synchronous through its startup
// barrier; Stop releases any lease it owns before returning.
type Component interface {
	Name() string
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

// FailureSource is implemented by components with an asynchronous loop.
type FailureSource interface {
	Failures() <-chan error
}

// PendingFlusher persists already committed work before leases are released.
type PendingFlusher interface {
	Flush(ctx context.Context) error
}

// Consumer is the ingest stage or one ordered migration procedure.
type Consumer struct {
	Spec    ConsumerSpec
	Handler bus.Handler
}

// Options supplies already loaded definitions and real runtime components.
// No external upstream client or credential is part of this structure.
type Options struct {
	Instance   string
	Host       config.HostConfig
	Registry   Registry
	Driver     ConsumerDriver
	Publisher  bus.V2
	Types      []Type
	Ingest     *Consumer
	Bridge     Component
	Scheduler  Component
	Sweep      Component
	Procedures []Consumer
	Pending    []PendingFlusher
	// Fetchers are the participants that fetch their own deliveries (the core
	// targets); the host drains them as it drains its consumers (F-1069).
	Fetchers []Fetcher

	// Failures normally comes from natsx.Conn.Failed. Component FailureSources
	// are folded into the same terminal error stream.
	Failures <-chan error
	Logger   *slog.Logger
	Now      func() time.Time
	// ServerVersion reports the connected NATS server's version (EFR-2). When
	// set, host startup fails naming the version before any consumer is created
	// if the server is older than the process runtime's 2.10 floor.
	ServerVersion func() string
	// RetryInterval controls host-started publication retries; zero = 2s.
	RetryInterval time.Duration
	// Metrics receives REG-8 load-time target rejections (OBS-11); nil = none.
	Metrics Metrics
	// Registrations are the EFC-15 startup hand-overs per process type; a type
	// absent from the map declares none and is never gated.
	Registrations map[string]TypeRegistrations
	// RegistrationCatalog is the catalog store receiving reg.<target>.<type>.
	RegistrationCatalog store.Store
	// RegistrationRegistry is the registry store read for the live effector
	// heartbeat reports the start gate decides on.
	RegistrationRegistry store.Store
	// RegistrationVersion is compared against effector manifest versions;
	// reports from other versions are log-only (EFC-15).
	RegistrationVersion string
}

// Metrics is the host-owned metric surface; *metrics.Role implements it.
type Metrics interface {
	TargetCheckRejected(processType, phase, target string)
}

type processState struct {
	definition Type
	spec       ConsumerSpec
	admission  Admission
	halted     bool
	running    bool
	cancel     context.CancelFunc
	inFlight   atomic.Int64
	lastBlock  string
	lastHalt   bool
	// registrations is the EFC-15 hand-over of this type; registrationPath
	// remembers the last deciding rejection to log a state change once.
	registrations    TypeRegistrations
	registrationPath string
	// activated is set once the type's mod.<type> entry and consumer exist.
	// A type with registrations is activated only after its start gate
	// accepts, so a rejected one never gets either (EFR-22).
	activated bool
}

// Service owns host consumers and participants but not the NATS connection or
// the admin listener. This lets combined roles retain independent lifecycles.
type Service struct {
	opts   Options
	mapper SubjectMapper
	logger *slog.Logger
	now    func() time.Time
	types  map[string]*processState
	order  []string
	ready  atomic.Bool
	live   atomic.Bool
	active atomic.Bool

	ctx    context.Context
	cancel context.CancelCauseFunc
	errors chan error
	// work bounds the handlers of fetched deliveries: the stop cancels it only
	// when the delivery drain ends (HST-6 as amended by P-117).
	work       context.Context
	workCancel context.CancelCauseFunc

	control          sync.Mutex
	started          bool
	stopped          bool
	stageCancel      context.CancelFunc
	procedureCancels []context.CancelFunc
	components       []Component
	workers          sync.WaitGroup

	skewSeen    map[string]bool
	auxInFlight atomic.Int64
}

// NewService validates the complete local host shape without doing I/O.
func NewService(opts Options) (*Service, error) {
	if opts.Instance == "" {
		return nil, fmt.Errorf("host: instance id is required")
	}
	if opts.Registry == nil || opts.Driver == nil || opts.Publisher == nil {
		return nil, fmt.Errorf("host: registry, consumer driver and publisher are required")
	}
	if opts.Bridge == nil || opts.Scheduler == nil || opts.Sweep == nil || opts.Ingest == nil {
		return nil, fmt.Errorf("host: advisory bridge, scheduler, sweep and ingest are required")
	}
	mapper, err := NewSubjectMapper(opts.Host.Mode)
	if err != nil {
		return nil, err
	}
	selected, err := SelectTypes(opts.Types, opts.Host.Enable)
	if err != nil {
		return nil, err
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	s := &Service{
		opts: opts, mapper: mapper, logger: logger, now: now,
		types: make(map[string]*processState), errors: make(chan error, 1),
		skewSeen: make(map[string]bool),
	}
	for _, definition := range selected {
		state := &processState{definition: definition, registrations: opts.Registrations[definition.Name]}
		if definition.SettingsError != nil {
			logger.Error("process settings rejected", "type", definition.Name, "error", definition.SettingsError.Error())
			s.types[definition.Name] = state
			s.order = append(s.order, definition.Name)
			continue
		}
		spec, err := ProcessConsumer(mapper, definition, opts.Host.Type(definition.Name))
		if err != nil {
			return nil, err
		}
		state.spec = spec
		s.types[definition.Name] = state
		s.order = append(s.order, definition.Name)
	}
	return s, nil
}

// Ready is the readiness queried by the shared admin endpoint.
func (s *Service) Ready() bool { return s.ready.Load() }

// Live remains true until the coordinated stop starts.
func (s *Service) Live() bool { return s.live.Load() }

// Errors delivers the first asynchronous terminal failure after startup.
func (s *Service) Errors() <-chan error { return s.errors }

// Start performs IF-15's host order and stops before readiness. The composition
// root opens admin HTTP after this return and then calls Activate.
func (s *Service) Start(parent context.Context) (returnErr error) {
	s.control.Lock()
	if s.started {
		s.control.Unlock()
		return fmt.Errorf("host: service already started")
	}
	s.started = true
	s.control.Unlock()
	s.ctx, s.cancel = context.WithCancelCause(parent)
	s.work, s.workCancel = context.WithCancelCause(context.WithoutCancel(parent))
	s.live.Store(true)
	defer func() {
		if returnErr != nil {
			drain := s.opts.Host.Drain
			if drain == 0 {
				drain = 25 * time.Second
			}
			cleanupCtx, cancel := context.WithTimeout(context.Background(), drain)
			_ = s.Stop(cleanupCtx)
			cancel()
		}
	}()
	startErr := func(err error) error {
		if parent.Err() != nil {
			return ErrStoppedBeforeStart
		}
		return &StartError{Err: err}
	}

	// EFR-2: with any process type enabled, startup fails naming the server
	// version before any consumer is created.
	if err := s.checkProcessRuntimeFloor(); err != nil {
		return startErr(err)
	}

	if err := s.opts.Registry.Start(s.ctx); err != nil {
		return startErr(fmt.Errorf("host: registry initial view: %w", err))
	}
	if source, ok := s.opts.Registry.(FailureSource); ok {
		s.watchFailures(source.Failures())
	}
	for _, name := range s.order {
		state := s.types[name]
		if state.definition.SettingsError != nil || len(state.registrations.Targets) > 0 {
			// A type with registrations is registered by activateType once
			// its EFC-15 start gate accepts.
			continue
		}
		if err := s.registerModule(state); err != nil {
			return startErr(err)
		}
	}
	s.observeRegistry()

	// EFC-15: write reg.<target>.<process type> before any consumer starts, so
	// the effectors' registration managers can validate the hand-over and the
	// start gate below has a report to decide on.
	if err := s.writeRegistrations(); err != nil {
		return startErr(err)
	}

	for _, fetcher := range s.opts.Fetchers {
		fetcher.SetWork(s.work)
	}
	for _, component := range []Component{s.opts.Bridge, s.opts.Scheduler, s.opts.Sweep} {
		if err := component.Start(s.ctx); err != nil {
			return startErr(fmt.Errorf("host: start %s: %w", component.Name(), err))
		}
		s.components = append(s.components, component)
		if source, ok := component.(FailureSource); ok {
			s.watchFailures(source.Failures())
		}
	}

	stage := *s.opts.Ingest
	stage.Spec.Name = s.mapper.IngestConsumer()
	if stage.Spec.AckWait == 0 {
		stage.Spec.AckWait = ProcessAckWait
	}
	if stage.Spec.MaxDeliver == 0 {
		stage.Spec.MaxDeliver = ProcessMaxDeliver
	}
	if stage.Spec.Concurrency == 0 {
		stage.Spec.Concurrency = 1
	}
	if stage.Spec.MaxAckPending == 0 {
		stage.Spec.MaxAckPending = stage.Spec.Concurrency
	}
	if stage.Handler == nil {
		return startErr(fmt.Errorf("host: ingest handler is required"))
	}
	stage.Spec.Subjects = nil
	for _, subject := range s.opts.Ingest.Spec.Subjects {
		mapped, err := s.mapper.Subject(subject)
		if err != nil {
			return startErr(fmt.Errorf("host: ingest: %w", err))
		}
		stage.Spec.Subjects = append(stage.Spec.Subjects, mapped)
	}
	stageCtx, stageCancel := context.WithCancel(bus.ContextWithWork(s.ctx, s.work))
	s.stageCancel = stageCancel
	if err := s.opts.Driver.Start(stageCtx, stage.Spec, s.trackAux(stage.Handler)); err != nil {
		return startErr(fmt.Errorf("host: start ingest: %w", err))
	}
	for _, name := range s.order {
		state := s.types[name]
		if state.definition.SettingsError != nil {
			continue
		}
		// A type with registrations creates its consumer in activateType once
		// its EFC-15 start gate accepts; its REG-8 load evaluation starts now.
		if len(state.registrations.Targets) == 0 {
			if err := s.ensureConsumer(state); err != nil {
				return startErr(err)
			}
			state.activated = true
		}
		if registrar, ok := s.opts.Registry.(TypeRegistrar); ok {
			if err := registrar.EnsureType(s.ctx, state.definition); err != nil {
				return startErr(fmt.Errorf("host: register load type %s: %w", name, err))
			}
		}
	}
	if err := s.startEligibleTypes(); err != nil {
		return startErr(err)
	}
	for _, procedure := range s.opts.Procedures {
		if procedure.Handler == nil {
			return startErr(fmt.Errorf("host: procedure %s has no handler", procedure.Spec.Name))
		}
		if procedure.Spec.Concurrency == 0 {
			procedure.Spec.Concurrency = 1
		}
		if procedure.Spec.MaxAckPending == 0 {
			procedure.Spec.MaxAckPending = 1
		}
		procedure.Spec.Name = strings.TrimPrefix(procedure.Spec.Name, "proc-")
		declaredSubjects := procedure.Spec.Subjects
		procedure.Spec.Subjects = nil
		for _, subject := range declaredSubjects {
			mapped, err := s.mapper.Subject(subject)
			if err != nil {
				return startErr(fmt.Errorf("host: procedure: %w", err))
			}
			procedure.Spec.Subjects = append(procedure.Spec.Subjects, mapped)
		}
		pctx, pcancel := context.WithCancel(bus.ContextWithWork(s.ctx, s.work))
		if err := s.opts.Driver.Start(pctx, procedure.Spec, s.trackAux(procedure.Handler)); err != nil {
			pcancel()
			return startErr(fmt.Errorf("host: start procedure %s: %w", procedure.Spec.Name, err))
		}
		s.procedureCancels = append(s.procedureCancels, pcancel)
	}
	s.watchFailures(s.opts.Failures)
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		s.registryLoop()
	}()
	return nil
}

// Activate marks the started host active. The host reports ready and
// publishes aegis.host.started once per start only when its registry watch has
// delivered the initial view (HST-6); until then its types start and block as
// usual (REG-8), and a stop before delivery publishes nothing.
func (s *Service) Activate() error {
	s.control.Lock()
	defer s.control.Unlock()
	if !s.started || s.stopped || s.ctx == nil || s.ctx.Err() != nil {
		return fmt.Errorf("host: cannot activate an unstarted service")
	}
	if s.active.Swap(true) {
		return nil
	}
	delivered := s.opts.Registry.InitialView()
	select {
	case <-delivered:
		s.ready.Store(true)
		s.publishStarted()
		return nil
	default:
	}
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		select {
		case <-s.ctx.Done():
			return
		case <-delivered:
		}
		s.control.Lock()
		defer s.control.Unlock()
		if s.stopped || s.ctx.Err() != nil {
			return
		}
		s.ready.Store(true)
		s.publishStarted()
	}()
	return nil
}

// Run is a convenience for standalone host tests and simple composition.
func (s *Service) Run(ctx context.Context) error {
	if err := s.Start(ctx); err != nil {
		return err
	}
	if err := s.Activate(); err != nil {
		return err
	}
	var runErr error
	select {
	case <-ctx.Done():
	case err := <-s.errors:
		runErr = &RunError{Err: err}
	}
	drain := s.opts.Host.Drain
	if drain == 0 {
		drain = 25 * time.Second
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), drain)
	defer cancel()
	_ = s.Stop(stopCtx)
	return runErr
}

// Stop follows HST-6: stop fetching, bounded delivery drain, pending flush,
// lease release in reverse order, then instance registry deletion.
func (s *Service) Stop(ctx context.Context) error {
	s.control.Lock()
	if s.stopped {
		s.control.Unlock()
		return nil
	}
	s.stopped = true
	s.ready.Store(false)
	s.live.Store(false)
	if s.stageCancel != nil {
		s.stageCancel()
	}
	for _, cancel := range s.procedureCancels {
		cancel()
	}
	for _, state := range s.types {
		if state.cancel != nil {
			state.cancel()
			state.running = false
		}
	}
	s.control.Unlock()
	// F-1069: the fetchers outside the driver (the core targets) stop
	// fetching here too, before the drain, so their deliveries already
	// fetched are counted by it and nothing is fetched while it runs.
	for _, fetcher := range s.opts.Fetchers {
		fetcher.StopFetching(ctx)
	}

	// HST-6 as amended by P-117: fetching has stopped; the handlers of
	// fetched deliveries finish on the work context, which is cancelled only
	// when they are done or host.drain ends. A handler cancelled then leaves its
	// delivery for redelivery after AckWait without a handler-failure record.
	s.waitDeliveries(ctx)
	if s.workCancel != nil {
		s.workCancel(errDrainEnded)
	}
	// F-1128 (HST-6 as amended by P-156, owner answer E-73 (a) to blocker
	// F-1127, D-228): the pending flush,
	// the component stops (lease release) and the registry deletion run after
	// the drain on one context that ignores the end of ctx and is bounded by
	// postDrainGrace, so a handler that held the whole host.drain does not
	// leave them on an expired deadline.
	postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), postDrainGrace)
	defer cancelPost()
	for _, pending := range s.opts.Pending {
		if err := pending.Flush(postCtx); err != nil {
			s.logger.Warn("pending flush failed", "error", err.Error())
		}
	}
	for i := len(s.components) - 1; i >= 0; i-- {
		if err := s.components[i].Stop(postCtx); err != nil {
			s.logger.Warn("component stop failed", "component", s.components[i].Name(), "error", err.Error())
		}
	}
	if err := s.opts.Registry.DeleteInstance(postCtx); err != nil {
		s.logger.Warn("registry deregistration failed", "instance", s.opts.Instance, "error", err.Error())
	}
	if s.cancel != nil {
		s.cancel(nil)
	}
	done := make(chan struct{})
	go func() { s.workers.Wait(); close(done) }()
	select {
	case <-done:
	case <-postCtx.Done():
	}
	return nil
}

// postDrainGrace bounds the host's stop steps after host.drain (pending
// flush, component stops, registry deletion; HST-6). It is the bound the
// scheduler and outbox already give their lease release (F-1128, P-156,
// owner answer E-73 (a) to blocker F-1127, D-228). A test may shorten it.
var postDrainGrace = 5 * time.Second

// checkProcessRuntimeFloor enforces the effect runtime's NATS 2.10 floor
// (EFR-2) when at least one enabled process type would create a consumer; a
// type disabled by rejected settings creates none and does not enable it.
func (s *Service) checkProcessRuntimeFloor() error {
	if s.opts.ServerVersion == nil {
		return nil
	}
	for _, name := range s.order {
		if s.types[name].definition.SettingsError == nil {
			if err := effectrt.CheckNATSVersion(s.opts.ServerVersion()); err != nil {
				return fmt.Errorf("host: %w", err)
			}
			return nil
		}
	}
	return nil
}

func (s *Service) startEligibleTypes() error {
	if checker, ok := s.opts.Registry.(RegistryRechecker); ok {
		if err := checker.Recheck(s.ctx); err != nil {
			return fmt.Errorf("host: registry load check: %w", err)
		}
	}
	for _, name := range s.order {
		state := s.types[name]
		if state.definition.SettingsError != nil {
			continue
		}
		open, err := s.gateRegistrations(state)
		if err != nil {
			return err
		}
		if !open {
			continue
		}
		state.admission = s.opts.Registry.Admission(name)
		state.halted = s.opts.Registry.View().Halted[name].Halted
		s.logAdmission(state)
		if state.admission.Blocked() || state.halted {
			continue
		}
		if err := s.startType(state); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) startType(state *processState) error {
	if state.running {
		return nil
	}
	if s.stopped {
		return context.Canceled
	}
	ctx, cancel := context.WithCancel(bus.ContextWithWork(s.ctx, s.work))
	handler := s.trackDelivery(state, state.definition.Handler)
	if err := s.opts.Driver.Start(ctx, state.spec, handler); err != nil {
		cancel()
		return fmt.Errorf("host: start consumer %s: %w", state.spec.Name, err)
	}
	state.cancel = cancel
	state.running = true
	return nil
}

// registerModule writes the type's REG-7 catalog record and live
// mod.<type>.<instance> entry.
func (s *Service) registerModule(state *processState) error {
	d := state.definition
	if err := s.opts.Registry.RegisterModule(s.ctx, ModuleRegistration{
		Type: d.Name, Instance: s.opts.Instance, DefinitionRev: d.DefinitionRev,
		SettingsRevision: d.SettingsRevision, Callable: d.Callable, Keyed: d.Keyed,
		Targets: append([]string(nil), d.Targets...), DynamicTargets: d.DynamicTargets,
		ArgsSchema: d.ArgsSchema, OutputSchema: d.OutputSchema,
	}); err != nil {
		return fmt.Errorf("host: register %s: %w", d.Name, err)
	}
	return nil
}

// ensureConsumer creates the type's durable consumer without fetching.
func (s *Service) ensureConsumer(state *processState) error {
	if err := s.opts.Driver.Ensure(s.ctx, state.spec); err != nil {
		return fmt.Errorf("host: ensure consumer %s: %w", state.spec.Name, err)
	}
	return nil
}

// activateType performs the deferred startup steps of a type whose EFC-15
// start gate accepted: the module registration, then the consumer.
func (s *Service) activateType(state *processState) error {
	if state.activated {
		return nil
	}
	if err := s.registerModule(state); err != nil {
		return err
	}
	if err := s.ensureConsumer(state); err != nil {
		return err
	}
	state.activated = true
	return nil
}

func (s *Service) stopType(state *processState) {
	if state.cancel != nil {
		state.cancel()
	}
	state.running = false
	state.cancel = nil
}

func (s *Service) trackDelivery(state *processState, handler bus.Handler) bus.Handler {
	return func(ctx context.Context, message bus.Message) error {
		state.inFlight.Add(1)
		defer state.inFlight.Add(-1)
		return handler(ctx, message)
	}
}

func (s *Service) trackAux(handler bus.Handler) bus.Handler {
	return func(ctx context.Context, message bus.Message) error {
		s.auxInFlight.Add(1)
		defer s.auxInFlight.Add(-1)
		return handler(ctx, message)
	}
}

func (s *Service) waitDeliveries(ctx context.Context) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	reporter, _ := s.opts.Driver.(inFlightReporter)
	for {
		busy := s.auxInFlight.Load() > 0
		if reporter != nil && reporter.InFlight() > 0 {
			busy = true
		}
		for _, fetcher := range s.opts.Fetchers {
			if fetcher.InFlight() > 0 {
				busy = true
			}
		}
		for _, state := range s.types {
			if state.inFlight.Load() > 0 {
				busy = true
				break
			}
		}
		if !busy {
			return
		}
		select {
		case <-ctx.Done():
			s.logger.Warn("host drain deadline exceeded")
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) registryLoop() {
	updates := s.opts.Registry.Updates()
	for {
		select {
		case <-s.ctx.Done():
			return
		case _, ok := <-updates:
			if !ok {
				if s.ctx.Err() == nil {
					s.fail(fmt.Errorf("host: registry watch ended"))
				}
				return
			}
			s.control.Lock()
			if s.stopped {
				s.control.Unlock()
				return
			}
			if checker, ok := s.opts.Registry.(RegistryRechecker); ok {
				if err := checker.Recheck(s.ctx); err != nil {
					s.fail(fmt.Errorf("host: registry load check: %w", err))
				}
			}
			s.observeRegistry()
			for _, name := range s.order {
				state := s.types[name]
				if state.definition.SettingsError != nil {
					continue
				}
				// EFR-29: a halted type that is already activated stops
				// fetching even when its EFC-15 gate has fallen back to
				// pending (for example while no current effector reports).
				if state.activated && state.running && s.opts.Registry.View().Halted[name].Halted {
					state.halted = true
					s.stopType(state)
				}
				// EFC-15: a type whose registration has not been accepted yet
				// waits here; a rejection disables it under EFR-22.
				open, err := s.gateRegistrations(state)
				if err != nil {
					// A failed deferred registration or consumer creation
					// ends the host like a failed consumer start below.
					s.fail(err)
					continue
				}
				if !open {
					continue
				}
				state.admission = s.opts.Registry.Admission(name)
				state.halted = s.opts.Registry.View().Halted[name].Halted
				s.logAdmission(state)
				if state.halted {
					s.stopType(state)
					continue
				}
				// A running type is not stopped because a target later becomes
				// unknown (REG-8); only a halt stops an active type.
				if !state.running && !state.admission.Blocked() {
					if err := s.startType(state); err != nil {
						// HST-6 as amended by P-62: a type that becomes
						// eligible while the host runs and whose first pull
						// is not held within 5 s is retried at the next
						// registry update; the host stays ready. Any other
						// start failure ends the host.
						var deferred *FirstFetchError
						if errors.As(err, &deferred) {
							s.logger.Warn("process start deferred", "type", name, "consumer", state.spec.Name, "error", err.Error())
						} else {
							s.fail(err)
						}
					}
				}
			}
			s.control.Unlock()
		}
	}
}

func (s *Service) observeRegistry() {
	view := s.opts.Registry.View()
	for _, name := range s.order {
		local := s.types[name].definition.DefinitionRev
		for _, remote := range view.Modules {
			if !remote.Live || remote.Type != name || remote.DefinitionRev == "" || remote.DefinitionRev == local {
				continue
			}
			key := name + "\x00" + local + "\x00" + remote.DefinitionRev
			if !s.skewSeen[key] {
				s.skewSeen[key] = true
				s.logger.Warn("definition skew", "type", name, "local_def_rev", local, "remote_def_rev", remote.DefinitionRev)
			}
		}
	}
}

func (s *Service) logAdmission(state *processState) {
	blocked := strings.Join(state.admission.UnknownTargets, ",")
	if blocked != "" && blocked != state.lastBlock {
		// F-964: the registry's load controller already logs ERROR
		// `process blocked` for the targets it blocks on; the host record is
		// only for its own reasons (load_not_ready, target_disabled:<t>).
		hostOnly := false
		for _, target := range state.admission.UnknownTargets {
			if !slices.Contains(state.admission.ReportedTargets, target) {
				hostOnly = true
				break
			}
		}
		if hostOnly {
			s.logger.Error("process blocked", "type", state.definition.Name, "targets", blocked)
		}
		if s.opts.Metrics != nil {
			for _, target := range state.admission.UnknownTargets {
				if target == "load_not_ready" {
					continue
				}
				s.opts.Metrics.TargetCheckRejected(state.definition.Name, "load", strings.TrimPrefix(target, "target_disabled:"))
			}
		}
	}
	state.lastBlock = blocked
	// WARN `target unavailable` is the load controller's record, written on
	// every state change of the target (F-964); the host writes none.
	haltKey := state.definition.Name
	if state.halted && !state.lastHalt {
		halt := s.opts.Registry.View().Halted[haltKey]
		s.logger.Error("module halted", "type", haltKey, "failures", halt.Failures, "last_op", halt.LastOp)
	}
	state.lastHalt = state.halted
}

func (s *Service) watchFailures(failures <-chan error) {
	if failures == nil {
		return
	}
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		select {
		case <-s.ctx.Done():
		case err, ok := <-failures:
			if ok && err != nil {
				s.fail(err)
			} else if !ok && s.ctx.Err() == nil {
				s.fail(fmt.Errorf("host: component failure channel ended"))
			}
		}
	}()
}

func (s *Service) fail(err error) {
	if err == nil || s.ctx == nil || s.ctx.Err() != nil {
		return
	}
	select {
	case s.errors <- err:
	default:
	}
	s.cancel(err)
}

func (s *Service) publishStarted() {
	payload, _ := json.Marshal(struct {
		V        int    `json:"v"`
		Instance string `json:"instance"`
		At       string `json:"at"`
	}{V: 1, Instance: s.opts.Instance, At: s.now().UTC().Format("2006-01-02T15:04:05.000Z07:00")})
	interval := s.opts.RetryInterval
	if interval == 0 {
		interval = 2 * time.Second
	}
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		warned := false
		for {
			_, err := s.opts.Publisher.PublishMessage(s.ctx, bus.Publication{
				Subject: s.mapper.MustSubject("aegis.host.started"),
				MsgID:   "host-started:" + s.opts.Instance, Data: payload,
			})
			if err == nil {
				return
			}
			if s.ctx.Err() != nil {
				return
			}
			if !warned {
				s.logger.Warn("host start event failed", "instance", s.opts.Instance, "error", err.Error())
				warned = true
			}
			timer := time.NewTimer(interval)
			select {
			case <-s.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
}
