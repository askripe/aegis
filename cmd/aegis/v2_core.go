package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go/jetstream"
)

type coreTargetService struct {
	conn         *natsx.Conn
	stream       string
	effects      store.Store
	processors   map[string]*effector.Processor
	rechecker    *effector.Rechecker
	manifests    map[string]effector.Manifest
	logger       *slog.Logger
	workers      map[string]context.CancelFunc
	workerGroup  sync.WaitGroup
	workerErrors chan error
	// metrics is the host emitter of the core-target deliveries (OBS-10, OBS-12).
	metrics *metrics.Role

	// HST-6 as amended by P-117 (F-1069): the host hands over its work
	// context (SetWork), stops the fetch loops when its stop begins
	// (StopFetching) and counts the running handlers (InFlight) in its drain.
	mu           sync.Mutex
	work         context.Context
	fetchStopped bool
	fetchGroup   sync.WaitGroup
	inFlight     atomic.Int64
}

// SetWork hands over the host work context: the handlers of fetched
// deliveries run on it and are cancelled only when it ends, at the end of
// host.drain, not when the fetch loops stop (F-1069).
func (s *coreTargetService) SetWork(work context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.work = work
}

// StopFetching ends every fetch loop when the host stop begins and returns
// once none of them fetches any more (or ctx ends). A delivery a loop fetched
// before it ended has started and is counted by InFlight; it keeps running on
// the work context.
func (s *coreTargetService) StopFetching(ctx context.Context) {
	s.mu.Lock()
	s.fetchStopped = true
	s.mu.Unlock()
	s.cancelFetch()
	done := make(chan struct{})
	go func() {
		s.fetchGroup.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// InFlight is the number of fetched core-target deliveries whose handler
// still runs.
func (s *coreTargetService) InFlight() int64 { return s.inFlight.Load() }

// consumerNames returns the durable names of every core-target consumer.
func (s *coreTargetService) consumerNames() []string {
	names := []string{}
	for target, manifest := range s.manifests {
		for name, operation := range manifest.Ops {
			names = append(names, effector.OperationConsumerSpec(target, name, operation).Name)
		}
	}
	if objects, ok := s.manifests["objects"]; ok {
		names = append(names, effector.RecheckConsumerSpec("objects", objects).Name)
	}
	return names
}

func newCoreTargetService(conn *natsx.Conn, instance string, startedAt time.Time, logger *slog.Logger) (*coreTargetService, error) {
	data, err := conn.Store(store.KindData)
	if err != nil {
		return nil, err
	}
	proc, err := conn.Store(store.KindProc)
	if err != nil {
		return nil, err
	}
	effects, err := conn.Store(store.KindEffects)
	if err != nil {
		return nil, err
	}
	core := &registry.Core{
		Buckets: map[string]store.Store{"data": data, "proc": proc, "effects": effects},
		Objects: natsObjectStore{store: conn.Blobs()}, Now: conn.ServerTime,
	}
	service := &coreTargetService{
		conn: conn, stream: "", effects: effects, processors: make(map[string]*effector.Processor),
		manifests: make(map[string]effector.Manifest), logger: logger,
		workers: make(map[string]context.CancelFunc), workerErrors: make(chan error, 1),
	}
	for _, registered := range registry.CoreManifests(instance, buildVersion, startedAt) {
		manifest := effectorCoreManifest(registered)
		service.manifests[manifest.Target] = manifest
		for name, operation := range manifest.Ops {
			processor, err := effector.NewProcessor(manifest.Target, name, operation,
				&coreOperation{core: core, target: manifest.Target, name: name}, effects,
				busEffectorPublisher{publisher: conn.BusV2()}, logger)
			if err != nil {
				return nil, err
			}
			processor.SetServerNow(conn.ServerTime)
			service.processors[manifest.Target+"."+name] = processor
		}
	}
	return service, nil
}

// coreOperationSpec derives the core's consumer spec for one operation. D-18:
// JetStream Object Store has no create-only PUT, so objects.put serializes
// check/create/read-winner behind a single globally pending delivery and a
// single-instance fetch.
func coreOperationSpec(target, name string, operation effector.OperationManifest) effector.ConsumerSpec {
	spec := effector.OperationConsumerSpec(target, name, operation)
	if target == "objects" && name == "put" {
		spec.MaxAckPending = 1
		spec.Concurrency = 1
	}
	return spec
}

func (s *coreTargetService) Start(ctx context.Context, stream string) error {
	s.stream = stream
	for target, manifest := range s.manifests {
		for name, operation := range manifest.Ops {
			spec := coreOperationSpec(target, name, operation)
			if err := ensureEffectorConsumer(ctx, s.conn.JetStream(), stream, spec, false); err != nil {
				return err
			}
			if err := s.startConsumer(ctx, spec, s.processors[target+"."+name]); err != nil {
				return err
			}
		}
	}
	objects := s.manifests["objects"]
	s.rechecker = &effector.Rechecker{
		Target: "objects", Effects: s.effects, Ops: map[string]*effector.Processor{"put": s.processors["objects.put"]},
		Commands: effector.CommandLoaderFunc(func(ctx context.Context, sequence uint64) ([]byte, error) {
			loaded, err := s.conn.BridgeBackend().LoadCommand(ctx, stream, sequence)
			return loaded.Data, err
		}), Log: s.logger,
	}
	spec := effector.RecheckConsumerSpec("objects", objects)
	if err := ensureEffectorConsumer(ctx, s.conn.JetStream(), stream, spec, false); err != nil {
		return err
	}
	return s.startConsumer(ctx, spec, s.rechecker)
}

func (s *coreTargetService) startConsumer(parent context.Context, spec effector.ConsumerSpec, handler deliveryHandler) error {
	consumer, err := s.conn.JetStream().Consumer(parent, s.stream, spec.Name)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	s.mu.Lock()
	if s.workers == nil {
		s.workers = make(map[string]context.CancelFunc)
	}
	s.workers[spec.Name] = cancel
	if s.workerErrors == nil {
		s.workerErrors = make(chan error, 1)
	}
	stopped, work := s.fetchStopped, s.work
	s.mu.Unlock()
	if stopped {
		cancel()
	}
	// The fetch loop runs on ctx; with a host work context attached, the
	// handlers of its deliveries run on the work context instead (F-1069).
	fetchCtx := ctx
	if work != nil {
		fetchCtx = bus.ContextWithWork(ctx, work)
	}
	source := newJetStreamSource(consumer, spec.Concurrency)
	unit := strings.TrimPrefix(spec.FilterSubject, "aegis.cmd.")
	source.instrument(s.metrics, spec.Name, unit)
	source.logger = s.logger
	// PRIM-13: every fetched delivery holds one of the source's free slots and
	// starts at once, so none waits fetched and unstarted behind another one
	// while its AckWait runs.
	// F-1069: the handler runs on the host work context and is counted before
	// the loop can end, so the host drain waits for it; an error caused by the
	// end of the drain is not logged as a failure (P-117).
	startDeliveries := func(deliveries []effector.Delivery) {
		for _, delivery := range deliveries {
			delivery := delivery
			s.inFlight.Add(1)
			s.workerGroup.Add(1)
			go func() {
				defer s.workerGroup.Done()
				defer s.inFlight.Add(-1)
				handlerCtx, release := bus.HandlerContext(fetchCtx)
				defer release()
				deliveryCtx := contextWithDeliveryHook(handlerCtx, delivery)
				if err := handler.Handle(deliveryCtx, delivery); err != nil && handlerCtx.Err() == nil {
					s.logger.Warn("core effect settlement failed", "error", err.Error())
				}
			}()
		}
	}
	s.workerGroup.Add(1)
	s.fetchGroup.Add(1)
	go func() {
		defer s.workerGroup.Done()
		defer s.fetchGroup.Done()
		s.logger.Info("consumer started", "consumer", spec.Name, "subject", spec.FilterSubject)
		pullErrors := pullErrorLimiter{interval: natsx.PullErrorInterval, now: time.Now}
		for ctx.Err() == nil {
			deliveries, err := source.Receive(ctx, spec.Concurrency)
			if err == nil && len(deliveries) > 0 {
				// As the procedure loop does after a message (loop.go);
				// P-150, owner answer E-72 (a) to blocker F-1045 (D-205).
				pullErrors.reset()
			}
			// PRIM-13 (F-1140): the deliveries a fetch returned together with an
			// error each hold a slot; they start as on the error-free path before
			// the error is handled, so no slot is lost.
			startDeliveries(deliveries)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				err = natsx.ConfirmConsumerGone(ctx, consumer, err)
				if natsx.ConsumerGone(err) {
					select {
					case s.workerErrors <- fmt.Errorf("consumer %s ended: %w", spec.Name, err):
					default:
					}
					return
				}
				// IF-22 as amended by P-114: a transient pull failure is
				// retried after 100 ms and logged on the first failure, then
				// only for a changed error or once per 60 s; after a pull that
				// returned deliveries without an error the next failure is
				// logged at once (P-150).
				if pullErrors.log(err.Error()) {
					s.logger.Warn("core consumer pull failed", "consumer", spec.Name, "error", err.Error())
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(100 * time.Millisecond):
				}
				continue
			}
		}
	}()
	return waitEffectorFetch(parent, consumer)
}

// pullErrorLimiter decides which transient pull failures of one core consumer
// are logged: the first one, then a changed error or the same error once the
// interval has passed since it was last logged (P-114, the rule of the
// procedure consumer's `consumer pull error`, IF-24).
type pullErrorLimiter struct {
	interval   time.Duration
	now        func() time.Time
	lastErr    string
	lastLogged time.Time
}

func (l *pullErrorLimiter) log(text string) bool {
	now := l.now()
	if l.lastErr != "" && text == l.lastErr && now.Sub(l.lastLogged) < l.interval {
		return false
	}
	l.lastErr, l.lastLogged = text, now
	return true
}

// reset forgets the last logged error once a pull returned deliveries, so the
// next failure is logged at once, as the procedure loop does after a message.
func (l *pullErrorLimiter) reset() { l.lastErr = "" }

func (s *coreTargetService) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		s.Stop()
		return nil
	case err := <-s.workerErrors:
		s.mu.Lock()
		work := s.work
		s.mu.Unlock()
		if work == nil {
			s.Stop()
			return err
		}
		// F-1069: the terminal error is reported at once, as before; the
		// handlers already started run on the host work context and finish
		// within the host drain this failure starts (P-117; P-154, owner
		// answer E-73 (a) to blocker F-1111, D-219).
		s.cancelFetch()
		return err
	}
}

// cancelFetch ends every fetch loop without waiting for anything.
func (s *coreTargetService) cancelFetch() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, cancel := range s.workers {
		cancel()
	}
}

func (s *coreTargetService) Stop() {
	s.cancelFetch()
	s.workerGroup.Wait()
}

type coreOperation struct {
	core   *registry.Core
	target string
	name   string
}

func (o *coreOperation) Execute(ctx context.Context, request effector.Request) effector.AttemptResult {
	output, failure := o.execute(ctx, request)
	if failure != nil {
		return effector.AttemptResult{Failure: failure}
	}
	return effector.AttemptResult{Output: output}
}

func (o *coreOperation) execute(ctx context.Context, request effector.Request) (map[string]any, *effector.Error) {
	args, err := json.Marshal(request.Command.Args)
	if err != nil {
		return nil, effector.Failure(effector.ClassInvalid, effector.CodeArgsSchema)
	}
	var output any
	switch o.target + "." + o.name {
	case "store.get":
		output, err = o.core.Get(ctx, args)
	case "store.scan":
		output, err = o.core.Scan(ctx, args)
	case "objects.put":
		output, err = o.core.PutObject(ctx, request.Command.Caller.Type, args)
	default:
		return nil, effector.Failure(effector.ClassInvalid, effector.CodeUnknownOperation)
	}
	if err != nil {
		return nil, coreEffectError(err)
	}
	mapped, mapErr := coreOutputMap(output)
	if mapErr != nil {
		return nil, effector.Failure(effector.ClassPermanent, effector.CodeOperationFailed)
	}
	return mapped, nil
}

func (o *coreOperation) Reconcile(ctx context.Context, request effector.Request) effector.ReconcileResult {
	output, failure := o.execute(ctx, request)
	if failure != nil {
		return effector.ReconcileResult{Failure: failure}
	}
	return effector.ReconcileResult{Found: true, Output: output}
}

func coreEffectError(err error) *effector.Error {
	var callErr *registry.CallError
	if errors.As(err, &callErr) {
		return &effector.Error{Class: effector.ErrorClass(callErr.Class), Code: callErr.Code, Message: callErr.Code, Definite: true}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return effector.Failure(effector.ClassTimeout, effector.CodeTimeout)
	}
	return effector.Failure(effector.ClassTransient, effector.CodeStoreUnavailable)
}

func coreOutputMap(output any) (map[string]any, error) {
	encoded, err := json.Marshal(output)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var mapped map[string]any
	if err := decoder.Decode(&mapped); err != nil {
		return nil, err
	}
	return mapped, nil
}

func effectorCoreManifest(input registry.Manifest) effector.Manifest {
	manifest := effector.Manifest{
		V: input.V, Target: input.Target, Version: input.Version, Instance: input.Instance,
		StartedAt: input.StartedAt, ReplicasMax: input.ReplicasMax, Gates: map[string]string{},
		Ops: make(map[string]effector.OperationManifest, len(input.Ops)),
	}
	for name, operation := range input.Ops {
		manifest.Ops[name] = effectorCoreOperation(operation)
	}
	return manifest
}

func effectorCoreOperation(input registry.Operation) effector.OperationManifest {
	operation := effector.OperationManifest{
		Class: effector.OperationClass(input.Class), ArgsSchema: rawSchemaMap(input.ArgsSchema),
		OutputSchema: rawSchemaMap(input.OutputSchema), Outcomes: append([]string{}, input.Outcomes...),
		Errors: []effector.ErrorDescriptor{}, Limits: effector.Limits{
			Concurrency: input.Limits.Concurrency, MaxInFlight: input.Limits.MaxInFlight,
			AttemptTimeout: input.Limits.AttemptTimeout.Duration, MaxAttempts: input.Limits.MaxAttempts,
			Backoff: input.Limits.Backoff.Duration, BackoffMax: input.Limits.BackoffMax.Duration,
			DeferMax: input.Limits.DeferMax, LockMax: input.Limits.LockMax, RepeatMax: input.Limits.RepeatMax,
			HoldMax: input.Limits.HoldMax.Duration, RateKeys: append([]string{}, input.Limits.RateKeys...),
		},
	}
	for _, descriptor := range input.Errors {
		operation.Errors = append(operation.Errors, effector.ErrorDescriptor{Class: effector.ErrorClass(descriptor.Class), Code: descriptor.Code})
	}
	if input.Reconcile != nil {
		operation.Reconcile = &effector.ReconcileSpec{Grace: input.Reconcile.Grace.Duration}
	}
	return operation
}

func rawSchemaMap(raw json.RawMessage) map[string]any {
	var output map[string]any
	_ = json.Unmarshal(raw, &output)
	return output
}

type natsObjectStore struct{ store jetstream.ObjectStore }

func (s natsObjectStore) Info(ctx context.Context, name string) (registry.ObjectInfo, error) {
	info, err := s.store.GetInfo(ctx, name)
	if err != nil {
		return registry.ObjectInfo{}, objectStoreError(err)
	}
	return registryObjectInfo(info), nil
}

func (s natsObjectStore) Read(ctx context.Context, name string) (registry.ObjectInfo, []byte, error) {
	data, err := s.store.GetBytes(ctx, name)
	if err != nil {
		return registry.ObjectInfo{}, nil, objectStoreError(err)
	}
	info, err := s.store.GetInfo(ctx, name)
	if err != nil {
		return registry.ObjectInfo{}, nil, objectStoreError(err)
	}
	return registryObjectInfo(info), data, nil
}

func (s natsObjectStore) Create(ctx context.Context, name string, content []byte, metadata map[string]string) (registry.ObjectInfo, error) {
	if _, err := s.store.GetInfo(ctx, name); err == nil {
		return registry.ObjectInfo{}, store.ErrExists
	} else if !errors.Is(err, jetstream.ErrObjectNotFound) {
		return registry.ObjectInfo{}, objectStoreError(err)
	}
	info, err := s.store.Put(ctx, jetstream.ObjectMeta{Name: name, Metadata: cloneMetadata(metadata)}, bytes.NewReader(content))
	if err != nil {
		return registry.ObjectInfo{}, err
	}
	return registryObjectInfo(info), nil
}

func registryObjectInfo(info *jetstream.ObjectInfo) registry.ObjectInfo {
	if info == nil {
		return registry.ObjectInfo{}
	}
	return registry.ObjectInfo{
		Name: info.Name, Size: info.Size, SHA256: objectDigestHex(info.Digest),
		Metadata: cloneMetadata(info.Metadata),
	}
}

func objectDigestHex(digest string) string {
	encoded := strings.TrimPrefix(digest, "SHA-256=")
	var decoded []byte
	var err error
	for _, encoding := range []*base64.Encoding{base64.RawURLEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.StdEncoding} {
		decoded, err = encoding.DecodeString(encoded)
		if err == nil {
			return hex.EncodeToString(decoded)
		}
	}
	return ""
}

func objectStoreError(err error) error {
	if errors.Is(err, jetstream.ErrObjectNotFound) {
		return fmt.Errorf("%w: %w", registry.ErrObjectNotFound, err)
	}
	return err
}

func cloneMetadata(input map[string]string) map[string]string {
	output := make(map[string]string, len(input))
	for key, value := range input {
		output[key] = value
	}
	return output
}

var _ registry.ObjectStore = natsObjectStore{}
