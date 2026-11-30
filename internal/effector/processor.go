package effector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
	"go.opentelemetry.io/otel/trace"
)

// Publisher is satisfied by bus.Bus. Every publish waits for its PubAck.
type Publisher interface {
	Publish(ctx context.Context, subject, msgID string, data []byte) (seq uint64, err error)
}

// Delivery exposes explicit EFC settlement, including a per-delivery NAK delay.
type Delivery interface {
	Data() []byte
	Seq() uint64
	NumDelivered() uint64
	InProgress(context.Context) error
	Ack(context.Context) error
	Term(context.Context) error
	Nak(context.Context, time.Duration) error
}

// Request is one operation invocation. Repeat is true only after a reliable
// reconciliation miss and always carries the same semantic identity.
// InProgress is the delivery's heartbeat; an operation that waits inside the
// instance (RLM-5 hold) sends it at AckWait/3 intervals (EFC-5).
type Request struct {
	Command    Command
	Attempt    int
	Repeat     bool
	Identity   Identity
	Sent       *SentMarker
	InProgress func(context.Context) error
}

// AttemptResult is the operation-owned output or safe classified failure.
type AttemptResult struct {
	Output  map[string]any
	Failure *Error
}

// ReconcileResult distinguishes a found effect, a reliable miss and a required
// additional grace/search cycle. Again is used by create's second exact search.
type ReconcileResult struct {
	Found        bool
	ReliableMiss bool
	Again        bool
	Output       map[string]any
	Failure      *Error
}

// Operation is implemented by target adapters; this package performs no HTTP.
type Operation interface {
	Execute(context.Context, Request) AttemptResult
	Reconcile(context.Context, Request) ReconcileResult
}

// repeatAdmission is implemented by an operation whose repeat needs an
// additional admission grant after reconciliation and before sent advances.
type repeatAdmission interface {
	AdmitRepeat(context.Context, Request) *Error
}

// IdentityProvider validates semantic external identities before marker create.
type IdentityProvider interface {
	Identify(Command) (Identity, *Error)
}

func identityFromArgs(cmd Command) Identity {
	identity := Identity{}
	identity.Issue, _ = cmd.Args["issue"].(string)
	identity.Project, _ = cmd.Args["project"].(string)
	identity.Name, _ = cmd.Args["name"].(string)
	identity.Marker, _ = cmd.Args["marker"].(string)
	if identity.Issue == "" && identity.Project == "" && identity.Name == "" && identity.Marker == "" {
		identity.Derived = cmd.EffectKey
	}
	return identity
}

// Processor owns one target operation and its per-instance execution slots.
type Processor struct {
	target    string
	op        string
	manifest  OperationManifest
	handler   Operation
	effects   store.Store
	pub       Publisher
	log       *slog.Logger
	now       func() time.Time
	serverNow func() time.Time
	// serverSet is true while serverNow is a clock installed by SetServerNow
	// rather than the local clock (ServerClockSeparated).
	serverSet bool
	ackWait   time.Duration
	slots     chan struct{}
	active    sync.WaitGroup
	// trace starts the effector.execute and effector.reconcile spans (OBS-6);
	// nil leaves the processor without spans, exactly as before the wiring.
	trace *telemetry.Telemetry

	executionMu sync.Mutex
	executing   map[string]struct{}

	// concurrencyWaiting reports a delivery that waited for a free local
	// execution slot (PRIM-13); the composition root derives the RLM-8
	// concurrency waiting signal from it. nil leaves the wait unreported,
	// exactly as before the wiring.
	concurrencyWaiting func(context.Context, Command, uint64, time.Duration)

	// deliveryEnd receives the command id and delivery number when the
	// handling of a delivery ends (SetDeliveryEnd); nil reports nothing.
	deliveryEnd func(cmdID string, numDelivered uint64)
}

// NewProcessor validates common operation invariants without starting I/O.
func NewProcessor(target, op string, manifest OperationManifest, handler Operation, effects store.Store, pub Publisher, logger *slog.Logger) (*Processor, error) {
	if !namePattern.MatchString(target) || !namePattern.MatchString(op) || handler == nil || effects == nil || pub == nil {
		return nil, fmt.Errorf("effector: operation, store and publisher are required")
	}
	if manifest.Class != Read && manifest.Class != WriteIdempotent && manifest.Class != WriteNonIdempotent {
		return nil, fmt.Errorf("effector: invalid operation class")
	}
	if err := ValidateSchemaDocument(manifest.ArgsSchema); err != nil {
		return nil, fmt.Errorf("effector: args schema: %w", err)
	}
	if manifest.Class != Read && (manifest.Reconcile == nil || manifest.Reconcile.Grace <= 0) {
		return nil, fmt.Errorf("effector: write requires reconcile grace")
	}
	if logger == nil {
		logger = slog.Default()
	}
	limits := normalizeLimits(manifest.Limits)
	manifest.Limits = limits
	return &Processor{target: target, op: op, manifest: manifest, handler: handler,
		effects: effects, pub: pub, log: logger, now: time.Now, serverNow: time.Now, ackWait: limits.AttemptTimeout + 10*time.Second,
		slots: make(chan struct{}, limits.Concurrency), executing: make(map[string]struct{})}, nil
}

// SetNow installs deterministic local and server clocks before the processor
// starts. Production installs the NATS estimator separately with SetServerNow.
func (p *Processor) SetNow(now func() time.Time) {
	if now == nil {
		now = time.Now
	}
	p.now, p.serverNow, p.serverSet = now, now, false
}

// SetServerNow installs the STR-5 server-time estimator used for revision
// liveness and grace decisions. It never changes the local retry clock.
func (p *Processor) SetServerNow(now func() time.Time) {
	if now == nil {
		p.serverNow, p.serverSet = p.now, false
	} else {
		p.serverNow, p.serverSet = now, true
	}
}

// ServerClockSeparated reports whether the STR-5 grace and liveness decisions
// run on a server clock installed by SetServerNow rather than on the local
// clock. It lets the composition root's tests see the production wiring.
func (p *Processor) ServerClockSeparated() bool { return p.serverSet }

// SetTelemetry installs the role's tracing runtime before the processor starts.
// It is the wiring point of cmd/aegis for the effector.execute and
// effector.reconcile spans (OBS-6).
func (p *Processor) SetTelemetry(trace *telemetry.Telemetry) {
	p.trace = trace
}

// SetConcurrencyWaiting installs the hook that reports one delivery's local
// execution-slot wait (PRIM-13) before the processor starts. The composition
// root derives the RLM-8 concurrency waiting signal from it; the hook decides
// eligibility against wait_signal_after itself.
func (p *Processor) SetConcurrencyWaiting(hook func(context.Context, Command, uint64, time.Duration)) {
	p.concurrencyWaiting = hook
}

// SetDeliveryEnd installs the hook that receives the command id and delivery
// number when the handling of one delivery ends, before the processor starts.
// The composition root ends the limiter's per-delivery waiting-signal
// deduplication with it (F-979).
func (p *Processor) SetDeliveryEnd(hook func(cmdID string, numDelivered uint64)) {
	p.deliveryEnd = hook
}

// FreeSlots is the maximum number of new deliveries this instance may fetch.
func (p *Processor) FreeSlots() int { return cap(p.slots) - len(p.slots) }

// Handle settles one delivery. The caller must not prefetch beyond FreeSlots.
// A delivery that waited for a free local execution slot longer than
// wait_signal_after is reported through the concurrency-waiting hook
// (PRIM-13, RLM-8) before the delivery itself is handled.
func (p *Processor) Handle(ctx context.Context, delivery Delivery) error {
	if delivery == nil {
		return fmt.Errorf("effector: nil delivery")
	}
	started := p.now()
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	p.reportSlotWait(ctx, delivery, p.now().Sub(started))
	return p.handleReserved(ctx, delivery)
}

// reportSlotWait hands one measured slot wait to the installed hook. The
// command is decoded here only when a wait actually happened, so an uncontended
// delivery pays no extra decode.
func (p *Processor) reportSlotWait(ctx context.Context, delivery Delivery, waited time.Duration) {
	if waited <= 0 || p.concurrencyWaiting == nil {
		return
	}
	cmd, err := DecodeCommand(bytes.Clone(delivery.Data()))
	if err != nil || cmd.Target != p.target || cmd.Op != p.op {
		return
	}
	p.concurrencyWaiting(ctx, cmd, delivery.NumDelivered(), waited)
}

// handleReserved runs with one slot already acquired by Handle or fetchLoop.
func (p *Processor) handleReserved(ctx context.Context, delivery Delivery) error {
	defer func() { <-p.slots }()
	if p.deliveryEnd != nil {
		defer func() {
			if cmd, err := DecodeCommand(bytes.Clone(delivery.Data())); err == nil {
				p.deliveryEnd(cmd.CmdID, delivery.NumDelivered())
			}
		}()
	}
	p.active.Add(1)
	defer p.active.Done()
	return p.handleOccupied(ctx, delivery)
}

func (p *Processor) handleOccupied(ctx context.Context, delivery Delivery) error {
	ctx = context.WithValue(ctx, deliveryStartKey{}, p.now())
	limits := p.manifest.Limits
	attemptCtx, cancel := context.WithTimeout(ctx, limits.AttemptTimeout)
	defer cancel()
	heartbeatDone := p.startHeartbeat(attemptCtx, delivery, p.ackWait/3)
	defer p.stopHeartbeat(heartbeatDone)
	return p.process(attemptCtx, delivery)
}

type deliveryHeartbeat struct {
	stop chan struct{}
	done chan struct{}
}

func (p *Processor) startHeartbeat(ctx context.Context, delivery Delivery, interval time.Duration) *deliveryHeartbeat {
	if interval <= 0 {
		return nil
	}
	heartbeat := &deliveryHeartbeat{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(heartbeat.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				_ = delivery.InProgress(ctx)
			case <-heartbeat.stop:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	return heartbeat
}

func (p *Processor) stopHeartbeat(heartbeat *deliveryHeartbeat) {
	if heartbeat != nil {
		close(heartbeat.stop)
		<-heartbeat.done
	}
}

type deliveryStartKey struct{}

func (p *Processor) deliveryStarted(ctx context.Context) time.Time {
	if started, ok := ctx.Value(deliveryStartKey{}).(time.Time); ok {
		return started
	}
	return p.now()
}

// SettlementGrace is the cleanup window an attempt whose context has ended
// gets for its final recording, publication and acknowledgement. The
// effector role's stop reuses it for the settlement of cancelled attempts and
// for its deregistration (F-1119).
const SettlementGrace = 10 * time.Second

// settlementContext keeps the live attempt deadline. Once that attempt has
// expired, final recording and publication get only a bounded cleanup window.
func (p *Processor) settlementContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx.Err() == nil {
		return context.WithCancel(ctx)
	}
	grace := SettlementGrace
	if timeout := p.manifest.Limits.AttemptTimeout; timeout > 0 && timeout < grace {
		grace = timeout
	}
	return context.WithTimeout(context.WithoutCancel(ctx), grace)
}

// beginExecution serializes duplicate deliveries of one command within this
// instance. The done and sent records still provide cross-instance safety.
func (p *Processor) beginExecution(cmdID string) (func(), bool) {
	p.executionMu.Lock()
	defer p.executionMu.Unlock()
	if _, busy := p.executing[cmdID]; busy {
		return nil, false
	}
	if p.executing == nil {
		p.executing = make(map[string]struct{})
	}
	p.executing[cmdID] = struct{}{}
	return func() {
		p.executionMu.Lock()
		delete(p.executing, cmdID)
		p.executionMu.Unlock()
	}, true
}

// process settles one delivery inside its effector.execute span (OBS-6). The
// span is a CONSUMER child of the delivery context's restored trace; without a
// telemetry runtime the delivery runs exactly as before.
func (p *Processor) process(ctx context.Context, delivery Delivery) error {
	if p.trace == nil {
		return p.processCommand(ctx, delivery)
	}
	spec := telemetry.EffectorExecute(p.target, p.op)
	if cmd, err := DecodeCommand(bytes.Clone(delivery.Data())); err == nil {
		spec.CmdID = cmd.CmdID
	}
	spanCtx, span := p.trace.StartSpan(ctx, spec)
	err := p.processCommand(spanCtx, delivery)
	span.End()
	return err
}

func (p *Processor) processCommand(ctx context.Context, delivery Delivery) error {
	raw := bytes.Clone(delivery.Data())
	cmd, err := DecodeCommand(raw)
	if err != nil {
		return p.handleInvalidEnvelope(ctx, delivery, raw, err)
	}
	if cmd.Target != p.target || cmd.Op != p.op {
		failure := Failure(ClassInvalid, CodeUnknownOperation)
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, failure, int(delivery.NumDelivered())))
	}
	release, acquired := p.beginExecution(cmd.CmdID)
	if !acquired {
		return p.nak(ctx, delivery, p.manifest.Limits.AttemptTimeout)
	}
	defer release()
	if result, _, _, found, err := getDone(ctx, p.effects, cmd.CmdID); err != nil {
		return p.infrastructureNak(ctx, delivery, cmd, int(delivery.NumDelivered()))
	} else if found {
		return p.publishFinal(ctx, delivery, cmd, raw, result, p.deliveryStarted(ctx))
	}
	marker, markerEntry, sent, err := getSent(ctx, p.effects, cmd.CmdID)
	if err != nil {
		return p.infrastructureNak(ctx, delivery, cmd, int(delivery.NumDelivered()))
	}
	deferRecord, _, _, err := getDefer(ctx, p.effects, cmd.CmdID)
	if err != nil {
		return p.infrastructureNak(ctx, delivery, cmd, int(delivery.NumDelivered()))
	}
	attempt, err := AttemptNumber(delivery.NumDelivered(), deferRecord)
	if err != nil {
		return p.infrastructureNak(ctx, delivery, cmd, int(delivery.NumDelivered()))
	}
	if cmd.Caller.Depth > 4 {
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, Failure(ClassInvalid, CodeDepthExceeded), attempt))
	}
	if err := ValidateValue(p.manifest.ArgsSchema, cmd.Args); err != nil {
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, Failure(ClassInvalid, CodeArgsSchema), attempt))
	}
	identity, identityFailure := p.identify(cmd)
	if identityFailure != nil {
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, identityFailure, attempt))
	}
	if sent {
		if marker.Target != p.target || marker.Op != p.op {
			return p.infrastructureNak(ctx, delivery, cmd, attempt)
		}
		if attempt > p.manifest.Limits.MaxAttempts {
			attempt = p.manifest.Limits.MaxAttempts
		}
		return p.reconcile(ctx, delivery, cmd, raw, marker, markerEntry, attempt, false)
	}
	if !p.now().Before(cmd.NotAfter) {
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusExpired, Failure(ClassExpired, CodeExpired), attempt))
	}
	if cancelled, err := p.cancelled(ctx, cmd.CmdID); err != nil {
		return p.infrastructureNak(ctx, delivery, cmd, attempt)
	} else if cancelled {
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusExpired, Failure(ClassExpired, CodeCancelled), attempt))
	}
	if attempt > effectiveRetry(cmd, p.manifest).MaxAttempts {
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusExhausted, Failure(ClassExhausted, CodeDeliveryExhausted), attempt))
	}
	created := false
	if p.manifest.Class != Read {
		marker = NewSentMarker(cmd, identity, p.now())
		marker.CommandSeq = delivery.Seq()
		markerEntry, created, err = createSent(ctx, p.effects, marker)
		if err != nil {
			return p.infrastructureNak(ctx, delivery, cmd, attempt)
		}
		if !created {
			existing, _, _, err := getSent(ctx, p.effects, cmd.CmdID)
			if err != nil {
				return p.infrastructureNak(ctx, delivery, cmd, attempt)
			}
			return p.reconcile(ctx, delivery, cmd, raw, existing, markerEntry, attempt, false)
		}
	}
	request := Request{Command: cmd, Attempt: attempt, Identity: identity, InProgress: delivery.InProgress}
	if created {
		request.Sent = &marker
	}
	outcome := p.handler.Execute(ctx, request)
	if ctx.Err() != nil && (outcome.Failure == nil || outcome.Failure.Class == ClassTransient || outcome.Failure.Class == ClassTimeout) {
		outcome = AttemptResult{Failure: Failure(ClassTimeout, CodeTimeout)}
	}
	if outcome.Failure == nil {
		if created {
			return p.finish(ctx, delivery, cmd, raw, p.successResult(cmd, outcome.Output, attempt))
		}
		return p.finish(ctx, delivery, cmd, raw, p.successResult(cmd, outcome.Output, attempt))
	}
	failure := p.sanitizeFailure(outcome.Failure)
	if created {
		return p.handleSentFailure(ctx, delivery, cmd, raw, markerEntry, marker, attempt, false, failure)
	}
	return p.handleOrdinaryFailure(ctx, delivery, cmd, raw, attempt, deferRecord, failure)
}

// startReconcileSpan starts the optional effector.reconcile span around one
// marker search (OBS-6). Its returned end function records the bounded search
// outcome; without a telemetry runtime both are plain pass-throughs.
func (p *Processor) startReconcileSpan(ctx context.Context, cmd Command) (context.Context, func(ReconcileResult)) {
	if p.trace == nil {
		return ctx, func(ReconcileResult) {}
	}
	spec := telemetry.EffectorReconcile(p.target, p.op)
	spec.CmdID = cmd.CmdID
	spanCtx, span := p.trace.StartSpan(ctx, spec)
	return spanCtx, func(outcome ReconcileResult) {
		result := "miss"
		if outcome.Found {
			result = "found"
		} else if outcome.Again {
			result = "again"
		}
		if outcome.Failure != nil {
			telemetry.Finish(span, result, string(outcome.Failure.Class), outcome.Failure.Code, true)
			return
		}
		telemetry.Finish(span, result, "", "", false)
	}
}

func (p *Processor) identify(cmd Command) (Identity, *Error) {
	if provider, ok := p.handler.(IdentityProvider); ok {
		return provider.Identify(cmd)
	}
	if provider, ok := p.handler.(interface {
		Identify(Command) (Identity, *Error)
	}); ok {
		return provider.Identify(cmd)
	}
	return identityFromArgs(cmd), nil
}

func (p *Processor) cancelled(ctx context.Context, cmdID string) (bool, error) {
	_, err := p.effects.Get(ctx, "cancel."+cmdID)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	return false, err
}

func (p *Processor) sanitizeFailure(failure *Error) *Error {
	if failure == nil {
		return nil
	}
	copy := *failure
	if copy.Class == ClassUncertain {
		if p.manifest.Class == Read {
			return Failure(ClassPermanent, CodeOperationFailed)
		}
		return Failure(ClassPermanent, CodeWriteNotConfirmed)
	}
	if !validErrorClass(copy.Class) || !codePattern.MatchString(copy.Code) {
		return Failure(ClassPermanent, CodeOperationFailed)
	}
	// Dynamic operation text is never propagated: codes are the safe stable
	// message, so credentials, upstream bodies and headers cannot leak.
	copy.Message = copy.Code
	return &copy
}

func (p *Processor) handleOrdinaryFailure(ctx context.Context, delivery Delivery, cmd Command, raw []byte, attempt int, deferRecord DeferRecord, failure *Error) error {
	ctx, cancel := p.settlementContext(ctx)
	defer cancel()
	retry := effectiveRetry(cmd, p.manifest)
	if (failure.Class == ClassTransient || failure.Class == ClassTimeout) && attempt < retry.MaxAttempts {
		if failure.Defer && deferRecord.Count < p.manifest.Limits.DeferMax {
			updated, err := mutateDefer(ctx, p.effects, cmd.CmdID, func(record *DeferRecord) error {
				record.Count++
				return nil
			})
			if err != nil {
				delay, _ := RetryDelay(failure, backoffExponent(delivery), retry, p.now(), cmd.NotAfter)
				p.logRetry(ctx, cmd.CmdID, attempt, failure, delay)
				return p.nak(ctx, delivery, delay)
			}
			deferRecord = updated
		}
		delay, _ := RetryDelay(failure, backoffExponent(delivery), retry, p.now(), cmd.NotAfter)
		p.logRetry(ctx, cmd.CmdID, attempt, failure, delay)
		return p.nak(ctx, delivery, delay)
	}
	return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, failure, attempt))
}

// handleRepeatAdmissionFailure settles a refusal before the repeat CAS. The
// existing marker is authoritative and remains byte-for-byte unchanged.
func (p *Processor) handleRepeatAdmissionFailure(ctx context.Context, delivery Delivery, cmd Command, raw []byte, attempt int, failure *Error) error {
	failure = p.sanitizeFailure(failure)
	if failure.Class != ClassTransient && failure.Class != ClassTimeout {
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, failure, attempt))
	}
	return p.deferRepeat(ctx, delivery, cmd, attempt, failure)
}

// deferRepeat accounts for an RLM-5 repeat deferral and negatively acknowledges
// without applying not_after: reconciliation and repeat remain available after it.
func (p *Processor) deferRepeat(ctx context.Context, delivery Delivery, cmd Command, attempt int, failure *Error) error {
	deferRecord, _, _, err := getDefer(ctx, p.effects, cmd.CmdID)
	if err == nil && deferRecord.Count < p.manifest.Limits.DeferMax {
		_, _ = mutateDefer(ctx, p.effects, cmd.CmdID, func(record *DeferRecord) error { record.Count++; return nil })
	}
	delay, _ := RetryDelay(failure, backoffExponent(delivery), effectiveRetry(cmd, p.manifest), p.now(), time.Time{})
	p.logRetry(ctx, cmd.CmdID, attempt, failure, delay)
	return p.nak(ctx, delivery, delay)
}

// sentGrace measures visibility from the server timestamp of the sent
// revision. A missing timestamp conservatively defers for a complete grace; it
// is never replaced by the payload sent_at or by local time.
func (p *Processor) sentGrace(created time.Time) time.Duration {
	if created.IsZero() {
		return p.manifest.Reconcile.Grace
	}
	return GraceDelay(created, p.manifest.Reconcile.Grace, p.serverNow())
}

// handleSentFailure handles only the delivery that created or repeated marker.
// No other delivery is permitted to delete or restore that marker.
func (p *Processor) handleSentFailure(ctx context.Context, delivery Delivery, cmd Command, raw []byte, markerEntry store.Entry, previous SentMarker, attempt int, repeat bool, failure *Error) error {
	ctx, cancel := p.settlementContext(ctx)
	defer cancel()
	if failure.NotSent && !repeat {
		// The operation's own pre-send check failed and no write request left
		// the effector: the result is final now, and sent stays untouched
		// (only an upstream definite rejection permits its delete, EFC-6).
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, failure, attempt))
	}
	definite := failure.Definite || failure.Code == CodeRateLimited || failure.Class == ClassUnauthorized || (failure.Class == ClassPermanent && failure.Code == CodeHTTP4xx)
	if !definite {
		delay := p.sentGrace(markerEntry.Created)
		if failure.Class == ClassTransient || failure.Class == ClassTimeout {
			p.logRetry(ctx, cmd.CmdID, attempt, failure, delay)
		}
		return p.nak(ctx, delivery, delay)
	}
	if failure.Code == CodeRateLimited && repeat {
		if err := restoreSentAfterRateLimit(ctx, p.effects, previous, markerEntry.Revision); err != nil {
			return p.nak(ctx, delivery, p.sentGrace(markerEntry.Created))
		}
		return p.deferRepeat(ctx, delivery, cmd, attempt, failure)
	}
	if err := deleteSentBySender(ctx, p.effects, cmd.CmdID, markerEntry.Revision); err != nil {
		return p.nak(ctx, delivery, p.sentGrace(markerEntry.Created))
	}
	if failure.Code == CodeRateLimited {
		deferRecord, _, _, err := getDefer(ctx, p.effects, cmd.CmdID)
		if err != nil {
			delay, _ := RetryDelay(failure, backoffExponent(delivery), effectiveRetry(cmd, p.manifest), p.now(), cmd.NotAfter)
			p.logRetry(ctx, cmd.CmdID, attempt, failure, delay)
			return p.nak(ctx, delivery, delay)
		}
		return p.handleOrdinaryFailure(ctx, delivery, cmd, raw, attempt, deferRecord, failure)
	}
	return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, failure, attempt))
}

func (p *Processor) reconcile(ctx context.Context, delivery Delivery, cmd Command, raw []byte, marker SentMarker, markerEntry store.Entry, attempt int, recheck bool, loaders ...CommandLoader) error {
	if !recheck {
		if _, err := mutateDefer(ctx, p.effects, cmd.CmdID, func(record *DeferRecord) error {
			record.ReconcileCount++
			return nil
		}); err != nil {
			return p.infrastructureNak(ctx, delivery, cmd, attempt)
		}
	}
	grace := p.manifest.Reconcile.Grace
	if remaining := p.sentGrace(markerEntry.Created); remaining > 0 {
		return p.nak(ctx, delivery, remaining)
	}
	if result, _, _, found, err := getDone(ctx, p.effects, cmd.CmdID); err != nil {
		return p.infrastructureNak(ctx, delivery, cmd, attempt)
	} else if found {
		return p.publishFinal(ctx, delivery, cmd, raw, result, p.deliveryStarted(ctx))
	}
	var commandLoader CommandLoader
	originalLoaded := false
	if len(loaders) != 0 {
		commandLoader = loaders[0]
	}
	if recheck && p.manifest.Class == WriteIdempotent {
		loaded, original, err := loadRecheckCommand(ctx, commandLoader, marker, p)
		if err != nil {
			return p.nak(ctx, delivery, effectiveRetry(cmd, p.manifest).Backoff)
		}
		cmd, raw = loaded, original
		originalLoaded = true
	}
	identity := marker.Identity()
	request := Request{Command: cmd, Attempt: attempt, Identity: identity, Sent: &marker}
	reconcileCtx, endReconcile := p.startReconcileSpan(ctx, cmd)
	outcome := p.handler.Reconcile(reconcileCtx, request)
	endReconcile(outcome)
	if ctx.Err() != nil && (outcome.Failure == nil || outcome.Failure.Class == ClassTransient || outcome.Failure.Class == ClassTimeout) {
		outcome = ReconcileResult{Failure: Failure(ClassTimeout, CodeTimeout)}
	}
	if outcome.Failure != nil {
		if outcome.Failure.Class == ClassUncertain {
			// A legacy adapter answer cannot skip reconciliation or the repeat
			// budget; keep the delivery open without ever serializing uncertain.
			outcome.Failure = Failure(ClassTransient, CodeOperationFailed)
		}
		failure := p.sanitizeFailure(outcome.Failure)
		if failure.Class == ClassTransient || failure.Class == ClassTimeout {
			delay, _ := RetryDelay(failure, backoffExponent(delivery), effectiveRetry(cmd, p.manifest), p.now(), time.Time{})
			p.logRetry(ctx, cmd.CmdID, attempt, failure, delay)
			return p.nak(ctx, delivery, delay)
		}
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, failure, attempt))
	}
	if outcome.Found {
		return p.finish(ctx, delivery, cmd, raw, p.successResult(cmd, outcome.Output, attempt))
	}
	if outcome.Again {
		return p.nak(ctx, delivery, grace)
	}
	if !outcome.ReliableMiss {
		return p.nak(ctx, delivery, effectiveRetry(cmd, p.manifest).Backoff)
	}
	if marker.SendSeq > p.manifest.Limits.RepeatMax {
		return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, Failure(ClassPermanent, CodeWriteNotConfirmed), attempt))
	}
	if recheck && !originalLoaded {
		loaded, original, err := loadRecheckCommand(ctx, commandLoader, marker, p)
		if err != nil {
			return p.nak(ctx, delivery, effectiveRetry(cmd, p.manifest).Backoff)
		}
		cmd, raw = loaded, original
		request.Command = cmd
	}
	request.Repeat = true
	if admission, ok := p.handler.(repeatAdmission); ok {
		if failure := admission.AdmitRepeat(ctx, request); failure != nil {
			return p.handleRepeatAdmissionFailure(ctx, delivery, cmd, raw, attempt, failure)
		}
	}
	previous := marker
	updated, updatedEntry, err := updateSentRepeat(ctx, p.effects, marker, markerEntry.Revision, p.now())
	if err != nil {
		// A competing sender has just advanced the marker. Its new send needs a
		// complete visibility grace, not the already-elapsed grace of our stale copy.
		return p.nak(ctx, delivery, grace)
	}
	request.Sent = &updated
	writeOutcome := p.handler.Execute(ctx, request)
	if ctx.Err() != nil && (writeOutcome.Failure == nil || writeOutcome.Failure.Class == ClassTransient || writeOutcome.Failure.Class == ClassTimeout) {
		writeOutcome = AttemptResult{Failure: Failure(ClassTimeout, CodeTimeout)}
	}
	if writeOutcome.Failure == nil {
		// A repeated write is confirmed by a later reconciliation, never assumed
		// from its HTTP answer, even when that answer is 2xx.
		return p.nak(ctx, delivery, grace)
	}
	return p.handleSentFailure(ctx, delivery, cmd, raw, updatedEntry, previous, attempt, true, p.sanitizeFailure(writeOutcome.Failure))
}

func (p *Processor) successResult(cmd Command, output map[string]any, attempts int) Result {
	if output == nil {
		output = map[string]any{}
	} else {
		output = cloneMap(output)
	}
	if _, present := output["outcome"]; !present {
		output["outcome"] = "ok"
	}
	outcome, _ := output["outcome"].(string)
	allowed := false
	for _, candidate := range p.manifest.Outcomes {
		if candidate == outcome {
			allowed = true
			break
		}
	}
	if !allowed || (p.manifest.OutputSchema != nil && validateOutputJSON(p.manifest.OutputSchema, output) != nil) {
		return p.failureResult(cmd, StatusFailed, Failure(ClassPermanent, CodeOperationFailed), attempts)
	}
	return Result{V: 1, Kind: "result", CmdID: cmd.CmdID, EffectKey: cmd.EffectKey, Corr: cmd.Corr,
		Target: cmd.Target, Op: cmd.Op, Caller: cmd.Caller, Status: StatusOK, Output: output,
		Error: nil, Attempts: attempts, FinishedAt: p.now()}
}

func (p *Processor) failureResult(cmd Command, status Status, failure *Error, attempts int) Result {
	failure = p.sanitizeFailure(failure)
	if attempts < 0 {
		attempts = 0
	}
	return Result{V: 1, Kind: "result", CmdID: cmd.CmdID, EffectKey: cmd.EffectKey, Corr: cmd.Corr,
		Target: cmd.Target, Op: cmd.Op, Caller: cmd.Caller, Status: status, Output: nil,
		Error: failure, Attempts: attempts, FinishedAt: p.now()}
}

func cloneMap(input map[string]any) map[string]any {
	output := make(map[string]any, len(input))
	for key, value := range input {
		output[key] = value
	}
	return output
}

func (p *Processor) finish(ctx context.Context, delivery Delivery, cmd Command, raw []byte, result Result) error {
	ctx, cancel := p.settlementContext(ctx)
	defer cancel()
	if _, err := EncodeResult(result); err != nil {
		switch {
		case errors.Is(err, ErrResultTooLarge):
			result = p.failureResult(cmd, StatusFailed, Failure(ClassLimit, CodeTooLarge), result.Attempts)
		case result.Status == StatusOK:
			// An adapter returned output that is not JSON-encodable. Settle a safe
			// permanent failure instead of re-executing it on every redelivery.
			result = p.failureResult(cmd, StatusFailed, Failure(ClassPermanent, CodeOperationFailed), result.Attempts)
		default:
			return p.infrastructureNak(ctx, delivery, cmd, result.Attempts)
		}
	}
	stored, _, created, err := recordDone(ctx, p.effects, result)
	if err != nil {
		return p.infrastructureNak(ctx, delivery, cmd, result.Attempts)
	}
	if created {
		p.logUpstreamFailure(ctx, result)
	}
	return p.publishFinal(ctx, delivery, cmd, raw, stored, p.deliveryStarted(ctx))
}

func shouldDeadLetter(result Result) bool {
	if result.Status == StatusExhausted {
		return true
	}
	if result.Status != StatusFailed {
		return false
	}
	switch result.Error.Class {
	case ClassTransient, ClassTimeout, ClassUncertain, ClassInvalid:
		return true
	default:
		return false
	}
}

func (p *Processor) publishFinal(ctx context.Context, delivery Delivery, cmd Command, raw []byte, result Result, started time.Time) error {
	ctx, cancel := p.settlementContext(ctx)
	defer cancel()
	encoded, err := EncodeResult(result)
	if err != nil {
		return p.infrastructureNak(ctx, delivery, cmd, result.Attempts)
	}
	if _, err := p.pub.Publish(ctx, cmd.ReplyTo, ResultMessageID(result.CmdID), encoded); err != nil {
		return p.infrastructureNak(ctx, delivery, cmd, result.Attempts)
	}
	deadLettered := false
	if shouldDeadLetter(result) {
		if len(raw) == 0 {
			raw, _ = EncodeCommand(cmd)
		}
		dlq, err := EncodeDeadLetter(raw, &result)
		if err == nil {
			_, err = p.pub.Publish(ctx, dlqSubject(p.target, p.op), DeadLetterMessageID(result.CmdID, 0), dlq)
		}
		if err != nil {
			return p.infrastructureNak(ctx, delivery, cmd, result.Attempts)
		}
		deadLettered = true
	}
	p.log.InfoContext(ctx, "effect done", "target", p.target, "op", p.op, "cmd_id", result.CmdID,
		"status", result.Status, "attempts", result.Attempts, "duration_ms", p.now().Sub(started).Milliseconds())
	if deadLettered {
		p.log.ErrorContext(ctx, "effect dead-lettered", "cmd_id", result.CmdID, "class", result.Error.Class, "code", result.Error.Code)
	}
	deleteDeferBestEffort(ctx, p.effects, result.CmdID)
	settleSpan(ctx, string(result.Status), result.Error, result.Status != StatusOK)
	if result.Status == StatusOK {
		return delivery.Ack(ctx)
	}
	return delivery.Term(ctx)
}

// settleSpan records the bounded OBS-6 outcome of this delivery on the active
// effector.execute span of ctx. Without a started span it is a no-op, and no
// error text is ever copied onto the span. The span itself is ended by process.
func settleSpan(ctx context.Context, outcome string, failure *Error, failed bool) {
	span := trace.SpanFromContext(ctx)
	if !span.SpanContext().IsValid() || !span.IsRecording() {
		return
	}
	errorClass, errorCode := "", ""
	if failure != nil {
		errorClass, errorCode = string(failure.Class), failure.Code
	}
	telemetry.Record(span, outcome, errorClass, errorCode, failed)
}

func (p *Processor) infrastructureNak(ctx context.Context, delivery Delivery, cmd Command, attempt int) error {
	failure := Failure(ClassTransient, CodeStoreUnavailable)
	delay, _ := RetryDelay(failure, backoffExponent(delivery), effectiveRetry(cmd, p.manifest), p.now(), cmd.NotAfter)
	p.logRetry(ctx, cmd.CmdID, attempt, failure, delay)
	return p.nak(ctx, delivery, delay)
}

// backoffExponent is EFC-8's n: the delivery's NumDelivered. The EFC-5
// attempt number replaces it only where a delivery count is compared with
// max_attempts, never in the delay formula.
func backoffExponent(delivery Delivery) int {
	return int(delivery.NumDelivered())
}

// logUpstreamFailure writes the PRIM-18 record of a final failure that an
// upstream answer or call produced: route template, issue, status, class and
// code only. Route is set solely from an allowlisted route template; no
// request path, body, text or credential reaches this record.
func (p *Processor) logUpstreamFailure(ctx context.Context, result Result) {
	failure := result.Error
	if failure == nil || failure.Route == "" {
		return
	}
	attrs := []any{"target", p.target, "op", p.op, "cmd_id", result.CmdID, "method", failure.Method, "route", failure.Route}
	if failure.Issue != "" {
		attrs = append(attrs, "issue", failure.Issue)
	}
	if failure.Status != 0 {
		attrs = append(attrs, "status", failure.Status)
	}
	attrs = append(attrs, "class", failure.Class, "code", failure.Code)
	p.log.WarnContext(ctx, "effect upstream failure", attrs...)
}

// logRetry writes the retry record under the settlement context, so it carries
// the active span's trace_id and span_id (OBS-7).
func (p *Processor) logRetry(ctx context.Context, cmdID string, attempt int, failure *Error, delay time.Duration) {
	p.log.WarnContext(ctx, "effect retry", "cmd_id", cmdID, "attempt", attempt, "class", failure.Class, "code", failure.Code, "delay_ms", delay.Milliseconds())
}

func (p *Processor) nak(ctx context.Context, delivery Delivery, delay time.Duration) error {
	if delay < 0 {
		delay = 0
	}
	ctx, cancel := p.settlementContext(ctx)
	defer cancel()
	settleSpan(ctx, "retry", nil, false)
	return delivery.Nak(ctx, delay)
}

func (p *Processor) handleInvalidEnvelope(ctx context.Context, delivery Delivery, raw []byte, decodeErr error) error {
	var codecErr *CodecError
	if !errors.As(decodeErr, &codecErr) {
		codecErr = &CodecError{Class: ClassInvalid, Code: CodeInvalidEnvelope, Message: CodeInvalidEnvelope}
	}
	if codecErr.CmdID == "" || !validReplySubject(codecErr.ReplyTo) {
		return p.rejectMalformed(ctx, delivery, raw)
	}
	cmd := recoverInvalidCommand(raw, codecErr, p.target, p.op, p.now())
	attempt := int(delivery.NumDelivered())
	failure := Failure(codecErr.Class, codecErr.Code)
	if failure.Class == "" {
		failure = Failure(ClassInvalid, CodeInvalidEnvelope)
	}
	return p.finish(ctx, delivery, cmd, raw, p.failureResult(cmd, StatusFailed, failure, attempt))
}

func validReplySubject(replyTo string) bool {
	return strings.HasPrefix(replyTo, "aegis.res.") && namePattern.MatchString(strings.TrimPrefix(replyTo, "aegis.res."))
}

func recoverInvalidCommand(raw []byte, codecErr *CodecError, target, op string, now time.Time) Command {
	var wire commandWire
	_ = json.Unmarshal(raw, &wire)
	caller := wire.Caller
	if !namePattern.MatchString(caller.Type) {
		caller.Type = strings.TrimPrefix(codecErr.ReplyTo, "aegis.res.")
	}
	if caller.PID == "" {
		caller.PID = "unknown"
	}
	if caller.Slot == "" {
		caller.Slot = "unknown"
	}
	effectKey := wire.EffectKey
	if effectKey == "" {
		effectKey = "unknown"
	}
	corr := wire.Corr
	if corr == "" {
		corr = "unknown"
	}
	return Command{V: 1, Kind: "command", CmdID: codecErr.CmdID, EffectKey: effectKey,
		Corr: corr, Target: target, Op: op, Caller: caller, ReplyTo: codecErr.ReplyTo,
		Args: map[string]any{}, IssuedAt: now, NotAfter: now,
		Retry: Retry{MaxAttempts: 1, Backoff: time.Millisecond, BackoffMax: time.Millisecond}}
}

func (p *Processor) rejectMalformed(ctx context.Context, delivery Delivery, raw []byte) error {
	ctx, cancel := p.settlementContext(ctx)
	defer cancel()
	var command json.RawMessage
	if json.Valid(raw) {
		command = raw
	} else {
		command = json.RawMessage("null")
	}
	data, err := EncodeDeadLetter(command, nil)
	if err == nil {
		_, err = p.pub.Publish(ctx, dlqSubject(p.target, p.op), DeadLetterMessageID("", delivery.Seq()), data)
	}
	if err != nil {
		return p.nak(ctx, delivery, p.manifest.Limits.Backoff)
	}
	p.log.ErrorContext(ctx, "command rejected", "target", p.target, "op", p.op, "seq", delivery.Seq())
	// E-24 code finding: the dead letter of an undecodable command is an error
	// outcome of OBS-6, so the span status is ERROR with outcome dead_letter.
	settleSpan(ctx, "dead_letter", nil, true)
	return delivery.Term(ctx)
}

// validateOutputJSON validates the JSON form of an operation output, the form
// the result publishes: a Go slice or struct inside the output is checked as
// the JSON array or object a caller receives (F-1042, D-203).
func validateOutputJSON(schema map[string]any, output map[string]any) error {
	encoded, err := json.Marshal(output)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return err
	}
	return ValidateValue(schema, value)
}
