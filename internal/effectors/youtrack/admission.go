package youtrack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
)

type lockRecord struct {
	V        int    `json:"v"`
	Instance string `json:"instance"`
	CmdID    string `json:"cmd_id"`
	Renewed  string `json:"renewed_at"`
}

type lockLease struct {
	effector *Effector
	key      string
	cmdID    string

	mu       sync.Mutex
	revision uint64
	valid    bool
	closed   bool
	// stop ends the renewal loop. It is a signal of its own, not the context
	// of the renewal Update: release must not fail an Update in flight, or the
	// lease turns invalid and the revision-conditioned delete is skipped
	// (F-945, YTE-12). Each Update keeps the store's own call bound.
	stop chan struct{}
	done chan struct{}
}

func (e *Effector) acquireLock(ctx context.Context, key, cmdID string) (*lockLease, *effector.Error) {
	if e.locks == nil {
		return &lockLease{effector: e, valid: true, done: make(chan struct{})}, nil
	}
	deadline := e.now().Add(2 * time.Second)
	for {
		now := e.nowUTC()
		record := lockRecord{V: 1, Instance: e.cfg.Instance, CmdID: cmdID, Renewed: now.Format("2006-01-02T15:04:05.000Z")}
		encoded, _ := json.Marshal(record)
		revision, err := e.locks.Create(ctx, key, encoded)
		if err == nil {
			lease := &lockLease{effector: e, key: key, cmdID: cmdID, revision: revision, valid: true, done: make(chan struct{})}
			lease.startRenewal()
			return lease, nil
		}
		if !errors.Is(err, store.ErrExists) {
			return nil, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
		}
		entry, getErr := e.locks.Get(ctx, key)
		if getErr == nil {
			// STR-5: the takeover is judged by the server timestamp of the
			// entry's latest revision (its last creation or renewal) against
			// the reader's server-time estimate, never by the renewed_at
			// value another instance wrote with its own clock.
			if !entry.Created.IsZero() && e.serverNow().Sub(entry.Created) > 30*time.Second {
				revision, err = e.locks.Update(ctx, key, encoded, entry.Revision)
				if err == nil {
					lease := &lockLease{effector: e, key: key, cmdID: cmdID, revision: revision, valid: true, done: make(chan struct{})}
					lease.startRenewal()
					return lease, nil
				}
				if !errors.Is(err, store.ErrRevision) && !errors.Is(err, store.ErrNotFound) {
					return nil, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
				}
			}
		} else if !errors.Is(getErr, store.ErrNotFound) {
			return nil, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
		}
		if !e.now().Before(deadline) {
			return nil, failure(effector.ClassTransient, primitive.CodeLockBusy)
		}
		wait := 10 * time.Millisecond
		if remaining := deadline.Sub(e.now()); remaining < wait {
			wait = remaining
		}
		if wait < 0 {
			wait = 0
		}
		if sleepErr := e.sleep(ctx, wait); sleepErr != nil {
			return nil, failure(effector.ClassTransient, primitive.CodeLockBusy)
		}
	}
}

// lockRenewInterval is the YTE-12 renewal period of a held yt./ytc. lock; a
// test may shorten it.
var lockRenewInterval = 10 * time.Second

func (l *lockLease) startRenewal() {
	if l.effector.locks == nil {
		return
	}
	l.stop = make(chan struct{})
	go func() {
		defer close(l.done)
		ticker := time.NewTicker(lockRenewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-l.stop:
				return
			case <-ticker.C:
				l.renew(context.Background())
			}
		}
	}()
}

func (l *lockLease) renew(ctx context.Context) {
	l.mu.Lock()
	if l.closed || !l.valid {
		l.mu.Unlock()
		return
	}
	revision := l.revision
	l.mu.Unlock()
	record := lockRecord{V: 1, Instance: l.effector.cfg.Instance, CmdID: l.cmdID,
		Renewed: l.effector.nowUTC().Format("2006-01-02T15:04:05.000Z")}
	encoded, _ := json.Marshal(record)
	newRevision, err := l.effector.locks.Update(ctx, l.key, encoded, revision)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.valid = false
		return
	}
	l.revision = newRevision
}

func (l *lockLease) isValid() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.valid && !l.closed
}

func (l *lockLease) release() {
	if l == nil {
		return
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	stop := l.stop
	l.mu.Unlock()
	if stop != nil {
		close(stop)
		<-l.done
	}
	// A renewal that was in flight while closed was set may have advanced the
	// revision. Delete with the latest revision, never the pre-wait value.
	l.mu.Lock()
	revision, valid := l.revision, l.valid
	l.mu.Unlock()
	if valid && l.effector.locks != nil && l.key != "" {
		ctx, cancelDelete := context.WithTimeout(context.Background(), time.Second)
		_ = l.effector.locks.Delete(ctx, l.key, revision)
		cancelDelete()
	}
}

type admission struct {
	lock  *lockLease
	grant *limiter.Grant
}

type reconciledCommandDelivery struct {
	effector.Delivery
	data []byte
}

func (d reconciledCommandDelivery) Data() []byte { return bytes.Clone(d.data) }

func (a *admission) release() {
	if a == nil {
		return
	}
	// Once admission succeeds an upstream request may have been sent. Tokens are
	// deliberately not returned; only the lock is released.
	if a.lock != nil {
		a.lock.release()
	}
}

// Processor adds YouTrack admission around the common effector state machine.
type Processor struct {
	effector *Effector
	op       string
	class    effector.OperationClass
	manifest effector.OperationManifest
	generic  *effector.Processor
	// duplicate settles a create whose exact search already found the external
	// effect. It deliberately uses the read path so reuse never creates sent.
	duplicate *effector.Processor
}

func NewProcessor(e *Effector, op string, publisher effector.Publisher, logger *slog.Logger) (*Processor, error) {
	class, ok := operationClasses[op]
	if !ok {
		return nil, fmt.Errorf("youtrack: unknown operation %s", op)
	}
	if e.effects == nil {
		return nil, fmt.Errorf("youtrack: effects store is required")
	}
	handler, _ := e.Operation(op)
	manifest := e.operationManifest(op, class)
	genericManifest := manifest
	if class == effector.WriteIdempotent {
		// The shared processor currently creates sent for every non-read. YTE
		// forbids sent for idempotent writes, whose read-compare protocol already
		// owns retries, so use its ordinary (read-style) delivery path internally.
		genericManifest.Class = effector.Read
		genericManifest.Reconcile = nil
		genericManifest.Limits.RepeatMax = 0
	}
	generic, err := effector.NewProcessor("youtrack", op, genericManifest, handler, e.effects, resultPublisher{effector: e, base: publisher}, logger)
	if err != nil {
		return nil, err
	}
	generic.SetNow(e.now)
	generic.SetServerNow(e.serverNow)
	processor := &Processor{effector: e, op: op, class: class, manifest: manifest, generic: generic}
	generic.SetConcurrencyWaiting(processor.concurrencyWaiting())
	if op == "create_issue" {
		duplicateManifest := manifest
		duplicateManifest.Class = effector.Read
		duplicateManifest.Reconcile = nil
		duplicateManifest.Limits.RepeatMax = 0
		duplicateManifest.Limits.LockMax = 0
		duplicate, duplicateErr := effector.NewProcessor("youtrack", op, duplicateManifest, handler, e.effects, resultPublisher{effector: e, base: publisher}, logger)
		if duplicateErr != nil {
			return nil, duplicateErr
		}
		duplicate.SetNow(e.now)
		duplicate.SetConcurrencyWaiting(processor.concurrencyWaiting())
		processor.duplicate = duplicate
	}
	return processor, nil
}

// concurrencyWaiting derives the RLM-8 concurrency waiting signal (PRIM-13)
// from a delivery that waited for a free local execution slot. Eligibility
// against wait_signal_after is decided by the limiter itself.
func (p *Processor) concurrencyWaiting() func(context.Context, effector.Command, uint64, time.Duration) {
	return func(ctx context.Context, cmd effector.Command, numDelivered uint64, waited time.Duration) {
		if p.effector.limiter == nil {
			return
		}
		input := p.waitingInput(ctx, cmd, numDelivered, true)
		input.SlotWait = waited
		p.effector.limiter.EmitConcurrencyWaiting(ctx, input)
	}
}

// waitingInput builds the waiting-signal input of one command frame from the
// command itself (cmd_id, corr, effect_key, not_after, caller, target, op) and
// the operation's wait_signal_after derivation (RLM-8). inConsumer is true
// when the command is a delivery of the operation's own durable and false on
// the recheck path (RLM-9 queued_ahead, P-143).
func (p *Processor) waitingInput(ctx context.Context, cmd effector.Command, numDelivered uint64, inConsumer bool) limiter.WaitingInput {
	caller, _ := json.Marshal(cmd.Caller)
	key := ReadRateKey
	if p.class != effector.Read {
		key = WriteRateKey
	}
	input := limiter.WaitingInput{
		CommandID: cmd.CmdID, Corr: cmd.Corr, Target: "youtrack", Op: p.op,
		CallerType: cmd.Caller.Type, Caller: caller, EffectKey: cmd.EffectKey,
		NotAfter: cmd.NotAfter, NumDelivered: numDelivered, LimiterKeys: []string{key},
	}
	if cmd.Opts != nil {
		threshold := cmd.Opts.WaitSignalAfterMS
		input.WaitSignalAfterMS = &threshold
	} else if p.manifest.Limits.Rate != nil && p.manifest.Limits.Rate.WaitSignalAfterMS != nil {
		threshold := time.Duration(*p.manifest.Limits.Rate.WaitSignalAfterMS) * time.Millisecond
		input.OperationWaitSignalAfter = &threshold
	}
	// RLM-9 queued_ahead from the operation's consumer, read at most 5 s
	// before; the limiter drops an older value (owner's answer E-70, P-143).
	if depth := p.effector.cfg.QueueDepth; depth != nil {
		if ahead, at, ok := depth(ctx, p.op, inConsumer); ok {
			input.QueuedAhead = &ahead
			input.QueuedAt = at
		}
	}
	return input
}

// SetTelemetry forwards the role's tracing runtime to the wrapped processors
// (effector.execute and effector.reconcile spans, OBS-6). cmd/aegis calls it
// right after assembling the target.
func (p *Processor) SetTelemetry(trace *telemetry.Telemetry) {
	p.generic.SetTelemetry(trace)
	if p.duplicate != nil {
		p.duplicate.SetTelemetry(trace)
	}
}
func (p *Processor) FreeSlots() int {
	free := p.generic.FreeSlots()
	if p.duplicate != nil && p.duplicate.FreeSlots() < free {
		return p.duplicate.FreeSlots()
	}
	return free
}

func (p *Processor) force(cmd effector.Command, err *effector.Error) {
	p.effector.forced.Store(cmd.CmdID, err)
}

func (p *Processor) tokenCount(cmd effector.Command, hadSent bool) int {
	if p.class == effector.Read {
		return 1
	}
	if p.op == "delete_comments" {
		// The list is admitted here. Each DELETE takes its own token immediately
		// before that request, so 50 ids never require a 51-token bucket.
		return 1
	}
	if p.op == "create_issue" && hadSent {
		// Reconciliation takes one token for its field search. If that search
		// reaches a reliable miss, createIssue takes the repeat token separately.
		return 1
	}
	// A write's pre-read/list and possible write share youtrack.write. Create
	// similarly reserves exact search plus create before sent is created.
	return 2
}

// callBound returns the largest PRIM-13 bound of the operation's upstream
// calls, which RLM-5 needs to decide whether the attempt timeout still leaves
// room for a limiter wait. It is read from the table every YouTrack call uses
// (F-668): the attach row for attachment upload, the write row for other
// writes, the read row for reads.
func (p *Processor) callBound() time.Duration {
	switch {
	case p.op == "attach":
		return p.effector.callBound(primitive.YouTrackAttachCall)
	case operationClasses[p.op] != effector.Read:
		return p.effector.callBound(primitive.YouTrackWriteCall)
	default:
		return p.effector.callBound(primitive.YouTrackReadCall)
	}
}

func (p *Processor) limiterRequest(cmd effector.Command, delivery effector.Delivery, tokens int) limiter.AcquireRequest {
	limits := p.manifest.Limits
	key := ReadRateKey
	if p.class != effector.Read {
		key = WriteRateKey
	}
	return limiter.AcquireRequest{CommandID: cmd.CmdID, Keys: []limiter.KeyRequest{{Key: key, N: tokens}},
		Limits: limiter.OperationLimits{HoldMax: limits.HoldMax, DeferMax: limits.DeferMax, LockMax: limits.LockMax,
			AttemptTimeout: limits.AttemptTimeout, CallBound: p.callBound(), MaxAttempts: limits.MaxAttempts,
			RepeatMax: limits.RepeatMax, Backoff: limits.Backoff, BackoffMax: limits.BackoffMax},
		NotAfter: cmd.NotAfter, AttemptDeadline: p.effector.now().Add(limits.AttemptTimeout), NumDelivered: delivery.NumDelivered()}
}

// withOperationAdmission gives primitive HTTP and paging loops the current
// operation's limiter identity. Direct primitive calls without a processor do
// not invent limiter metadata.
func (p *Processor) withOperationAdmission(ctx context.Context, cmd effector.Command, delivery effector.Delivery) context.Context {
	ctx = primitive.WithHTTPRetryAcquirer(ctx, func(ctx context.Context) bool {
		if p.effector.limiter == nil {
			return true
		}
		result, err := p.effector.limiter.Acquire(ctx, p.limiterRequest(cmd, delivery, 1))
		return err == nil && result.Grant != nil
	})
	return primitive.WithPageAcquirer(ctx, func(ctx context.Context) *primitive.Error {
		if p.effector.limiter == nil {
			return nil
		}
		// Handle and Rechecker.Handle always put the command's waiting input
		// into ctx before a page loop runs; a missing one fails closed as a
		// limiter store failure (F-1081).
		waiting := waitingFromContext(ctx)
		if waiting == nil {
			return primitive.Failure(primitive.ClassTransient, effector.CodeStoreUnavailable)
		}
		result, err := p.effector.limiter.AcquireHeld(ctx, p.limiterRequest(cmd, delivery, 1), delivery.InProgress, waiting)
		if err != nil {
			return primitive.Failure(primitive.ClassTransient, effector.CodeStoreUnavailable)
		}
		if result.Grant != nil {
			return nil
		}
		failure := primitive.Failure(primitive.ClassTransient, primitive.CodeRateLimited)
		failure.RetryAfter = result.Decision.Delay
		if failure.RetryAfter <= 0 && result.Refusal != nil {
			failure.RetryAfter = result.Refusal.Wait
		}
		return failure
	})
}

func (p *Processor) lockKey(cmd effector.Command) string {
	if p.class == effector.Read {
		return ""
	}
	if p.op == "create_issue" {
		marker, _ := cmd.Args["marker"].(string)
		return "ytc." + markerHash(marker)
	}
	issue, _ := cmd.Args["issue"].(string)
	return "yt." + issue
}

func (p *Processor) prepareCreate(ctx context.Context, cmd effector.Command) (createPlan, *effector.Error) {
	args, parseFailure := parseCreateArgs(cmd.Args)
	if parseFailure != nil {
		return createPlan{}, parseFailure
	}
	intent, entry, intentFailure := p.effector.acquireIntent(ctx, cmd, args)
	if intentFailure != nil {
		return createPlan{}, intentFailure
	}
	plan := createPlan{intent: intent, entry: entry}
	if intent.CmdID != cmd.CmdID {
		if intent.Issue != nil {
			plan.matches, plan.searched = []issueRef{*intent.Issue}, true
			return plan, nil
		}
		// Another command's sent marker governs both the search schedule and the
		// stored project. This command never creates a marker of its own unless it
		// later takes over an unsent orphaned intent under YTE-7.
		sentEntry, err := p.effector.effects.Get(ctx, "sent."+intent.CmdID)
		if err != nil {
			return createPlan{}, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
		}
		ownerSent, decodeFailure := effector.DecodeSent(sentEntry.Value)
		if decodeFailure != nil || ownerSent.Op != "create_issue" || ownerSent.Marker != intent.Marker {
			return createPlan{}, failure(effector.ClassTransient, primitive.CodeBadAnswer)
		}
		plan.reconcileAfterDeadline = true
		if delay := revisionGrace(sentEntry.Created, p.manifest.Reconcile.Grace, p.effector.serverNow()); delay > 0 {
			plan.wait = delay
			return plan, nil
		}
		matches, truncated, searchFailure := p.effector.createSearch(ctx, intent.Project, intent.Marker)
		if searchFailure != nil {
			return createPlan{}, searchFailure
		}
		if truncated {
			return createPlan{}, failure(effector.ClassTransient, primitive.CodeListTruncated)
		}
		if len(matches) == 0 {
			// Only the owner advances its two-miss/repeat state. A duplicate command
			// waits for the next visibility window without producing a result.
			plan.wait = p.manifest.Reconcile.Grace
			return plan, nil
		}
		plan.matches, plan.searched = matches, true
		return plan, nil
	}
	matches, truncated, searchFailure := p.effector.createSearch(ctx, args.Project, args.Marker)
	if searchFailure != nil {
		return createPlan{}, searchFailure
	}
	if truncated {
		return createPlan{}, failure(effector.ClassTransient, primitive.CodeListTruncated)
	}
	plan.matches, plan.searched = matches, true
	return plan, nil
}

func (p *Processor) Handle(ctx context.Context, delivery effector.Delivery) error {
	cmd, decodeErr := effector.DecodeCommand(bytes.Clone(delivery.Data()))
	if decodeErr != nil || cmd.Target != "youtrack" || cmd.Op != p.op {
		return p.generic.Handle(ctx, delivery)
	}
	defer p.effector.forgetDelivery(cmd.CmdID, delivery.NumDelivered())
	var sentEntry store.Entry
	hadSent := false
	if p.class != effector.Read {
		entry, err := p.effector.effects.Get(ctx, "done."+cmd.CmdID)
		if err == nil && len(entry.Value) > 0 {
			return p.generic.Handle(ctx, delivery)
		}
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return delivery.Nak(context.WithoutCancel(ctx), p.manifest.Limits.Backoff)
		}
		if p.class == effector.WriteNonIdempotent {
			sentEntry, err = p.effector.effects.Get(ctx, "sent."+cmd.CmdID)
			if err == nil {
				_, decodeFailure := effector.DecodeSent(sentEntry.Value)
				if decodeFailure != nil {
					return delivery.Nak(context.WithoutCancel(ctx), p.manifest.Limits.Backoff)
				}
				hadSent = true
			} else if !errors.Is(err, store.ErrNotFound) {
				return delivery.Nak(context.WithoutCancel(ctx), p.manifest.Limits.Backoff)
			}
		}
	}
	if hadSent && revisionGrace(sentEntry.Created, p.manifest.Reconcile.Grace, p.effector.serverNow()) > 0 {
		return p.generic.Handle(ctx, delivery)
	}
	handler, _ := p.effector.Operation(p.op)
	if provider, ok := handler.(effector.IdentityProvider); ok && !hadSent {
		if _, identifyFailure := provider.Identify(cmd); identifyFailure != nil {
			p.force(cmd, identifyFailure)
			return p.generic.Handle(ctx, delivery)
		}
	}
	if p.op == "create_issue" && !hadSent {
		args, _ := parseCreateArgs(cmd.Args)
		if gateFailure := p.effector.checkCreateGate(ctx, args.Project); gateFailure != nil {
			if gateFailure.Class == effector.ClassTransient || gateFailure.Class == effector.ClassTimeout {
				delay, _ := effector.RetryDelay(gateFailure, int(delivery.NumDelivered()), cmd.Retry, p.effector.now(), cmd.NotAfter)
				return delivery.Nak(context.WithoutCancel(ctx), delay)
			}
			p.force(cmd, gateFailure)
			return p.generic.Handle(ctx, delivery)
		}
	}
	rateKey := ReadRateKey
	if p.class != effector.Read {
		rateKey = WriteRateKey
	}
	ctx = context.WithValue(ctx, rateKeyContext{}, rateKey)
	waiting := p.waitingInput(ctx, cmd, delivery.NumDelivered(), true)
	// Upstream pauses raised while handling this delivery (client do and the
	// pause adapter) reuse the same waiting input (RLM-8).
	ctx = context.WithValue(ctx, waitingInputContext{}, &waiting)
	ctx = p.withOperationAdmission(ctx, cmd, delivery)
	var held admission
	if key := p.lockKey(cmd); key != "" {
		lease, lockFailure := p.effector.acquireLock(ctx, key, cmd.CmdID)
		if lockFailure != nil {
			return p.deferLock(ctx, cmd, delivery)
		}
		held.lock = lease
	}
	if p.effector.limiter != nil {
		request := p.limiterRequest(cmd, delivery, p.tokenCount(cmd, hadSent))
		result, acquireErr := p.effector.limiter.AcquireHeld(ctx, request, delivery.InProgress, &waiting)
		if acquireErr != nil {
			held.release()
			return delivery.Nak(context.WithoutCancel(ctx), p.manifest.Limits.Backoff)
		}
		if result.Grant != nil {
			held.grant = result.Grant
		} else {
			held.release()
			switch result.Decision.Kind {
			case limiter.DecisionDefer, limiter.DecisionRetry:
				return delivery.Nak(context.WithoutCancel(ctx), result.Decision.Delay)
			default:
				class := effector.ErrorClass(result.Decision.Class)
				if class == "" {
					class = effector.ClassTransient
				}
				code := result.Decision.Code
				if code == "" {
					code = effector.CodeRateLimited
				}
				p.force(cmd, failure(class, code))
				return p.generic.Handle(ctx, delivery)
			}
		}
	}
	defer held.release()
	if held.lock != nil && !held.lock.isValid() && !hadSent {
		return p.deferLock(ctx, cmd, delivery)
	}
	if p.op == "create_issue" && !hadSent {
		plan, prepareFailure := p.prepareCreate(ctx, cmd)
		if prepareFailure != nil {
			if prepareFailure.Class == effector.ClassTransient || prepareFailure.Class == effector.ClassTimeout {
				delay, _ := effector.RetryDelay(prepareFailure, int(delivery.NumDelivered()), cmd.Retry, p.effector.now(), cmd.NotAfter)
				return delivery.Nak(context.WithoutCancel(ctx), delay)
			}
			p.force(cmd, prepareFailure)
			return p.generic.Handle(ctx, delivery)
		}
		if plan.wait > 0 {
			if p.effector.limiter != nil {
				if _, err := p.effector.limiter.RecordReconcile(ctx, cmd.CmdID); err != nil {
					return delivery.Nak(context.WithoutCancel(ctx), p.manifest.Limits.Backoff)
				}
			}
			return delivery.Nak(context.WithoutCancel(ctx), plan.wait)
		}
		if plan.searched && len(plan.matches) > 0 {
			ctx = context.WithValue(ctx, createPlanKey{}, plan)
			reconciledDelivery := delivery
			if plan.reconcileAfterDeadline && !p.effector.now().Before(cmd.NotAfter) {
				// The owner's sent marker, not this duplicate command's deadline,
				// governs this reconciliation. Only the local delivery copy is
				// adjusted; result identity and the original caller are unchanged.
				cmd.NotAfter = p.effector.now().Add(time.Second)
				raw, err := effector.EncodeCommand(cmd)
				if err != nil {
					return err
				}
				reconciledDelivery = reconciledCommandDelivery{Delivery: delivery, data: raw}
			}
			return p.duplicate.Handle(ctx, reconciledDelivery)
		}
		ctx = context.WithValue(ctx, createPlanKey{}, plan)
	}
	err := p.generic.Handle(ctx, delivery)
	p.cleanupPre(cmd)
	return err
}

// forgetDelivery ends the limiter's waiting-signal deduplication of one
// delivery when its handling ends (F-979).
func (e *Effector) forgetDelivery(cmdID string, numDelivered uint64) {
	if e.limiter != nil {
		e.limiter.ForgetDelivery(cmdID, numDelivered)
	}
}

func (p *Processor) deferLock(ctx context.Context, cmd effector.Command, delivery effector.Delivery) error {
	if p.effector.limiter == nil {
		return delivery.Nak(context.WithoutCancel(ctx), 2*time.Second)
	}
	request := p.limiterRequest(cmd, delivery, p.tokenCount(cmd, false))
	current, _, err := p.effector.limiter.LoadDefer(ctx, cmd.CmdID)
	if err != nil {
		p.force(cmd, failure(effector.ClassTransient, primitive.CodeLockBusy))
		return p.generic.Handle(ctx, delivery)
	}
	if current.LockCount >= p.manifest.Limits.LockMax {
		p.force(cmd, failure(effector.ClassTransient, primitive.CodeLockBusy))
		return p.generic.Handle(ctx, delivery)
	}
	decision := p.effector.limiter.DeferLock(ctx, request, current)
	if decision.Kind == limiter.DecisionDefer {
		return delivery.Nak(context.WithoutCancel(ctx), decision.Delay)
	}
	if decision.Kind == limiter.DecisionRetry {
		return delivery.Nak(context.WithoutCancel(ctx), decision.Delay)
	}
	p.force(cmd, failure(effector.ClassTransient, primitive.CodeLockBusy))
	return p.generic.Handle(ctx, delivery)
}

func (p *Processor) cleanupPre(cmd effector.Command) {
	if p.class != effector.WriteIdempotent {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := p.effector.effects.Get(ctx, "done."+cmd.CmdID); err != nil {
		return
	}
	entry, err := p.effector.effects.Get(ctx, "pre."+cmd.CmdID)
	if err == nil {
		_ = p.effector.effects.Delete(ctx, "pre."+cmd.CmdID, entry.Revision)
	}
}
