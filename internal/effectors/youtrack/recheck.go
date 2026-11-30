package youtrack

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/store"
)

// Rechecker applies the same lock/token admission as ordinary redeliveries
// before the shared EFC-19 command loader and reconciliation state machine.
type Rechecker struct {
	effector *Effector
	ops      map[string]*Processor
	generic  *effector.Rechecker
}

type recheckCommandDelivery struct {
	effector.Delivery
	data      []byte
	delivered uint64
}

func (d recheckCommandDelivery) Data() []byte         { return bytes.Clone(d.data) }
func (d recheckCommandDelivery) NumDelivered() uint64 { return d.delivered }

func (r *Rechecker) finishLockBusy(ctx context.Context, delivery effector.Delivery, processor *Processor, cmd effector.Command, current limiter.DeferRecord) error {
	// Recheck delivery explicitly clears not_after to permit post-deadline
	// reconciliation. The wire envelope still requires a timestamp; the forced
	// identity failure is settled before the ordinary processor examines it.
	cmd.NotAfter = cmd.IssuedAt
	raw, err := effector.EncodeCommand(cmd)
	if err != nil {
		return err
	}
	// The ordinary processor settles a forced identity failure before entering
	// reconciliation. Its attempt arithmetic must remain valid even when the
	// recheck itself is the first raw delivery after many recorded lock waits.
	delivered := uint64(current.Count + current.LockCount + current.ReconcileCount + 1)
	if delivery.NumDelivered() > delivered {
		delivered = delivery.NumDelivered()
	}
	processor.force(cmd, failure(effector.ClassTransient, primitive.CodeLockBusy))
	return processor.generic.Handle(ctx, recheckCommandDelivery{Delivery: delivery, data: raw, delivered: delivered})
}

func NewRechecker(e *Effector, ops map[string]*Processor, commands effector.CommandLoader) (*Rechecker, error) {
	if e == nil || len(ops) == 0 {
		return nil, fmt.Errorf("youtrack: recheck operations are required")
	}
	genericOps := make(map[string]*effector.Processor, len(ops))
	for name, processor := range ops {
		if processor == nil || processor.effector != e {
			return nil, fmt.Errorf("youtrack: invalid recheck operation %s", name)
		}
		genericOps[name] = processor.generic
	}
	return &Rechecker{effector: e, ops: ops,
		generic: &effector.Rechecker{Target: "youtrack", Effects: e.effects, Ops: genericOps, Commands: commands, Log: e.log}}, nil
}

func (r *Rechecker) Handle(ctx context.Context, delivery effector.Delivery) error {
	request, decodeErr := effector.DecodeRecheck(bytes.Clone(delivery.Data()))
	if decodeErr != nil || request.Target != "youtrack" {
		return r.generic.Handle(ctx, delivery)
	}
	if _, err := r.effector.effects.Get(ctx, "done."+request.CmdID); err == nil {
		return r.generic.Handle(ctx, delivery)
	} else if !errors.Is(err, store.ErrNotFound) {
		return delivery.Nak(context.WithoutCancel(ctx), 0)
	}
	entry, err := r.effector.effects.Get(ctx, "sent."+request.CmdID)
	if errors.Is(err, store.ErrNotFound) {
		return r.generic.Handle(ctx, delivery)
	}
	if err != nil {
		return delivery.Nak(context.WithoutCancel(ctx), 0)
	}
	marker, decodeFailure := effector.DecodeSent(entry.Value)
	if decodeFailure != nil {
		return delivery.Nak(context.WithoutCancel(ctx), 0)
	}
	processor := r.ops[marker.Op]
	if processor == nil {
		return r.generic.Handle(ctx, delivery)
	}
	if revisionGrace(entry.Created, processor.manifest.Reconcile.Grace, r.effector.serverNow()) > 0 {
		return r.generic.Handle(ctx, delivery)
	}
	cmd := marker.Command()
	cmd.NotAfter = time.Time{} // post-deadline reconciliation remains allowed
	defer r.effector.forgetDelivery(cmd.CmdID, delivery.NumDelivered())
	key := "yt." + marker.Issue
	if marker.Op == "create_issue" {
		key = "ytc." + markerHash(marker.Marker)
	}
	lease, lockFailure := r.effector.acquireLock(ctx, key, marker.CmdID)
	if lockFailure != nil {
		if r.effector.limiter == nil {
			return delivery.Nak(context.WithoutCancel(ctx), 2*time.Second)
		}
		current, _, loadErr := r.effector.limiter.LoadDefer(ctx, marker.CmdID)
		if loadErr == nil && current.LockCount < processor.manifest.Limits.LockMax {
			acquire := processor.limiterRequest(cmd, delivery, 1)
			decision := r.effector.limiter.DeferLock(ctx, acquire, current)
			if decision.Kind == limiter.DecisionDefer || decision.Kind == limiter.DecisionRetry {
				return delivery.Nak(context.WithoutCancel(ctx), decision.Delay)
			}
		}
		return r.finishLockBusy(ctx, delivery, processor, cmd, current)
	}
	held := admission{lock: lease}
	defer held.release()
	if r.effector.limiter != nil {
		acquire := processor.limiterRequest(cmd, delivery, 1)
		waiting := processor.waitingInput(ctx, cmd, delivery.NumDelivered(), false)
		result, acquireErr := r.effector.limiter.AcquireHeld(ctx, acquire, delivery.InProgress, &waiting)
		if acquireErr != nil {
			return delivery.Nak(context.WithoutCancel(ctx), processor.manifest.Limits.Backoff)
		}
		if result.Grant == nil {
			delay := result.Decision.Delay
			if delay <= 0 {
				delay = 2 * time.Second
			}
			return delivery.Nak(context.WithoutCancel(ctx), delay)
		}
		held.grant = result.Grant
	}
	if !lease.isValid() {
		return delivery.Nak(context.WithoutCancel(ctx), 2*time.Second)
	}
	ctx = context.WithValue(ctx, rateKeyContext{}, WriteRateKey)
	waiting := processor.waitingInput(ctx, cmd, delivery.NumDelivered(), false)
	ctx = context.WithValue(ctx, waitingInputContext{}, &waiting)
	ctx = processor.withOperationAdmission(ctx, cmd, delivery)
	return r.generic.Handle(ctx, delivery)
}
