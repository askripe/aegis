package effector

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/askripe/aegis/internal/store"
)

// CommandLoader retrieves an original command by its stream sequence. Sent
// markers store only this sequence, never argument text, credentials or images.
type CommandLoader interface {
	LoadCommand(context.Context, uint64) ([]byte, error)
}

// CommandLoaderFunc adapts a stream reader to CommandLoader.
type CommandLoaderFunc func(context.Context, uint64) ([]byte, error)

func (f CommandLoaderFunc) LoadCommand(ctx context.Context, sequence uint64) ([]byte, error) {
	return f(ctx, sequence)
}

// Rechecker routes rechecks to the same operation-owned marker state machine.
type Rechecker struct {
	Target   string
	Effects  store.Store
	Ops      map[string]*Processor
	Commands CommandLoader
	Log      *slog.Logger
}

// timeoutOwner applies the same aggregate attempt bound and AckWait heartbeat
// as RecheckConsumerSpec, including the initial done and sent reads.
func (r *Rechecker) timeoutOwner() *Processor {
	var owner *Processor
	ownerName := ""
	for name, processor := range r.Ops {
		if processor == nil {
			continue
		}
		if owner == nil || processor.manifest.Limits.AttemptTimeout > owner.manifest.Limits.AttemptTimeout ||
			(processor.manifest.Limits.AttemptTimeout == owner.manifest.Limits.AttemptTimeout && name < ownerName) {
			owner, ownerName = processor, name
		}
	}
	return owner
}

func (r *Rechecker) settlementContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if owner := r.timeoutOwner(); owner != nil {
		return owner.settlementContext(ctx)
	}
	if ctx.Err() == nil {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
}

func (r *Rechecker) nak(ctx context.Context, delivery Delivery, delay time.Duration) error {
	ctx, cancel := r.settlementContext(ctx)
	defer cancel()
	return delivery.Nak(ctx, delay)
}

func (r *Rechecker) settle(ctx context.Context, delivery Delivery, terminal bool) error {
	ctx, cancel := r.settlementContext(ctx)
	defer cancel()
	if terminal {
		return delivery.Term(ctx)
	}
	return delivery.Ack(ctx)
}

// Handle acknowledges finished and unknown commands without an upstream call.
func (r *Rechecker) Handle(ctx context.Context, delivery Delivery) error {
	logger := r.Log
	if logger == nil {
		logger = slog.Default()
	}
	if owner := r.timeoutOwner(); owner != nil {
		ctx = context.WithValue(ctx, deliveryStartKey{}, owner.now())
		attemptCtx, cancel := context.WithTimeout(ctx, owner.manifest.Limits.AttemptTimeout)
		defer cancel()
		ctx = attemptCtx
		heartbeat := owner.startHeartbeat(ctx, delivery, owner.ackWait/3)
		defer owner.stopHeartbeat(heartbeat)
	}
	if r.Effects == nil {
		return r.nak(ctx, delivery, 0)
	}
	request, err := DecodeRecheck(delivery.Data())
	if err != nil || request.Target != r.Target {
		logger.Error("recheck rejected", "target", r.Target, "seq", delivery.Seq())
		return r.settle(ctx, delivery, true)
	}
	if _, _, _, found, err := getDone(ctx, r.Effects, request.CmdID); err != nil {
		return r.nak(ctx, delivery, 0)
	} else if found {
		return r.settle(ctx, delivery, false)
	}
	marker, entry, found, err := getSent(ctx, r.Effects, request.CmdID)
	if err != nil {
		return r.nak(ctx, delivery, 0)
	}
	if !found {
		return r.settle(ctx, delivery, false)
	}
	processor := r.Ops[marker.Op]
	if marker.Target != r.Target || processor == nil || processor.target != r.Target || processor.op != marker.Op {
		// A mixed-version instance must leave an operation it does not own for a
		// capable instance instead of executing against the wrong target.
		return r.nak(ctx, delivery, 0)
	}
	release, acquired := processor.beginExecution(request.CmdID)
	if !acquired {
		return processor.nak(ctx, delivery, processor.manifest.Limits.AttemptTimeout)
	}
	defer release()
	cmd := marker.Command()
	limits := processor.manifest.Limits
	cmd.Retry = Retry{MaxAttempts: limits.MaxAttempts, Backoff: limits.Backoff, BackoffMax: limits.BackoffMax}
	raw, err := EncodeCommand(cmd)
	if err != nil {
		return err
	}
	return processor.reconcile(ctx, delivery, cmd, raw, marker, entry, 1, true, r.Commands)
}

// loadRecheckCommand restores arguments only when an idempotent reconciliation
// or a reliable-miss repeat actually needs them. A found non-idempotent effect
// can be settled from the marker alone.
func loadRecheckCommand(ctx context.Context, loader CommandLoader, marker SentMarker, processor *Processor) (Command, []byte, error) {
	if loader == nil || marker.CommandSeq == 0 {
		return Command{}, nil, fmt.Errorf("effector: original command is unavailable for recheck repeat")
	}
	raw, err := loader.LoadCommand(ctx, marker.CommandSeq)
	if err != nil {
		return Command{}, nil, fmt.Errorf("effector: load original command: %w", err)
	}
	cmd, err := DecodeCommand(raw)
	if err != nil {
		return Command{}, nil, fmt.Errorf("effector: decode original command")
	}
	if cmd.CmdID != marker.CmdID || cmd.Target != marker.Target || cmd.Op != marker.Op ||
		cmd.EffectKey != marker.EffectKey || cmd.Corr != marker.Corr || cmd.Caller != marker.Caller || cmd.ReplyTo != marker.ReplyTo {
		return Command{}, nil, fmt.Errorf("effector: original command identity mismatch")
	}
	if cmd.Target != processor.target || cmd.Op != processor.op || ValidateValue(processor.manifest.ArgsSchema, cmd.Args) != nil {
		return Command{}, nil, fmt.Errorf("effector: original command does not match the operation")
	}
	return cmd, raw, nil
}
