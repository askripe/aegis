package effectrt_test

import (
	"context"
	"errors"

	"github.com/askripe/aegis/internal/effectrt"
)

// ResolverFunc adapts a function to effectrt.Resolver.
type ResolverFunc func(context.Context, string) (effectrt.TargetResolution, error)

// ResolveTarget implements effectrt.Resolver.
func (f ResolverFunc) ResolveTarget(ctx context.Context, target string) (effectrt.TargetResolution, error) {
	return f(ctx, target)
}

// SchedulerFuncs adapts scheduler functions.
type SchedulerFuncs struct {
	ArmFunc    func(context.Context, effectrt.Timer) error
	CancelFunc func(context.Context, string) error
}

// Arm implements effectrt.Scheduler.
func (s SchedulerFuncs) Arm(ctx context.Context, timer effectrt.Timer) error {
	if s.ArmFunc == nil {
		return errors.New("effectrt: scheduler arm is not configured")
	}
	return s.ArmFunc(ctx, timer)
}

// Cancel implements effectrt.Scheduler.
func (s SchedulerFuncs) Cancel(ctx context.Context, timerID string) error {
	if s.CancelFunc == nil {
		return errors.New("effectrt: scheduler cancel is not configured")
	}
	return s.CancelFunc(ctx, timerID)
}
