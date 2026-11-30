package reconcile

import (
	"context"
	"errors"

	"github.com/askripe/aegis/internal/effectrt"
)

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
