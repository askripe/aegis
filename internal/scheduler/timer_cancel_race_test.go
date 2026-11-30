package scheduler_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

// TestSCH1CancelPendingToleratesCompetingDelete covers the timer-cancel item
// after its process record commit when the timer changes between the read and
// the revision-conditioned delete. The real store answers ErrRevision for an
// absent key and for a stale revision alike (STR-2); only a proven absent timer
// is a successful cancel.
func TestSCH1CancelPendingToleratesCompetingDelete(t *testing.T) {
	t.Run("timer_fired_after_the_cancel_read_it", func(t *testing.T) {
		clock := newFakeClock()
		timers := newMemoryStore(clock.Now)
		if err := scheduler.ArmPending(context.Background(), timers, mustDomainTimer(t, "pid", "ticket", "repeat", 7, clock.Now().Add(time.Minute))); err != nil {
			t.Fatal(err)
		}
		id := effectrt.TimerID("pid", "repeat", 7)
		key := scheduler.Key(id)
		var raced atomic.Bool
		timers.before = func(op, current string, _ uint64) error {
			if op == "delete" && current == key && raced.CompareAndSwap(false, true) {
				timers.mu.Lock()
				delete(timers.entries, key)
				timers.mu.Unlock()
			}
			return nil
		}
		if err := scheduler.CancelPending(context.Background(), timers, id); err != nil {
			t.Fatalf("cancel after a competing delete = %v, want nil", err)
		}
		if !raced.Load() {
			t.Fatal("the competing delete was not injected")
		}
		if _, err := timers.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("timer after the cancel = %v, want ErrNotFound", err)
		}
	})

	t.Run("newer_timer_generation_is_a_real_conflict", func(t *testing.T) {
		clock := newFakeClock()
		timers := newMemoryStore(clock.Now)
		if err := scheduler.ArmPending(context.Background(), timers, mustDomainTimer(t, "pid", "ticket", "repeat", 8, clock.Now().Add(time.Minute))); err != nil {
			t.Fatal(err)
		}
		id := effectrt.TimerID("pid", "repeat", 8)
		key := scheduler.Key(id)
		var replaced atomic.Bool
		timers.before = func(op, current string, _ uint64) error {
			if op == "delete" && current == key && replaced.CompareAndSwap(false, true) {
				timers.mu.Lock()
				newer := timers.entries[key]
				newer.Revision++
				timers.entries[key] = newer
				timers.mu.Unlock()
			}
			return nil
		}
		err := scheduler.CancelPending(context.Background(), timers, id)
		if !errors.Is(err, store.ErrRevision) {
			t.Fatalf("cancel against a newer timer = %v, want ErrRevision", err)
		}
		if _, err := timers.Get(context.Background(), key); err != nil {
			t.Fatalf("newer timer was removed by the conflicting cancel: %v", err)
		}
	})
}
