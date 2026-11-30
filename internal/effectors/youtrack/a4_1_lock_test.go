package youtrack

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

// slowRenewLocks holds the first renewal Update in flight until its context
// ends or the bound passes, like a NATS KV Update that the caller's context
// can fail (nats.go requestWithContext).
type slowRenewLocks struct {
	*testStore
	bound    time.Duration
	inflight chan struct{}
	once     sync.Once
}

func (s *slowRenewLocks) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	first := false
	s.once.Do(func() { first = true })
	if first {
		close(s.inflight)
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(s.bound):
		}
	}
	return s.testStore.Update(ctx, key, value, revision)
}

// TestF945ReleaseDuringRenewalDeletesTheLock proves F-945: release() during a
// renewal Update in flight lets that Update finish, then deletes the lock by
// its latest revision, so another instance acquires it at once (YTE-12).
func TestF945ReleaseDuringRenewalDeletesTheLock(t *testing.T) {
	previous := lockRenewInterval
	lockRenewInterval = 20 * time.Millisecond
	t.Cleanup(func() { lockRenewInterval = previous })

	rig := newTestRig(t)
	locks := &slowRenewLocks{testStore: rig.locks, bound: 300 * time.Millisecond, inflight: make(chan struct{})}
	first := rig.effector(t, func(cfg *Config) { cfg.Locks = locks; cfg.Instance = "yt-1"; cfg.Now = time.Now })
	second := rig.effector(t, func(cfg *Config) { cfg.Locks = locks; cfg.Instance = "yt-2"; cfg.Now = time.Now })
	const key = "yt.ITI-1"
	lease, failure := first.acquireLock(context.Background(), key, "cmd-1")
	if failure != nil {
		t.Fatalf("acquireLock: %#v", failure)
	}
	select {
	case <-locks.inflight:
	case <-time.After(5 * time.Second):
		t.Fatal("no renewal Update started")
	}
	lease.release()
	if _, err := rig.locks.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("lock after release: err=%v, want deleted", err)
	}
	started := time.Now()
	other, failure := second.acquireLock(context.Background(), key, "cmd-2")
	if failure != nil {
		t.Fatalf("second instance acquire: %#v", failure)
	}
	defer other.release()
	if waited := time.Since(started); waited > time.Second {
		t.Fatalf("second instance waited %s, want at once", waited)
	}
}
