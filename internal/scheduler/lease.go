package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/store"
)

const (
	// SchedulerLeaseDuration is the SCH-2 server-side lease period.
	SchedulerLeaseDuration = 15 * time.Second
	// SchedulerRenewInterval is the SCH-2 renewal period.
	SchedulerRenewInterval = 5 * time.Second
	// SchedulerSelfFenceAfter is two-thirds of the scheduler lease.
	SchedulerSelfFenceAfter = 10 * time.Second
)

// LeaseValue is stored under scheduler or outbox-sweep in aegis_locks. Until is
// informational; competing hosts judge expiry from Entry.Created instead.
type LeaseValue struct {
	Holder string    `json:"holder"`
	Epoch  uint64    `json:"epoch"`
	Until  time.Time `json:"until"`
}

// LeaseConfig controls one revision-fenced lease. Now supplies wall time and a
// monotonic reading. ServerNow is required and must be derived from server
// revision timestamps; expiry never falls back to a holder's wall clock.
type LeaseConfig struct {
	Store          store.Store
	Key            string
	Holder         string
	Duration       time.Duration
	RenewInterval  time.Duration
	SelfFenceAfter time.Duration
	Now            func() time.Time
	ServerNow      func() time.Time
	Logger         *slog.Logger
}

// Lease is one host's lease state. Every renewal and release is conditioned on
// the exact KV revision most recently written by this holder.
type Lease struct {
	cfg LeaseConfig

	opMu sync.Mutex
	mu   sync.RWMutex

	held            bool
	revision        uint64
	epoch           uint64
	lastSuccessSent time.Time
}

// NewLease validates cfg. Zero durations select the SCH-2 values.
func NewLease(cfg LeaseConfig) (*Lease, error) {
	if cfg.Store == nil || cfg.Key == "" || cfg.Holder == "" {
		return nil, errors.New("scheduler: lease store, key, and holder are required")
	}
	if cfg.Duration == 0 {
		cfg.Duration = SchedulerLeaseDuration
	}
	if cfg.RenewInterval == 0 {
		cfg.RenewInterval = SchedulerRenewInterval
	}
	if cfg.SelfFenceAfter == 0 {
		cfg.SelfFenceAfter = cfg.Duration * 2 / 3
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.ServerNow == nil {
		return nil, errors.New("scheduler: revision-derived server clock is required")
	}
	if cfg.Duration <= 0 || cfg.RenewInterval <= 0 || cfg.SelfFenceAfter <= 0 || cfg.SelfFenceAfter > cfg.Duration {
		return nil, errors.New("scheduler: invalid lease timing")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Lease{cfg: cfg}, nil
}

// RenewInterval returns the configured renewal period.
func (l *Lease) RenewInterval() time.Duration { return l.cfg.RenewInterval }

// Holder returns the configured instance identifier.
func (l *Lease) Holder() string { return l.cfg.Holder }

// Snapshot returns the currently held fencing revision and epoch.
func (l *Lease) Snapshot() (revision, epoch uint64, held bool) {
	l.selfFence()
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.revision, l.epoch, l.held
}

// Held reports whether this host may perform lease-protected work right now.
func (l *Lease) Held() bool {
	_, _, held := l.Snapshot()
	return held
}

func (l *Lease) selfFence() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held && l.cfg.Now().Sub(l.lastSuccessSent) > l.cfg.SelfFenceAfter {
		l.held = false
	}
}

func (l *Lease) invalidate() {
	l.mu.Lock()
	l.held = false
	l.mu.Unlock()
}

func (l *Lease) adopt(revision, epoch uint64, sent time.Time) {
	l.mu.Lock()
	l.revision = revision
	l.epoch = epoch
	l.lastSuccessSent = sent
	l.held = true
	l.mu.Unlock()
}

func (l *Lease) serverNow() time.Time { return l.cfg.ServerNow() }

// ServerNow exposes the same revision-derived clock to outbox age checks.
func (l *Lease) ServerNow() time.Time { return l.serverNow() }

func (l *Lease) encoded(epoch uint64) ([]byte, error) {
	value, err := json.Marshal(LeaseValue{Holder: l.cfg.Holder, Epoch: epoch, Until: l.cfg.Now().UTC().Add(l.cfg.Duration)})
	if err != nil {
		return nil, fmt.Errorf("scheduler: encode lease %s: %w", l.cfg.Key, err)
	}
	return value, nil
}

// Acquire attempts to create an absent or expired lease, or to reacquire the
// caller's own still-live lease. A competing live holder returns (false, nil).
func (l *Lease) Acquire(ctx context.Context) (bool, error) {
	l.opMu.Lock()
	defer l.opMu.Unlock()
	if l.Held() {
		return true, nil
	}
	for attempt := 0; attempt < 4; attempt++ {
		entry, err := l.cfg.Store.Get(ctx, l.cfg.Key)
		if errors.Is(err, store.ErrNotFound) {
			value, encodeErr := l.encoded(1)
			if encodeErr != nil {
				return false, encodeErr
			}
			sent := l.cfg.Now()
			revision, createErr := l.cfg.Store.Create(ctx, l.cfg.Key, value)
			if createErr == nil {
				l.adopt(revision, 1, sent)
				return true, nil
			}
			if errors.Is(createErr, store.ErrExists) || errors.Is(createErr, store.ErrRevision) {
				continue
			}
			l.invalidate()
			return false, fmt.Errorf("scheduler: acquire lease %s: %w", l.cfg.Key, createErr)
		}
		if err != nil {
			l.invalidate()
			return false, fmt.Errorf("scheduler: read lease %s: %w", l.cfg.Key, err)
		}
		var current LeaseValue
		if err := json.Unmarshal(entry.Value, &current); err != nil {
			l.invalidate()
			return false, fmt.Errorf("scheduler: decode lease %s: %w", l.cfg.Key, err)
		}
		live := l.serverNow().Before(entry.Created.Add(l.cfg.Duration))
		if live && current.Holder != l.cfg.Holder {
			l.invalidate()
			return false, nil
		}
		if live && current.Holder == l.cfg.Holder && current.Epoch == 0 {
			return false, fmt.Errorf("scheduler: lease %s has zero epoch", l.cfg.Key)
		}
		value, err := l.encoded(current.Epoch + 1)
		if err != nil {
			return false, err
		}
		sent := l.cfg.Now()
		revision, err := l.cfg.Store.Update(ctx, l.cfg.Key, value, entry.Revision)
		if err == nil {
			l.adopt(revision, current.Epoch+1, sent)
			return true, nil
		}
		if errors.Is(err, store.ErrRevision) || errors.Is(err, store.ErrNotFound) {
			continue
		}
		l.invalidate()
		return false, fmt.Errorf("scheduler: replace lease %s: %w", l.cfg.Key, err)
	}
	l.invalidate()
	return false, nil
}

// Renew updates the exact held revision. Every failure self-fences immediately.
func (l *Lease) Renew(ctx context.Context) (bool, error) {
	l.opMu.Lock()
	defer l.opMu.Unlock()
	if !l.Held() {
		return false, nil
	}
	_, epoch, _ := l.Snapshot()
	value, err := l.encoded(epoch)
	if err != nil {
		l.invalidate()
		return false, err
	}
	l.mu.RLock()
	revision := l.revision
	l.mu.RUnlock()
	sent := l.cfg.Now()
	newRevision, err := l.cfg.Store.Update(ctx, l.cfg.Key, value, revision)
	if err != nil {
		l.invalidate()
		return false, fmt.Errorf("scheduler: renew lease %s: %w", l.cfg.Key, err)
	}
	l.adopt(newRevision, epoch, sent)
	return true, nil
}

// Fence re-reads the lease and proves that its revision is still the last
// revision written by this holder. Any failure or mismatch stops protected work.
func (l *Lease) Fence(ctx context.Context) (bool, error) {
	l.opMu.Lock()
	defer l.opMu.Unlock()
	if !l.Held() {
		return false, nil
	}
	_, epoch, _ := l.Snapshot()
	l.mu.RLock()
	revision := l.revision
	l.mu.RUnlock()
	entry, err := l.cfg.Store.Get(ctx, l.cfg.Key)
	if err != nil {
		l.invalidate()
		return false, fmt.Errorf("scheduler: fence lease %s: %w", l.cfg.Key, err)
	}
	var current LeaseValue
	if err := json.Unmarshal(entry.Value, &current); err != nil {
		l.invalidate()
		return false, fmt.Errorf("scheduler: decode fence %s: %w", l.cfg.Key, err)
	}
	if entry.Revision != revision || current.Holder != l.cfg.Holder || current.Epoch != epoch {
		l.invalidate()
		return false, nil
	}
	return true, nil
}

// Release deletes only the last revision written by this holder. It is safe to
// call after self-fencing; a newer holder's revision can never be deleted.
func (l *Lease) Release(ctx context.Context) error {
	l.opMu.Lock()
	defer l.opMu.Unlock()
	l.mu.Lock()
	revision := l.revision
	held := l.held
	l.held = false
	l.mu.Unlock()
	if revision == 0 {
		return nil
	}
	err := l.cfg.Store.Delete(ctx, l.cfg.Key, revision)
	if errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrRevision) {
		return nil
	}
	if err != nil {
		if held {
			return fmt.Errorf("scheduler: release lease %s: %w", l.cfg.Key, err)
		}
		return nil
	}
	return nil
}
