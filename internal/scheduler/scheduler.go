package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
)

const (
	// TimerScanInterval is the normal SCH-3 scan period.
	TimerScanInterval = time.Second
)

// ErrLeaseLost identifies a normal fenced handover between publication and
// deletion. The timer remains durable for the next holder.
var ErrLeaseLost = errors.New("scheduler: lease lost")

// Publisher is the acknowledged, header-aware subset of bus.V2 used here.
type Publisher interface {
	PublishMessage(ctx context.Context, publication bus.Publication) (bus.PublishResult, error)
}

// Config contains the host-owned scheduler dependencies.
type Config struct {
	Timers       store.Store
	Locks        store.Store
	Publisher    Publisher
	Holder       string
	Logger       *slog.Logger
	Now          func() time.Time
	ServerNow    func() time.Time
	ScanInterval time.Duration
	Lease        *Lease // optional, for a shared host-owned lease or a test fake clock
}

// Scheduler fires durable one-shot timers while holding the scheduler lease.
type Scheduler struct {
	timers       store.Store
	publisher    Publisher
	log          *slog.Logger
	now          func() time.Time
	scanInterval time.Duration
	lease        *Lease
}

// New constructs a scheduler. Only a module host should instantiate one.
func New(cfg Config) (*Scheduler, error) {
	if cfg.Timers == nil || cfg.Publisher == nil {
		return nil, errors.New("scheduler: timers and publisher are required")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.ScanInterval == 0 {
		cfg.ScanInterval = TimerScanInterval
	}
	if cfg.ScanInterval <= 0 {
		return nil, errors.New("scheduler: scan interval must be positive")
	}
	lease := cfg.Lease
	if lease == nil {
		var err error
		lease, err = NewLease(LeaseConfig{Store: cfg.Locks, Key: "scheduler", Holder: cfg.Holder,
			Duration: SchedulerLeaseDuration, RenewInterval: SchedulerRenewInterval,
			SelfFenceAfter: SchedulerSelfFenceAfter, Now: cfg.Now, ServerNow: cfg.ServerNow, Logger: cfg.Logger})
		if err != nil {
			return nil, err
		}
	}
	return &Scheduler{timers: cfg.Timers, publisher: cfg.Publisher, log: cfg.Logger,
		now: cfg.Now, scanInterval: cfg.ScanInterval, lease: lease}, nil
}

// Lease returns the host's scheduler lease for inspection and deterministic tests.
func (s *Scheduler) Lease() *Lease { return s.lease }

// Acquire attempts leadership and immediately fires any overdue timers.
func (s *Scheduler) Acquire(ctx context.Context) (bool, error) {
	acquired, err := s.lease.Acquire(ctx)
	if err != nil || !acquired {
		return acquired, err
	}
	if err := s.ScanOnce(ctx); err != nil && !errors.Is(err, ErrLeaseLost) {
		return true, err
	}
	return true, nil
}

// ScanOnce publishes every currently due one-shot timer in key order.
func (s *Scheduler) ScanOnce(ctx context.Context) error {
	if !s.lease.Held() {
		return nil
	}
	entries, err := store.List(ctx, s.timers, TimerKeyPrefix)
	if err != nil {
		return fmt.Errorf("scheduler: list timers: %w", err)
	}
	for _, entry := range entries {
		if !s.lease.Held() {
			return ErrLeaseLost
		}
		var timer Timer
		if err := json.Unmarshal(entry.Value, &timer); err != nil {
			return fmt.Errorf("scheduler: decode timer %s: %w", entry.Key, err)
		}
		if timer.Due.After(s.now()) {
			continue
		}
		if err := s.fire(ctx, entry, timer); err != nil {
			return err
		}
	}
	return nil
}

func (s *Scheduler) fire(ctx context.Context, entry store.Entry, timer Timer) error {
	if entry.Key != Key(strings.TrimPrefix(timer.MsgID, "timer:")) || !strings.HasPrefix(timer.MsgID, "timer:") || timer.Subject == "" {
		return fmt.Errorf("scheduler: timer %s has inconsistent subject or message id", entry.Key)
	}
	if !s.lease.Held() {
		return ErrLeaseLost
	}
	_, err := s.publisher.PublishMessage(ctx, bus.Publication{Subject: timer.Subject, MsgID: timer.MsgID, Data: timer.Data,
		Headers: deferredHeaders(timer.Headers), Trace: timer.Trace()})
	if err != nil {
		return fmt.Errorf("scheduler: publish timer %s: %w", entry.Key, err)
	}
	fenced, err := s.lease.Fence(ctx)
	if err != nil {
		return err
	}
	if !fenced {
		return ErrLeaseLost
	}
	if err := store.DeleteAtRevision(ctx, s.timers, entry.Key, entry.Revision); err != nil {
		return fmt.Errorf("scheduler: delete fired timer %s: %w", entry.Key, err)
	}
	s.log.Info("timer published", "key", entry.Key, "subject", timer.Subject, "msg_id", timer.MsgID)
	return nil
}

// Run contends, scans, and renews until ctx ends. Renewal errors self-fence but
// are recoverable; storage and publication scan errors are returned to the host.
func (s *Scheduler) Run(ctx context.Context) error {
	defer func() {
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.lease.Release(rctx); err != nil {
			s.log.Warn("scheduler lease release failed", "error", err.Error())
		}
	}()
	if _, err := s.Acquire(ctx); err != nil {
		return err
	}
	scan := time.NewTicker(s.scanInterval)
	renew := time.NewTicker(s.lease.RenewInterval())
	defer scan.Stop()
	defer renew.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-scan.C:
			if !s.lease.Held() {
				if _, err := s.Acquire(ctx); err != nil {
					return err
				}
				continue
			}
			if err := s.ScanOnce(ctx); err != nil && !errors.Is(err, ErrLeaseLost) {
				return err
			}
		case <-renew.C:
			if s.lease.Held() {
				if _, err := s.lease.Renew(ctx); err != nil {
					s.log.Warn("scheduler renewal failed", "error", err.Error())
				}
			}
		}
	}
}
