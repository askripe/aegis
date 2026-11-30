package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

const (
	// SweepLeaseDuration is the v2 server-side outbox lease period.
	SweepLeaseDuration = 45 * time.Second
	// SweepRenewInterval is the v2 outbox lease renewal period.
	SweepRenewInterval = 15 * time.Second
	// SweepSelfFenceAfter is two-thirds of the outbox lease.
	SweepSelfFenceAfter = 30 * time.Second
	// SweepInterval is the v2 outbox scan period.
	SweepInterval = 30 * time.Second
)

// SweeperConfig contains the host-owned v2 sweep dependencies.
type SweeperConfig struct {
	Outbox      store.Store
	Data        store.Store
	Locks       store.Store
	Publisher   scheduler.Publisher
	Holder      string
	OrphanAfter time.Duration
	Now         func() time.Time
	ServerNow   func() time.Time
	Logger      *slog.Logger
	Interval    time.Duration
	Lease       *scheduler.Lease
	// Pending receives the number of unpublished entries after each complete
	// sweep (aegis_outbox_pending, OBS-12); nil = not reported.
	Pending func(count int)
}

// Sweeper lists only aegis_outbox. Process-pending flushing remains the
// delivery host's unleased FlushProcessPending operation.
type Sweeper struct {
	outbox   store.Store
	lease    *scheduler.Lease
	relay    *Relay
	log      *slog.Logger
	interval time.Duration
	pending  func(int)
}

// NewSweeper constructs the exactly-one-host outbox sweep.
func NewSweeper(cfg SweeperConfig) (*Sweeper, error) {
	if cfg.Outbox == nil || cfg.Data == nil || cfg.Publisher == nil {
		return nil, errors.New("outbox: outbox, data, and publisher are required")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Interval == 0 {
		cfg.Interval = SweepInterval
	}
	if cfg.Interval <= 0 {
		return nil, errors.New("outbox: sweep interval must be positive")
	}
	lease := cfg.Lease
	if lease == nil {
		var err error
		lease, err = scheduler.NewLease(scheduler.LeaseConfig{Store: cfg.Locks, Key: "outbox-sweep", Holder: cfg.Holder,
			Duration: SweepLeaseDuration, RenewInterval: SweepRenewInterval, SelfFenceAfter: SweepSelfFenceAfter,
			Now: cfg.Now, ServerNow: cfg.ServerNow, Logger: cfg.Logger})
		if err != nil {
			return nil, err
		}
	}
	serverNow := cfg.ServerNow
	if serverNow == nil {
		serverNow = lease.ServerNow
	}
	relay, err := NewRelay(RelayConfig{Outbox: cfg.Outbox, Data: cfg.Data, Publisher: leasePublisher{lease: lease, next: cfg.Publisher},
		OrphanAfter: cfg.OrphanAfter, ServerNow: serverNow, Logger: cfg.Logger})
	if err != nil {
		return nil, err
	}
	return &Sweeper{outbox: cfg.Outbox, lease: lease, relay: relay, log: cfg.Logger, interval: cfg.Interval, pending: cfg.Pending}, nil
}

type leasePublisher struct {
	lease *scheduler.Lease
	next  scheduler.Publisher
}

func (p leasePublisher) PublishMessage(ctx context.Context, publication bus.Publication) (bus.PublishResult, error) {
	if !p.lease.Held() {
		return bus.PublishResult{}, scheduler.ErrLeaseLost
	}
	return p.next.PublishMessage(ctx, publication)
}

// Acquire attempts leadership and immediately sweeps retained entries.
func (s *Sweeper) Acquire(ctx context.Context) (bool, error) {
	acquired, err := s.lease.Acquire(ctx)
	if err != nil || !acquired {
		return acquired, err
	}
	if err := s.SweepOnce(ctx); err != nil && !errors.Is(err, scheduler.ErrLeaseLost) {
		return true, err
	}
	return true, nil
}

// SweepOnce lists the KV bucket directly and processes entries in key order.
func (s *Sweeper) SweepOnce(ctx context.Context) error {
	if !s.lease.Held() {
		return nil
	}
	entries, err := store.List(ctx, s.outbox, "")
	if err != nil {
		return fmt.Errorf("outbox: list sweep keys: %w", err)
	}
	pending := 0
	for _, entry := range entries {
		if !s.lease.Held() {
			return scheduler.ErrLeaseLost
		}
		outcome, err := s.relay.Process(ctx, entry.Key)
		if err != nil {
			return err
		}
		if outcome == OutcomeDeferred {
			pending++
		}
	}
	if s.pending != nil {
		s.pending(pending)
	}
	return nil
}

// Run contends, sweeps, and renews until ctx ends.
func (s *Sweeper) Run(ctx context.Context) error {
	defer func() {
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.lease.Release(rctx); err != nil {
			s.log.Warn("outbox lease release failed", "error", err.Error())
		}
	}()
	if _, err := s.Acquire(ctx); err != nil {
		return err
	}
	sweep := time.NewTicker(s.interval)
	renew := time.NewTicker(s.lease.RenewInterval())
	defer sweep.Stop()
	defer renew.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-sweep.C:
			if !s.lease.Held() {
				if _, err := s.Acquire(ctx); err != nil {
					return err
				}
				continue
			}
			if err := s.SweepOnce(ctx); err != nil && !errors.Is(err, scheduler.ErrLeaseLost) {
				return err
			}
		case <-renew.C:
			if s.lease.Held() {
				if _, err := s.lease.Renew(ctx); err != nil {
					s.log.Warn("outbox renewal failed", "error", err.Error())
				}
			}
		}
	}
}
