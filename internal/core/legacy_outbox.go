package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/askripe/aegis/internal/outbox"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

const legacyOutboxSweepInterval = 30 * time.Second

// legacyOutboxRelayConfig contains the unleased v1 relay. Ordered runs keep
// their synchronous OBX-4 ready/flush boundary; this relay recovers entries
// whose run failed before that boundary or whose process stopped during it.
type legacyOutboxRelayConfig struct {
	Outbox    store.Store
	Data      store.Store
	Publisher scheduler.Publisher
	ServerNow func() time.Time
	Logger    *slog.Logger
	Interval  time.Duration
}

type legacyOutboxRelay struct {
	outbox   store.Store
	relay    *outbox.Relay
	logger   *slog.Logger
	interval time.Duration
	done     chan struct{}
}

// startLegacyOutboxRelay opens the required watch before startup proceeds.
// Initial watch entries include ready entries left by a stopped process. Later
// ready updates are deliberately left to the ordered run's synchronous flush;
// the periodic sweep remains their recovery path and avoids racing that flush.
func startLegacyOutboxRelay(ctx context.Context, cfg legacyOutboxRelayConfig) (*legacyOutboxRelay, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	relay, err := outbox.NewRelay(outbox.RelayConfig{
		Outbox: cfg.Outbox, Data: cfg.Data, Publisher: cfg.Publisher,
		ServerNow: cfg.ServerNow, Logger: cfg.Logger,
	})
	if err != nil {
		return nil, err
	}
	if cfg.Interval == 0 {
		cfg.Interval = legacyOutboxSweepInterval
	}
	if cfg.Interval <= 0 {
		return nil, errors.New("outbox: legacy sweep interval must be positive")
	}
	watch, err := store.StartWatch(ctx, cfg.Outbox, "")
	if err != nil {
		return nil, fmt.Errorf("outbox: watch legacy entries: %w", err)
	}
	r := &legacyOutboxRelay{
		outbox: cfg.Outbox, relay: relay, logger: cfg.Logger, interval: cfg.Interval,
		done: make(chan struct{}),
	}
	go r.run(ctx, watch)
	return r, nil
}

func (r *legacyOutboxRelay) run(ctx context.Context, watch store.Watch) {
	defer close(r.done)
	defer func() {
		if watch != nil {
			_ = watch.Stop()
		}
	}()
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	initial := true
	for {
		if watch == nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
			var err error
			watch, err = store.StartWatch(ctx, r.outbox, "")
			if err != nil {
				if ctx.Err() == nil {
					r.logger.Warn("outbox flush deferred", "error", err.Error())
				}
				continue
			}
			initial = true
		}
		select {
		case <-ctx.Done():
			return
		case entry, ok := <-watch.Updates():
			if !ok {
				_ = watch.Stop()
				watch = nil
				if ctx.Err() == nil {
					r.logger.Warn("outbox flush deferred", "error", "outbox: legacy watch closed")
				}
				continue
			}
			if entry == nil {
				initial = false
				continue
			}
			if entry.Operation != store.OperationPut {
				continue
			}
			if !initial && !legacyOutboxStaged(entry.Value) {
				continue
			}
			r.process(ctx, entry.Key)
		case <-ticker.C:
			r.sweep(ctx)
		}
	}
}

// legacyOutboxStaged filters post-commit ready updates from the live watch.
// Malformed values are processed so the relay reports rather than hides them.
func legacyOutboxStaged(value []byte) bool {
	var entry struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(value, &entry); err != nil {
		return true
	}
	return entry.State != outbox.StateReady && entry.State != outbox.StateOrphaned
}

func (r *legacyOutboxRelay) process(ctx context.Context, key string) {
	if _, err := r.relay.Process(ctx, key); err != nil && ctx.Err() == nil {
		r.logger.Warn("outbox flush deferred", "key", key, "error", err.Error())
	}
}

func (r *legacyOutboxRelay) sweep(ctx context.Context) {
	entries, err := store.List(ctx, r.outbox, "")
	if err != nil {
		if ctx.Err() == nil {
			r.logger.Warn("outbox flush deferred", "error", err.Error())
		}
		return
	}
	for _, entry := range entries {
		r.process(ctx, entry.Key)
	}
}
