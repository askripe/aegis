package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/outbox"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

type asyncComponent struct {
	name     string
	ready    func(context.Context) error
	run      func(context.Context) error
	cancel   context.CancelFunc
	done     chan struct{}
	failures chan error
	once     sync.Once
}

func newAsyncComponent(name string, ready, run func(context.Context) error) *asyncComponent {
	return &asyncComponent{name: name, ready: ready, run: run, done: make(chan struct{}), failures: make(chan error, 1)}
}

func (c *asyncComponent) Name() string { return c.name }
func (c *asyncComponent) Start(ctx context.Context) error {
	if c.ready != nil {
		if err := c.ready(ctx); err != nil {
			return err
		}
	}
	runCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	go func() {
		defer close(c.done)
		err := c.run(runCtx)
		if runCtx.Err() == nil {
			if err == nil {
				err = errors.New("component ended without a stop request")
			}
			select {
			case c.failures <- fmt.Errorf("%s: %w", c.name, err):
			default:
			}
		}
	}()
	return nil
}
func (c *asyncComponent) Stop(ctx context.Context) error {
	var err error
	c.once.Do(func() {
		if c.cancel != nil {
			c.cancel()
		}
		select {
		case <-c.done:
		case <-ctx.Done():
			err = context.Cause(ctx)
		}
	})
	return err
}
func (c *asyncComponent) Failures() <-chan error { return c.failures }

var _ host.Component = (*asyncComponent)(nil)
var _ host.FailureSource = (*asyncComponent)(nil)

type componentSequence struct {
	name       string
	components []host.Component
	started    []host.Component
}

func newComponentSequence(name string, components ...host.Component) *componentSequence {
	return &componentSequence{name: name, components: components}
}

func (s *componentSequence) Name() string { return s.name }
func (s *componentSequence) Start(ctx context.Context) error {
	for _, component := range s.components {
		if err := component.Start(ctx); err != nil {
			_ = s.Stop(context.Background())
			return err
		}
		s.started = append(s.started, component)
	}
	return nil
}
func (s *componentSequence) Stop(ctx context.Context) error {
	var errs []error
	for index := len(s.started) - 1; index >= 0; index-- {
		if err := s.started[index].Stop(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	s.started = nil
	return errors.Join(errs...)
}
func (s *componentSequence) Failures() <-chan error {
	channels := make([]<-chan error, 0, len(s.components))
	for _, component := range s.components {
		if source, ok := component.(host.FailureSource); ok {
			channels = append(channels, source.Failures())
		}
	}
	return mergeFailures(channels...)
}

var _ host.Component = (*componentSequence)(nil)
var _ host.FailureSource = (*componentSequence)(nil)

type pendingFlush struct {
	processes store.Store
	data      store.Store
	entries   store.Store
	relay     *outbox.Relay
	publisher scheduler.Publisher
	logger    *slog.Logger
}

func newPendingFlush(conn *natsx.Conn, orphanAfter time.Duration, logger *slog.Logger) (*pendingFlush, error) {
	proc, err := conn.Store(store.KindProc)
	if err != nil {
		return nil, err
	}
	entries, err := conn.Store(store.KindOutbox)
	if err != nil {
		return nil, err
	}
	relay, err := outbox.NewRelay(outbox.RelayConfig{
		Outbox: entries, Data: conn.Data(), Publisher: conn.BusV2(), OrphanAfter: orphanAfter,
		ServerNow: conn.ServerTime, Logger: logger,
	})
	if err != nil {
		return nil, err
	}
	return &pendingFlush{processes: proc, data: conn.Data(), entries: entries, relay: relay, publisher: conn.BusV2(), logger: logger}, nil
}

func (f *pendingFlush) Flush(ctx context.Context) error {
	var errs []error
	flushStore := func(storage store.Store, prefixes []string) {
		seen := make(map[string]bool)
		for _, prefix := range prefixes {
			entries, err := store.List(ctx, storage, prefix)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			for _, entry := range entries {
				if seen[entry.Key] {
					continue
				}
				seen[entry.Key] = true
				if err := outbox.FlushProcessPending(ctx, storage, entry.Key, f.publisher, f.logger); err != nil {
					errs = append(errs, err)
				}
			}
		}
	}
	flushStore(f.processes, []string{"proc."})
	flushStore(f.data, []string{"link.", "tkr."})
	entries, err := store.List(ctx, f.entries, "")
	if err != nil {
		errs = append(errs, err)
	}
	for _, entry := range entries {
		if _, err := f.relay.Process(ctx, entry.Key); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
