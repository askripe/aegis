package host

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeFetcher is a participant that fetches outside the consumer driver (the
// core targets of the binary).
type fakeFetcher struct {
	log      *eventLog
	mu       sync.Mutex
	work     context.Context
	inFlight atomic.Int64
	stopped  atomic.Bool
}

func (f *fakeFetcher) SetWork(work context.Context) {
	f.mu.Lock()
	f.work = work
	f.mu.Unlock()
	f.log.add("fetcher.set_work")
}

func (f *fakeFetcher) StopFetching(context.Context) {
	f.stopped.Store(true)
	f.log.add("fetcher.stop_fetching")
}

func (f *fakeFetcher) InFlight() int64 { return f.inFlight.Load() }

func (f *fakeFetcher) workContext() context.Context {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.work
}

// TestF1069HostDrainsFetchers checks the host side of F-1069 (HST-6 as
// amended by P-117 for the core targets): the host hands its work context to
// every fetcher before the components start, stops their fetching when the
// stop begins, waits in the drain while a fetcher reports a running handler,
// releases nothing before that, and cancels the work context with the drain's
// cause only after the handler is done or host.drain ends.
func TestF1069HostDrainsFetchers(t *testing.T) {
	start := func(t *testing.T, drain time.Duration) (serviceFixture, *fakeFetcher, *Service) {
		t.Helper()
		fixture := newServiceFixture(t, nil)
		fixture.opts.Host.Drain = drain
		fetcher := &fakeFetcher{log: fixture.log}
		fixture.opts.Fetchers = []Fetcher{fetcher}
		service, err := NewService(fixture.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := service.Activate(); err != nil {
			t.Fatal(err)
		}
		return fixture, fetcher, service
	}

	t.Run("drain_waits_for_the_fetcher_handler", func(t *testing.T) {
		fixture, fetcher, service := start(t, 5*time.Second)
		events := fixture.log.snapshot()
		setWork, bridgeStart := slices.Index(events, "fetcher.set_work"), slices.Index(events, "bridge.start")
		if setWork < 0 || bridgeStart < 0 || setWork > bridgeStart {
			t.Fatalf("the work context was not handed over before the components started: %v", events)
		}
		work := fetcher.workContext()
		if work == nil || work.Err() != nil {
			t.Fatal("the fetcher got no live work context")
		}
		fetcher.inFlight.Store(1)
		stopped := make(chan struct{})
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = service.Stop(ctx)
			close(stopped)
		}()
		waitCondition(t, time.Second, fetcher.stopped.Load, "Stop did not stop the fetcher's fetching")
		select {
		case <-stopped:
			t.Fatal("Stop returned while the fetcher had a handler in flight")
		case <-time.After(100 * time.Millisecond):
		}
		if work.Err() != nil {
			t.Fatal("the work context ended while the fetcher had a handler in flight")
		}
		for _, event := range fixture.log.snapshot() {
			if event == "registry.delete" || strings.HasSuffix(event, ".stop") {
				t.Fatalf("%s before the fetcher's handler finished: %v", event, fixture.log.snapshot())
			}
		}
		fetcher.inFlight.Store(0)
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatal("Stop did not return after the fetcher's handler finished")
		}
		if !errors.Is(context.Cause(work), errDrainEnded) {
			t.Fatalf("work context cause after the stop = %v, want the end of the drain", context.Cause(work))
		}
	})

	t.Run("drain_end_cancels_the_work_context", func(t *testing.T) {
		_, fetcher, service := start(t, 200*time.Millisecond)
		work := fetcher.workContext()
		fetcher.inFlight.Store(1)
		began := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_ = service.Stop(ctx)
		if !fetcher.stopped.Load() {
			t.Fatal("Stop did not stop the fetcher's fetching")
		}
		if !errors.Is(context.Cause(work), errDrainEnded) {
			t.Fatalf("work context cause = %v, want the end of the drain", context.Cause(work))
		}
		if elapsed := time.Since(began); elapsed < 150*time.Millisecond {
			t.Fatalf("the work context ended after %s, before host.drain", elapsed)
		}
	})
}
