package host

import (
	"context"
	"sync"
	"testing"
	"time"
)

// ctxProbe records, per step name, whether the context a post-drain step got
// was still live when the step ran.
type ctxProbe struct {
	mu   sync.Mutex
	live map[string]bool
}

func (p *ctxProbe) mark(step string, ctx context.Context) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.live == nil {
		p.live = make(map[string]bool)
	}
	p.live[step] = ctx.Err() == nil
}

func (p *ctxProbe) get(step string) (live, ran bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	live, ran = p.live[step]
	return live, ran
}

type probeFlush struct{ probe *ctxProbe }

func (f probeFlush) Flush(ctx context.Context) error {
	f.probe.mark("pending.flush", ctx)
	return ctx.Err()
}

// probeComponent stands for the scheduler: its Stop releases the lease on the
// context it gets; with block set it holds until that context ends.
type probeComponent struct {
	*fakeComponent
	probe *ctxProbe
	block bool
}

func (c *probeComponent) Stop(ctx context.Context) error {
	c.probe.mark(c.name+".stop", ctx)
	if c.block {
		<-ctx.Done()
	}
	return ctx.Err()
}

type probeRegistry struct {
	*fakeRegistry
	probe *ctxProbe
}

func (r *probeRegistry) DeleteInstance(ctx context.Context) error {
	r.probe.mark("registry.delete", ctx)
	return ctx.Err()
}

// TestF1128HostPostDrainStepsRunAfterAFullDrain checks HST-6 for a handler
// that holds the whole host.drain (F-1128, P-156, owner answer E-73 to
// blocker F-1127, D-228): the pending flush, the component stops (lease release) and
// the registry deletion still run on a live context after the drain ended,
// and together they are bounded by the post-drain grace (5 s, scaled down
// here).
func TestF1128HostPostDrainStepsRunAfterAFullDrain(t *testing.T) {
	start := func(t *testing.T, block bool) (*ctxProbe, *fakeFetcher, *Service) {
		t.Helper()
		fixture := newServiceFixture(t, nil)
		fixture.opts.Host.Drain = 200 * time.Millisecond
		probe := &ctxProbe{}
		fetcher := &fakeFetcher{log: fixture.log}
		fixture.opts.Fetchers = []Fetcher{fetcher}
		fixture.opts.Pending = []PendingFlusher{probeFlush{probe: probe}}
		fixture.opts.Scheduler = &probeComponent{fakeComponent: fixture.scheduler, probe: probe, block: block}
		fixture.opts.Registry = &probeRegistry{fakeRegistry: fixture.registry, probe: probe}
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
		return probe, fetcher, service
	}

	t.Run("steps_get_a_live_context_after_the_drain_ended", func(t *testing.T) {
		probe, fetcher, service := start(t, false)
		// The handler ignores the end of the drain: it is still in flight.
		fetcher.inFlight.Store(1)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_ = service.Stop(ctx)
		if ctx.Err() == nil {
			t.Fatal("Stop returned before host.drain ended although a handler was in flight")
		}
		for _, step := range []string{"pending.flush", "scheduler.stop", "registry.delete"} {
			live, ran := probe.get(step)
			if !ran {
				t.Fatalf("%s did not run", step)
			}
			if !live {
				t.Fatalf("%s ran on an expired context after a full drain", step)
			}
		}
	})

	t.Run("steps_are_bounded_by_the_post_drain_grace", func(t *testing.T) {
		previous := postDrainGrace
		postDrainGrace = 300 * time.Millisecond
		t.Cleanup(func() { postDrainGrace = previous })
		probe, fetcher, service := start(t, true)
		fetcher.inFlight.Store(1)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		began := time.Now()
		_ = service.Stop(ctx)
		elapsed := time.Since(began)
		if elapsed < 500*time.Millisecond || elapsed > 3*time.Second {
			t.Fatalf("Stop took %s, want the 200 ms drain plus the 300 ms post-drain grace", elapsed)
		}
		if live, ran := probe.get("scheduler.stop"); !ran || !live {
			t.Fatalf("scheduler stop ran=%v live=%v, want true, true", ran, live)
		}
		if _, ran := probe.get("registry.delete"); !ran {
			t.Fatal("the registry deletion did not run after a component used the whole grace")
		}
	})
}
