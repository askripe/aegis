package metrics

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestOBS12SaturationMetrics(t *testing.T) {
	t.Run("backlog visible per consumer", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		registry.Set(ConsumerPending, 5000, "host", "proc-link")
		registry.Set(ConsumerAckPending, 17, "host", "proc-link")
		families := gatherFamilies(t, registry)
		if got := counterValue(families[ConsumerPending], map[string]string{"kind": "host", "consumer": "proc-link"}); got != 5000 {
			t.Fatalf("consumer pending = %g, want 5000", got)
		}
		if got := counterValue(families[ConsumerAckPending], map[string]string{"kind": "host", "consumer": "proc-link"}); got != 17 {
			t.Fatalf("ack pending = %g, want 17", got)
		}
	})

	t.Run("stream near full after cache refresh", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		const used = int64(4.5 * 1024 * 1024 * 1024)
		const maximum = int64(6 * 1024 * 1024 * 1024)
		var calls atomic.Int64
		cache, err := NewInfoCache(registry, func(context.Context) (Snapshot, error) {
			calls.Add(1)
			return Snapshot{
				Consumers: []ConsumerInfo{{Kind: "host", Consumer: "proc-link", Pending: 5000, AckPending: 12}},
				Stores:    []StoreInfo{{Store: "stream", Bytes: used, MaxBytes: maximum}},
			}, nil
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if cache.interval != 15*time.Second {
			t.Fatalf("cache interval = %s, want 15s", cache.interval)
		}
		if err := cache.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		handler := adminHandler(t, registry, nil, nil)
		for i := 0; i < 50; i++ {
			response := requestAdmin(t, handler, "GET", "/metrics")
			if response.Code != 200 {
				t.Fatalf("scrape %d = %d", i, response.Code)
			}
		}
		if calls.Load() != 1 {
			t.Fatalf("50 scrapes made %d provider calls, want only initial refresh", calls.Load())
		}
		families := gatherFamilies(t, registry)
		if got := counterValue(families[StoreBytes], map[string]string{"store": "stream"}); int64(got) != used {
			t.Fatalf("store bytes = %g, want %d", got, used)
		}
		if got := counterValue(families[StoreMaxBytes], map[string]string{"store": "stream"}); int64(got) != maximum {
			t.Fatalf("store max bytes = %g, want %d", got, maximum)
		}
	})

	t.Run("failed refresh keeps last good snapshot", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		failing := false
		cache, err := NewInfoCache(registry, func(context.Context) (Snapshot, error) {
			if failing {
				return Snapshot{}, errors.New("NATS unavailable")
			}
			return Snapshot{Consumers: []ConsumerInfo{{Kind: "host", Consumer: "proc-link", Pending: 42}}}, nil
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		failing = true
		if err := cache.Refresh(context.Background()); err == nil {
			t.Fatal("failing refresh succeeded")
		}
		if got := cache.Snapshot().Consumers[0].Pending; got != 42 {
			t.Fatalf("last good snapshot pending = %d", got)
		}
		families := gatherFamilies(t, registry)
		if got := counterValue(families[ConsumerPending], map[string]string{"consumer": "proc-link"}); got != 42 {
			t.Fatalf("last good metric = %g", got)
		}
	})

	t.Run("successful refresh replaces removed cached inputs", func(t *testing.T) {
		registry := newTestRegistry(t, 7)
		snapshot := Snapshot{
			Consumers: []ConsumerInfo{{Kind: "host", Consumer: "proc-link", Pending: 5000, AckPending: 12}},
			Stores:    []StoreInfo{{Store: "stream", Bytes: 100, MaxBytes: 200}},
		}
		cache, err := NewInfoCache(registry, func(context.Context) (Snapshot, error) {
			return snapshot, nil
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		snapshot = Snapshot{
			Consumers: []ConsumerInfo{{Kind: "host", Consumer: "proc-ticket", Pending: 7, AckPending: 2}},
			Stores:    []StoreInfo{{Store: "data", Bytes: 30, MaxBytes: 40}},
		}
		if err := cache.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		families := gatherFamilies(t, registry)
		for _, tc := range []struct {
			name   string
			labels map[string]string
		}{
			{ConsumerPending, map[string]string{"consumer": "proc-link"}},
			{ConsumerAckPending, map[string]string{"consumer": "proc-link"}},
			{StoreBytes, map[string]string{"store": "stream"}},
			{StoreMaxBytes, map[string]string{"store": "stream"}},
		} {
			if got := counterValue(families[tc.name], tc.labels); got != -1 {
				t.Errorf("removed cached input %s %+v remains exported with value %g", tc.name, tc.labels, got)
			}
		}
		if got := registry.SeriesCount(); got != 7 {
			t.Fatalf("cache replacement left %d exported series, want baseline plus four current gauges", got)
		}
		if got := counterValue(families[ConsumerPending], map[string]string{"consumer": "proc-ticket"}); got != 7 {
			t.Errorf("replacement consumer pending = %g, want 7", got)
		}
		if got := counterValue(families[StoreBytes], map[string]string{"store": "data"}); got != 30 {
			t.Errorf("replacement store bytes = %g, want 30", got)
		}
	})

	t.Run("periodic refresh and cancellation", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		var calls atomic.Int64
		cache, err := NewInfoCache(registry, func(context.Context) (Snapshot, error) {
			calls.Add(1)
			return Snapshot{}, nil
		}, 5*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			cache.Run(ctx)
			close(done)
		}()
		deadline := time.Now().Add(time.Second)
		for calls.Load() < 3 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("cache Run did not stop")
		}
		if calls.Load() < 3 {
			t.Fatalf("periodic provider calls = %d, want at least 3", calls.Load())
		}
	})

	t.Run("local limiter and process gauges", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		registry.Set(InFlight, 7, "host", "link")
		registry.Set(InFlightLimit, 32, "host", "link")
		registry.Set(WaitingSlots, 3, "ticket")
		registry.Observe(LimiterWait, 2, "youtrack.write")
		registry.Set(LimiterBucketFillRatio, 0.5, "youtrack.write")
		registry.Set(LimiterBlockUntil, 1_800_000_000, "youtrack.write")
		registry.Set(LimiterClockSkew, -0.25)
		registry.Set(RateDegraded, 1, "youtrack.write")
		registry.Set(OutboxPending, 9, "host")
		registry.Set(ModuleHalted, 1, "ticket")
		families := gatherFamilies(t, registry)
		for name, want := range map[string]float64{
			InFlight: 7, InFlightLimit: 32, WaitingSlots: 3, LimiterBucketFillRatio: 0.5,
			LimiterBlockUntil: 1_800_000_000, LimiterClockSkew: -0.25, RateDegraded: 1,
			OutboxPending: 9, ModuleHalted: 1,
		} {
			if got := counterValue(families[name], nil); got != want {
				t.Errorf("%s = %g, want %g", name, got, want)
			}
		}
		if families[LimiterWait].Metric[0].Histogram.GetSampleSum() != 2 {
			t.Error("limiter wait histogram missing observation")
		}
	})

	t.Run("all closed store names", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		for i, store := range []string{"stream", "data", "records", "aegis_proc", "aegis_effects", "aegis_outbox", "aegis_timers", "aegis_locks", "aegis_rate", "aegis_registry", "aegis_catalog", "aegis_blobs"} {
			registry.Set(StoreBytes, float64(i+1), store)
			registry.Set(StoreMaxBytes, 100, store)
		}
		families := gatherFamilies(t, registry)
		if len(families[StoreBytes].Metric) != 12 || len(families[StoreMaxBytes].Metric) != 12 {
			t.Fatalf("store series = %d/%d, want 12 each", len(families[StoreBytes].Metric), len(families[StoreMaxBytes].Metric))
		}
	})
}
