package metrics

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// ConsumerInfo is one cached consumer-info snapshot.
type ConsumerInfo struct {
	Kind       string
	Consumer   string
	Pending    int64
	AckPending int64
}

// StoreInfo is one cached logical stream/bucket snapshot, not a physical NATS
// server disk measurement.
type StoreInfo struct {
	Store    string
	Bytes    int64
	MaxBytes int64
}

// WaitingSlotsInfo is the number of armed slots of one process type that wait
// under RLM-8, counted by scanning aegis_proc (OBS-12, D-24).
type WaitingSlotsInfo struct {
	Type  string
	Slots int64
}

// Snapshot contains all NATS-derived inputs used by metrics.
type Snapshot struct {
	Consumers    []ConsumerInfo
	Stores       []StoreInfo
	WaitingSlots []WaitingSlotsInfo
}

// InfoFunc performs NATS/KV work only on an explicit or periodic refresh.
type InfoFunc func(context.Context) (Snapshot, error)

// InfoCache refreshes metrics outside the scrape path and retains its last good
// snapshot when a refresh fails.
type InfoCache struct {
	registry *Registry
	provider InfoFunc
	interval time.Duration

	refreshMu sync.Mutex
	mu        sync.RWMutex
	snapshot  Snapshot
	// waiting holds the exported type labels of aegis_waiting_slots, after
	// label cleaning, so a type no longer reported is removed.
	waiting map[string]bool
}

// NewInfoCache constructs a cache. A zero interval uses the required 15 seconds.
func NewInfoCache(registry *Registry, provider InfoFunc, interval time.Duration) (*InfoCache, error) {
	if registry == nil || provider == nil || interval < 0 {
		return nil, fmt.Errorf("metrics: invalid info cache options")
	}
	if interval == 0 {
		interval = DefaultCacheInterval
	}
	return &InfoCache{registry: registry, provider: provider, interval: interval}, nil
}

// Refresh synchronously replaces the cached inputs. Prometheus handlers never
// call it. A successful refresh removes gauges for inputs no longer returned;
// provider or validation failures retain the complete last-good snapshot.
func (c *InfoCache) Refresh(ctx context.Context) error {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	snapshot, err := c.provider(ctx)
	if err != nil {
		return err
	}
	for _, info := range snapshot.Consumers {
		if info.Pending < 0 || info.AckPending < 0 {
			return fmt.Errorf("metrics: consumer snapshot contains a negative count")
		}
	}
	for _, info := range snapshot.Stores {
		if info.Bytes < 0 || info.MaxBytes < 0 {
			return fmt.Errorf("metrics: store snapshot contains a negative size")
		}
	}
	for _, info := range snapshot.WaitingSlots {
		if info.Slots < 0 {
			return fmt.Errorf("metrics: waiting slot snapshot contains a negative count")
		}
	}

	consumers := make(map[string]bool, len(snapshot.Consumers))
	for _, info := range snapshot.Consumers {
		consumers[info.Kind+"\x00"+info.Consumer] = true
	}
	stores := make(map[string]bool, len(snapshot.Stores))
	for _, info := range snapshot.Stores {
		stores[info.Store] = true
	}
	c.mu.RLock()
	previous := cloneSnapshot(c.snapshot)
	c.mu.RUnlock()
	for _, info := range previous.Consumers {
		if !consumers[info.Kind+"\x00"+info.Consumer] {
			c.registry.deleteGauge(ConsumerPending, info.Kind, info.Consumer)
			c.registry.deleteGauge(ConsumerAckPending, info.Kind, info.Consumer)
		}
	}
	for _, info := range previous.Stores {
		if !stores[info.Store] {
			c.registry.deleteGauge(StoreBytes, info.Store)
			c.registry.deleteGauge(StoreMaxBytes, info.Store)
		}
	}
	for _, info := range snapshot.Consumers {
		c.registry.Set(ConsumerPending, float64(info.Pending), info.Kind, info.Consumer)
		c.registry.Set(ConsumerAckPending, float64(info.AckPending), info.Kind, info.Consumer)
	}
	for _, info := range snapshot.Stores {
		c.registry.Set(StoreBytes, float64(info.Bytes), info.Store)
		c.registry.Set(StoreMaxBytes, float64(info.MaxBytes), info.Store)
	}
	// Types outside the allowed set share the label "other"; their counts are
	// summed so that one does not overwrite another.
	waiting := make(map[string]int64, len(snapshot.WaitingSlots))
	for _, info := range snapshot.WaitingSlots {
		waiting[c.registry.cleanValue(WaitingSlots, 0, info.Type)] += info.Slots
	}
	for label := range c.waiting {
		if _, ok := waiting[label]; !ok {
			c.registry.deleteGauge(WaitingSlots, label)
		}
	}
	for label, slots := range waiting {
		c.registry.Set(WaitingSlots, float64(slots), label)
	}
	c.waiting = make(map[string]bool, len(waiting))
	for label := range waiting {
		c.waiting[label] = true
	}
	c.mu.Lock()
	c.snapshot = cloneSnapshot(snapshot)
	c.mu.Unlock()
	return nil
}

func cloneSnapshot(snapshot Snapshot) Snapshot {
	return Snapshot{
		Consumers:    append([]ConsumerInfo(nil), snapshot.Consumers...),
		Stores:       append([]StoreInfo(nil), snapshot.Stores...),
		WaitingSlots: append([]WaitingSlotsInfo(nil), snapshot.WaitingSlots...),
	}
}

// Run refreshes immediately and then at the cache interval until ctx ends.
// Errors leave the previous snapshot and exported gauge values intact.
func (c *InfoCache) Run(ctx context.Context) {
	_ = c.Refresh(ctx)
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = c.Refresh(ctx)
		}
	}
}
