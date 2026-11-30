package main

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/testnats"
)

// blockingCoreHandler starts every delivery, counts it and settles it only
// after release is closed.
type blockingCoreHandler struct {
	started atomic.Int64
	settled atomic.Int64
	release chan struct{}
}

func (h *blockingCoreHandler) Handle(ctx context.Context, delivery effector.Delivery) error {
	h.started.Add(1)
	select {
	case <-h.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	err := delivery.Ack(ctx)
	h.settled.Add(1)
	return err
}

// inFlightGauge reads aegis_in_flight{kind="host",unit} from the registry.
func inFlightGauge(t *testing.T, registry *metrics.Registry, unit string) (float64, bool) {
	t.Helper()
	families, err := registry.Gatherer().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != metrics.InFlight {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if labels["kind"] == "host" && labels["unit"] == unit {
				return metric.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

// TestPRIM13_CoreTargetStartsEveryFetchedDelivery runs the host's core-target
// consumer loop (coreTargetService.startConsumer, the production path of the
// store and objects targets) for store.get with its manifest concurrency 4
// over a real JetStream consumer. PRIM-13: an instance SHALL fetch only as
// many deliveries as it has free local execution slots and SHALL keep no
// backlog of fetched, unstarted deliveries; with every slot busy it SHALL NOT
// fetch further pending commands. The test asserts that every delivery the
// consumer handed out (ack pending) has started, that the fifth command stays
// pending while four run, and that aegis_in_flight equals the started count.
func TestPRIM13_CoreTargetStartsEveryFetchedDelivery(t *testing.T) {
	server := testnats.Start(t)
	conn, err := natsx.Open(context.Background(), natsx.Config{URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records", Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var spec effector.ConsumerSpec
	for _, registered := range registry.CoreManifests("host-1", buildVersion, time.Now()) {
		manifest := effectorCoreManifest(registered)
		if manifest.Target == "store" {
			spec = coreOperationSpec("store", "get", manifest.Ops["get"])
		}
	}
	if spec.Concurrency != 4 {
		t.Fatalf("store.get concurrency = %d, want the manifest's 4", spec.Concurrency)
	}
	if err := ensureEffectorConsumer(ctx, conn.JetStream(), "AEGIS", spec, false); err != nil {
		t.Fatal(err)
	}
	registryMetrics, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "host", Version: buildVersion}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := registryMetrics.AllowOperation("store", "get"); err != nil {
		t.Fatal(err)
	}
	_ = registryMetrics.Allow("consumer", spec.Name)
	service := &coreTargetService{
		conn: conn, stream: "AEGIS", logger: slog.New(slog.DiscardHandler),
		workers: make(map[string]context.CancelFunc), metrics: registryMetrics.Role("host"),
	}
	handler := &blockingCoreHandler{release: make(chan struct{})}
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(handler.release) }) }
	defer func() {
		releaseAll()
		cancel()
		service.Stop()
	}()
	if err := service.startConsumer(ctx, spec, handler); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := conn.JetStream().Publish(ctx, spec.FilterSubject, []byte(`{"n":`+strconv.Itoa(i)+`}`)); err != nil {
			t.Fatal(err)
		}
	}
	consumer, err := conn.JetStream().Consumer(ctx, "AEGIS", spec.Name)
	if err != nil {
		t.Fatal(err)
	}
	counts := func() (ackPending, pending int) {
		t.Helper()
		info, err := consumer.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return info.NumAckPending, int(info.NumPending)
	}

	deadline := time.Now().Add(5 * time.Second)
	for handler.started.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	// Give a sequential loop or an extra fetch time to show itself.
	time.Sleep(300 * time.Millisecond)
	ackPending, pending := counts()
	if started := handler.started.Load(); started != int64(ackPending) || started != 4 {
		t.Fatalf("started %d deliveries, consumer ack pending %d: want 4 and 4 (no fetched, unstarted delivery)", started, ackPending)
	}
	if pending != 1 {
		t.Fatalf("with every slot busy pending = %d, want 1 (the fifth command is not fetched)", pending)
	}
	if got, ok := inFlightGauge(t, registryMetrics, "store.get"); !ok || got != 4 {
		t.Fatalf("aegis_in_flight{unit=store.get} = %v (present %v), want 4", got, ok)
	}

	releaseAll()
	deadline = time.Now().Add(10 * time.Second)
	for handler.settled.Load() < 5 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if settled := handler.settled.Load(); settled != 5 {
		t.Fatalf("settled %d deliveries, want 5", settled)
	}
	if ackPending, pending := waitConsumerCounts(t, ctx, consumer, 0, 0); ackPending != 0 || pending != 0 {
		t.Fatalf("after settlement ack pending %d, pending %d; want 0, 0", ackPending, pending)
	}
	if got, ok := inFlightGauge(t, registryMetrics, "store.get"); !ok || got != 0 {
		t.Fatalf("aegis_in_flight{unit=store.get} after settlement = %v (present %v), want 0", got, ok)
	}
}
