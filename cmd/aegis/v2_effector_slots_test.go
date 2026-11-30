package main

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// TestPRIM13_EffectorSourceFetchesOnlyFreeSlots drives the delivery source of
// the effector roles (jetStreamSource, used by consumeLoop for every operation
// consumer) over a real JetStream consumer. PRIM-13 (scenario "All slots
// busy"): with every local slot busy the effector SHALL NOT fetch further
// pending commands until a slot is free, and it SHALL keep no backlog of
// fetched, unstarted deliveries.
func TestPRIM13_EffectorSourceFetchesOnlyFreeSlots(t *testing.T) {
	server := testnats.Start(t)
	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	manager, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := manager.CreateStream(ctx, jetstream.StreamConfig{Name: "AEGIS", Subjects: []string{"aegis.>"}, Storage: jetstream.MemoryStorage}); err != nil {
		t.Fatal(err)
	}
	consumer, err := manager.CreateConsumer(ctx, "AEGIS", jetstream.ConsumerConfig{
		Durable: "eff-grafana-render_panel", FilterSubject: "aegis.cmd.grafana.render_panel",
		AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Minute, MaxAckPending: 32,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := manager.Publish(ctx, "aegis.cmd.grafana.render_panel", []byte(`{"n":`+strconv.Itoa(i)+`}`)); err != nil {
			t.Fatal(err)
		}
	}
	counts := func() (ackPending, pending int) {
		t.Helper()
		info, err := consumer.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return info.NumAckPending, int(info.NumPending)
	}
	receive := func(source *jetStreamSource) []effector.Delivery {
		t.Helper()
		deliveries, err := source.Receive(ctx, 32)
		if err != nil {
			t.Fatal(err)
		}
		return deliveries
	}

	if ackPending, pending := waitConsumerCounts(t, ctx, consumer, 0, 3); ackPending != 0 || pending != 3 {
		t.Fatalf("before the first fetch: ack pending %d, pending %d; want 0, 3", ackPending, pending)
	}
	// concurrency 2: the idle source fetches exactly its two free slots.
	source := newJetStreamSource(consumer, 2)
	first := receive(source)
	if len(first) != 2 {
		t.Fatalf("idle source fetched %d deliveries, want 2 (its free slots)", len(first))
	}
	if ackPending, pending := counts(); ackPending != 2 || pending != 1 {
		t.Fatalf("after the first fetch ack pending %d, pending %d; want 2, 1", ackPending, pending)
	}
	if got := source.inFlight(); got != 2 {
		t.Fatalf("in-flight = %d, want 2 started deliveries", got)
	}
	// GIVEN both slots busy, WHEN a command is pending, THEN nothing is
	// fetched: Receive waits for a free slot instead of fetching.
	type answer struct {
		deliveries []effector.Delivery
		err        error
	}
	blocked := make(chan answer, 1)
	go func() {
		deliveries, err := source.Receive(ctx, 32)
		blocked <- answer{deliveries, err}
	}()
	select {
	case got := <-blocked:
		t.Fatalf("busy source returned %d deliveries (err %v) while every slot is busy", len(got.deliveries), got.err)
	case <-time.After(500 * time.Millisecond):
	}
	if ackPending, pending := counts(); ackPending != 2 || pending != 1 {
		t.Fatalf("busy source fetched a delivery: ack pending %d, pending %d; want 2, 1", ackPending, pending)
	}
	if got := source.inFlight(); got != 2 {
		t.Fatalf("in-flight while busy = %d, want 2 started deliveries", got)
	}
	// A freed slot lets exactly one further delivery be fetched.
	if err := first[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	var next []effector.Delivery
	select {
	case got := <-blocked:
		if got.err != nil {
			t.Fatal(got.err)
		}
		next = got.deliveries
	case <-time.After(5 * time.Second):
		t.Fatal("Receive did not fetch after a slot freed")
	}
	if len(next) != 1 {
		t.Fatalf("after one slot freed the source fetched %d deliveries, want 1", len(next))
	}
	// Ack is a plain JetStream ack without a server reply, so the server may
	// still count first[0] as ack pending for a moment after the slot is
	// already free; wait until it has processed the ack.
	if ackPending, pending := waitConsumerCounts(t, ctx, consumer, 2, 0); ackPending != 2 || pending != 0 {
		t.Fatalf("after the freed slot ack pending %d, pending %d; want 2, 0", ackPending, pending)
	}
	if got := source.inFlight(); got != 2 {
		t.Fatalf("in-flight after the freed slot = %d, want 2 started deliveries", got)
	}
	for _, delivery := range []effector.Delivery{first[1], next[0]} {
		if err := delivery.Ack(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := source.inFlight(); got != 0 {
		t.Fatalf("in-flight after settlement = %d, want 0", got)
	}
	if got := len(source.tokens); got != 0 {
		t.Fatalf("%d slots stay occupied after settlement, want 0", got)
	}
}

// waitConsumerCounts polls the consumer's server-side counters until they equal
// the wanted values or 5 s pass, and returns the last values read. The server
// updates them asynchronously after a plain ack and after a publish.
func waitConsumerCounts(t *testing.T, ctx context.Context, consumer jetstream.Consumer, wantAckPending, wantPending int) (ackPending, pending int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		info, err := consumer.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ackPending, pending = info.NumAckPending, int(info.NumPending)
		if (ackPending == wantAckPending && pending == wantPending) || time.Now().After(deadline) {
			return ackPending, pending
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestPRIM13_EffectorSourceRechecksFetchGateAfterSlotWait: REG-5 ("An
// effector SHALL fetch only while its heartbeat is current", EFC-5): a source
// whose fetch gate is closed when it gets a free slot fetches nothing and
// returns the slot; once the gate opens it fetches the pending command.
func TestPRIM13_EffectorSourceRechecksFetchGateAfterSlotWait(t *testing.T) {
	server := testnats.Start(t)
	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	manager, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := manager.CreateStream(ctx, jetstream.StreamConfig{Name: "AEGIS", Subjects: []string{"aegis.>"}, Storage: jetstream.MemoryStorage}); err != nil {
		t.Fatal(err)
	}
	consumer, err := manager.CreateConsumer(ctx, "AEGIS", jetstream.ConsumerConfig{
		Durable: "eff-grafana-render_panel", FilterSubject: "aegis.cmd.grafana.render_panel",
		AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Minute, MaxAckPending: 32,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Publish(ctx, "aegis.cmd.grafana.render_panel", []byte(`{"n":0}`)); err != nil {
		t.Fatal(err)
	}
	// The consumer's pending count follows a publish asynchronously; the
	// closed-gate check below needs the command counted as pending first.
	if ackPending, pending := waitConsumerCounts(t, ctx, consumer, 0, 1); ackPending != 0 || pending != 1 {
		t.Fatalf("before the closed-gate fetch: ack pending %d, pending %d; want 0, 1", ackPending, pending)
	}
	var open atomic.Bool
	source := newJetStreamSource(consumer, 1)
	source.canFetch = open.Load
	closed, err := source.Receive(ctx, 32)
	if err != nil {
		t.Fatal(err)
	}
	if len(closed) != 0 {
		t.Fatalf("source fetched %d deliveries with its fetch gate closed", len(closed))
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.NumAckPending != 0 || info.NumPending != 1 {
		t.Fatalf("closed gate: ack pending %d, pending %d; want 0, 1", info.NumAckPending, info.NumPending)
	}
	if got := len(source.tokens); got != 0 {
		t.Fatalf("closed gate kept %d slots reserved, want 0", got)
	}
	open.Store(true)
	opened, err := source.Receive(ctx, 32)
	if err != nil {
		t.Fatal(err)
	}
	if len(opened) != 1 {
		t.Fatalf("open gate fetched %d deliveries, want 1", len(opened))
	}
	if err := opened[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
}

// inFlight is the number of started, unsettled deliveries. It is a test-only
// inspection: the binary exports the count through the aegis_in_flight gauge
// (F-958, as F-408 moved InfoCache.Snapshot).
func (s *jetStreamSource) inFlight() int {
	s.startedMu.Lock()
	defer s.startedMu.Unlock()
	return s.started
}
