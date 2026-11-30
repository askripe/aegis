package natsx

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

func TestIF7MessageIDDeduplication(t *testing.T) {
	c, s, _ := openV2Test(t, RoleHost, nil)
	ctx := context.Background()

	t.Run("duplicate_returns_original_sequence_and_flag", func(t *testing.T) {
		first := publishV2(t, c, bus.Publication{Subject: "aegis.in.alertmanager.notification", MsgID: "in:am:abc", Data: []byte("first")})
		if first.Duplicate || first.Sequence == 0 {
			t.Fatalf("first PubAck = %+v", first)
		}
		second := publishV2(t, c, bus.Publication{Subject: "aegis.in.alertmanager.notification", MsgID: "in:am:abc", Data: []byte("retry")})
		if !second.Duplicate || second.Sequence != first.Sequence {
			t.Fatalf("duplicate PubAck = %+v, want sequence %d duplicate true", second, first.Sequence)
		}
		if info := streamInfo(t, c.js, "AEGIS"); info.State.Msgs != 1 {
			t.Fatalf("stream holds %d messages after duplicate, want 1", info.State.Msgs)
		}
		stream, err := c.js.Stream(ctx, "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		stored, err := stream.GetMsg(ctx, first.Sequence)
		if err != nil || string(stored.Data) != "first" {
			t.Fatalf("duplicate replaced first data: %q, %v", stored.Data, err)
		}
	})

	t.Run("host_default_window_and_recheck_id", func(t *testing.T) {
		if got := streamInfo(t, c.js, "AEGIS").Config.Duplicates; got != DefaultDuplicateWindow {
			t.Fatalf("duplicate window = %s, want 10m", got)
		}
		ingressCfg := testConfig(s, &logBuf{})
		ingressCfg.Role, ingressCfg.Replicas, ingressCfg.CheckOnly = RoleIngress, 1, true
		ingress, err := Open(ctx, ingressCfg)
		if err != nil {
			t.Fatalf("ingress did not start against host-created stream and stage consumer: %v", err)
		}
		ingress.Close()
		// EFC-19 / IF-7: the reconcile repair publishes a recheck with the
		// message id recheck:<cmd_id> (procedures/processes/reconcile.yaml);
		// the literal id is asserted on that publication by
		// internal/modules/reconcile.TestEFC19ReconcileRecheckReachesTheEffector.
		// A second publication with the same id is a stream duplicate.
		first := publishV2(t, c, bus.Publication{Subject: "aegis.effect.recheck.youtrack", MsgID: "recheck:cmd-42", Data: []byte("{}")})
		second := publishV2(t, c, bus.Publication{Subject: "aegis.effect.recheck.youtrack", MsgID: "recheck:cmd-42", Data: []byte("retry")})
		if !second.Duplicate || second.Sequence != first.Sequence {
			t.Fatalf("recheck dedup = first %+v second %+v", first, second)
		}
	})

	t.Run("configuration_bounds", func(t *testing.T) {
		for _, window := range []time.Duration{2 * time.Minute, DefaultDuplicateWindow, 60 * time.Minute} {
			cfg := Config{Role: RoleHost, DuplicateWindow: window}
			if err := validateV2Config(&cfg); err != nil {
				t.Errorf("window %s rejected: %v", window, err)
			}
		}
		for _, window := range []time.Duration{time.Minute, 61 * time.Minute} {
			cfg := Config{Role: RoleHost, DuplicateWindow: window}
			if err := validateV2Config(&cfg); err == nil {
				t.Errorf("window %s accepted", window)
			}
		}
	})

	t.Run("same_id_after_window_is_independent", func(t *testing.T) {
		legacy, _, _ := openTest(t)
		stream, err := legacy.js.Stream(ctx, "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		info, err := stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		cfg := info.Config
		cfg.Duplicates = 100 * time.Millisecond
		if _, err := legacy.js.UpdateStream(ctx, cfg); err != nil {
			t.Fatal(err)
		}
		v2 := &natsBus{conn: legacy, stream: "AEGIS", v2: true}
		first, err := v2.PublishMessage(ctx, bus.Publication{Subject: "aegis.alert", MsgID: "window:edge", Data: []byte("one")})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(250 * time.Millisecond)
		second, err := v2.PublishMessage(ctx, bus.Publication{Subject: "aegis.alert", MsgID: "window:edge", Data: []byte("two")})
		if err != nil {
			t.Fatal(err)
		}
		if second.Duplicate || second.Sequence <= first.Sequence {
			t.Fatalf("post-window PubAcks = first %+v second %+v", first, second)
		}
	})
}

func TestIF8DurableSharedConsumerSettings(t *testing.T) {
	t.Run("two_hosts_create_one_procedure_consumer", func(t *testing.T) {
		s := testnats.Start(t)
		lb1, lb2 := &logBuf{}, &logBuf{}
		cfg1 := testConfig(s, lb1)
		cfg1.Role, cfg1.Replicas = RoleHost, 1
		c1, err := Open(context.Background(), cfg1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c1.Close)
		cfg2 := testConfig(s, lb2)
		cfg2.Role, cfg2.Replicas, cfg2.CheckOnly = RoleHost, 1, true
		c2, err := Open(context.Background(), cfg2)
		if err != nil {
			t.Fatalf("check-only second host: %v", err)
		}
		t.Cleanup(c2.Close)
		spec := bus.ConsumerSpec{Name: "proc-closure", Subject: "aegis.youtrack"}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for _, conn := range []*Conn{c1, c2} {
			wg.Add(1)
			go func(conn *Conn) {
				defer wg.Done()
				errs <- conn.BusV2().Consume(ctx, spec, func(context.Context, bus.Message) error { return nil })
			}(conn)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent Consume: %v", err)
			}
		}
		info := consumerInfo(t, c1.js, "proc-closure")
		cfg := info.Config
		if cfg.Durable != "proc-closure" || cfg.FilterSubject != "aegis.youtrack" || cfg.AckPolicy != jetstream.AckExplicitPolicy || cfg.MaxAckPending != 1 || cfg.AckWait != 30*time.Second || cfg.MaxDeliver != 20 || cfg.DeliverPolicy != jetstream.DeliverNewPolicy {
			t.Fatalf("procedure consumer = %+v", cfg)
		}
		if info.Stream != "AEGIS" {
			t.Fatalf("consumer stream = %q, want AEGIS", info.Stream)
		}
		stage := consumerInfo(t, c1.js, DefaultStageConsumer).Config
		if stage.Durable != DefaultStageConsumer || stage.FilterSubject != "aegis.in.alertmanager.notification" || stage.AckPolicy != jetstream.AckExplicitPolicy || stage.MaxAckPending != 32 {
			t.Fatalf("stage-ingest consumer = %+v", stage)
		}
		first := publishV2(t, c1, bus.Publication{Subject: "aegis.youtrack", MsgID: "shared:1", Data: []byte("one")})
		eventuallyWithin(t, "shared consumer acknowledgement", func() bool { return consumerInfo(t, c1.js, "proc-closure").AckFloor.Stream == first.Sequence })
	})

	t.Run("takeover_consumer_starts_at_ack_floor_plus_one", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		for i := 1; i <= 3; i++ {
			publishV2(t, c, bus.Publication{Subject: "aegis.takeover", MsgID: fmt.Sprintf("takeover:%d", i), Data: []byte(fmt.Sprint(i))})
		}
		delivered := make(chan uint64, 2)
		spec := bus.ConsumerSpec{Name: "proc-takeover", Subject: "aegis.takeover", StartSequence: 2}
		consume(t, c, spec, func(_ context.Context, m bus.Message) error {
			delivered <- m.Seq()
			return nil
		})
		info := consumerInfo(t, c.js, spec.Name)
		if info.Config.DeliverPolicy != jetstream.DeliverByStartSequencePolicy || info.Config.OptStartSeq != 2 {
			t.Fatalf("takeover delivery config = %+v", info.Config)
		}
		for _, want := range []uint64{2, 3} {
			select {
			case got := <-delivered:
				if got != want {
					t.Fatalf("takeover delivered sequence %d, want %d", got, want)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("takeover did not deliver sequence %d", want)
			}
		}
		eventuallyWithin(t, "takeover acknowledgement", func() bool { return consumerInfo(t, c.js, spec.Name).AckFloor.Stream == 3 })
	})

	t.Run("heartbeats_stay_off_stream", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		registry := mustV2Store(t, c, store.KindRegistry)
		before := streamInfo(t, c.js, "AEGIS").State
		for instance := range 5 {
			for heartbeat := range 10 {
				key := fmt.Sprintf("eff.youtrack.instance-%d", instance)
				if _, err := registry.Put(context.Background(), key, []byte(fmt.Sprintf(`{"heartbeat":%d}`, heartbeat))); err != nil {
					t.Fatal(err)
				}
			}
		}
		after := streamInfo(t, c.js, "AEGIS")
		if after.State.Msgs != before.Msgs || after.State.LastSeq != before.LastSeq {
			t.Fatalf("heartbeats published bus messages: before %+v after %+v", before, after.State)
		}
		if after.State.Consumers != 1 || consumerInfo(t, c.js, DefaultStageConsumer).Config.Durable != DefaultStageConsumer {
			t.Fatalf("registry liveness changed consumer topology: %+v", after.State)
		}
		watch, err := store.StartWatch(context.Background(), registry, "eff.youtrack.")
		if err != nil {
			t.Fatal(err)
		}
		defer watch.Stop()
		seen := 0
		for {
			select {
			case entry := <-watch.Updates():
				if entry == nil {
					if seen != 5 {
						t.Fatalf("registry watch saw %d instances, want 5", seen)
					}
					return
				}
				seen++
			case <-time.After(5 * time.Second):
				t.Fatal("registry watch did not reach initial sync")
			}
		}
	})
}

func TestIF9SerialOrderedHandlingAcrossHosts(t *testing.T) {
	t.Run("ordered_procedure_on_two_hosts", func(t *testing.T) {
		s := testnats.Start(t)
		lb := &logBuf{}
		cfg := testConfig(s, lb)
		cfg.Role, cfg.Replicas = RoleHost, 1
		c1, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c1.Close)
		c2, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c2.Close)
		spec := bus.ConsumerSpec{Name: "proc-linking", Subject: "aegis.alert"}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		var calls, running, maxRunning atomic.Int32
		release := make(chan struct{})
		var mu sync.Mutex
		var sequences []uint64
		handler := func(_ context.Context, m bus.Message) error {
			call := calls.Add(1)
			current := running.Add(1)
			defer running.Add(-1)
			for {
				maximum := maxRunning.Load()
				if current <= maximum || maxRunning.CompareAndSwap(maximum, current) {
					break
				}
			}
			mu.Lock()
			sequences = append(sequences, m.Seq())
			mu.Unlock()
			if call == 1 {
				<-release
			}
			return nil
		}
		if err := c1.BusV2().Consume(ctx, spec, handler); err != nil {
			t.Fatal(err)
		}
		if err := c2.BusV2().Consume(ctx, spec, handler); err != nil {
			t.Fatal(err)
		}
		first := publishV2(t, c1, bus.Publication{Subject: "aegis.alert", MsgID: "ordered:1", Data: []byte("first")})
		second := publishV2(t, c2, bus.Publication{Subject: "aegis.alert", MsgID: "ordered:2", Data: []byte("second")})
		eventuallyWithin(t, "first ordered delivery", func() bool { return calls.Load() == 1 })
		time.Sleep(300 * time.Millisecond)
		if calls.Load() != 1 {
			close(release)
			t.Fatalf("second message delivered before first acknowledgement: calls %d", calls.Load())
		}
		close(release)
		eventuallyWithin(t, "second ordered delivery", func() bool { return calls.Load() == 2 })
		mu.Lock()
		got := append([]uint64(nil), sequences...)
		mu.Unlock()
		if len(got) != 2 || got[0] != first.Sequence || got[1] != second.Sequence || maxRunning.Load() != 1 {
			t.Fatalf("ordered deliveries = %v, max running %d; want %d,%d serial", got, maxRunning.Load(), first.Sequence, second.Sequence)
		}
	})

	t.Run("effector_concurrency_four", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleEffector, nil)
		spec := bus.ConsumerSpec{Name: "eff-grafana-render_panel", Subject: "aegis.cmd.grafana.render_panel", Concurrency: 4, AckWait: 30 * time.Second}
		var running, maxRunning, finished atomic.Int32
		started := make(chan struct{}, 6)
		release := make(chan struct{})
		done := make(chan struct{}, 6)
		handler := func(context.Context, bus.Message) error {
			current := running.Add(1)
			defer running.Add(-1)
			for {
				maximum := maxRunning.Load()
				if current <= maximum || maxRunning.CompareAndSwap(maximum, current) {
					break
				}
			}
			started <- struct{}{}
			<-release
			finished.Add(1)
			done <- struct{}{}
			return nil
		}
		consume(t, c, spec, handler)
		for i := range 6 {
			publishV2(t, c, bus.Publication{Subject: spec.Subject, MsgID: fmt.Sprintf("effector:%d", i), Data: []byte(fmt.Sprint(i))})
		}
		for range 4 {
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				close(release)
				t.Fatal("fewer than four effector calls started")
			}
		}
		select {
		case <-started:
			close(release)
			t.Fatal("fifth call started while four were blocked")
		case <-time.After(200 * time.Millisecond):
		}
		close(release)
		for range 6 {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("only %d effector calls completed", finished.Load())
			}
		}
		if finished.Load() != 6 || maxRunning.Load() > 4 || maxRunning.Load() < 1 {
			t.Fatalf("finished %d max running %d, want six with at most four", finished.Load(), maxRunning.Load())
		}
		if got := consumerInfo(t, c.js, spec.Name).Config.MaxAckPending; got != 4 {
			t.Fatalf("effector MaxAckPending = %d, want 4", got)
		}
	})
}

// TestV2ServerMaxPayloadLiveFromServer pins E-26 / F-136: ServerMaxPayload
// reports the connected server's live max_payload (ING-7 "Server raised in
// the rollout"), which the ingress role passes into its body limit instead
// of the 1 MiB fallback.
func TestV2ServerMaxPayloadLiveFromServer(t *testing.T) {
	ctx := context.Background()
	s := testnats.Start(t)
	logBuf := &logBuf{}
	c, err := Open(ctx, testConfig(s, logBuf))
	if err != nil {
		t.Fatalf("open host role: %v", err)
	}
	defer c.Close()
	live := c.nc.MaxPayload()
	if live <= 0 {
		t.Fatalf("test server max_payload = %d", live)
	}
	if got := c.ServerMaxPayload(); got != int64(live) {
		t.Fatalf("ServerMaxPayload = %d, want the live value %d", got, live)
	}
	// The ingress role build passes this value into ingress.Options.MaxPayload
	// (cmd/aegis/v2_roles.go buildV2Ingress); the wiring is exercised by the
	// role integration tests through the effective body limit.
}
