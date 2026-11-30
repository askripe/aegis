package effectrt

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// blockingGetStore holds the first Get until release is closed or the
// handler's context ends, so a test can stop the consumer while a handler is
// in flight.
type blockingGetStore struct {
	*memStore
	entered chan struct{}
	release chan struct{}
	first   chan struct{}
}

func newBlockingGetStore(inner *memStore) *blockingGetStore {
	first := make(chan struct{}, 1)
	first <- struct{}{}
	return &blockingGetStore{memStore: inner, entered: make(chan struct{}), release: make(chan struct{}), first: first}
}

func (s *blockingGetStore) Get(ctx context.Context, key string) (store.Entry, error) {
	select {
	case <-s.first:
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
			return store.Entry{}, context.Cause(ctx)
		}
	default:
	}
	return s.memStore.Get(ctx, key)
}

// TestHST6ProcessHandlerFinishesWithinDrain checks HST-6 as amended by P-117
// (owner answer E-59, F-749 (c)) on real JetStream: the stop ends the fetching
// but the handler of a fetched delivery runs on the work context, so it
// finishes, commits and acknowledges; a handler still running when the work
// context ends (host.drain over) leaves its delivery for redelivery after
// AckWait and is not logged as a handler failure.
func TestHST6ProcessHandlerFinishesWithinDrain(t *testing.T) {
	type rigRun struct {
		r        *rig
		proc     *blockingGetStore
		consumer jetstream.Consumer
		fetch    context.CancelFunc
		work     context.CancelFunc
		done     chan error
	}
	start := func(t *testing.T) rigRun {
		t.Helper()
		server := testnats.Start(t)
		nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(nc.Close)
		js, err := jetstream.New(nc)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "AEGIS", Subjects: []string{"aegis.>"}}); err != nil {
			t.Fatal(err)
		}
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		proc := newBlockingGetStore(r.proc)
		engine, err := New(r.def, Dependencies{Proc: proc, Data: r.data, Catalog: r.catalog, Publisher: r.publisher,
			Scheduler: r.scheduler, Modules: r.modules, Clock: r.clock.Now,
			Logger: slog.New(slog.NewJSONHandler(r.logger, nil)), Group: GroupOptions{StepWait: time.Minute, HaltAfter: 3}, Halts: r.halts})
		if err != nil {
			t.Fatal(err)
		}
		cfg := ProcessConsumerConfig(r.def, 32)
		consumer, err := js.CreateConsumer(ctx, "AEGIS", cfg)
		if err != nil {
			t.Fatal(err)
		}
		workCtx, cancelWork := context.WithCancel(context.Background())
		fetchCtx, cancelFetch := context.WithCancel(bus.ContextWithWork(context.Background(), workCtx))
		done := make(chan error, 1)
		go func() {
			done <- RunNamedProcessConsumer(fetchCtx, consumer, engine, 1, ProcessConsumerOptions{Name: cfg.Durable, MaxInFlight: cfg.MaxAckPending})
		}()
		if _, err := js.PublishMsg(ctx, &nats.Msg{Subject: "aegis.ticket", Data: []byte(`{"ticket":"SRE-12"}`),
			Header: nats.Header{"Nats-Msg-Id": []string{"drain:start"}}}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-proc.entered:
		case <-time.After(10 * time.Second):
			t.Fatal("the delivery was not handled")
		}
		t.Cleanup(func() { cancelFetch(); cancelWork() })
		return rigRun{r: r, proc: proc, consumer: consumer, fetch: cancelFetch, work: cancelWork, done: done}
	}

	t.Run("stop_of_fetching_lets_the_handler_commit", func(t *testing.T) {
		run := start(t)
		run.fetch()
		select {
		case err := <-run.done:
			t.Fatalf("the consumer returned while its handler was in flight: %v", err)
		case <-time.After(200 * time.Millisecond):
		}
		close(run.proc.release)
		select {
		case err := <-run.done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("consumer ended with %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the consumer did not end after its handler finished")
		}
		location, _ := run.r.engine.locationFor("SRE-12", ProcessID("enrich", "SRE-12"))
		if _, err := run.r.proc.Get(context.Background(), location.key); err != nil {
			t.Fatalf("the drained handler did not commit: %v", err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			info, err := run.consumer.Info(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if info.NumAckPending == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("the drained delivery was not acknowledged: ack pending %d", info.NumAckPending)
			}
			time.Sleep(10 * time.Millisecond)
		}
		if lines := logcheck.Find(run.r.logger.String(), "handler failed, message will be redelivered"); len(lines) != 0 {
			t.Fatalf("a drained handler logged a failure: %s", run.r.logger.String())
		}
	})

	t.Run("end_of_drain_leaves_the_delivery_without_a_failure_record", func(t *testing.T) {
		run := start(t)
		run.fetch()
		run.work()
		select {
		case err := <-run.done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("consumer ended with %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the consumer did not end after the work context ended")
		}
		info, err := run.consumer.Info(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if info.NumAckPending != 1 {
			t.Fatalf("ack pending = %d, want the cancelled delivery left for redelivery", info.NumAckPending)
		}
		if lines := logcheck.Find(run.r.logger.String(), "handler failed, message will be redelivered"); len(lines) != 0 {
			t.Fatalf("a handler cancelled by the end of the drain was logged as failed: %s", run.r.logger.String())
		}
	})

	t.Run("cancelled_last_delivery_is_not_dead_lettered", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		engine, err := New(r.def, Dependencies{Proc: failingGetStore{memStore: newMemStore(), err: context.Canceled},
			Data: r.data, Catalog: r.catalog, Publisher: r.publisher, Scheduler: r.scheduler, Modules: r.modules, Clock: r.clock.Now,
			Logger: slog.New(slog.NewJSONHandler(r.logger, nil)), Group: GroupOptions{StepWait: time.Minute, HaltAfter: 3}, Halts: r.halts})
		if err != nil {
			t.Fatal(err)
		}
		msg := &fakeJSMsg{subject: "aegis.ticket", data: []byte(`{"ticket":"SRE-12"}`), headers: nats.Header{},
			metadata: &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: 7}, NumDelivered: 20}}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		settleProcessMessage(ctx, engine, "proc-enrich", msg, nil)
		if msg.acks != 0 || msg.naks != 0 || msg.terms != 0 {
			t.Fatalf("a delivery cancelled by the drain was settled: ack=%d nak=%d term=%d", msg.acks, msg.naks, msg.terms)
		}
		if len(r.publisher.bySubject("aegis.dlq.proc.enrich")) != 0 {
			t.Fatal("a delivery cancelled by the drain was dead-lettered")
		}
		if output := r.logger.String(); output != "" {
			t.Fatalf("a delivery cancelled by the drain was logged: %s", output)
		}
	})
}
