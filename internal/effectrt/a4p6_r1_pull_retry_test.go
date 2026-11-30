package effectrt

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// failingBatch is an empty batch that ends with a fixed error.
type failingBatch struct {
	messages chan jetstream.Msg
	err      error
}

func (b failingBatch) Messages() <-chan jetstream.Msg { return b.messages }
func (b failingBatch) Error() error                   { return b.err }

// noResponderConsumer answers every Fetch with a batch that ends in
// "no responders" while Info still finds the real consumer, as a pull does
// while JetStream is briefly unavailable.
type noResponderConsumer struct {
	jetstream.Consumer
	fetches atomic.Int64
}

func (c *noResponderConsumer) Fetch(int, ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	c.fetches.Add(1)
	messages := make(chan jetstream.Msg)
	close(messages)
	return failingBatch{messages: messages, err: nats.ErrNoResponders}, nil
}

// TestF1142ProcessConsumerPausesAfterTransientPullFailure checks P-151
// (owner answer E-72 (a) to blocker F-1141, D-231): after a transient pull
// failure the process consumer waits 100 ms before the next fetch, so it does
// not spin while JetStream does not answer.
func TestF1142ProcessConsumerPausesAfterTransientPullFailure(t *testing.T) {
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
	engine, err := New(r.def, Dependencies{Proc: r.proc, Data: r.data, Catalog: r.catalog, Publisher: r.publisher,
		Scheduler: r.scheduler, Modules: r.modules, Clock: r.clock.Now,
		Logger: slog.New(slog.DiscardHandler), Group: GroupOptions{StepWait: time.Minute, HaltAfter: 3}, Halts: r.halts})
	if err != nil {
		t.Fatal(err)
	}
	cfg := ProcessConsumerConfig(r.def, 32)
	real, err := js.CreateConsumer(ctx, "AEGIS", cfg)
	if err != nil {
		t.Fatal(err)
	}
	consumer := &noResponderConsumer{Consumer: real}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunNamedProcessConsumer(runCtx, consumer, engine, 1, ProcessConsumerOptions{Name: cfg.Durable})
	}()
	time.Sleep(time.Second)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the process consumer did not end after its context was cancelled")
	}
	if got := consumer.fetches.Load(); got < 2 || got > 15 {
		t.Fatalf("%d fetches in 1 s of transient pull failures, want 2..15 (one per 100 ms pause)", got)
	}
}
