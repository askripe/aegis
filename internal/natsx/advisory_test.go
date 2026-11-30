package natsx

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

func TestNATSIntegrationAccessors(t *testing.T) {
	c, _, _ := openV2Test(t, RoleHost, nil)
	if c.JetStream() != c.js {
		t.Fatal("JetStream returned a different manager")
	}
	ctx := context.Background()
	publication := publishV2(t, c, bus.Publication{
		Subject: "aegis.cmd.youtrack.comment", MsgID: "cmd:accessor", Data: []byte(`{"v":1}`),
		Trace: bus.TraceContext{Traceparent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"},
	})
	loaded, err := c.BridgeBackend().LoadCommand(ctx, "AEGIS", publication.Sequence)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Subject != "aegis.cmd.youtrack.comment" || string(loaded.Data) != `{"v":1}` || loaded.Trace.TraceID() != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("loaded command = %+v trace=%+v", loaded, loaded.Trace)
	}
	if _, err := ensureConsumerSynced(ctx, c.js, "AEGIS", jetstream.ConsumerConfig{
		Durable: "accessor-test", FilterSubject: "aegis.cmd.youtrack.comment", AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: time.Second, MaxDeliver: 1,
	}, true); err != nil {
		t.Fatal(err)
	}
	wait, err := c.BridgeBackend().AckWait(ctx, "AEGIS", "accessor-test")
	if err != nil || wait != time.Second {
		t.Fatalf("AckWait = %s, %v; want 1s", wait, err)
	}

	subscribeCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.AdvisorySource().Subscribe(subscribeCtx, "test.advisory", func(context.Context, []byte) error {
			cancel()
			return nil
		})
	}()
	time.Sleep(25 * time.Millisecond)
	if err := c.nc.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := c.nc.Publish("test.advisory", []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := c.nc.Flush(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("advisory subscribe: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("advisory was not delivered")
	}
}
