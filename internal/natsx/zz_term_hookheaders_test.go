package natsx

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
)

// TestLoopSettlesErrTerminateTerminally pins the loop half of MOD-4/MOD-11
// (F-226/F-227): a handler that settled its delivery itself (the ingest stage
// after publishing its dead letter) returns bus.ErrTerminate, and the consumer
// loop acknowledges the message terminally — no redelivery follows and the
// consumer holds no pending delivery.
func TestLoopSettlesErrTerminateTerminally(t *testing.T) {
	c, s, _ := openTest(t)
	js := inspect(t, s)
	var deliveries atomic.Int32
	consume(t, c, bus.ConsumerSpec{Name: "bc-term", Subject: "aegis.bc.term", AckWait: shortAck}, func(_ context.Context, _ bus.Message) error {
		if deliveries.Add(1) == 1 {
			return bus.ErrTerminate
		}
		return nil
	})
	seq := publish(t, c, "aegis.bc.term", "bc-term:1", "one")
	eventually(t, 5*time.Second, "delivery", func() bool { return deliveries.Load() == 1 })
	eventually(t, 5*time.Second, "terminally settled", func() bool {
		info := consumerInfo(t, js, "bc-term")
		return info.NumAckPending == 0 && info.NumPending == 0 && info.AckFloor.Stream == seq
	})
	time.Sleep(2 * shortAck)
	if n := deliveries.Load(); n != 1 {
		t.Fatalf("%d deliveries after a terminal settlement, want 1", n)
	}
}

// TestMessageExposesHookHeaders pins the transport half of the deferred-hook
// header carry-over (F-251): a delivery of a hook-path publication exposes its
// Aegis-Hook-At and Aegis-Hook-Source headers through the optional interfaces
// the runner's outbox emit reads, so deferred publications copy them from real
// natsx deliveries.
func TestMessageExposesHookHeaders(t *testing.T) {
	c, _, _ := openTest(t)
	received := make(chan bus.Message, 1)
	consume(t, c, bus.ConsumerSpec{Name: "bc-hooks", Subject: "aegis.bc.hooks"}, func(_ context.Context, m bus.Message) error {
		select {
		case received <- m:
		default:
		}
		return nil
	})
	publishV2(t, c, bus.Publication{
		Subject: "aegis.bc.hooks", MsgID: "bc-hooks:1", Data: []byte(`{}`),
		Headers: map[string]string{HookAtHeader: "1800000000000", HookSourceHeader: "alertmanager"},
	})
	select {
	case m := <-received:
		hooked, ok := m.(interface{ HookAt() string })
		if !ok {
			t.Fatalf("delivery %T does not expose HookAt", m)
		}
		if hooked.HookAt() != "1800000000000" {
			t.Fatalf("HookAt = %q, want the published header", hooked.HookAt())
		}
		sourced, ok := m.(interface{ HookSource() string })
		if !ok {
			t.Fatalf("delivery %T does not expose HookSource", m)
		}
		if sourced.HookSource() != "alertmanager" {
			t.Fatalf("HookSource = %q, want the published header", sourced.HookSource())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no delivery arrived")
	}
}
