package natsx

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
)

func TestIF11RetryFailedDelivery(t *testing.T) {
	t.Run("procedure_waits_for_ackwait_without_nak", func(t *testing.T) {
		c, _, lb := openV2Test(t, RoleHost, nil)
		const ackWait = 300 * time.Millisecond
		var calls atomic.Int32
		times := make(chan time.Time, 2)
		handler := func(_ context.Context, m bus.Message) error {
			times <- time.Now()
			if calls.Add(1) == 1 {
				return errors.New("transient procedure failure")
			}
			return nil
		}
		spec := bus.ConsumerSpec{Name: "proc-retry", Subject: "aegis.retry", AckWait: ackWait}
		consume(t, c, spec, handler)
		publishV2(t, c, bus.Publication{Subject: spec.Subject, MsgID: "retry:procedure", Data: []byte("one")})
		var deliveries []time.Time
		for range 2 {
			select {
			case at := <-times:
				deliveries = append(deliveries, at)
			case <-time.After(5 * time.Second):
				t.Fatal("procedure was not redelivered")
			}
		}
		if gap := deliveries[1].Sub(deliveries[0]); gap < ackWait-75*time.Millisecond {
			t.Fatalf("redelivery gap = %s, want AckWait %s with no explicit NAK", gap, ackWait)
		}
		if lines := lb.find("handler failed, message will be redelivered"); len(lines) != 1 || !strings.Contains(lines[0].String("error"), "transient procedure failure") {
			t.Fatalf("failure log lines = %v", lines)
		}
		eventuallyWithin(t, "procedure acknowledgement after retry", func() bool { return consumerInfo(t, c.js, spec.Name).NumAckPending == 0 })
	})

	t.Run("effector_transient_failure_uses_delayed_nak_and_no_result", func(t *testing.T) {
		c, _, lb := openV2Test(t, RoleEffector, nil)
		const delay = 200 * time.Millisecond
		var calls atomic.Int32
		times := make(chan time.Time, 2)
		spec := bus.ConsumerSpec{Name: "eff-youtrack", Subject: "aegis.cmd.youtrack.create_issue", AckWait: 2 * time.Second, NakDelay: delay}
		consume(t, c, spec, func(_ context.Context, m bus.Message) error {
			times <- time.Now()
			if calls.Add(1) == 1 {
				return errors.New("class transient")
			}
			return nil
		})
		publishV2(t, c, bus.Publication{Subject: spec.Subject, MsgID: "retry:effector", Data: []byte("command")})
		var deliveries []time.Time
		for range 2 {
			select {
			case at := <-times:
				deliveries = append(deliveries, at)
			case <-time.After(5 * time.Second):
				t.Fatal("effector was not redelivered after delayed NAK")
			}
		}
		gap := deliveries[1].Sub(deliveries[0])
		if gap < delay-50*time.Millisecond || gap >= time.Second {
			t.Fatalf("delayed NAK gap = %s, want about %s rather than AckWait", gap, delay)
		}
		if info := streamInfo(t, c.js, "AEGIS"); info.State.Msgs != 1 {
			t.Fatalf("effector failure published a result or other message: stream messages %d", info.State.Msgs)
		}
		if lines := lb.find("handler failed, message will be redelivered"); len(lines) != 1 {
			t.Fatalf("effector failure was not logged exactly once: %v", lines)
		}
	})
}

func TestIF12AbandonExhaustedDelivery(t *testing.T) {
	t.Run("twentieth_procedure_delivery_terminates_without_dlq", func(t *testing.T) {
		c, _, lb := openV2Test(t, RoleHost, nil)
		var calls atomic.Int32
		spec := bus.ConsumerSpec{Name: "proc-abandon", Subject: "aegis.abandon", AckWait: 100 * time.Millisecond, MaxDeliver: 20}
		consume(t, c, spec, func(context.Context, bus.Message) error {
			calls.Add(1)
			return fmt.Errorf("failure %d", calls.Load())
		})
		publishV2(t, c, bus.Publication{Subject: spec.Subject, MsgID: "abandon:procedure", Data: []byte("bad")})
		eventuallyWithin(t, "twentieth delivery abandonment", func() bool { return len(lb.find("message abandoned")) == 1 })
		if calls.Load() != 20 {
			t.Fatalf("handler calls = %d, want 20", calls.Load())
		}
		lines := lb.find("message abandoned")
		if lines[0].String("delivery") != "20" || lines[0].Level != "ERROR" {
			t.Fatalf("abandonment line = %v", lines[0].Fields)
		}
		eventuallyWithin(t, "terminal acknowledgement", func() bool { return consumerInfo(t, c.js, spec.Name).NumAckPending == 0 })
		if info := streamInfo(t, c.js, "AEGIS"); info.State.Msgs != 1 {
			t.Fatalf("procedure abandonment published a dead letter: %d stream messages", info.State.Msgs)
		}
	})

	t.Run("process_dead_letter_is_single_and_traced", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		spec := bus.ConsumerSpec{Name: "proc-dlq", Subject: "aegis.process", AckWait: 100 * time.Millisecond, MaxDeliver: 2, DeadLetterSubject: "aegis.dlq.proc.ticket"}
		var calls atomic.Int32
		consume(t, c, spec, func(context.Context, bus.Message) error {
			calls.Add(1)
			return errors.New("process failed")
		})
		trace := validTestTrace(12)
		published := publishV2(t, c, bus.Publication{Subject: spec.Subject, MsgID: "abandon:process", Data: []byte(`{"ticket":"DEMO-12"}`), Trace: trace})
		eventuallyWithin(t, "process dead letter and terminal settlement", func() bool {
			return calls.Load() == 2 && streamInfo(t, c.js, "AEGIS").State.Msgs == 2 && consumerInfo(t, c.js, spec.Name).NumAckPending == 0
		})
		if calls.Load() != 2 {
			t.Fatalf("handler calls = %d, want 2", calls.Load())
		}
		if info := streamInfo(t, c.js, "AEGIS"); info.State.Msgs != 2 {
			t.Fatalf("duplicate process dead letters: %d messages", info.State.Msgs)
		}
		stream, err := c.js.Stream(context.Background(), "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		dlq, err := stream.GetLastMsgForSubject(context.Background(), spec.DeadLetterSubject)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := dlq.Header.Get(jetstreamMsgID), fmt.Sprintf("dlq:seq:%d", published.Sequence); got != want {
			t.Fatalf("process DLQ message id = %q, want %q", got, want)
		}
		const wantEnvelope = `{"event":{"ticket":"DEMO-12"},"reason":"exhausted","subject":"aegis.process"}`
		if got := string(dlq.Data); got != wantEnvelope {
			t.Fatalf("process DLQ envelope = %s, want %s", got, wantEnvelope)
		}
		if got := dlq.Header.Get("traceparent"); (bus.TraceContext{Traceparent: got}).TraceID() != trace.TraceID() {
			t.Fatalf("process DLQ trace = %q, want trace %s", got, trace.TraceID())
		}
		if got := dlq.Header.Get("tracestate"); got != trace.Tracestate {
			t.Fatalf("process DLQ tracestate = %q, want %q", got, trace.Tracestate)
		}
	})

	// F-893: the envelope subject is the exhausted message's own subject, not
	// the consumer's wildcard subscription.
	t.Run("dead_letter_names_the_concrete_subject_of_a_wildcard_consumer", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		spec := bus.ConsumerSpec{Name: "proc-dlq-wild", Subject: "aegis.process.*", AckWait: 100 * time.Millisecond, MaxDeliver: 1, DeadLetterSubject: "aegis.dlq.proc.wild"}
		consume(t, c, spec, func(context.Context, bus.Message) error { return errors.New("process failed") })
		publishV2(t, c, bus.Publication{Subject: "aegis.process.deadletter_string", MsgID: "abandon:wild", Data: []byte(`{"k":1}`)})
		eventuallyWithin(t, "wildcard dead letter", func() bool { return streamInfo(t, c.js, "AEGIS").State.Msgs == 2 })
		stream, err := c.js.Stream(context.Background(), "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		dlq, err := stream.GetLastMsgForSubject(context.Background(), spec.DeadLetterSubject)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := string(dlq.Data), `{"event":{"k":1},"reason":"exhausted","subject":"aegis.process.deadletter_string"}`; got != want {
			t.Fatalf("wildcard dead letter = %s, want %s", got, want)
		}
	})

	t.Run("effector_exhaustion_publishes_one_result_and_one_dlq", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleEffector, nil)
		var calls, callbackCalls atomic.Int32
		callbackErr := make(chan error, 1)
		spec := bus.ConsumerSpec{
			Name: "eff-exhausted", Subject: "aegis.cmd.youtrack.create_issue", AckWait: 100 * time.Millisecond,
			MaxDeliver: 7, NakDelay: 20 * time.Millisecond, DeadLetterSubject: "aegis.dlq.youtrack.create_issue",
			OnExhausted: func(ctx context.Context, m bus.Message, cause error) {
				callbackCalls.Add(1)
				_, err := c.BusV2().PublishMessage(ctx, bus.Publication{Subject: "aegis.res.ticket", MsgID: "exhausted:cmd-1", Data: []byte(`{"status":"exhausted"}`), Trace: bus.TraceFromMessage(m)})
				callbackErr <- err
			},
		}
		consume(t, c, spec, func(context.Context, bus.Message) error {
			calls.Add(1)
			return errors.New("no outcome")
		})
		publishV2(t, c, bus.Publication{Subject: spec.Subject, MsgID: "cmd-1", Data: []byte("command")})
		eventuallyWithin(t, "exhausted result, dead letter, and terminal settlement", func() bool {
			return calls.Load() == 7 && callbackCalls.Load() == 1 && streamInfo(t, c.js, "AEGIS").State.Msgs == 3 && consumerInfo(t, c.js, spec.Name).NumAckPending == 0
		})
		if err := <-callbackErr; err != nil {
			t.Fatalf("publish exhausted result: %v", err)
		}
		if calls.Load() != 7 || callbackCalls.Load() != 1 {
			t.Fatalf("deliveries = %d, exhaustion callback calls = %d; want 7 and 1", calls.Load(), callbackCalls.Load())
		}
		if info := streamInfo(t, c.js, "AEGIS"); info.State.Msgs != 3 {
			t.Fatalf("effector exhaustion duplicated outputs: %d messages", info.State.Msgs)
		}
		stream, err := c.js.Stream(context.Background(), "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		result, err := stream.GetLastMsgForSubject(context.Background(), "aegis.res.ticket")
		if err != nil || string(result.Data) != `{"status":"exhausted"}` {
			t.Fatalf("exhausted result = %q, %v", result.Data, err)
		}
		// F-892: the non-JSON payload `command` is wrapped as a JSON string.
		dlq, err := stream.GetLastMsgForSubject(context.Background(), spec.DeadLetterSubject)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := string(dlq.Data), `{"event":"command","reason":"exhausted","subject":"aegis.cmd.youtrack.create_issue"}`; got != want {
			t.Fatalf("dead letter of a non-JSON payload = %s, want %s", got, want)
		}
	})
}

const jetstreamMsgID = "Nats-Msg-Id"

func TestIF13AcknowledgementProgress(t *testing.T) {
	t.Run("heartbeat_resets_ackwait_and_stops_with_handler", func(t *testing.T) {
		c, _, lb := openV2Test(t, RoleEffector, nil)
		const ackWait = 300 * time.Millisecond
		var calls atomic.Int32
		entered := make(chan struct{})
		spec := bus.ConsumerSpec{Name: "eff-heartbeat", Subject: "aegis.cmd.grafana.render_panel", AckWait: ackWait, Heartbeat: true}
		consume(t, c, spec, func(context.Context, bus.Message) error {
			calls.Add(1)
			close(entered)
			time.Sleep(950 * time.Millisecond)
			return nil
		})
		publishV2(t, c, bus.Publication{Subject: spec.Subject, MsgID: "heartbeat:1", Data: []byte("work")})
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("long operation did not start")
		}
		time.Sleep(1500 * time.Millisecond)
		if calls.Load() != 1 {
			t.Fatalf("delivery was redelivered despite InProgress heartbeats: %d calls", calls.Load())
		}
		if info := consumerInfo(t, c.js, spec.Name); info.NumAckPending != 0 {
			t.Fatalf("completed delivery remains pending: %+v", info)
		}
		if lines := lb.find("consumer ack failed"); len(lines) != 0 {
			t.Fatalf("heartbeat errors = %v", lines)
		}
	})

	t.Run("progress_error_is_returned", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		progressErr := make(chan error, 1)
		spec := bus.ConsumerSpec{Name: "proc-progress-error", Subject: "aegis.progress"}
		consume(t, c, spec, func(ctx context.Context, m bus.Message) error {
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			progressErr <- m.InProgress(cancelled)
			return nil
		})
		publishV2(t, c, bus.Publication{Subject: spec.Subject, MsgID: "progress:error", Data: []byte("work")})
		select {
		case err := <-progressErr:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("InProgress error = %v, want context.Canceled", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("handler did not call InProgress")
		}
	})
}
