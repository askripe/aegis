package natsx

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type scriptedDelivery struct {
	subject   string
	data      []byte
	headers   nats.Header
	sequence  uint64
	delivered uint64
	termErrs  []error
	terms     atomic.Int32
}

func (m *scriptedDelivery) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: m.sequence}, NumDelivered: m.delivered}, nil
}
func (m *scriptedDelivery) Data() []byte         { return m.data }
func (m *scriptedDelivery) Headers() nats.Header { return m.headers }
func (m *scriptedDelivery) Subject() string      { return m.subject }
func (m *scriptedDelivery) Reply() string        { return "" }
func (m *scriptedDelivery) Ack() error           { return nil }
func (m *scriptedDelivery) DoubleAck(context.Context) error {
	return nil
}
func (m *scriptedDelivery) Nak() error                       { return nil }
func (m *scriptedDelivery) NakWithDelay(time.Duration) error { return nil }
func (m *scriptedDelivery) InProgress() error                { return nil }
func (m *scriptedDelivery) Term() error {
	index := int(m.terms.Add(1)) - 1
	if index < len(m.termErrs) {
		return m.termErrs[index]
	}
	return nil
}
func (m *scriptedDelivery) TermWithReason(string) error { return m.Term() }

type publishMsgJetStream struct {
	jetstream.JetStream
	publish func(context.Context, *nats.Msg, ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

func (j publishMsgJetStream) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	return j.publish(ctx, msg, opts...)
}

func exhaustionFailureLoop(lb *logBuf, spec bus.ConsumerSpec, publish func(context.Context, *nats.Msg, ...jetstream.PublishOpt) (*jetstream.PubAck, error), hooks *atomic.Int32) *loop {
	conn := &Conn{log: lb.logger(), failed: make(chan error, 1)}
	if publish != nil {
		conn.js = publishMsgJetStream{publish: publish}
	}
	if hooks != nil {
		spec.OnExhausted = func(context.Context, bus.Message, error) { hooks.Add(1) }
	}
	loop := newLoop(conn, spec.Name, spec.MaxDeliver, nil, func(context.Context, bus.Message) error {
		return errors.New("handler exhausted")
	})
	loop.spec = spec
	loop.bus = &natsBus{conn: conn, stream: "AEGIS", v2: true}
	return loop
}

func TestIF12ExhaustionSettlementFailures(t *testing.T) {
	t.Run("terminal_failure_defers_abandonment_and_hook", func(t *testing.T) {
		lb := &logBuf{}
		termErr := errors.New("terminal acknowledgement lost")
		msg := &scriptedDelivery{subject: "aegis.procedure", sequence: 1, delivered: 1, termErrs: []error{termErr}}
		var hooks atomic.Int32
		loop := exhaustionFailureLoop(lb, bus.ConsumerSpec{Name: "proc-term", MaxDeliver: 1}, nil, &hooks)

		loop.handle(context.Background(), msg)
		if msg.terms.Load() != 1 || hooks.Load() != 0 || len(lb.find("message abandoned")) != 0 {
			t.Fatalf("failed Term produced abandonment: terms %d hooks %d logs %v", msg.terms.Load(), hooks.Load(), lb.find("message abandoned"))
		}
		if lines := lb.find("consumer term failed"); len(lines) != 1 || lines[0].String("error") != termErr.Error() {
			t.Fatalf("terminal failure logs = %v", lines)
		}

		loop.handle(context.Background(), msg)
		if msg.terms.Load() != 2 || hooks.Load() != 1 || len(lb.find("message abandoned")) != 1 {
			t.Fatalf("successful retry did not settle once: terms %d hooks %d logs %v", msg.terms.Load(), hooks.Load(), lb.find("message abandoned"))
		}
	})

	t.Run("dead_letter_failure_leaves_delivery_unsettled", func(t *testing.T) {
		lb := &logBuf{}
		publishErr := errors.New("dead letter publish lost")
		msg := &scriptedDelivery{subject: "aegis.process", sequence: 2, delivered: 1}
		var hooks atomic.Int32
		publishes := 0
		loop := exhaustionFailureLoop(lb, bus.ConsumerSpec{Name: "proc-dlq-failure", MaxDeliver: 1, DeadLetterSubject: "aegis.dlq.proc.ticket"}, func(context.Context, *nats.Msg, ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
			publishes++
			if publishes == 1 {
				return nil, publishErr
			}
			return &jetstream.PubAck{Stream: "AEGIS", Sequence: 10}, nil
		}, &hooks)

		loop.handle(context.Background(), msg)
		if publishes != 1 || msg.terms.Load() != 0 || hooks.Load() != 0 || len(lb.find("message abandoned")) != 0 {
			t.Fatalf("lost dead letter was terminally settled: publishes %d terms %d hooks %d logs %v", publishes, msg.terms.Load(), hooks.Load(), lb.find("message abandoned"))
		}

		loop.handle(context.Background(), msg)
		if publishes != 2 || msg.terms.Load() != 1 || hooks.Load() != 1 || len(lb.find("message abandoned")) != 1 {
			t.Fatalf("dead letter retry did not settle: publishes %d terms %d hooks %d logs %v", publishes, msg.terms.Load(), hooks.Load(), lb.find("message abandoned"))
		}
	})

	t.Run("terminal_retry_preserves_trace_and_defers_hook", func(t *testing.T) {
		lb := &logBuf{}
		msg := &scriptedDelivery{subject: "aegis.process", headers: nats.Header{"traceparent": []string{validTestTrace(70).Traceparent}}, sequence: 3, delivered: 1, termErrs: []error{errors.New("term lost")}}
		var hooks atomic.Int32
		var traceparents []string
		loop := exhaustionFailureLoop(lb, bus.ConsumerSpec{Name: "proc-dlq-retry", MaxDeliver: 1, DeadLetterSubject: "aegis.dlq.proc.ticket"}, func(_ context.Context, published *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
			traceparents = append(traceparents, published.Header.Get("traceparent"))
			return &jetstream.PubAck{Stream: "AEGIS", Sequence: 11}, nil
		}, &hooks)

		loop.handle(context.Background(), msg)
		if len(traceparents) != 1 || msg.terms.Load() != 1 || hooks.Load() != 0 || len(lb.find("message abandoned")) != 0 {
			t.Fatalf("failed Term after dead letter produced abandonment: publishes %d terms %d hooks %d", len(traceparents), msg.terms.Load(), hooks.Load())
		}
		loop.handle(context.Background(), msg)
		if len(traceparents) != 2 || traceparents[0] == "" || traceparents[0] != traceparents[1] || msg.terms.Load() != 2 || hooks.Load() != 1 || len(lb.find("message abandoned")) != 1 {
			t.Fatalf("dead letter retry was not deduplicable: traces %v terms %d hooks %d logs %v", traceparents, msg.terms.Load(), hooks.Load(), lb.find("message abandoned"))
		}
	})
}
