package natsx

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// natsBus implements bus.Bus on the configured JetStream stream.
// See openspec/specs/event-bus/design.md, "Implementation map".
type natsBus struct {
	conn   *Conn
	stream string
}

var _ bus.Bus = (*natsBus)(nil)

// Publish sends Nats-Msg-Id, waits for PubAck within CallTimeout, and returns the
// stream sequence. A duplicate id within the server window returns the original sequence.
// See openspec/specs/event-bus/design.md, "Publication".
// See openspec/specs/event-bus/spec.md, IF-6, IF-7, and MOD-17.
// See openspec/specs/ingestion/spec.md, MOD-16.
func (b *natsBus) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	m := nats.NewMsg(subject)
	m.Data = data
	ack, err := b.conn.js.PublishMsg(ctx, m, jetstream.WithMsgID(msgID))
	if err != nil {
		return 0, fmt.Errorf("natsx: publish on %s: %w", subject, err)
	}
	return ack.Sequence, nil
}

// Consume creates or updates a bounded durable pull consumer and starts its
// sequential settlement loop. It returns only after the first pull is parked;
// the loop ends with ctx or the connection.
// See openspec/specs/event-bus/design.md, "Consumption".
// See openspec/specs/event-bus/spec.md, IF-8 through IF-12, and IF-24.
func (b *natsBus) Consume(ctx context.Context, spec bus.ConsumerSpec, h bus.Handler) error {
	if h == nil {
		return fmt.Errorf("natsx: consumer %s: nil handler", spec.Name)
	}
	ackWait := spec.AckWait
	if ackWait == 0 {
		ackWait = DefaultAckWait
	}
	maxDeliver := spec.MaxDeliver
	if maxDeliver == 0 {
		maxDeliver = DefaultMaxDeliver
	}
	cctx, cancel := callCtx(ctx)
	defer cancel()
	cons, err := b.conn.js.CreateOrUpdateConsumer(cctx, b.stream, jetstream.ConsumerConfig{
		Durable:       spec.Name,
		FilterSubject: spec.Subject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxDeliver:    maxDeliver,
		MaxAckPending: 1,
		DeliverPolicy: jetstream.DeliverNewPolicy,
	})
	if err != nil {
		return fmt.Errorf("natsx: consumer %s: create: %w", spec.Name, err)
	}
	it, err := cons.Messages()
	if err != nil {
		return fmt.Errorf("natsx: consumer %s: pull: %w", spec.Name, err)
	}
	// The loop sends the first pull request from its first Next call, so it starts
	// before the wait below. Its own context lets a failed wait stop it without
	// reporting a terminal runtime failure.
	lctx, stopLoop := context.WithCancel(ctx)
	b.conn.startLoop(lctx, newLoop(b.conn, spec.Name, maxDeliver, it, h))
	if err := waitPullParked(ctx, cons); err != nil {
		stopLoop()
		return fmt.Errorf("natsx: consumer %s: first pull request: %w", spec.Name, err)
	}
	context.AfterFunc(ctx, stopLoop)
	// Write `consumer started` only after the server holds the loop's pull request;
	// deleting the consumer after this point ends that request and the loop.
	// See openspec/specs/process-lifecycle/spec.md, IF-22.
	b.conn.log.Info("consumer started", "consumer", spec.Name, "subject", spec.Subject)
	return nil
}

// pullPollInterval is the polling step while Consume waits for its first parked pull.
const pullPollInterval = 10 * time.Millisecond

// waitPullParked polls the consumer info until the server shows a waiting pull
// request (NumWaiting >= 1). The wait is bounded by CallTimeout like the
// consumer creation inside Consume.
func waitPullParked(ctx context.Context, cons jetstream.Consumer) error {
	wctx, cancel := callCtx(ctx)
	defer cancel()
	t := time.NewTicker(pullPollInterval)
	defer t.Stop()
	for {
		info, err := cons.Info(wctx)
		if err == nil && info.NumWaiting >= 1 {
			return nil
		}
		select {
		case <-wctx.Done():
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if err != nil {
				return fmt.Errorf("not held by the server within %s: %w", CallTimeout, err)
			}
			return fmt.Errorf("not held by the server within %s", CallTimeout)
		case <-t.C:
		}
	}
}

// message adapts one JetStream delivery to bus.Message.
type message struct {
	jm        jetstream.Msg
	seq       uint64
	delivered uint64
}

var _ bus.Message = (*message)(nil)

func newMessage(jm jetstream.Msg) (*message, error) {
	md, err := jm.Metadata()
	if err != nil {
		return nil, err
	}
	if md == nil {
		return nil, errors.New("natsx: message without metadata")
	}
	return &message{jm: jm, seq: md.Sequence.Stream, delivered: md.NumDelivered}, nil
}

func (m *message) Subject() string      { return m.jm.Subject() }
func (m *message) Data() []byte         { return m.jm.Data() }
func (m *message) Seq() uint64          { return m.seq }
func (m *message) NumDelivered() uint64 { return m.delivered }

// InProgress sends +WPI to restart the acknowledgement wait. The protocol has
// no response, so CallTimeout can only reject a send after its deadline.
// See openspec/specs/event-bus/spec.md, IF-13.
func (m *message) InProgress(ctx context.Context) error {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("natsx: in progress: %w", err)
	}
	if err := m.jm.InProgress(); err != nil {
		return fmt.Errorf("natsx: in progress: %w", err)
	}
	return nil
}
