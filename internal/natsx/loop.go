package natsx

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

// loop runs one consumer serially, settling each delivery before taking another.
// See openspec/specs/event-bus/design.md, "Consumption".
// See openspec/specs/event-bus/spec.md, IF-9 through IF-12.
type loop struct {
	conn       *Conn
	name       string
	maxDeliver uint64
	it         jetstream.MessagesContext
	h          bus.Handler
	now        func() time.Time

	// State used to rate-limit repeated pull errors.
	lastErr    string    // text of the last logged pull error; "" after a message
	lastLogged time.Time // when it was logged
	cause      error     // last pull error, reported if the loop then ends
}

func newLoop(c *Conn, name string, maxDeliver int, it jetstream.MessagesContext, h bus.Handler) *loop {
	return &loop{conn: c, name: name, maxDeliver: uint64(maxDeliver), it: it, h: h, now: time.Now}
}

// startLoop runs l until ctx ends or the iterator closes; Close waits for it.
func (c *Conn) startLoop(ctx context.Context, l *loop) {
	c.wg.Add(2)
	done := make(chan struct{})
	go func() {
		// Stop the iterator when ctx ends, so that Next returns.
		defer c.wg.Done()
		select {
		case <-ctx.Done():
			l.it.Stop()
		case <-done:
		}
	}()
	go func() {
		defer c.wg.Done()
		defer close(done)
		l.run(ctx)
	}()
}

// stopped reports the core's own stop: the consumer's context ended or Close
// was called. Connection state alone never counts as an intentional stop.
// See openspec/specs/process-lifecycle/spec.md, IF-22.
func (l *loop) stopped(ctx context.Context) bool {
	return ctx.Err() != nil || l.conn.stopping.Load()
}

func (l *loop) run(ctx context.Context) {
	for {
		jm, err := l.it.Next()
		if err != nil {
			if l.stopped(ctx) {
				return
			}
			if errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				// An independently ended iterator is a terminal failure. The
				// iterator error no longer names the cause, so the last pull
				// error is named instead when one exists.
				cause := err
				if l.cause != nil {
					cause = l.cause
				}
				l.conn.log.Error("consumer loop stopped", "consumer", l.name, "error", cause.Error())
				if errors.Is(err, jetstream.ErrConnectionClosed) {
					// A permanently closed connection still produces the loop record,
					// but the connection callback owns its terminal failure so
					// `stopped on error` names the connection cause.
					return
				}
				// For another terminal end this loop is the only failure reporter.
				l.conn.fail(fmt.Errorf("natsx: consumer %s loop stopped: %w", l.name, cause))
				return
			}
			l.pullError(err)
			continue
		}
		l.lastErr, l.cause = "", nil
		l.handle(ctx, jm)
	}
}

// pullError logs the first pull error and then only a changed error or one after
// PullErrorInterval.
// See openspec/specs/event-bus/spec.md, IF-24.
func (l *loop) pullError(err error) {
	l.cause = err
	text := err.Error()
	now := l.now()
	if text == l.lastErr && now.Sub(l.lastLogged) < PullErrorInterval {
		return
	}
	l.lastErr, l.lastLogged = text, now
	l.conn.log.Warn("consumer pull error", "consumer", l.name, "error", text)
}

// handle runs the handler and settles one delivery.
// See openspec/specs/event-bus/spec.md, IF-10 through IF-12, and IF-24.
func (l *loop) handle(ctx context.Context, jm jetstream.Msg) {
	log := l.conn.log
	m, err := newMessage(jm)
	if err != nil {
		// Missing metadata is recorded and the unusable delivery is terminated.
		log.Error("consumer message without metadata", "consumer", l.name, "subject", jm.Subject())
		if err := jm.Term(); err != nil {
			log.Warn("consumer term failed", "consumer", l.name, "seq", uint64(0), "error", err.Error())
		}
		return
	}
	herr := l.h(ctx, m)
	if herr == nil {
		// The loop owns acknowledgement. A failed Ack is warned and the server
		// redelivers after the acknowledgement wait.
		if err := jm.Ack(); err != nil {
			log.Warn("consumer ack failed", "consumer", l.name, "seq", m.seq, "error", err.Error())
		}
		return
	}
	if l.stopped(ctx) {
		// A stop-related handler error is not reported; leave the delivery pending.
		return
	}
	if m.delivered >= l.maxDeliver {
		// Terminate an exhausted delivery and record abandonment without a dead letter.
		if err := jm.Term(); err != nil {
			log.Warn("consumer term failed", "consumer", l.name, "seq", m.seq, "error", err.Error())
		}
		log.Error("message abandoned", "consumer", l.name, "seq", m.seq, "delivery", m.delivered, "error", herr.Error())
		return
	}
	// Leave a retryable delivery unsettled for server redelivery after AckWait.
	log.Warn("handler failed, message will be redelivered", "consumer", l.name, "seq", m.seq, "delivery", m.delivered, "error", herr.Error())
}
