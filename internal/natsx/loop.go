package natsx

import (
	"context"
	"encoding/json"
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
	spec       bus.ConsumerSpec
	ackWait    time.Duration
	bus        *natsBus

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
	// The handler runs on the consumer's work context when one is attached
	// (HST-6 as amended by P-117): a stop ends the fetching, while the handler
	// of this already fetched delivery keeps running until the work context
	// ends. Without one it runs on ctx, as before.
	workCtx, cancelHandler := bus.HandlerContext(ctx)
	handlerCtx := workCtx
	defer cancelHandler()
	if l.bus != nil && l.bus.v2 {
		// The handling span is a child of a valid delivered parent. A v1 message
		// with absent or malformed headers starts a new trace and is still handled.
		handlerCtx = bus.ContextWithTrace(workCtx, bus.NewTraceContext(m.TraceContext()))
	}
	metrics := l.conn.metrics
	if metrics != nil {
		metrics.QueueWait(l.name, m.delivered, m.published, l.now())
	}
	heartbeatDone := l.startHeartbeat(handlerCtx, m)
	herr := l.h(handlerCtx, m)
	l.stopHeartbeat(heartbeatDone)
	if herr == nil {
		// The loop owns acknowledgement. A failed Ack is warned and the server
		// redelivers after the acknowledgement wait.
		if err := jm.Ack(); err != nil {
			log.Warn("consumer ack failed", "consumer", l.name, "seq", m.seq, "error", err.Error())
			return
		}
		l.settled(m, "ack")
		return
	}
	if errors.Is(herr, bus.ErrTerminate) {
		// The handler settled this delivery itself (its dead letter is out):
		// acknowledge terminally so the server stops redelivering (MOD-4,
		// MOD-11 through the ingest stage's ErrTerminated).
		if err := jm.Term(); err != nil {
			log.Warn("consumer term failed", "consumer", l.name, "seq", m.seq, "error", err.Error())
			return
		}
		l.settled(m, "term")
		return
	}
	if l.stopped(workCtx) {
		// A stop-related handler error is not reported; leave the delivery
		// pending. With a work context attached, a failure while only the
		// fetching has stopped is an ordinary IF-11 failure below.
		return
	}
	if m.delivered >= l.maxDeliver {
		// Publish a required dead letter before terminal settlement. Its stable
		// message id makes a later Term-failure retry deduplicable; publishing
		// only after a successful Term could instead lose the dead letter forever.
		if l.spec.DeadLetterSubject != "" && l.bus != nil {
			// EFR-19 preserves a JSON event as JSON and wraps any other payload as
			// a string, while the original trace context continues on the dead letter.
			var eventPayload any = json.RawMessage(m.Data())
			if !json.Valid(m.Data()) {
				eventPayload = string(m.Data())
			}
			payload, _ := json.Marshal(map[string]any{"event": eventPayload, "subject": m.Subject(), "reason": "exhausted"})
			_, err := l.bus.PublishMessage(workCtx, bus.Publication{
				Subject: l.spec.DeadLetterSubject,
				MsgID:   fmt.Sprintf("dlq:seq:%d", m.seq),
				Data:    payload,
				Trace:   m.TraceContext(),
			})
			if err != nil {
				log.Warn("consumer ack failed", "consumer", l.name, "seq", m.seq, "error", err.Error())
				return
			}
		}
		if err := jm.Term(); err != nil {
			log.Warn("consumer term failed", "consumer", l.name, "seq", m.seq, "error", err.Error())
			return
		}
		l.settled(m, "term")
		log.Error("message abandoned", "consumer", l.name, "seq", m.seq, "delivery", m.delivered, "error", herr.Error())
		if l.spec.OnExhausted != nil {
			l.spec.OnExhausted(workCtx, m, herr)
		}
		return
	}
	// Record every failure; delayed-NAK effectors and AckWait procedures differ
	// only in how the server schedules the next delivery.
	log.Warn("handler failed, message will be redelivered", "consumer", l.name, "seq", m.seq, "delivery", m.delivered, "error", herr.Error())
	if l.spec.NakDelay > 0 {
		if err := jm.NakWithDelay(l.spec.NakDelay); err != nil {
			log.Warn("consumer ack failed", "consumer", l.name, "seq", m.seq, "error", err.Error())
			return
		}
	}
	// Without a delay the delivery is left unsettled and redelivered after the
	// acknowledgement wait; both are a negative settlement of this delivery.
	if metrics != nil {
		metrics.Consumed(l.name, "nak")
	}
}

type heartbeat struct {
	stop chan struct{}
	done chan struct{}
}

// startHeartbeat returns nil when heartbeat is disabled. Otherwise it starts a
// goroutine that sends InProgress every AckWait/3 until the handler completes.
func (l *loop) startHeartbeat(ctx context.Context, m *message) *heartbeat {
	if !l.spec.Heartbeat || l.ackWait <= 0 {
		return nil
	}
	h := &heartbeat{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(h.done)
		ticker := time.NewTicker(l.ackWait / 3)
		defer ticker.Stop()
		for {
			select {
			case <-h.stop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := m.InProgress(ctx); err != nil && ctx.Err() == nil {
					l.conn.log.Warn("consumer ack failed", "consumer", l.name, "seq", m.seq, "error", err.Error())
				} else if err == nil && l.conn.metrics != nil {
					l.conn.metrics.Consumed(l.name, "in_progress")
				}
			}
		}
	}()
	return h
}

func (l *loop) stopHeartbeat(h *heartbeat) {
	if h == nil {
		return
	}
	close(h.stop)
	<-h.done
}

// settled records a final settlement and, for a message of a hook path, the
// hook age at the end of its handling (OBS-9, OBS-10).
func (l *loop) settled(m *message, outcome string) {
	metrics := l.conn.metrics
	if metrics == nil {
		return
	}
	metrics.Consumed(l.name, outcome)
	metrics.HookAge(hookUnit(l.name, m.Subject()), m.jm.Headers().Get(HookAtHeader), l.now())
}
