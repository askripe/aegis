// Package scheduler implements durable one-shot and recurring timers, fenced
// host leases, and the exhausted-delivery advisory bridge.
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
)

const (
	// TimerKeyPrefix is the one-shot timer key family in aegis_timers.
	TimerKeyPrefix = "t."
	// MinimumDomainDelay is the shortest transition-requested timer delay.
	MinimumDomainDelay = time.Second
	// MaximumOpenDelay is the longest timer delay for an open-lifetime process.
	MaximumOpenDelay = 6 * 24 * time.Hour
)

var processTypePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)

// Timer is the durable value at t.<timer_id>. Data contains the complete timer
// event, so a restart never needs the transition that originally armed it.
type Timer struct {
	Due         time.Time         `json:"due"`
	Subject     string            `json:"subject"`
	MsgID       string            `json:"msg_id"`
	Data        json.RawMessage   `json:"data"`
	Headers     map[string]string `json:"headers,omitempty"`
	Traceparent string            `json:"traceparent,omitempty"`
	Tracestate  string            `json:"tracestate,omitempty"`
}

// WithTrace returns a timer carrying the transition's deferred W3C context.
// Callers may use it before embedding the timer in a process pending list.
func (t Timer) WithTrace(trace bus.TraceContext) Timer {
	t.Traceparent = trace.Traceparent
	t.Tracestate = trace.Tracestate
	return t
}

// Trace returns the persisted arming context. Headers are accepted as a
// compatibility input for runtime adapters, then normalized by ArmPending.
func (t Timer) Trace() bus.TraceContext {
	return deferredTrace(t.Headers, bus.TraceContext{Traceparent: t.Traceparent, Tracestate: t.Tracestate})
}

func deferredTrace(headers map[string]string, trace bus.TraceContext) bus.TraceContext {
	for name, value := range headers {
		switch {
		case strings.EqualFold(name, "traceparent") && trace.Traceparent == "":
			trace.Traceparent = value
		case strings.EqualFold(name, "tracestate") && trace.Tracestate == "":
			trace.Tracestate = value
		}
	}
	return trace
}

func deferredHeaders(headers map[string]string) map[string]string {
	if len(headers) == 0 {
		return nil
	}
	out := make(map[string]string, len(headers))
	for name, value := range headers {
		if strings.EqualFold(name, "traceparent") || strings.EqualFold(name, "tracestate") ||
			strings.EqualFold(name, "Nats-Msg-Id") || strings.EqualFold(name, "Nats-Schedule") ||
			strings.EqualFold(name, "Nats-Msg-TTL") || strings.EqualFold(name, "Delay") || strings.EqualFold(name, "Deliver-At") {
			continue
		}
		out[name] = value
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Key returns the durable one-shot key for id.
func Key(id string) string { return TimerKeyPrefix + id }

// ArmPending applies a timer-arm item only after its process record commit.
// Create-or-keep preserves the first value on delivery replay.
func ArmPending(ctx context.Context, timers store.Store, timer Timer) error {
	id := strings.TrimPrefix(timer.MsgID, "timer:")
	if id == "" || timer.MsgID != "timer:"+id || id == timer.MsgID {
		return errors.New("scheduler: timer has invalid fixed message id")
	}
	trace := timer.Trace()
	contextTrace := bus.TraceFromContext(ctx)
	if trace.Traceparent == "" {
		trace.Traceparent = contextTrace.Traceparent
	}
	if trace.Tracestate == "" {
		trace.Tracestate = contextTrace.Tracestate
	}
	timer = timer.WithTrace(trace)
	timer.Headers = deferredHeaders(timer.Headers)
	value, err := json.Marshal(timer)
	if err != nil {
		return fmt.Errorf("scheduler: encode timer: %w", err)
	}
	_, err = timers.Create(ctx, Key(id), value)
	if errors.Is(err, store.ErrExists) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("scheduler: arm timer %s: %w", id, err)
	}
	return nil
}

// CancelPending applies a timer-cancel item after its process record commit.
// Deletion is revision-conditioned and replay of an absent cancellation is safe.
func CancelPending(ctx context.Context, timers store.Store, id string) error {
	entry, err := timers.Get(ctx, Key(id))
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("scheduler: read timer cancellation %s: %w", id, err)
	}
	// STR-2: a concurrent cancel or the scheduler's firing may have deleted
	// the timer between the read and the delete; the real store answers
	// ErrRevision then, and a proven absent timer is a successful cancel.
	if err := store.DeleteAtRevision(ctx, timers, Key(id), entry.Revision); err != nil {
		return fmt.Errorf("scheduler: cancel timer %s: %w", id, err)
	}
	return nil
}

// ApplySlotDeadline and ApplyDomainTimer were removed: the deadline-timer and
// stale-generation decisions are the effect runtime's own (internal/effectrt
// process.go applyTimer), which is the only code the binary runs; SCH-4 and
// SCH-5 are asserted there.
