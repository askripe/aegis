// Package outbox implements guarded at-least-once publication, exact
// pending-item removal, and the leased v2 sweep.
package outbox

import (
	"encoding/json"
	"strings"

	"github.com/askripe/aegis/internal/bus"
)

const (
	// TimestampLayout is RFC 3339 UTC with exactly millisecond precision.
	TimestampLayout = "2006-01-02T15:04:05.000Z"
	// StateStaged awaits ready marking and guard evaluation.
	StateStaged = "staged"
	// StateReady is published without re-evaluating its guard.
	StateReady = "ready"
	// StateOrphaned is retained until bucket TTL and is never published.
	StateOrphaned = "orphaned"
)

// Guard identifies one member in one JSON object in the data bucket.
type Guard struct {
	Store  string `json:"store"`
	Key    string `json:"key"`
	Member string `json:"member"`
	Equals string `json:"equals"`
}

// Entry is the durable value at <kind>.<id> in aegis_outbox.
type Entry struct {
	Subject     string            `json:"subject"`
	MsgID       string            `json:"msg_id"`
	Data        json.RawMessage   `json:"data"`
	Headers     map[string]string `json:"headers,omitempty"`
	Guard       *Guard            `json:"guard"`
	CreatedAt   string            `json:"created_at"`
	State       string            `json:"state"`
	Traceparent string            `json:"traceparent"`
	Tracestate  string            `json:"tracestate"`
}

// Trace returns the staging span persisted with this entry.
func (e Entry) Trace() bus.TraceContext {
	trace := bus.TraceContext{Traceparent: e.Traceparent, Tracestate: e.Tracestate}
	for name, value := range e.Headers {
		switch {
		case strings.EqualFold(name, "traceparent") && trace.Traceparent == "":
			trace.Traceparent = value
		case strings.EqualFold(name, "tracestate") && trace.Tracestate == "":
			trace.Tracestate = value
		}
	}
	return trace
}

func outboxHeaders(headers map[string]string) map[string]string {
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
