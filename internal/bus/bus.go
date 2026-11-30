// Package bus defines the core's event-bus interface. Package natsx implements
// acknowledged publication and durable serial consumption with JetStream.
// See openspec/specs/event-bus/design.md, "Implementation map".
// See openspec/specs/event-bus/spec.md, IF-6 through IF-13.
package bus

import (
	"context"
	"time"
)

// Bus publishes events and runs consumers.
type Bus interface {
	// Publish persists data on subject and returns its stream sequence. msgID is
	// the de-duplication identity.
	// See openspec/specs/event-bus/spec.md, IF-6, IF-7, and MOD-17.
	// See openspec/specs/ingestion/spec.md, MOD-16.
	Publish(ctx context.Context, subject, msgID string, data []byte) (seq uint64, err error)
	// Consume runs h for every message of spec, one at a time, until ctx ends.
	// It returns after the durable consumer exists and the loop is started, or with the error that prevented it.
	Consume(ctx context.Context, spec ConsumerSpec, h Handler) error
}

// ConsumerSpec describes the durable consumer of one handler.
// See openspec/specs/event-bus/spec.md, IF-8.
type ConsumerSpec struct {
	Name       string        // durable consumer name = handler name, [a-z0-9_-]+
	Subject    string        // filter subject, starts with "aegis."
	AckWait    time.Duration // 0 means 30 s
	MaxDeliver int           // 0 means 20
}

// Handler processes one message. A nil result is acknowledged; an error is retried.
// See openspec/specs/event-bus/spec.md, IF-10 and IF-11.
type Handler func(ctx context.Context, m Message) error

// Message is one delivered event.
type Message interface {
	// Subject is the subject the event was published on.
	Subject() string
	// Data is the event payload.
	Data() []byte
	Seq() uint64          // stream sequence in AEGIS, used as the event id
	NumDelivered() uint64 // 1 on the first delivery
	// InProgress tells the server that work continues and restarts the ack wait.
	// See openspec/specs/event-bus/spec.md, IF-13.
	InProgress(ctx context.Context) error
}
