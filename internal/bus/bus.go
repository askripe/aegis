// Package bus defines event-bus contracts. The legacy Bus remains source
// compatible; V2 adds duplicate-aware, header-bearing publication and stream
// saturation inputs without requiring a telemetry package.
package bus

import (
	"context"
	"errors"
	"strings"
	"time"
)

var (
	// ErrStreamFull identifies a discard-new rejection caused by a stream limit.
	ErrStreamFull = errors.New("bus: stream full")

	// ErrTerminate is the terminal outcome a handler returns when it has
	// already settled its delivery itself (for example after publishing its
	// own dead letter): the consumer loop acknowledges the message
	// terminally (AckTerm) and counts the term outcome, never a plain
	// acknowledgement with the message's own id and never a redelivery.
	ErrTerminate = errors.New("bus: delivery settled by the handler; acknowledge terminally")
)

// Bus publishes events and runs consumers.
type Bus interface {
	// Publish persists data on subject and returns its stream sequence. msgID is
	// the de-duplication identity.
	Publish(ctx context.Context, subject, msgID string, data []byte) (seq uint64, err error)
	// Consume runs h for every message of spec until ctx ends.
	Consume(ctx context.Context, spec ConsumerSpec, h Handler) error
}

// V2 is the extended NATS bus. PublishMessage exposes the server's duplicate
// flag and trace headers; Saturation feeds the 70-percent stream alert.
type V2 interface {
	Bus
	PublishMessage(ctx context.Context, publication Publication) (PublishResult, error)
	Saturation(ctx context.Context) (Saturation, error)
}

type StreamPublisher interface {
	PublishMessage(context.Context, Publication) (PublishResult, error)
	StreamHead(context.Context) (StreamHead, error)
	StoredMessage(context.Context, uint64) (StoredMessage, bool, error)
}

type StreamHead struct {
	Name         string
	Created      time.Time
	LastSequence uint64
}

type StoredMessage struct {
	Subject string
	MsgID   string
	Data    []byte
}

// Publication is one acknowledged bus publication. Trace is optional: when it
// is zero, the publisher uses trace context from ctx or starts a new trace.
// Headers may carry additional application headers but cannot override
// Nats-Msg-Id, traceparent, or tracestate.
type Publication struct {
	Subject              string
	MsgID                string
	Data                 []byte
	Headers              map[string]string
	Trace                TraceContext
	ExpectedLastSequence *uint64
}

func IsPublishConditionHeader(name string) bool {
	return strings.HasPrefix(strings.ToLower(name), "nats-expected-")
}

// PublishResult is the JetStream PubAck needed by ingress and redelivery-safe
// publishers. Duplicate publications retain the first message and its headers.
type PublishResult struct {
	Sequence  uint64
	Duplicate bool
}

// Saturation is the current stream occupancy and alert decision.
type Saturation struct {
	Bytes          uint64
	MaxBytes       int64
	Messages       uint64
	Ratio          float64
	AboveThreshold bool
}

// StreamAlertThreshold is the IF-14 saturation alert boundary.
const StreamAlertThreshold = 0.70

// ConsumerSpec describes the durable consumer of one handler. Zero values keep
// the v1 ordered-procedure behavior.
type ConsumerSpec struct {
	Name       string
	Subject    string
	AckWait    time.Duration // 0 means 30 s
	MaxDeliver int           // 0 means 20

	// MaxAckPending defaults to 1, or Concurrency when Concurrency > 1.
	MaxAckPending int
	// Concurrency starts independent workers on one shared durable consumer.
	Concurrency int
	// NakDelay enables delayed negative acknowledgement on retryable failure.
	// Zero leaves procedure/process deliveries unsettled until AckWait.
	NakDelay time.Duration
	// Heartbeat sends InProgress every AckWait/3 while a handler is running.
	Heartbeat bool
	// StartSequence is the MIG-6 takeover exception. On first creation it uses
	// DeliverByStartSequence rather than DeliverNew.
	StartSequence uint64
	// DeadLetterSubject is empty for procedures and set for process consumers.
	DeadLetterSubject string
	// OnExhausted runs after terminal acknowledgement for integrations such as
	// the effector advisory bridge. The default only logs "message abandoned".
	OnExhausted func(ctx context.Context, m Message, cause error)
}

// Handler processes one message. A nil result is acknowledged; an error is retried.
type Handler func(ctx context.Context, m Message) error

// Message is one delivered event.
type Message interface {
	Subject() string
	Data() []byte
	Seq() uint64
	NumDelivered() uint64
	// InProgress resets the acknowledgement wait for the current delivery.
	InProgress(ctx context.Context) error
}

// TracedMessage exposes the unmodified W3C headers of a delivery. Invalid or
// absent values are handled normally and replaced with a new handling trace.
type TracedMessage interface {
	Message
	TraceContext() TraceContext
}

// TraceFromMessage extracts trace context without requiring telemetry code.
func TraceFromMessage(m Message) TraceContext {
	if traced, ok := m.(TracedMessage); ok {
		return traced.TraceContext()
	}
	return TraceContext{}
}
