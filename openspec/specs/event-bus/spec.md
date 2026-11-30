# Event Bus Specification

## Purpose

Define acknowledged publication, message identity and durable consumer delivery behaviour.

## Requirements

### Requirement: MOD-17 — Event sequence identifier

The id of a persisted event SHALL be its sequence in the stream named by `nats.stream`. Publish SHALL return that sequence and delivery SHALL expose the same value to the consumer.

#### Scenario: Published event is delivered

- **WHEN** an event is acknowledged with sequence N and later delivered
- **THEN** the publisher result and consumer message id SHALL both expose N

### Requirement: IF-6 — Acknowledged publish

Publish SHALL wait for a JetStream acknowledgement and return the acknowledged stream sequence. It SHALL NOT report success before acknowledgement.

#### Scenario: Publish succeeds

- **WHEN** JetStream acknowledges a published event
- **THEN** Publish SHALL return its sequence

### Requirement: IF-7 — Message-id deduplication

Re-publishing within the duplicate window with the same message id SHALL create no second stream message and SHALL return the first message's sequence.

#### Scenario: Duplicate message id

- **GIVEN** a message id has already been acknowledged
- **WHEN** the same id is published again inside the duplicate window
- **THEN** the stream SHALL retain one message and return the original sequence

### Requirement: IF-8 — Durable consumer settings

A procedure bus consumer SHALL be durable, use explicit acknowledgement, `MaxAckPending` 1, a 30-second acknowledgement wait, maximum 20 deliveries and deliver-new policy on first creation.

#### Scenario: New procedure consumer

- **WHEN** the core creates a consumer for a bus-triggered procedure
- **THEN** it SHALL use the required durable settings and the procedure name

### Requirement: IF-9 — Serial ordered handling

One durable consumer SHALL invoke at most one handler call at a time and SHALL preserve its delivery order.

#### Scenario: Two pending messages

- **WHEN** two messages are pending for one consumer
- **THEN** the second SHALL not be handled before the first handler call finishes

### Requirement: IF-10 — Acknowledge success

A handler result of success SHALL cause the delivered message to be acknowledged.

#### Scenario: Handler returns nil

- **WHEN** the handler completes successfully
- **THEN** the consumer SHALL acknowledge that delivery

### Requirement: IF-11 — Retry failed delivery

A failed handler call before maximum delivery SHALL neither acknowledge nor explicitly NAK the message. The message SHALL become eligible for redelivery after `AckWait`, and the failure SHALL be logged.

#### Scenario: First delivery fails

- **WHEN** a handler returns an error before its last permitted delivery
- **THEN** the message SHALL remain unacknowledged and be redelivered after the acknowledgement wait

### Requirement: IF-12 — Abandon exhausted delivery

When a failed message reaches `MaxDeliver`, the consumer SHALL terminate it, emit the abandonment error record and SHALL NOT publish it to a dead-letter subject.

#### Scenario: Last delivery fails

- **WHEN** the twentieth permitted delivery fails
- **THEN** the consumer SHALL call terminal acknowledgement and log `message abandoned`

### Requirement: IF-13 — Acknowledgement progress

`InProgress` SHALL reset the acknowledgement wait for the current delivery and SHALL report an error if the progress acknowledgement fails.

#### Scenario: Long external operation

- **WHEN** a bus handler is about to make a bounded external call
- **THEN** it MAY extend the current delivery by successfully sending `InProgress`

### Requirement: IF-24 — Consumer loop lifecycle

The consumer loop SHALL handle pull failures, missing metadata, acknowledgement failures, terminal failures and stop cancellation with the defined terminal actions and structured records. A failure caused by core stop SHALL leave the message for later redelivery without logging it as a handler failure.

#### Scenario: Core stops during a handler call

- **WHEN** the handler ends because the consumer context is stopping
- **THEN** the loop SHALL not acknowledge the message and SHALL not write a redelivery-failure record
