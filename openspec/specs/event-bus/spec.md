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

A procedure bus consumer SHALL be durable, use explicit acknowledgement, `MaxAckPending` 1, a 30-second acknowledgement wait, maximum 20 deliveries and deliver-new policy on first creation. Process consumers SHALL use the settings of `EFR-19` and effector consumers those of `EFC-5`; all consumers SHALL be created on the stream named by `nats.stream`.

#### Scenario: New procedure consumer

- **WHEN** the core creates a consumer for a bus-triggered procedure
- **THEN** it SHALL use the required durable settings and the procedure name

#### Scenario: New effector consumer

- **GIVEN** effector operation `metrics.query` is configured
- **WHEN** the core creates consumer `eff-metrics-query`
- **THEN** it SHALL use the `EFC-5` settings rather than `MaxAckPending` 1

### Requirement: IF-9 — Serial ordered handling

One procedure consumer SHALL invoke at most one handler call at a time and SHALL preserve its delivery order. Process consumers SHALL instead be serialized per process id under `EFR-7` and `EFR-17`, and effector consumers SHALL run up to their configured concurrency under `EFC-5` without an ordering guarantee.

#### Scenario: Two pending messages

- **WHEN** two messages are pending for one procedure consumer
- **THEN** the second SHALL not be handled before the first handler call finishes

#### Scenario: Effector with concurrency 4

- **GIVEN** effector operation `grafana.render_panel` is configured with concurrency 4
- **WHEN** six commands are pending for `eff-grafana-render_panel`
- **THEN** up to four handler calls MAY run at the same time and completion order MAY differ from delivery order

### Requirement: IF-10 — Acknowledge success

A handler result of success SHALL cause the delivered message to be acknowledged.

#### Scenario: Handler returns nil

- **WHEN** the handler completes successfully
- **THEN** the consumer SHALL acknowledge that delivery

### Requirement: IF-11 — Retry failed delivery

A failed handler call of a procedure or process consumer before maximum delivery SHALL neither acknowledge nor explicitly NAK the message, except for the revision-conflict delay of `EFR-7`. The message SHALL become eligible for redelivery after `AckWait`, and the failure SHALL be logged. Effector consumers SHALL instead negatively acknowledge with delay under `EFC-8`.

#### Scenario: First delivery fails

- **WHEN** a procedure handler returns an error before its last permitted delivery
- **THEN** the message SHALL remain unacknowledged and be redelivered after the acknowledgement wait

#### Scenario: Effector transient failure

- **GIVEN** effector attempt 1 of 5 with backoff 2 s
- **WHEN** the attempt fails with class `transient`
- **THEN** the effector SHALL negatively acknowledge with a 2 s delay and publish no result

### Requirement: IF-12 — Abandon exhausted delivery

When a failed message of a procedure consumer reaches `MaxDeliver`, the consumer SHALL terminate it, emit the abandonment error record and SHALL NOT publish it to a dead-letter subject. A process consumer SHALL terminate it, emit the same record and publish a dead letter under `EFR-19`. Effector commands that reach `MaxDeliver` SHALL be finished with status `exhausted` by the advisory bridge under `SCH-6` and `EFC-9`.

#### Scenario: Last delivery fails

- **WHEN** the twentieth permitted delivery of a procedure consumer fails
- **THEN** the consumer SHALL call terminal acknowledgement and log `message abandoned`

#### Scenario: Effector never returned an outcome

- **GIVEN** the handler of command C never returned an outcome
- **WHEN** delivery `max_attempts` + 2 of C is not acknowledged
- **THEN** the bridge SHALL publish one `exhausted` result and one message on `aegis.dlq.<target>.<op>`

### Requirement: IF-13 — Acknowledgement progress

`InProgress` SHALL reset the acknowledgement wait for the current delivery and SHALL report an error if the progress acknowledgement fails. Effector consumers SHALL use it as the heartbeat required by `EFC-5`.

#### Scenario: Long external operation

- **WHEN** a bus handler is about to make a bounded external call
- **THEN** it MAY extend the current delivery by successfully sending `InProgress`

#### Scenario: Effector attempt longer than a third of AckWait

- **GIVEN** an effector attempt with `AckWait` 30 s is still running after 10 s
- **WHEN** the heartbeat interval elapses
- **THEN** the effector SHALL send `InProgress` for that delivery

### Requirement: IF-24 — Consumer loop lifecycle

The consumer loop SHALL handle pull failures, missing metadata, acknowledgement failures, terminal failures and stop cancellation with the defined terminal actions and structured records. A failure caused by core stop SHALL leave the message for later redelivery without logging it as a handler failure.

#### Scenario: Core stops during a handler call

- **WHEN** the handler ends because the consumer context is stopping
- **THEN** the loop SHALL not acknowledge the message and SHALL not write a redelivery-failure record
