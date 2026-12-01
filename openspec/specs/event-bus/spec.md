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

Re-publishing within the stream duplicate window with the same message id SHALL create no second stream message and SHALL return the first message's sequence with the duplicate flag set. Recheck requests on `aegis.effect.recheck.<target>` SHALL use message id `recheck:<cmd_id>` (`RCN-14`, `EFC-19`), so a repeated request inside the window is one message. Every role that creates the stream SHALL create it with `nats.duplicate_window` (2–60 min, default 10 min). For a pre-created stream, the NATS platform settings SHALL match that configured value. The actual JetStream window is the effective ingress window and SHALL equal `ingress.dedup_window` (`ING-5`, `IF-14`).

The alert fan-out guarantee across that window is defined by `ING-9` and `MOD-20`. An ingress notification newly stored after that window starts a separate delivery.

#### Scenario: Retry after 5 minutes

- **GIVEN** hook message id `in:am:abc…` was acknowledged 5 min ago
- **WHEN** the same id is published again
- **THEN** the stream SHALL retain one message and the acknowledgement SHALL report a duplicate

#### Scenario: Host creates the stream first

- **GIVEN** a fresh installation where a host starts before ingress with default configuration
- **WHEN** the host creates the stream
- **THEN** its duplicate window SHALL be 10 min and ingress SHALL start against it

#### Scenario: Duplicate message id

- **GIVEN** a message id has already been acknowledged
- **WHEN** the same id is published again inside the duplicate window
- **THEN** the stream SHALL retain one message and return the original sequence

### Requirement: IF-8 — Durable consumer settings

Change (enrichment version): consumers are shared by all instances of a role; creation is idempotent across instances.

A procedure bus consumer SHALL be durable, use explicit acknowledgement, `MaxAckPending` 1, a 30-second acknowledgement wait, maximum 20 deliveries and deliver-new policy on first creation (`MIG-6` excepted). Process, stage and effector consumers SHALL use `EFR-19`, `ING-9` and `EFC-5`, and the recheck consumer `eff-<target>-recheck` on `aegis.effect.recheck.<target>` SHALL use `EFC-19`; all consumers SHALL be created on the stream named by `nats.stream`. Every durable consumer SHALL be shared by all instances that consume it; any instance MAY create it, and creation by several instances at once SHALL converge to one consumer. No consumer SHALL exist for registry liveness: heartbeats are KV writes only (`REG-5`), no heartbeat or registry message SHALL be published on `aegis.>`, and liveness readers SHALL use a KV watch (`REG-5`, `REG-10`).

#### Scenario: Two hosts create one consumer

- **WHEN** two hosts create `proc-closure` at once
- **THEN** one consumer SHALL exist and both SHALL fetch from it

#### Scenario: Heartbeats stay off the stream

- **GIVEN** five hosts and effectors heartbeating every 10 s
- **WHEN** one hour passes with no hooks
- **THEN** the stream named by `nats.stream` SHALL hold no new message caused by heartbeats

#### Scenario: New procedure consumer

- **WHEN** a host creates a consumer for a bus-triggered procedure
- **THEN** it SHALL use the required durable settings and the procedure name

### Requirement: IF-9 — Serial ordered handling

Change (enrichment version): serial handling of an ordered procedure holds across all hosts because `MaxAckPending` 1 is consumer-wide.

An ordered procedure's consumer SHALL deliver at most one unacknowledged message at a time across all host instances and SHALL preserve its delivery order, except after an `AckWait` redelivery. Process consumers SHALL instead be serialized per process id by revision CAS under `EFR-7` and `EFR-17`; process, stage and effector consumers MAY have several deliveries in flight across instances and SHALL NOT rely on order.

#### Scenario: Ordered procedure on two hosts

- **GIVEN** hosts A and B load ordered procedure `linking` during migration
- **WHEN** two `aegis.alert` events are pending
- **THEN** the second SHALL be delivered only after the first is acknowledged or its `AckWait` expired

#### Scenario: Two pending messages

- **WHEN** two messages are pending for one ordered procedure consumer
- **THEN** the second SHALL not be delivered before the first is acknowledged or its `AckWait` expired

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

When a failed message of a procedure consumer reaches `MaxDeliver`, the consumer SHALL terminate it, emit the abandonment error record and SHALL NOT publish it to a dead-letter subject. A process consumer SHALL publish a dead letter under `EFR-19` before terminal acknowledgement. A failed dead-letter publication SHALL leave the delivery unsettled. The advisory bridge owns exhausted effector deliveries (`SCH-6`, `EFC-9`), including hand-back for an already-sent write before issuing a terminal result.

#### Scenario: Last delivery fails

- **WHEN** the twentieth permitted delivery of a procedure consumer fails
- **THEN** the consumer SHALL call terminal acknowledgement and log `message abandoned`

#### Scenario: Effector never returned an outcome

- **GIVEN** the handler of command C never returned an outcome and no `sent` or `done` record exists
- **WHEN** the last delivery of C at the `MaxDeliver` configured by `EFC-5` is not acknowledged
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

The consumer loop SHALL handle pull failures, missing metadata, acknowledgement failures, terminal failures and stop cancellation with structured records. A delivery whose metadata cannot be read SHALL be terminated without running its handler. An acknowledgement failure SHALL be logged. The boundaries for startup and later pull failures follow `IF-15`, `IF-22`, `HST-6` and `EFC-16`. A failure caused by core stop SHALL leave the message for later redelivery without logging it as a handler failure.

#### Scenario: Core stops during a handler call

- **WHEN** the handler ends because the consumer context is stopping
- **THEN** the loop SHALL not acknowledge the message and SHALL not write a redelivery-failure record

### Requirement: IF-25 — Trace context headers on every bus message

Every message published on the stream named by `nats.stream` (hook messages `ING-13`, alert and other domain events, process signals, effector commands, results, waiting signals, timer events, outbox entries `OBX-9`, synthetic resolutions `ING-10`) SHALL carry the W3C trace context in the NATS headers `traceparent` and, when present, `tracestate`. The publisher SHALL set them from the span that caused the publication, so that one hook path from ingress through modules to effectors and back forms one trace. A consumer SHALL extract the context from the delivered message and SHALL make its handling span a child of it; a message without a valid `traceparent` (for example a v1 message before `MIG-7`) SHALL be handled normally and SHALL start a new trace. Trace headers SHALL NOT be part of any message id, deduplication key or CAS decision.

#### Scenario: Command carries the caller's trace

- **GIVEN** a ticket process handles an `aegis.link` message whose `traceparent` names trace T
- **WHEN** it emits the `create_issue` command to the YouTrack effector
- **THEN** the command message SHALL carry a `traceparent` with trace T and the effector's result SHALL carry trace T too

#### Scenario: Timer event continues the trace

- **GIVEN** a process armed a timer while handling a message of trace T
- **WHEN** the scheduler publishes the timer event
- **THEN** the timer event SHALL carry a `traceparent` with trace T

#### Scenario: v1 message without headers

- **GIVEN** a v1 `aegis.alert` message without `traceparent` delivered at cutover
- **WHEN** a v2 consumer handles it
- **THEN** it SHALL be processed as usual and SHALL start a new trace
