# Event Bus Specification (delta against v1 and add-alert-enrichment)

## MODIFIED Requirements

### Requirement: IF-7 — Message-id deduplication

Change (v1): the duplicate window is configured as `nats.duplicate_window` (default 10 min), read by every role, instead of the fixed 2 min in `internal/natsx/ensure.go`, because ingress deduplicates hook retries across replicas by message id (`ING-5`).

Re-publishing within the stream duplicate window with the same message id SHALL create no second stream message and SHALL return the first message's sequence with the duplicate flag set. Recheck requests on `aegis.effect.recheck.<target>` SHALL use message id `recheck:<cmd_id>` (`RCN-14`, `EFC-19`), so a repeated request inside the window is one message. Every role that creates the stream SHALL create it with duplicate window `nats.duplicate_window` (2–60 min, default 10 min); on the existing stream the duplicate window is set by the values of the NATS platform component, which SHALL equal `nats.duplicate_window` (`IF-14`, `MIG-3` step 3); `ingress.dedup_window` SHALL be less than or equal to it (`ING-5`).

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

## ADDED Requirements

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

