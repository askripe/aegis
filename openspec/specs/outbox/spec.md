# outbox Specification

## Purpose

Define how messages decided by a committed store write are published at least once with a fixed message id, so that a crash between the write and the publication does not lose them.

## Requirements

### Requirement: OBX-1 — Outbox entry

An outbox entry written by an ordered procedure SHALL be stored at `<kind>.<id>` in KV bucket `aegis_outbox` with create-or-keep as `{"subject","msg_id","data","guard","created_at","state":"staged"}`. `created_at` SHALL be the RFC 3339 UTC time with milliseconds taken by the runtime when the entry is first created; when `data` is a JSON object the runtime SHALL add member `created_at` with the same value to it before the write (`PRC-9`), so that a kept entry carries the time of its first creation. `guard` SHALL be null or `{"store":"data","key","member","equals"}`. `state` SHALL be one of `staged`, `ready` or `orphaned`.

#### Scenario: Entry exists on redelivery

- **GIVEN** entry K exists in `aegis_outbox`
- **WHEN** a redelivered procedure writes outbox key K
- **THEN** the existing entry SHALL be kept unchanged and the step SHALL succeed

#### Scenario: Creation time is stable

- **GIVEN** entry K was first created at 10:00:00.000 with `data.created_at` 10:00:00.000
- **WHEN** a redelivered run at 10:01 writes K again
- **THEN** the stored and later published `data.created_at` SHALL remain 10:00:00.000

### Requirement: OBX-2 — Publication with fixed message id

The relay SHALL publish an entry's `data` on its `subject` with `Nats-Msg-Id` equal to its `msg_id`, wait for acknowledgement (`IF-6`), and only then remove the entry: an outbox key by revision-conditioned delete (`STR-2`); a process `pending` item by the item-id removal of `EFR-8`.

#### Scenario: Acknowledgement lost

- **GIVEN** entry K was published and the acknowledgement was lost
- **WHEN** the relay retries K
- **THEN** it SHALL publish the same message id again

### Requirement: OBX-3 — Guard evaluation and orphaning

The relay SHALL publish an entry in state `ready` without evaluating its guard. For an entry in state `staged` it SHALL read `guard.key` before each attempt and publish only if the stored JSON object's `guard.member` equals `guard.equals`; a `staged` entry with a null guard SHALL be treated as having a false guard. A `staged` entry with a false guard younger than `outbox.orphan_after` (default 900 s, at least 600 s, `IF-18`) SHALL be retried; an older one SHALL be rewritten with `state: orphaned` by revision-conditioned update and SHALL NOT be published. A `ready` entry SHALL never be orphaned.

#### Scenario: Issue never attached

- **GIVEN** a `staged` entry for ticket T whose link never received T
- **WHEN** `orphan_after` has passed since `created_at`
- **THEN** the entry SHALL become `orphaned` and no event SHALL be published

#### Scenario: Link re-ticketed before the relay runs

- **GIVEN** entry `ticket_created.T1` is `ready` and the link now carries T2
- **WHEN** the relay processes the entry
- **THEN** it SHALL publish the T1 event

### Requirement: OBX-4 — Ready marking and post-commit flush

Change: HTTP-triggered procedures no longer exist in v2 (`PRC-18`); the flush happens in the host that ran the procedure.

When an ordered procedure run in a host that wrote outbox entries succeeds, the host SHALL update each entry from `staged` to `ready` by revision-conditioned update and attempt to publish them before acknowledging the delivery. A marking or flush failure SHALL be logged WARN `outbox flush deferred` and SHALL NOT fail the run; the entry is then published by the sweep under `OBX-3`.

#### Scenario: Host dies after commit

- **GIVEN** host A marked entry K `ready` and died before publishing
- **WHEN** the sweep runs on host B
- **THEN** K SHALL be published with its fixed message id

### Requirement: OBX-5 — Sweep

Change: the sweep runs on exactly one host at a time under a lease, instead of once per core instance; lease expiry and the orphan age are judged against server time (`STR-5`).

The sweep SHALL run every 30 s on the host holding key `outbox-sweep` in `aegis_locks`, acquired, renewed and self-fenced as in `SCH-2` (lease 45 s, renewal 15 s, stop after two-thirds of the lease, 30 s, by the holder's monotonic clock since the last successful renewal request was sent); another host SHALL judge the lease expired only by the server timestamp of its latest revision plus 45 s (`STR-5`). The age of a `staged` entry against `outbox.orphan_after` (`OBX-3`) SHALL be judged by the server timestamp of the entry's revision (a `staged` entry is not updated after its creation, so that revision is its creation), not by `created_at`, which is the writing host's clock and stays a payload field only. It SHALL list `aegis_outbox` keys and process entries under `OBX-2` and `OBX-3`. If an entry cannot be read, decoded or processed, the sweep SHALL return the error and end that pass without processing later entries. A later tick MAY try again. All its writes SHALL be revision-conditioned. Two hosts sweeping during a handover SHALL be harmless: publication is deduplicated by message id and deletion is revision-conditioned. The relay of process `pending` items (`EFR-8`) SHALL remain with the host handling each delivery and SHALL NOT need the lease.

#### Scenario: Sweep handover

- **GIVEN** host A holds `outbox-sweep` and stops
- **WHEN** host B acquires it
- **THEN** B SHALL sweep within 30 s and a `ready` entry SHALL be published once

#### Scenario: Skewed host clock and orphan age

- **GIVEN** host A, whose clock runs 20 min ahead, created `staged` entry K 5 min ago by server time with `orphan_after` 900 s
- **WHEN** host B sweeps
- **THEN** K SHALL be retried and SHALL NOT be orphaned

### Requirement: OBX-6 — Delivery semantics

Outbox publication SHALL be at-least-once. Within the stream duplicate window the stream SHALL suppress repeats (`IF-7`); beyond it consumers SHALL rely on their own idempotency (`EFR-5`, `EFR-12`, `EFR-13`, `EFC-7`).

#### Scenario: Republication after the window

- **GIVEN** entry K was published at time t and not removed
- **WHEN** K is published again at t + 3 min
- **THEN** a second stream message MAY exist and the consumer SHALL not repeat its effect

### Requirement: OBX-7 — Retention

Bucket `aegis_outbox` SHALL be file-backed with history 1 and a seven-day TTL; orphaned entries SHALL expire by TTL.

#### Scenario: Orphan expires

- **GIVEN** an entry became `orphaned` and was last written at t
- **WHEN** t + 7 days have passed
- **THEN** it SHALL no longer be readable

### Requirement: OBX-8 — Outbox outcome records

The relay SHALL log INFO `outbox published` with `key` or `pid`, `subject` and `msg_id`, WARN `outbox orphaned` with `key` and `age_s`, and WARN `outbox flush deferred` with the cause text.

#### Scenario: Orphan is logged

- **GIVEN** a `staged` entry older than `orphan_after` with a false guard
- **WHEN** the relay orphans it
- **THEN** one WARN `outbox orphaned` record SHALL be emitted

### Requirement: OBX-9 — Trace context kept in outbox entries

An outbox entry SHALL store the `traceparent` and `tracestate` of the span that staged it, and every publication of the entry (post-commit flush `OBX-4` or sweep `OBX-5`) SHALL set them as NATS headers (`IF-25`), so that a message published late by another host stays in the trace of the run that produced it.

#### Scenario: Sweep publishes on another host

- **GIVEN** host A staged entry K while handling a message of trace T and died before publishing
- **WHEN** host B's sweep publishes K
- **THEN** the published message SHALL carry a `traceparent` with trace T
