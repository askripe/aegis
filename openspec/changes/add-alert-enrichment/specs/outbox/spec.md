# outbox Specification

## Purpose

Define how messages decided by a committed store write are published at least once with a fixed message id, so that a crash between the write and the publication does not lose them.

## ADDED Requirements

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

When an ordered procedure run that wrote outbox entries succeeds, the runtime SHALL update each of those entries from `staged` to `ready` by revision-conditioned update and attempt to publish them before acknowledging the delivery or, for an HTTP-triggered procedure, before returning the HTTP response. A marking or flush failure SHALL be logged WARN `outbox flush deferred` and SHALL NOT fail the run; the entry is then published by the relay under `OBX-3`.

#### Scenario: Publish fails after commit

- **GIVEN** a successful run marked entry K `ready`
- **WHEN** the post-commit publish times out
- **THEN** the delivery SHALL be acknowledged and the relay SHALL publish K later

### Requirement: OBX-5 — Sweep

The relay SHALL watch `aegis_outbox` and SHALL every 30 s scan `aegis_proc` for records whose `pending` is non-empty and whose last update is older than 60 s, flushing them under `EFR-8`. The scan SHALL list keys through the KV bucket directly; key listing is not part of the Store contract (`STR-1`…`STR-3`), and every write the sweep performs SHALL still be revision-conditioned.

#### Scenario: Process idle after crash

- **GIVEN** a process committed pending commands and crashed, and no further event will arrive
- **WHEN** 60 s have passed
- **THEN** the relay SHALL publish its pending commands

#### Scenario: Sweep races a worker

- **GIVEN** the sweep read record P at revision 9 with pending item `5.0` and a worker then committed revision 10
- **WHEN** the sweep tries to remove item `5.0` after publishing it
- **THEN** the removal SHALL fail on revision, be retried on revision 10 and remove only item `5.0`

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
