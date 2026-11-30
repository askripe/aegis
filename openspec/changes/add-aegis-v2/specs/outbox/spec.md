# outbox Specification (delta against add-alert-enrichment)

## MODIFIED Requirements

### Requirement: OBX-4 — Ready marking and post-commit flush

Change: HTTP-triggered procedures no longer exist in v2 (`PRC-18`); the flush happens in the host that ran the procedure.

When an ordered procedure run in a host that wrote outbox entries succeeds, the host SHALL update each entry from `staged` to `ready` by revision-conditioned update and attempt to publish them before acknowledging the delivery. A marking or flush failure SHALL be logged WARN `outbox flush deferred` and SHALL NOT fail the run; the entry is then published by the sweep under `OBX-3`.

#### Scenario: Host dies after commit

- **GIVEN** host A marked entry K `ready` and died before publishing
- **WHEN** the sweep runs on host B
- **THEN** K SHALL be published with its fixed message id

### Requirement: OBX-5 — Sweep

Change: the sweep runs on exactly one host at a time under a lease, instead of once per core instance; lease expiry and the orphan age are judged against server time (`STR-5`).

The sweep SHALL run every 30 s on the host holding key `outbox-sweep` in `aegis_locks`, acquired, renewed and self-fenced as in `SCH-2` (lease 45 s, renewal 15 s, stop after two-thirds of the lease, 30 s, by the holder's monotonic clock since the last successful renewal request was sent); another host SHALL judge the lease expired only by the server timestamp of its latest revision plus 45 s (`STR-5`). The age of a `staged` entry against `outbox.orphan_after` (`OBX-3`) SHALL be judged by the server timestamp of the entry's revision (a `staged` entry is not updated after its creation, so that revision is its creation), not by `created_at`, which is the writing host's clock and stays a payload field only. It SHALL list `aegis_outbox` keys and process each entry under `OBX-2` and `OBX-3`; all its writes SHALL be revision-conditioned. Two hosts sweeping during a handover SHALL be harmless: publication is deduplicated by message id and deletion is revision-conditioned. The relay of process `pending` items (`EFR-8`) SHALL remain with the host handling each delivery and SHALL NOT need the lease.

#### Scenario: Sweep handover

- **GIVEN** host A holds `outbox-sweep` and stops
- **WHEN** host B acquires it
- **THEN** B SHALL sweep within 30 s and a `ready` entry SHALL be published once

#### Scenario: Skewed host clock and orphan age

- **GIVEN** host A, whose clock runs 20 min ahead, created `staged` entry K 5 min ago by server time with `orphan_after` 900 s
- **WHEN** host B sweeps
- **THEN** K SHALL be retried and SHALL NOT be orphaned

## ADDED Requirements

### Requirement: OBX-9 — Trace context kept in outbox entries

An outbox entry SHALL store the `traceparent` and `tracestate` of the span that staged it, and every publication of the entry (post-commit flush `OBX-4` or sweep `OBX-5`) SHALL set them as NATS headers (`IF-25`), so that a message published late by another host stays in the trace of the run that produced it.

#### Scenario: Sweep publishes on another host

- **GIVEN** host A staged entry K while handling a message of trace T and died before publishing
- **WHEN** host B's sweep publishes K
- **THEN** the published message SHALL carry a `traceparent` with trace T

