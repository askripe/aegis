# aegis OpenSpec project

## Purpose

aegis is a proof-of-concept event-processing core for Alertmanager and YouTrack integration. It persists incoming Alertmanager webhooks, emits alert events, groups alerts into episodes, creates or updates YouTrack tickets and closes links from the reverse YouTrack channel.

This OpenSpec tree is the normative v1 description of the behaviour implemented by the checked-out repository. It is maintained manually; the migration does not install or execute OpenSpec tooling.

## Product boundary

The v1 product boundary includes:

- the `aegis` process and its HTTP endpoints;
- NATS JetStream and KV behaviour exposed through the core interfaces;
- the procedure and module language implemented by the loader, CEL environment and runner;
- the four active procedures and two active modules under `procedures/now/`;
- the YouTrack HTTP client used by the ticketing procedure;
- observable startup, shutdown, retry, logging and error behaviour.

The boundary does not include:

- Alertmanager itself;
- NATS server implementation or administration beyond the stores, stream and consumers required by aegis;
- the external YouTrack workflow that sends the reverse callback;
- ingress-controller implementation;
- deferred procedures under `procedures/later/`;
- historical development plans, decisions and review records.

## Authority

1. `openspec/specs/*/spec.md` defines required v1 behaviour.
2. Production Go and `procedures/now/` are the actual implementation.
3. Adjacent `design.md` files explain that implementation and are non-normative.
4. `docs/v1/` explains and operationalizes v1 without adding requirements.
5. Pre-v1 development history is archived outside the current repository and is never required to interpret v1.

A disagreement is recorded as a `GAP-*` entry in `docs/v1/traceability.md`; neither code nor prose silently overrides a requirement.

## Glossary

| Term | Meaning |
|---|---|
| record | Immutable persisted representation of one accepted Alertmanager webhook |
| alert event | `aegis.alert` event selecting one alert inside a record |
| alert identity | Lowercase SHA-256 of the alert's `alertname` |
| link | Mutable state for one alert identity, keyed by `link.<hash>` |
| episode | Decimal event sequence that identifies one open interval of a link |
| membership | Immutable record that associates one record alert with an episode |
| ticket index | Mapping from a readable YouTrack issue id to its link key |
| procedure | YAML-defined bus-triggered or HTTP-triggered ordered workflow |
| module | YAML-defined reusable named checks and actions used by procedures |
| current procedure | A procedure or module under `procedures/now/` |
| reverse channel | YouTrack callback and synthetic-resolution path that closes an open ticketed link |

## Specification conventions

- Each capability has one `spec.md` containing `## Purpose` and `## Requirements`.
- Each requirement heading has the form `### Requirement: <id> — <title>`.
- Every requirement has at least one `#### Scenario:` section with testable GIVEN/WHEN/THEN statements.
- `SHALL` and `MUST` are mandatory. `SHOULD` is used only when a documented exception is valid. `MAY` is optional behaviour.
- A requirement states observable behaviour, inputs, outputs, constraints or error handling. Package names, libraries and internal algorithms belong in `design.md`.
- Cross-capability behaviour is defined once by its owning identifier and linked by other capabilities.
- Exact stored values, subjects, paths, message identifiers and log fields are normative when downstream systems or tests rely on them.

## Identifier policy

The following existing families retain their established meaning where current:

- `MOD-1`…`MOD-22`
- `IF-1`…`IF-24`
- `LNK-1`…`LNK-18`
- `YT-1`…`YT-19`
- `RV-1`…`RV-28`

The current procedure-runtime requirements use `PRC-1`…`PRC-20`.

The following identifiers are retired or rejected and MUST NOT be reused:

- `LNK-17`
- `YT-17`
- `RV-24`
- provisional `PRC-21`
- provisional `PRC-22`

Verification identifiers such as `BC-*`, `LT-*`, `BT-*`, `RB-*` and `CB-*` identify evidence, not requirements.

## Capabilities

| Capability | Responsibility |
|---|---|
| [ingestion](specs/ingestion/spec.md) | Alertmanager request, record and alert-event contract |
| [storage](specs/storage/spec.md) | Persistent record/data store guarantees |
| [event-bus](specs/event-bus/spec.md) | Event publication and durable delivery lifecycle |
| [procedure-runtime](specs/procedure-runtime/spec.md) | Procedure/module format, CEL and execution semantics |
| [linking](specs/linking/spec.md) | Alert identity, episode, membership and link event |
| [ticketing](specs/ticketing/spec.md) | YouTrack creation, comment, index and poll behaviour |
| [reverse-channel](specs/reverse-channel/spec.md) | Reverse callback and link closure |
| [process-lifecycle](specs/process-lifecycle/spec.md) | Configuration, composition, readiness, logging and termination |
