# aegis v1 specification index

> This is the primary English version. Russian translation: [spec.ru.md](spec.ru.md).

## 1. Normative source

Normative v1 behaviour exists only in [`openspec/specs/`](../../openspec/specs/). Each capability directory contains `spec.md` with requirements and verifiable scenarios, and `design.md` with a non-normative explanation of the current implementation.

This file is a navigation aid and does not repeat requirement wording. Project-wide rules, terms, and identifier policy are in [`openspec/project.md`](../../openspec/project.md).

## 2. Capability index

| Capability | Subject | Requirement IDs | Spec | Design |
|---|---|---|---|---|
| `ingestion` | Alertmanager HTTP, record, per-alert publication, responses, logs | `MOD-1`…`MOD-4`, `MOD-7`…`MOD-16`, `MOD-18`…`MOD-22`, `IF-23` | [spec](../../openspec/specs/ingestion/spec.md) | [design](../../openspec/specs/ingestion/design.md) |
| `storage` | Store contract, buckets, TTL, compatibility, mutable Put | `MOD-5`, `MOD-6`, `IF-1`…`IF-5`, `IF-14`, `LNK-16` | [spec](../../openspec/specs/storage/spec.md) | [design](../../openspec/specs/storage/design.md) |
| `event-bus` | publish acknowledgement, sequence, deduplication, durable delivery, settlement | `MOD-17`, `IF-6`…`IF-13`, `IF-24` | [spec](../../openspec/specs/event-bus/spec.md) | [design](../../openspec/specs/event-bus/design.md) |
| `procedure-runtime` | YAML/modules, CEL, scopes, steps, triggers, execution | `PRC-1`…`PRC-20` | [spec](../../openspec/specs/procedure-runtime/spec.md) | [design](../../openspec/specs/procedure-runtime/design.md) |
| `linking` | identity, link/episode, membership, link event | `LNK-1`…`LNK-14`, `LNK-18` | [spec](../../openspec/specs/linking/spec.md) | [design](../../openspec/specs/linking/design.md) |
| `ticketing` | issue creation, index, attachment, poll, comment, synthetic closure | `YT-1`…`YT-14`, `YT-16`, `YT-18`, `YT-19`, `RV-16`…`RV-21` | [spec](../../openspec/specs/ticketing/spec.md) | [design](../../openspec/specs/ticketing/design.md) |
| `reverse-channel` | YouTrack endpoint, closure lookup/write, reverse outcomes | `RV-1`…`RV-5`, `RV-8`…`RV-13`, `RV-15`, `RV-22`, `RV-23`, `RV-26`, `RV-28` | [spec](../../openspec/specs/reverse-channel/spec.md) | [design](../../openspec/specs/reverse-channel/design.md) |
| `process-lifecycle` | config, startup/readiness, shared HTTP, logs, shutdown, consumer lifecycle | `IF-15`…`IF-22`, `LNK-15`, `YT-15`, `RV-6`, `RV-7`, `RV-14`, `RV-25`, `RV-27` | [spec](../../openspec/specs/process-lifecycle/spec.md) | [design](../../openspec/specs/process-lifecycle/design.md) |

## 3. Task-oriented lookup

| Question | Starting point |
|---|---|
| Why did an HTTP request receive a particular status? | `ingestion`, `reverse-channel`, then `process-lifecycle` |
| How are KV keys and failures handled? | `storage` |
| When is a message acknowledged, retried, or terminated? | `event-bus` |
| Which YAML and CEL constructs are allowed? | `procedure-runtime` |
| How are link and episode selected? | `linking` |
| When is an issue or comment created? | `ticketing` |
| How does a link become closed? | `reverse-channel` |
| When is the process ready and how does it stop? | `process-lifecycle` |

## 4. Identifiers

Retained requirement families are `MOD-*` for ingestion and the base model, `IF-*` for infrastructure interfaces and lifecycle, `LNK-*` for linking, `YT-*` for ticketing, `RV-*` for the reverse channel and poll-before-comment, and `PRC-*` for the current procedure runtime.

`LNK-17`, `YT-17`, and `RV-24` are retired. Provisional `PRC-21` and `PRC-22` were rejected. These identifiers are never reassigned.

## 5. Verification and discrepancies

A scenario describes an observable check for a requirement but does not replace requirement text. Implementation and tests are evidence for the current checkout, not another normative source.

Requirement links to code, procedures, and tests are in [`traceability.md`](traceability.md). A discovered mismatch is recorded there as `GAP-*` before either side changes. Changing expected behaviour requires coordinated updates to the specification, scenarios, traceability, and dependent documentation.
