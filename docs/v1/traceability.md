# aegis v1 traceability

> This is the primary English version. Russian translation: [traceability.ru.md](traceability.ru.md).

## 1. Purpose

Traceability connects normative requirements to design explanations, production implementation, active procedures, and tests. Links are evidence for the current checkout; they do not change the precedence of [`openspec/specs/`](../../openspec/specs/).

Initial v1 reconciliation date: 2026-11-19.

## 2. Coverage summary

| Capability | Requirements | Design | Implementation evidence | Test evidence |
|---|---:|---|---|---|
| ingestion | 20 | [design](../../openspec/specs/ingestion/design.md) | [`internal/amhandler`](../../internal/amhandler/), [`internal/core`](../../internal/core/) | `internal/amhandler/*_test.go`, `internal/core/http_test.go`, `reverse_log_test.go` |
| storage | 9 | [design](../../openspec/specs/storage/design.md) | [`internal/store`](../../internal/store/), [`internal/natsx`](../../internal/natsx/) | `internal/natsx/store_test.go`, `ensure_test.go` |
| event-bus | 10 | [design](../../openspec/specs/event-bus/design.md) | [`internal/bus`](../../internal/bus/), [`internal/natsx`](../../internal/natsx/) | `internal/natsx/bus_test.go`, `consumer_test.go`, `firstpull_test.go` |
| procedure-runtime | 20 | [design](../../openspec/specs/procedure-runtime/design.md) | [`internal/procedure`](../../internal/procedure/), [`internal/celenv`](../../internal/celenv/), [`internal/runner`](../../internal/runner/) | tests in all three implementation packages |
| linking | 15 | [design](../../openspec/specs/linking/design.md) | [`linking.yaml`](../../procedures/now/linking.yaml), modules, runner | `internal/linker/*_test.go`, `internal/core/linking_test.go` |
| ticketing | 23 | [design](../../openspec/specs/ticketing/design.md) | [`ticket.yaml`](../../procedures/now/ticket.yaml), [`internal/ticket`](../../internal/ticket/) | `internal/ticket/*_test.go`, `internal/runner/youtrack_test.go`, `internal/core/ticket_test.go` |
| reverse-channel | 16 | [design](../../openspec/specs/reverse-channel/design.md) | [`youtrack.yaml`](../../procedures/now/youtrack.yaml), [`closure.yaml`](../../procedures/now/closure.yaml), runner/core | `internal/youtrack/*_test.go`, `internal/closure/*_test.go`, reverse tests in `internal/core` |
| process-lifecycle | 15 | [design](../../openspec/specs/process-lifecycle/design.md) | [`cmd/aegis`](../../cmd/aegis/), config/core/natsx | `cmd/aegis/*_test.go`, lifecycle tests in `internal/core` and `internal/natsx` |
| **Total** | **128** | 8 design files | production Go + 4 procedures + 2 modules | `go test ./...` |

## 3. Ingestion

Normative source: [ingestion spec](../../openspec/specs/ingestion/spec.md).

| IDs | Implementation | Primary evidence |
|---|---|---|
| `MOD-1`…`MOD-4` | ULID, record key, create/collision flow in `internal/amhandler/handler.go` | `internal/amhandler/handler_test.go` |
| `MOD-7`…`MOD-12` | record JSON, alert counting, validation, store-error mapping | handler and store tests |
| `MOD-13`…`MOD-16` | sequential per-alert publication, payload, message id | handler and bus tests |
| `MOD-18`…`MOD-22` | partial failures, HTTP responses, outcome records, detached context | handler and core HTTP tests |
| `IF-23` | `context.WithoutCancel` after body read and waiting for in-flight handlers | handler and core tests |

## 4. Storage

Normative source: [storage spec](../../openspec/specs/storage/spec.md).

| IDs | Implementation | Primary evidence |
|---|---|---|
| `MOD-5`, `MOD-6` | records bucket and create-only record path | `ensure.go`, `handler.go`, corresponding tests |
| `IF-1`…`IF-5` | Store interface, KV adapter, sentinels, call deadline | store implementation and tests |
| `IF-14` | stream/bucket ensure and compatibility checks | `ensure.go`, `ensure_test.go` |
| `LNK-16` | Store.Put → KV Put | store interface, adapter, tests |

## 5. Event bus

Normative source: [event-bus spec](../../openspec/specs/event-bus/spec.md).

| IDs | Implementation | Primary evidence |
|---|---|---|
| `MOD-17`, `IF-6`, `IF-7` | PubAck sequence and `Nats-Msg-Id` | `bus.go`, `bus_test.go` |
| `IF-8`, `IF-9` | durable configuration, first-pull readiness, serial loop | bus/loop implementation and consumer tests |
| `IF-10`…`IF-13` | Ack, redelivery, Term, InProgress | loop and consumer tests |
| `IF-24` | pull/metadata/ack/terminal/stop branches | loop and consumer tests |

## 6. Procedure runtime

Normative source: [procedure-runtime spec](../../openspec/specs/procedure-runtime/spec.md).

| IDs | Implementation | Primary evidence |
|---|---|---|
| `PRC-1`…`PRC-4` | file discovery, schema validation, declarations, trigger/module rules | loader and reason tests |
| `PRC-5`…`PRC-8` | scopes, input/JSON values, closed CEL environment | procedure/CEL implementation and tests |
| `PRC-9`…`PRC-12` | step model, ordered execution, branches/calls/loops | model, executor, step tests |
| `PRC-13`…`PRC-16` | Store/Bus/YouTrack steps, cache, bounds, progress | runner/ticket implementation and tests |
| `PRC-17`, `PRC-18` | bus and HTTP trigger adapters | trigger implementation and tests |
| `PRC-19` | dependency-derived consumer order | `order.go`, core order tests |
| `PRC-20` | error prefixes/expressions and deterministic log fields | runner prefix/text tests |

## 7. Linking

Normative source: [linking spec](../../openspec/specs/linking/spec.md).

| IDs | Procedure/implementation | Primary evidence |
|---|---|---|
| `LNK-1`…`LNK-4` | trigger, record selection, identity, key in `linking.yaml` | linker and core wiring tests |
| `LNK-5`…`LNK-7` | open value, writer guard, episode calculation | procedure and linker tests |
| `LNK-8`…`LNK-10` | membership, event, ordered steps | procedure, plan, redelivery tests |
| `LNK-11`…`LNK-14` | state table, failure, retry, progress expressions | procedure/modules and linker tests |
| `LNK-18` | `alert linked` / `alert not linked` logs | procedure and log-line integration tests |

## 8. Ticketing

Normative source: [ticketing spec](../../openspec/specs/ticketing/spec.md).

| IDs | Procedure/implementation | Primary evidence |
|---|---|---|
| `YT-1`…`YT-6` | trigger, input/link model, attachment/index, commit order | `ticket.yaml`, ticket and wiring tests |
| `YT-7`…`YT-10` | summary, description, comment, branch-specific validation | procedure and runner/ticket tests |
| `YT-11`…`YT-14` | state table, failure/redelivery, progress | procedure and ticket tests |
| `YT-16`, `YT-18` | project cache and authenticated REST client | runner, client, tests |
| `YT-19` | ticket outcome logs | procedure and log integration tests |
| `RV-16`…`RV-21` | poll-before-comment, resolved parsing, synthetic closure, retries | procedure, poll, wiring tests |

## 9. Reverse channel

Normative source: [reverse-channel spec](../../openspec/specs/reverse-channel/spec.md).

| IDs | Procedure/implementation | Primary evidence |
|---|---|---|
| `RV-1`…`RV-5` | generic HTTP trigger and `youtrack.yaml` | YouTrack/core tests |
| `RV-8`…`RV-13` | closure gate, state table, write, redelivery, progress | `closure.yaml`, modules, closure tests |
| `RV-15` | exclusive open→closed step in `closure.yaml` | closure and ticket wiring tests |
| `RV-22`, `RV-23` | external payload/ingress boundary at endpoint contract | HTTP procedure and route tests; external setup is a prerequisite |
| `RV-26` | shared exact routing in `core.dispatch` | `internal/core/http_test.go`, `internal/core/reverse_log_test.go` |
| `RV-28` | reverse outcome logs and shared refusal path | procedures, runner HTTP logs, integration log tests |

## 10. Process lifecycle

Normative source: [process-lifecycle spec](../../openspec/specs/process-lifecycle/spec.md).

| IDs | Implementation | Primary evidence |
|---|---|---|
| `IF-15`…`IF-17` | startup composition and NATS connection lifecycle | core/NATS implementation and tests |
| `IF-18` | YAML/environment configuration parsing | config and main tests |
| `IF-19`, `IF-20` | shared HTTP server, exact dispatch, JSON logs | core/handler HTTP and log tests |
| `IF-21`, `IF-22` | signal stop, drain, exits, terminal errors | main/core implementation and tests |
| `LNK-15`, `YT-15`, `RV-14` | shared durable-consumer lifecycle | loop and procedure wiring tests |
| `RV-6`, `RV-7`, `RV-25`, `RV-27` | reverse route lifecycle, order, composition | core/order reverse tests |

## 11. GAP lifecycle

No known open discrepancy between the v1 specification and current implementation was registered at the initial reconciliation date.

### GAP-1 — Configured NATS resource names

- Discovered: 2026-11-19
- Status: resolved
- Requirement/design: `MOD-5`, `MOD-14`, `MOD-17`, `LNK-7`, `IF-18`
- Observed evidence: `internal/config/config.go` accepts non-empty `nats.stream`, `nats.kv_bucket` and `nats.records_bucket`; `internal/natsx/ensure.go` uses those configured names.
- Expected behaviour: the configured stream and bucket names select physical resources, while their required storage, subjects and TTL remain fixed.
- Classification: specification defect
- Resolution: the affected requirements and explanatory documents now distinguish configurable resource names from the accepted production values used in examples.

### GAP-2 — Runtime log coverage

- Discovered: 2026-11-19
- Status: resolved
- Requirement/design: `IF-21`, `IF-22`, `IF-24`
- Observed evidence: production emits `HTTP server error`, `HTTP shutdown` and `consumer message without metadata`, but the current design and operations documents did not name them.
- Expected behaviour: every production and active-procedure log message is represented in current design or operational documentation.
- Classification: documentation defect
- Resolution: process-lifecycle and event-bus designs now explain the events, and the runbook gives their operational meaning.

A new discrepancy is recorded here before the affected artifacts are called consistent:

```markdown
### GAP-<number> — <short name>

- Discovered: YYYY-MM-DD
- Status: open | accepted | resolved
- Requirement/design: <ID or design anchor>
- Observed evidence: <implementation/procedure/test and behaviour>
- Expected behaviour: <normative expectation>
- Classification: implementation defect | specification defect | documentation defect | test defect | undecided
- Resolution: <decision and resolving commit/requirement>
```

Resolution rules:

1. Documentation follows the reconciled specification and implementation.
2. An accepted requirement remains normative while an implementation gap is open.
3. Changing an obsolete requirement requires an explicit decision and coordinated scenario, traceability, and documentation updates.
4. Undefined intent is not resolved by silently choosing one side.
5. Retired identifiers are never reused.
6. A gap closes only when requirement, implementation, procedures, tests, and traceability agree, or an accepted deviation is documented.
