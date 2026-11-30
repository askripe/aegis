# Трассировка aegis v1

> Это русский перевод. Основная английская версия: [traceability.md](traceability.md).

## 1. Назначение

Трассировка связывает нормативные requirements с объяснением дизайна, production-реализацией, активными процедурами и тестами. Ссылки показывают evidence текущего checkout; они не меняют приоритет [`openspec/specs/`](../../openspec/specs/).

Дата первоначальной сверки v1: 2026-11-19.

## 2. Сводка покрытия

| Capability | Requirements | Design | Implementation evidence | Test evidence |
|---|---:|---|---|---|
| ingestion | 20 | [design](../../openspec/specs/ingestion/design.md) | [`internal/amhandler`](../../internal/amhandler/), [`internal/core`](../../internal/core/) | `internal/amhandler/*_test.go`, `internal/core/http_test.go`, `reverse_log_test.go` |
| storage | 9 | [design](../../openspec/specs/storage/design.md) | [`internal/store`](../../internal/store/), [`internal/natsx`](../../internal/natsx/) | `internal/natsx/store_test.go`, `ensure_test.go` |
| event-bus | 10 | [design](../../openspec/specs/event-bus/design.md) | [`internal/bus`](../../internal/bus/), [`internal/natsx`](../../internal/natsx/) | `internal/natsx/bus_test.go`, `consumer_test.go`, `firstpull_test.go` |
| procedure-runtime | 20 | [design](../../openspec/specs/procedure-runtime/design.md) | [`internal/procedure`](../../internal/procedure/), [`internal/celenv`](../../internal/celenv/), [`internal/runner`](../../internal/runner/) | тесты в трёх пакетах реализации |
| linking | 15 | [design](../../openspec/specs/linking/design.md) | [`linking.yaml`](../../procedures/now/linking.yaml), modules, runner | `internal/linker/*_test.go`, `internal/core/linking_test.go` |
| ticketing | 23 | [design](../../openspec/specs/ticketing/design.md) | [`ticket.yaml`](../../procedures/now/ticket.yaml), [`internal/ticket`](../../internal/ticket/) | `internal/ticket/*_test.go`, `internal/runner/youtrack_test.go`, `internal/core/ticket_test.go` |
| reverse-channel | 16 | [design](../../openspec/specs/reverse-channel/design.md) | [`youtrack.yaml`](../../procedures/now/youtrack.yaml), [`closure.yaml`](../../procedures/now/closure.yaml), runner/core | `internal/youtrack/*_test.go`, `internal/closure/*_test.go`, reverse tests in `internal/core` |
| process-lifecycle | 15 | [design](../../openspec/specs/process-lifecycle/design.md) | [`cmd/aegis`](../../cmd/aegis/), config/core/natsx | `cmd/aegis/*_test.go`, lifecycle tests in `internal/core` and `internal/natsx` |
| **Итого** | **128** | 8 design files | production Go + 4 procedures + 2 modules | `go test ./...` |

## 3. Ingestion

Нормативный источник: [ingestion spec](../../openspec/specs/ingestion/spec.md).

| IDs | Реализация | Основное evidence |
|---|---|---|
| `MOD-1`…`MOD-4` | ULID, record key, create/collision flow в `internal/amhandler/handler.go` | `internal/amhandler/handler_test.go` |
| `MOD-7`…`MOD-12` | record JSON, alert counting, validation и store error mapping | `handler_test.go`, `internal/natsx/store_test.go` |
| `MOD-13`…`MOD-16` | sequential per-alert publication, payload и message id | `handler_test.go`, `internal/natsx/bus_test.go` |
| `MOD-18`…`MOD-22` | partial failures, HTTP responses, outcome records и detached context | `handler_test.go`, `internal/core/http_test.go` |
| `IF-23` | `context.WithoutCancel` после чтения body и ожидание in-flight handlers | `handler_test.go`, `internal/core/core_test.go` |

## 4. Storage

Нормативный источник: [storage spec](../../openspec/specs/storage/spec.md).

| IDs | Реализация | Основное evidence |
|---|---|---|
| `MOD-5`, `MOD-6` | records bucket и create-only record path | `internal/natsx/ensure.go`, `internal/amhandler/handler.go`, соответствующие tests |
| `IF-1`…`IF-5` | Store interface, KV adapter, sentinels и call deadline | `internal/store/store.go`, `internal/natsx/store.go`, `store_test.go` |
| `IF-14` | ensure stream/buckets и compatibility checks | `internal/natsx/ensure.go`, `ensure_test.go` |
| `LNK-16` | Store.Put → KV Put | `internal/store/store.go`, `internal/natsx/store.go`, `store_test.go` |

## 5. Event bus

Нормативный источник: [event-bus spec](../../openspec/specs/event-bus/spec.md).

| IDs | Реализация | Основное evidence |
|---|---|---|
| `MOD-17`, `IF-6`, `IF-7` | PubAck sequence и `Nats-Msg-Id` | `internal/natsx/bus.go`, `bus_test.go` |
| `IF-8`, `IF-9` | durable config, first pull readiness и serial loop | `bus.go`, `loop.go`, `consumer_test.go`, `firstpull_test.go` |
| `IF-10`…`IF-13` | Ack, redelivery, Term и InProgress | `loop.go`, consumer tests |
| `IF-24` | pull/metadata/ack/terminal/stop branches | `loop.go`, `consumer_test.go` |

## 6. Procedure runtime

Нормативный источник: [procedure-runtime spec](../../openspec/specs/procedure-runtime/spec.md).

| IDs | Реализация | Основное evidence |
|---|---|---|
| `PRC-1`…`PRC-4` | file discovery, schema validation, declarations и trigger/module rules | `internal/procedure/load.go`, `load_test.go`, `reasons_test.go` |
| `PRC-5`…`PRC-8` | scopes, input/JSON values и closed CEL environment | `internal/procedure`, `internal/celenv`, их tests |
| `PRC-9`…`PRC-12` | step model, ordered execution, branches/calls/loops | `internal/procedure/model.go`, `internal/runner/exec.go`, `steps_test.go` |
| `PRC-13`…`PRC-16` | Store/Bus/YouTrack steps, cache, bounds и progress | `internal/runner`, `internal/ticket`, runner tests |
| `PRC-17`, `PRC-18` | bus и HTTP trigger adapters | `internal/runner/trigger.go`, `trigger_test.go`, `trigger_extra_test.go` |
| `PRC-19` | dependency-derived consumer order | `internal/procedure/order.go`, `internal/core/order_test.go` |
| `PRC-20` | error prefixes, error expressions и deterministic log fields | `internal/runner`, `prefix_test.go`, `texts_test.go` |

## 7. Linking

Нормативный источник: [linking spec](../../openspec/specs/linking/spec.md).

| IDs | Процедура/реализация | Основное evidence |
|---|---|---|
| `LNK-1`…`LNK-4` | trigger, record selection, identity и key в `linking.yaml` | `internal/linker/linking_test.go`, core wiring test |
| `LNK-5`…`LNK-7` | open value, writer guard и episode calculation | `linking.yaml`, `internal/linker/linker_test.go` |
| `LNK-8`…`LNK-10` | membership, event и ordered steps | `linking.yaml`, linking plan/redelivery tests |
| `LNK-11`…`LNK-14` | state table, failure, retry и progress expressions | `linking.yaml`, modules, linker tests |
| `LNK-18` | `alert linked` / `alert not linked` log steps | `linking.yaml`, log-line integration tests |

## 8. Ticketing

Нормативный источник: [ticketing spec](../../openspec/specs/ticketing/spec.md).

| IDs | Процедура/реализация | Основное evidence |
|---|---|---|
| `YT-1`…`YT-6` | trigger, input/link model, attach/index и commit order | `ticket.yaml`, `internal/ticket/ticket_test.go`, wiring tests |
| `YT-7`…`YT-10` | summary, description, comment и branch-specific validation | `ticket.yaml`, runner/ticket tests |
| `YT-11`…`YT-14` | state table, failure/redelivery и progress | `ticket.yaml`, ticket tests |
| `YT-16`, `YT-18` | project cache и authenticated REST client | `internal/runner`, `internal/ticket/client.go`, client/runner tests |
| `YT-19` | ticket outcome log steps | `ticket.yaml`, log-line integration tests |
| `RV-16`…`RV-21` | poll-before-comment, resolved parsing, synthetic closure и retries | `ticket.yaml`, `internal/ticket/poll_test.go`, poll wiring tests |

## 9. Reverse channel

Нормативный источник: [reverse-channel spec](../../openspec/specs/reverse-channel/spec.md).

| IDs | Процедура/реализация | Основное evidence |
|---|---|---|
| `RV-1`…`RV-5` | generic HTTP trigger + `youtrack.yaml` | `internal/youtrack/youtrack_test.go`, `internal/core/youtrack_test.go` |
| `RV-8`…`RV-13` | closure gate, state table, write, redelivery и progress | `closure.yaml`, modules, `internal/closure/*_test.go` |
| `RV-15` | exclusive open→closed step in `closure.yaml` | closure and ticket wiring tests |
| `RV-22`, `RV-23` | external payload/ingress boundary represented at endpoint contract | YouTrack HTTP procedure and core route tests; external setup is prerequisite |
| `RV-26` | `core.dispatch` shared exact routing | `internal/core/http_test.go`, `reverse_log_test.go` |
| `RV-28` | reverse outcome log steps and shared refusal path | procedure YAML, runner HTTP logs, integration log tests |

## 10. Process lifecycle

Нормативный источник: [process-lifecycle spec](../../openspec/specs/process-lifecycle/spec.md).

| IDs | Реализация | Основное evidence |
|---|---|---|
| `IF-15`…`IF-17` | startup composition и NATS connection lifecycle | `internal/core/core.go`, `internal/natsx/natsx.go`, order/core tests |
| `IF-18` | config YAML/environment parsing | `internal/config/config.go`, `config_test.go`, main tests |
| `IF-19`, `IF-20` | shared HTTP server, exact dispatch и JSON logs | `internal/core`, `internal/amhandler`, HTTP/log tests |
| `IF-21`, `IF-22` | signal stop, drain, exits и terminal errors | `cmd/aegis/main.go`, `internal/core/core.go`, main/core tests |
| `LNK-15`, `YT-15`, `RV-14` | shared durable-consumer lifecycle | `internal/natsx/loop.go`, core procedure wiring tests |
| `RV-6`, `RV-7`, `RV-25`, `RV-27` | reverse route lifecycle, order и composition | `internal/core`, `internal/procedure/order.go`, reverse/order tests |

## 11. GAP lifecycle

На дату первоначальной сверки открытых известных расхождений между v1 specification и текущей implementation не зарегистрировано.

### GAP-1 — Настраиваемые имена ресурсов NATS

- Discovered: 2026-11-19
- Status: resolved
- Requirement/design: `MOD-5`, `MOD-14`, `MOD-17`, `LNK-7`, `IF-18`
- Observed evidence: `internal/config/config.go` принимает непустые `nats.stream`, `nats.kv_bucket` и `nats.records_bucket`; `internal/natsx/ensure.go` использует эти настроенные имена.
- Expected behaviour: настроенные имена stream и bucket выбирают физические ресурсы, тогда как обязательные storage, subjects и TTL остаются фиксированными.
- Classification: specification defect
- Resolution: затронутые requirements и поясняющие документы теперь отделяют настраиваемые имена ресурсов от принятых production-значений в примерах.

### GAP-2 — Покрытие runtime log

- Discovered: 2026-11-19
- Status: resolved
- Requirement/design: `IF-21`, `IF-22`, `IF-24`
- Observed evidence: production создаёт `HTTP server error`, `HTTP shutdown` и `consumer message without metadata`, но текущие design и operations-документы их не называли.
- Expected behaviour: каждое сообщение production и активных procedures представлено в текущей design- или operational-документации.
- Classification: documentation defect
- Resolution: process-lifecycle и event-bus design теперь объясняют эти события, а runbook — их operational-смысл.

Новое расхождение добавляется сюда до того, как затронутые артефакты будут названы согласованными. Запись имеет форму:

```markdown
### GAP-<number> — <краткое имя>

- Discovered: YYYY-MM-DD
- Status: open | accepted | resolved
- Requirement/design: <ID or design anchor>
- Observed evidence: <implementation/procedure/test and behaviour>
- Expected behaviour: <normative expectation>
- Classification: implementation defect | specification defect | documentation defect | test defect | undecided
- Resolution: <decision and resolving commit/requirement>
```

Правила разрешения:

1. Documentation исправляется по согласованным spec и implementation.
2. Нарушенное принятое requirement остаётся нормативным, пока implementation gap не исправлен.
3. Изменение устаревшего requirement требует явного решения и совместного обновления scenarios, traceability и зависимых docs.
4. Неопределённое намерение не разрешается молчаливым выбором одной стороны.
5. Retired identifiers не переиспользуются.
6. Gap закрывается только после согласования requirement, implementation, procedures, tests и traceability либо документированного accepted deviation.
