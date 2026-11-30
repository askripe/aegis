# Индекс спецификации aegis v1

> Это русский перевод. Основная английская версия: [spec.md](spec.md).

## 1. Нормативный источник

Нормативное поведение v1 находится только в [`openspec/specs/`](../../openspec/specs/). Каждый capability-каталог содержит:

- `spec.md` — требования и проверяемые сценарии;
- `design.md` — ненормативное объяснение текущей реализации.

Этот файл служит навигацией и не повторяет формулировки требований. Общие правила проекта, термины и политика идентификаторов находятся в [`openspec/project.md`](../../openspec/project.md).

## 2. Capability index

| Capability | Что искать | Requirement IDs | Spec | Design |
|---|---|---|---|---|
| `ingestion` | Alertmanager HTTP, record, per-alert publication, ответы и логи | `MOD-1`…`MOD-4`, `MOD-7`…`MOD-16`, `MOD-18`…`MOD-22`, `IF-23` | [spec](../../openspec/specs/ingestion/spec.md) | [design](../../openspec/specs/ingestion/design.md) |
| `storage` | Store contract, buckets, TTL, compatibility и mutable Put | `MOD-5`, `MOD-6`, `IF-1`…`IF-5`, `IF-14`, `LNK-16` | [spec](../../openspec/specs/storage/spec.md) | [design](../../openspec/specs/storage/design.md) |
| `event-bus` | publish ack, sequence, deduplication, durable delivery и settlement | `MOD-17`, `IF-6`…`IF-13`, `IF-24` | [spec](../../openspec/specs/event-bus/spec.md) | [design](../../openspec/specs/event-bus/design.md) |
| `procedure-runtime` | YAML/modules, CEL, scopes, steps, triggers и execution | `PRC-1`…`PRC-20` | [spec](../../openspec/specs/procedure-runtime/spec.md) | [design](../../openspec/specs/procedure-runtime/design.md) |
| `linking` | identity, link/episode, membership и link event | `LNK-1`…`LNK-14`, `LNK-18` | [spec](../../openspec/specs/linking/spec.md) | [design](../../openspec/specs/linking/design.md) |
| `ticketing` | issue creation, index, attachment, poll, comment и synthetic closure | `YT-1`…`YT-14`, `YT-16`, `YT-18`, `YT-19`, `RV-16`…`RV-21` | [spec](../../openspec/specs/ticketing/spec.md) | [design](../../openspec/specs/ticketing/design.md) |
| `reverse-channel` | YouTrack endpoint, closure lookup/write и reverse outcomes | `RV-1`…`RV-5`, `RV-8`…`RV-13`, `RV-15`, `RV-22`, `RV-23`, `RV-26`, `RV-28` | [spec](../../openspec/specs/reverse-channel/spec.md) | [design](../../openspec/specs/reverse-channel/design.md) |
| `process-lifecycle` | config, startup/readiness, shared HTTP, logs, shutdown и consumer lifecycle | `IF-15`…`IF-22`, `LNK-15`, `YT-15`, `RV-6`, `RV-7`, `RV-14`, `RV-25`, `RV-27` | [spec](../../openspec/specs/process-lifecycle/spec.md) | [design](../../openspec/specs/process-lifecycle/design.md) |

## 3. Поиск по задаче

| Вопрос | Начальная точка |
|---|---|
| Почему HTTP-запрос получил конкретный status? | `ingestion`, `reverse-channel`, затем `process-lifecycle` |
| Как сохраняются ключи и ошибки KV? | `storage` |
| Когда сообщение ACK, retry или Term? | `event-bus` |
| Какие YAML и CEL конструкции допустимы? | `procedure-runtime` |
| Как выбирается link и episode? | `linking` |
| Когда создаётся issue или comment? | `ticketing` |
| Как link становится closed? | `reverse-channel` |
| Когда процесс считается готовым и как останавливается? | `process-lifecycle` |

## 4. Идентификаторы

Сохранённые семейства требований:

- `MOD-*` — ingestion и базовая модель;
- `IF-*` — инфраструктурные интерфейсы и lifecycle;
- `LNK-*` — linking;
- `YT-*` — ticketing;
- `RV-*` — reverse channel и poll-before-comment;
- `PRC-*` — текущий procedure runtime.

`LNK-17`, `YT-17` и `RV-24` выведены из употребления. Предварительные `PRC-21` и `PRC-22` отклонены. Эти идентификаторы не назначаются новым требованиям.

## 5. Проверка и расхождения

Сценарий под requirement описывает наблюдаемую проверку, но не заменяет текст требования. Реализация и тесты являются evidence текущего checkout, а не отдельным нормативным источником.

Связи requirements с кодом, procedures и tests находятся в [`traceability.md`](traceability.md). Обнаруженное несоответствие записывается там как `GAP-*` до изменения любой стороны. Изменение ожидаемого поведения требует согласованного обновления spec, scenarios, traceability и зависимой документации.
