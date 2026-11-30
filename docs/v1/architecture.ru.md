# Архитектура aegis v1

> Это русский перевод. Основная английская версия: [architecture.md](architecture.md).

## 1. Назначение документа

Этот документ показывает фактическую композицию текущей реализации: какие компоненты существуют, где проходят их границы и как они взаимодействуют. Нормативные контракты находятся в [`openspec/specs/`](../../openspec/specs/), а детали каждой capability — в соседнем `design.md`.

## 2. Контекст системы

```text
Alertmanager ──HTTP──> aegis ──HTTP──> YouTrack
                         │  ▲
                         │  └──HTTP── external YouTrack workflow
                         ▼
                  NATS JetStream + KV
```

`aegis` — один Go-процесс. Он не содержит встроенной базы данных и использует NATS для событий и состояния. YouTrack вызывается синхронно из ticket-процедуры. Входящий YouTrack callback сначала становится событием и только затем изменяет состояние.

## 3. Компоненты процесса

| Компонент | Реализация | Ответственность |
|---|---|---|
| Binary | [`cmd/aegis`](../../cmd/aegis/) | flags, конфигурация, signals, JSON logger, exit status |
| Core | [`internal/core`](../../internal/core/) | порядок старта, композиция зависимостей, consumers, HTTP server, shutdown |
| Configuration | [`internal/config`](../../internal/config/) | чтение YAML/environment и валидация формы значений |
| Alertmanager ingestion | [`internal/amhandler`](../../internal/amhandler/) | точный HTTP route, record, per-alert events и HTTP result |
| Store/Bus contracts | [`internal/store`](../../internal/store/), [`internal/bus`](../../internal/bus/) | минимальные интерфейсы persistence и delivery |
| NATS adapter | [`internal/natsx`](../../internal/natsx/) | connection, stream/KV ensure, Store, Bus и consumer loop |
| Procedure model | [`internal/procedure`](../../internal/procedure/) | YAML loader, closed schema, compiled model и consumer order |
| CEL environment | [`internal/celenv`](../../internal/celenv/) | закрытый набор типов, операторов и функций |
| Procedure runner | [`internal/runner`](../../internal/runner/) | HTTP/bus triggers, scopes, step execution, timeouts и progress |
| YouTrack adapter | [`internal/ticket`](../../internal/ticket/) | resolve, create, comment и poll по REST API |
| Active domain workflows | [`procedures/now`](../../procedures/now/) | linking, ticketing, closure и reverse listener |

Каталоги `internal/linker`, `internal/closure` и `internal/youtrack` содержат тестовые harness и проверки поведения активных процедур; production-композиция выполняется generic runner, а не отдельными hard-coded обработчиками этих пакетов.

## 4. Внешние интерфейсы

### 4.1 HTTP

Один `http.Server` обслуживает два exact-path route:

| Route | Реализация | Результат |
|---|---|---|
| `POST /v1/alertmanager` | `amhandler` | record и ноль или больше `aegis.alert` |
| `POST /v1/youtrack` | HTTP procedure `youtrack` | одно raw-событие `aegis.youtrack` |

`core.dispatch` сначала проверяет пути загруженных HTTP-процедур, затем делегирует остальные запросы Alertmanager router. Оба механизма сравнивают exact escaped path без очистки и redirect.

### 4.2 YouTrack REST API

`internal/ticket` предоставляет runner четыре операции:

- resolve project short name в internal id;
- create issue и получить readable id;
- добавить comment;
- прочитать `resolved`.

Клиент добавляет API path к `youtrack.base_url`, отправляет Bearer token и не следует redirect. Project id кэшируется runner после успешного resolve.

### 4.3 NATS

`internal/natsx` — единственный production-пакет, импортирующий NATS client для Store и Bus. Он предоставляет:

- records Store на KV bucket из `nats.records_bucket`;
- data Store на KV bucket из `nats.kv_bucket`;
- Bus на stream из `nats.stream`;
- канал первой terminal runtime failure.

## 5. Хранилища и события

### 5.1 Физическое отображение

| Логический объект | Физическое место | Retention |
|---|---|---|
| Record | KV `aegis_records` | TTL 7 дней |
| Link | KV `aegis` | без TTL |
| Membership | KV `aegis` | без TTL |
| Ticket index | KV `aegis` | без TTL |
| Events | stream `AEGIS`, subjects `aegis.>` | параметры существующего stream проверяются при старте |

Имена берутся из конфигурации; таблица показывает принятые production-значения и логические роли.

### 5.2 Store interface

`Store` содержит три операции:

- `Create` — создать только отсутствующий key;
- `Get` — получить последнее значение;
- `Put` — создать или перезаписать mutable value.

Нет scan, compare-and-set и delete. NATS adapter переводит ошибки в `ErrExists`, `ErrNotFound`, `ErrInvalidKey` и `ErrTooLarge`.

### 5.3 Bus interface

`Bus.Publish` сохраняет payload с `Nats-Msg-Id` и возвращает stream sequence после PubAck. `Bus.Consume` создаёт или обновляет durable pull consumer и запускает один последовательный loop.

Consumer loop владеет ACK/Term, повторной доставкой и terminal reporting. Domain handler возвращает только success или error и не подтверждает сообщение напрямую.

## 6. Procedure runtime

### 6.1 Load-time слой

`procedure.Load` выполняется до внешних подключений:

1. читает и объявляет модули;
2. компилирует named checks и actions;
3. читает процедуры в порядке имён файлов;
4. валидирует triggers, fields, names, scopes и CEL;
5. возвращает закрытую in-memory модель.

Runtime не перечитывает YAML и не компилирует CEL повторно.

### 6.2 Execution слой

`runner.Runner` получает зависимости через `runner.Deps`: два Store, Bus, YouTrack adapter, logger и источник entropy. Он создаёт:

- `BusHandler` для procedure с `listen.subject`;
- `HTTPHandler` для procedure с `listen.http`.

Оба адаптера строят `input`, после чего используют один step engine. External calls выполняются только шагами; CEL остаётся чистым вычислительным слоем.

### 6.3 Модули

`records.yaml` объединяет проверки входных event payload и чтение выбранного alert из record. `links.yaml` объединяет decode и общие проверки link. Module action имеет собственный scope и получает только явно связанные параметры.

### 6.4 Почему CEL

CEL выбран языком выражений процедур, потому что он соответствует границе между декларативной конфигурацией и эффектами, контролируемыми host-приложением:

- знакомый синтаксис выражений позволяет проверять routing, validation и преобразование payload прямо в YAML;
- язык не является Turing-complete, не поддерживает мутации и видит только данные и функции, предоставленные host-приложением;
- выражения разбираются и проверяются по типам один раз при загрузке процедур, поэтому необъявленные имена, неверные сигнатуры функций и статически обнаруживаемые несовпадения типов останавливают startup, а не проявляются при первом вызове;
- host может предоставить небольшой типизированный набор функций, не открывая доступ к сети, filesystem, database или процессам.

Поэтому текущая реализация использует CEL для чистых вычислений, а явные runner steps — для состояния и внешних эффектов. Lisp и Forth рассматривались как встраиваемые альтернативы, но для любого из них aegis пришлось бы определить и защитить более крупное custom execution environment, а их синтаксис был бы менее привычен в operational YAML. Это проектный trade-off, а не утверждение о небезопасности этих языков.

Host extensions считаются чистыми функциями: результат зависит только от явных аргументов; функции не читают неявное время, randomness, mutable process state или внешние системы. Новая функция требует типизированной декларации, unit tests и OpenSpec change, если она изменяет контракт процедур. Завершаемость CEL сама по себе не ограничивает память и стоимость любой host function; до превращения процедур в недоверенную authoring surface нужны явные лимиты стоимости выражения и размера входа.

Ссылки: [CEL overview](https://cel.dev/overview/cel-overview) описывает parse/check/evaluate и модель compile-once/evaluate-many, а [CEL language specification](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md) — завершаемость, отсутствие side effects и gradual type checking.

## 7. Production dataflow

```text
amhandler
  └─ publish aegis.alert
       └─ consumer linking / linking.yaml
            ├─ update link/member
            └─ publish aegis.link
                 └─ consumer ticket / ticket.yaml
                      ├─ create/index/attach
                      ├─ poll + comment
                      └─ publish aegis.youtrack
                           └─ consumer closure / closure.yaml
                                └─ close link

HTTP /v1/youtrack / youtrack.yaml
  └─ publish aegis.youtrack ────────────────┘
```

Consumer order вычисляется из triggers и publications. Независимые roots создаются по имени; listener создаётся раньше procedure, которая может опубликовать на его subject. Поэтому `closure` готов до `ticket`.

## 8. Ownership переходов

| Состояние или эффект | Ответственный production-компонент |
|---|---|
| Создать record | `amhandler` |
| Открыть или переоткрыть link | `linking.yaml` |
| Создать membership | `linking.yaml` |
| Создать issue и ticket index | `ticket.yaml` |
| Добавить ticket id в open link | `ticket.yaml` |
| Закрыть open link | `closure.yaml` |
| ACK/Term bus delivery | `natsx.loop` |
| Создать/проверить NATS resources | `natsx.ensure` |

Закрепление ответственности не означает транзакцию. Каждый компонент может оставить уже подтверждённый частичный эффект при ошибке последующего шага.

## 9. Concurrency и failure boundaries

- HTTP-запросы выполняются конкурентно.
- Каждый durable consumer обрабатывает одно сообщение за раз.
- Разные consumers работают параллельно.
- Store и bus calls ограничены пятью секундами.
- YouTrack calls ограничены десятью секундами.
- Bus procedure отправляет `InProgress` непосредственно перед external call.
- Redelivery перезапускает procedure с первого require и свежих reads.
- После двадцатой failed delivery loop делает Term.

Последовательность внутри procedure задаётся YAML. Generic runner прекращает выполнение на первой ошибке, но не откатывает предшествующие вызовы.

## 10. Startup и shutdown composition

`core.Run` выполняет load → NATS open/ensure → runner construction → consumer creation → listen → serve. После readiness он ожидает signal, HTTP serve failure или terminal NATS failure.

При clean stop HTTP listener закрывается первым, in-flight requests получают bounded drain, затем consumer context отменяется и NATS connection закрывается. `core.Run` ждёт consumer loops и HTTP handlers, прежде чем вернуть управление binary.

## 11. Карта архитектурных спецификаций

- [ingestion design](../../openspec/specs/ingestion/design.md)
- [storage design](../../openspec/specs/storage/design.md)
- [event-bus design](../../openspec/specs/event-bus/design.md)
- [procedure-runtime design](../../openspec/specs/procedure-runtime/design.md)
- [linking design](../../openspec/specs/linking/design.md)
- [ticketing design](../../openspec/specs/ticketing/design.md)
- [reverse-channel design](../../openspec/specs/reverse-channel/design.md)
- [process-lifecycle design](../../openspec/specs/process-lifecycle/design.md)
