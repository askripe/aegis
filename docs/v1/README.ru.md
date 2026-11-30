# Документация aegis v1

> Это русский перевод. Основная английская версия: [README.md](README.md).
>
> Историческое руководство v1. Код и нормативные спецификации v1 доступны в checkout `v1.0.0`. В ветке v2 используйте [индекс спецификации v2](../../openspec/project.md).

Этот каталог описывает текущее состояние aegis: что делает продукт, как устроена реализация и как её поведение связано с нормативной спецификацией. Документы v1 самодостаточны и не требуют чтения истории разработки.

## Порядок чтения

1. [Концепция](concept.ru.md) — назначение, модель данных, потоки и ограничения продукта.
2. [Архитектура](architecture.ru.md) — компоненты реализации и их ответственность.
3. [Диаграммы](diagrams.ru.md) — основные потоки и жизненные циклы.
4. [Примеры](examples.ru.md) — конкретные запросы, события и изменения состояния.
5. [Индекс спецификации](spec.ru.md) — навигация по нормативным capability-спецификациям.
6. [Трассировка](traceability.ru.md) — связь требований с дизайном, кодом, процедурами и тестами.
7. [`operations/install.md`](operations/install.md), [`operations/configuration.md`](operations/configuration.md), [`operations/deployment.md`](operations/deployment.md), [`operations/runbook.md`](operations/runbook.md) и [`operations/verification.md`](operations/verification.md) — основные англоязычные документы по установке, конфигурации, deployment, диагностике и end-to-end проверке.

Основные версии документов v1 написаны по-английски. Русский перевод каждого объяснительного документа хранится рядом как `*.ru.md`; основная версия концепции находится в [concept.en.md](concept.en.md), а этот утверждённый русский текст — в [concept.ru.md](concept.ru.md).

## Приоритет источников

1. [`openspec/specs/`](../../openspec/specs/) — нормативное поведение v1.
2. Production-код и [`procedures/now/`](../../procedures/now/) — фактическая реализация текущего checkout.
3. `docs/v1/` — объяснение спецификации и реализации без добавления новых требований.
4. История разработки до v1 архивируется вне текущего репозитория; она не нужна для понимания v1.

Если спецификация и реализация расходятся, расхождение получает идентификатор `GAP-*` в `traceability.md`. Ни код, ни текст документации не заменяют нормативное требование молча.

## Capability-спецификации

| Capability | Нормативная спецификация | Дизайн реализации |
|---|---|---|
| Приём Alertmanager | [ingestion](../../openspec/specs/ingestion/spec.md) | [design](../../openspec/specs/ingestion/design.md) |
| Хранилище | [storage](../../openspec/specs/storage/spec.md) | [design](../../openspec/specs/storage/design.md) |
| Шина событий | [event-bus](../../openspec/specs/event-bus/spec.md) | [design](../../openspec/specs/event-bus/design.md) |
| Исполнитель процедур | [procedure-runtime](../../openspec/specs/procedure-runtime/spec.md) | [design](../../openspec/specs/procedure-runtime/design.md) |
| Связывание | [linking](../../openspec/specs/linking/spec.md) | [design](../../openspec/specs/linking/design.md) |
| Работа с тикетами | [ticketing](../../openspec/specs/ticketing/spec.md) | [design](../../openspec/specs/ticketing/design.md) |
| Обратный канал | [reverse-channel](../../openspec/specs/reverse-channel/spec.md) | [design](../../openspec/specs/reverse-channel/design.md) |
| Жизненный цикл процесса | [process-lifecycle](../../openspec/specs/process-lifecycle/spec.md) | [design](../../openspec/specs/process-lifecycle/design.md) |

## Реализация и проверка

- Точка входа процесса: [`cmd/aegis`](../../cmd/aegis/).
- Композиция ядра: [`internal/core`](../../internal/core/).
- NATS JetStream и KV: [`internal/natsx`](../../internal/natsx/).
- Загрузка и выполнение процедур: [`internal/procedure`](../../internal/procedure/) и [`internal/runner`](../../internal/runner/).
- CEL-окружение: [`internal/celenv`](../../internal/celenv/).
- YouTrack-клиент: [`internal/ticket`](../../internal/ticket/).
- Текущие процедуры и модули: [`procedures/now`](../../procedures/now/).
- Проверяемое поведение закреплено тестами рядом с соответствующими пакетами.

## Ссылки из комментариев в коде

Комментарии в `cmd/`, `internal/` и `tools/` должны быть понятны без истории разработки. Комментарий, фиксирующий контракт, сначала локально объясняет правило, а затем ссылается на его текущий источник через относительный от корня репозитория путь и стабильный идентификатор требования:

```go
// The listener opens only after all consumers are ready.
// See openspec/specs/process-lifecycle/spec.md, IF-15.
```

Для нормативного поведения используется `spec.md`. Соседний `design.md` используется только для решения или границы реализации, которые сами не являются требованием; ссылка на design указывает точный Markdown-заголовок:

```go
// Consumers are registered in dependency order before the HTTP listener starts.
// See openspec/specs/process-lifecycle/design.md, "Startup".
```

Ссылка должна соблюдать следующие правила:

- объяснение остаётся рядом с кодом; одного идентификатора или пути недостаточно;
- по возможности указывается одно владеющее требование, а второе текущее требование добавляется только на стыке двух контрактов;
- design-заголовок указывается только для обоснования, специфичного для реализации;
- используются относительные от корня репозитория пути, чтобы ссылку можно было найти в checkout;
- запрещены ссылки на архивные документы разработки, старые stage/spec-пути, идентификаторы тест-кейсов, слова владельца, сессии, раунды, циклы и исторические решения;
- устаревшая ссылка не сохраняется только потому, что окружающий код по-прежнему работает правильно.

Обычным комментариям, объясняющим механику без утверждения о продуктовом или реализационном контракте, ссылка не нужна. Для тестов действует то же правило, если комментарий утверждает обязательное поведение; локальные пояснения fixture и helper остаются без ссылок, если внешний контракт не нужен для их понимания.
