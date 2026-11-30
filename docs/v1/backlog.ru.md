# Текущий backlog aegis

> Это русский перевод. Основная английская версия: [backlog.md](backlog.md).

Backlog содержит самостоятельные незавершённые задачи, актуальные после фиксации v1. Порядок ниже не является приоритетом. Изменение поведения ядра или процедур требует OpenSpec change; deployment-only и documentation-only задачи не меняют normative behaviour.

## B-1 — Добавить Prometheus-compatible NATS metrics exporter

### Результат

Deployment NATS предоставляет Prometheus-format metrics через специализированный exporter, а monitoring scrape направлен на exporter, а не на JSON monitoring endpoint NATS.

### Объём

- добавить exporter рядом с NATS;
- читать локальный NATS monitoring endpoint на порту `8222`;
- публиковать отдельный metrics port;
- направить scrape configuration на metrics port;
- не добавлять credentials или monitoring payload в репозиторий aegis.

### Проверка завершения

- deployment render содержит exporter и его ports;
- metrics endpoint возвращает Prometheus text format;
- monitoring target успешно собирается;
- NATS readiness и aegis connectivity не изменились.

### Зависимость

Deployment definitions находятся вне текущего application-репозитория; перед выполнением нужно указать их актуальный checkout и release ownership.

## B-3 — Обновить helm-unified для deployment aegis

### Результат

Releases `aegis-nats` и `aegis-core` используют согласованную поддерживаемую версию helm-unified вместо исторически закреплённой `4.4.0`.

### Объём

- определить текущую целевую версию chart;
- обновить оба release согласованно;
- повторно render deployment manifests;
- проверить изменения image, ConfigMap, Secret, ports, probes, storage и rollout semantics;
- не применять deployment до отдельного review render diff.

### Проверка завершения

- оба release используют одну утверждённую версию;
- render проходит без ошибок;
- diff не содержит необъяснённых изменений;
- локальная или отдельная тестовая установка становится Ready и проходит v1 verification.

### Зависимость

Нужен актуальный checkout deployment repository и явно выбранная версия helm-unified; этот backlog не объявляет автоматически последнюю версию целевой.

## B-4 — Зафиксировать правило завершающего newline для procedure files

### Проблема

Некоторые deployment templates записывают `configFiles` как YAML block без завершающего newline. Содержимое procedures остаётся валидным, но побайтовое сравнение с файлами [`procedures/now/`](../../procedures/now/) показывает отличие только в последнем переводе строки.

### Результат

Verification явно определяет, является ли завершающий newline частью сравниваемого artifact, и не сообщает ложный content mismatch.

### Допустимые решения

- нормализовать только один завершающий newline при сравнении; или
- документировать отсутствие newline в rendered ConfigMap и сравнивать ожидаемые bytes с этой формой.

Выбран должен быть один вариант; скрывать другие различия нормализацией нельзя.

### Проверка завершения

- одинаковое procedure content с единственным newline-различием проходит проверку;
- любое другое byte difference остаётся видимым;
- правило описано в `docs/v1/operations/verification.md` после создания operations-документации.

## B-5 — Поддержать multi-replica deployment aegis

### Проблема

Текущий production deployment запускает одну реплику aegis. Одновременная работа нескольких application replicas ещё не принята для v1 consumers, state updates, внешних YouTrack effects, readiness и shutdown behaviour.

### Результат

Явно выбранная multi-replica topology обеспечивает доступность application при отказе Pod или rollout без повреждения NATS state и непредусмотренного дублирования YouTrack issues и comments.

### Объём

- выбрать и описать поддерживаемую модель active-active, active-standby или другую replica model;
- проверить concurrent startup и совместимое повторное использование одного stream, KV buckets и durable consumers;
- определить, сериализуют ли существующие consumer settings работу глобально или для throughput требуется безопасное partitioning;
- проверить потерю Pod до и после acknowledgement, JetStream redelivery, graceful termination и rolling replacement;
- определить idempotency или deduplication boundary для внешних side effects до разрешения конкурентного исполнения, способного их повторить;
- добавить deployment-level настройки replicas, disruption budget, scheduling, readiness и termination без связывания application availability с изменением NATS topology.

Любое изменение processing, acknowledgement, state-transition или side-effect semantics требует отдельного OpenSpec change до реализации.

### Проверка завершения

- как минимум две replicas становятся Ready с одним persistent NATS state;
- контролируемая потеря Pod и rolling replacement сохраняют ingestion и procedure processing;
- stream, buckets, links, memberships, ticket indexes и consumer configuration остаются совместимыми;
- принятые concurrency и redelivery scenarios не создают необъяснимых duplicate external effects;
- local или isolated-cluster verification и проверенный rollback завершены до production scaling.

### Зависимость

Нужны утверждённая replica/concurrency model и deployment environment, в котором можно управлять worker failure, redelivery и ответами внешних effects.

## Исключённые записи

Исправление ссылок старых install-документов не входит в текущий backlog: эти документы становятся историческими и не являются частью v1 operations. Сюда также не переносятся прототипы `procedures/later/`, неподтверждённые integrations и уже завершённые этапы разработки.
