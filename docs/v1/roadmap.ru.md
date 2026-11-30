# Направления развития aegis

> Это русский перевод. Основная английская версия: [roadmap.md](roadmap.md).

## Статус документа

Этот roadmap перечисляет возможные направления после v1. Он не задаёт сроков, порядка выполнения или утверждённого поведения. Каждое направление требует отдельного решения и OpenSpec change до изменения production-кода или активных процедур.

## Настраиваемая идентичность алерта

В v1 идентичность равна только `labels.alertname`. Следующее поколение linking может позволить процедуре учитывать environment и object labels, объединять варианты одного check или, наоборот, разделять одинаковые alertname разных объектов.

До реализации необходимо определить:

- канонический набор labels для каждой группы правил;
- поведение при отсутствующих labels;
- совместимость существующих `link.*`, membership и ticket index;
- способ миграции открытых links.

## Защита от дублирования внешних эффектов

Текущий at-least-once flow допускает duplicate issue или comment, когда внешний эффект выполнился, но его результат был потерян. Будущее изменение может добавить conditional store operations, idempotency records или reconciliation с YouTrack.

Решение должно охватить полный commit chain: issue creation, ticket index, link attachment, comments и synthetic closure publication. Добавление отдельного CAS-шага без модели восстановления недостаточно.

## Чистые переходы и изолированные side effects

Будущий runtime может разделить процедуру на pure transition worker и отдельные effect workers. Transition worker будет вычислять CEL над `{state, event}` и получать `{next_state, updated_payload, effect_commands[]}`. Effect workers будут читать типизированные команды из отдельных subjects, выполнять внешние API/database calls и независимо владеть retry, backoff и dead-letter policy.

Само разделение не делает redelivery идемпотентной. Сохранение следующего состояния и публикация следующего события или effect command требуют определённого atomic outbox, deduplication или reconciliation protocol. До замены текущего ordered runner необходимо обеспечить стабильность command identifiers и обработки результатов при retries.

Сложные повторно используемые вычисления можно добавлять как типизированные CEL functions вместо embedded scripts. Такие функции должны оставаться deterministic и side-effect-free, использовать только явные аргументы, иметь unit tests и cost limits; сеть, storage, неявное время и randomness относятся к effect steps или workers.

## Ожидание асинхронного результата

Внешняя операция, которая не укладывается в одну delivery, может переводить процесс в явное waiting state и публиковать команду со стабильными process и correlation identifiers. Transition worker сможет подтвердить входное сообщение после того, как parked state и команда удовлетворят выбранному atomicity protocol.

Result event продолжает процесс только при совпадении process id, waiting state и correlation id. Дубликаты и устаревшие результаты игнорируются детерминированно. Timeout и исчерпание delivery attempts должны становиться явными domain events, создаваемыми отдельно спроектированным scheduler или advisory bridge; roadmap не предполагает конкретный delayed-message header и не преобразует JetStream advisory непосредственно в domain state.

## High availability JetStream и fault tolerance workers

Будущий production profile может использовать нечётный кластер NATS из трёх или пяти nodes в разных failure domains и три replicas для критичных streams и KV buckets. JetStream фиксирует replicated writes через quorum, а KV revisions можно использовать для compare-and-set после расширения Store contract и recovery semantics.

Один durable consumer может обслуживаться несколькими worker instances, чтобы неподтверждённая delivery после acknowledgement deadline перешла другому здоровому instance. Для критичных paths также можно оценить synchronous confirmation consumer ACK. Эти механизмы по-прежнему дают at-least-once processing и требуют описанного выше idempotency protocol.

Replication count, placement, storage capacity, upgrade order, backup/restore, consumer sharing и failure drills являются deployment contracts, а не текущими defaults v1. До того как aegis начнёт от них зависеть, нужны compatibility testing с выбранной версией NATS и OpenSpec change.

Ссылки: документация NATS описывает [persistence JetStream и shared consumers](https://docs.nats.io/concepts/jetstream) и [quorum replication R3](https://docs.nats.io/learn/clustering/). Эти ссылки объясняют доступные механизмы, но не делают их частью текущего контракта aegis.

## Lifecycle и масштабирование процедур

Возможное развитие runtime:

- управляемое хранилище и редактор процедур;
- проверяемая reload-модель без остановки процесса;
- выбор подмножества процедур для отдельного deployment;
- безопасный параллелизм внутри одного consumer;
- versioning и совместимость procedure format.

Нужно сохранить readiness-гарантию: процедура не должна получать события до полной загрузки и готовности её зависимостей.

## Наблюдаемость и эксплуатационная устойчивость

Будущая production-hardening работа может включать:

- Prometheus-compatible NATS metrics;
- метрики процедуры, delivery и external calls;
- dead-letter или иной управляемый разбор abandoned messages;
- retention и cleanup policy для data bucket;
- capacity limits, replication, backup и disaster recovery;
- диагностику накопившихся consumers и stale indexes.

Эти изменения должны отделять наблюдаемость от содержимого webhook и секретов.

## Runbook automation

Процедуры могут развиться от ticket creation к выполнению машинно-проверяемых шагов runbook:

- запросы метрик и логов;
- комментарии с собранным evidence;
- timers и повторные проверки;
- уведомления и эскалация;
- поиск recurring problems;
- контекст предыдущих тикетов.

Конкретные запросы, thresholds, интервалы, escalation channel и граница человеческого решения пока не определены и не являются частью roadmap.

## CMDB и внешнее обогащение

Возможное обогащение тикета включает client/component/maintenance context из CMDB и связанных read-only систем. До проектирования нужны стабильный API contract, сетевой путь, authentication model, data ownership и правила обработки отсутствующих или устаревших данных.

Roadmap не фиксирует конкретные URL, credentials, legacy-system cutover или форму `integration_get`.

## Grafana и визуальный контекст

Будущая процедура может добавлять к свежему тикету ссылки или изображения релевантных Grafana panels. До реализации необходимо определить надёжное отображение alert → dashboard/panel, доступный render API, ограничения количества/размера вложений и retry semantics.

Roadmap не утверждает конкретные annotations, dashboard tags, panel limits или новый step syntax.

## Прототипы `procedures/later/`

Файлы в [`procedures/later/`](../../procedures/later/) и [`procedures/templates/runbook-procedure.later.yaml`](../../procedures/templates/runbook-procedure.later.yaml) можно использовать как материал при подготовке будущих proposals. Они не входят в загружаемый комплект `procedures/now/`, не являются спецификацией и не подтверждают, что описанные в них steps, CEL functions или integrations будут реализованы.

## Что намеренно не определено

Этот документ не устанавливает:

- тексты и custom fields будущих production tickets;
- routing по `team`, `severity` или environment;
- правила объединения Major/Critical и связанных alerts;
- автоматическую closure policy по Alertmanager state;
- recurring threshold и problem-ticket workflow;
- reopened-ticket policy;
- точные timers, queries и escalation rules;
- search по истории тикетов;
- синтаксис будущих procedure steps и CEL extensions.
