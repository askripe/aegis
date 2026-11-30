# Aegis v2 — журнал аудита OpenSpec

**Состояние.** Последний проверенный каталог `reconciliation` (Y-1-1656). Следующий по плану — `aggregation` (Y-1-1657).

Срез для проверки — `243087a94bb497676a4d15c6a3b1da48c2d26ab0`. Справочная реализация и предыдущие тестовые срезы зафиксированы в [плане префаз](v2-prephase-plan.ru.md). Перечни ID ниже сняты из Git на базовом срезе. Ссылки на файлы ведут к текущей рабочей копии.

**Инвентарь.** 25 каталогов, 471 активный ID и 2 справочных ID. Наличие ID в перечне означает, что он входит в область сверки.

## Порядок проверки каталога

1. **Определить путь и режим.** В начале раздела записать штатные точки входа, применимые Go и YAML/CEL, настройки включения и связанные каталоги. Для каждого условного правила указать, когда оно действует в чистой установке, опциональном профиле или совместимом режиме.
2. **Пройти от реализации к OpenSpec.** Для каждого наблюдаемого правила записать условие, результат, место в коде и применимый ID. Включить значения по умолчанию, пределы, ошибки, повторы и восстановление, где они влияют на результат. Если соответствующего ID нет, записать «отсутствует» и указать каталог, в котором должно быть правило.
3. **Пройти от OpenSpec к реализации.** Проверить условия и результаты сценариев каждого активного ID из перечня. Переиспользовать строку первого прохода, если она покрывает тот же сценарий. Если один ID даёт разные результаты в разных условиях, записать их отдельными строками. Справочные ID проверить на предмет ссылок из действующих требований и отмечать отдельно от активных.
4. **Уточнить силу доказательства.** В колонке теста указывать точный тест или сценарий, срез и наблюдаемый результат. Для прежнего прогона на другом срезе указать, какие проверяемые пути совпадают. Если есть только статическая сверка или тест с заглушкой, написать, что именно они подтверждают и что остаётся непроверенным. Дополнительные запуски Go и Python выполнять в Docker.
5. **Записать расхождения без исправлений.** Указать конкретное условие, фактический и ожидаемый результаты, места в реализации и OpenSpec и каталог-владелец. Сквозное расхождение подробно описать у владельца, в остальных каталогах указать имя его раздела и ID. Вопросы по контракту записать для сводки и продолжить сверку остальных правил.

| Статус строки | Когда ставить |
|---|---|
| Совпадает | Реализация даёт описанный результат при тех же условиях. |
| Отсутствует | Наблюдаемому правилу реализации не нашлось требования. |
| Описано неполно | Правило есть, но часть условий, результатов или границ не описана. |
| Расходится | При одном условии реализация и требование дают разные результаты. |
| Условный режим или legacy | Запись относится к указанному режиму или к историческому контракту. |
| Не подтверждено | Доказательств для вывода недостаточно. В строке указан оставшийся непроверенным сценарий. |

Каталог готов к отметке в плане, когда его область и штатные пути записаны, каждый активный ID учтён в таблице, а у каждого пробела есть конкретное последствие и каталог-владелец. Открытые вопросы и неподтверждённые сценарии остаются видны в таблице. После этого обновить состояние раздела, чеклист и журнал выполнения плана и сделать отдельный коммит.

## Y-1-1648 — ingress

**Состояние.** Проверены все 13 ID. Расхождения и границы доказательств записаны ниже.

**Область проверки из плана.** `internal/ingress`. Маршруты, авторизация, ограничения тела, `changed_at`, идентичность webhook, HTTP-ответ после PubAck, ошибки, readiness и остановка.

**Активные ID (13).** `ING-1`, `ING-2`, `ING-3`, `ING-4`, `ING-5`, `ING-6`, `ING-7`, `ING-8`, `ING-9`, `ING-10`, `ING-11`, `ING-12`, `ING-13`. [Спецификация](openspec/specs/ingress/spec.md)

**Штатный путь.** `--roles=ingress` загружает конфигурацию и credentials источников, проверяет существующие stream и stage durable, получает лимит NATS и поднимает отдельные hook/admin listeners. В чистой установке оператор подключает источники после проверки потребителей. Shadow использует тот же ingress с другим subject prefix по `IF-18` и `MIG-4`. Границы этого шага — HTTP-роль, её сборка и смежные точки, на которые явно ссылаются `ING-9` и `ING-10`. Подробный аудит каталогов ingestion, linking и reverse-channel выполняется отдельно. [Сборка роли](cmd/aegis/v2_roles.go) · [Настройки](internal/config/v2_ingress.go) · [Профиль](docs/v2/clean-install.md)

**Доказательства.** В текущем прогоне целевые тесты `internal/ingress`, `internal/config`, `internal/natsx` и `cmd/aegis` прошли в Docker на Go 1.26.10 с исходниками среза `243087a`, смонтированными только для чтения. Предыдущий прогон — полная локальная проверка `932026b`. Код указанных штатных путей и приведённых прежних тестов совпадает с текущим срезом. Тесты с заглушками подтверждают поведение на проверяемой границе. Реальные внешние интеграции и Kubernetes rollout в этой проверке не участвовали. [Прежние прогоны](v2-publication-plan.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|
| Ingress запущен отдельно, OTLP выключен, оба источника включены | HTTP-роль отправляет hooks на NATS. Startup читает stream и consumer и заканчивает ветку ingress до открытия KV/Object Store. Штатный deploy задаёт три ingress и два host. | [Сборка ingress](cmd/aegis/v2_roles.go) · [Открытие NATS по роли](internal/natsx/v2_ensure.go) · [Ingress](deploy/ingress.yaml) · [Host](deploy/host.yaml) | Текущий `TestV2LiveIngressWritesNoKVStore` проверяет публикацию и отсутствие новых bucket streams. `TestING_1_IngressRoleBoundary` с заглушкой проверяет три hook-маршрута и моделирует потерю ответа. Предыдущий `TestV2CleanInstallWorkflow` проверял retry через другую реплику на локальном JetStream. Kubernetes-топология не воспроизводилась. | `ING-1`, границы роли и повтор в пределах окна. | Совпадает | Stateless-модель и отсутствие KV у ingress подтверждены в проверенных границах. |
| Для ingress включён OTLP | Штатная роль создаёт exporter и может отправлять trace в отдельный collector по HTTP или gRPC. | [Сборка telemetry](cmd/aegis/v2_roles.go) · [OTLP exporter](internal/telemetry/telemetry.go) | Статическая сверка состава роли. Предыдущие тесты telemetry проверяли отправку к локальному collector отдельно от штатной сборки ingress. | `ING-1` запрещает сетевые вызовы кроме NATS. `OBS-1` и `ING-13` допускают OTLP. | Расходится | При включённом экспорте у ingress есть ещё один сетевой получатель. Владелец ingress, зависимость observability. |
| Доступ к hook listener, неверный метод, неизвестный путь или отсутствующий source | Три точных escaped path и один subject для каждого. На известном включённом hook неверный метод даёт 405 и `Allow: POST`. Неизвестный или выключенный маршрут даёт 404, включая Telegram и варианты с лишним slash или encoded slash. Health endpoints описаны отдельно. | [Маршрутизация](internal/ingress/server.go) · [Загрузка sources](internal/config/v2_ingress.go) | Текущий `TestING_2_HookRoutesAndSubjects` проверяет маршруты, методы, source enablement и subjects. Текущий `TestV2LiveIngressRole` проходит HTTP и JetStream с отдельным admin listener. | `ING-2`, `IF-18`, `IF-19`. | Совпадает | Выключенные и нераспознанные hooks не публикуются. Shadow-prefix относится к условному режиму. |
| Принят Alertmanager hook или аутентифицированный YouTrack hook | Девять полей envelope, UTC с миллисекундами, ID экземпляра, имя principal или `none` и исходный JSON как значение. Заголовки авторизации и адрес клиента в envelope не копируются. NATS MsgID — `in:<dedup_key>`. | [Envelope](internal/ingress/envelope.go) · [HTTP-обработчик](internal/ingress/server.go) | Текущий `TestING_3_HookMessageEnvelope` проверяет точный набор полей, время, JSON, MsgID, отсутствие контрольного HTTP-заголовка и имя principal. | `ING-3`, схема и идентичность. | Совпадает | Схема тела сообщения определена. Проверку размера сообщения см. у `ING-7`. |
| Любой принятый hook, включая выключенный экспорт traces | Помимо MsgID и W3C trace ingress генерирует `Aegis-Hook-At` и `Aegis-Hook-Source`. Они содержат время приёма в epoch ms и имя источника. | [Создание публикации и проверка размера](internal/ingress/server.go) · [Перенос заголовков в NATS](internal/natsx/bus.go) | Текущий `TestING_3_HookMessageEnvelope` требует оба application headers. Предыдущий `TestOBS_LiveCombinedRolesExportEveryRoleMetric` проверяет их в сохранённом сообщении JetStream. | `ING-3` допускает только MsgID и W3C trace. `OBS-9` прямо использует `Aegis-Hook-At`. | Расходится | Получатели видят два служебных заголовка сверх списка `ING-3`. Владелец ingress, зависимость observability. |
| Один Alertmanager body на двух репликах, разные trace/receive time, либо повтор позже окна | Хеш canonical JSON даёт одинаковый `am:` и MsgID. Внутри окна JetStream сохраняет одну публикацию, позже — новую с собственной sequence. | [Canonical JSON и hash40](internal/ingress/envelope.go) · [JetStream publish](internal/natsx/bus.go) | Текущие `TestING_4_HookDeduplicationKeys` моделируют истечение окна и сверяют ключи, `TestIF7MessageIDDeduplication` проверяет новую sequence после окна на реальном JetStream с коротким тестовым окном. | `ING-4`, `ING-5`, `IF-7`. | Совпадает | Это повтор HTTP-входа. Повтор доставки сохранённого webhook относится к `ING-9`. |
| YouTrack state/comment с неверным JSON-типом или отсутствующим ключом | State требует объект со строковым `issue`, boolean `resolved` и целочисленным литералом `changed_at`. Дробь, экспонента, `null`, строка, выход из signed int64 и один `updated_ms` дают 400. Комментарий требует строковые `issue` и `comment_id`. В хеш state идут три значения, в хеш comment — только ID комментария. | [Валидация и ключи](internal/ingress/envelope.go) | Текущий `TestING_4_HookDeduplicationKeys` проверяет векторы, повторы через реплики, 400 и отсутствие попытки публикации. | `ING-4`; правило целого времени есть, лексическая форма и представимый диапазон явно не названы. | Описано неполно | Интеграции нужен точный формат signed int64 без экспоненты или дробной записи. Владелец ingress. |
| После полного чтения body клиент отключился, PubAck потерялся или stream переполнен | Вызов публикации отделён от отмены HTTP и ограничен отдельным deadline. Только после PubAck возвращается 200 с `accepted` и `duplicate`. Ошибка даёт 503 с текстом статуса. Startup проверяет discard-new, 30 d и равенство фактического окна. | [HTTP-ответ и detach](internal/ingress/server.go) · [Проверка stream](internal/natsx/v2_ensure.go) | Текущие `TestING_5_PublicationDeduplicationWindowAndAnswer` моделируют timeout и full stream, `TestV2IngressDedupWindowMustEqualStreamDuplicateWindow` проверяет меньшее, большее и равное окно на JetStream. Предыдущий `TestMOD_22_WorkSurvivesClientCancellation` проверяет отдельный сценарий отмены HTTP. | `ING-5`, `IF-6`, `IF-7`, `IF-23`. | Совпадает | Приём 200 подтверждает сохранение hook в JetStream. Контролируемое заполнение реального production stream не проверялось. |
| У platform stream другой `max_bytes`, либо NATS долго отвечает | `6 GiB` используется как значение по умолчанию. Иной лимит даёт предупреждение, но ingress открывается при выполнении обязательных условий. Штатный deadline каждой публикации — 5 s. | [Параметры stream](internal/natsx/v2_ensure.go) · [Предел публикации](internal/ingress/server.go) · [Сборка роли](cmd/aegis/v2_roles.go) | Статическая сверка. Текущий `TestING_5_PublicationDeduplicationWindowAndAnswer` проверяет реакцию на timeout, а не величину штатного deadline. | `ING-5` формулирует 6 GiB как лимит stream и ссылается на `IF-14`, где это default и mismatch является предупреждением. Точное значение deadline в `ING-5` не указано. | Описано неполно | Согласовать формулировку default и задокументировать срок ответа. Владельцы ingress и storage. |
| Запуск с настроенной аутентификацией или запрос без верного секрета | `bearer`, `header`, `basic` и явный `none`. Именованные secrets читаются при запуске. Для Basic имя пользователя совпадает с principal. Неверный запрос получает 401 и отказ без публикации или значения секрета в журнале. | [Загрузка credentials](internal/config/v2_ingress.go) · [Сравнение и отказ](internal/ingress/server.go) | Текущие `TestING_6_PerSourceAuthentication`, `TestIF18IngressCredentialFiles`, `TestRV23_StateHookAuthentication`. | `ING-6`, `IF-18`. | Совпадает | Основной контракт аутентификации и отказ подтверждены. |
| Файл секрета с переводом строки или два имени с одним bearer/header secret | Loader принимает непустой однострочный UTF-8 по абсолютному пути и удаляет один завершающий LF. При одинаковом bearer/header значении выбирается первое совпавшее имя в лексикографическом порядке. | [Чтение файла](internal/config/v2_ingress.go) · [Выбор principal](internal/ingress/server.go) | Файловые ограничения проверяет текущий `TestIF18IngressCredentialFiles`. Правило выбора при одинаковых значениях подтверждено чтением кода. | `ING-6` и `ING-3` определяют named secrets и principal в envelope, но не поведение при совпадающих secrets и нормализацию содержимого файла. | Описано неполно | Эти условия влияют на запуск и на идентичность отправителя в сообщении. Владелец ingress. |
| Запрос под/над лимитом, нечитабельный или невалидный body, либо большой сериализованный envelope | На старте берётся min из `max_body` и `max_payload - 16 КиБ`, по умолчанию `max_body=4 МиБ`. Валидация UTF-8/JSON и ошибки чтения дают 400, превышение лимита тела или сообщения с заголовками — 413 без публикации. Alertmanager JSON без alerts проходит в stage. | [Проверки HTTP и размера публикации](internal/ingress/server.go) · [Передача лимита из NATS](cmd/aegis/v2_roles.go) | Текущий `TestING_7_BodyLimitsAndValidation` проверяет пределы, 1 и 8 МиБ, JSON/BOM и invalid UTF-8, отдельный предел envelope и заголовков. `TestOBS11_OversizedBodyStillClosesTheConnection` проверяет закрытие соединения на переполненном body. | `ING-7`, ограничение сообщения также в `ING-3`. | Совпадает | Ошибочное или слишком большое тело отсеивается до JetStream. Тест 1/8 МиБ подставляет лимит в handler. |
| NATS или stream недоступны, либо процесс начинает завершение | `/readyz` проверяет stream с отдельным таймаутом и переключается сразу при drain. `/livez` не зависит от ответа NATS на hook listener. Во время drain hooks продолжают приниматься, затем listener закрывается и ждёт публикации в оставшемся grace. По умолчанию drain 5 s и readiness probe 1 s. | [HTTP probes и drain](internal/ingress/server.go) · [Ролевой lifecycle](cmd/aegis/v2_lifecycle.go) · [NATS probe](internal/natsx/bus.go) | Текущие `TestING_8_ReadinessAndGracefulStop` и `TestING8RoleProcessWaitsForInFlightPublication` подтверждают поведение локального HTTP и ролевой остановки. Три kube-реплики под длительной нагрузкой не проверялись. | `ING-8` и `IF-19` описывают endpoints и drain, но не предел вызова readiness в 1 s. | Описано неполно | Основной порядок соблюдается. Поведение при медленном INFO-запросе зависит от неуказанного предела. Владелец ingress. |
| Хранилище готово, но stage durable ещё отсутствует | Ingress отклоняет запуск до появления durable. Provision и штатный host обеспечивают его создание, штатная конфигурация задаёт `MaxAckPending=32`. Проверка существования durable сама по себе не подтверждает, что consumers активно читают. | [Проверки ingress и создание durable](internal/natsx/v2_ensure.go) · [Профиль допуска traffic](docs/v2/clean-install.md) | Текущие `TestIF15IngressStartupFailsNamingStageIngest` и `TestIngressAndHostNameTheSameStageConsumer`. Предыдущий `TestV2CleanInstallBootstrap` проверял штатных consumers и активный fetch в локальном JetStream. | `ING-9`, `IF-15`. | Совпадает | Проверка активного чтения остаётся условием допуска источников при установке. |
| Stage сохранил запись и опубликовал один алерт, затем получил повтор того же webhook после потери ACK | Stage повторяет публикацию с тем же record и MsgID. После истечения окна JetStream может дать новую sequence, хотя record ещё есть. Встроенной проверки ранее сохранённой публикации в stage нет. | [Публикации stage](internal/ingest/stage.go) · [MsgID JetStream](internal/natsx/bus.go) | Текущий `TestIF7MessageIDDeduplication/same_id_after_window_is_independent` подтверждает возможность новой записи. Предыдущий `TestING_9_AlertmanagerFanoutStage` моделирует crash с тестовой дедупликацией без срока жизни. Сквозной stage-to-link повтор после окна не воспроизведён. | `ING-9` обещает отсутствие второго события при redelivery без оговорки. `IF-7` гарантирует дедупликацию публикации внутри окна. | Расходится | После истечения окна JetStream может сохранить второй event. Владелец ingress совместно с event-bus. Реакция linking проверяется в Y-1-1652. [Предыдущий разбор](v2-spec-consistency.ru.md) |
| Workflow hook, poll, reconciliation или command сообщают о закрытии | Closure и command слушают state/comment соответственно. Poll и reconcile используют время resolution из YouTrack и общий `in:yts:` ключ. Для команды используется `cmdclose:`, исходный timestamp берётся из результата записи. Runtime подставляет идентификатор публикующего экземпляра и нормализует `received_at`. | [Closure](procedures/processes/closure.yaml) · [Ticket](procedures/processes/ticket.yaml) · [Reconcile](procedures/processes/reconcile.yaml) · [Command](procedures/processes/command.yaml) · [Заполнение envelope](internal/effectrt/publication_stamp.go) | Текущий `TestING_10_YouTrackHookConsumers` проверяет только workflow-сторону с заглушкой. Предыдущие `TestRV_19_SyntheticClosureEvent`, `TestRCN9RepairPrinciplesAndStateMismatch`, `TestCMD18_ChangedAtIsTheWriteResolutionTime` и `TestING10SyntheticHookCarriesPublishingInstance` проверяют смежные части по отдельности. | `ING-10`, `ING-4`, `CMD-18`, `CLM-12`. | Совпадает | Формат и ключ согласованы для подтверждённого resolution. |
| В результате внешней записи команды отсутствует timestamp изменения | Ветка команды не публикует synthetic closure event без `changed_at`. Poll отвергает ненулевой resolution вне допустимого диапазона 2000–2099 как ошибку опроса. HTTP ingress проверяет signed int64 и такого диапазона не применяет. | [Условная публикация](procedures/processes/command.yaml) · [Проверка poll](procedures/processes/ticket.yaml) · [Проверка ingress](internal/ingress/envelope.go) | Предыдущий `TestCMD18_CommitWithoutResolutionTimeDeclinesTrigger` проверяет отсутствие публикации. Границы poll сопоставлены статически. | `ING-10` требует реальный resolution timestamp, но не определяет отрицательный результат или отличие диапазонов HTTP и poll. | Описано неполно | Источник synthetic events должен явно описать условие, при котором событие не выйдет, и проверку диапазона. Владельцы ticketing и commands, ссылка из ingress. |
| PubAck успешен или hook отклонён, публикация вернула ошибку | INFO содержит source/type/dedup/duplicate/sequence. WARN 400/401/404/405/413 содержит route/status/reason. ERROR 503 содержит route и класс ошибки, без текста ошибки NATS, HTTP body или auth-значений. У отказа до открытия hook span нет trace IDs. | [Логи ingress](internal/ingress/server.go) · [Начало hook span](internal/ingress/trace.go) | Текущие `TestING_11_IngressOutcomeRecords` и `TestOBS7HookLogRecordsCarryTraceID`. Они проверяют поля, дубликат, отказы и отсутствие контрольных секретов. | `ING-11`, формат trace IDs в `OBS-7`. | Совпадает | Операционные события различимы по статусу и классу ошибки. |
| Выбор окна перед подключением Alertmanager | Процесс валидирует настройку 2–60 min, default 10 min, и сравнивает её с фактическим duplicate window при старте. Интервалы Alertmanager проверяет оператор вне ingress. Clean-install guide просит сопоставить окно и интервалы. | [Валидация конфигурации](internal/config/v2_ingress.go) · [Проверка stream](internal/natsx/v2_ensure.go) · [Чистая установка](docs/v2/clean-install.md) | Текущие `TestIF18ConfigurationDefaultsAndBoundaries` и `TestV2IngressDedupWindowMustEqualStreamDuplicateWindow`. Конфигурация реальных receivers в этом шаге не читалась. | `ING-12`: настройка подтверждена, проверка 15/5/<2 min относится к оператору. Нормативный текст связывает допуск с историческим rollout. | Условный режим или legacy | При следующей правке уточнить применимость operator gate для чистой установки и оставить проверку интервалов явно операторской. Владелец ingress. |
| Валидный, отсутствующий или испорченный входной W3C trace, либо retry с другим trace | Ingress сохраняет валидный родительский trace или создаёт новый, передаёт W3C через NATS, исключает его из MsgID и игнорирует невалидный заголовок без логирования значения. Экспорт можно выключить, сохранив propagation. | [Trace на HTTP](internal/ingress/trace.go) · [NATS headers](internal/natsx/bus.go) | Текущие `TestING_13_TraceContextOnHookMessages` и `TestOBS6IngressReceiveSpan` проверяют propagation на границе handler и span. Тест retry с trace A/B использует заглушку, общий дедуп реального JetStream подтверждён `TestIF7MessageIDDeduplication`. | `ING-13`, trace identity и обработка входа. | Совпадает | Новый trace запроса retry не заменяет trace исходной сохранённой публикации внутри окна. |
| Реальная публикация через штатный NATS transport с активным telemetry runtime | Транспорт создаёт дочерний `bus.publish` и инъецирует его контекст в JetStream. Trace ID общий, а span ID в сообщении принадлежит `bus.publish`. | [Инъекция контекста](internal/natsx/bus.go) · [Штатная передача telemetry в NATS](cmd/aegis/v2_roles.go) | Предыдущий `TestV2LiveOneTracePerHookPath` проверяет цепочку `ingress.receive → bus.publish → stage.ingest` на встроенном JetStream. Handler-тест без реального транспорта проверяет контекст до этого шага. | `ING-13` требует заголовки ingress span, а `OBS-6` предусматривает producer span. | Расходится | Смена span ID влияет на дерево трассы у получателя. Владелец ingress совместно с observability и event-bus. |

## Y-1-1649 — ingestion

**Состояние.** Сверены 21 активных ID. Пробелы и границы доказательств указаны в таблице.

**Область проверки из плана.** `internal/ingest`. Идентичность записи, сохранение тела, ноль и несколько алертов, схема `MOD-24`, порядок fan-out, потерянный PubAck, повторная доставка и DLQ.

**Активные ID (21).** `MOD-1`, `MOD-2`, `MOD-3`, `MOD-4`, `MOD-7`, `MOD-8`, `MOD-9`, `MOD-10`, `MOD-11`, `MOD-12`, `MOD-13`, `MOD-14`, `MOD-16`, `MOD-18`, `MOD-19`, `MOD-20`, `MOD-21`, `MOD-22`, `IF-23`, `MOD-23`, `MOD-24`. [Спецификация](openspec/specs/ingestion/spec.md)

**Справочные ID.** `MOD-15`.

**Штатный путь и границы.** Штатный Stage.Handle получает сохранённый Alertmanager hook через host driver и общий durable. Shadow меняет префикс событий. HTTP рассматривается только на стыке MOD-10/11/21/22. Прежние тесты — 932026b и целевой прогон MOD-24 на 813a0e4.

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|
| Повтор уже сохранённого webhook или новое сообщение с тем же телом | RecordID использует received_at, dedup_key и stream sequence. Повтор той же sequence обращается к тому же ключу, новая sequence получает новый ULID. | [internal/ingest/stage.go](internal/ingest/stage.go) | Предыдущие TestMOD_1, TestMOD_2 и TestMOD_3 проверяют форму ключа, энтропию, повтор и независимость записей. Сверена версия кода. | `MOD-1`, `MOD-2`, `MOD-3` | Совпадает | Дедуп входа внутри окна принадлежит ingress. |
| Некорректный прямой hook или дата вне диапазона ULID | Проверяются версия, тип, источник, ключ, JSON и RFC3339/48-битный диапазон даты. Handler возвращает ошибку до Create. | [internal/ingest/stage.go](internal/ingest/stage.go) | TestMOD_3_RecordKeyAndIdentifier проверяет крайние timestamps и неверное сохранённое время. | `MOD-3` | Описано неполно | Нормативный ID описывает правильную запись. Отдельно описать отказ для прямого сообщения. Владелец ingestion. |
| Create обнаружил существующий ключ | Сравниваются received_at и body рекурсивно, числа сравниваются без округления float64. Совпадение продолжает fan-out, ошибка/несовпадение содержимого приводит к DLQ и terminal settlement после его PubAck. | [internal/ingest/stage.go](internal/ingest/stage.go) · [internal/natsx/loop.go](internal/natsx/loop.go) | Предыдущий TestMOD_4_CollisionRetry проверяет совпадение, разные большие числа, точные десятичные формы и потерянный DLQ PubAck. | `MOD-4`, `MOD-8` | Совпадает | Повтор потерянного DLQ PubAck полагается на окно IF-7. |
| Сохранение принятого JSON | Record сериализуется с ровно четырьмя полями. Path фиксирован, body сохраняется как RawMessage и метаданные HTTP не копируются. | [internal/ingest/stage.go](internal/ingest/stage.go) · [internal/ingress/server.go](internal/ingress/server.go) | TestRecordValueSchemaAndEventPayloadBoundaries и TestING_3_HookMessageEnvelope. | `MOD-7`, `MOD-8` | Совпадает | Порядок и форматирование JSON могут меняться без изменения значения. |
| Пустой/не-массив alerts или несколько элементов | Последний alerts определяет массив. Столько событий, сколько элементов. При нуле record остаётся, handler возвращает успех без fan-out. | [internal/ingest/alert_event.go](internal/ingest/alert_event.go) · [internal/ingest/stage.go](internal/ingest/stage.go) | TestMOD_19_ZeroAlertSuccess и TestAlertEventCountFollowsMOD9 проверяют пустой вход и дубли ключа. | `MOD-9`, `MOD-13`, `MOD-19` | Совпадает | Некорректный элемент массива обрабатывается отдельно по MOD-24. |
| Невалидный HTTP body или размер записи выше предела | Ingress возвращает 400/413 без hook. Исключительный oversized Create из stage уходит в DLQ без alert events и завершается Term после PubAck DLQ. | [internal/ingress/server.go](internal/ingress/server.go) · [internal/ingest/stage.go](internal/ingest/stage.go) · [internal/natsx/loop.go](internal/natsx/loop.go) | TestING_7_BodyLimitsAndValidation, TestMOD_11_OversizedRecord и TestRealJetStreamEncodedPayloadBoundary. | `MOD-10`, `MOD-11` | Совпадает | Отказ DLQ-публикации оставляет доставку на повтор. |
| Ошибка хранилища или незавершённый PubAck первого элемента | Ошибка возвращается до fan-out. Stage consumer делает delayed NAK. Запись должна завершиться первой, event PubAck каждого индекса предшествует следующему. | [internal/ingest/stage.go](internal/ingest/stage.go) · [internal/natsx/loop.go](internal/natsx/loop.go) | TestMOD_12_RecordStoreFailure, TestMOD_18_PersistBeforePublishOrdering; код stage использует NakDelay. | `MOD-12`, `MOD-18` | Совпадает | Таймаут с уже сохранённой записью разрешается через ErrExists и сравнение. |
| Публикация второго элемента ошиблась, а первый уже подтверждён | Subject aegis.alert, ID alertmanager:<id>:<index>. Остановка на первом сбое, повтор от индекса 0. Внутри окна JetStream снимает дубликаты. | [internal/ingest/stage.go](internal/ingest/stage.go) · [internal/natsx/bus.go](internal/natsx/bus.go) | TestMOD_20_EventPublicationFailure моделирует отказ и потерянный PubAck. TestJetStreamHookStageEndToEnd проверяет обычный транспорт. | `MOD-14`, `MOD-16`, `MOD-20` | Описано неполно | Слова «оставшиеся» и «дедуплицирует» требуют явно указать повтор всего списка и границу окна. Основная запись по ING-9 в ingress. |
| HTTP получил PubAck, клиент отключается после upload | 200 содержит только accepted/duplicate. Публикация после полного чтения отделена от отмены HTTP и ограничена своим deadline. Stage работает в отдельном consumer. | [internal/ingress/server.go](internal/ingress/server.go) · [internal/ingest/stage.go](internal/ingest/stage.go) | TestMOD_21_SuccessResponse и TestMOD_22_WorkSurvivesClientCancellation. | `MOD-21`, `MOD-22`, `IF-23` | Совпадает | HTTP-ответ подтверждает приём hook, а не завершение fan-out. |
| Трасса hook валидна, испорчена или отсутствует | Stage создаёт CONSUMER span. Без допустимой трассы начинает новую. Публикации наследуют trace через producer span, служебные hook headers вычисляются из envelope. | [internal/ingest/trace.go](internal/ingest/trace.go) · [internal/ingest/stage.go](internal/ingest/stage.go) | TestMOD_23_TraceContextThroughIngestStage охватывает retry, некорректный context и export none. TestV2LiveOneTracePerHookPath подтверждает родительскую цепочку. | `MOD-23` | Описано неполно | MOD-23 описывает нормальную трассу. Зафиксировать fallback и служебные заголовки у владельца observability, см. ING-3/13. |
| Штатный и некорректный элемент массива | Базовые schema_version/record/alert есть всегда. Допустимые поля копируются только из заданных источников. Ошибка декодирования элемента убирает его проекцию, externalURL уведомления обрабатывается отдельно. | [internal/ingest/alert_event.go](internal/ingest/alert_event.go) · [internal/ingest/stage.go](internal/ingest/stage.go) | На 813a0e4 прошли TestMOD24AlertEventCarriesLinkingInput и TestMOD24AlertEventOmitsMalformedFields с точным сравнением JSON. | `MOD-24` | Совпадает | MOD-15 оставлен справочным. На штатном пути применяется MOD-24. |

## Y-1-1650 — event-bus

**Состояние.** Сверены 11 активных ID. Пробелы и границы доказательств указаны в таблице.

**Область проверки из плана.** `internal/bus`, `internal/natsx`. Sequence и MsgID внутри и после окна JetStream, политики consumers, Ack/NAK/Term, исчерпание доставок и заголовки трассировки.

**Активные ID (11).** `MOD-17`, `IF-6`, `IF-7`, `IF-8`, `IF-9`, `IF-10`, `IF-11`, `IF-12`, `IF-13`, `IF-24`, `IF-25`. [Спецификация](openspec/specs/event-bus/spec.md)

**Штатный путь и границы.** Штатный транспорт — BusV2 над JetStream, роль выбирает consumer и driver. Ordered используют общий natsx loop, process имеет собственный consumer, эффекторы задают отдельные параметры. Доказательства — 932026b и целевой ingress-прогон 243087a.

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|
| Успешная публикация затем доставка | PublishMsg ждёт PubAck и отдаёт stream sequence; доставленное сообщение читает тот же номер из Metadata.Sequence.Stream. | [internal/natsx/bus.go](internal/natsx/bus.go) | TestIF7MessageIDDeduplication и TestIF8DurableSharedConsumerSettings используют реальные JetStream PubAck и доставки. | `MOD-17`, `IF-6` | Совпадает | Sequence сообщения отличается от MsgID приложения. |
| Внутри окна и после окна; recheck | Дубликат внутри окна возвращает оригинальную sequence и Duplicate=true. С тем же MsgID после окна возможна новая sequence. У recheck ключ recheck:<cmd_id>. | [internal/natsx/bus.go](internal/natsx/bus.go) · [internal/natsx/v2_ensure.go](internal/natsx/v2_ensure.go) · [procedures/processes/reconcile.yaml](procedures/processes/reconcile.yaml) | Текущий TestIF7MessageIDDeduplication проверяет обе стороны окна и recheck; TestV2IngressDedupWindowMustEqualStreamDuplicateWindow — hard mismatch. | `IF-7` | Совпадает | Окно не является дедупликацией эффекта после повторного создания сообщения. |
| Пустая установка без готового stream | Host в режиме ensure умеет создать stream. Штатный fresh profile требует заранее подготовленные ресурсы, provision работает check-only по ним. | [internal/natsx/v2_ensure.go](internal/natsx/v2_ensure.go) · [docs/v2/clean-install.md](docs/v2/clean-install.md) | Сценарий host-created проверяет TestIF7MessageIDDeduplication; предыдущий TestV2CleanInstallBootstrap покрывает профиль с подготовленным stream. | `IF-7` | Условный режим или legacy | Разделить инфраструктурный профиль и автоматическое создание, владелец storage совместно с process-lifecycle. |
| Два хоста и одна ordered procedure, либо новый process consumer | Общий durable, explicit ACK, обычный ordered по умолчанию 1/30 s/20 и deliver-new; takeover имеет start sequence. Process consumers используют другой MaxAckPending и CAS процесса. Registry heartbeat — KV. | [internal/natsx/bus.go](internal/natsx/bus.go) · [internal/effectrt/consumer.go](internal/effectrt/consumer.go) · [internal/registry/register.go](internal/registry/register.go) | Предыдущие TestIF8DurableSharedConsumerSettings и TestIF9SerialOrderedHandlingAcrossHosts. Штатный ordered и native process имеют разные гарантии. | `IF-8`, `IF-9` | Условный режим или legacy | Ordered scenario находится вне основной цепочки native link/ticket; scoped режим определяет применимость. |
| Успех, обычный сбой, отказ CAS или delayed NAK | Успех вызывает Ack. У обычных procedure/process ошибка оставляет сообщение до AckWait. CAS задержка и configured NAK идут отдельными ветками. Эффекторный transient использует свой backoff. | [internal/natsx/loop.go](internal/natsx/loop.go) · [internal/effectrt/consumer.go](internal/effectrt/consumer.go) · [internal/effector/processor.go](internal/effector/processor.go) | TestIF11RetryFailedDelivery, TestIF11ProcessHandlerFailureRedeliveredAfterAckWait; настоящая потеря Ack отдельно от успешного handler. | `IF-10`, `IF-11` | Совпадает | Log/metric nak может регистрировать оставленное unsettled сообщение без фактического NAK. |
| Последняя доставка ordered/process и advisory effector | Ordered делает Term и лог; process сначала пытается отправить DLQ, при ошибке не завершает delivery. Effector advisory может сначала передать уже отправленную запись обратно по SCH-6. | [internal/natsx/loop.go](internal/natsx/loop.go) · [internal/effectrt/consumer.go](internal/effectrt/consumer.go) · [internal/scheduler/bridge.go](internal/scheduler/bridge.go) | Предыдущие TestIF12AbandonExhaustedDelivery, TestIF12ProcessConsumerAbandonment, TestSCH6HandBackStage; разные consumers. | `IF-12` | Расходится | Сценарий IF-12 с max_attempts+2 расходится с фактическим MaxDeliver по EFC-5 и hand-back SCH-6 при sent. Владелец event-bus. |
| Длинная попытка эффектора | Heartbeat делает InProgress и завершает ticker с handler, явный progress отдаёт ошибку от NATS. | [internal/natsx/loop.go](internal/natsx/loop.go) · [internal/natsx/bus.go](internal/natsx/bus.go) | TestIF13AcknowledgementProgress покрывает повтор ожидания и ошибку progress. | `IF-13` | Совпадает | Heartbeat для attempt не заменяет deadline. |
| Pull error, остановка, metadata и ack failure | Необработанная metadata даёт Term, failure ack логируется. При остановке outstanding оставляют для redelivery. На штатных драйверах есть разные решения для первого pull, ошибок batch и повторных WARN. | [internal/natsx/loop.go](internal/natsx/loop.go) · [internal/effectrt/consumer.go](internal/effectrt/consumer.go) · [internal/natsx/consumer_gone.go](internal/natsx/consumer_gone.go) | Сверка кода и ранее собранных кейсов первого pull/повреждённого batch; отдельная матрица ролей в v2-spec-decisions.ru.md. | `IF-24` | Описано неполно | IF-24 оставляет «defined actions» без точных границ для startup и runtime. Владельцы event-bus и process-lifecycle. |
| Вход без trace или с malformed trace | V2 transport создаёт валидный root/child, переносит tracestate при наличии. При активной telemetry инъецирует producer span в NATS; reserved headers принадлежат транспорту. | [internal/natsx/bus.go](internal/natsx/bus.go) · [internal/natsx/loop.go](internal/natsx/loop.go) · [internal/bus/trace.go](internal/bus/trace.go) | TestIF25TraceContextHeadersOnEveryBusMessage и TestV2LiveOneTracePerHookPath на предыдущем срезе. | `IF-25` | Совпадает | Различие ingress span vs producer span уже записано у ING-13. |

## Y-1-1651 — storage

**Состояние.** Сверены 18 активных ID. Пробелы и границы доказательств указаны в таблице.

**Область проверки из плана.** `internal/store`, `internal/natsx`. Владельцы записей, ключи, форматы, TTL, права создания ресурсов, проверка существующих ресурсов, Create/CAS, сохранение link и ticket при очистке membership.

**Активные ID (18).** `MOD-5`, `MOD-6`, `IF-1`, `IF-2`, `IF-3`, `IF-4`, `IF-5`, `IF-14`, `LNK-16`, `STR-1`, `STR-2`, `STR-3`, `STR-4`, `STR-5`, `STR-6`, `STR-7`, `STR-8`, `STR-9`. [Спецификация](openspec/specs/storage/spec.md)

**Штатный путь и границы.** Роли открывают собственный набор KV и Object Store через natsx. Policy применяется к нативным KV, legacy адаптер без v2 policy. Provision и внешний platform defaults различаются. Доказательство — полный прогон 932026b.

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|
| Открытие records/data и остальных runtime stores | Каждый KV Store имеет конкретный bucket. Records используют file storage и 7 d. Startup проверяет form, age, subjects/discard, member TTL и Object Store там, где они нужны. Ingress не открывает KV. | [internal/natsx/store.go](internal/natsx/store.go) · [internal/natsx/v2_ensure.go](internal/natsx/v2_ensure.go) | TestIF14StoreCompatibilityAtStartup и TestIF14StoreTableDefaults. Ingress-only проверен отдельно на 243087a. | `MOD-5`, `IF-1`, `IF-14` | Совпадает | Config max_bytes и replicas имеют warning-семантику сверки существующих объектов. |
| Создание существующего/oversized, absent Get, ошибочный key или зависшая операция | Stage применяет Create-only. Преобразование ошибок выделяет ErrExists/ErrTooLarge/ErrNotFound/ErrInvalidKey, v2 policy отдельно режет недопустимые префиксы. Обычные calls bounded 5 s; Watch живёт с caller context. | [internal/natsx/store.go](internal/natsx/store.go) · [internal/store/policy.go](internal/store/policy.go) · [internal/ingest/stage.go](internal/ingest/stage.go) | Тесты в internal/natsx/store_test.go и TestMOD_12_RecordStoreFailure; время Watch установлено статически. | `MOD-6`, `IF-2`, `IF-3`, `IF-4`, `IF-5` | Совпадает | Подписка Watch и короткая операция чтения разные интерфейсы. |
| Прямая запись во внутренний records adapter | Delete запрещён при открытии records. Policy ограничивает префикс, но Put и Update на record.* самим адаптером не исключены; штатный stage их не вызывает. | [internal/natsx/store.go](internal/natsx/store.go) · [internal/natsx/v2_ensure.go](internal/natsx/v2_ensure.go) · [internal/store/policy.go](internal/store/policy.go) | Статическая сверка ветвей Put/Update/Delete и штатного Create. Теста прямой записи records с Put в v2 не найдено. | `MOD-6`, `STR-2` | Описано неполно | Create-only действует на штатном пути, а не как полная защита адаптера. Владелец storage. |
| Provision на пустом stream или startup обычного host | Provision проверяет ресурсы без создания, обычный ensure поддерживает create-if-absent. В конфиге records/streams отклоняются несовместимые жёсткие параметры, отличающийся размер принимается с WARN. Effects policy допускает bridge.*. | [internal/natsx/v2_ensure.go](internal/natsx/v2_ensure.go) · [internal/store/policy.go](internal/store/policy.go) · [docs/v2/clean-install.md](docs/v2/clean-install.md) | TestIF14StoreCompatibilityAtStartup и TestIF14StoreTableDefaults; bridge.* проверен по коду policy и scheduler. | `IF-14` | Описано неполно | Таблица IF-14 оставляет bridge.* вне перечня разрешённых ключей, хотя SCH-6 использует маркеры. Владелец storage, зависимость effect-scheduler. |
| Нативное закрытие и конкурентные записи data | Data policy отклоняет безусловный Put, Update/Delete требуют ненулевую ревизию, конфликт сохраняет победителя. Get отдаёт revision. Legacy Put доступен в адаптере без v2 policy. | [internal/natsx/store.go](internal/natsx/store.go) · [internal/store/policy.go](internal/store/policy.go) · [internal/effectrt/engine.go](internal/effectrt/engine.go) | TestSTR1RevisionConditionedUpdate, TestSTR2RevisionConditionedDelete, TestSTR3RevisionOnRead, TestSTR6RevisionConditionedWritesOnDataBucket. | `LNK-16`, `STR-1`, `STR-2`, `STR-3`, `STR-6` | Расходится | Сценарий LNK-16 с Put применим к старому ordered пути. Native заменяет link через CAS по STR-6/EFR-7. Владелец storage. |
| Создание bucket R3 и запись при сдвинутых часах | Replicas приходят из validated config; Get/Watch/List отдают server Created и revision, server clock наблюдает метаданные. Профиль позволяет 1/3/5 и default 3. | [internal/natsx/v2_ensure.go](internal/natsx/v2_ensure.go) · [internal/natsx/store.go](internal/natsx/store.go) · [internal/store/clock.go](internal/store/clock.go) | TestSTR4ReplicationProfile использует локальный R3. TestSTR5ServerTimestampOnReadWatchAndList проверяет timestamps. | `STR-4`, `STR-5` | Совпадает | Не подтверждает топологию реального production. |
| Создание link, ticket и membership, повтор записи membership | Link и ticket заданы location в data и не получают TTL; membership получает key TTL 120 d default при создании. ErrExists не продляет TTL. Startup проверяет AllowMsgTTL. | [internal/natsx/store.go](internal/natsx/store.go) · [internal/natsx/v2_ensure.go](internal/natsx/v2_ensure.go) · [procedures/processes/link.yaml](procedures/processes/link.yaml) · [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) | TestSTR7RecordLocationForProcessTypes и TestSTR8MembershipKeyTTL. Длительное истечение моделируется сокращённым TTL. | `STR-7`, `STR-8` | Совпадает | Расположение и формат старых record отдельно отмечаются в migration. |
| Закрытие эпизода при выключенной/включённой compaction | При false membership сохраняется. При true runtime создаёт memberc и удаляет старые keys по revision; повтор сохраняет первый результат. В clean profile опция false. Нет проверки факта завершения MIG-7 в консюмере. | [internal/store/compaction.go](internal/store/compaction.go) · [procedures/settings/linking.yaml](procedures/settings/linking.yaml) · [docs/v2/clean-install.md](docs/v2/clean-install.md) | TestSTR9MembershipCompactionOfClosedEpisodes и TestSTR9MembershipCompactionTwoCompactors проверяют compaction, а не факт rollout cutoff. | `STR-9` | Условный режим или legacy | Условие MIG-7 относится к эксплуатационному включению при миграции, флаг является непосредственным runtime gate. Владелец storage. |

## Y-1-1652 — linking

**Состояние.** Сверены 30 активных ID. Пробелы и границы доказательств указаны в таблице.

**Область проверки из плана.** `procedures/processes/link.yaml`. Валидация, ключ link, эпизоды, CAS, membership, старые sequence, attach/close/relink, поля `aegis.link`. Отдельно разобрать повторную публикацию с новой sequence.

**Активные ID (30).** `LNK-1`, `LNK-2`, `LNK-3`, `LNK-4`, `LNK-5`, `LNK-6`, `LNK-7`, `LNK-8`, `LNK-9`, `LNK-10`, `LNK-12`, `LNK-13`, `LNK-14`, `LNM-1`, `LNM-2`, `LNM-3`, `LNM-4`, `LNM-5`, `LNM-6`, `LNM-7`, `LNM-8`, `LNM-9`, `LNM-10`, `LNM-11`, `LNM-12`, `LNM-13`, `LNM-14`, `LNM-15`, `LNM-16`, `LNM-17`. [Спецификация](openspec/specs/linking/spec.md)

**Штатный путь и границы.** Нативный root link на aegis.alert и aegis.sig.link. Сверены shipped CEL, запись data и pending runtime. Доказательства — 932026b и целевой пакет link при 813a0e4. Ordered/snapshot replay только применимость.

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|
| Загрузка native link и два алерта с одним alertname | proc-link подписывается на alert/signal, ключ — SHA-256 строки alertname. Запись data link.<H> без idle, slots и target calls. | [procedures/processes/link.yaml](procedures/processes/link.yaml) | TestLNK1_LinkingConsumer, TestLNK4_LinkKey, TestLNM1_LinkProcessType. | `LNK-1`, `LNM-1`, `LNK-3`, `LNK-4` | Совпадает | Хранимый link переживает тишину. |
| Валидные и невалидные native события | Проверяются version 2, record, index, непустые alertname/status, string labels и starts_at. Хранилище исходных записей не читается. При start невалидный payload даёт decline, при существующем link — outcome bad_payload с прежними состоянием и данными. | [procedures/processes/link.yaml](procedures/processes/link.yaml) | TestLNK2_LinkingInput и TestLNK12_LinkingFailureBoundary; ветка существующей записи сверена по CEL. | `LNK-2`, `LNK-12` | Расходится | LNK-12 ссылается на EFR-14 как на transition error для существующего link. CEL возвращает допустимый outcome, а не ошибку вычисления. Владелец linking. |
| Первый firing, resolved, reopen, гонка новых alert | Данные link принадлежат link. Firing на отсутствующем/закрытом открывает episode, основанный на sequence; open оставляет episode. CAS re-evaluation не даёт одновременно открыть два эпизода. | [procedures/processes/link.yaml](procedures/processes/link.yaml) · [internal/effectrt/engine.go](internal/effectrt/engine.go) | TestLNK5_LinkValue, TestLNK6_LinkingStateOwnership, TestLNK7_EpisodeIdentifier и TestLNM2/3/4. | `LNK-5`, `LNK-6`, `LNK-7`, `LNM-2`, `LNM-3`, `LNM-4` | Совпадает | Порядок concurrent first firing может выбрать другую sequence. |
| Принят обычный alert; commit не удался | Membership создаётся create-or-keep после CAS, событие содержит projection и opened только на открытии. Pending хранит обе операции. ExternalURL и пустой fallback runbook_url уходят в aegis.link. | [procedures/processes/link.yaml](procedures/processes/link.yaml) · [internal/effectrt/engine.go](internal/effectrt/engine.go) | TestLNK9_LinkEvent, TestLNK10_LinkingCommitOrder, TestLNM5_MembershipSideWrite и TestLNM6_OpenedFlagStartsTicketModule. | `LNK-8`, `LNK-9`, `LNK-10`, `LNM-5`, `LNM-6` | Совпадает | Attach разрешается отдельно. При сбое CAS side effects обрабатываются после успешного commit. |
| Повтор того же event ID либо старая sequence после eviction | Runtime отсеивает тот же event ID. Для seq ≤ last_seq CEL делает только create-or-keep membership, не меняет счётчик и не публикует aegis.link. | [procedures/processes/link.yaml](procedures/processes/link.yaml) · [internal/effectrt/engine.go](internal/effectrt/engine.go) | TestLNK13_LinkingRedeliverySafety проверяет повтор ID и seq 812 против 5000. | `LNK-13` | Совпадает | Защита относится к прежней sequence. |
| Тот же record/index повторно опубликован после окна JetStream и получил новую sequence | Для открытого link более высокая sequence идёт в обычный accept и увеличивает members. Membership создаётся с прежним ключом create-or-keep, aegis.link получает новый ID из sequence. | [procedures/processes/link.yaml](procedures/processes/link.yaml) · [internal/ingest/stage.go](internal/ingest/stage.go) | Статическая сверка ветвей CEL. Транспортный тест TestIF7MessageIDDeduplication подтверждает предпосылку, сквозной replay после окна не выполнялся. | `LNK-13`, `LNM-2` | Описано неполно | Нужно явно отделить повтор доставки прежнего события от нового сообщения того же record/index. Главная запись ING-9, владелец поведения linking. |
| Много повторов, downstream отключён или progress прерван | Link хранит счётчики и bounded metadata, не складывает alert bodies и не вызывает внешние targets. Outcome/прогресс формируются в runtime. Отказ downstream сам по себе не блокирует переход. | [procedures/processes/link.yaml](procedures/processes/link.yaml) · [internal/effectrt/engine.go](internal/effectrt/engine.go) | TestLNK14_LinkingProgressPoints и TestLNM10/11/12 на локальном runtime. | `LNK-14`, `LNM-10`, `LNM-11`, `LNM-12` | Совпадает | LNK-18 в LNM-11 — происхождение, не действующее требование. |
| Attach, close или relink с верным и неверным sender, ticket, episode | Attach меняет ссылку и индекс с pending; тот же ticket отвечает успешно, другой или stale получает отказ. Close/relink требуют соответствующих sender и параметров; close с op удерживает TEV-6 до commit. | [procedures/processes/link.yaml](procedures/processes/link.yaml) | TestLNM7_AttachSignal, TestLNM8_CloseSignal, TestLNM9_SignalsOnlyFromDeclaredSenders, TestLNM14_RelinkSignal. | `LNM-7`, `LNM-8`, `LNM-9`, `LNM-14` | Совпадает | Отклонение stale защищает следующий эпизод. |
| Shadow и сравнение с v1 | Definition содержит normal subjects и alias data. Shadow rewrite выполняет host. Список разрешённых различий — правило migration acceptance, не обычный runtime. | [procedures/processes/link.yaml](procedures/processes/link.yaml) · [internal/host](internal/host) | TestLNM13_ShadowModeAndExpectedDifferences; исторический corpus не перепроигрывался. | `LNM-13` | Условный режим или legacy | Migration проверяется отдельно. |
| Reconciliation, membership compaction и group commit/undo | Reconciliation идёт по штатным сигналам, link сам не запускает YouTrack calls. Флаг позволяет compact при завершённом close; rollback восстанавливает прежнее состояние без held TEV-6. | [procedures/processes/link.yaml](procedures/processes/link.yaml) · [internal/store/compaction.go](internal/store/compaction.go) | TestLNM15_LinkCheckChain, TestLNM16_MembershipCompaction, TestLNM17_GroupStepsCommitUndo и TestRuntimeGroup91A. | `LNM-15`, `LNM-16`, `LNM-17` | Совпадает | Флаг compaction и его область записаны в storage. |

## Y-1-1653 — ticketing

**Состояние.** Сверены 46 активных ID. Пробелы и границы доказательств указаны в таблице.

**Область проверки из плана.** `procedures/processes/ticket.yaml`. Создание и повтор, описание по `YT-20`, marker, attach/index, таймеры, агрегация, snooze, relink, события для enrichment.

**Активные ID (46).** `YT-1`, `YT-2`, `YT-3`, `YT-4`, `YT-5`, `YT-6`, `YT-7`, `YT-20`, `YT-9`, `YT-10`, `YT-11`, `YT-12`, `YT-13`, `YT-14`, `YT-16`, `RV-16`, `RV-17`, `RV-18`, `RV-19`, `RV-20`, `RV-21`, `TEV-1`, `TEV-2`, `TEV-3`, `TEV-4`, `TEV-5`, `TEV-6`, `TKM-1`, `TKM-2`, `TKM-3`, `TKM-4`, `TKM-5`, `TKM-6`, `TKM-7`, `TKM-8`, `TKM-9`, `TKM-10`, `TKM-11`, `TKM-12`, `TKM-13`, `TKM-14`, `TKM-15`, `TKM-16`, `TKM-17`, `TKM-18`, `TKM-19`. [Спецификация](openspec/specs/ticketing/spec.md)

**Справочные ID.** `YT-8`.

**Штатный путь и границы.** Native root ticket получает aegis.link, module signals, timers и результаты. Использует shipped ticket.yaml/settings; attach и публикации created/closed владеет link. Доказательства — 932026b и целевой пакет ticket на 9621d9f.

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|
| Нативный ticket стартует на aegis.link с opened true/false | Ключ H:E и location tkr.H.E. Событие без ticket запускает создание, с ticket — open/poll; модули не перечитывают исходный alert/link для create. | [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) | TestYT_1, TestYT_2, TestYT_3, TestTKM_1_TicketProcessType и TestTKM_16_StartByAnyLink. | `YT-1`, `YT-2`, `YT-3`, `TKM-1`, `TKM-16` | Совпадает | Пришедший первым repeat может создать недостающий ticket root. |
| Начальный create при пустом ticket | Short project, summary с episode, описание из полей события, marker по H:E. Пустая строка externalURL сохраняется, отсутствующая отклоняет создание; YT-8 справочный. | [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) · [procedures/settings/ticket.yaml](procedures/settings/ticket.yaml) | TestTKM_2_CreateWithMarker и TestYT_16_ProjectResolutionCache. Пакет ticket прошёл на 9621d9f. | `YT-7`, `YT-20`, `YT-10`, `YT-16`, `TKM-2` | Совпадает | Текст и принадлежность project cache подтверждены. |
| Нет runbook_url, слишком длинный runbook либо не помещается обязательная часть snapshot | Create требует строковый runbook_url, хотя сама строка описания его не использует. Link обычно подставляет пустую строку. Limit snapshot 16 КиБ, runbook свыше 2 КиБ обнуляется, непомещающаяся основа даёт oversized_snapshot. | [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) · [procedures/processes/link.yaml](procedures/processes/link.yaml) | TestTKM_14_NoSecretsOrBodiesInRecords и TestTKM_14_RepeatPayloadsAreBounded; обязательность поля в create прочитана в CEL. | `YT-10`, `TKM-14` | Описано неполно | Не описаны все условия валидации/decline на входе ticket. Владелец ticketing. |
| Create ответил ok или attach конкурирует | Ticket посылает attach; link фиксирует запись, index add_link и публикует TEV-1 как pending. Индекс сохраняет link и links. other_ticket переведёт root на индексированный ticket, stale/closed заканчивает его. | [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) · [procedures/processes/link.yaml](procedures/processes/link.yaml) | TestYT_4, TestYT_5_TicketIndex, TestYT_6_TicketCreationCommitOrder, TestTEV_1/2 и TestTKM_4_AttachHandshake. | `YT-4`, `YT-5`, `YT-6`, `TKM-4`, `TEV-1`, `TEV-2` | Совпадает | После потери PubAck продолжает pending, а не выполняет прямой запрос YouTrack от ticket. |
| Ошибки create, истёкший slot, ручной retry, повтор события | Создание имеет creating/attaching/open/failed/closed, bounded rearm с той же identity, а результат записи разрешает эффектор. Ручной retry ограничен текущим ещё открытым link и источником; progress у runtime. | [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) · [internal/effectrt/engine.go](internal/effectrt/engine.go) | TestYT_11/12/13/14; TestTKM_3_CreateOutcomeOwnedByEffector и TestTKM_15_RetryCreateOnRequest. | `YT-11`, `YT-12`, `YT-13`, `YT-14`, `TKM-3`, `TKM-15` | Совпадает | Поиск после неопределённой записи — обязанность эффектора. |
| Repeat до attach, concurrent repeats, очередной или periodic poll | Latest pending удерживается и coalesces, активен один poll; result определяет синтетическое закрытие или дальнейшую обработку. Periodic timer активен в open и не зависит от snooze, обрабатывает settings predicate. | [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) · [procedures/settings/ticket.yaml](procedures/settings/ticket.yaml) | TestRV_16/17/19/20/21, TestTKM_5/6/19 и TestF1060EveryEntryIntoOpenArmsStatePoll. | `RV-16`, `RV-17`, `RV-19`, `RV-20`, `RV-21`, `TKM-5`, `TKM-6`, `TKM-19` | Совпадает | Отдельная граница диапазона resolved recorded в ingress ING-10. |
| Unresolved repeat, waiting или snooze | Repeat создаёт keyed aggregate item из точного текста. TEV-5 идёт на ok результата либо как snoozed без комментария. Waiting не закрывает slot. Snooze привязан к ticket и H:E. | [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) · [procedures/processes/command.yaml](procedures/processes/command.yaml) | TestRV_18, TestTKM_7/8/9/11 и TestTEV_5_TicketRepeatEvent. | `YT-9`, `RV-18`, `TKM-7`, `TKM-8`, `TKM-9`, `TKM-11`, `TEV-5` | Совпадает | Нативный повтор может соответствовать одному item общей публикации комментария. |
| Закрытие, смена ticket или отключённый enrichment | Link публикует closed по commit; ticket сохраняет завершение outstanding comment items, отменяет poll/неприменимые slots. Relink очищает старую работу и обновляет ticket. Участники не ждут потребителей events. | [procedures/processes/link.yaml](procedures/processes/link.yaml) · [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) | TestTEV_3/4/6, TestTKM_10_Termination и TestTKM_18_RelinkedTicket; base workflow проходил с enrich выключенным. | `TEV-3`, `TEV-4`, `TEV-6`, `TKM-10`, `TKM-18` | Совпадает | TEV-1 не возникает от repeat или закрытия. |
| Загрузка settings и запись результатов | Раздельная схема валидирует настройки poll/create. Runtime логирует outcome; компактный snapshot исключает body/description и ограничивает labels. | [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) · [procedures/settings/ticket.yaml](procedures/settings/ticket.yaml) · [procedures/settings/ticket.schema.json](procedures/settings/ticket.schema.json) | TestTKM_12_Settings, TestSettingsDurationBounds, TestTKM_13_TicketOutcomeRecords и TestTKM_14_NoSecretsOrBodiesInRecords. | `TKM-12`, `TKM-13`, `TKM-14` | Совпадает | Предел snapshot и отдельные условия decline указаны выше. |
| Сопоставление replay с v1 | Нативная реализация имеет агрегацию, периодический poll и новые outcomes. Сравнение исторического корпуса принадлежит миграции. | [procedures/processes/ticket.yaml](procedures/processes/ticket.yaml) · [docs/v2/clean-install.md](docs/v2/clean-install.md) | TestTKM_17_ExpectedDifferencesFromV1 закрепляет перечень ожидаемых различий; повтор выкладки/replay не проводился. | `TKM-17` | Условный режим или legacy | На чистом запуске equivalence не gate. |

## Y-1-1654 — reverse-channel

**Состояние.** Сверены 26 активных ID. Пробелы и границы доказательств указаны в таблице.

**Область проверки из плана.** `procedures/processes/closure.yaml`, вход YouTrack. Источники callback, порядок `changed_at`, повторы, устаревшие события, несколько links на тикет, ожидание ответа, откат, следующий эпизод.

**Активные ID (26).** `RV-3`, `RV-8`, `RV-9`, `RV-10`, `RV-11`, `RV-12`, `RV-13`, `RV-15`, `RV-22`, `RV-23`, `CLM-1`, `CLM-2`, `CLM-3`, `CLM-4`, `CLM-5`, `CLM-6`, `CLM-7`, `CLM-8`, `CLM-9`, `CLM-10`, `CLM-11`, `CLM-12`, `CLM-13`, `CLM-14`, `CLM-15`, `CLM-16`. [Спецификация](openspec/specs/reverse-channel/spec.md)

**Штатный путь и границы.** Штатный closure получает state hooks, ticket-created и внутренние signals. Внешний workflow и legacy ordered путь проверяются по применимости. Прежняя локальная приёмка 932026b использовала тестовый YouTrack.

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|
| Workflow прислал state hook, либо состояние пришло прямо из bus | Ingress authenticates и требует changed_at; CEL требует object, nonempty issue, bool и int, игнорирует stale ≤ last_state_ms. Штатный hook отвечает после PubAck. | [internal/ingress/envelope.go](internal/ingress/envelope.go) · [procedures/processes/closure.yaml](procedures/processes/closure.yaml) | TestRV3_RawWebhookPublication, TestRV8_ClosurePayloadGate, TestRV22_ExternalWorkflowPayload, TestRV23_ExternalDeliveryPrerequisite и TestCLM12_ResolutionOrder. | `RV-3`, `RV-8`, `RV-22`, `RV-23`, `CLM-12` | Описано неполно | Пустой issue проходит HTTP string gate, но закрытие его не принимает. Реальный внешний workflow не проверялся. Владелец reverse-channel совместно с ingress. |
| Resolved раньше attach или по индексу нескольких links | Root keyed по issue. store.get ticket index — единственный read call. Известный link проверяется первым с episode, остальные из links без episode; unknown ожидает TTL. Legacy flat link читается как fallback. | [procedures/processes/closure.yaml](procedures/processes/closure.yaml) | TestCLM1_ClosureProcessType, TestRV9_IndexedClosureDecision и TestCLM2/3/7. | `CLM-1`, `RV-9`, `CLM-2`, `CLM-3`, `CLM-7` | Совпадает | Решение о действительном открытом link принимает link; closure не пишет YouTrack. |
| Нечитаемый либо некорректный результат чтения индекса | Рабочая ветка при failed read повторно arms index при resolved_seen; ошибочная shape индекса завершает skipped с bad_index. Допустимая shapes — links list либо legacy link. | [procedures/processes/closure.yaml](procedures/processes/closure.yaml) | Сверка CEL result branch и TestCLM2_PendingResolution. | `RV-9`, `CLM-2` | Описано неполно | Точный ответ на повреждённый индекс и повторы store.get стоит закрепить в reverse-channel. |
| Close succeeded, stale, отказ CAS или группа не отвечает | Link через CAS фиксирует closed и pending. Runtime исполняет/откатывает group. По истечении двух ожиданий no_answer, проверенные outcomes committed/skipped/compensated. Ручного InProgress у closure нет. | [procedures/processes/closure.yaml](procedures/processes/closure.yaml) · [procedures/processes/link.yaml](procedures/processes/link.yaml) · [internal/effectrt/engine.go](internal/effectrt/engine.go) | TestRV10/11/13 и TestCLM4_Completion, TestCLM11_CloseAnswerWait. | `RV-10`, `RV-11`, `RV-13`, `CLM-4`, `CLM-11` | Совпадает | Group дополняет атомарность одной записи компенсацией между links. |
| Duplicate callback, более старая резолюция, reopen или параллельный close | В пределах окна совпадает ingress MsgID; за ним closure сравнивает last_state_ms. Terminal не открывается от reopen. CAS и group владеют повтором сигнала. | [procedures/processes/closure.yaml](procedures/processes/closure.yaml) · [procedures/processes/link.yaml](procedures/processes/link.yaml) | TestRV12_ClosureRedeliverySafety, TestCLM5_ReopenDoesNotReopen, TestCLM8_Concurrency, TestV2CleanInstallWorkflow. | `RV-12`, `CLM-5`, `CLM-8` | Совпадает | Старый callback не закрывает следующий link episode. |
| Hook, poll, reconciliation или committed close/relink следуют к closure | Все resolution проходят state subject; source берётся по principal и body.source. Command group может выполнять link steps сам, после commit публикует результат для closure; повторный close будет rejected closed/stale. | [procedures/processes/closure.yaml](procedures/processes/closure.yaml) · [procedures/processes/command.yaml](procedures/processes/command.yaml) · [procedures/processes/reconcile.yaml](procedures/processes/reconcile.yaml) | TestRV15_ExclusiveClosureWriter, TestCLM6_SourceComesFromTheBody и TestCLM15/16. | `RV-15`, `CLM-6`, `CLM-15`, `CLM-16` | Совпадает | Ожидаемый rejected от bookkeeping не считается сбоем операции. |
| Pending истёк или настройки неверны | Outcome codes фиксируются переходом; pending_expiry закрывает unknown ticket. Настройки проверяются при load. Классы логов проверяются в штатном host относительно EFR-20. | [procedures/processes/closure.yaml](procedures/processes/closure.yaml) · [procedures/settings/closure.yaml](procedures/settings/closure.yaml) | TestCLM9_ClosureOutcomeRecords и TestCLM13_Settings. | `CLM-9`, `CLM-13` | Совпадает | Хранимых YouTrack bodies нет на этом пути. |
| Старый индекс и v1 closure до завершения migration | Нативный closure ищет legacy index через store.get при необходимости. v1 ordered path сохранён, но чистый профиль запускает native сразу и не ожидает MIG-7. | [procedures/processes/closure.yaml](procedures/processes/closure.yaml) · [procedures/now/closure.yaml](procedures/now/closure.yaml) · [docs/v2/clean-install.md](docs/v2/clean-install.md) | TestCLM10_MigrationOfOpenLinks и TestCLM14_V1Coexistence покрывают отдельные режимы. | `CLM-10`, `CLM-14` | Условный режим или legacy | Слова «only as migration sets it» нужно явно ограничить migration. Пограничный владелец reverse-channel. |

## Y-1-1655 — commands

**Состояние.** Сверены 20 активных ID. Пробелы и границы доказательств указаны в таблице.

**Область проверки из плана.** `procedures/processes/command.yaml`. Приём и идентичность комментария, права, парсинг, каждый глагол, ответы, close/relink и частичный сбой групповой операции.

**Активные ID (20).** `CMD-1`, `CMD-2`, `CMD-3`, `CMD-4`, `CMD-5`, `CMD-6`, `CMD-7`, `CMD-8`, `CMD-9`, `CMD-10`, `CMD-11`, `CMD-12`, `CMD-13`, `CMD-14`, `CMD-15`, `CMD-16`, `CMD-17`, `CMD-18`, `CMD-19`, `CMD-20`. [Спецификация](openspec/specs/commands/spec.md)

**Штатный путь и границы.** Comment subject normal/shadow и root command из поставляемого CEL. Внутренние link writes выполняет group runtime, replies пишет YouTrack effector. Тестовые доказательства из полного локального 932026b.

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|
| Старт, повтор comment_id или исправление текста после первого получения | Ключ yt:<comment_id>. Повтор в retained состоянии блокируется runtime, устаревшие входы отсеиваются по original created_ms; отдельного события edit нет. | [procedures/processes/command.yaml](procedures/processes/command.yaml) · [internal/effectrt/engine.go](internal/effectrt/engine.go) | TestCMD01_ProcessType, TestCMD02_DedupBySourceID и TestCMD02_AdmissionOrder на shipped CEL. | `CMD-1`, `CMD-2`, `CMD-20` | Совпадает | Исправление команды требует нового comment ID. |
| Собственный ответ, цитата, неверный префикс или аргументы | Own login или точный последний marker отсекается. Парсится первая строка. Допустимы help, status, refresh, snooze, unsnooze, check, recreate, close, relink. Ошибки грамматики и аргумента не дают ответа. | [procedures/processes/command.yaml](procedures/processes/command.yaml) · [internal/modules/command/settings.go](internal/modules/command/settings.go) | TestCMD03_OwnOutputMarkerIsExactAndLast, TestCMD04_StrictGrammar, TestCMD05_VerbArgumentRules, TestCMD3OwnLoginFallbackFromManifest. | `CMD-3`, `CMD-4`, `CMD-5` | Совпадает | Аргументы snooze/check/relink проверяются по отдельным правилам. |
| Актор запрещён, сторонний ticket или команда без текущего link | Allowlist загружается по verb. Issue берётся из комментария. store.get проверяет index и текущие ссылки, status/refresh могут проверять enrich; Telegram запуска нет. | [procedures/processes/command.yaml](procedures/processes/command.yaml) · [procedures/settings/commands.yaml](procedures/settings/commands.yaml) | TestCMD06_ShippedAndConfiguredAllowlists, TestCMD07_TicketBinding, TestCMD08_LinkRecordShapes, TestCMD13_TelegramOutOfChange, TestCMD15HostAllowListsAtLoad. | `CMD-6`, `CMD-7`, `CMD-8`, `CMD-13`, `CMD-15` | Совпадает | Help и check all имеют явно заданные исключения из проверки ticket. |
| Принята команда диспетчеризации или check force | Pending signals используют ключ нужного process, unsnooze шлёт until 0. Check формирует report/force с reply_to и стабильным rcnreq ID. Bounds выполняются в принимающих модулях. | [procedures/processes/command.yaml](procedures/processes/command.yaml) · [procedures/processes/reconcile_gate.yaml](procedures/processes/reconcile_gate.yaml) | TestCMD09_DispatchIdentities, TestCMD09_SnoozeDurationBounds, TestCMD12_CostBoundedByTarget, TestCMD19_CheckAndForce. | `CMD-9`, `CMD-12`, `CMD-19` | Совпадает | Ответ об отправке команды не равен завершению целевого процесса. |
| Reply ожидает limiter либо завершается отказом | Прямой youtrack.comment с marker v2:command:<id>, отдельный slot. Waiting обновляет метаданные, срок сохраняется, сбой reply не откатывает dispatch. Outcomes пишет host. | [procedures/processes/command.yaml](procedures/processes/command.yaml) · [internal/effectrt/engine.go](internal/effectrt/engine.go) | TestCMD10_ReplyCallShape, TestCMD11_WaitingReaction и TestCMD14_AuditRecords. | `CMD-10`, `CMD-11`, `CMD-14` | Совпадает | Check делегирует отправку итогового сообщения reconcile. |
| Close/relink нескольким links, успешный или неудачный write step | Группа меняет links, выполняет YouTrack write последним через effector, при сбое компенсирует. После committed синтетический callback с cmdclose использует время внешней записи. | [procedures/processes/command.yaml](procedures/processes/command.yaml) · [procedures/processes/link.yaml](procedures/processes/link.yaml) | TestCMD16_CloseVerb, TestCMD17_RelinkVerb, TestCMD18_ClosureTriggerFromCommands, TestCMD18_ChangedAtIsTheWriteResolutionTime. | `CMD-16`, `CMD-17`, `CMD-18` | Совпадает | Порядок commit, outbox и callback подтверждён для проверенных переходов. |
| Группа committed, но финальное событие без changed_at | Dispatch ответа продолжается, synthetic closure trigger отсутствует. | [procedures/processes/command.yaml](procedures/processes/command.yaml) | TestCMD18_CommitWithoutResolutionTimeDeclinesTrigger закрепляет отсутствие callback. | `CMD-18` | Описано неполно | Нужно закрепить ветку пропуска и условия появления changed_at. Владелец commands, отсылка из ingress ING-10. |

## Y-1-1656 — reconciliation

**Состояние.** Сверены 17 активных ID. Пробелы и границы доказательств указаны в таблице.

**Область проверки из плана.** `reconcile.yaml`, `reconcile_gate.yaml`. Режимы report/force, ключ запуска, источники фактов, категории находок, автоматическое исправление и действия оператора.

**Активные ID (17).** `RCN-1`, `RCN-2`, `RCN-3`, `RCN-4`, `RCN-5`, `RCN-6`, `RCN-7`, `RCN-8`, `RCN-9`, `RCN-10`, `RCN-11`, `RCN-12`, `RCN-13`, `RCN-14`, `RCN-15`, `RCN-16`, `RCN-17`. [Спецификация](openspec/specs/reconciliation/spec.md)

**Штатный путь и границы.** Gate принимает cron/host/operator request и заводит reconcile run. Собираются данные из store и YouTrack; отчёт и эффекторы — через runtime. Доказательства из 932026b, без обращения к live YouTrack.

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|
| Запрос, startup/cron или повтор в пределах run/min_interval | Gate держит run на scope, принимает report/force, проверяет вход и bounds, подхватывает watchdog при истечении. Settings валидируют cron и режим. | [procedures/processes/reconcile_gate.yaml](procedures/processes/reconcile_gate.yaml) · [procedures/processes/reconcile.yaml](procedures/processes/reconcile.yaml) · [procedures/settings/reconcile.yaml](procedures/settings/reconcile.yaml) | TestRCN1ProcessTypesAndTriggers, TestRCN2OneRunPerScope, TestRCN8Modes, TestRCN13Settings и TestRCN1MalformedRequestsDeclineBadPayload. | `RCN-1`, `RCN-2`, `RCN-8`, `RCN-13` | Совпадает | Force доступен только явным запросом с валидными значениями repair. |
| Сбор страниц и сопоставление ticket/index/эффектов | В read calls запрашиваются reduced fact fields. Находки делятся на пять групп и сшиваются по marker/ticket, не по summary или description. | [procedures/processes/reconcile.yaml](procedures/processes/reconcile.yaml) | TestRCN3FactCollectionThroughReadOperations, TestRCN4FindingCategories, TestReconcileReducedFactsScaleAndBudget. | `RCN-3`, `RCN-4`, `RCN-5` | Совпадает | Один finding может быть непроверяем при неполном наборе исходных фактов. |
| Перед repair, частичный run или таймаут страницы/отказ sink | Первый объект и report event предшествуют repair. Сохраняются частичные факты и stopped.at/reason; есть bounded retry страницы и отдельно ограниченные повторные sends/отказы sink. Clean result не посылает summary без настройки или reply_to. | [procedures/processes/reconcile.yaml](procedures/processes/reconcile.yaml) | TestRCN6ReportFirst, TestRCN7ReportSinks, TestF1068PartialReportNamesWhereCollectionStopped, TestReconcileExpiredScanPagesRetryPerCursor, TestF818ReplySinkFailuresAreBounded, TestF819InitialReportFailuresAreBounded. | `RCN-6`, `RCN-7`, `RCN-10` | Описано неполно | RCN-6 описывает базовую отчётную форму, RCN-10 общие бюджеты. Форма stopped и поведение каждого sink требуют явного контракта reconciliation. |
| Незакрытый link с resolved ticket, sent без done или link без ticket | Force выдаёт synthetic state с исходным resolved, guarded set_state, recheck вместо повторной записи и retry_create для подходящего существующего ticket process. Прямых исправлений link/KV нет. | [procedures/processes/reconcile.yaml](procedures/processes/reconcile.yaml) | TestRCN9RepairPrinciplesAndStateMismatch, TestRCN14RepairOfSentNoDone, TestRCN15RepairOfLinkNoTicket и TestEFC19ReconcileRecheckReachesTheEffector. | `RCN-9`, `RCN-14`, `RCN-15` | Совпадает | Восстановление записи остаётся у владельца эффекта. |
| Marked issue не привязан или ticket index указывает на другой ticket | Путь зависит от текущего link и episode. Допустимый незакрытый link может запросить recreate. Для дублей применяются настроенные state/link type через эффекторы, иначе находка остаётся для оператора. | [procedures/processes/reconcile.yaml](procedures/processes/reconcile.yaml) | TestRCN16RepairOfMarkedNoLink, TestRCN17RepairOfTicketUnbound и TestRCNRepairsUseConfiguredForceValues. | `RCN-16`, `RCN-17` | Совпадает | Переназначение ticket не выполняется напрямую из reconcile. |
| Получен waiting или процесс записывает результат | Waiting не потребляет slot/deadline. Outcome переводит на сбор/завершение/отказ и виден в структурированных логах. | [procedures/processes/reconcile.yaml](procedures/processes/reconcile.yaml) · [procedures/processes/reconcile_gate.yaml](procedures/processes/reconcile_gate.yaml) | TestRCN11WaitingReaction и TestRCN12ReconciliationOutcomeRecords. | `RCN-11`, `RCN-12` | Совпадает | Формат положительных и отрицательных исходов проверен на локальном runtime. |

## Y-1-1657 — aggregation

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `aggregate.yaml` и настройки. Семейства, ключ вызова, лимит входа 16 КиБ, границы batch, таймеры, идентичность item, повтор с тем же marker, результат каждого участника.

**Активные ID (12).** `AGG-1`, `AGG-2`, `AGG-3`, `AGG-4`, `AGG-5`, `AGG-6`, `AGG-7`, `AGG-8`, `AGG-9`, `AGG-10`, `AGG-11`, `AGG-12`. [Спецификация](openspec/specs/aggregation/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1658 — effect-runtime

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/effectrt`, `internal/celenv`. Входы и выходы переходов, CAS, атомарность pending, ID вызовов, дедлайны, слоты, устаревшие ответы, keyed calls, групповые операции и лимиты.

**Активные ID (29).** `EFR-1`, `EFR-2`, `EFR-3`, `EFR-4`, `EFR-5`, `EFR-6`, `EFR-7`, `EFR-8`, `EFR-9`, `EFR-10`, `EFR-11`, `EFR-12`, `EFR-13`, `EFR-14`, `EFR-15`, `EFR-16`, `EFR-17`, `EFR-18`, `EFR-19`, `EFR-20`, `EFR-21`, `EFR-22`, `EFR-23`, `EFR-24`, `EFR-25`, `EFR-26`, `EFR-27`, `EFR-28`, `EFR-29`. [Спецификация](openspec/specs/effect-runtime/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1659 — effect-scheduler

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/scheduler`. Lease, создание и отмена таймеров, повторное срабатывание, cron, advisory о MaxDeliver, потерянный advisory и восстановление после перезапуска.

**Активные ID (9).** `SCH-1`, `SCH-2`, `SCH-3`, `SCH-4`, `SCH-5`, `SCH-6`, `SCH-7`, `SCH-8`, `SCH-9`. [Спецификация](openspec/specs/effect-scheduler/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1660 — outbox

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/outbox`. Порядок commit/flush, guard, сироты, фиксированные ID, повтор после окна, чистка, отдельный outbox и pending в записи процесса.

**Активные ID (9).** `OBX-1`, `OBX-2`, `OBX-3`, `OBX-4`, `OBX-5`, `OBX-6`, `OBX-7`, `OBX-8`, `OBX-9`. [Спецификация](openspec/specs/outbox/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1661 — effector-contract

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/effector`, `cmd/aegis/v2_effector.go`. Command/result, размеры сообщений, consumers, sent/done, дедлайны, retry/DLQ, регистрация, остановка, конечный исход записи.

**Активные ID (19).** `EFC-1`, `EFC-2`, `EFC-3`, `EFC-4`, `EFC-5`, `EFC-6`, `EFC-7`, `EFC-8`, `EFC-9`, `EFC-10`, `EFC-11`, `EFC-12`, `EFC-13`, `EFC-14`, `EFC-15`, `EFC-16`, `EFC-17`, `EFC-18`, `EFC-19`. [Спецификация](openspec/specs/effector-contract/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1662 — rate-limiting

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/limiter` и вызовы из effectors. Ключи и общие лимиты, CAS, пауза после 429, hold/defer/refuse, попытки, waiting signals, недоступное хранилище.

**Активные ID (12).** `RLM-1`, `RLM-2`, `RLM-3`, `RLM-4`, `RLM-5`, `RLM-6`, `RLM-7`, `RLM-8`, `RLM-9`, `RLM-10`, `RLM-11`, `RLM-12`. [Спецификация](openspec/specs/rate-limiting/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1663 — effector-primitives

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/effectors/primitive`. Входы, результаты и ошибки каждой операции, бюджеты внешних вызовов, render, blobs, маркеры и восстановление записи после потери ответа.

**Активные ID (22).** `PRIM-1`, `PRIM-2`, `PRIM-3`, `PRIM-4`, `PRIM-5`, `PRIM-6`, `PRIM-7`, `PRIM-8`, `PRIM-9`, `PRIM-10`, `PRIM-11`, `PRIM-12`, `PRIM-13`, `PRIM-14`, `PRIM-15`, `PRIM-16`, `PRIM-17`, `PRIM-18`, `PRIM-19`, `PRIM-20`, `PRIM-22`, `PRIM-24`. [Спецификация](openspec/specs/effector-primitives/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1664 — youtrack-effector

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/effectors/youtrack`. Операции, Aegis ID, надёжный промах поиска, блокировки, create/comment/attach, set_state, доступ к проектам, итог записи.

**Активные ID (21).** `YTE-1`, `YTE-2`, `YTE-3`, `YTE-4`, `YTE-5`, `YTE-6`, `YTE-7`, `YTE-8`, `YTE-9`, `YTE-10`, `YTE-11`, `YTE-12`, `YTE-13`, `YTE-14`, `YTE-16`, `YTE-17`, `YTE-18`, `YTE-19`, `YTE-20`, `YTE-21`, `YTE-22`. [Спецификация](openspec/specs/youtrack-effector/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1665 — grafana-library

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/grafanalib` и модульные YAML. Профили, подстановки, datasources, схемы вызовов, ограничения окон и рендера, деградация в текст, проверки установки и внутреннего профиля.

**Активные ID (29).** `GRL-1`, `GRL-2`, `GRL-3`, `GRL-4`, `GRL-5`, `GRL-6`, `GRL-7`, `GRL-8`, `GRL-9`, `GRL-10`, `GRL-11`, `GRL-12`, `GRL-13`, `GRL-14`, `GRL-15`, `GRL-16`, `GRL-17`, `GRL-18`, `GRL-19`, `GRL-20`, `GRL-21`, `GRL-22`, `GRL-23`, `GRL-24`, `GRL-25`, `GRL-26`, `GRL-27`, `GRL-28`, `GRL-29`. [Спецификация](openspec/specs/grafana-library/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1666 — enrichment

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `enrich.yaml` и настройки. Create/repeat/close, профиль, полное и частичное обогащение, интервалы и пределы, заморозка плана, таймауты и выключение функции.

**Активные ID (28).** `ENR-1`, `ENR-2`, `ENR-3`, `ENR-4`, `ENR-5`, `ENR-6`, `ENR-7`, `ENR-8`, `ENR-9`, `ENR-11`, `ENR-12`, `ENR-13`, `ENR-14`, `ENR-15`, `ENR-16`, `ENR-17`, `ENR-18`, `ENR-19`, `ENR-20`, `ENR-21`, `ENR-22`, `ENR-23`, `ENR-24`, `ENR-25`, `ENR-26`, `ENR-27`, `ENR-28`, `ENR-29`. [Спецификация](openspec/specs/enrichment/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1667 — registry

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/registry`. Manifest, catalog, heartbeat, версии и ревизии, доступность операций, принятие и отклонение регистрации, несовпадение версий.

**Активные ID (14).** `REG-1`, `REG-2`, `REG-3`, `REG-4`, `REG-5`, `REG-6`, `REG-7`, `REG-8`, `REG-9`, `REG-10`, `REG-11`, `REG-12`, `REG-13`, `REG-14`. [Спецификация](openspec/specs/registry/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1668 — module-host

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/host`, `cmd/aegis/v2_host.go`. Загрузка и отбор типов, общие consumers, ожидание регистрации, первый fetch, readiness, остановка и shadow subjects.

**Активные ID (9).** `HST-1`, `HST-2`, `HST-3`, `HST-4`, `HST-5`, `HST-6`, `HST-7`, `HST-8`, `HST-9`. [Спецификация](openspec/specs/module-host/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1669 — process-lifecycle

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `cmd/aegis/v2_lifecycle.go`, `internal/config`, `deploy/`. Запуск ролей, provision, потеря NATS, терминальные ошибки, завершение, конфигурация и readiness.

**Активные ID (8).** `IF-15`, `IF-16`, `IF-17`, `IF-18`, `IF-19`, `IF-20`, `IF-21`, `IF-22`. [Спецификация](openspec/specs/process-lifecycle/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1670 — observability

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/telemetry`, `internal/metrics`, журналы компонентов. Трассировка, spans, поля логов, метрики, кардинальность и исключение чувствительных данных.

**Активные ID (15).** `OBS-1`, `OBS-2`, `OBS-3`, `OBS-4`, `OBS-5`, `OBS-6`, `OBS-7`, `OBS-8`, `OBS-9`, `OBS-10`, `OBS-11`, `OBS-12`, `OBS-13`, `OBS-14`, `OBS-15`. [Спецификация](openspec/specs/observability/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1671 — procedure-runtime

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/procedure`, `internal/runner`, `procedures/now/`. Ordered DSL, ошибки загрузки и выполнения, применимость каждого правила к чистому и совместимому режимам.

**Активные ID (23).** `PRC-1`, `PRC-2`, `PRC-3`, `PRC-4`, `PRC-5`, `PRC-6`, `PRC-7`, `PRC-8`, `PRC-9`, `PRC-10`, `PRC-11`, `PRC-12`, `PRC-13`, `PRC-14`, `PRC-15`, `PRC-16`, `PRC-17`, `PRC-18`, `PRC-19`, `PRC-20`, `PRC-23`, `PRC-24`, `PRC-25`. [Спецификация](openspec/specs/procedure-runtime/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|

## Y-1-1672 — migration

**Состояние.** Ожидает проверки.

**Область проверки из плана.** `internal/migrate`, команды migration и replay, shadow-конфигурации. Фактически поддерживаемые сценарии, исторические инструкции, обязанности provision, общие для чистого старта.

**Активные ID (10).** `MIG-1`, `MIG-2`, `MIG-3`, `MIG-4`, `MIG-5`, `MIG-6`, `MIG-9`, `MIG-7`, `MIG-8`, `MIG-10`. [Спецификация](openspec/specs/migration/spec.md)

| Условие или сценарий | Фактическое поведение | Код или YAML | Тест, срез и граница доказательства | ID и правило OpenSpec | Статус | Последствие и каталог-владелец |
|---|---|---|---|---|---|---|
