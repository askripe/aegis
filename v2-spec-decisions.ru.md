# Aegis v2 — поздние решения и пробелы нормативного текста

Срезы фазы 0 зафиксированы в [файле фактов](v2-transformation-facts.ru.md#зафиксированные-срезы-фазы-0). Этот реестр дополняет [карту по ID](v2-spec-provenance.ru.md). Он показывает, где закрепились исторические и поздние решения, а также где требуется семантическая сверка. Имена тестов и комментарии являются доказательствами для анализа. Действующий контракт задают `openspec/specs/*/spec.md` и согласованная применимость профиля. В этой фазе проверка статическая. Результаты старых прогонов привязаны к своим срезам.

## Поправки после обеих дельт

| Решение | Статус | Текущее основание и оставшаяся проверка |
|---|---|---|
| Черновой вопрос о legacy callback в `5519d6d` | Заменено | В `2886d82` принято обязательное `changed_at`, `7d014ab` реализовал и проверил. Актуальные `ING-4`, `ING-10`, `RV-3`, `RV-8`, `RV-12`, `RV-22`, `CLM-12`. Legacy `MIG-6` требует подлинный timestamp при replay. |
| Чистая установка v2.0, legacy удаляем отдельной работой v2.1 | Условно | `b1a1071`, [профиль](docs/v2/clean-install.md), `IF-15`, `ING-9`, `STR-8`. Нативный старт использует `provision` и штатный host. `MIG-*` применяются при выборе миграции. Границы rollback и compaction сверить в фазе 1. |
| Равенство окон дедупликации JetStream и ingress | Внесено | `10d8515`, `IF-7`, `IF-14`, `ING-5`, `ING-12`. Целевой тест проверял меньший и больший фактический duplicate window. |
| Финальный итог начатой внешней записи после deadline | Внесено | `10d8515`, `EFC-10`, `EFC-18`, `PRIM-17`, `YTE-8`. Сценарий про `uncertain` уточнён с учётом проверки начатой записи и окончательного `write_not_confirmed`. |
| Текст повтора и ключ элемента агрегации | Внесено | `53e4269`, `YT-9`, `TKM-7`, `RV-18`, `AGG-2`. Отдельный текст теперь описан на уровне элемента. Итоговый комментарий может содержать несколько элементов. |
| Разделение платформенных хранилищ и bootstrap consumers | Внесено | `acd4684`, `IF-15`, `ING-9`, `STR-8`. `799ed6b` проверил штатные типы и активные pulls в Docker. |
| 16 КиБ JSON-encoded payload | Внесено | `24f5116`, `AGG-2`, `AGG-6`. Отдельно ограничен итог композиции семьи. |
| Каталог runbooks конкретной установки | Внесено | `cb96b99`, `GRL-17`, `GRL-21`. Runtime валидирует локальные mappings, точная проверка внутреннего каталога относится к CI. `932026b` заменил старое ожидание loader-теста. |
| Статус proposal и источник текущих требований | Внесено | `03cee6a`, [индекс](openspec/project.md). Дельты уже применены. Цитаты и внешние обсуждения требуют классификации при сверке. |
| Обработка времён повторов в CAS-тесте | Внесено в доказательство | `932026b` заставил тестовый harness учитывать задержку, которую вернул движок. Из этого коммита не следует новое runtime-правило. |

## Вопросы из исторических предложений

Группы ниже покрывают `B-1`–`B-16` и `O-1`–`O-7`. Указанные `B-*`, `Q-*` и `O-*` относятся к именам в исходных документах. История, подробности и исходные ссылки на ID сохранены в [вопросах архитектуры](openspec/changes/add-aegis-v2/questions.md) и [вопросах enrichment](openspec/changes/add-alert-enrichment/questions.md).

| Источник | Статус | Контракт и граница проверки |
|---|---|---|
| `B-1`, `Q-2896`–`Q-2899` | Внесено | `CMD-2`, `CMD-5`, `CMD-6`, `CMD-10`, `CMD-13`–`CMD-20`, `ING-4`, `OBS-10`. Сверить замкнутый набор verbs, отдельные allowlists, молчание при отказе и защиту от выполнения отредактированного комментария. |
| `B-2`, `Q-2901`–`Q-2904` | Внесено, исход записи уточнён | `CMD-19`, `RCN-1`–`RCN-17`, `EFC-18`, `YTE-7`, `YTE-8`, `YTE-22`. Отчёт без записи и принудительное исправление имеют разные эффекты. Окончательный исход write, повтор с тем же маркером и истечение сверяются с поздним `10d8515`. |
| `B-3`, `Q-2905` | Внесено | `AGG-1`, `AGG-5`, `AGG-9`, `AGG-11`, `AGG-12`, `YTE-16`–`YTE-18`, `TKM-7`, `TKM-12`. Агрегация и сохранение режима append принадлежат модулям. YouTrack effector выполняет запрошенные операции. |
| `B-4`, `Q-2906`–`Q-2908` | Условно | `LNM-5`, `LNM-16`, `STR-7`–`STR-9`. Индивидуальный TTL применяется нативно. Компактация закрытых эпизодов в чистом профиле выключена. Условия migration cleanup применяются отдельно. |
| `B-5`, `Q-2909` | Внесено | `HST-4`, `IF-18`, `MIG-10`, `REG-3`, `REG-5`. Проверить rolling restart и взаимодействие ревизий. Тонкие правила регистрации в реализации отмечены ниже. |
| `B-6`, `Q-2910` | Условно | `MIG-7`, `MIG-8`, `STR-9`. Семидневное окно относится к процедуре миграции и её очистке. Локальная регрессия v2 не доказывает rollback при миграции. |
| `B-7`, Telegram | Условно | Вне v2.0 по `CMD-13` и набору маршрутов `ING-2`. Отдельно от поддержки YouTrack. |
| `B-8`, `Q-2911`–`Q-2913` | Внесено | `YTE-2`, `YTE-4`–`YTE-6`, `YTE-9`–`YTE-13`, `YTE-19`–`YTE-21`, `CMD-3`, `CMD-15`. Проверить точный marker search, собственные комментарии и allowlists. Реальные права и задержка индекса требуют отдельно привязанной проверки. |
| `B-9`, `Q-2914` | Внесено | `RLM-7`, `RLM-10`, `RLM-11`, `REG-5`. Нужна сверка деградации общего rate store и условий возвращения к штатному режиму. |
| `B-10`, `Q-2915` | Внесено | `LNM-15`, `CMD-8`, `LNM-2`. Проверяется цепь alert → link → open episode → ticket. |
| `B-11`, `Q-2916` | Внесено | `TKM-9`, `TKM-12`, `TKM-17`, `TKM-19`, `RV-19`. Политика snooze и poll лежит в ticket. Синтетическое закрытие следует актуальному state-контракту. |
| `B-12`, `Q-2917`–`Q-2919`, `Q-2925` | Условно | `IF-14`, `STR-4`, `STR-7`, `STR-8`, `ING-5`, `RCN-6`, `RCN-7`, `OBS-9`, `OBS-12`, `OBS-14`. Общий контракт JetStream отделить от топологии и значений конкретной установки. Backup принадлежит платформе. Нагрузочную цель прежние локальные тесты не измеряли. |
| `B-13`, продолжение `Q-2925` | Внесено | `OBS-1`–`OBS-15`, `IF-25`, `ING-13`, `OBX-9`, `MOD-23`, `RLM-11`. Сверить span, метрику, alert и dashboard по фактическим точкам входа. |
| `B-14`, `Q-2941`–`Q-2946` | Внесено, порядок внешней записи уточнён | `TKM-2`, `TKM-15`, `YTE-22`, `YT-5`, `LNM-14`, `LNM-17`, `CLM-2`–`CLM-4`, `EFR-28`, `EFR-29`, `RCN-17`. Маркер сохраняется, операция по нескольким links атомарна по контракту компенсации. Порядок завершающей записи сверить с `B-15`. |
| `B-15`, `Q-2948`–`Q-2957`, `Q-2973` | Заменено в старых вариантах, актуальное правило внесено | `EFR-28`, `EFR-29`, `LNM-17`, `CMD-16`–`CMD-18`, `CLM-11`, `RCN-4`, `RCN-9`. Последняя запись в YouTrack, компенсация и `compensation_failed` при частичном внешнем результате проверяются по актуальной редакции. Старый вариант `relink` не использовать как правило. |
| `B-16`, платформенный NATS | Условно | `IF-14`, `IF-15`, `STR-4`, `STR-8`, `ING-7`, `ING-9`, `MIG-3`. Владение настройками хранилищ остаётся у платформы. Имена и история частной инсталляции требуют отделения от переносимого контракта. |
| `O-1`, renderer | Условно | `PRIM-9`, `PRIM-20`, `ENR-17`, `GRL-24`. Зафиксировано состояние базового профиля с выключенным renderer. Для включения нужны доказательства работы сервиса и ограничения профиля. |
| `O-2`, права YouTrack | Условно | `GRL-24`, `PRIM-22`. Это допущение о живом окружении, которое проверяется на выбранном проекте. Локальный double такие права не подтверждает. |
| `O-3`, изображения без cluster scope | Нужно решение | `ENR-5`, `GRL-10`, `GRL-11`, `PRIM-9`. Вопрос содержал предположение о допустимости изображений. Для профиля с renderer нужно подтвердить допустимые границы данных. |
| `O-4`, интервалы и число enrichment slices | Внесено как текущие значения | `ENR-8`, `ENR-9`, `GRL-17`, `GRL-29`. Сверить defaults поставляемых настроек и поведение при предельных значениях. |
| `O-5`, идентичность alert | Внесено в неизменённый профиль | `LNK-3`, `ENR-4`, `ENR-5`, `ENR-27`. Один `alertname` может собирать события разных окружений. Настраиваемая идентичность требует отдельного решения. |
| `O-6`, fallback Grafana API | Условно | `PRIM-5`, `PRIM-20`, `GRL-20`. Текущий GET-контракт и деградация в ссылки при отсутствии маршрута. Исключение для POST или прямого datasource в действующий контракт не внесено. |
| `O-7`, backfill | Условно | `ENR-3`, `ENR-25`, `GRL-29`, `EFR-21`. Чистый старт не переносит открытые тикеты v1. Исключение при перезапуске истёкшего процесса нужно сверить отдельно от первичного backfill. |

## Правила, которые тесты формулируют точнее OpenSpec

| Наблюдение | Статус | Где проверять и что уточнить |
|---|---|---|
| Первый pull effector должен появиться за 5 секунд. Иначе старт завершается ошибкой. | Нет нормативного текста для точной границы | [Код](cmd/aegis/v2_effector.go#L929) и `TestF1077EffectorFirstPullTimeoutFailsStart` в [тесте](cmd/aegis/a4_2_v1_test.go#L425). `EFC-16` задаёт порядок старта, но не этот таймаут и результат отказа. Обсудить, входит ли граница в контракт. |
| Некорректные метаданные одного delivery завершаются попыткой `Term`, остальные сообщения из batch продолжают обрабатываться. | Нет нормативного текста для точного действия | [Effector](cmd/aegis/v2_effector.go#L1139), `TestF1147ReceiveTerminatesDeliveryWithoutMetadata`, [тест host](internal/effectrt/a4p7_q1_test.go). `IF-24` требует обработку проблем метаданных без описания границы batch. Сверить одинаковое поведение ролей и ошибку при самом `Term`. |
| Временная ошибка pull даёт WARN с подавлением повторов на consumer и сбросом после успешной доставки. | Нет нормативного текста для точного правила WARN | [Код effector](cmd/aegis/v2_effector.go#L637), `TestF1144EffectorPullFailureRateLimited`, `TestF1142ProcessConsumerPausesAfterTransientPullFailure`, [runbook](docs/v2/runbook.md#9-signals-storage-and-observability). `IF-22` описывает terminal failure, `IF-24` — общий lifecycle. Уточнить, какие лог и метрики являются обязательными. |
| Host выполняет финальные действия после drain, а effector имеет отдельное окно settlement и deregistration. | Нужно решение о наблюдаемых границах | [Runbook](docs/v2/runbook.md#1-process-roles-and-readiness), [тест host](internal/host/a4p4_t1_post_drain_test.go), [тест процесса](cmd/aegis/a4p4_t1_stop_test.go). `HST-6`, `EFC-16` и `IF-21` описывают общий порядок. Сверить фактические бюджеты с гарантиями остановки и termination grace манифестов. |
| При одинаковой ревизии новая версия таблицы заменяет её entries целиком. Rejection удаляет entries этой ревизии. Поддерживаемая старая ревизия продолжает обслуживаться. | Нужно уточнение `EFC-15` и `PRIM-24` | [Тест регистрации](cmd/aegis/efc15_template_revisions_test.go) и [хранилище шаблонов](internal/effectors/primitive/templates.go). OpenSpec описывает сохранение принятых ревизий и full ID. Не описаны все случаи повторной записи, выбора entry и удаления. |
| Дополнительный datasource UID связан с ревизией settings, а смена UID в host не требует перезапуска effector. | Условно, часть правила живёт в runbook | [Тест смены UID](cmd/aegis/f1061_revision_datasource_test.go), [регистрация](cmd/aegis/v2_grafana.go#L366), `EFC-15`, `PRIM-24` и [runbook](docs/v2/runbook.md#10-deployment-inventory-and-configuration-rollout). Сверить расположение контракта и поведение при отклонённой ревизии. |
| Отдельные типы остаются заблокированными при ready host. | Внесено, но требует двусторонней сверки | `REG-8`, `HST-6`, `IF-15`, тест чистого старта. Надо проверить readiness, регистрацию и активный fetch раздельно в каждом выбранном профиле. |
| Ordered bus path ещё работает через host-адаптер. CLI без `--roles` отдельно может запускать v1 core. | Условно, граница отдельных путей требует сверки | `PRC-15`, `IF-18`, [CLI](cmd/aegis/main.go), [адаптер](cmd/aegis/v2_ordered.go). Описать применимость по пути, сохраняя решение отложить legacy removal до v2.1. |
| Поставляемый профиль enrichment включает один pilot profile, renderer выключен. | Нужно решение о поставляемом профиле | [Настройки](procedures/settings/enrichment.yaml), `ENR-1`, `ENR-29`, `GRL-24`. Историческое указание «deploy dark» не равно отсутствию текстового enrichment. Локальный нейтральный тест не устанавливает live-готовность пилота. |
| В текущих требованиях встречаются отсылки к удалённым ID и условиям старого cutover. | Условно | Примеры `LNM-11`/`LNK-18`, `TKM-13`/`YT-19`, `CLM-14` и ранее удалённые `RV-*`. Историческое пояснение допустимо как происхождение. Действующее предусловие нужно сверить с текущим ID в фазе 1. |

Пункты «нужно решение» являются входом в семантическую сверку. Они не заменяют решения владельца и не меняют текущий контракт в фазе 0.

## Индекс указателей на решения в коде и тестах

В срезе fa18c86 найдено 166 строк с явными ссылками на решение или обсуждение владельца в 100 файлах. Индекс сохраняет переходы к источникам для фаз 1–2. Совпадение по указателю само по себе не устанавливает наличие требования, а отсутствие указателя не исключает правила, живущего только в коде.

| Файл | Строки |
|---|---|
| [cmd/aegis/a4_1_grafana_retry_test.go](cmd/aegis/a4_1_grafana_retry_test.go) | [25](cmd/aegis/a4_1_grafana_retry_test.go#L25) |
| [cmd/aegis/a4_2_v1_test.go](cmd/aegis/a4_2_v1_test.go) | [76](cmd/aegis/a4_2_v1_test.go#L76), [213](cmd/aegis/a4_2_v1_test.go#L213), [254](cmd/aegis/a4_2_v1_test.go#L254), [420](cmd/aegis/a4_2_v1_test.go#L420) |
| [cmd/aegis/a4p4_t1_stop_test.go](cmd/aegis/a4p4_t1_stop_test.go) | [15](cmd/aegis/a4p4_t1_stop_test.go#L15), [49](cmd/aegis/a4p4_t1_stop_test.go#L49), [116](cmd/aegis/a4p4_t1_stop_test.go#L116) |
| [cmd/aegis/a4p5_s1_settling_record_test.go](cmd/aegis/a4p5_s1_settling_record_test.go) | [16](cmd/aegis/a4p5_s1_settling_record_test.go#L16), [48](cmd/aegis/a4p5_s1_settling_record_test.go#L48) |
| [cmd/aegis/a4p6_r1_test.go](cmd/aegis/a4p6_r1_test.go) | [214](cmd/aegis/a4p6_r1_test.go#L214) |
| [cmd/aegis/a4p7_q1_test.go](cmd/aegis/a4p7_q1_test.go) | [97](cmd/aegis/a4p7_q1_test.go#L97), [165](cmd/aegis/a4p7_q1_test.go#L165) |
| [cmd/aegis/a5p1_x4_core_unreadable_test.go](cmd/aegis/a5p1_x4_core_unreadable_test.go) | [18](cmd/aegis/a5p1_x4_core_unreadable_test.go#L18) |
| [cmd/aegis/d211_variables_check_test.go](cmd/aegis/d211_variables_check_test.go) | [44](cmd/aegis/d211_variables_check_test.go#L44) |
| [cmd/aegis/efc15_template_revisions_test.go](cmd/aegis/efc15_template_revisions_test.go) | [22](cmd/aegis/efc15_template_revisions_test.go#L22), [122](cmd/aegis/efc15_template_revisions_test.go#L122) |
| [cmd/aegis/f1061_revision_datasource_test.go](cmd/aegis/f1061_revision_datasource_test.go) | [20](cmd/aegis/f1061_revision_datasource_test.go#L20) |
| [cmd/aegis/v2_core.go](cmd/aegis/v2_core.go) | [240](cmd/aegis/v2_core.go#L240) |
| [cmd/aegis/v2_core_pull_test.go](cmd/aegis/v2_core_pull_test.go) | [8](cmd/aegis/v2_core_pull_test.go#L8) |
| [cmd/aegis/v2_domains.go](cmd/aegis/v2_domains.go) | [9](cmd/aegis/v2_domains.go#L9) |
| [cmd/aegis/v2_effector.go](cmd/aegis/v2_effector.go) | [361](cmd/aegis/v2_effector.go#L361), [638](cmd/aegis/v2_effector.go#L638), [746](cmd/aegis/v2_effector.go#L746), [932](cmd/aegis/v2_effector.go#L932), [1140](cmd/aegis/v2_effector.go#L1140) |
| [cmd/aegis/v2_effector_manifest_test.go](cmd/aegis/v2_effector_manifest_test.go) | [210](cmd/aegis/v2_effector_manifest_test.go#L210) |
| [cmd/aegis/v2_grafana.go](cmd/aegis/v2_grafana.go) | [371](cmd/aegis/v2_grafana.go#L371), [372](cmd/aegis/v2_grafana.go#L372), [400](cmd/aegis/v2_grafana.go#L400), [649](cmd/aegis/v2_grafana.go#L649) |
| [cmd/aegis/v2_lifecycle.go](cmd/aegis/v2_lifecycle.go) | [288](cmd/aegis/v2_lifecycle.go#L288), [292](cmd/aegis/v2_lifecycle.go#L292) |
| [cmd/aegis/v2_variables.go](cmd/aegis/v2_variables.go) | [15](cmd/aegis/v2_variables.go#L15) |
| [deploy/config_test.go](deploy/config_test.go) | [203](deploy/config_test.go#L203) |
| [deploy/deployments_test.go](deploy/deployments_test.go) | [566](deploy/deployments_test.go#L566) |
| [deploy/runbook_test.go](deploy/runbook_test.go) | [415](deploy/runbook_test.go#L415), [416](deploy/runbook_test.go#L416), [425](deploy/runbook_test.go#L425), [426](deploy/runbook_test.go#L426), [450](deploy/runbook_test.go#L450), [456](deploy/runbook_test.go#L456), [466](deploy/runbook_test.go#L466), [477](deploy/runbook_test.go#L477), [483](deploy/runbook_test.go#L483), [488](deploy/runbook_test.go#L488), [513](deploy/runbook_test.go#L513), [526](deploy/runbook_test.go#L526) |
| [internal/celenv/process.go](internal/celenv/process.go) | [130](internal/celenv/process.go#L130), [151](internal/celenv/process.go#L151) |
| [internal/celenv/text_helpers.go](internal/celenv/text_helpers.go) | [152](internal/celenv/text_helpers.go#L152) |
| [internal/celenv/ts_valid_test.go](internal/celenv/ts_valid_test.go) | [6](internal/celenv/ts_valid_test.go#L6) |
| [internal/config/v2_datasource_kind_test.go](internal/config/v2_datasource_kind_test.go) | [21](internal/config/v2_datasource_kind_test.go#L21) |
| [internal/config/v2_effector.go](internal/config/v2_effector.go) | [249](internal/config/v2_effector.go#L249) |
| [internal/config/v2_host.go](internal/config/v2_host.go) | [215](internal/config/v2_host.go#L215) |
| [internal/config/v2_host_allowlists_test.go](internal/config/v2_host_allowlists_test.go) | [9](internal/config/v2_host_allowlists_test.go#L9) |
| [internal/config/v2_host_grafana_test.go](internal/config/v2_host_grafana_test.go) | [9](internal/config/v2_host_grafana_test.go#L9) |
| [internal/config/v2_types.go](internal/config/v2_types.go) | [139](internal/config/v2_types.go#L139), [144](internal/config/v2_types.go#L144), [180](internal/config/v2_types.go#L180) |
| [internal/effector/registration.go](internal/effector/registration.go) | [35](internal/effector/registration.go#L35) |
| [internal/effectors/primitive/engine.go](internal/effectors/primitive/engine.go) | [28](internal/effectors/primitive/engine.go#L28), [51](internal/effectors/primitive/engine.go#L51) |
| [internal/effectors/primitive/f1061_revision_datasource_test.go](internal/effectors/primitive/f1061_revision_datasource_test.go) | [27](internal/effectors/primitive/f1061_revision_datasource_test.go#L27) |
| [internal/effectors/primitive/f1158_revision_templates_test.go](internal/effectors/primitive/f1158_revision_templates_test.go) | [43](internal/effectors/primitive/f1158_revision_templates_test.go#L43) |
| [internal/effectors/primitive/f1222_revision_rewrite_test.go](internal/effectors/primitive/f1222_revision_rewrite_test.go) | [7](internal/effectors/primitive/f1222_revision_rewrite_test.go#L7) |
| [internal/effectors/primitive/gates.go](internal/effectors/primitive/gates.go) | [86](internal/effectors/primitive/gates.go#L86) |
| [internal/effectors/primitive/grafana.go](internal/effectors/primitive/grafana.go) | [31](internal/effectors/primitive/grafana.go#L31), [38](internal/effectors/primitive/grafana.go#L38), [39](internal/effectors/primitive/grafana.go#L39) |
| [internal/effectors/primitive/multiline_template_test.go](internal/effectors/primitive/multiline_template_test.go) | [11](internal/effectors/primitive/multiline_template_test.go#L11) |
| [internal/effectors/primitive/p158_p160_revision_routing_test.go](internal/effectors/primitive/p158_p160_revision_routing_test.go) | [8](internal/effectors/primitive/p158_p160_revision_routing_test.go#L8), [58](internal/effectors/primitive/p158_p160_revision_routing_test.go#L58) |
| [internal/effectors/primitive/preflight.go](internal/effectors/primitive/preflight.go) | [119](internal/effectors/primitive/preflight.go#L119) |
| [internal/effectors/primitive/quote_control_test.go](internal/effectors/primitive/quote_control_test.go) | [5](internal/effectors/primitive/quote_control_test.go#L5) |
| [internal/effectors/primitive/templates.go](internal/effectors/primitive/templates.go) | [27](internal/effectors/primitive/templates.go#L27), [33](internal/effectors/primitive/templates.go#L33), [34](internal/effectors/primitive/templates.go#L34), [78](internal/effectors/primitive/templates.go#L78), [84](internal/effectors/primitive/templates.go#L84), [129](internal/effectors/primitive/templates.go#L129), [257](internal/effectors/primitive/templates.go#L257), [288](internal/effectors/primitive/templates.go#L288), [335](internal/effectors/primitive/templates.go#L335), [388](internal/effectors/primitive/templates.go#L388), [519](internal/effectors/primitive/templates.go#L519), [520](internal/effectors/primitive/templates.go#L520), [523](internal/effectors/primitive/templates.go#L523) |
| [internal/effectors/primitive/youtrack.go](internal/effectors/primitive/youtrack.go) | [355](internal/effectors/primitive/youtrack.go#L355) |
| [internal/effectors/youtrack/a4_1_callbudget_test.go](internal/effectors/youtrack/a4_1_callbudget_test.go) | [35](internal/effectors/youtrack/a4_1_callbudget_test.go#L35) |
| [internal/effectors/youtrack/a4_2_v1_test.go](internal/effectors/youtrack/a4_2_v1_test.go) | [44](internal/effectors/youtrack/a4_2_v1_test.go#L44), [110](internal/effectors/youtrack/a4_2_v1_test.go#L110), [160](internal/effectors/youtrack/a4_2_v1_test.go#L160), [270](internal/effectors/youtrack/a4_2_v1_test.go#L270) |
| [internal/effectors/youtrack/a4_3_u1_test.go](internal/effectors/youtrack/a4_3_u1_test.go) | [13](internal/effectors/youtrack/a4_3_u1_test.go#L13) |
| [internal/effectors/youtrack/config.go](internal/effectors/youtrack/config.go) | [105](internal/effectors/youtrack/config.go#L105), [611](internal/effectors/youtrack/config.go#L611) |
| [internal/effectors/youtrack/output_schemas.go](internal/effectors/youtrack/output_schemas.go) | [7](internal/effectors/youtrack/output_schemas.go#L7) |
| [internal/effectrt/a4p6_r1_pull_retry_test.go](internal/effectrt/a4p6_r1_pull_retry_test.go) | [40](internal/effectrt/a4p6_r1_pull_retry_test.go#L40) |
| [internal/effectrt/a4p7_q1_test.go](internal/effectrt/a4p7_q1_test.go) | [15](internal/effectrt/a4p7_q1_test.go#L15) |
| [internal/effectrt/consumer.go](internal/effectrt/consumer.go) | [108](internal/effectrt/consumer.go#L108), [208](internal/effectrt/consumer.go#L208), [227](internal/effectrt/consumer.go#L227), [339](internal/effectrt/consumer.go#L339) |
| [internal/effectrt/d195_empty_registration_test.go](internal/effectrt/d195_empty_registration_test.go) | [5](internal/effectrt/d195_empty_registration_test.go#L5) |
| [internal/effectrt/d214_additional_conflict_test.go](internal/effectrt/d214_additional_conflict_test.go) | [12](internal/effectrt/d214_additional_conflict_test.go#L12) |
| [internal/effectrt/definition.go](internal/effectrt/definition.go) | [1026](internal/effectrt/definition.go#L1026) |
| [internal/effectrt/drain_test.go](internal/effectrt/drain_test.go) | [49](internal/effectrt/drain_test.go#L49) |
| [internal/effectrt/f854_keyed_not_after_test.go](internal/effectrt/f854_keyed_not_after_test.go) | [8](internal/effectrt/f854_keyed_not_after_test.go#L8) |
| [internal/effectrt/registrations_test.go](internal/effectrt/registrations_test.go) | [195](internal/effectrt/registrations_test.go#L195) |
| [internal/effectrt/types.go](internal/effectrt/types.go) | [174](internal/effectrt/types.go#L174), [248](internal/effectrt/types.go#L248) |
| [internal/effectrt/variables.go](internal/effectrt/variables.go) | [75](internal/effectrt/variables.go#L75), [206](internal/effectrt/variables.go#L206) |
| [internal/effectrt/variables_test.go](internal/effectrt/variables_test.go) | [144](internal/effectrt/variables_test.go#L144) |
| [internal/grafanalib/d206_timeout_floor_test.go](internal/grafanalib/d206_timeout_floor_test.go) | [41](internal/grafanalib/d206_timeout_floor_test.go#L41) |
| [internal/grafanalib/d207_comment_fits_aggregate_test.go](internal/grafanalib/d207_comment_fits_aggregate_test.go) | [36](internal/grafanalib/d207_comment_fits_aggregate_test.go#L36), [53](internal/grafanalib/d207_comment_fits_aggregate_test.go#L53) |
| [internal/grafanalib/d215_link_on_every_item_test.go](internal/grafanalib/d215_link_on_every_item_test.go) | [8](internal/grafanalib/d215_link_on_every_item_test.go#L8) |
| [internal/grafanalib/e41_additional_test.go](internal/grafanalib/e41_additional_test.go) | [47](internal/grafanalib/e41_additional_test.go#L47) |
| [internal/grafanalib/highlevel_test.go](internal/grafanalib/highlevel_test.go) | [651](internal/grafanalib/highlevel_test.go#L651), [700](internal/grafanalib/highlevel_test.go#L700), [729](internal/grafanalib/highlevel_test.go#L729) |
| [internal/grafanalib/settings.go](internal/grafanalib/settings.go) | [249](internal/grafanalib/settings.go#L249) |
| [internal/host/a4p4_t1_post_drain_test.go](internal/host/a4p4_t1_post_drain_test.go) | [67](internal/host/a4p4_t1_post_drain_test.go#L67) |
| [internal/host/lifecycle_w1_test.go](internal/host/lifecycle_w1_test.go) | [15](internal/host/lifecycle_w1_test.go#L15), [111](internal/host/lifecycle_w1_test.go#L111) |
| [internal/host/service.go](internal/host/service.go) | [607](internal/host/service.go#L607), [643](internal/host/service.go#L643) |
| [internal/host/zz_wf_enrich_efc15_test.go](internal/host/zz_wf_enrich_efc15_test.go) | [37](internal/host/zz_wf_enrich_efc15_test.go#L37), [327](internal/host/zz_wf_enrich_efc15_test.go#L327) |
| [internal/metrics/definitions.go](internal/metrics/definitions.go) | [53](internal/metrics/definitions.go#L53) |
| [internal/metrics/yte14_test.go](internal/metrics/yte14_test.go) | [7](internal/metrics/yte14_test.go#L7) |
| [internal/migrate/takeover.go](internal/migrate/takeover.go) | [48](internal/migrate/takeover.go#L48) |
| [internal/migrate/takeover_test.go](internal/migrate/takeover_test.go) | [34](internal/migrate/takeover_test.go#L34) |
| [internal/modules/aggregate/f1035_f1049_test.go](internal/modules/aggregate/f1035_f1049_test.go) | [9](internal/modules/aggregate/f1035_f1049_test.go#L9), [55](internal/modules/aggregate/f1035_f1049_test.go#L55) |
| [internal/modules/enrich/d215_link_on_every_item_test.go](internal/modules/enrich/d215_link_on_every_item_test.go) | [8](internal/modules/enrich/d215_link_on_every_item_test.go#L8) |
| [internal/modules/enrich/d241_content_flag_test.go](internal/modules/enrich/d241_content_flag_test.go) | [8](internal/modules/enrich/d241_content_flag_test.go#L8) |
| [internal/modules/enrich/d243_generator_match_test.go](internal/modules/enrich/d243_generator_match_test.go) | [11](internal/modules/enrich/d243_generator_match_test.go#L11) |
| [internal/modules/enrich/f1001_repeat_references_test.go](internal/modules/enrich/f1001_repeat_references_test.go) | [26](internal/modules/enrich/f1001_repeat_references_test.go#L26) |
| [internal/modules/enrich/f1031_registration_targets_test.go](internal/modules/enrich/f1031_registration_targets_test.go) | [11](internal/modules/enrich/f1031_registration_targets_test.go#L11) |
| [internal/modules/enrich/gen_definition.py](internal/modules/enrich/gen_definition.py) | [341](internal/modules/enrich/gen_definition.py#L341), [760](internal/modules/enrich/gen_definition.py#L760), [771](internal/modules/enrich/gen_definition.py#L771) |
| [internal/modules/enrich/requirements_events_test.go](internal/modules/enrich/requirements_events_test.go) | [369](internal/modules/enrich/requirements_events_test.go#L369) |
| [internal/modules/enrich/requirements_lifecycle_test.go](internal/modules/enrich/requirements_lifecycle_test.go) | [348](internal/modules/enrich/requirements_lifecycle_test.go#L348), [383](internal/modules/enrich/requirements_lifecycle_test.go#L383) |
| [internal/modules/enrich/ticket_note_comment_test.go](internal/modules/enrich/ticket_note_comment_test.go) | [167](internal/modules/enrich/ticket_note_comment_test.go#L167) |
| [internal/modules/enrich/zz_wf_enrich_engine_test.go](internal/modules/enrich/zz_wf_enrich_engine_test.go) | [365](internal/modules/enrich/zz_wf_enrich_engine_test.go#L365) |
| [internal/modules/reconcile/a4p2_gate_test.go](internal/modules/reconcile/a4p2_gate_test.go) | [70](internal/modules/reconcile/a4p2_gate_test.go#L70) |
| [internal/modules/reconcile/a4p2_reconcile_test.go](internal/modules/reconcile/a4p2_reconcile_test.go) | [146](internal/modules/reconcile/a4p2_reconcile_test.go#L146) |
| [internal/modules/reconcile/d242_gate_deadline_test.go](internal/modules/reconcile/d242_gate_deadline_test.go) | [12](internal/modules/reconcile/d242_gate_deadline_test.go#L12), [82](internal/modules/reconcile/d242_gate_deadline_test.go#L82) |
| [internal/modules/reconcile/v2_scan_page_bytes_test.go](internal/modules/reconcile/v2_scan_page_bytes_test.go) | [21](internal/modules/reconcile/v2_scan_page_bytes_test.go#L21) |
| [internal/modules/ticket/a4p2_cancel_timers_test.go](internal/modules/ticket/a4p2_cancel_timers_test.go) | [11](internal/modules/ticket/a4p2_cancel_timers_test.go#L11) |
| [internal/natsx/drain_test.go](internal/natsx/drain_test.go) | [13](internal/natsx/drain_test.go#L13) |
| [internal/registry/core.go](internal/registry/core.go) | [156](internal/registry/core.go#L156) |
| [internal/variables/check.go](internal/variables/check.go) | [50](internal/variables/check.go#L50) |
| [internal/variables/d211_deadline_test.go](internal/variables/d211_deadline_test.go) | [51](internal/variables/d211_deadline_test.go#L51) |
| [internal/variables/d234_call_bounds_test.go](internal/variables/d234_call_bounds_test.go) | [72](internal/variables/d234_call_bounds_test.go#L72) |
| [internal/variables/validate.go](internal/variables/validate.go) | [48](internal/variables/validate.go#L48) |
| [openspec/specs/effect-runtime/spec.md](openspec/specs/effect-runtime/spec.md) | [582](openspec/specs/effect-runtime/spec.md#L582) |
| [openspec/specs/module-host/spec.md](openspec/specs/module-host/spec.md) | [47](openspec/specs/module-host/spec.md#L47) |
| [openspec/specs/reconciliation/spec.md](openspec/specs/reconciliation/spec.md) | [208](openspec/specs/reconciliation/spec.md#L208) |
| [procedures/variables/grafana.yaml](procedures/variables/grafana.yaml) | [1](procedures/variables/grafana.yaml#L1) |
