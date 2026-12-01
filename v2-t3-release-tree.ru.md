# Инвентарь релизного дерева v2.0.0

## Срез и статус

Y-3-1770. Исходный срез `7da9f81` в рабочей `v2`, 989 отслеживаемых файлов. Источники состава — [основной план](v2-transformation-plan.ru.md), аудит раскрытия в [предыдущем плане](v2-publication-plan.md) и фактические ссылки и читатели в Git. Ниже зафиксирован список для согласования перед Y-3-1771. Входной коммит сборки и tree ID кандидата записываются в Y-3-1771. Результаты проверки этого tree ID записываются в Y-3-1772.

## Исключения из дерева кандидата

| Было | Стало | Судьба и почему |
|---|---|---|
| `production-update-plan.md`, `production-update-record.md`, `verification/deployment/` (10 файлов) | Чистая установка, runbook и локальные проверки | 12 путей исключаются из кандидата. Боевые скрипты, настройки и доказательства остаются в рабочей ветке. Удалить входящую ссылку из `verification/docker/README.md`. |
| `v2-prephase-plan.ru.md`, `v2-prephase-audit.ru.md`, `v2-transformation-plan.ru.md`, `v2-transformation-facts.ru.md`, `v2-spec-consistency.ru.md`, `v2-spec-decisions.ru.md`, `v2-spec-provenance.ru.md`, `v2-publication-plan.md`, `v2-t3-ing-9-design.ru.md`, `v2-t3-release-tree.ru.md` | Текущие спецификации и нейтральная трассировка | Девять существующих рабочих файлов и этот инвентарь исключаются из кандидата. Они сохраняют ход работы и внутренний контекст в `v2`. Рабочий `docs/v2/openspec-review.ru.md` отсутствует в Git и не попадает в сборку. |
| `openspec/changes/add-aegis-v2/` (32 файла), `openspec/changes/add-alert-enrichment/` (20), `docs/v2/spec-id-ledger.md` | `openspec/specs/`, `openspec/project.md`, `docs/v2/traceability.md` | 53 пути исключаются. Согласованные контракты и ID уже перенесены в действующую спецификацию. Сохранить `openspec/changes/.gitkeep`. Убрать ссылки на дельты и ledger из индекса. Перенести перечень выведенных ID в индекс. |
| `procedures/later/` (12 файлов), `procedures/templates/runbook-procedure.later.yaml` | Действующие определения и общие шаблоны | 13 путей исключаются. Штатные загрузчики читают рабочие каталоги определений и модулей. `procedures/now/` используется v1 Compose и тестами, поэтому остаётся. Сохранить текст о будущих возможностях в обоих v1 roadmap без ссылок на исключённые прототипы. |

Всего 87 существующих путей на `7da9f81`, 88 с этим инвентарём. Обе группы рабочих материалов остаются доступными в рабочей истории. Область применения списка — отдельный Git-индекс кандидата v2.

## Замены и зависимости

| Было | Стало | Судьба и почему |
|---|---|---|
| Ссылка на исторический `IF-18` в `Dockerfile` и исторический `YTE-4` в `internal/modules/ticket/yt_output_test.go` | Одноимённые ID в `openspec/specs/process-lifecycle/spec.md` и `openspec/specs/youtrack-effector/spec.md` | Оба файла сохраняются. Меняются указатели. Проверить также `openspec/AGENTS.md` и текстовые ссылки на прежние предложения в retained OpenSpec. |
| Ссылка `GRL-24` на `probes.md` из предложения | Самодостаточный `GRL-24` и инструкция в clean-install | Сохранить критерии существования панели и требуемых dashboard variables, выдачи series для недавнего firing и область проверки перед включением профиля. Операционные детали из `probes.md` переносить только в нейтральном виде. |
| Список резервов в индексе и 17 удалений в ledger | Полный перечень в `openspec/project.md` | Сохранить исходные пять резервов `LNK-17`, `YT-17`, `RV-24`, `PRC-21`, `PRC-22`. Дополнить `LNK-11`, `LNK-18`, `LNK-15`, `YT-15`, `RV-6`, `RV-7`, `RV-14`, `RV-25`, `RV-27`, `RV-1`, `RV-2`, `RV-4`, `RV-5`, `RV-26`, `RV-28`, `YT-18`, `YT-19`. Сохранить существующие справочные `MOD-15`, `YT-8` и их связи с действующими требованиями. |
| Корневого README нет, `docs/README.md` ведёт к v1, Docker README ссылается на production-план и использует абсолютные пути | Корневой `README.md`, актуальный docs index, переносимые test entry points | Дать ссылки на чистую установку, runbook, OpenSpec и проверку в Docker. Явно обозначить Compose в `verification/docker/` как проверку исторического v1, поскольку он монтирует `procedures/now/`. Чистую v2 проверяют `TestV2CleanInstallBootstrap` и `TestV2CleanInstallWorkflow`. |
| `docs/v1/roadmap{,.ru}.md`, v1 installation notes и retained traceability | Ссылки на имеющиеся материалы и нейтральные примеры | Заменить ссылки на прототипы в roadmap. Проверить относительные ссылки и пометки на v1 navigation, сохранить нормативные v2 ID и подтверждённые ссылки на реализацию и тесты. Удалить редакторскую историю из retained нормативных ссылок. |
| Base и shadow deploy, ConfigMaps, monitoring и примеры | Согласованные нейтральные имена и операторские параметры | Проверить `deploy/{host,ingress,effectors,query-effectors}.yaml`, `deploy/shadow/effectors.yaml`, monitoring, dashboard и связанные тесты. Сохранить role wiring, selector, Secret scopes, probes, политики реплик, параметры JetStream и смысл тестов. Рендерить оба bundle локально. |
| `procedures/settings/{commands,ticket,enrichment}.yaml`, `procedures/variables/grafana.yaml`, `procedures/now/ticket.yaml`, `docs/v2/examples/variables.example.yaml` и зависимые тесты | Нейтральные согласованные проекты, акторы, endpoints, профили, query и UID | Обновлять вместе конфигурацию, допускаемые операции, CLI и deploy-ожидания и HTTP-двойники. Сохранить `docs/v2/examples/variables.example.yaml` по этому пути, его читает `internal/effectrt/variables_test.go`. Сверить остальной retained OpenSpec, документацию и тесты на те же значения. |
| 47-строчный внутренний эталон в shipped enrichment и `internal/grafanalib/ledger_test.go` | Синтетический runnable profile и синтетический эталон | Сохранить проверку полноты, отсутствующих, лишних, повторных и изменённых строк, правила pilot gating, формы query и coverage. Точный внутренний эталон остаётся в рабочей истории. Связанные читатели и проверки находятся в `internal/grafanalib/`, `internal/effectrt/zz_wf_enrich_loader_test.go`, enrichment-тестах и конфигурационных проверках deploy. |
| `go.mod`, `tools/celcheck/go.mod`, Go imports и авторство исторического снимка | Существующие значения | Смена module path и исторических метаданных находится за границей этого списка. Верификация выполняется с текущими зависимостями и лицензией. |

## Проверки сборки

- Y-3-1770. Git подтвердил число и границы текущих исключений. Сверены входящие ссылки и читатели данных. Зафиксированы места обязательной замены перед удалением исторических targets.
- Y-3-1771. Записать SHA checkpoint-коммита и итоговый tree ID. Проверить, что из него исчезли ровно перечисленные исключения, включая этот инвентарь, и сохранены режимы остальных файлов. Проверить ссылки, целевые тесты связанных конфигураций и base/shadow render.
- Y-3-1772. Извлечь тот же tree ID в отдельный каталог. Полные Go-тесты корня и `tools/celcheck`, сравнение Python-генератора с shipped YAML, parse рендеров, bootstrap и workflow, проверка всех закрытых GAP, сверка ID и сканирование дерева на внутренние привязки. Результат записать здесь и в журнале аудита.

## Сборка Y-3-1771

Список исключений и замен согласован. Checkpoint `e54f9b5969eedc8a645dddfd39801b3cf4c61af6`. Кандидат `03e6d10639b15643ece70bfdb1e468dfa29688e3`. Из 991 пути checkpoint в кандидате 903. Удалено ровно 88 утверждённых путей. Для всех оставшихся файлов совпадают путь, Git mode и blob SHA. Во временной копии кандидата проверены 386 относительных ссылок, включая 21 якорь. Kustomize 5.4.2 создал 18 объектов base и два shadow.

Воспроизведение из корня репозитория в Bash:

```bash
set -euo pipefail
checkpoint=e54f9b5969eedc8a645dddfd39801b3cf4c61af6
candidate_work=$(mktemp -d /tmp/aegis-v2-t3.XXXXXX)
excluded_paths=(
  production-update-plan.md production-update-record.md verification/deployment/
  v2-prephase-plan.ru.md v2-prephase-audit.ru.md v2-transformation-plan.ru.md
  v2-transformation-facts.ru.md v2-spec-consistency.ru.md v2-spec-decisions.ru.md
  v2-spec-provenance.ru.md v2-publication-plan.md v2-t3-ing-9-design.ru.md v2-t3-release-tree.ru.md
  openspec/changes/add-aegis-v2/ openspec/changes/add-alert-enrichment/
  docs/v2/spec-id-ledger.md procedures/later/ procedures/templates/runbook-procedure.later.yaml
)
git ls-tree -r --name-only -z "$checkpoint" -- "${excluded_paths[@]}" > "$candidate_work/excluded"
GIT_INDEX_FILE="$candidate_work/index" git read-tree "$checkpoint"
GIT_INDEX_FILE="$candidate_work/index" git update-index --force-remove -z --stdin < "$candidate_work/excluded"
GIT_INDEX_FILE="$candidate_work/index" git write-tree
```

## Пересборка в Y-3-1772

Первый полный прогон обнаружил тестовые векторы, связанные со старыми значениями проекта и длиной URL. Checkpoint `6c320f280a75c2e856e56ecc365bfc3526977ca4` поправил фиксированные хеши dedup и command identity, длину UTF-8 JSON и соответствующие строки трассировки. Точечный перепрогон прошёл. Из нового checkpoint тем же списком из 88 исключений получен кандидат `8b64e679e085b65df988a71157b434bdf0b41344`. Для него действует приведённый рецепт с новым значением `checkpoint`.

Отдельная выгрузка этого дерева содержит 903 файла. Сверены режимы и blob SHA. Проверены 386 относительных ссылок, включая 21 якорь, 25 capabilities, все 473 ID заголовков, 919 сценариев и 22 зарезервированных ID. Из 473 ID два помечены справочными. Проверка известных внутренних привязок и маркеров приватных ключей пройдена. Два совпадения общего текста о приватных ключах находятся в самих тестах, проверяющих отсутствие этих маркеров.

Kustomize 5.4.2 и YAML-парсер подтвердили 18 уникальных base-объектов и два shadow-объекта. Рендер base сохранил три ingress и два host. Python-генератор воспроизвёл `enrich.yaml` побайтно с SHA-256 `23892021293d8ef444bb1704b8fa8b472acf608a7cb11394930cc36819f14133`.

Проверены все 42 пакета корневого модуля с тестами и отдельный модуль `tools/celcheck`. `cmd/aegis` прошёл полным отдельным прогоном после таймаута admin listener в общем прогоне того же архива. Подтверждены bootstrap, workflow с новым эпизодом, восстановление после потери PubAck и регрессии по закрытым GAP. [Журнал проверок](v2-prephase-audit.ru.md)

## Состав для приёмки T3 — Y-3-1598

Для приёмки представлен проверенный Git tree `8b64e679e085b65df988a71157b434bdf0b41344`. Исходный checkpoint `6c320f280a75c2e856e56ecc365bfc3526977ca4`, его tree `487cf2f4e153a7b233f1d5de97b4b34d724c70ae`. Доказательства верификации сохранены коммитом `1d9cd3b`. Историческое основание `v1.0.0` указывает на `7200f3da92cd3155a7818b3d0b34ab2cd5ab4724`. [Журнал аудита](v2-prephase-audit.ru.md)

Список исключений развёрнут через `git ls-tree` из утверждённых путей и совпал с удалениями между checkpoint и кандидатом. Сверка всех 903 оставшихся путей подтвердила совпадение Git mode и blob SHA. Кандидат содержит 903 обычных файла. Его полный список и все 88 исключённых путей приведены ниже. Незатреканный `docs/v2/openspec-review.ru.md` отсутствует в обоих деревьях.

| Состав кандидата | Файлов |
|---|---:|
| `Dockerfile`, `LICENSE`, `README.md`, `go.mod`, `go.sum` | 5 |
| `cmd/` | 91 |
| `deploy/` | 17 |
| `docs/` | 28 |
| `internal/` | 677 |
| `openspec/` | 36 |
| `procedures/` | 37 |
| `tools/` | 5 |
| `verification/docker/` | 7 |
| **Всего** | **903** |

| Исключения из checkpoint | Файлов |
|---|---:|
| Production-план, отчёт и `verification/deployment/` | 12 |
| Рабочие планы, журналы, решения и инвентарь | 10 |
| Две исторические OpenSpec-дельты и `docs/v2/spec-id-ledger.md` | 53 |
| `procedures/later/` и будущий шаблон runbook | 13 |
| **Всего** | **88** |

### Матрица закрытия GAP

| GAP и требования | Итог для v2.0.0 | Доказательство на представленном дереве |
|---|---|---|
| GAP-1 · `ING-9`, `MOD-20` | Закрыт. После потери PubAck и истечения окна дедупликации сохраняется исходная публикация индекса. Повтор доводит оставшийся fan-out без повторного эффекта. | `TestING9FanoutAfterDuplicateWindow`, `TestING9ReplicatedFanoutRecovery`. |
| GAP-2 · `MOD-6`, `STR-2` | Закрыт. Штатный v2-адаптер создаёт `record.*` один раз. Отклонённая мутация сохраняет содержимое, revision и sequence. | `TestMOD6V2RecordsAreImmutable`, `TestMOD6V2RecordsBucketCannotBackMutableStore`. |
| GAP-3 · `LNK-12`, `EFR-14` | Закрыт. Некорректный alert отклоняется без записи membership и публикации. Существующий link сохраняется. | `TestLNK12_LinkingFailureBoundary`. |
| GAP-4 · `ING-4`, `RV-3`, `RV-8` | Закрыт. Пустой `issue` и отсутствующий или невалидный `changed_at` приводят к HTTP 400 до публикации. Closure отклоняет невалидный прямой вход. | `TestING_4_HookDeduplicationKeys`, `TestRV8_ClosurePayloadGate`, `TestV2CleanInstallWorkflow`. |
| GAP-5 · `MIG-6` | Закрыт для чистой установки. Миграция старых payload исключена из контракта v2.0.0. | Bootstrap начинается на пустом JetStream. `TestMIG6_ConsumerCutover` подтверждает позицию F + 1 и обработку нативного v2 alert. Совместимость с payload v1 остаётся непроверенной. |
| GAP-6 · `MIG-5`, `MIG-9` | Закрыт для чистой установки. Сравнение v1/v2 и контрольный прогон после cutover относятся к исторической миграции. | `TestV2CleanInstallBootstrap` и `TestV2CleanInstallWorkflow` прошли в Docker. Исторический прогон на боевом корпусе и production после cutover остаётся непроверенным. |
| GAP-7 · `ING-10`, `CMD-16–18` | Закрыт. Close и relink коммитят изменения через группу. State-уведомление публикуется при наличии времени резолюции. | `TestCMD18_ChangedAtIsTheWriteResolutionTime`, `TestCMD18_CommitWithoutResolutionTimeDeclinesTrigger`, `TestV2CleanInstallWorkflow`. |
| GAP-8 · `CLM-14`, `IF-15` | Закрыт. При чистой установке `proc-closure` получает `aegis.in.youtrack.state` и работает без durable v1. | `TestV2CleanInstallBootstrap`, `TestCLM14_V1Coexistence`, `TestV2CleanInstallWorkflow`. |
| GAP-9 · `RCN-6`, `RCN-7`, `REG-14` | Закрыт. Оба имени отчётов используют SHA-256 от исходного `run`. Без подтверждения исходного отчёта repair останавливается. | `TestRCN6ReportFirst`, `TestF819InitialReportFailuresAreBounded`. |
| GAP-10 · `ENR-2`, `ENR-22`, `TEV-5` | Закрыт. `no_plan` и `snoozed` входят в контракт и наблюдаемы в записи и журнале переходов. | `TestF801F803RefreshPrecedesSourceIndexing`, `TestENR03RepeatCandidates`, `TestENR22Observability`, побайтная сверка YAML. |

Проверки Y-3-1772 выполнялись локально. Bootstrap и workflow использовали JetStream и HTTP-двойники YouTrack и Grafana. В сравнении с `v1.0.0` осталась одна унаследованная строка с концевыми пробелами в YAML-примере variables. [Трассировка](docs/v2/traceability.md) · [Журнал](v2-prephase-audit.ru.md)

### Полный список путей кандидата

<details>
<summary>903 пути</summary>

```text
Dockerfile
LICENSE
README.md
cmd/aegis/a4_1_grafana_retry_test.go
cmd/aegis/a4_1_preflight_test.go
cmd/aegis/a4_1_server_clock_test.go
cmd/aegis/a4_1_signal_dedup_test.go
cmd/aegis/a4_2_v1_test.go
cmd/aegis/a4_3_u1_test.go
cmd/aegis/a4p4_t1_core_deleted_test.go
cmd/aegis/a4p4_t1_stop_test.go
cmd/aegis/a4p5_s1_effector_deleted_test.go
cmd/aegis/a4p5_s1_settling_record_test.go
cmd/aegis/a4p6_r1_test.go
cmd/aegis/a4p7_q1_test.go
cmd/aegis/a5_1_queue_depth_test.go
cmd/aegis/a5p1_x4_core_unreadable_test.go
cmd/aegis/d211_variables_check_test.go
cmd/aegis/efc15_template_revisions_test.go
cmd/aegis/effectrt_adapters_test.go
cmd/aegis/f1061_revision_datasource_test.go
cmd/aegis/f593_role_logger_test.go
cmd/aegis/helpers_test.go
cmd/aegis/main.go
cmd/aegis/main_test.go
cmd/aegis/prc19_second_host_test.go
cmd/aegis/prim13_alerts_tokens_test.go
cmd/aegis/prim18_grafana_test.go
cmd/aegis/procedures_test.go
cmd/aegis/race_off_test.go
cmd/aegis/race_on_test.go
cmd/aegis/v2_agg1_host_role_test.go
cmd/aegis/v2_agg1_missing_grafana_test.go
cmd/aegis/v2_agg1_offline_test.go
cmd/aegis/v2_clean_install_test.go
cmd/aegis/v2_clean_workflow_test.go
cmd/aegis/v2_command.go
cmd/aegis/v2_command_test.go
cmd/aegis/v2_components.go
cmd/aegis/v2_core.go
cmd/aegis/v2_core_drain_test.go
cmd/aegis/v2_core_manifest_test.go
cmd/aegis/v2_core_pull_test.go
cmd/aegis/v2_core_slots_test.go
cmd/aegis/v2_d24_test.go
cmd/aegis/v2_domains.go
cmd/aegis/v2_duplicate_metric_test.go
cmd/aegis/v2_effector.go
cmd/aegis/v2_effector_failure_test.go
cmd/aegis/v2_effector_manifest_test.go
cmd/aegis/v2_effector_slots_test.go
cmd/aegis/v2_gap1_reproduction_test.go
cmd/aegis/v2_grafana.go
cmd/aegis/v2_group_settings_test.go
cmd/aegis/v2_host.go
cmd/aegis/v2_host_schedule_test.go
cmd/aegis/v2_host_wiring_test.go
cmd/aegis/v2_ingress_drain_test.go
cmd/aegis/v2_integration_test.go
cmd/aegis/v2_lifecycle.go
cmd/aegis/v2_lifecycle_test.go
cmd/aegis/v2_manifest_errors_test.go
cmd/aegis/v2_metrics.go
cmd/aegis/v2_metrics_test.go
cmd/aegis/v2_migration.go
cmd/aegis/v2_ordered.go
cmd/aegis/v2_preflight_test.go
cmd/aegis/v2_provision_test.go
cmd/aegis/v2_queue_depth.go
cmd/aegis/v2_replay.go
cmd/aegis/v2_replay_test.go
cmd/aegis/v2_roles.go
cmd/aegis/v2_roles_dryrun_test.go
cmd/aegis/v2_runbook_test.go
cmd/aegis/v2_shadow_test.go
cmd/aegis/v2_stage_consumer_test.go
cmd/aegis/v2_trace_context_test.go
cmd/aegis/v2_trace_live_test.go
cmd/aegis/v2_variables.go
cmd/aegis/ytstart_test.go
cmd/aegis/zz_core_spec_test.go
cmd/aegis/zz_sch1_timer_scheduler_test.go
cmd/aegis/zz_sch9_run_scheduler_and_cron_test.go
cmd/aegis/zz_str7_record_location_test.go
cmd/aegis/zz_wf_c2_efc16_order_test.go
cmd/aegis/zz_wf_c2_efc16_test.go
cmd/aegis/zz_wf_c2_effector_test.go
cmd/aegis/zz_wf_c2_seed_test.go
cmd/aegis/zz_wf_c2_shadow_test.go
cmd/aegis/zz_wf_c2_trace_test.go
cmd/aegis/zz_wf_el_waiting_test.go
cmd/aegis/zz_wf_ing_stage_test.go
cmd/aegis/zz_wf_ingproc_test.go
cmd/aegis/zz_wf_obs6_canary_test.go
deploy/assets_test.go
deploy/config_test.go
deploy/dashboard-configmap.yaml
deploy/dashboard.json
deploy/deployments_test.go
deploy/dockerfile_test.go
deploy/effectors.yaml
deploy/host.yaml
deploy/ingress.yaml
deploy/kustomization.yaml
deploy/monitoring.yaml
deploy/monitoring_test.go
deploy/query-effectors.yaml
deploy/runbook_test.go
deploy/service.yaml
deploy/shadow/effectors.yaml
deploy/shadow/kustomization.yaml
docs/README.md
docs/v1/README.md
docs/v1/README.ru.md
docs/v1/architecture.md
docs/v1/architecture.ru.md
docs/v1/backlog.md
docs/v1/backlog.ru.md
docs/v1/concept.en.md
docs/v1/concept.ru.md
docs/v1/diagrams.md
docs/v1/diagrams.ru.md
docs/v1/examples.md
docs/v1/examples.ru.md
docs/v1/operations/configuration.md
docs/v1/operations/deployment.md
docs/v1/operations/install.md
docs/v1/operations/runbook.md
docs/v1/operations/verification.md
docs/v1/roadmap.md
docs/v1/roadmap.ru.md
docs/v1/spec.md
docs/v1/spec.ru.md
docs/v1/traceability.md
docs/v1/traceability.ru.md
docs/v2/clean-install.md
docs/v2/examples/variables.example.yaml
docs/v2/runbook.md
docs/v2/traceability.md
go.mod
go.sum
internal/amhandler/fakes_test.go
internal/amhandler/handler.go
internal/amhandler/handler_test.go
internal/bus/bus.go
internal/bus/trace.go
internal/bus/trace_test.go
internal/bus/work.go
internal/bus/work_test.go
internal/celenv/aggregate.go
internal/celenv/celenv.go
internal/celenv/celenv_test.go
internal/celenv/helper_errors_test.go
internal/celenv/hooks_test.go
internal/celenv/markers.go
internal/celenv/predicate.go
internal/celenv/predicate_test.go
internal/celenv/prepared_test.go
internal/celenv/process.go
internal/celenv/process_bindings_test.go
internal/celenv/process_test.go
internal/celenv/rig_test.go
internal/celenv/text_helpers.go
internal/celenv/ts_valid_test.go
internal/celenv/value.go
internal/closure/closure_test.go
internal/closure/fakes_test.go
internal/closure/procedure_helpers_test.go
internal/closure/wiring_test.go
internal/config/config.go
internal/config/config_test.go
internal/config/v2_alias_limit_test.go
internal/config/v2_datasource_kind_test.go
internal/config/v2_effector.go
internal/config/v2_effector_test.go
internal/config/v2_group_test.go
internal/config/v2_host.go
internal/config/v2_host_allowlists_test.go
internal/config/v2_host_grafana_test.go
internal/config/v2_ingress.go
internal/config/v2_load.go
internal/config/v2_reader.go
internal/config/v2_shadow_buckets_test.go
internal/config/v2_test.go
internal/config/v2_types.go
internal/config/v2_values.go
internal/core/closure_test.go
internal/core/core.go
internal/core/core_test.go
internal/core/helpers_test.go
internal/core/http_test.go
internal/core/legacy_outbox.go
internal/core/legacy_outbox_test.go
internal/core/linking_test.go
internal/core/order_test.go
internal/core/procedure_helpers_test.go
internal/core/reuse_test.go
internal/core/reverse_log_test.go
internal/core/ticket_test.go
internal/core/youtrack_test.go
internal/e2e/bridge_faults_test.go
internal/e2e/cluster_test.go
internal/e2e/effector_faults_test.go
internal/e2e/effectrt_adapters_test.go
internal/e2e/group_harness_test.go
internal/e2e/group_operations_test.go
internal/e2e/resume_reconcile_test.go
internal/e2e/testecho_e2e_test.go
internal/e2e/trace_shipped_test.go
internal/e2e/trace_test.go
internal/e2e/zz_quiet_default_logger_test.go
internal/effector/a4_1_str5_test.go
internal/effector/a4_2_output_json_test.go
internal/effector/codec.go
internal/effector/efc01_05_test.go
internal/effector/efc04_http_test.go
internal/effector/efc06_10_test.go
internal/effector/efc11_15_test.go
internal/effector/efc16_19_test.go
internal/effector/f1227_applied_before_status_test.go
internal/effector/helpers_test.go
internal/effector/lifecycle.go
internal/effector/manifest.go
internal/effector/manifest_errors.go
internal/effector/manifest_errors_test.go
internal/effector/obs4_redelivery_test.go
internal/effector/operation_funcs_test.go
internal/effector/prim18_log_test.go
internal/effector/processor.go
internal/effector/recheck.go
internal/effector/records.go
internal/effector/registration.go
internal/effector/retry.go
internal/effector/schema.go
internal/effector/str5_server_time_test.go
internal/effector/trace_spans_test.go
internal/effector/types.go
internal/effector/zz_quiet_default_logger_test.go
internal/effectors/dryrun/adversarial_jetstream_test.go
internal/effectors/dryrun/adversarial_test.go
internal/effectors/dryrun/dryrun.go
internal/effectors/dryrun/effectrt_adapters_test.go
internal/effectors/dryrun/export_test.go
internal/effectors/dryrun/helpers_test.go
internal/effectors/dryrun/mig4_test.go
internal/effectors/dryrun/validation_test.go
internal/effectors/dryrun/zz_quiet_default_logger_test.go
internal/effectors/dryrun/zz_wf_c2_efc_runtime_test.go
internal/effectors/primitive/a3_2_admission_test.go
internal/effectors/primitive/a4_1_preflight_token_test.go
internal/effectors/primitive/additional_datasource_test.go
internal/effectors/primitive/blob.go
internal/effectors/primitive/engine.go
internal/effectors/primitive/engine_test.go
internal/effectors/primitive/errors.go
internal/effectors/primitive/f1061_revision_datasource_test.go
internal/effectors/primitive/f1158_revision_templates_test.go
internal/effectors/primitive/f1222_revision_rewrite_test.go
internal/effectors/primitive/gates.go
internal/effectors/primitive/grafana.go
internal/effectors/primitive/grafana_test.go
internal/effectors/primitive/helpers_test.go
internal/effectors/primitive/http.go
internal/effectors/primitive/http_trace_test.go
internal/effectors/primitive/multiline_template_test.go
internal/effectors/primitive/observe_test.go
internal/effectors/primitive/output.go
internal/effectors/primitive/p158_p160_revision_routing_test.go
internal/effectors/primitive/preflight.go
internal/effectors/primitive/preflight_test.go
internal/effectors/primitive/processor_path_test.go
internal/effectors/primitive/query.go
internal/effectors/primitive/query_test.go
internal/effectors/primitive/quote_control_test.go
internal/effectors/primitive/rate.go
internal/effectors/primitive/render_size_test.go
internal/effectors/primitive/templates.go
internal/effectors/primitive/templates_test.go
internal/effectors/primitive/test_accessors_test.go
internal/effectors/primitive/token.go
internal/effectors/primitive/token_test.go
internal/effectors/primitive/write.go
internal/effectors/primitive/youtrack.go
internal/effectors/primitive/youtrack_test.go
internal/effectors/primitive/zz_wf_c2_blob_test.go
internal/effectors/testecho/testecho.go
internal/effectors/testecho/testecho_test.go
internal/effectors/testecho/zz_quiet_default_logger_test.go
internal/effectors/youtrack/a3_2_config_test.go
internal/effectors/youtrack/a3_2_limiter_test.go
internal/effectors/youtrack/a3_2_writes_test.go
internal/effectors/youtrack/a4_1_admission_test.go
internal/effectors/youtrack/a4_1_callbudget_test.go
internal/effectors/youtrack/a4_1_create_takeover_test.go
internal/effectors/youtrack/a4_1_lock_test.go
internal/effectors/youtrack/a4_1_str5_gates_test.go
internal/effectors/youtrack/a4_2_v1_test.go
internal/effectors/youtrack/a4_3_u1_test.go
internal/effectors/youtrack/a5_1_queue_depth_test.go
internal/effectors/youtrack/admission.go
internal/effectors/youtrack/adversarial_test.go
internal/effectors/youtrack/bound_client_test.go
internal/effectors/youtrack/client.go
internal/effectors/youtrack/comments.go
internal/effectors/youtrack/config.go
internal/effectors/youtrack/create.go
internal/effectors/youtrack/efc04_settlement_test.go
internal/effectors/youtrack/helpers_test.go
internal/effectors/youtrack/if20_sent_test.go
internal/effectors/youtrack/manifest_errors_test.go
internal/effectors/youtrack/markers.go
internal/effectors/youtrack/operation.go
internal/effectors/youtrack/output_schemas.go
internal/effectors/youtrack/prim13_test.go
internal/effectors/youtrack/prim17_truncated_test.go
internal/effectors/youtrack/publish.go
internal/effectors/youtrack/rate_config_test.go
internal/effectors/youtrack/reads.go
internal/effectors/youtrack/recheck.go
internal/effectors/youtrack/str5_grace_test.go
internal/effectors/youtrack/waiting_signal_test.go
internal/effectors/youtrack/writes.go
internal/effectors/youtrack/yte01_05_test.go
internal/effectors/youtrack/yte06_08_test.go
internal/effectors/youtrack/yte09_14_test.go
internal/effectors/youtrack/yte12_server_time_test.go
internal/effectors/youtrack/yte16_22_test.go
internal/effectors/youtrack/zz_quiet_default_logger_test.go
internal/effectrt/a4p6_r1_pull_retry_test.go
internal/effectrt/a4p7_q1_test.go
internal/effectrt/adapters_external_test.go
internal/effectrt/adapters_test.go
internal/effectrt/canonical.go
internal/effectrt/carried_callers_test.go
internal/effectrt/command_envelope_test.go
internal/effectrt/consumer.go
internal/effectrt/d195_empty_registration_test.go
internal/effectrt/d214_additional_conflict_test.go
internal/effectrt/d24_hook_final_test.go
internal/effectrt/definition.go
internal/effectrt/definition_load_test.go
internal/effectrt/definition_test.go
internal/effectrt/defrev_test.go
internal/effectrt/drain_test.go
internal/effectrt/drop_reason_test.go
internal/effectrt/engine.go
internal/effectrt/engine_test.go
internal/effectrt/f854_keyed_not_after_test.go
internal/effectrt/group.go
internal/effectrt/group_test.go
internal/effectrt/halt.go
internal/effectrt/halt_recent_ops_test.go
internal/effectrt/helpers_test.go
internal/effectrt/hook_ingress.go
internal/effectrt/hook_ingress_test.go
internal/effectrt/library.go
internal/effectrt/library_test.go
internal/effectrt/metrics_test.go
internal/effectrt/not_after_test.go
internal/effectrt/obs12_driver_test.go
internal/effectrt/outcome.go
internal/effectrt/output.go
internal/effectrt/pending.go
internal/effectrt/postcommit_conflict_test.go
internal/effectrt/postcommit_gaps_test.go
internal/effectrt/process.go
internal/effectrt/publication_stamp.go
internal/effectrt/publication_stamp_test.go
internal/effectrt/publishes_declaration_test.go
internal/effectrt/record.go
internal/effectrt/record_grammar_test.go
internal/effectrt/record_lookup_test.go
internal/effectrt/recurrence.go
internal/effectrt/registrations_test.go
internal/effectrt/registry_rows_test.go
internal/effectrt/result_envelope_test.go
internal/effectrt/runtime_gaps_test.go
internal/effectrt/schedule_members_test.go
internal/effectrt/schema.go
internal/effectrt/settings_registry.go
internal/effectrt/settings_registry_test.go
internal/effectrt/settlement_records_test.go
internal/effectrt/signal_fanout_test.go
internal/effectrt/slots.go
internal/effectrt/slots_retry_test.go
internal/effectrt/trace.go
internal/effectrt/transition_span_test.go
internal/effectrt/types.go
internal/effectrt/util.go
internal/effectrt/v2_signal_key_copies_test.go
internal/effectrt/variables.go
internal/effectrt/variables_test.go
internal/effectrt/waiting.go
internal/effectrt/zz_wf_c1_efr3_prc25_test.go
internal/effectrt/zz_wf_c1_sch_test.go
internal/effectrt/zz_wf_enrich_loader_test.go
internal/effectrt/zz_wf_loader_test.go
internal/grafanalib/a3s1_u1_helper_surface_test.go
internal/grafanalib/a3s1_u2_alerts_test.go
internal/grafanalib/a3s1_u2_enrich_filters_test.go
internal/grafanalib/a3s1_u2_output_contract_test.go
internal/grafanalib/a3s1_u2_query_call_test.go
internal/grafanalib/aggregation_test.go
internal/grafanalib/command_refresh_test.go
internal/grafanalib/d206_timeout_floor_test.go
internal/grafanalib/d207_comment_fits_aggregate_test.go
internal/grafanalib/d215_link_on_every_item_test.go
internal/grafanalib/deadline_contract_test.go
internal/grafanalib/e41_additional_test.go
internal/grafanalib/effectrt_adapters_test.go
internal/grafanalib/enrich_production_test.go
internal/grafanalib/enrich_settings.go
internal/grafanalib/helpers_test.go
internal/grafanalib/highlevel_test.go
internal/grafanalib/layers.go
internal/grafanalib/ledger_test.go
internal/grafanalib/lowlevel_test.go
internal/grafanalib/pure_test.go
internal/grafanalib/rig_test.go
internal/grafanalib/settings.go
internal/grafanalib/settings_test.go
internal/grafanalib/test_oracles_test.go
internal/grafanalib/verification_test.go
internal/host/a4p4_t1_post_drain_test.go
internal/host/a4p5_s1_process_consumer_deleted_test.go
internal/host/a4p6_r1_process_consumer_deleted_service_test.go
internal/host/admission_log_integration_test.go
internal/host/consumer.go
internal/host/consumer_integration_test.go
internal/host/effectrt_adapters_test.go
internal/host/facade_operations_integration_test.go
internal/host/fakes_test.go
internal/host/first_fetch_integration_test.go
internal/host/host_start_gate_test.go
internal/host/integration_test.go
internal/host/lifecycle_w1_test.go
internal/host/metrics_test.go
internal/host/publisher_test.go
internal/host/registration.go
internal/host/registry.go
internal/host/registry_integration_test.go
internal/host/resolution_retry_test.go
internal/host/resolver_retry_test.go
internal/host/resume.go
internal/host/resume_integration_test.go
internal/host/runtime.go
internal/host/runtime_test.go
internal/host/runtime_trace_test.go
internal/host/service.go
internal/host/service_test.go
internal/host/subjects.go
internal/host/subjects_test.go
internal/host/types.go
internal/host/types_test.go
internal/host/v2_fetcher_drain_test.go
internal/host/zz_quiet_default_logger_test.go
internal/host/zz_wf_c1_host_test.go
internal/host/zz_wf_efr22_registration_test.go
internal/host/zz_wf_enrich_efc15_test.go
internal/host/zz_wf_hst1_shipped_test.go
internal/host/zz_wf_hst5_nopub_test.go
internal/ingest/alert_event.go
internal/ingest/alert_event_test.go
internal/ingest/d24_hook_source_test.go
internal/ingest/enr22_secrets_test.go
internal/ingest/fakes_test.go
internal/ingest/fanout.go
internal/ingest/fanout_jetstream_test.go
internal/ingest/ingestion_test.go
internal/ingest/integration_test.go
internal/ingest/jetstream_test.go
internal/ingest/stage.go
internal/ingest/stage_trace_test.go
internal/ingest/trace.go
internal/ingest/zz_quiet_default_logger_test.go
internal/ingress/envelope.go
internal/ingress/fakes_test.go
internal/ingress/ingress_test.go
internal/ingress/metrics_test.go
internal/ingress/rv23_test.go
internal/ingress/server.go
internal/ingress/test_accessors_test.go
internal/ingress/trace.go
internal/ingress/trace_export_test.go
internal/ingress/trace_synthetic_test.go
internal/ingress/zz_quiet_default_logger_test.go
internal/ingress/zz_wf_server_test.go
internal/limiter/a4_1_signal_dedup_test.go
internal/limiter/acquire.go
internal/limiter/decision.go
internal/limiter/defer.go
internal/limiter/helpers_test.go
internal/limiter/limiter.go
internal/limiter/metrics.go
internal/limiter/pause.go
internal/limiter/policy.go
internal/limiter/record.go
internal/limiter/rlm10_test.go
internal/limiter/rlm11_test.go
internal/limiter/rlm12_test.go
internal/limiter/rlm1_production_test.go
internal/limiter/rlm1_test.go
internal/limiter/rlm2_test.go
internal/limiter/rlm3_test.go
internal/limiter/rlm4_test.go
internal/limiter/rlm5_test.go
internal/limiter/rlm6_test.go
internal/limiter/rlm7_test.go
internal/limiter/rlm8_test.go
internal/limiter/rlm9_test.go
internal/limiter/sink_test.go
internal/limiter/test_accessors_test.go
internal/limiter/trace_test.go
internal/limiter/waiting.go
internal/limiter/zz_quiet_default_logger_test.go
internal/linker/fakes_test.go
internal/linker/linker_test.go
internal/linker/linking_test.go
internal/linker/procedure_helpers_test.go
internal/logcheck/logcheck.go
internal/metrics/admin.go
internal/metrics/cache.go
internal/metrics/d24_test.go
internal/metrics/definitions.go
internal/metrics/emit.go
internal/metrics/emit_test.go
internal/metrics/if19_admin_test.go
internal/metrics/instruments.go
internal/metrics/obs1011_test.go
internal/metrics/obs12_test.go
internal/metrics/obs13_test.go
internal/metrics/obs1415_test.go
internal/metrics/obs89_test.go
internal/metrics/registry.go
internal/metrics/rules.go
internal/metrics/test_accessors_test.go
internal/metrics/test_helpers_test.go
internal/metrics/yte14_test.go
internal/migrate/effectrt_adapters_test.go
internal/migrate/helpers_test.go
internal/migrate/inventory.go
internal/migrate/mig1_test.go
internal/migrate/mig2_test.go
internal/migrate/mig3_test.go
internal/migrate/mig6_test.go
internal/migrate/provision.go
internal/migrate/replay.go
internal/migrate/replay_test.go
internal/migrate/shadow.go
internal/migrate/shadow_test.go
internal/migrate/takeover.go
internal/migrate/takeover_test.go
internal/migrate/validation_test.go
internal/migrate/zz_quiet_default_logger_test.go
internal/modules/aggregate/adversarial_test.go
internal/modules/aggregate/carried_callers_test.go
internal/modules/aggregate/check_test.go
internal/modules/aggregate/effectrt_adapters_test.go
internal/modules/aggregate/engine_test.go
internal/modules/aggregate/f1035_f1049_test.go
internal/modules/aggregate/helpers_test.go
internal/modules/aggregate/record_budget_test.go
internal/modules/aggregate/register.go
internal/modules/aggregate/registered_validator_test.go
internal/modules/aggregate/requirements_last_test.go
internal/modules/aggregate/requirements_mid_test.go
internal/modules/aggregate/requirements_test.go
internal/modules/aggregate/settings.go
internal/modules/aggregate/w4_a4_test.go
internal/modules/aggregate/zz_quiet_default_logger_test.go
internal/modules/aggregate/zz_wf_c1_agg3_test.go
internal/modules/closure/definition_test.go
internal/modules/closure/effectrt_adapters_test.go
internal/modules/closure/group_test.go
internal/modules/closure/harness_test.go
internal/modules/closure/link_harness_test.go
internal/modules/closure/requirements_test.go
internal/modules/closure/sources_test.go
internal/modules/closure/v1_test.go
internal/modules/closure/zz_quiet_default_logger_test.go
internal/modules/command/allowlists_test.go
internal/modules/command/closure_trigger_test.go
internal/modules/command/definition_test.go
internal/modules/command/effectrt_adapters_test.go
internal/modules/command/harness_test.go
internal/modules/command/parse.go
internal/modules/command/parse_test.go
internal/modules/command/register.go
internal/modules/command/requirements_groups_test.go
internal/modules/command/requirements_rules_test.go
internal/modules/command/requirements_test.go
internal/modules/command/settings.go
internal/modules/command/settings_test.go
internal/modules/command/zz_wf_domains_test.go
internal/modules/enrich/adversarial_scenarios_test.go
internal/modules/enrich/d215_link_on_every_item_test.go
internal/modules/enrich/d241_content_flag_test.go
internal/modules/enrich/d243_generator_match_test.go
internal/modules/enrich/f1001_repeat_references_test.go
internal/modules/enrich/f1031_registration_targets_test.go
internal/modules/enrich/f293_snapshot_datasource_test.go
internal/modules/enrich/f579_summary_limits_test.go
internal/modules/enrich/f790_f806_item_contract_test.go
internal/modules/enrich/fixtures_test.go
internal/modules/enrich/gen_definition.py
internal/modules/enrich/grl10_scenarios_test.go
internal/modules/enrich/requirements_events_test.go
internal/modules/enrich/requirements_independence_test.go
internal/modules/enrich/requirements_lifecycle_test.go
internal/modules/enrich/requirements_plans_test.go
internal/modules/enrich/requirements_repeats_test.go
internal/modules/enrich/requirements_results_test.go
internal/modules/enrich/requirements_runtime_test.go
internal/modules/enrich/runtime_test.go
internal/modules/enrich/ticket_note_comment_test.go
internal/modules/enrich/zz_a3s1_links_windows_engine_test.go
internal/modules/enrich/zz_wf_enrich_engine_test.go
internal/modules/link/alerts_test.go
internal/modules/link/effectrt_adapters_test.go
internal/modules/link/group_runtime_test.go
internal/modules/link/group_test.go
internal/modules/link/progress_test.go
internal/modules/link/rig_test.go
internal/modules/link/shadow_test.go
internal/modules/link/signals_test.go
internal/modules/reconcile/a4p2_gate_test.go
internal/modules/reconcile/a4p2_reconcile_test.go
internal/modules/reconcile/a4p3_reconcile_test.go
internal/modules/reconcile/a4p4_t1_reconcile_test.go
internal/modules/reconcile/a5p1_reconcile_test.go
internal/modules/reconcile/additional_test.go
internal/modules/reconcile/adversarial_test.go
internal/modules/reconcile/d242_gate_deadline_test.go
internal/modules/reconcile/effector_wire_test.go
internal/modules/reconcile/effectrt_adapters_test.go
internal/modules/reconcile/engine_test.go
internal/modules/reconcile/expired_pages_test.go
internal/modules/reconcile/malformed_request_test.go
internal/modules/reconcile/outcome_fields_test.go
internal/modules/reconcile/record_budget_test.go
internal/modules/reconcile/register.go
internal/modules/reconcile/repair_requirements_test.go
internal/modules/reconcile/reporting_test.go
internal/modules/reconcile/requirements_test.go
internal/modules/reconcile/settings.go
internal/modules/reconcile/settings_test.go
internal/modules/reconcile/sink_failure_test.go
internal/modules/reconcile/v2_scan_page_bytes_test.go
internal/modules/reconcile/w4_a4_test.go
internal/modules/reconcile/w4_should_test.go
internal/modules/ticket/a4p2_cancel_timers_test.go
internal/modules/ticket/creation_test.go
internal/modules/ticket/effectrt_adapters_test.go
internal/modules/ticket/helpers.go
internal/modules/ticket/link_events_test.go
internal/modules/ticket/metadata_test.go
internal/modules/ticket/obs5_snooze_chain_test.go
internal/modules/ticket/poll_test.go
internal/modules/ticket/record_snapshot_test.go
internal/modules/ticket/register.go
internal/modules/ticket/rig_test.go
internal/modules/ticket/settings.go
internal/modules/ticket/settings_test.go
internal/modules/ticket/yt_output_test.go
internal/modules/ticket/zz_wf_domains_test.go
internal/natsx/accessors.go
internal/natsx/advisory.go
internal/natsx/advisory_test.go
internal/natsx/bus.go
internal/natsx/bus_test.go
internal/natsx/consumer_gone.go
internal/natsx/consumer_test.go
internal/natsx/drain_test.go
internal/natsx/ensure.go
internal/natsx/ensure_test.go
internal/natsx/firstpull_test.go
internal/natsx/helpers_test.go
internal/natsx/loop.go
internal/natsx/metrics.go
internal/natsx/metrics_test.go
internal/natsx/natsx.go
internal/natsx/natsx_test.go
internal/natsx/store.go
internal/natsx/store_test.go
internal/natsx/store_watch_forward_test.go
internal/natsx/store_watch_initial_rule_test.go
internal/natsx/store_watch_initial_test.go
internal/natsx/store_watch_purge_test.go
internal/natsx/v2_admin_open_test.go
internal/natsx/v2_cas_test.go
internal/natsx/v2_consumer_test.go
internal/natsx/v2_ensure.go
internal/natsx/v2_helpers_test.go
internal/natsx/v2_if14_test.go
internal/natsx/v2_membership_test.go
internal/natsx/v2_publish_trace_test.go
internal/natsx/v2_settlement_failure_test.go
internal/natsx/v2_settlement_test.go
internal/natsx/v2_trace_test.go
internal/natsx/version.go
internal/natsx/zz_term_hookheaders_test.go
internal/outbox/entry.go
internal/outbox/fakes_test.go
internal/outbox/outbox_test.go
internal/outbox/pending.go
internal/outbox/pending_metric_test.go
internal/outbox/relay.go
internal/outbox/retention_test.go
internal/outbox/sweep.go
internal/outbox/sweep_accessors_test.go
internal/outbox/zz_quiet_default_logger_test.go
internal/procedure/dump_test.go
internal/procedure/load.go
internal/procedure/load_test.go
internal/procedure/model.go
internal/procedure/order.go
internal/procedure/reasons_test.go
internal/procedure/v2_test.go
internal/procedure/zz_quiet_default_logger_test.go
internal/procedure/zz_wf_load_test.go
internal/registry/buckets_test.go
internal/registry/core.go
internal/registry/core_test.go
internal/registry/export_gates_test.go
internal/registry/f295_datasource_gates_test.go
internal/registry/helpers_test.go
internal/registry/identity.go
internal/registry/identity_manifest_test.go
internal/registry/initial_view_test.go
internal/registry/inspect.go
internal/registry/inspection_time_test.go
internal/registry/load.go
internal/registry/load_commit_test.go
internal/registry/manifest.go
internal/registry/manifest_errors_test.go
internal/registry/nats.go
internal/registry/register.go
internal/registry/registration_test.go
internal/registry/resolution_module_test.go
internal/registry/resolution_retry_test.go
internal/registry/retry_test.go
internal/registry/schema.go
internal/registry/test_accessors_test.go
internal/registry/types.go
internal/registry/v2_scan_page_bytes_test.go
internal/registry/version.go
internal/registry/view.go
internal/registry/zz_quiet_default_logger_test.go
internal/runner/difference_test.go
internal/runner/emit.go
internal/runner/emit_test.go
internal/runner/exec.go
internal/runner/helpers_test.go
internal/runner/outbox.go
internal/runner/outbox_errors_test.go
internal/runner/prefix_test.go
internal/runner/runner.go
internal/runner/steps_test.go
internal/runner/texts_test.go
internal/runner/trigger.go
internal/runner/trigger_extra_test.go
internal/runner/trigger_test.go
internal/runner/youtrack_test.go
internal/runner/zz_quiet_default_logger_test.go
internal/runner/zz_wf_c2_outbox_test.go
internal/scheduler/bridge.go
internal/scheduler/bridge_stage_test.go
internal/scheduler/bridge_test.go
internal/scheduler/cron.go
internal/scheduler/cron_test.go
internal/scheduler/fakes_test.go
internal/scheduler/lease.go
internal/scheduler/scheduler.go
internal/scheduler/scheduler_test.go
internal/scheduler/timer.go
internal/scheduler/timer_cancel_race_test.go
internal/scheduler/zz_quiet_default_logger_test.go
internal/secret/secret.go
internal/secret/secret_test.go
internal/store/clock.go
internal/store/clock_test.go
internal/store/compaction.go
internal/store/compaction_test.go
internal/store/delete.go
internal/store/delete_test.go
internal/store/policy.go
internal/store/policy_test.go
internal/store/store.go
internal/store/test_accessors_test.go
internal/telemetry/context.go
internal/telemetry/d24_hook_source_test.go
internal/telemetry/local.go
internal/telemetry/logging.go
internal/telemetry/obs12_test.go
internal/telemetry/obs345_test.go
internal/telemetry/obs67_test.go
internal/telemetry/processor.go
internal/telemetry/spans.go
internal/telemetry/telemetry.go
internal/telemetry/test_helpers_test.go
internal/testnats/testnats.go
internal/testyt/testyt.go
internal/ticket/client.go
internal/ticket/fakes_test.go
internal/ticket/poll_test.go
internal/ticket/pollwiring_test.go
internal/ticket/procedure_helpers_test.go
internal/ticket/ticket_test.go
internal/ticket/wiring_test.go
internal/variables/check.go
internal/variables/d211_deadline_test.go
internal/variables/d234_call_bounds_test.go
internal/variables/validate.go
internal/variables/variables_test.go
internal/youtrack/fakes_test.go
internal/youtrack/procedure_helpers_test.go
internal/youtrack/wiring_test.go
internal/youtrack/youtrack_test.go
openspec/AGENTS.md
openspec/changes/.gitkeep
openspec/project.md
openspec/specs/aggregation/spec.md
openspec/specs/commands/spec.md
openspec/specs/effect-runtime/spec.md
openspec/specs/effect-scheduler/spec.md
openspec/specs/effector-contract/spec.md
openspec/specs/effector-primitives/spec.md
openspec/specs/enrichment/spec.md
openspec/specs/event-bus/design.md
openspec/specs/event-bus/spec.md
openspec/specs/grafana-library/spec.md
openspec/specs/ingestion/design.md
openspec/specs/ingestion/spec.md
openspec/specs/ingress/spec.md
openspec/specs/linking/design.md
openspec/specs/linking/spec.md
openspec/specs/migration/spec.md
openspec/specs/module-host/spec.md
openspec/specs/observability/spec.md
openspec/specs/outbox/spec.md
openspec/specs/procedure-runtime/design.md
openspec/specs/procedure-runtime/spec.md
openspec/specs/process-lifecycle/design.md
openspec/specs/process-lifecycle/spec.md
openspec/specs/rate-limiting/spec.md
openspec/specs/reconciliation/spec.md
openspec/specs/registry/spec.md
openspec/specs/reverse-channel/design.md
openspec/specs/reverse-channel/spec.md
openspec/specs/storage/design.md
openspec/specs/storage/spec.md
openspec/specs/ticketing/design.md
openspec/specs/ticketing/spec.md
openspec/specs/youtrack-effector/spec.md
procedures/now/closure.yaml
procedures/now/linking.yaml
procedures/now/modules/links.yaml
procedures/now/modules/records.yaml
procedures/now/ticket.yaml
procedures/now/youtrack.yaml
procedures/processes/aggregate.yaml
procedures/processes/alerts_query.yaml
procedures/processes/closure.yaml
procedures/processes/command.yaml
procedures/processes/compare_past_period.yaml
procedures/processes/context_alert.yaml
procedures/processes/enrich.yaml
procedures/processes/link.yaml
procedures/processes/panel_render_attach.yaml
procedures/processes/panel_resolve.yaml
procedures/processes/query_run_summarize.yaml
procedures/processes/reconcile.yaml
procedures/processes/reconcile_gate.yaml
procedures/processes/snapshot_active_alerts.yaml
procedures/processes/ticket.yaml
procedures/processes/ticket_comment_once.yaml
procedures/processes/ticket_note.yaml
procedures/settings/aggregate.yaml
procedures/settings/closure.yaml
procedures/settings/commands.yaml
procedures/settings/enrichment.schema.json
procedures/settings/enrichment.yaml
procedures/settings/linking.schema.json
procedures/settings/linking.yaml
procedures/settings/reconcile.yaml
procedures/settings/ticket.schema.json
procedures/settings/ticket.yaml
procedures/templates/bus-procedure.yaml
procedures/templates/http-procedure.yaml
procedures/templates/modules/module.yaml
procedures/variables/grafana.yaml
tools/celcheck/go.mod
tools/celcheck/go.sum
tools/celcheck/main.go
tools/celcheck/processes.go
tools/celcheck/processes_test.go
verification/docker/.gitignore
verification/docker/README.md
verification/docker/aegis.yaml
verification/docker/compose.yaml
verification/docker/nats.conf
verification/docker/secrets.env.example
verification/docker/youtrack-double.py
```

</details>

### Полный список исключений

<details>
<summary>88 путей</summary>

```text
docs/v2/spec-id-ledger.md
openspec/changes/add-aegis-v2/design.md
openspec/changes/add-aegis-v2/flows.md
openspec/changes/add-aegis-v2/probes.md
openspec/changes/add-aegis-v2/proposal.md
openspec/changes/add-aegis-v2/questions.md
openspec/changes/add-aegis-v2/specs/aggregation/spec.md
openspec/changes/add-aegis-v2/specs/commands/spec.md
openspec/changes/add-aegis-v2/specs/effect-runtime/spec.md
openspec/changes/add-aegis-v2/specs/effect-scheduler/spec.md
openspec/changes/add-aegis-v2/specs/effector-contract/spec.md
openspec/changes/add-aegis-v2/specs/effector-primitives/spec.md
openspec/changes/add-aegis-v2/specs/enrichment/spec.md
openspec/changes/add-aegis-v2/specs/event-bus/spec.md
openspec/changes/add-aegis-v2/specs/grafana-library/spec.md
openspec/changes/add-aegis-v2/specs/ingestion/spec.md
openspec/changes/add-aegis-v2/specs/ingress/spec.md
openspec/changes/add-aegis-v2/specs/linking/spec.md
openspec/changes/add-aegis-v2/specs/migration/spec.md
openspec/changes/add-aegis-v2/specs/module-host/spec.md
openspec/changes/add-aegis-v2/specs/observability/spec.md
openspec/changes/add-aegis-v2/specs/outbox/spec.md
openspec/changes/add-aegis-v2/specs/procedure-runtime/spec.md
openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md
openspec/changes/add-aegis-v2/specs/rate-limiting/spec.md
openspec/changes/add-aegis-v2/specs/reconciliation/spec.md
openspec/changes/add-aegis-v2/specs/registry/spec.md
openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md
openspec/changes/add-aegis-v2/specs/storage/spec.md
openspec/changes/add-aegis-v2/specs/ticketing/spec.md
openspec/changes/add-aegis-v2/specs/youtrack-effector/spec.md
openspec/changes/add-aegis-v2/storage-evaluation.md
openspec/changes/add-aegis-v2/tasks.md
openspec/changes/add-alert-enrichment/design.md
openspec/changes/add-alert-enrichment/examples/enrichment-settings.example.yaml
openspec/changes/add-alert-enrichment/flows.md
openspec/changes/add-alert-enrichment/probes.md
openspec/changes/add-alert-enrichment/proposal.md
openspec/changes/add-alert-enrichment/questions.md
openspec/changes/add-alert-enrichment/specs/effect-runtime/spec.md
openspec/changes/add-alert-enrichment/specs/effect-scheduler/spec.md
openspec/changes/add-alert-enrichment/specs/effector-contract/spec.md
openspec/changes/add-alert-enrichment/specs/effector-primitives/spec.md
openspec/changes/add-alert-enrichment/specs/enrichment/spec.md
openspec/changes/add-alert-enrichment/specs/event-bus/spec.md
openspec/changes/add-alert-enrichment/specs/grafana-library/spec.md
openspec/changes/add-alert-enrichment/specs/outbox/spec.md
openspec/changes/add-alert-enrichment/specs/procedure-runtime/spec.md
openspec/changes/add-alert-enrichment/specs/process-lifecycle/spec.md
openspec/changes/add-alert-enrichment/specs/reverse-channel/spec.md
openspec/changes/add-alert-enrichment/specs/storage/spec.md
openspec/changes/add-alert-enrichment/specs/ticketing/spec.md
openspec/changes/add-alert-enrichment/tasks.md
procedures/later/client-context-cmdb.yaml
procedures/later/escalation-timer.yaml
procedures/later/modules/checks.yaml
procedures/later/modules/episode.yaml
procedures/later/modules/global-checks.yaml
procedures/later/modules/grafana.yaml
procedures/later/modules/runbook.yaml
procedures/later/modules/youtrack-attach.yaml
procedures/later/recurring-problem-ticket.yaml
procedures/later/runbook-infra-redis-02.yaml
procedures/later/ticket-from-annotations.yaml
procedures/later/ticket-grafana-enrich.yaml
procedures/templates/runbook-procedure.later.yaml
production-update-plan.md
production-update-record.md
v2-prephase-audit.ru.md
v2-prephase-plan.ru.md
v2-publication-plan.md
v2-spec-consistency.ru.md
v2-spec-decisions.ru.md
v2-spec-provenance.ru.md
v2-t3-ing-9-design.ru.md
v2-t3-release-tree.ru.md
v2-transformation-facts.ru.md
v2-transformation-plan.ru.md
verification/deployment/.gitignore
verification/deployment/production-equivalence-finalize.sh
verification/deployment/production-equivalence-resume.sh
verification/deployment/production-equivalence-start.sh
verification/deployment/production-preflight.sh
verification/deployment/publish-candidate.sh
verification/deployment/rollback-candidate.sh
verification/deployment/rollout-candidate.sh
verification/deployment/verify-production-health.sh
verification/deployment/verify-rollout.sh
```

</details>
