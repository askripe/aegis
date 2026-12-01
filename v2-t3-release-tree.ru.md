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
