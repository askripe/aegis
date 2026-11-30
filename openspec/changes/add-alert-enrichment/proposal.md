# Change: add-alert-enrichment

> Historical proposal. Its delta was applied before the architecture delta in the [maintained v2 specifications](../../project.md).

## Why

The owner asked for a module "который сможет можно вызывать из других cel-задач передавая параметры чтобы он вставит в тикет картинки/графики/текущее состояние алертов/графики за прошлое и повторное срабатываение", reminded that "мы собираемс переходить на схему работы с очередью и эффеекторами - возможно это разные модули", and fixed the layering:

> те алерт создает тикет
> а отдельный процесс обогощает его в зависимости от настроек по опрделеной логике
> и именно этого отдельный процесс вызывает высокоуровневые модули библиотеки графаны
> а она - низкоуровневые однозадачные
> и уже они -  вызывает примитивы работы с графаной

The expected result, in the owner's words: «на выходе я жду детальную архитектуру как новые требования openspec и предложения по фло».

Today tickets created from alerts carry only the alert line (`YT-8`); Support collects panel images, the state of related alerts and past-period charts by hand from Section 6 of the 47 cBridge/LP runbooks. The v1 core runs every procedure as one ordered, synchronous step list inside one JetStream delivery (`PRC-10`, `PRC-16`), which cannot wait (a 20 s render, a 30 min repeat interval), cannot isolate side effects of a slow external system, has no reliable hand-off of ticket events, and has no Grafana, query, attachment or rotating-token primitives. This change adds the queue/effector runtime and, on top of it, the enrichment process, the Grafana library and the effector primitives, as one coherent set of requirements.

## What Changes

The four levels of the owner map one to one: the `enrich` root process (decides what and when, from settings) → high-level library modules → low-level single-task modules → primitives (effector operations). No level is skipped.

- **ADDED `effect-runtime` (EFR-1…EFR-24).** Process file kind with pure CEL transitions; records in KV `aegis_proc` changed only by revision CAS, with outgoing commands in `pending`; waiting slots with generation, deterministic `cmd_id` and mandatory deadline; stale and duplicate results dropped; module calls and the helper rule, depth cap 4 (`EFR-15`, `EFR-16`); an optional scalar `note` in the transition output logged as `reason` (`EFR-4`, `EFR-20`); open-lifetime root with OPTIONAL `close_on` and an `idle_timeout` of 1 h…6 d, default 6 d, re-armed by every start or signal transition (`EFR-21`); startup-loaded, immutable settings, invalid settings disable only that process type (`EFR-22`); record cap 768 KiB (`EFR-23`); single replica (`EFR-24`).
- **ADDED `effector-contract` (EFC-1…EFC-15).** One command and result envelope for every callee; error classes incl. terminal `precondition` and `uncertain`; effector consumer with `MaxDeliver = max_attempts + 2`, whose two spare deliveries carry the reconcile grace and the list-only reconciliation (`EFC-5`); create-only `done.<cmd_id>` and `sent.<cmd_id>`, grace always honoured, `sent` deletable by revision only by its creating attempt after a definite rejection (`EFC-6`, `EFC-8`); reconciliation even after `not_after` (`EFC-10`); caller-supplied external identities (`EFC-11`); blob references (`EFC-12`); startup registration of settings-derived tables (`EFC-15`).
- **ADDED `effect-scheduler` (SCH-1…SCH-8).** Durable KV timers with a leader lease; advisory bridge turning exhausted deliveries into `exhausted` results (`write_sent` when a write marker exists).
- **ADDED `outbox` (OBX-1…OBX-8).** Guarded `staged → ready` entries for ordered procedures, fixed message ids, sweep and retention.
- **ADDED `effector-primitives` (PRIM-1…PRIM-20, PRIM-22, PRIM-24; PRIM-21 and PRIM-23 withdrawn, not reused).** Closed operation set for Grafana (`grafana.search`, `grafana.dashboard`, `grafana.render_panel`), queries through the datasource proxy (`metrics.query`, `metrics.query_range`, `logs.query_range`), `alerts.snapshot`, and YouTrack (`youtrack.list_attachments`, `youtrack.attach`, `youtrack.list_comments`, `youtrack.comment`); write deduplication with no second write after a lost answer (`PRIM-15`…`PRIM-17`); template grammar `{{selector}}`, `{{value:<label>}}`, `{{num:<name>}}` (`PRIM-24`); token sources and 401 handling (`PRIM-19`, `PRIM-22`); preflight gating only on configuration states, with datasource kind derived from registered templates and an empty-result logs probe (`PRIM-20`).
- **ADDED `grafana-library` (GRL-1…GRL-29).** High-level modules `context_alert`, `compare_past_period`, `snapshot_active_alerts`, `ticket_note` (`GRL-28`); low-level modules `panel_resolve`, `panel_render_attach`, `query_run_summarize`, `alerts_query`, `ticket_comment_once`; library `args`/`output`; settings model, templates, profile expansion before registration (`GRL-26`), item model, ranges (`GRL-29`), 47-row runbook ledger and pilot.
- **ADDED `enrichment` (ENR-1…ENR-9, ENR-11…ENR-29; ENR-10 withdrawn, not reused).** One open-lifetime `enrich` root per ticket; first firing gets full context, repeats get a fresh slice with `min_interval`, `max_slices` and one text-only cap comment; immutable plans and frozen windows in the root record; degrade to text; closure handled as a signal (`on_closed: finish | abandon`) without `close_on`; 6 d idle backstop; decision reasons as transition `note`.
- **MODIFIED `procedure-runtime`:** `PRC-1`, `PRC-2`, `PRC-3`, `PRC-7`, `PRC-9`, `PRC-10`, `PRC-14`; ADDED `PRC-23` (process CEL environment), `PRC-24` (pure helpers `md_text`, `url_query`, `epoch_ms`, `ts_ms`, `json_encode`, `hex16`), `PRC-25` (evaluation limits).
- **MODIFIED `ticketing`:** `YT-6`, `YT-13`, `YT-18` (shared token source), `YT-19`, `RV-18`, `RV-21`; ADDED `TEV-1`…`TEV-6` (`aegis.ticket`, `aegis.ticket.repeat`, `aegis.ticket.closed` through the outbox).
- **MODIFIED `reverse-channel`:** `RV-10`, `RV-11` (closed-event entry written before the close-link write, guarded by the link state).
- **MODIFIED `event-bus`:** `IF-8`, `IF-9`, `IF-11`, `IF-12`, `IF-13`.
- **MODIFIED `storage`:** `IF-14`; ADDED `STR-1`…`STR-3` (revision-conditioned update, delete, read).
- **MODIFIED `process-lifecycle`:** `IF-15`, `IF-18` (single merged configuration contract, no datasource `type` key and no logs-selector key), `IF-20` (secret-safe effector records), `IF-21`, `IF-22`.

**Callable from other CEL tasks.** Any process calls any library module with parameters in `args` (`EFR-15`). An ordered procedure cannot issue commands or wait; it reaches the library by emitting an event that starts or signals a process (`PRC-9`, `EFR-2`).

Coexistence: the ordered runner and `procedures/now/` keep their behaviour, except that `ticket.yaml` gains one `emit` step on the creation branch and one on the poll branch, and `closure.yaml` gains one `emit` step before its link write. Processes, scheduler, bridge and effectors start only when configured; enrichment ships dark (`enabled: false`).

## Impact

- New capabilities: `effect-runtime`, `effector-contract`, `effect-scheduler`, `outbox`, `effector-primitives`, `grafana-library`, `enrichment`.
- Modified capabilities: `procedure-runtime`, `ticketing`, `reverse-channel`, `event-bus`, `storage`, `process-lifecycle`.
- New identifier families (no collision with existing or retired ids `LNK-17`, `YT-17`, `RV-24`, `PRC-21`, `PRC-22`): `EFR`, `EFC`, `SCH`, `OBX`, `PRIM`, `ENR`, `GRL`, `TEV`, `STR`, plus `PRC-23`…`PRC-25`. Withdrawn and never reused: `ENR-10`, `PRIM-21`, `PRIM-23`.
- New NATS resources: KV `aegis_proc`, `aegis_effects`, `aegis_outbox`, `aegis_timers`, `aegis_locks`; Object Store `aegis_blobs`; one stream `aegis.>`.
- Affected code (later implementation): `internal/procedure`, `internal/celenv`, `internal/runner`, `internal/natsx`, `internal/config`, `internal/core`, `internal/ticket`, new `internal/effect`, `internal/outbox`, `internal/scheduler`, `internal/effector/{grafana,query,youtrack}`, `internal/secret`; `procedures/now/ticket.yaml`, `procedures/now/closure.yaml`; new `procedures/processes/enrich.yaml`, one process file per library module, `procedures/settings/enrichment.yaml` (example: `examples/enrichment-settings.example.yaml`).
- External preconditions (owner items): `grafana-image-renderer` deployment, YouTrack write rights for the effector user, datasource credentials. Without a renderer the pilot runs in text-and-links mode (`render.mode: disabled`).
