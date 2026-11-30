# Change: add-aegis-v2 — process roles, domain modules, effectors and rate limiting

> Historical proposal. Its delta is already part of the [maintained v2 specifications](../../project.md).

## Why

Aegis v1 runs as one process that takes webhooks, links alerts, creates tickets and closes them, all in one place. The
enrichment change (`add-alert-enrichment`) added a process runtime, effectors and an outbox on top of that, but it still
assumes one replica. The owner asked for the next version to define how the system works and to split it clearly into
modules:

> на выходе я жду детальную архитектуру как новые требования openspec и предложения по фло
> (owner-dialogue-enrichment.md)

> в нем мы хотим получить на выходе именно такую схему работы как хотим и понятное разделение на модули
> наверное закрытие уйдет в модуль
> будет 3 вида процессов (по отдельности масштабируемых)
> (owner-dialogue-v2.md)

This change answers those requests. It defines three process kinds that scale independently. It moves linking,
ticketing, closure, commands and reconciliation into process modules. It adds a YouTrack effector with a shared rate limiter and the «мы ждём» waiting signal, and it gives aggregation one owner.

**Edition 2** applies the owner's answers to every open question (`questions.md`, all closed) and adds observability:

> мы хотим иметь "гарантированную в итоге" очередь
> поэтому кинули в очередь и на этом забыли о действии
> (owner-answers.md, Q-2903)

> давай в код заложим возможность отправки спанов,  а в aegis - метрики исходя из 4GS
> (owner-answers.md, observability)

Edition 2 changes these things:
- The effector owns the eventual outcome of every YouTrack write, and no `uncertain` result reaches a caller.
- Aggregation is configurable module logic built on two-way YouTrack comment operations.
- The marker moves to the `Aegis ID` field.
- New commands: `close`, `relink`, and `check` / `check --force`. Unknown or denied commands get silence.
- Membership gets a TTL plus compaction.
- Closing or relinking a ticket with several links is all-or-nothing, with automatic compensation in the runtime, the
  YouTrack write as the operation's last step (its final failure undoes the link steps) and a non-fatal halt after
  repeated failure (owner Q-2942…Q-2945, confirmed and extended in Q-2948…Q-2957).
- New capability: observability.
- Telegram is removed from the change.

## What Changes

### Foundation and supersession

- This change **builds on `add-alert-enrichment`** and assumes it has been applied. Every requirement that
  `add-alert-enrichment` introduced and this change modifies (EFR-*, EFC-*, SCH-*, OBX-*, STR-*, PRIM-*, ENR-*,
  GRL-*, TEV-*, and IF-14, IF-18, IF-21, RV-10, RV-11, RV-18, RV-21, YT-6, YT-13, IF-8, IF-9, PRC-24) carries a
  «Change:» line that says what changed against the enrichment text.
- **Archive-order dependency (hard prerequisite):** `add-alert-enrichment` SHALL be archived before this change.
  The MODIFIED deltas of this change (among them `PRC-24`, `TEV-1`, and the capabilities `effect-runtime`,
  `effect-scheduler`, `effector-contract`, `effector-primitives`, `enrichment`, `grafana-library` and `outbox`) name
  requirements and capabilities that exist in `openspec/specs` only after that archive; until then
  `openspec validate add-aegis-v2 --strict` reports them and archive would refuse them. After the sibling archive,
  validation is re-run (task 0.1).
- **BREAKING:** v2 **supersedes the single-replica clauses of `add-alert-enrichment`** in EFR-24, IF-18, EFR-15 and
  PRIM-13. Every process kind runs as several instances. Correctness comes from the shared NATS stores
  (revision-conditioned writes, leases, message-id deduplication), not from being the only instance.
- **Three process kinds, each scaled on its own:**
  - **ingress** (`aegis-ingress`, 3 replicas): accepts HTTP hooks, authenticates them, deduplicates them and publishes
    them to `aegis.in.*`. It holds no domain state.
  - **module hosts** (`aegis-host`, ≥ 2 replicas): run the process modules (link, ticket, closure, command,
    reconciliation, enrichment, aggregate) on shared consumers.
  - **effectors** (≥ 1 instance per target): the only processes that talk to external systems (YouTrack, Grafana,
    metrics, logs). They are added at runtime by starting them (MIG-10). Each declares a manifest in the registry.
  - A combined role is kept for development only (HST-8).
- **Effector-owned write outcome (edition 2):** the caller publishes a write and forgets it. The effector reconciles by
  an exact `Aegis ID` search after the verified index lag, repeats only on a reliable miss, and publishes one final
  event (EFC-18, YTE-22, PRIM-17). The release of an unreconciled create (old YTE-15) is deleted. `/aegis recreate` is
  only a manual lever.
- **Observability (edition 2):** one OpenTelemetry trace per hook path, carried in W3C headers on every bus message, and
  Prometheus metrics for the four golden signals per process kind, module and effector (OBS-1…OBS-15).

### Per capability

| Capability | Kind | ADDED | MODIFIED | REMOVED | Summary |
|---|---|---|---|---|---|
| ingress | new | 13 (ING-1…13) | 0 | 0 | HTTP hook role: routes and subjects, envelope, deduplication keys, `AEGIS` stream publication (discard `new`, MaxAge 30 d, 6 GiB, answers `503` when full), per-source auth, body limits, Alertmanager fan-out stage, YouTrack hook consumers, Alertmanager deduplication window gated by a probe (ING-12), and W3C trace start and headers (ING-13). There is no Telegram route. |
| ingestion | existing | 1 (MOD-23) | 11 (MOD-1…4, 11, 12, 18…22) | 0 | **BREAKING:** the HTTP request now ends at publication. Record writes and fan-out move to the stage consumer, which acknowledges messages instead of answering HTTP. An oversized record goes to the DLQ, and ingress returns the `413`. The ingest span is a child of the hook trace (MOD-23). |
| module-host | new | 9 (HST-1…9) | 0 | 0 | Host role, shared unordered consumers, type selection per host, rolling restart under the skew rule (HST-4; no hot reload), trigger rule, `aegis.host.started`, scaling signal, development combined role, shadow subject rewriting. |
| registry | new | 14 (REG-1…14) | 0 | 0 | Registry and catalog buckets, instance identity, effector manifest (classes, `limits` with `hold_max`/`rate_keys`/`repeat_max`, `gates` map incl. `aegis_id_field`, `identity`), heartbeats, target resolution, load-time and run-time target checks, time base, built-in core targets `store.get`, `store.scan`, `objects.put`. |
| effect-runtime | enrichment | 5 (EFR-25…29) | 11 (EFR-1, 2, 4, 5, 9, 15, 16, 19, 21, 22, 24) | 0 | **BREAKING:** replica independence replaces the single-replica clause (EFR-24, EFR-15). Transition output gains `decline`, `puts`, `publish`, `outcome`, `wait`, `replies` and per-call `opts` (EFR-4). Adds the open-lifetime root process and record location, process limits with call depth, waiting-signal delivery (EFR-25), dynamic call by name (EFR-26) and keyed module calls with replies (EFR-27). Adds the all-or-nothing group operation over a ticket's links with reverse-order compensation and the final YouTrack write step performed by the runtime before `commit` (EFR-28; owner Q-2943…Q-2945, Q-2955, Q-2956), and the non-fatal halt of a type after repeated group failures, with per-type counters, resume and reconciliation (EFR-29; owner Q-2943…Q-2945, Q-2952). |
| effector-contract | enrichment | 3 (EFC-16…18) | 6 (EFC-1, 2, 5, 6, 13, 15) | 0 | Command envelope gains optional `opts.wait_signal_after_ms`. The effector consumer `MaxDeliver` formula includes `3×(1+repeat_max)`. A miss never ends `uncertain` (EFC-6), and the effector owns the eventual outcome of every write (EFC-18). Also: the bridge message id (EFC-1), the effector lifecycle, and one waiting-signal frame (EFC-17). |
| effect-scheduler | enrichment | 1 (SCH-9) | 3 (SCH-2, 3, 6) | 0 | Leader lease and firing across replicas; recurring (`cron.*`) timers; bridge republication of an exhausted write with `sent` for effector reconciliation (SCH-6). |
| outbox | enrichment | 1 (OBX-9) | 2 (OBX-4, 5) | 0 | Post-commit flush and a sweep under the `outbox-sweep` lock, using the server time base; the trace context is stored with each entry (OBX-9). |
| event-bus | existing | 1 (IF-25) | 3 (IF-7, 8, 9) | 0 | Duplicate window 2 min → 10 min. Heartbeats are KV-only. Ordered handling is limited to the consumers that need it. Every bus message carries `traceparent`/`tracestate` headers outside ids and CAS (IF-25). |
| procedure-runtime | existing | 0 | 4 (PRC-1, 18, 19, 24) | 0 | PRC-18 (HTTP-triggered run) is retired with its id kept, because HTTP now ends at ingress. PRC-24 adds the marker helpers (`aegis_marker*`, any `Aegis-…-ID:` line neutralised) and `agg_compose_comment`. There is no Telegram helper. YTE-2 is the only authority for the marker format. |
| storage | existing | 6 (STR-4…9) | 1 (IF-14) | 0 | IF-14 is the single store and key table: replication profile (R3 default, STR-4), `max_bytes` per store, retention (stream 30 d / 6 GiB, service data 7 d), `aegis_rate` TTL 24 h, `tkr.` and `memberc.` prefixes; record location and the server timestamp on read; membership TTL 120 d (STR-8) and compaction of closed episodes after MIG-7 (STR-9). |
| process-lifecycle | existing | 0 | 4 (IF-15, 18, 19, 21) | 7 (LNK-15, YT-15, RV-6, RV-7, RV-14, RV-25, RV-27) | **BREAKING:** the single-process lifecycle is replaced by per-role startup and stop. IF-18 supersedes the single-replica configuration clause, reads no Telegram configuration, and records rolling restart as the way to change definitions. In-process consumer lifecycles for linking, ticketing and closure are removed. |
| migration | new | 10 (MIG-1…10) | 0 | 0 | Data stays in place. One ordered rollout: platform readiness (backup by SRE-1258, not by aegis), the platform NATS instance `nats-aegis` of SRE-1258 (3 nodes in one zone, PVC 30 GiB, `max_file_store` 20 GiB, `max_payload` gate), the data move from `aegis-nats` by backup and restore, store settings and R3 through the platform values, provision without store settings, effectors before hosts, shadow, replay, cutover, controlled run with the marker in `Aegis ID`, a 7-day rollback window, cleanup with one-off membership compaction. Rolling restart and runtime effectors after cutover (MIG-10). |
| linking | existing | 17 (LNM-1…17) | 11 (LNK-1, 2, 4, 5, 6, 7, 9, 10, 12, 13, 14) | 2 (LNK-11, LNK-18) | **BREAKING:** linking becomes the `link` process type with a decision table, episodes, concurrency across hosts, attach/close signals and shadow mode. Also new: the `relink` signal from commands (LNM-14), the «проверить связи» chain (LNM-15), membership TTL 120 d (LNM-5), and compaction behind `linking.compact_membership` (LNM-16). LNK-3 and LNK-8 are unchanged. Group steps `commit` / `undo` for all-or-nothing closure and relink (LNM-17). |
| ticketing | existing | 19 (TKM-1…19) | 23 (YT-1…6, 11…14, 16; RV-16…21; TEV-1…6) | 2 (YT-18, YT-19) | **BREAKING:** ticketing becomes the `ticket` process type. It creates with the `Aegis ID` marker, and the create outcome is owned by the effector (re-arm with the same marker, no `uncertain`, no `confirming`). Also: the attach handshake, appended repeat comments, snooze, `retry_create` as a manual lever, following a relinked link (TKM-18), and a periodic CEL state poll every hour that ignores snooze (TKM-19). The YouTrack connection moves to the YouTrack effector. |
| reverse-channel | existing | 16 (CLM-1…16) | 10 (RV-3, 8…13, 15, 22, 23) | 6 (RV-1, 2, 4, 5, 26, 28) | **BREAKING:** the webhook endpoint moves to ingress. Closure becomes the `closure` process type (pending resolution, close request, completion, migration of open links). Commands may request closure: `close` and `relink` reach closure with source `command` (RV-15, CLM-6, CLM-15, CLM-16). |
| commands | new | 20 (CMD-1…20) | 0 | 0 | `command` process type for YouTrack comments. Strict grammar and a closed verb set (`help`, `status`, `refresh`, `snooze`, `unsnooze`, `check [--force]`, `recreate`, `close`, `relink`; no `rate_reset`). Per-verb allowlists, and silence on an unknown verb or a denied author. An edited comment does not run again (CMD-20). `close`/`relink` run all-or-nothing group operations over the ticket's links with the YouTrack write as the last step and then work as closure triggers (CMD-16…18, Q-2955, Q-2956); `check --force` is repair (CMD-19). Replies go through effectors, with audit records. Telegram is out (CMD-13). |
| reconciliation | new | 17 (RCN-1…17) | 0 | 0 | Reconciliation is `check`. It joins on the `Aegis ID` field. Cron, host start and `/aegis check` run it in mode `report`, which covers all categories. `/aegis check --force` runs mode `force`, which repairs all five categories with per-category actions (RCN-9, RCN-14…17). There is no `repair_enabled`. Reports stay 7 d in `aegis_blobs`. |
| enrichment | enrichment | 0 | 4 (ENR-1, 2, 3, 17) | 0 | Enrichment runs as a module on hosts. Trigger events and repeat candidates follow the new ticket events. |
| grafana-library | enrichment | 0 | 4 (GRL-1, 9, 14, 23) | 0 | Layers and callers aligned to effector targets and aggregation keys; outcomes without `uncertain`. |
| effector-primitives | enrichment | 0 | 8 (PRIM-1, 3, 13, 16…20) | 0 | **BREAKING:** PRIM-13 supersedes the single-replica clause, so bounds apply per instance across several instances. Also: the pre-write marker with reconciliation and repeat on a reliable miss (PRIM-17), codes without `uncertain` (PRIM-3), preflight of the `Aegis ID` field (PRIM-20), and token sources. Telegram is removed. |
| youtrack-effector | new | 21 (YTE-1…14, 16…22) | 0 | 0 | Operation set and classes, the marker in the `Aegis ID` field (YTE-2, YTE-19), `get_issue`, exact `search_issues`, `create_issue` with duplicate protection, and lost-create search with a repeat on a reliable miss. Also `update_fields`, `set_state` and `link_issues` limited to allowlists (YTE-20), two-way comment operations `count_comments`/`delete_comments`/`append_comment` (YTE-16…18), own-comment recognition (YTE-21), the eventual outcome of every write (YTE-22), the cross-instance issue lock and own identity. YTE-15 (release of an unreconciled create) was deleted and its id is not reused. |
| rate-limiting | new | 12 (RLM-1…12) | 0 | 0 | Shared limiter in `aegis_rate` (compare-and-set, clock handling), hold/defer/refuse, deferrals are not attempts, 429 handled inside the effector, shared upstream pauses that end only by time, the «мы ждём» waiting signal, degraded mode `rate / N` while `aegis_rate` is down, metrics. |
| observability | new | 15 (OBS-1…15) | 0 | 0 | OpenTelemetry trace export in ingress, host and effector. A disabled or failing exporter does nothing. There is one trace per hook path, and W3C context is carried in NATS headers and stored with deferred work. Also: span names and attributes, trace ids in logs, and `/metrics` on `admin.listen`. Metrics cover the four golden signals (latency, traffic, errors by class, saturation) with bounded cardinality. The storm objective (5 min) has rules, an alert and a dashboard. NATS server metrics are out of scope (SRE-1258). |
| aggregation | new | 12 (AGG-1…12) | 0 | 0 | The `aggregate` module: configurable families (`yt_repeat` with `append`, `yt_slices`, `render_coalesce`; no Telegram family), key `<family>:<aggregation key>`, flush rules, reaction to the waiting signal, merged-send identity, outcome per item without `uncertain`. Also the durable "append, do not write new" target (AGG-11) and count / trim / append via the YouTrack two-way operations (AGG-12). |

## Impact

- **Specs:** 25 capability files (counts above). The telegram-effector capability of edition 1 was deleted, and
  observability was added. New id families: `ING`, `REG`, `HST`, `MIG`, `LNM`, `TKM`, `CLM`, `RCN`, `CMD`, `YTE`, `RLM`,
  `AGG` and `OBS`. No retired, withdrawn or deleted id is reused (TGE-*, YTE-15).
- **Code (later, not part of this change):** `internal/amhandler`, `internal/core`, `internal/config`, `internal/natsx`
  (`ensure.go`: duplicate window, stream limits), `internal/runner`. New `internal/ingress`, `internal/registry`,
  `internal/host`, a limiter package, YouTrack verbs (including the two-way
  comment operations), OpenTelemetry tracing and Prometheus metrics in all three process kinds, and the `aggregate`, `link`, `ticket`,
  `closure`, `command` and `reconcile` modules.
- **Configuration:**
  - `nats.duplicate_window` (10 min), `nats.max_bytes.<store>` and `nats.max_bytes.stream`.
  - Limiter policies per effector, and `youtrack.*`: projects, `create_grace`, `repeat_max`,
    `writable_fields`, `allowed_states` (`Done`, `Duplicate`), `allowed_link_types` (`Relates`, `duplicates`) and tags.
  - `nats.replicas` (default 3), the membership TTL `nats.member_ttl` (120 d, on `member.` and `memberc.`) and `linking.compact_membership` (false until MIG-7).
  - `telemetry.traces.*` and `admin.listen` for metrics.
  - `runtime.group.step_wait` (10 min) and `runtime.group.halt_after` (3) for the group operation (EFR-28, EFR-29).
  - Settings files `settings/ticket.yaml` (`poll.every`, `poll.when`), `closure.yaml`, `reconcile.yaml` (no
    `repair_enabled`), `commands.yaml` (per-verb allowlists, `close.*`, `relink.*`; no `reply_unknown`/`reply_denied`)
    and `aggregate.yaml`.
- **NATS assets:**
  - Cluster: the platform instance `nats-aegis` (`sre/k8s platform/13.nats`, chart `nats` 2.15.3,
    `nats://nats.nats-aegis.svc:4222`, SRE-1258) replaces the `aegis-nats` release: 3 nodes, every asset at R3, PVC 30 GiB,
    `max_file_store` 20 GiB, `max_payload` 1 MiB until the platform values raise it to ≥ 4 MiB + 16 KiB. The platform
    values own every stream and bucket setting; backup and restore are the platform's.
  - `AEGIS` stream: MaxAge 30 d, 6 GiB, discard `new`, alert at 70 %.
  - New KV buckets: `aegis_registry`, `aegis_catalog` and `aegis_rate` (TTL 24 h).
  - New prefixes: `tkr.`, `link.<H>` and `memberc.` in the data bucket (per-key TTL `nats.member_ttl` on `member.` and `memberc.`, allowed on the v1 data bucket by the platform values in `MIG-3` step 4 after probe P-30); `mark.`, `defer.`, `pre.` and `cancel.` in
    `aegis_effects`. New locks: `yt.`, `ytc.` and `outbox-sweep`. New timers: `cron.*`.
  - New subjects: `aegis.in.>`, `aegis.wait.>`, `aegis.host.started`, `aegis.reconcile.*`, `aegis.enrich.refresh`,
    `aegis.ticket.snooze`, `aegis.cmd.store.*` and `aegis.cmd.objects.put`.
  - Shadow assets `aegis.shadow.>` and `aegis_shadow_effects`, kept until cleanup (MIG-7).
  - IF-14 is the single store and key table.
- **Operations:**
  - Deployments: `aegis-ingress` (3), `aegis-host` (≥ 2) and ≥ 1 per effector target. The v1 `aegis` Deployment is
    removed at cleanup.
  - One idempotent `aegis provision` step: it checks the stores and creates consumers; it sets no store setting.
  - Definitions and settings change by a rolling restart of hosts. Effectors are added at runtime.
  - NATS backup/restore and NATS server metrics are provided by the platform (SRE-1258), not by aegis.
  - Rollout, shadow, replay, cutover, controlled production run and rollback follow MIG-3.
  - Scrape `/metrics` on every pod, plus OTLP export when a collector is configured (probes P-26…P-29).
  - The runbook explains how to clear a rate-limit pause: delete `rl.<key>` in `aegis_rate` with the NATS CLI.
  - Expected behaviour differences against v1 are listed in MIG-5: repeat comments appended to one comment, hourly-poll synthetic resolutions, identical Alertmanager bodies
    inside the window counted once, and episode values under concurrent delivery.
- **Design documents:**
  - `design.md`: decisions, subject and trigger tables.
  - `flows.md`, `questions.md` (owner items, all closed in edition 2), `probes.md` (three of them gate cutover or
    `create_issue`) and
    `tasks.md`.
  - `storage-evaluation.md` is attached as a **non-normative design document**. It holds the storage evaluation and
    sizing behind IF-14; where it differs from a requirement, the requirement wins.

## Out of scope (TODO)

- **Telegram:** the effector, command rights and their configuration, ticket binding of Telegram commands, exposure
  and delivery, and reading the chat as an application after a crash. CMD-13 states the exclusion, and ingress has no
  Telegram route.
- **PostgreSQL** as an additional read layer beside KV for reports and history. It is not a replacement for KV.
- **NATS backup/restore, NATS as a platform component and NATS server metrics:** ticket SRE-1258.

## Origin (non-normative)

| Area | Origin work package |
|---|---|
| ingress, module-host, registry, migration, effect-runtime, effector-contract, effect-scheduler, outbox, event-bus, procedure-runtime, ingestion, storage, process-lifecycle (MODIFIED part) | WP-1 process roles |
| linking, ticketing, reverse-channel, commands, reconciliation, enrichment, grafana-library, process-lifecycle (REMOVED part) | WP-2 domain modules |
| youtrack-effector, rate-limiting, aggregation, effector-primitives | WP-3 effectors and rate limiting |
| observability; edition-2 changes in all capabilities | Edition 2 (owner answers, `questions.md`) |
| `storage-evaluation.md`, store sizing in IF-14 and MIG-3 | WP-4 storage evaluation |
