# Design: add-alert-enrichment

This document is non-normative. The requirements in `specs/` are the contract; where this text and a requirement differ, the requirement wins.

## 1. Context

- v1 runs each procedure as one ordered, synchronous step list in one JetStream delivery (`PRC-10`, `PRC-16`); a failure restarts from the first step.
- Tickets carry only the alert line (`YT-8`). Grafana 13.1.1 in production has no built-in renderer; alert rules carry no dashboard annotations, so the alert → panels/queries mapping is explicit settings.
- Goal: a separate enrichment process adds images, past-period charts, the active-alerts state and repeat slices to the ticket, never blocking ticket creation, layered exactly as the owner described.

## 2. The four levels

```
 alert ──▶ linking ──▶ ticket (ordered, v1) ──emit──▶ aegis.ticket / aegis.ticket.repeat
                       closure (ordered, v1) ──emit──▶ aegis.ticket.closed
                                     │ outbox relay (OBX-*, TEV-*)
                                     ▼
 L1  enrichment root process `enrich`  (one per ticket, open lifetime; decides by settings what and when)
       │ aegis.cmd.proc.<module>                                              depth 1
 L2  high-level library modules: context_alert, compare_past_period,
     snapshot_active_alerts, ticket_note
       │ aegis.cmd.proc.<module>                                              depth 2
 L3  low-level single-task modules: panel_resolve, panel_render_attach,
     query_run_summarize, alerts_query, ticket_comment_once
       │ aegis.cmd.<target>.<op>                                              depth 3
 L4  primitives (effector operations): grafana.*, metrics.*, logs.query_range,
     alerts.snapshot, youtrack.*
       │ aegis.res.<caller type>   one result per command, back up the chain
```

| Owner's words | Level | Runtime kind | Requirements |
|---|---|---|---|
| "алерт создает тикет" | — | ordered procedures + outbox events | `YT-6`, `TEV-1`…`TEV-6`, `OBX-*` |
| "отдельный процесс … в зависимости от настроек" | L1 | root process | `ENR-*`, `EFR-21`, `EFR-22` |
| "высокоуровневые модули библиотеки графаны" | L2 | process module | `GRL-1`, `GRL-12`, `GRL-13`, `GRL-25`, `GRL-28` |
| "низкоуровневые однозадачные" | L3 | process module | `GRL-8`…`GRL-11`, `GRL-14` |
| "примитивы работы с графаной" | L4 | effector operation | `PRIM-*`, `EFC-*` |

Pure work that does not wait (link building, comment text, panel selection, names and markers) is a CEL helper, not a module (`EFR-15`, `PRC-24`). No level is skipped: the root writes comments only through `ticket_note`, which composes the text and calls `ticket_comment_once` once (`GRL-1`, `GRL-28`).

Depths (cap 4, `EFR-16`):

| Path | Depths |
|---|---|
| enrich → `context_alert` → `panel_resolve` → `grafana.dashboard` | 1, 2, 3 |
| enrich → `context_alert` → `panel_render_attach` → `grafana.render_panel` / `youtrack.attach` | 1, 2, 3 |
| enrich → `context_alert` / `compare_past_period` → `query_run_summarize` → `metrics.query_range` / `logs.query_range` | 1, 2, 3 |
| enrich → `snapshot_active_alerts` → `alerts_query` → `alerts.snapshot` | 1, 2, 3 |
| enrich → `ticket_note` → `ticket_comment_once` → `youtrack.comment` | 1, 2, 3 |

One level stays spare for another caller that wraps a high-level module (`GRL-23`).

## 3. Runtime

### 3.1 Queue and processes (`effect-runtime`)
- A process transition is pure CEL over `{state, data, event, slots, settings}` producing `{state, data, calls, timers, cancel, result, note}` (`EFR-3`, `EFR-4`).
- The record in `aegis_proc` is changed only by revision CAS; outgoing commands and timer operations sit in `pending` inside the same record, so state and outbox commit atomically (`EFR-7`, `EFR-8`).
- Every call occupies a slot with generation, correlation id, deterministic `cmd_id` and `effect_key` and a mandatory deadline; late, stale and duplicate results are dropped with a reason (`EFR-9`…`EFR-13`).
- A module call is a command to `aegis.cmd.proc.<module>`; the child pid is derived from the invoking `cmd_id`; a callee name resolves to a module or an effector operation through one registry, so callers do not change if a level moves.
- Open-lifetime root (`EFR-21`): no transition cap, ends by a terminal state, an optional `close_on` signal, or the idle timer.
- Settings are loaded once at startup, validated, immutable, with a revision; invalid settings disable only that process type (`EFR-22`, `PRC-1`).

### 3.2 Effectors (`effector-contract`, `effector-primitives`)
- One consumer per operation; one command and result envelope; `output.outcome` for data outcomes; error classes `transient`, `permanent`, `invalid`, `unauthorized`, `precondition`, `uncertain`, `exhausted`, … with snake_case codes (`EFC-4`, `PRIM-3`).
- Retry by `NakWithDelay`, capped at `not_after` and `backoff_max` except for the reconcile grace (`EFC-8`); dead letters on `aegis.dlq.<target>.<op>` (`EFC-9`).
- Writes: list first, create-only `sent.<cmd_id>` before the write, create-only `done.<cmd_id>` after; a lost answer is reconciled by listing after a 30 s grace, never by a second write; a miss is `uncertain` `unreconciled` (`EFC-6`, `PRIM-15`…`PRIM-17`).
- Images never travel on the bus: renders go to Object Store `aegis_blobs` and only a reference is returned (`EFC-12`, `PRIM-9`).
- Queries use registered templates only; commands carry the template id, matchers, numeric params, datasource alias and window (`PRIM-6`, `PRIM-24`, `EFC-15`).

### 3.3 Scheduler (`effect-scheduler`)
KV timers in `aegis_timers`, fired by the holder of a leader lease in `aegis_locks`; firing is at-least-once and filtered by slot generation. The advisory bridge listens to max-deliveries advisories for effector consumers and writes the final `exhausted` outcome (`write_sent` when `sent.<cmd_id>` exists, else `no_outcome`) if `done.<cmd_id>` is still absent (`SCH-6`). No delayed-message headers are used (`SCH-8`).

### 3.4 Outbox (`outbox`)
Ordered procedures write `aegis_outbox` entries with `emit`: `staged` → `ready` → deleted, or `staged` → `orphaned` after `outbox.orphan_after`. A `staged` entry is published only while its guard holds (a null guard counts as false). The runtime stamps `created_at`, used as `event.at`. Fixed message ids make publication idempotent within the duplicate window (`OBX-1`…`OBX-8`).

| Event | Written by | Guard | Message id |
|---|---|---|---|
| `aegis.ticket` (`TEV-1`, `TEV-2`) | creation branch, before the link write | `link.ticket == T` | `ticket-created:<T>` |
| `aegis.ticket.repeat` (`TEV-5`) | poll branch after the unresolved-ticket comment (`RV-18`) | null | `ticket-repeat:<T>:<S>` |
| `aegis.ticket.closed` (`TEV-6`) | closure, before the close-link write (`RV-10`) | `link.state == closed` | `ticket-closed:<T>:<E>` |

### 3.5 Storage (`storage`)
`Store` gains revision-conditioned `Update` and `Delete` and revision on read (`STR-1`…`STR-3`); startup ensures the runtime buckets `aegis_proc`, `aegis_effects`, `aegis_outbox`, `aegis_timers`, `aegis_locks` and Object Store `aegis_blobs` (`IF-14`). The outbox sweep lists keys through the KV adapter outside `Store`; all its writes stay revision-conditioned.

## 4. Enrichment behaviour (summary)

- `enrich` is started by `aegis.ticket` or by an earlier `aegis.ticket.repeat`, keyed by ticket, and signalled by repeat and closed events (`ENR-1`, `ENR-2`).
- First firing: a full plan (context, past period, active alerts, summary comment). Repeats: a fresh slice when `min_interval` (default 30 m) has passed, up to `max_slices` (default 5), then one text-only cap comment (`ENR-6`…`ENR-9`).
- Plans, windows, names and markers are frozen in the root record (`ENR-13`…`ENR-16`); failures degrade to text (`ENR-17`, `ENR-18`).
- Every transition sets `note` to its decision reason, so the log shows why a repeat was admitted or suppressed (`ENR-22`).

## 5. Decisions and alternatives

| Decision | Chosen | Alternatives considered |
|---|---|---|
| Atomic state + commands | `pending` inside the record, CAS on revision | separate outbox key (not atomic); NATS batch publish (version unknown); publish-then-write (orphan commands) |
| Ticket-event reliability | guarded outbox entries with fixed message ids | publish after the link write (lost on crash); consumer reading `aegis.link` |
| Plan execution | the root runs the plan itself | orchestrating `enrich_full` module (costs a depth level, hides the decision level) |
| Per-ticket state over days | open-lifetime root | 24 h roots chained by events; KV keys in the data bucket |
| Settings | startup-loaded, immutable, invalid → disable type | hot reload; settings effector |
| Query templates | in process settings, registered at startup | query text in commands (injection risk); templates in `IF-18` |
| Write identity | caller-supplied semantic names and markers | `effect_key` only (breaks on a re-arm above the caller) |
| Write dedup | in the write primitive | list-before-write in the library |
| Delayed retry | `NakWithDelay` capped at `not_after` | consumer `BackOff`; scheduler retries |
| 401 | one in-attempt token re-read and repeat, else terminal | nak with maximum backoff |
| Query route | Grafana datasource proxy, GET only | direct datasource access with own credentials |
| Global storm budget | not in this change | `budget.reserve` effector (later) |
| Replicas | one replica | multi-replica with distributed per-issue locks |

### 5.1 Cross-cutting resolutions

| Topic | Resolution | Alternatives considered |
|---|---|---|
| Write redelivered after `not_after` | the `done`/`sent` lookup precedes the `not_after` check; a delivery that finds `sent.<cmd_id>` reconciles even after `not_after`; a list-only reconciliation is not an attempt (`EFC-6`, `EFC-10`, `PRIM-17`) | finish `expired` without reconciliation (loses a stored write's identity) |
| Closing the root | `close_on` is OPTIONAL (`EFR-21`); `enrich` declares none and treats the closed event as an ordinary signal: ends at once when idle, otherwise `closing` and ends after the running plan (`on_closed: finish`) or cancels it (`abandon`) (`ENR-12`); idle timer is the backstop | mandatory `close_on` ending the root right after the transition (would cut an in-flight plan) |
| Idle timeout | 1 h…6 d, default 6 d, re-armed by every start or signal transition (`EFR-21`, `ENR-25`) | 7 d counted only while no slot is armed (slots live at most `run_timeout`, so the condition adds nothing) |
| Template grammar | `PRIM-24` grammar only: `{{selector}}`, `{{value:<label>}}`, `{{num:<name>}}`, single pass, no re-scan; `${profile.*}` expanded at settings load before registration, one template per profile under `<type>.<profile>.<item id>` (`GRL-11`, `GRL-18`, `GRL-26`, `EFC-15`) | free `{{<name>}}` placeholders; runtime-time profile substitution |
| Grace on the last delivery | grace always honoured, also on the last delivery and after `not_after`; writes only on deliveries ≤ `max_attempts`; the two spare deliveries of `MaxDeliver` carry the grace nak and the reconciliation (`EFC-5`, `EFC-6`, `EFC-8`); crash loops go to `SCH-6` | last delivery reconciles at once (a rushed list misses lagging items and turns a stored write into `unreconciled`) |
| Datasource kind and logs probe | no new keys: kind derived from the templates and operations registered for the alias; logs preflight is an empty-result query; aliases with no use are not probed (`PRIM-20`, `IF-18`) | `grafana.datasources.<alias>.type` and `effectors.preflight.logs_selector` in `IF-18` (two places for one fact) |
| Decision log lines | optional scalar `note` (≤ 200 chars, not stored) in the transition output, logged as `reason` (`EFR-4`, `EFR-20`, `ENR-22`) | decision only in `data.decision` (invisible in logs) |
| `sent.<cmd_id>` deletion | create-only; only the creating attempt may delete it by revision (`STR-2`), and only after a definite rejection (429, 401, 403, other 4xx) (`EFC-6`, `PRIM-17`) | never delete (a rejected write would later look `uncertain`); delete by any attempt (races) |
| Purpose sections | every new capability spec has `## Purpose` | — |

## 6. Ordering choices

- **Closure entry before the close-link write.** The closed-event outbox entry is written before the close-link write and guarded by `link.state == closed` (`RV-10`, `TEV-6`). Closure redelivery (`RV-12`) skips an already closed link, so an entry written after the link write would be lost on a crash between the two. With the guard the event is still published only after the link is closed, which is what "after the close-link write" means for consumers.
- **`idle_timeout` default 6 d (range 1 h…6 d).** Kept below the 7 d retention of `aegis_effects` and `aegis_blobs`, so a root never outlives the `done` records and blobs it may still meet. After expiry a new repeat restarts the root with empty `data` (anchor and per-ticket cap are lost, documented in `ENR-25`); slot generations keep new `cmd_id`s distinct from the earlier incarnation's.
- **Datasource kind without a key.** The configuration contract has no `grafana.datasources.<alias>.type` and no `effectors.preflight.logs_selector`; a loaded process that calls an operation not configured fails startup (`EFR-15`).

## 7. Risks

- Renderer absent or under-provisioned: text-and-links mode; effector concurrency bounds load.
- Datasource credentials: renders may show "No data"; checked by acceptance probes before a profile is enabled (`GRL-24`).
- Renders are not cluster-scoped; mixed environments on one ticket (`ENR-5`, `ENR-27`).
- No global storm guard in the pilot; one replica, per-issue write serialisation in-process (`EFR-24`, `PRIM-13`).
- Advisories are fire-and-forget; a lost advisory is covered by the slot deadline (`EFR-10`).

## 8. Migration and rollout

1. Storage, outbox, `emit`; ticket events observable with no consumer.
2. Process runtime, CEL environment and helpers, settings, scheduler, bridge.
3. Effector framework and primitives behind configuration.
4. Grafana library and `enrich`, deployed dark (`enabled: false`).
   Tickets already open when enrichment is enabled are not backfilled: a root started by a repeat whose `created_at − starts_at` exceeds `repeat.first_firing_max_age` (1 h) records `skipped` `legacy` and gets no context and no slices (`ENR-3`).
   Exception: a root restarted after idle expiry (`event.restarted`, `EFR-21`) is exempt, so a legacy ticket quiet for 6 d that fires again gets a full enrichment (`ENR-25`) — a backfill path.
5. Pilot 1 `cb-rt-order-exec-latency` with `render.mode: disabled`, images once the renderer is confirmed; pilot 2 `cb-gw-lp-disconnects`; then families one by one.

Rollback: `enabled: false` in `settings/enrichment.yaml` and restart. Migrating `procedures/now/` to processes is a later, separate change.
