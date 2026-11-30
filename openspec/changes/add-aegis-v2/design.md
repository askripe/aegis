# Design: add-aegis-v2

Non-normative. The requirements in `specs/` are the contract; where this text and a requirement differ, the requirement
wins. This change builds on `add-alert-enrichment` (`EFR`, `EFC`, `SCH`, `OBX`, `STR`, `PRIM`, `ENR`, `GRL`, `TEV`) and
supersedes its single-replica clauses (`EFR-24`, `EFR-15`, `IF-18`, `PRIM-13`). The storage evaluation
(`storage-evaluation.md`) is attached as a non-normative design document; owner items are in `questions.md`, facts to
obtain in `probes.md`, the end-to-end flows in `flows.md`.

Edition 2 applies the owner's answers to the edition-1 questions and adds observability. In summary: the YouTrack
command verbs gain `close` and `relink`, which are closure conditions; rights are per verb; an unknown or denied
command gets silence. `check` reports and `check --force` repairs. Every effector owns the eventual outcome of each
write it accepts, so no `uncertain` result reaches a caller. Aggregation is configurable module logic built on
two-way YouTrack comment operations. The issue marker lives in the custom field `Aegis ID`. Membership keys get a
120-day TTL plus compaction. NATS runs with 3 nodes and R3. Traces and four-golden-signal metrics are added (`OBS-*`).
**Telegram is out of this change** (TODO: fine-grained rights, ticket binding, delivery, reading the chat as an
application after a crash). Also out of scope: PostgreSQL (TODO, a read layer beside KV, not a replacement) and NATS
backup/restore and NATS server metrics (platform component, SRE-1258).

## 1. Context and owner's words

v1 is one `aegis` process: it serves the hooks, runs three ordered procedures (`linking`: `aegis.alert` → `link.<H>`,
`member.*`, `aegis.link`; `ticket`: `aegis.link` → YouTrack create / poll / comment, `ticket.<T>`, synthetic
`aegis.youtrack`; `closure`: `aegis.youtrack` → `link.<H>` closed) and calls YouTrack in-process.
`add-alert-enrichment` adds processes, effectors, scheduler and outbox but states one replica.

The owner asks for three independently scalable process kinds:

> будет 3 вида процессов … вход / обработчики модулей / выход

> aegis - 3 процесса сидящих за сервисом сидящим за ingress

> обработка эффекторов точно выносится в отдельные процессы - чтобы их можно было легко добавлять на лету

> хочется чтобы cel мог динамически их вызывать или я бы мог их регистрировать

for the domain logic to leave the core:

> по сути я вижу это как очередь в которой живут линки
> в соседней очереди периодически появляются задания и обработчики их обрабатывают
> например при открытии необходимо проверить связи и слинковать и дописать комментарий
> при закрытии - возможно тоже проверить и приложить картинок

for rate limits and a «we are waiting» signal:

> и подумай о rate limit - что grafana, что tg могут обрабатывать команды не слишком часто
> возможно потребуется также принимать команды от эффекктора " мы ждем" и тогда объединять несколько событий для отправки или агрегировать их

and asked how work is started at all:

> вот мы положили что-то в открытии в kv - по идее мы еще должны вызвать какой-то модуль напрямую для обеспечения дальнейшей работы?

and, in edition 2, for an effector-owned outcome of every write and for observability:

> мы хотим иметь "гарантированную в итоге" очередь
> поэтому кинули в очередь и на этом забыли о действии

> давай в код заложим возможность отправки спанов,  а в aegis - метрики исходя из 4GS

The single answer to the KV question is §5: no KV write starts anything (`HST-5`, `REG-10`); every transition of
every process is started by a **message**, a **timer** or a **signal**.

## 2. Three independently scalable process kinds

```
 Alertmanager ─┐                                    ┌──────── module hosts (≥2) ─────────┐        ┌─ effectors (per target, N each) ─┐
 YouTrack wf ──┴─► k8s Ingress ─► ingress ×3 ─► NATS stream aegis.> ◄─► ingest stage, modules ─► aegis.cmd.<t>.<op> ─► YouTrack, Grafana
                   (Service)    (no KV, no egress)  │  KV, Object Store  │ scheduler / sweep leases │ ◄─ aegis.res / aegis.wait ◄──┘   (only egress)
                                                    │ 3 nodes, R3        │ advisory bridge          │
                                                    └────────────────────┘  traceparent on every message; /metrics on admin.listen (OBS-*)
```

| Process kind | State | Talks to | Scales by | Requirements |
|---|---|---|---|---|
| ingress | none | NATS publish only | request rate; 3 replicas | `ING-*`, `OBS-1`, `OBS-8` |
| module host | none local; all in KV | NATS only | consumer backlog (`aegis_consumer_pending` of `proc-*`, `stage-ingest`, `OBS-12`) | `HST-*`, `EFR-*`, `REG-14`, `OBS-*` |
| effector | none local; markers in KV | NATS + one external system | per-operation backlog, bounded by the shared limiter | `EFC-*`, `REG-3`…`REG-5`, `PRIM-*`, `YTE-*`, `RLM-*`, `OBS-*` |

Every kind exports OpenTelemetry traces (`OBS-1`…`OBS-3`) and Prometheus metrics on `admin.listen` (`OBS-8`). The
only effectors of this change are YouTrack and Grafana; Telegram is out of scope (TODO).

The three kinds are separate Deployments of one binary (`--roles`, D-1) and scale independently: ingress is fixed
at three replicas behind the Kubernetes Service (`ING-1`); hosts are ≥ 2, each enabling every type by default and
sharing the `proc-<type>` consumers (`HST-2`, `HST-7`); every effector target runs ≥ 1 instance up to its manifest
`replicas_max`, instances sharing `eff-<t>-<op>` (`EFC-5`), with the external rate bounded by the shared limiter
(`RLM-1`…`RLM-7`), not by instance count, and per-issue order by the `yt.`/`ytc.` locks (`YTE-12`). Correctness does
not depend on the number of instances of any kind (`EFR-24`). Definitions and settings change by rolling restart of
hosts; a new effector target is added at runtime by starting it, before the callers that use it roll out (`MIG-10`,
`HST-4`).

### 2.1 Domain modules (process types loaded by hosts)

| Module (type) | Root key | Record and lifetime | Starts on | Signals / timers | Calls (targets) | Emits |
|---|---|---|---|---|---|---|
| `link` (`LNM`) | identity hash `H` | data bucket `link.<H>` (record location), open, `idle_timeout: none`; `closed` non-terminal, reopens in place; membership side writes with 120 d TTL (`STR-8`) | `aegis.alert` (firing) | `aegis.alert`, `aegis.sig.link` (`attach`, `close`, `relink`, group `commit` / `undo`, `LNM-17`) | none | `aegis.link`, `aegis.ticket` (`TEV-1`), `aegis.ticket.closed` (`TEV-6`; held until `commit` for a group step, `LNM-17`), `aegis.sig.ticket`, `aegis.sig.closure`, `aegis.sig.command` (`relink_result`, `undo_result` to `command`, `LNM-14`, `LNM-17`) |
| `ticket` (`TKM`) | `<H>:<E>` | data bucket `tkr.<H>.<E>` (record location), open, `idle_timeout: none` | `aegis.link` (both `opened` values, `TKM-16`) | `aegis.link`, `aegis.sig.ticket`, `aegis.ticket.snooze`, `aegis.ticket.closed`, `aegis.wait.ticket`, `aegis.timer.ticket` (`create_retry`, `state_poll`) | `youtrack.create_issue`, `youtrack.get_issue`, `aggregate` (`yt_repeat`) | `aegis.sig.link` attach, `aegis.ticket.repeat` (`TEV-5`), synthetic resolution on `aegis.in.youtrack.state` (`RV-19`, `TKM-19`) |
| `closure` (`CLM`) | ticket `T` | `aegis_proc`, open, idle 6 d | `aegis.ticket`, `aegis.in.youtrack.state` (sources `workflow`, `poll`, `reconcile`, `command`, `CLM-6`) | `aegis.ticket.closed`, `aegis.sig.closure` (`close_result`, `undo_result`), `aegis.timer.closure` (`pending_expiry`; `close_wait` is the step wait of the group operation) | `store.get` | all-or-nothing group operation `close` run by the runtime (`CLM-3`, `EFR-28`): `aegis.sig.link` close / commit / undo (after relink answered `rejected stale`, `CLM-16`). This covers the sources `workflow`, `poll` and `reconcile`; the command verbs run their own group operations (CMD-16, CMD-17, Q-2955, Q-2956) and their resolution ends `rejected:<reason>` (CLM-15, CLM-16) |
| `command` (`CMD`) | `yt:<comment id>` | `aegis_proc`, closed lifetime, dedup horizon 7 d | `aegis.in.youtrack.comment` | `aegis.wait.command`, `aegis.sig.command` (`close_result`, `relink_result`, `undo_result` from `link`), deadline timers | `store.get`, `youtrack.comment`, `youtrack.set_state`, `youtrack.link_issues` | `aegis.ticket.snooze`, `aegis.enrich.refresh`, `aegis.sig.ticket` (`retry_create`), `aegis.sig.link` (`close` / `relink` / commit / undo as the all-or-nothing group operations of `close` and `relink`, whose final step is the YouTrack write, `CMD-16`, `CMD-17`, `EFR-28`, Q-2955, Q-2956), `aegis.reconcile.request`, closure trigger on `aegis.in.youtrack.state` (`CMD-18`) |
| `enrich` (`ENR`) | ticket `T` | `aegis_proc`, open | `aegis.ticket`, `aegis.ticket.repeat` | `aegis.ticket.closed` (signal, `ENR-12`), `aegis.enrich.refresh`, `aegis.wait.enrich`, `aegis.timer.enrich` | GRL high-level modules | — |
| GRL library modules (`GRL`) | child pid from `cmd_id` | `aegis_proc`, closed | `aegis.cmd.proc.<module>` | results, timers | Grafana targets, `aggregate` (`yt_slices`, `render_coalesce`) | results to caller |
| `reconcile_gate` (`RCN`) | `<scope>` | `aegis_proc`, open, idle 6 d | `aegis.timer.reconcile_gate` (cron), `aegis.host.started`, `aegis.reconcile.request` (`check` / `check --force`) | `aegis.sig.reconcile_gate` (`finished`), timer `run_watch` | `youtrack.comment` | `aegis.reconcile.run` |
| `reconcile` (`RCN`) | `<scope>:<trigger id>` | `aegis_proc`, closed (one run) | `aegis.reconcile.run` | `aegis.wait.reconcile`, deadline timers | `store.scan`, `store.get`, `objects.put`, `youtrack.search_issues`, `youtrack.get_issue`, `youtrack.comment`; in mode `force` also `youtrack.set_state`, `youtrack.link_issues` | `aegis.reconcile.report`; in mode `force`: repair resolutions on `aegis.in.youtrack.state`, `retry_create` on `aegis.sig.ticket`, `aegis.effect.recheck.<target>` (`RCN-9`, `RCN-14`…`RCN-17`); `finished` to the gate |
| `aggregate` (`AGG`) | `(aggregate, "<family>:<aggregation key>")` | `aegis_proc`, keyed module; idle end 1 h, none while it holds an append target (`AGG-11`) | `aegis.cmd.proc.aggregate` (first call) | later calls as `call` signals, `aegis.timer.aggregate` (`flush`, `idle`), `aegis.wait.aggregate`, `aegis.ticket.closed` | family sink (`youtrack.comment`, `grafana.render_panel`), and for `append` families `youtrack.count_comments`, `youtrack.delete_comments`, `youtrack.append_comment` (`AGG-11`, `AGG-12`) | one reply per caller |

## 3. Subject table (single list)

Checked against the merged specs. Signal message id `sig:<pid>:<event.id>:<n>` is the cross-process signal rule used by
`CLM-3` and `CMD-9`. Shadow mode prefixes every subject with `aegis.shadow.` and never rewrites message ids (`HST-9`).
Every message carries the W3C `traceparent` (and `tracestate` when present) in NATS headers, outside the message id
(`IF-25`, `OBS-4`, `ING-13`); outbox entries keep the context of the span that staged them (`OBX-9`, `OBS-5`). No
`aegis.in.telegram.*` subject exists in this change (`ING-2`).

| Subject | Publisher | Consumer (durable) | Message id | Spec |
|---|---|---|---|---|
| `aegis.in.alertmanager.notification` | ingress | `ingest` stage in hosts (`stage-ingest`) | `in:am:<sha40(canonical body)>` | `ING-2`, `ING-4`, `ING-9` |
| `aegis.in.youtrack.state` | ingress (YouTrack workflow hook); `ticket` state poll (synthetic, `RV-19`, `TKM-19`); `reconcile` in mode `force` (`RCN-9`); `command` after `close` / `relink` (closure trigger, `CMD-18`); migration replay tool | `closure` (`proc-closure`) | `in:yts:<sha40(issue\nresolved\nchanged_at)>`; legacy `in:yts-req:<ULID>`; `command` `cmdclose:<root key>`; replay tool `yts-req:v1seq:<v1 seq>` | `ING-2`, `ING-4`, `ING-10`, `CLM-1`, `CLM-6`, `CLM-12`, `CMD-18`, `MIG-6` |
| `aegis.in.youtrack.comment` | ingress | `command` | `in:ytc:<sha40(comment_id)>` | `ING-2`, `ING-4`, `CMD-1` |
| `aegis.alert` | `ingest` stage | `link` (`proc-link`); v1 `linking` procedure until `MIG-7` | `alertmanager:<record-id>:<alert-index>` (v1 rule, kept) | `MOD-*`, `LNK-1`, `LNM-1` |
| `aegis.link` | `link` | `ticket` (start and signal); v1 `ticket` procedure until `MIG-7` | `linking:<event.seq>` | `LNK-9`, `TKM-1`, `TKM-16` |
| `aegis.ticket` | `link` attach transition | `closure` (start), `enrich` (start) | `ticket-created:<T>` | `TEV-1`, `TEV-3`, `CLM-1`, `ENR-2` |
| `aegis.ticket.repeat` | `ticket` (per repeat item `ok`, or `snoozed: true`) | `enrich` | `ticket-repeat:<T>:<S>` | `TEV-5`, `ENR-2` |
| `aegis.ticket.closed` | `link` close transition | `ticket`, `closure`, `enrich` (signal, `ENR-12`) | `ticket-closed:<T>:<E>` | `TEV-6`, `TKM-10`, `CLM-4`, `ENR-2` |
| `aegis.ticket.snooze` | `command` (`snooze`, `unsnooze`) | `ticket` (key `<H>:<E>`) | `sig:<pid>:<event.id>:<n>` | `CMD-9`, `TKM-9`, `TKM-11` |
| `aegis.enrich.refresh` | `command` (`refresh`) | `enrich` (key `T`) | `sig:<pid>:<event.id>:<n>` | `CMD-9`, `ENR-2` |
| `aegis.sig.link` | `ticket` (`attach`), `closure` (`close`), `command` (`relink`, and `close` as steps of its group operation, Q-2956); the runtime for the group operation of `closure` / `command` (steps, write, `commit`, `undo`) | `link` (key `H`) | `sig:<pid>:<event.id>:<n>`; group steps `grp:<op>:<n>:do` / `:commit` / `:undo`; write commands `grp:<op>:w<n>` | `LNM-7`, `LNM-8`, `LNM-9`, `LNM-14`, `LNM-17`, `CLM-3`, `CLM-16`, `CMD-16`, `CMD-17`, `EFR-28` |
| `aegis.sig.command` (key `yt:<comment_id>`) | `link` (`close_result`, `relink_result`: `relinked` / `rejected` `stale`; `undo_result`) | `command` | `sig:<pid>:<event.id>:<n>` | `LNM-8`, `LNM-14`, `LNM-17`, `CMD-16`, `CMD-17` |
| `aegis.sig.ticket` | `link` (`attached` / `rejected`); `command` (`retry_create` from `recreate`); `reconcile` (`retry_create` from `check --force`) | `ticket` | `sig:<pid>:<event.id>:<n>` | `TKM-4`, `TKM-15`, `RCN-15` |
| `aegis.sig.closure` | `link` (`close_result`) | `closure` | `sig:<pid>:<event.id>:<n>` | `LNM-8`, `CLM-4` |
| `aegis.sig.reconcile_gate` | `reconcile` (`finished`) | `reconcile_gate` | `sig:<pid>:<event.id>:<n>` | `RCN-1`, `RCN-2` |
| `aegis.sig.<type>` (runtime) | runtime (child cancel, keyed `call_cancelled`) | `proc-<type>` | per `EFR-8`/`EFR-18` | `EFR-2`, `EFR-18`, `EFR-27` |
| `aegis.cmd.<target>.<op>` | hosts, from a slot's `pending`; advisory bridge republication of a sent write (`SCH-6`) | effector consumer `eff-<target>-<op>` | `cmd:<cmd_id>`; bridge `cmd:<cmd_id>:b<n>` (n 1…2) | `EFC-1`, `EFC-5`, `SCH-6` |
| `aegis.cmd.youtrack.{count_comments,delete_comments,append_comment}` (two-way comment operations, a subset of the row above) | `aggregate` (`append` families) | `eff-youtrack-<op>` | `cmd:<cmd_id>` | `YTE-16`…`YTE-18`, `AGG-11`, `AGG-12` |
| `aegis.cmd.youtrack.{set_state,link_issues}` for `close` / `relink` / repair (subset of the row above) | `command`, `reconcile` (mode `force`) | `eff-youtrack-<op>` | `cmd:<cmd_id>` | `YTE-10`, `YTE-11`, `YTE-20`, `CMD-16`, `CMD-17`, `RCN-16`, `RCN-17` |
| `aegis.effect.recheck.<target>` | `reconcile` (mode `force`, `sent_no_done`) | the effector owning `sent.<cmd_id>` (`eff-<target>-recheck`, `EFC-19`) | `recheck:<cmd_id>` | `RCN-14`, `EFC-19`, `IF-7`, `IF-8` |
| `aegis.cmd.proc.<module>` | hosts (module calls, keyed calls incl. `aggregate`) | `proc-<module>` | `cmd:<cmd_id>` | `EFC-1`, `EFR-2`, `EFR-27` |
| `aegis.cmd.store.get`, `aegis.cmd.store.scan`, `aegis.cmd.objects.put` | hosts | hosts (core targets) | `cmd:<cmd_id>` | `REG-14` |
| `aegis.res.<caller type>` | effectors (exactly one final result per accepted write, never class `uncertain`, `EFC-18`, `YTE-22`); modules through `replies`; hosts (core targets, synthetic results `REG-9`) | `proc-<caller type>` | `res:<cmd_id>` | `EFC-3`, `EFC-18`, `EFR-27`, `REG-9` |
| `aegis.wait.<caller type>` | effectors (`RLM-8`); a module forwarding a child's wait | `proc-<caller type>` (applied to the armed slot) | `wait:<cmd_id>:<seq>` | `EFC-17`, `RLM-9`, `EFR-25` |
| `aegis.timer.<type>` | scheduler leader (one host, lease) | `proc-<type>` | `timer:<timer_id>`; recurring `cron:<type>:<name>:<due ms>` | `SCH-1`, `SCH-3`, `SCH-5`, `SCH-9`, `TKM-19` |
| `aegis.host.started` | every host once per start, after ready | `reconcile_gate` | `host-started:<instance>` | `HST-6`, `RCN-1` |
| `aegis.reconcile.request` | `command` (`check` → mode `report`, `check --force` → repair mode, `CMD-19`); operator | `reconcile_gate` | `rcnreq:cmd:<root key>` from `command`; `rcnreq:op:<request_id>` from an operator (request carries `request_id`); without a message id a duplicate is declined `recent` by `min_interval` (`RCN-2`) | `CMD-9`, `CMD-19`, `RCN-1`, `RCN-8` |
| `aegis.reconcile.run` | `reconcile_gate` | `reconcile` | `rcn-run:<run>` | `RCN-1`, `RCN-2` |
| `aegis.reconcile.report` | `reconcile` | none in this change (audit event; report object in `aegis_blobs`) | `rcn:<run>` | `RCN-6`, `RCN-7` |
| `aegis.dlq.stage.ingest` | `ingest` stage | none (operator inspection) | `dlq:seq:<n>` (stream sequence of the hook message) | `MOD-4`, `MOD-11` |
| `aegis.dlq.proc.<type>` | hosts | none (operator) | `dlq:seq:<stream sequence>` | `EFR-19` |
| `aegis.dlq.<target>.<op>` | effectors; advisory bridge | none (operator) | `dlq:<cmd_id>`; undecodable `dlq:seq:<stream sequence>` | `EFC-4`, `EFC-9`, `SCH-6` |
| `aegis.shadow.>` | shadow ingress (`ingress.subject_prefix`), shadow hosts, dry-run effector | shadow consumers only | unchanged ids | `HST-9`, `MIG-4` |
| `aegis.youtrack` (v1) | v1 `ticket` procedure until `MIG-7` | v1 `closure` procedure until `MIG-7` | v1 rule | `MIG-6`, `MIG-7` |

No message is published for registry heartbeats, registrations or KV writes (`REG-5`, `REG-10`, `IF-8`).

## 4. Key table: IF-14 is the single key table

`IF-14` (storage spec) is the one inventory of every store, its TTL, history, `max_bytes` and allowed key prefixes; a
write outside a row's prefixes is rejected by the store layer. Overview (the requirement is authoritative):

| Store | TTL | `max_bytes` | Keys / subjects | Writers |
|---|---|---|---|---|
| stream `AEGIS` | 30 d | 6 GiB, discard **new**, aegis saturation alert at 70 % | `aegis.>` | ingress, hosts, effectors |
| data bucket (`nats.kv_bucket`) | none for the bucket; per-key TTL `nats.member_ttl` (120 d from write) on `member.*` and `memberc.*` only (`STR-8`) | 4 GiB | `link.<hash>`, `member.<hash>.<episode>.<record-key>.<alert-index>`, `memberc.<hash>.<episode>` (compaction summary after `MIG-7`, `STR-9`), `ticket.<issue>`, `tkr.<hash>.<episode>` | hosts (record locations, side writes, compaction); v1 until `MIG-7` |
| records bucket | 7 d | 1 GiB | v1 record keys | `ingest` stage |
| `aegis_proc` | 7 d | 2 GiB | `proc.<type>.<pid>` (closure, command, gate, run, enrich, GRL, aggregators) | hosts |
| `aegis_effects` | 7 d | 1 GiB | `done.`, `sent.` (with `send_seq`), `mark.`, `defer.`, `pre.`, `cancel.`, `bridge.` | effectors; hosts (`cancel.`, core-target `sent.`/`done.`, advisory bridge `bridge.<cmd_id>.<n>`) |
| `aegis_outbox` | 7 d | 256 MiB | `<kind>.<id>` | hosts |
| `aegis_timers` | none | 64 MiB | `t.<timer_id>`, `cron.<type>.<name>` | hosts |
| `aegis_locks` | 60 s | 16 MiB | `scheduler`, `outbox-sweep`, `yt.<issue>`, `ytc.<h>` | hosts; YouTrack effector |
| `aegis_rate` | 24 h | 16 MiB | `rl.<limiter key>` | effectors |
| `aegis_registry` | 120 s | 16 MiB | `eff.<target>.<instance>`, `mod.<type>.<instance>` | hosts, effectors |
| `aegis_catalog` | none | 16 MiB | `manifest.<target>`, `module.<type>`, `reg.<target>.<process type>`, `halt.<type>` (`EFR-29`) | hosts, effectors; `aegis module resume` |
| Object Store `aegis_blobs` | 7 d | 2 GiB | blobs, `<caller type>/<name>` incl. reconciliation reports | effectors; hosts via `objects.put` |
| `aegis_shadow_effects`, shadow buckets | as shadowed | 1 GiB / as shadowed | as shadowed | shadow roles; deleted at `MIG-7` |

Every store and all its settings are declared in the values of the NATS platform component (`sre/k8s platform/13.nats`,
instance `nats-aegis`, SRE-1258); aegis sets no setting of an existing store, and `nats.max_bytes.<store>` in aegis
equals the platform values and is used only to create an absent store (D-57). Every store is R3 on the platform's
3-node cluster in one zone (`nats.replicas` default 3; 1 is for development only, `STR-4`). Retention in
short: stream 30 d; service data (`aegis_proc`, `aegis_effects`, records bucket, `aegis_blobs`) 7 d; membership
120 d from write plus compaction of a closed episode after `MIG-7` (`STR-8`, `STR-9`, `LNM-16`); link and ticket records
without expiry (`STR-7`). The data bucket must allow per-key TTL; the startup check verifies it (`IF-14`). Backup and
restore belong to the NATS platform component (SRE-1258), not to aegis (`MIG-3`).

## 5. Trigger table: how processing is initiated

Answer to «как мы инициируем обработку … положили что-то в kv»: a KV write, a registry change or an Object Store write
starts, resumes or signals nothing (`HST-5`, `REG-10`). Every transition below is triggered by exactly one of:

- **message** — a stream message on a start, event, command or result subject delivered by a durable consumer;
- **signal** — a message addressed to an existing process: a declared signal subject, `aegis.sig.<type>`, a waiting
  signal `aegis.wait.<type>`, or a later keyed call (`call`);
- **timer** — `aegis.timer.<type>` published by the scheduler leader (slot deadlines, domain timers, recurring cron).

A slot result is a message on `aegis.res.<type>`; every armed slot also has a deadline **timer** on `aegis.timer.<type>`
(`EFR-10`), not repeated per row.

| Process / stage | Transition | Kind | Subject | Spec |
|---|---|---|---|---|
| ingress | hook accepted → hook message | HTTP request | publishes `aegis.in.<source>.<type>` | `ING-2`…`ING-5` |
| `ingest` stage | record + alert events | message | `aegis.in.alertmanager.notification` | `ING-9`, `MOD-*` |
| `link` | open (absent or `closed`, firing): episode, member put, `aegis.link {opened:true}` | message (start) | `aegis.alert` | `LNM-2`, `LNM-3`, `LNM-6` |
| `link` | add member to open link, `aegis.link {opened:false}` | signal | `aegis.alert` | `LNM-2`, `LNM-5` |
| `link` | non-firing without open link → declined, nothing written | message (start) | `aegis.alert` | `LNM-2` |
| `link` | attach ticket, add the link to `ticket.<T>` (`add_link`, `YT-5`), emit `aegis.ticket`, answer `attached` / `rejected` | signal | `aegis.sig.link` (`attach`) | `LNM-7`, `TEV-1` |
| `link` | close, emit `aegis.ticket.closed`, answer `close_result` | signal | `aegis.sig.link` (`close`) | `LNM-8`, `TEV-6` |
| `ticket` | start: arm `create_issue` with marker (or adopt link's ticket) | message (start) | `aegis.link` | `TKM-1`, `TKM-2`, `TKM-16` |
| `ticket` | create final `ok` (`reused` any) → `attaching`, send `attach` | message (result) | `aegis.res.ticket` | `TKM-2`, `TKM-3`, `TKM-4` |
| `ticket` | create definite rejection → `failed` `terminal` | message (result) | `aegis.res.ticket` | `YT-12` |
| `ticket` | create `expired` or slot timeout → stay `creating`, arm `create_retry` (after `create_retries` re-arms: `failed` `overdue`); timer → re-arm `create_issue` with the same marker (the effector answers an existing issue `reused`) | message (result) / timer | `aegis.res.ticket` / `aegis.timer.ticket` (`create_retry`) | `TKM-2`, `YT-12` |
| `ticket` | attach answered → `open` (or adopt) | signal | `aegis.sig.ticket` (`attached` / `rejected`) | `TKM-4` |
| `ticket` | repeat before attach counted; repeat in `open` → poll `get_issue` | signal | `aegis.link` | `TKM-5`, `TKM-6`, `RV-16` |
| `ticket` | poll result: unresolved → `aggregate` item (`yt_repeat`); resolved → synthetic resolution | message (result) | `aegis.res.ticket` | `RV-17`…`RV-19`, `TKM-7` |
| `ticket` | periodic state poll: evaluate CEL `ticket.poll.when`, arm `get_issue` when true, re-arm `state_poll` (default every 1 h, regardless of `snooze`); resolved → synthetic resolution, unresolved → nothing | timer | `aegis.timer.ticket` (`state_poll`) | `TKM-19`, `TKM-9`, `RV-19` |
| `ticket` | repeat carrying another ticket after `relink` → follow the new ticket | signal | `aegis.link` | `TKM-18`, `LNM-14` |
| `ticket` | comment item `ok` → `aegis.ticket.repeat` | message (result) | `aegis.res.ticket` | `TKM-7`, `TEV-5` |
| `ticket` | defer on waiting (create, poll, comment item) | signal | `aegis.wait.ticket` | `TKM-8` |
| `ticket` | snooze / unsnooze | signal | `aegis.ticket.snooze` | `TKM-9`, `TKM-11` |
| `ticket` | manual re-arm of the create with the same marker (`recreate`, `check --force` `link_no_ticket`, operator), only in `failed` or `creating` without an armed slot | signal | `aegis.sig.ticket` (`retry_create`) | `TKM-15`, `CMD-9`, `RCN-15` |
| `ticket` | close: cancel non-comment slots and the `state_poll` timer, end `closed` | signal | `aegis.ticket.closed` | `TKM-10` |
| `closure` | start `known` (link, episode) | message (start) | `aegis.ticket` | `CLM-1` |
| `closure` | resolution (source `workflow`, `poll`, `reconcile` or `command`): link known → `store.get ticket.<T>`, then one all-or-nothing group operation `close` over the known link and every other listed link (`EFR-28`); unknown → `pending`, `store.get ticket.<T>`, arm `pending_expiry` | message (start) / signal | `aegis.in.youtrack.state` | `CLM-2`, `CLM-3`, `CLM-6`, `CLM-12` |
| `closure` | closure trigger of `/aegis close` / `/aegis relink` (`source: command`; after relink the `close` for the old ticket is answered `rejected stale`); the later workflow hook for the same change is absorbed | message (start) | `aegis.in.youtrack.state` (`CMD-18`, `CLM-15`) | `CMD-18`, `CLM-15`, `CLM-16` |
| `closure` | `store.get` result → `known` / close | message (result) | `aegis.res.closure` | `CLM-2` |
| `closure` | `aegis.ticket` while `pending` → close | signal | `aegis.ticket` | `CLM-2` |
| `closure` | `pending_expiry` → terminal `skipped` | timer | `aegis.timer.closure` | `CLM-2` |
| `closure` | step answers (`close_result`, `undo_result`) are applied by the runtime to the group operation; its `group` event (`committed`, `skipped`, `compensated`, `compensation_failed`) → terminal `closed` with outcome `closed`, `rejected:<reason>` or `failed:<reason>` | signal | `aegis.sig.closure` | `CLM-4`, `EFR-28` |
| `closure` | step wait `close_wait` (run by the runtime): first → resend; second → step failed, compensation | timer | `aegis.timer.closure` | `CLM-11`, `EFR-28` |
| `closure` | defer on waiting for `store.get` | signal | `aegis.wait.closure` | `CLM-1`, `EFR-25` |
| `command` | parse, loop guard, rights; unknown verb, bad argument or denied author → end silently (log and metric only); edited comment → dropped; else dispatch | message (start) | `aegis.in.youtrack.comment` | `CMD-1`…`CMD-9`, `CMD-20` |
| `command` | `store.get` results (status, check chain `LNM-15`) → reply or dispatch | message (result) | `aegis.res.command` | `CMD-8`, `CMD-9` |
| `command` | `close` and `relink`: group operation over every current link (`EFR-28`), then the YouTrack write(s) as the operation's last step (Q-2955, Q-2956), then `commit`; outcome `committed` → closure trigger and reply; `compensated` / `compensation_failed` → reply `close failed` / `relink failed`, the link steps undone | signal / message (result) | `aegis.sig.command` (`close_result`, `relink_result`, `undo_result`) / `aegis.res.command` | `CMD-16`, `CMD-17`, `LNM-8`, `LNM-14`, `LNM-17`, `CMD-18` |
| `command` | `check` / `check --force` → `aegis.reconcile.request` mode `report` / repair | (same transition as parse) | — | `CMD-19` |
| `command` | reply sent → end | message (result) | `aegis.res.command` | `CMD-10` |
| `command` | defer on waiting reply | signal | `aegis.wait.command` | `CMD-11` |
| `enrich` | start enrichment | message (start) | `aegis.ticket`, `aegis.ticket.repeat` | `ENR-2`, `ENR-3` |
| `enrich` | repeat candidate | signal | `aegis.ticket.repeat` | `ENR-3` |
| `enrich` | refresh | signal | `aegis.enrich.refresh` | `ENR-2` |
| `enrich` | slice results | message (result) | `aegis.res.enrich` | `ENR-*` |
| `enrich` | render wait too long → skip, text item; else defer | signal | `aegis.wait.enrich` | `ENR-17` |
| `enrich` | link closed | signal | `aegis.ticket.closed` | `ENR-12` |
| GRL modules | module call | message (command) | `aegis.cmd.proc.<module>` | `GRL-*`, `EFR-2` |
| GRL modules | call results / waits | message / signal | `aegis.res.<module>` / `aegis.wait.<module>` | `GRL-*` |
| `reconcile_gate` | cron run, mode `report` | timer | `aegis.timer.reconcile_gate` (schedule `cron`) | `RCN-1`, `SCH-9` |
| `reconcile_gate` | host start (only with `reconcile.on_start`), mode `report` | message | `aegis.host.started` | `RCN-1`, `HST-6` |
| `reconcile_gate` | requested run: `/aegis check` (report) or `/aegis check --force` (repair all five categories), or operator | message | `aegis.reconcile.request` | `RCN-1`, `RCN-8`, `CMD-19` |
| `reconcile_gate` | accepted trigger → emit `aegis.reconcile.run`, arm `run_watch`; or decline and reply | (same as trigger) | — | `RCN-2` |
| `reconcile_gate` | run finished → clear `running` | signal | `aegis.sig.reconcile_gate` (`finished`) | `RCN-2` |
| `reconcile_gate` | run overdue → clear `running` | timer | `aegis.timer.reconcile_gate` (`run_watch`) | `RCN-2` |
| `reconcile` | start run, first read pages | message (start) | `aegis.reconcile.run` | `RCN-1`, `RCN-3` |
| `reconcile` | next page / report / sinks | message (result) | `aegis.res.reconcile` | `RCN-3`…`RCN-7` |
| `reconcile` | mode `force`: per-category repairs (synthetic resolution or `set_state`; `aegis.effect.recheck.<target>`; `retry_create`; attach via reused create or close as `Duplicate` / `Done`) | message (result) | `aegis.res.reconcile` | `RCN-9`, `RCN-14`…`RCN-17` |
| `reconcile` | defer, or change on `expired` | signal | `aegis.wait.reconcile` | `RCN-11` |
| `aggregate` | first item starts the instance | message (keyed call) | `aegis.cmd.proc.aggregate` | `EFR-27`, `AGG-2` |
| `aggregate` | `append` family: count own comments → trim by `delete_comments` → store `append_to` → send by `append_comment`; target lost → new comment, same marker | message (result) | `aegis.res.aggregate` | `AGG-11`, `AGG-12` |
| `aggregate` | ticket closed → end (aggregator holding `append_to`) | signal | `aegis.ticket.closed` | `AGG-9`, `AGG-11` |
| `aggregate` | later items; leading flush or size flush | signal (`call`) | `aegis.cmd.proc.aggregate` | `EFR-27`, `AGG-3` |
| `aggregate` | window / gap flush, drop overdue items | timer | `aegis.timer.aggregate` (`flush`) | `AGG-3`, `AGG-4` |
| `aggregate` | in-flight flush result → replies, next batch | message (result) | `aegis.res.aggregate` | `AGG-3`, `AGG-7` |
| `aggregate` | sink waiting | signal | `aegis.wait.aggregate` | `AGG-4` |
| `aggregate` | caller cancelled | signal (`call_cancelled`) | `aegis.sig.aggregate` | `EFR-27` |
| `aggregate` | idle end (not while holding `append_to`) | timer | `aegis.timer.aggregate` (`idle`) | `AGG-9` |
| effectors | handle a command | message | `aegis.cmd.<t>.<op>` | `EFC-*` |
| effectors | deferred command; reconcile after the verified lag; repeat with the same marker on a reliable miss; one final result | message (JetStream redelivery after `NakWithDelay`) | same | `RLM-6`, `EFC-5`, `EFC-18`, `PRIM-17`, `YTE-8`, `YTE-22` |
| effectors | exhausted write with `sent.<cmd_id>` → handed back for reconciliation (at most 2) | message (bridge republication) | `aegis.cmd.<t>.<op>` (`cmd:<cmd_id>:b<n>`) | `SCH-6` |
| effectors | recheck of a `sent_no_done` write from `check --force` | message | `aegis.effect.recheck.<target>` | `RCN-14`, `EFC-19` |
| effectors | other instances observe a pause | next own delivery reads the limiter record | — | `RLM-7` |
| core targets | `store.get`, `store.scan`, `objects.put` | message | `aegis.cmd.store.*`, `aegis.cmd.objects.put` | `REG-14` |
| scheduler | publish due timers | lease-held local loop | publishes `aegis.timer.<type>` | `SCH-2`, `SCH-3` |
| outbox sweep | republish stale entries | lease-held local loop | publishes outbox subjects | `OBX-5` |
| registry | heartbeat, manifest | none — KV write only | — | `REG-5`, `REG-10` |

## 6. Decisions

### D-1. Three roles, one binary, separate Deployments
Chosen: one Go binary with `--roles`; production runs `ingress`, `host`, `effector:<target>` as separate Deployments,
the three independently scalable process kinds of §2; dev runs combined (`HST-8`). Effectors may also be foreign
binaries following `EFC-*`/`REG-*`.
Alternatives: separate binaries per role (more build and release surface, no gain); modules as separate processes per
module (owner allowed goroutines; per-module pods multiply consumers and memory; still possible via `host.enable`,
`HST-3`).

### D-2. Ingress publishes the raw hook; records are written by a host stage
Chosen: ingress only publishes an envelope (`ING-3`); the `ingest` stage in hosts writes `record.<id>` and `aegis.alert`
(`ING-9`, `MOD-*`).
Alternatives: ingress writes records and events as v1 (needs KV, makes ingress stateful, random v1 ids would create two
records on retries across replicas); ingress publishes per-alert events directly (no record; breaks `MOD-15` and
linking inputs).

### D-3. Hook deduplication by message id within a 10 min window
Chosen: JetStream duplicate window `nats.duplicate_window` 10 min, read by every role (`IF-7`); `ingress.dedup_window`
≤ that window; keys per source (`ING-4`). Persistent dedup beyond the window (comment ids) is the command module's job
(D-33). Alertmanager key: canonical body hash; identical bodies inside the window are one notification (`MOD-2`), the
window is fixed only after the gating Alertmanager-interval probe (`ING-12`): if a receiver interval is below 10 min the
window goes below the smallest interval, never under 2 min.
Alternatives: KV create-only marker in ingress (ingress would need KV; two writes per hook); dedup in consumers only
(every consumer repeats it; duplicate records); longer window (dedup index memory grows with rate).

### D-4. Deterministic record id
Chosen: ULID time = `received_at`, randomness = SHA-256(`dedup_key\nseq`)[:80 bits] (`MOD-3`); redelivery rewrites the
same key, `ErrExists` with equal content means done (`MOD-4`).
Alternatives: random ULID plus a `hookseq.<seq>` mapping (extra write); key = stream sequence (not a ULID; breaks the
v1 id format).

### D-5. HTTP answer after publish acknowledgement; a full stream rejects
Chosen: `200 {"accepted","duplicate"}` after JetStream ack, `503` otherwise (`ING-5`, `MOD-21`). The stream has MaxAge
30 d, `max_bytes` 6 GiB and discard policy **new**: a full stream rejects the publish, ingress answers `503` and the
sender retries, so nothing is lost silently; an alert fires at 70 % (`IF-14`). The startup compatibility check expects
these limits instead of MaxAge 0.
Alternatives: answer v1's `{record, events}` (couples ingress latency to hosts); discard old (silently drops
unacknowledged messages, including hooks not yet ingested); unlimited stream (unbounded disk).

### D-6. Registry as two buckets: liveness and catalog
Chosen: `aegis_registry` (`max_age` 120 s, heartbeat 10 s, TTL 30 s judged by server timestamps, `REG-5`, `STR-5`);
`aegis_catalog` keeps the last manifest per target forever, so «unavailable» is distinguishable from «unknown»
(`REG-6`).
Alternatives: one bucket with per-key TTL (needs NATS ≥ 2.11 per-message TTL; KV `max_age` expiry emits no delete
event); NATS service discovery (no durable catalog, no schema transport); static config list (contradicts «на лету»).

### D-7. Unknown target at load blocks one type, not the host
Chosen: `REG-8`: blocked type, other types run, automatic unblock when the target registers.
Alternatives: fail startup as enrichment `EFR-15` did (forces start order across Deployments); ignore at load (typos
found late).

### D-8. Run-time check produces a synthetic result
Chosen: `REG-9`: no command; the slot is armed and receives a normal `failed` result (`precondition`
`target_unknown` / `target_unavailable`, `invalid` `args_schema`) through `pending`, so CEL handles it like any
failure. This is how calls are caught «при выполнении cel»: every call produced by a CEL evaluation, static or dynamic
(`EFR-26`), is checked before anything is published.
Alternatives: transition error (terminal for the whole process, `EFR-14`); silent drop; publish anyway (command sits
on a subject without consumer); a CEL function `target_state(name)` (breaks transition purity, `EFR-3`).

### D-9. Unavailable target: queue by default, fail opt-in
Chosen: `on_unavailable: queue` default; the command waits on the durable consumer created by the effector before it
writes its catalog entry (`EFC-16`, `EFC-5`); the slot deadline bounds the wait. A target becomes `unavailable` only
after `manifest.<target>` exists, so every queued command lands on an existing consumer.
Alternatives: fail by default (an effector rolling restart would fail every call in the window); unbounded queue.

### D-10. Effector-owned consumers and manifests
Chosen: each effector creates its consumers from its manifest (`EFC-5`); the newest catalog version owns consumer
settings (`REG-4`).
Alternatives: hosts create effector consumers from config (couples hosts to every effector's limits).

### D-11. Mixed-version schemas: accept only args valid under every live schema
Chosen: `REG-6` strict intersection; an instance consumes only the operations it lists (`EFC-13`).
Alternatives: newest schema wins (old instances reject args); per-version subjects (subject explosion).

### D-12. Shared consumers and CAS instead of partitioning
Chosen: all hosts share `proc-<type>`; per-pid concurrency is resolved by revision CAS (`EFR-7`, `HST-2`). The link
changes only by CAS on `link.<H>` — the owner's «состояние линка меняется только через compare-and-set».
Alternatives: partition by pid hash (rebalancing on scale; no consumer groups in NATS); per-pid locks (extra round
trips). Cost: CAS retries on hot pids.

### D-13. Definition skew tolerated, recorded
Chosen: `HST-4`: hosts log skew, records store `def_rev`; definitions accept records of the previous revision. Settings
change by rolling restart of hosts (`EFR-22`, `IF-18`, `PRC-1`); the owner confirmed the rolling restart and that
effectors are added at runtime by starting them (`MIG-10`). There is no hot reload.
Alternatives: pin a record to its `def_rev` and nak on mismatch (consumes `MaxDeliver`, deadlocks); stop-the-world
rollout.

### D-14. Scheduler, sweep and bridge live in hosts
Chosen: scheduler lease fenced by its revision (`SCH-2`, `SCH-3`), sweep lease (`OBX-5`), advisory bridge on every
host (`SCH-6`), recurring timers (`SCH-9`) for cron-started modules.
Alternatives: a separate scheduler Deployment (one more role); Kubernetes CronJob for reconciliation (outside the bus,
no dedup, a second trigger path).

### D-15. «мы ждём» reaches the slot as a non-result; the caller decides
Chosen: effectors publish on `aegis.wait.<caller type>` (message id `wait:<cmd_id>:<seq>`, in the process consumer
filter, `EFR-2`) with exactly the frame of `EFC-17` (`v`, `kind:"waiting"`, `cmd_id`, `corr`, `target`, `op`,
`caller`, `seq`, `at`) and the content of `RLM-9` (`reason`, `limiter_keys`, `expected_start`, `wait_ms`,
`deferrals`, `queued_ahead`, `rate`, `not_after`, `effect_key`); no content member repeats a frame member. When it is
sent is `RLM-8`: before the upstream call, when the expected start is more than the threshold ahead — the call's
`opts.wait_signal_after_ms` (`EFC-2`, 0…60000 ms, 0 disables) or else the operation's configured value (default 2 s);
at most 4 per command; never once `sent.<cmd_id>` or `done.<cmd_id>` exists. The runtime applies it only to the armed
slot with matching gen/corr/cmd_id and higher `seq`, never changing status, deadline, `not_after` or the idle timer
(`EFR-25`); `expected_start` beyond the deadline is flagged `beyond_deadline` and such a wait ends `expired` through
`not_after ≤ deadline` (`RLM-5`) or by the slot timer. The caller's optional `on_waiting` transition defers (keeps the
slot), skips (cancels) or changes (cancels and makes a new call) — the goal's «Вызывающий модуль может отложить,
пропустить или изменить свой запрос». Reactions per module: `TKM-8`, `CLM-1`, `CMD-11`, `RCN-11`, `ENR-17`, `AGG-4`
(table in `flows.md`).
Alternatives: result with `status: waiting` (closes the slot under `EFR-12`, needs re-arm); automatic deadline
extension (the effector's `not_after` is fixed in the published command; extension desynchronises them); KV status
record polled by callers (a KV write triggers nothing); the effector decides alone (only the caller knows whether a
request is still worth sending).

### D-16. Closure: one path, one module, keyed by ticket
Chosen: `closure` is a root per ticket `T`, consuming only `aegis.ticket` and `aegis.in.youtrack.state`; the hook,
the ticket poll's synthetic resolution (`RV-19`) and a reconciliation repair (`RCN-9`) all use that subject with the
same envelope and key rule (`ING-10`). Without a known link it keeps `pending`, reads `ticket.<T>` once by `store.get`
and waits for `aegis.ticket` until `pending_expiry`; then it closes every link bound to `T` (the known link and
every link listed in `ticket.<T>`, which may hold several after `relink`, `YT-5`, `LNM-14`) as one all-or-nothing group
operation of the runtime with `close_wait` as step wait (D-56). State
messages are ordered by `changed_at` (`CLM-12`); a synthetic resolution takes `changed_at` from YouTrack's own
resolution time, never the poll or run time, so it dedups against the real hook. Edition 2 adds `command` as a fourth
source (`CLM-6`): `/aegis close` and `/aegis relink` are closure conditions (D-51), and their trigger enters the same
module. `closure` stays the one path to a closed link for the resolution sources (`RV-15`); the command verbs close or
move the links as steps of their own runtime group operations, whose last step is the YouTrack write (Q-2955, Q-2956,
D-51). This realises «закрытие - через хук YouTrack на
входе → модуль закрытия».
Alternatives: keep `aegis.youtrack` for synthetic resolutions plus a hook subject (two inputs to one writer); key
closure by link (needs a KV lookup in routing, loses the early-hook case); the ticket poll writes closed directly
(violates the exclusive writer `RV-15`); closure in ingress (ingress is stateless, D-2).

### D-17. Migration with data in place, shadow and replay check
Chosen: `MIG-1` no copy (exact v1 keys `link.<hash>`, `member.<hash>.<episode>.<record-key>.<alert-index>`,
`ticket.<issue>`); `MIG-4` shadow hosts on copies with a dry-run effector, subjects rewritten by the host (`HST-9`);
`MIG-5` replay equivalence on test NATS / test YouTrack with three ingress replicas, resends and kills, judged against
an expected-differences table (merged repeat comments bounded by `TKM-7`/`AGG-2`; identical Alertmanager bodies inside
the dedup window, `ING-4`; episode values under concurrent delivery, `LNM-3`) — every other difference fails; `MIG-6`
cutover at the v1 ack floor; `MIG-9` controlled production run «как в фазе 7, на трёх репликах входа», checking the
marker in the `Aegis ID` field. The ordered rollout is `MIG-3` (platform readiness recorded from SRE-1258 without an
aegis backup step, the platform NATS instance `nats-aegis` of SRE-1258, the data move from `aegis-nats` by backup and
restore, store settings and R3 through the platform values, provision without store settings, effectors before the
hosts that call them, shadow, replay, cutover, controlled run and observation, cleanup with the one-off membership
compaction). Rollback is possible for 7 days after the controlled run; cleanup (`MIG-7`) must not start earlier, and
no rollback is offered after it has begun (`MIG-8`).
Alternatives: copy data to new keys (double-write window, harder rollback); big bang without shadow; production
dual-run with real effects (duplicate tickets).

### D-18. Record location for long-lived domain records
Chosen: a root type MAY declare `record: {bucket: data, key: "<prefix>{key}"}` (`EFR-5`, `STR-7`) with
`idle_timeout: none` (`EFR-21`); writes are revision CAS, the prefix must be allowed in `IF-14`, two types cannot
share a prefix, `record.mirror` keeps the value a superset of v1. An open ticketed link therefore never expires (owner:
«почему мы не можем хранить в нем список привязанных тикетов/алертов?») and rollback finds v1 keys in place. Per type:

| Type | Where | Expiry | Why |
|---|---|---|---|
| `link` | data `link.<H>` | none | v1 key; open ticketed link must not expire (`LNM-1`) |
| `ticket` | data `tkr.<H>.<E>` | none | a 7 d snooze, the pending `state_poll` timer and `fail_reason` cannot be rebuilt from `aegis.link` (`TKM-1`) |
| `closure` | `aegis_proc` | idle 6 d | transient state; rebuilt from the links listed in `ticket.<T>` (`CLM-1`, `CLM-2`) |
| `command` | `aegis_proc` | bucket TTL 7 d | the record is the dedup; `commands.max_age` declines older starts (`CMD-2`) |
| gate, run, `enrich`, aggregators | `aegis_proc` | as `EFR-21` | short-lived or rebuildable |

Closed `link.<H>` and `tkr.*` records have no expiry. Membership keys carry a 120-day TTL from write, and after `MIG-7`
a closed episode's membership is compacted into one record (D-53).
Alternatives: link in `aegis_proc` with a 7 d TTL (an open ticketed link expires; v1 keys gone); a copy in both places
(double write); a plain key written through a store effector (two records without a common transaction); one record per
episode `<H>:<E>` (needs an index for «open link for H»); terminal `closed` plus a restart option (a non-terminal state
gives it).

### D-19. Keyed module calls; the aggregator is not a depth level
Chosen: `keyed: true` modules (`EFR-27`): pid from `(module, key)`; first call `Create`, the loser and later callers
arrive as `call` signals with their slot identity; one reply per caller `cmd_id` through `replies`; unanswered callers
at close get `keyed_closed`. `depth: transparent` keeps the caller's depth; the sink call counts at caller depth + 1
(`EFR-16`), so enrich → `ticket_note` → `ticket_comment_once` → `aggregate` → `youtrack.comment` keeps a spare level
(`GRL-23`).
Alternatives: aggregation inside the effector (couples merging to one target, loses per-caller results); per-caller
child processes plus a KV merge list (a KV write triggers nothing).

### D-20. Core targets served by hosts
Chosen: `store.get`, `store.scan` (limit ≤ 500, opaque cursor), `objects.put` (`REG-14`), registered in `aegis_catalog`
and resolved by `REG-6` like any effector; `bucket_alias` is the closed list `data`, `proc`, `effects`. Closure,
reconciliation and command modules read through them, so a typo is caught by `REG-8`/`REG-9`. `objects.put` `ttl` is
optional and defaults to the bucket TTL (7 d).
Alternatives: a CEL KV-read function (breaks transition purity, `EFR-3`); a separate `store` effector Deployment.

### D-21. Time base
Chosen: every cross-instance duration or liveness decision uses server time (`STR-5`, `REG-13`): registry liveness,
leases, lock takeover (`YTE-12`), timers, outbox orphan age. The one exception is the limiter (`RLM-4`): writers'
wall clocks, monotonised by `max(now, ts_ms)` and corrected by the skew measured on the instance's own writes against
`entry.Created`. Self-fencing may use the holder's monotonic clock.
Alternatives (limiter): server time only (no read API for «now» without a write); a time leader.

### D-22. Body limit and NATS `max_payload`
Chosen: `ING-7` effective limit = min(`max_body`, `max_payload` − 16 KiB), logged at startup. At the NATS default
1 MB the limit falls from v1's 4 MiB to ≈ 1 MB and 1–4 MiB bodies get `413`, unless the rollout raises
`max_payload` (`MIG-3`, `max_payload` probe).
Alternatives: large bodies in Object Store from ingress (ingress would need a store; contradicts D-2).

### D-23. Shadow subjects rewritten by the host
Chosen: `HST-9`: a shadow host rewrites every declared or used subject (`aegis.` → `aegis.shadow.`) once at load;
definitions never carry the prefix; shadow ingress uses `ingress.subject_prefix` (`IF-18`); message ids are not
rewritten.
Alternatives: a prefix variable in every module (easy to miss one subject).

### D-24. Replicas and per-issue serialisation
Chosen: three ingress replicas, at least two hosts enabling every type, at least one instance per effector target
(`ING-1`, `HST-7`, `EFR-24`); per-issue serialisation across effector instances by KV locks `yt.<issue>` /
`ytc.<sha256(marker)[0:40]>` in `aegis_locks` (`YTE-12`); `delete_comments`, `append_comment` and every repeat after
a reliable miss take the lock and the tokens again. Effector consumers use `MaxDeliver = max_attempts + 3×(1 +
repeat_max) + defer_max + lock_max`; deferrals, lock waits and reconcile deliveries are not attempts (`EFC-5`,
`RLM-6`).
Alternatives: consumer partitioned by issue (a subject per issue changes `EFC-1`); accept races (cap check and
list-before-write break).

### D-25. Heartbeats are KV only
Chosen: `REG-5` heartbeats are KV puts; nothing is published on `aegis.>` for registration or liveness; readers use a
KV watch (`IF-8`, `REG-10`).

### D-26. Manifest classes
Chosen: `class` ∈ {`read`, `write_idempotent`, `write_nonidempotent`} (`REG-3`); both write classes follow `EFC-6` and
the effector-owned outcome of `EFC-18` (D-49); top-level `replicas_max`, `identity` (own YouTrack login for the loop
guards, `YTE-13`, `YTE-21`, `CMD-3`), `gates` as an object map `{name: state}` (`PRIM-20`; YouTrack
`gates.aegis_id_field`, `YTE-19`); `limits.rate = {policies:[{key_template, rate, burst, reserve_max}], pause_group}`
plus `hold_max`, `rate_keys` (`RLM-1`, `RLM-7`); limits include `repeat_max` (0…10, `REG-3`). The live instance count
is derived from `REG-5`, never written. On class skew the most careful class wins (`REG-6`). YouTrack verbs (`YTE-1`):
`read` (`get_issue`, `search_issues`, `list_comments`, `list_attachments`, `count_comments`), `write_idempotent`
(`update_fields`, `set_state`, `link_issues`: pre-read in `pre.<cmd_id>`, write only while the field still holds the
pre-read value, else `concurrent_change`; `delete_comments`: an absent comment counts as deleted; `append_comment`: part
marker and read-compare), `write_nonidempotent` (`attach`, `comment`, `create_issue`: `sent.<cmd_id>` before the write,
reconcile by list or by the `Aegis ID` field, and repeat with the same marker only after a reliable miss, `PRIM-17`).

### D-27. Reconciliation triggers
Chosen: cron as the `SCH-9` timer `aegis.timer.reconcile_gate` to the long-lived gate; `aegis.host.started`
`{v, instance, at}` with message id `host-started:<instance>` published by each host after ready (`HST-6`), honoured
when `reconcile.on_start` is true; requested runs on `aegis.reconcile.request` from `/aegis check` (report) and
`/aegis check --force` (repair, D-32) or an operator. Cron and host-start runs are report-only. The gate rate-limits by
`min_interval` (`RCN-1`, `RCN-2`, `CMD-19`). This covers «при старте опционально/ принудительно … по крону».
Alternatives: operator-only start events (no reconciliation after a crash restart unless someone remembers).

### D-28. Linking keeps v1's decision table; non-opening starts are declined
Chosen: `aegis.alert` is both start and signal of `link`; a resolved alert with no open link leaves no record (v1
`LNK-11` wrote nothing): the start transition declines (`LNM-2`). Episode = `event.seq` of the committing event
(`LNM-3`); under out-of-order delivery this may differ from v1 — an expected difference of `MIG-5`.
Alternatives: create the record in a terminal `none` state (garbage records per resolved alert name).

### D-29. Membership and ticket index are idempotent side writes
Chosen: `member.<H>.<E>.<record-key>.<alert-index>` and `ticket.<T>` keep their v1 names; they are side writes of the
committing transition, applied idempotently after the CAS commit and before the outbox flush, never read by a
transition (`LNM-5`, `LNM-7`): membership create-or-keep, the ticket index by `add_link` (create, or add the link to
`links` by revision CAS unless listed; `link` stays the first bound link for v1), because several links may point to
one ticket after `relink` (owner Q-2935, `YT-5`, `EFR-4`). `member.*` keys carry a per-key TTL of 120 days from write,
applied by the runtime; a replay does not extend it (`STR-8`, `LNM-5`, D-53).
Alternatives: members inside `data` (unbounded, `EFR-23` record cap); no membership (stream retention would have to
cover the longest episode; v1 tooling and rollback read `member.*`).

### D-30. Ticket creation is its own module; the link stays the only writer of `ticket`
Chosen: `ticket` (key `<H>:<E>`) calls `youtrack.create_issue`; on `ok` it sends `attach` to `link`, which
CAS-attaches only when open, same episode, no ticket (`YT-4`), adds itself to `ticket.<T>`, emits `TEV-1` and answers
`attached` / `rejected` (`TKM-4`). A YouTrack outage does not hold link transitions.
Alternatives: `ticket` writes the link by CAS itself (two writers of one record); merge `ticket` into `link` (owner
wants modules separable; an outage would hold link transitions).

### D-31. Duplicate protection of `create_issue`: one marker, effector-owned reconciliation
Chosen: four layers, all in the YouTrack effector: `sent.<cmd_id>` (same command redelivered), the intent record
`mark.<sha256(marker)[0:40]>` (different `cmd_id`s for one ticket, e.g. a re-armed slot), the `Aegis ID` field set at
create (D-50), and two exact `Aegis ID: <token>` searches after the verified index lag (`YTE-7`, `YTE-8`). Only when
both searches miss is the miss reliable; then the effector repeats the create with the same marker (`send_seq` bumped
in `sent.<cmd_id>`, lock and tokens taken again), at most `youtrack.repeat_max` times (default 3), and the final result
is `ok` (`reused` when found), a definite rejection, or `failed` `permanent` `write_not_confirmed` — never `uncertain`
(`YTE-22`, `EFC-18`). `ticket` publishes the create and forgets it: no `confirming` state, no `find_retry`, no search
of its own (`TKM-3`, `YT-11`); an `expired` result or slot timeout re-arms the same marker (`TKM-2`), which is safe
because the effector answers an existing issue with `reused: true`. There is no release of an unconfirmed create; the
only manual levers are `retry_create` (same marker, `TKM-15`) and `/aegis recreate` (`CMD-5`). Goal: «поиск по маркеру
вместо второго создания»; v1 accepted duplicates (`YT-13`), v2 does not.
Alternatives: `sent` only (a re-armed slot has a new `cmd_id`, `EFR-11`); a caller-side confirm loop with a final
`uncertain` (edition 1; the owner rejected it: «кинули в очередь и на этом забыли о действии»); repeat without the
two-search rule (a lagging index would create duplicates); an unbounded repeat (breaks a bounded `MaxDeliver`).

### D-32. Reconciliation is `check`: report by default, `check --force` repairs all five categories
Chosen: `reconcile` collects facts through read targets (`store.scan`, `store.get`, `youtrack.search_issues`,
`youtrack.get_issue`), computes five finding categories in pure CEL in every run (`RCN-4`: a check covers all
categories, not only lost items), writes one report object by `objects.put` (kept 7 d in `aegis_blobs`, `RCN-7`) and
publishes `aegis.reconcile.report`. `/aegis check`, cron and host-start runs are report-only. `/aegis check --force`
(or an operator request) repairs every finding of all five categories (`RCN-8`), each by an idempotent, bounded action
through the existing single writers (`RCN-9`):

| Category | Repair in a `force` run | Spec |
|---|---|---|
| `sent_no_done` | `aegis.effect.recheck.<target>` to the owning effector, which reconciles and publishes its single final event; the run never repeats the write | `RCN-14` |
| `link_no_ticket` | `retry_create {from: reconcile}` to `ticket` (same marker, existing issue reused); no `ticket` record → unrepaired `no_ticket_process` | `RCN-15` |
| `marked_no_link` | link open without ticket → `retry_create`, attach by the reused create; link carries another ticket → `link_issues` `duplicates` + `set_state` `Duplicate`; else `set_state` `Done` | `RCN-16` |
| `state_mismatch` | synthetic resolution on `aegis.in.youtrack.state` (open link, resolved ticket; also a link left with an unfinished group step whose ticket is resolved, D-56) or `set_state` `Done` (closed link, unresolved ticket) | `RCN-9` |
| `ticket_unbound` | listed links bound to another ticket → close as `Duplicate` of the ticket of the first of them in index order (owner Q-2946); every listed link absent → `set_state` `Done`; the index is not changed | `RCN-17` |

There is no global repair switch and no category allowlist (`RCN-13` fails load on `repair_enabled`); who may repair is
the `check` allowlist (`CMD-6`) or bus access. Runs are keyed `<scope>:<trigger id>` because a start on a terminal
closed-lifetime record is dropped (`EFR-6`); one run per scope and `min_interval` are enforced by the open-lifetime gate.
Alternatives: a global `repair_enabled` (edition 1; replaced by the explicit `--force`, owner Q-2901); repair only
`state_mismatch` (owner Q-2902: all five); repair by direct CAS (bypasses single writers and their events); the run
repeating effector writes (contradicts D-49).

### D-33. Commands: identity = source id, so dedup is the runtime's start rule
Chosen: a `command` root key is `yt:<comment id>`; a repeated hook is a start for an existing or terminal record and
is dropped (`CMD-2`, `EFR-6`); beyond the 7 d horizon `commands.max_age` (default 1 h) declines `stale`. An edited
comment never runs its command again: the edit is dropped as `already_started`, or as `stale` once the record is gone;
a corrected command needs a new comment (`CMD-20`, owner Q-2899).
Alternatives: a separate dedup KV (duplicates `EFR-5`/`EFR-6`); dedup at ingress (only the duplicate window).

### D-34. Strict grammar, closed verb set, rights per verb, silence on refusal
Chosen: only a first line matching `CMD-4` is a command. Verbs (`CMD-5`): `help`, `status`, `refresh`,
`snooze <dur>`, `unsnooze`, `check [<scope>] [--force]`, `recreate`, `close`, `relink <ticket>`. `close` and `relink`
are closure conditions (owner Q-2896: «это все условия закрытия»): `close` sets the state from `close.state` (`Done`)
(`CMD-16`); `relink` first moves the link to the target ticket by the `relink` signal (`LNM-14`), then writes the
`duplicates` link and the `Duplicate` state (`CMD-17`); both then emit the closure trigger (`CMD-18`, D-51). Rights:
an allowlist of YouTrack logins per verb (`CMD-6`): `help`, `status` `*`; `refresh`, `snooze`, `unsnooze`, `check`
(also `--force`), `close`, `relink` an explicit list; `recreate` empty. Rights are checked before any read. An unknown
verb, a bad argument or a denied author gets **no YouTrack comment**, only a log record and
`aegis_operator_commands_total` (`CMD-14`, `OBS-10`, owner Q-2898 «везде молчать для youtrack»); `reply_unknown` and
`reply_denied` fail the settings load (`CMD-15`). There is no `rate_reset` verb: a limiter pause is effector-specific
and is cleared by the operator runbook (§7). Dispatch is by signal, `aegis.reconcile.request`, the YouTrack writes of
`close` / `relink` and the closure trigger; the only by-name read is `store.get` (`CMD-8`, `CMD-9`). `status` reports
exactly the chain alert → link by `alertname` → open episode → ticket, with no relations between links (`LNM-15`,
`CMD-8`). Telegram commands are out of this change (`CMD-13`, TODO).
Alternatives: natural-language parsing (rejected: «выполняет только то, что разрешено»); a usage reply or a denial
comment (owner: silence); right = YouTrack issue write permission for every verb (extra read per command; kept only as
the meaning of `*`).

### D-35. Loop guard: two independent checks
Chosen: a comment is ignored when its author is the own YouTrack identity (manifest `identity`, `YTE-13`) **or** its
last non-empty line is a comment marker line (`Aegis-Enrichment-ID`, `Aegis-Comment-ID`, `YTE-2`); a marker line
elsewhere does not make it own output (`CMD-3`). The issue marker is the `Aegis ID` field, not a line, so it plays no
part. The effector recognises its own comment only when both hold — own author **and** a final marker line (`YTE-21`) —
for reuse, count, delete and append.

### D-36. Aggregation is configurable module logic; «append, do not write new» is module state
Chosen: requests are merged only through a call to `aggregate` with `AGG-2` args `{family, key, item_key, payload,
sink_args}`; families are configured in `settings/aggregate.yaml` (`AGG-1`): `yt_repeat` (window 30 s,
`youtrack.comment`, repeat comments `TKM-7`, `append {max_own_comments: 3, keep: 1}`), `yt_slices` (window 2 min,
enrichment slices `GRL-14`), `render_coalesce` (coalesce 10 s, identical renders `GRL-9`). A family with `append`
counts the issue's own comments of its marker through the effector's two-way read, trims the surplus by
`youtrack.delete_comments` and keeps appending batches to one comment by `youtrack.append_comment` (`AGG-12`,
`YTE-16`…`YTE-18`); the target `append_to {comment_id}` is stored durably in the aggregator's own CAS record and survives
restarts, so such an aggregator has no idle end and ends on `aegis.ticket.closed` (`AGG-11`, `AGG-9`). The effector
keeps no aggregation state; it only offers the two-way operations (owner Q-2905: «это тоже безусловно логика внутри
модулей, не yt»). One flush in flight per key; while the sink waits (limiter, «мы ждём»), arrivals pile into the next
batch. No request whose result drives a state transition (create, get, set_state, link_issues) is aggregated; command
replies and the reconciliation report comment are not merged. A Telegram family fails the load (`AGG-1`).
Alternatives: merging in the effector (owner: no; N `cmd_id`s → one write makes `done` ambiguous); a fixed family set
(owner: «безусловно это должно настраиваться»); keep the append target in the effector (state outside the module that
decides); always a new comment (comment flood on long incidents).

### D-37. Aggregator pid is the runtime's keyed pid, with the family in the key
Chosen: callers pass `key = "<family>:<aggregation key>"`; the pid is the `EFR-5` pid derived from (`aggregate`,
`key`); the aggregation-key limit is 128 − len(family) − 1 and `args.family` must equal the key prefix (`AGG-2`). So
`yt_repeat` and `yt_slices` for one issue reach different aggregator instances.
Alternatives: a custom pid `agg:<family>:<sha256(key)[0:32]>` (a second pid rule next to `EFR-27`); key without family
(two families for one issue share one aggregator).

### D-38. Merged send identity
Chosen: each batch has its own `cmd_id` (`EFR-11` over the aggregator's pid, slot `flush`, generation) and an external
identity derived only from `(family, key, inc, b)` (comment marker `v2:agg:<family>.<hash16>.<inc>.<b>`, `AGG-5`;
an appended part ends with the same marker as its last line, `YTE-18`), where `inc` is the KV revision of the
create-only write of the aggregator record — revisions never repeat, so two incarnations of a key never share an
identity. A re-armed flush of the same batch is recognised by the effector (`PRIM-16` list, `YTE-21`), which owns its
outcome (D-49).
Alternatives: reuse the first item's `cmd_id` (collides with that item's own call); marker from the item-list hash
(changes if a batch is recomposed); `inc` = Unix seconds (can repeat within a second); stream sequence of the start
message (not visible in the record).

### D-39. Enrichment stays a separate process; its triggers change emitter only
Chosen: `TEV-1`/`TEV-5`/`TEV-6` keep subject, payload and message id; emitters become `link` (`TEV-1` at attach,
`TEV-6` at close) and `ticket` (`TEV-5` per repeat item, or `snoozed: true`). `enrich` adds the refresh signal, snooze
handling and waiting reactions (`ENR-2`, `ENR-17`), and does not affect link, ticket or closure (`ENR-1`). «при
закрытии - возможно тоже проверить и приложить картинок» is `enrich`'s reaction to `aegis.ticket.closed`.

### D-40. v1 ordered procedures run unchanged until cleanup
Chosen: v1 `linking`, `ticket`, `closure`, their durable consumers, the in-core YouTrack client and the route
`/v1/youtrack` run until `MIG-7`, then are removed (`LNK-1`, `YT-1`, `CLM-14`); their lifecycle requirements are
REMOVED with reason and migration. Cutover and rollback: `MIG-6`, `MIG-8`.

### D-41. Shared rate limiter: CAS token bucket in NATS KV
Chosen: one record per limiter key `rl.<key>` in `aegis_rate` (file, R3, history 1, TTL 24 h), updated by revision CAS
(`RLM-1`, `RLM-2`, `RLM-12`); an absent key is a full bucket; reservations down to `−reserve_max` give older deferred
commands priority. The 24 h TTL is longer than any pause (at most 1 h) so a TTL never ends a pause at its edge.
Default keys: Grafana `grafana.read` 10/s b20, `grafana.render_panel` 0.5/s b2, `metrics.query` 10/s b20,
`logs.query_range` 5/s b10; YouTrack `youtrack.read` 5/s b10, `youtrack.write` 2/s b4 (≈ 48× the measured average of
~150 writes/h). Telegram keys are out of this change.
Alternatives: a lease-held single limiter per effector (avoids a CAS per acquire, but stalls every acquire while the
lease moves and needs its own queueing for fairness; remains the fallback if CAS conflict rates exceed ~10 % at 6
instances); Redis GCRA (one more system, see storage evaluation); a JetStream stream as tickets (no refill
semantics); leader-assigned per-instance quotas; sliding log (unbounded record). GCRA is equivalent to the token form,
which is easier to read in KV.

### D-42. Long waits are deferrals, not attempts
Chosen: a wait ≤ `hold_max` (2 s) holds the delivery (`InProgress`); a longer wait is a `NakWithDelay` counted in
`defer.<cmd_id>` and not as an attempt (`RLM-5`, `RLM-6`), up to `defer_max`; beyond it, or past `not_after`, the
`EFC-8`/`EFC-10` path applies. Tokens and locks are taken before `sent.<cmd_id>`.
Alternatives: hold for the whole wait (blocks slots for up to an hour); count as attempt (exhausts `max_attempts`
under flood control); republish to a delay stream (new message ids, breaks `EFC-1`).

### D-43. Upstream 429 is a shared pause that ends only by time
Chosen: the first instance that sees 429 (or 503 with `Retry-After`) raises `block_until_ms` of the request's keys
and their `pause_group` by CAS (`RLM-7`); a 429 is handled inside the effector and is never returned to the caller while
it can still wait; the caller gets the «мы ждём» signal instead. Effector writes only lengthen a pause; this change
defines no operator verb to clear one — the operator runbook (§7) deletes the key.
Alternatives: per-instance backoff only (others keep hitting 429); a `rate_reset` command verb (owner: «это скорее
эфектор специфично, не тикет - так что точно нет»).

### D-44. Limiter store unavailable: degraded local share
Chosen (owner Q-2914): local bucket with `rate/N`, `burst/N`, N = live instances from registry heartbeats (`REG-5`) at most 60 s old,
else `replicas_max`; starts from the last shared record, never full; returns after 3 good reads (`RLM-10`).
Alternatives: fail closed (couples upstream availability to bus health); ignore the limit.

### D-45. One marker family; the issue marker is the `Aegis ID` field
Chosen: comment markers are `Aegis-<Kind>-ID: <value>` as the last line, verified against the own author (`YTE-2`,
`YTE-21`; `PRC-24` helpers implement it for CEL): kinds `Enrichment` (unchanged) and `Comment` (`v2:<module>:<key>`).
The issue token `aegis2i<64 hex link hash>e<episode>` (`YTE-3`) is no longer a description line: it is the value of
the custom field `Aegis ID` (D-50). The token stays one alphanumeric word and embeds link hash and episode, so
reconciliation maps an issue to its link without an index (`RCN-5`).
Alternatives: a description marker line found by full-text search (edition 1; the owner chose the field, Q-2911); a
random UUID stored in the link (not recomputable); only `Aegis-Enrichment-ID` for everything (misleading kind).

### D-46. `create_issue` is gated on the `Aegis ID` field; the index lag is a value
Chosen: manifest gate `gates.aegis_id_field`, closed by default (`YTE-19`, `PRIM-20`). Preflight checks that the field
is attached in every configured project; the gate opens exactly when it is. The index lag
does not gate: `youtrack.create_grace` (default 60 s, conservative) is tuned by the rollout probe P-2, which measures
the lag of the exact query `Aegis ID: <token>`. While the field is missing every call fails `precondition`
`create_gate_closed` and the v1 path stays in use. Only `create_issue` may set the field (`update_fields` rejects it).
Alternatives: open by default (the reliable-miss rule rests on an unverified lag); gate on a full-text probe of the
description (edition 1; the field replaced it).

### D-47. Telegram is out of this change
Chosen: no Telegram effector, route, subject, aggregation family, rate key, rights or command path in `add-aegis-v2`
(`ING-2`, `CMD-13`, `AGG-1`, `IF-18`, `PRIM-1`); the edition-1 `telegram-effector` capability is deleted. TODO for a
later change: fine-grained Telegram rights and their configuration, ticket binding of commands, exposure and delivery,
and reading the chat as an application (user client) after a crash so that the effector-owned outcome (D-49) can apply
to Telegram as well.
Alternatives: keep the edition-1 Telegram effector with at-most-once sends (owner moved Telegram to TODO); a bot-only
reader (the Bot API cannot read chat history).

### D-48. Store inventory and limits
Chosen: `IF-14` lists every store with `max_bytes` from the capacity model (records 1 GiB, `aegis_proc` 2 GiB,
`aegis_effects` 1 GiB, `aegis_timers` 64 MiB, `aegis_blobs` 2 GiB, data 4 GiB, small buckets 16 MiB, stream 6 GiB),
declared in the values of the NATS platform component (`sre/k8s platform/13.nats`, instance `nats-aegis`, SRE-1258),
which own every store setting; `nats.max_bytes.<store>` in aegis equals them and is used only to create an absent
store; the sum (≈ 17.5 GiB) sizes `max_file_store` 20 GiB and PVC 30 GiB of the platform's 3-node cluster in one zone
with R3 for every asset, `nats.replicas` default 3 (`STR-4`, `MIG-3`, owner Q-2919, D-57).
The data bucket gains `tkr.` (`TKM-1`) and `memberc.` (`STR-9`); no module adds a bucket. Everything stays on NATS
(owner Q-2917); PostgreSQL is a TODO as a read layer beside KV for reports and history, not a replacement.
Alternatives: other backends (Kafka, Redis, PostgreSQL, MinIO) — evaluated in `storage-evaluation.md`; a replacement
must keep the trigger rule (`HST-5`), message-id dedup ≥ 10 min (`IF-7`), revision-conditioned writes (`STR-1`,
`STR-6`) and server timestamps (`STR-5`, `REG-13`).

### D-49. The effector owns the eventual outcome of every write
Chosen: for every accepted write (`write_idempotent` or `write_nonidempotent`: create, comment, attach, update_fields,
set_state, link_issues, delete_comments, append_comment) the caller publishes the command and forgets it; it does not
list, search or repeat (`EFC-18`, `YTE-22`). The effector checks the external system after the operation's verified
lag; a "not found" is reliable only from a direct read after the grace, or for `create_issue` from two exact field
searches (`YTE-8`); a truncated or failed read is never a miss (`PRIM-17`). On a reliable miss it repeats with the
same marker or identity, up to `repeat_max` (default 3; repeats are not attempts and are allowed after `not_after`),
and publishes exactly one final result: `ok`, a definite rejection, `expired` for a command never sent, or `failed`
`permanent` `write_not_confirmed`. Class `uncertain` is not used (`PRIM-3`). For an exhausted delivery with
`sent.<cmd_id>`, the advisory bridge hands the command back to the effector up to two times before it finishes it
`exhausted` (`SCH-6`), which is reached only after repeated effector crashes. `check --force` can request a recheck
(`RCN-14`).
Alternatives: caller-side reconciliation with an `uncertain` end (edition 1; owner: «кинули в очередь и на этом забыли
о действии»); unbounded repeats (unbounded `MaxDeliver`); a caller "fire and forget" slot without a result (would
change slot semantics in `EFR-*`; callers still receive the one final result).

### D-50. YouTrack issue marker in the custom field `Aegis ID`
Chosen: `create_issue` sets the field `Aegis ID` to the issue token in `customFields` and posts the description
unchanged (`YTE-6`); `get_issue` reads the marker from the field of an own issue (`YTE-4`); `search_issues` uses the
exact query `Aegis ID: <token>` (`YTE-5`). The field must be attached in every project aegis writes to; this is a
deployment precondition checked by preflight (`YTE-19`). Writable data is only what settings list: states `Done`,
`Duplicate`, link types `Relates`, `duplicates` (the directed name fixes direction); fields and tags empty by default
(`YTE-20`, `CMD-15`). Reconciliation joins by the field (`RCN-5`); a field cleared by a human leaves the issue
unmarked.
Alternatives: description marker line with full-text search (tokenisation and index lag; owner chose the field);
both (two sources of truth).

### D-51. `close` and `relink` are closure conditions entering the closure module
Chosen: each verb runs one all-or-nothing group operation of the runtime over every current link of the ticket
(`EFR-28`, owner Q-2942, Q-2945, D-56), and the YouTrack writes (`set_state` `Done` for `close`; `link_issues`
`duplicates` and `set_state` `Duplicate` for `relink`) are the last step of that operation, performed by the runtime
after every link step and before `commit` (owner Q-2955, Q-2956): their final failure undoes the link steps (moves the
relinked links back, reopens the closed links) and counts on the per-type failure counter (`EFR-29`, Q-2952). On the
operation's `commit`, `command` publishes a synthetic resolution with `source: command` and message id
`cmdclose:<root key>` (`CMD-18`); `closure` treats it like the workflow hook (`CLM-6`, `CLM-15`), and the later real
hook for the same change is absorbed by closure dedup. `relink` moves the link to the target ticket *before* any
YouTrack write (`LNM-14`), so the resolution of the old ticket finds a link that no longer carries it and does not
close it (`LNM-8`); a target already bound to other links is accepted: the index `ticket.<T2>` then lists every bound
link and the resolution of `T2` closes all of them (`LNM-14`, `CLM-3`; owner Q-2935, replacing the edition-2 refusal
`target_bound`); links are not merged. `ticket`
follows the relinked link (`TKM-18`). The command resolution's own close steps find the links already closed or moved
and end `rejected:<reason>` (`CLM-15`, `CLM-16`). `command` never signals `closure`, and it reaches `link` only
through the steps of its group operations (`CMD-9`, `LNM-9`).
Alternatives: wait only for the YouTrack workflow hook (a lost hook would leave the link open until the hourly poll);
`command` closes the link directly outside a group operation (second writer, violates `RV-15`); the YouTrack write
outside the group, after the `commit` (the round-9 shape: a final write failure left the links moved or closed with
YouTrack unwritten — overridden by Q-2955/Q-2956); the write inside a closure-owned group (the reply of `command`
would need a new closure→command signal, and `closure` would lose its no-calls design, `CLM-7`).

### D-52. Periodic ticket state poll is CEL logic of the ticket module
Chosen: while `open`, `ticket` keeps one domain timer `state_poll`, due `ticket.poll.every` (default 1 h); the timer
evaluates the CEL expression `ticket.poll.when` and, when true, arms one `get_issue`; a resolved ticket produces the
synthetic resolution of `RV-19`. It is the fallback closure path for a lost hook and runs regardless of `snooze`
(`TKM-19`, `TKM-9`, `TKM-12`, owner Q-2916).
Alternatives: poll only on repeats (a quiet alert never notices a lost hook); stop under snooze (owner: no).

### D-53. Membership retention: 120-day TTL and compaction
Chosen: every `member.*` and `memberc.*` key gets a per-key TTL `nats.member_ttl` (default 120 d from write; a replay
does not extend it; Q-2937 for `memberc.`), the only TTLs in the data bucket, applied by the runtime and never named by a
transition (`STR-8`, `LNM-5`, `EFR-4`); per-message TTL is allowed on the v1 data bucket's stream by the NATS platform values
in `MIG-3` step 4 after probe P-30, before the first v2 membership write; an episode open longer may lose its earliest membership keys,
which reconciliation does not report. After `MIG-7` and outside the 7-day rollback window, closing an episode compacts
its membership into one summary record `{link, episode, members, first_seq, last_seq}` and deletes the per-alert keys
through one `compact` pending item of the close commit (`EFR-4`), create-first so a crash is repaired by re-running
(`STR-9`, `LNM-16` gated by `linking.compact_membership`, default false); a one-off compaction runs at `MIG-7`. Owner
Q-2906…Q-2908: both mechanisms, 120 days.
Alternatives: TTL only (v1-era keys without TTL never go); compaction only (an episode that never closes grows without
bound); compaction before cutover (v1 still reads `member.*`).

### D-54. Trace context in NATS headers; one trace per hook path
Chosen: ingress, hosts and effectors export OpenTelemetry traces over OTLP (`OBS-1`); a disabled or failing exporter
drops spans and never blocks work (`OBS-2`). Ingress starts or continues a W3C trace per hook (`ING-13`), and every
message on `aegis.>` carries `traceparent` / `tracestate` NATS headers set from the span that caused it — commands,
results, waiting signals, signals, timers, outbox entries, synthetic resolutions, dead letters (`IF-25`, `OBS-4`). The
context is stored with outbox entries, timer records and the effector's reconcile work, so deferred publications stay in
the trace (`OBX-9`, `OBS-5`); the ingest stage is a child of the hook trace (`MOD-23`). Cron, host start, polls and
cron-started checks start new roots (`OBS-3`). Headers are never part of a message id, dedup key or CAS decision, so
`IF-7` dedup is unchanged; a missing or malformed header starts a new root and the message is processed normally. Span
names and attributes follow `OBS-6`; logs carry `trace_id` / `span_id` (`OBS-7`); the redaction rule of `PRIM-18`
applies to spans.
Alternatives: context in the payload (changes envelopes and message ids); per-process traces without propagation
(owner: one trace «от входа через модули до эффекторов и обратно»).

### D-55. Aegis metrics by the four golden signals
Chosen: every process serves Prometheus `/metrics` on `admin.listen`, ingress not on `http.listen` (`OBS-8`). Latency:
ingress request, hook age (header `Aegis-Hook-At`), hook to final event, queue wait, transition, effector operation,
upstream call (`OBS-9`). Traffic: requests, published / consumed messages, transitions, commands, results, waiting
signals, operator verbs including the silently denied and unknown ones (`OBS-10`). Errors by class: ingress rejections,
transition errors, effector class / code, dead letters, target-check rejections, dropped spans (`OBS-11`). Saturation:
consumer pending / ack pending (the `HST-7` scaling signal), in-flight vs limit, waiting slots, limiter wait and bucket
fill, outbox pending (`OBS-12`). Label values come from closed or configured sets, overflow maps to `other`, ids and
free text are forbidden, and each process keeps at most 5000 series (`OBS-13`). The storm objective of 5 minutes is
visible: buckets include 300 s and shipped rules alert when p99 queue wait or hook-to-final exceeds 300 s (`OBS-14`).
NATS server metrics are not ours (`OBS-15`, SRE-1258).
Alternatives: per-entity labels (unbounded cardinality); push gateway (no per-process liveness).

### D-56. All-or-nothing multi-link operations live in the runtime, with compensation, halt and resume
Chosen: closing a ticket with several links (`CLM-3`, `CLM-4`, and the `close` verb through the command's own
operation, `CMD-16`) and relinking a ticket with several links (`CMD-17`) are
one all-or-nothing group operation («либо все, либо никто», owner Q-2943, Q-2945) provided by the effect runtime
(`EFR-28`), the primitives level a couple of levels below the `closure` and `command` domain modules (owner Q-2944
revised: «скорее модуль примитивов (те на пару уровней глубже)»; the owner was not sure: «не уверен, что модуль»;
placement confirmed for the runtime, not an effector, Q-2948).
The module only names the ordered link list and, for the command verbs, the final YouTrack write; the runtime sends one
step at a time, treats `stale` / `closed` answers
as skipped (Q-2949), and on the first failed step compensates in reverse order by `undo` (the link reopens or moves back,
`LNM-17`); compensation is automatic, not a NATS transaction and not an operator (owner Q-2944). The YouTrack write of
the command verbs is the last step of the operation, performed by the runtime after every link step and before
`commit` (Q-2955, Q-2956); its final failure compensates like a failed step. A closed link holds
`aegis.ticket.closed` until `commit`, so a compensated close leaves no event behind (Q-2950). Consecutive failures are
counted per type in `aegis_catalog` `halt.<type>` — one counter per process type for every kind of group operation the
type owns: the `close` and `relink` operations of `command` both count in `halt.command`, the resolution-driven close
operations of `closure` in `halt.closure` (owner Q-2952: «и счетики - тоже на тип процесса»); at
`runtime.group.halt_after` (default 3) the type is halted: hosts stop
fetching its consumers, the alert path keeps running (owner Q-2943: «не смертельно»), and `aegis_module_halted`
shows it (`EFR-29`, `OBS-12`). `aegis module resume <type>` clears the halt and requests a `force` reconciliation of
scope `all`; resolved tickets with reopened links and links with an unfinished step are repaired as `state_mismatch`
(`RCN-4`, `RCN-9`). The owner asked for this reconciliation to be designed («надо придумать как потом
реконсилировать»); this is the minimal design and may be refined.
Alternatives: compensation in the `closure` module (the owner's first reading, revised in Q-2944); in the YouTrack or
Grafana effector (rejected by the owner: «сильно больше логики и мне это не нравится»); in `effector-primitives`
(`PRIM-*`, effector-side, same objection); a NATS multi-key transaction (not offered by KV); success when at least one
link closed (the edition-2 rule, rejected by Q-2943); halting the whole host (fatal, rejected: «не смертельно»);
per-kind failure counters instead of per-type (rejected by Q-2952: the counters are per process type too); the
YouTrack write outside the group (round 9, overridden by Q-2955/Q-2956); counters or steps held anywhere but the
owning type's record (rejected: the operation lives in the owner's record).

### D-57. NATS is a platform component; aegis moves to it and owns no store settings
Chosen (owner decisions in SRE-1258, recorded in `questions.md` B-16): NATS leaves the aegis Helm release. The cluster
is the instance `nats-aegis` of the platform component `sre/k8s platform/13.nats` (upstream chart `nats` 2.15.3,
release `nats`, `nats://nats.nats-aegis.svc:4222`): 3 nodes, R3, PVC 30 GiB on `dell-sre-ld5`, `max_file_store` 20 GiB.
The values of that component own the configuration of every aegis stream and bucket (replicas, age, `max_bytes`,
discard, duplicate window, history, TTL, per-message TTL); `aegis provision` sets none of it, and aegis may only create
an absent store and check the hard requirements at startup (`IF-14`). The v1 data moves by stopping the core,
`nats stream backup --consumers` from `aegis-nats`, restore into the account `AEGIS` (before the platform values declare
those streams), count check, R3 and settings through the values, `nats.url` switch, start, and removal of `aegis-nats`
and its PVC (`MIG-3` steps 2–4). Backup and restore are the platform's (daily CronJob, 30 days in S3, KB article).
`max_payload` starts at 1 MiB; raising it is a change of the platform values (`ING-7`).
Alternatives: scale the `aegis-nats` StatefulSet in place and let `aegis provision` set the stream limits (the
edition-2 plan; replaced, because two owners of one stream configuration would overwrite each other); a NATS operator
(not chosen in SRE-1258).

## 7. Runbook

### 7.1 Clear a rate pause

A pause raised by an upstream 429 ends only by time (`RLM-7`); no command verb clears it (there is no `rate_reset`,
D-34). When the operator is sure the upstream has recovered (e.g. a YouTrack maintenance answered 429 with a long
`Retry-After`), delete the limiter key with the NATS CLI:

```sh
nats kv get aegis_rate rl.youtrack.write          # inspect block_until_ms / block_reason
nats kv del aegis_rate rl.youtrack.write -f        # absent key = full bucket, pause gone
# a pause_group (e.g. youtrack) blocks every key of the group: delete each of them
nats kv del aegis_rate rl.youtrack.read -f
```

The next delivery on any effector instance reads the absent key as a full bucket (`RLM-2`); the deletion itself
triggers nothing (`HST-5`). If the upstream still answers 429, the first instance raises the pause again.

### 7.2 Other operator actions

- Check: `/aegis check [<scope>]` (report of all five categories) or publish `aegis.reconcile.request {scope,
  mode:"report", by, request_id}` (`RCN-1`). Repair: `/aegis check --force` (needs the `check` allowlist, `CMD-6`) or an
  operator request in repair mode (`RCN-8`); every repair goes through the single writers (D-32).
- A create ended `failed` (`terminal` or `overdue`): `/aegis recreate` (allowlisted, empty by default) or the
  `retry_create` signal on `aegis.sig.ticket` (`TKM-15`); the same marker is used, so an issue that exists is reused.
- A write finished `failed` `write_not_confirmed`: the effector found no trace of it after `repeat_max` repeats
  (`YTE-22`); issue a new command (for a create: `recreate`, which re-arms the same marker and so searches by it
  first, `TKM-15`, owner Q-2941). A `sent_no_done` finding: `check --force` sends
  `aegis.effect.recheck.<target>` (`RCN-14`).
- A process type halted after repeated group failures (`aegis_module_halted{type}` 1, ERROR `module halted`, D-56,
  `EFR-29`): find the cause in the `group compensated` / `group compensation failed` logs, then run
  `aegis module resume <type>`; it clears `halt.<type>` and requests a `force` reconciliation of scope `all`.
- Close or mark a duplicate from YouTrack: `/aegis close`, `/aegis relink <ticket>` (D-51). A silent command means it
  was unknown, malformed or denied: look at the `command` log and `aegis_operator_commands_total` (`CMD-14`, `OBS-10`).
- `create_issue` refused `create_gate_closed`: attach the `Aegis ID` field in the reported project (D-46, `YTE-19`).
- Storm backlog: watch `aegis_queue_wait_seconds` / `aegis_hook_final_seconds` p99 against 300 s and
  `aegis_consumer_pending` (`OBS-14`); up to 5 minutes is accepted.
- Stream above 70 % of `max_bytes`: investigate consumer backlog first (`stage-ingest`, `proc-*`); raise the
  stream's `max_bytes` in the NATS platform values (SRE-1258) only within `max_file_store`, and set
  `nats.max_bytes.stream` to the same value (`IF-14`).
- Dead letters: inspect `aegis.dlq.>` (no consumer in this change); counted by `aegis_dead_letters_total` (`OBS-11`).
- Definitions or settings change: rolling restart of hosts; a new effector target: start it first (`MIG-10`).
- NATS backup, restore and server metrics: the platform component (SRE-1258), not aegis.

## 8. Risks

- Alertmanager identical-body collapse inside the dedup window — gated by the Alertmanager-interval probe (`ING-12`).
- Body limit drop to ≈ 1 MB if `max_payload` stays at the NATS default (D-22).
- `Aegis ID` field missing in a project, or an index lag longer than measured: creates stay gated or, after a lag
  spike, a reliable miss could be wrong and repeat a create (bounded by two searches and `create_grace` ≥ measured lag,
  D-46, D-49); a field cleared by a human makes an issue unmarked for reconciliation (`RCN-5`).
- An effector crash loop can still end a sent write `exhausted` `write_sent` after two bridge hand-backs (`SCH-6`):
  the only path where the outcome stays unknown.
- `write_not_confirmed` after `repeat_max` repeats is a final failure that needs a human or `recreate`.
- Repeated failures of multi-link closure or relink halt the `closure` or `command` type until an operator resumes it;
  meanwhile tickets are not closed or relinked by aegis (D-56). A link whose undo was not answered keeps an unfinished
  step until reconciliation; when its ticket is not resolved it is reported for an operator (`group_op_pending`).
- `check --force` writes to YouTrack (states `Duplicate` / `Done`) for every finding of all five categories; rights rest
  on the `check` allowlist (`CMD-6`).
- Silent refusals hide typos from users; visible only in logs and metrics (D-34).
- Merged repeat comments, appended comments, hourly-poll resolutions and episode values under concurrency differ from
  v1 by design (`MIG-5`, `TKM-17`).
- CAS contention for hot pids or limiter keys — bounded retries, then nak or `contention` refusal.
- Registry view divergence between hosts for up to one heartbeat: both outcomes are explicit results.
- Episodes open longer than 120 days lose their earliest membership keys (`STR-8`); compaction waits for `MIG-7`.
- Metric cardinality: bounded by `OBS-13`; trace export failures only drop spans (`OBS-2`).
- Command spoofing: rights depend on ingress authenticating each hook source (`ING-6`).

## 9. Resolved during integration and open cross-spec items

Resolved (edition 1):

- `AGG` Purpose and the `AGG` waiting-signal requirement name `aegis.res.aggregate` / `aegis.wait.aggregate` (`EFC-3`, `EFC-17`, `EFR-2`).
- `EFR-4` is MODIFIED with `decline`, `puts`, `publish`, `outcome`, `wait`, `replies` and per-call `opts`; `puts` and `publish` are restricted to the side-write keys and non-reserved subjects.
- `RCN-6` states that `aegis.reconcile.report` is an audit event.
- `MOD-4` and `MOD-11` give `aegis.dlq.stage.ingest` the message id `dlq:seq:<n>`.
- The `TKM-1` scenario «Load with an unregistered effector» follows `REG-8`; `ENR-1` cites `HST-1`.
- Operator `aegis.reconcile.request` carries `request_id` with message id `rcnreq:op:<request_id>`; `command` uses `rcnreq:cmd:<root key>` (`RCN-1`, `CMD-9`).
- The `EFR-27` key set (`[A-Za-z0-9._:=-]`) is a strict superset of the `AGG-2` aggregation key; consistent.

## 10. Origin of decisions

| D-n | Origin (package decision) |
|---|---|
| D-1 … D-14 | process-roles D1 … D14 |
| D-15 | process-roles D15; domain-modules D11; effectors «мы ждём» transport; review R6, R9 |
| D-16 | process-roles D16; domain-modules D6 |
| D-17 | process-roles D17; review §5 item 10 |
| D-18 | process-roles D18; domain-modules D1 (per-type table); review R1, R14 |
| D-19 … D-27 | process-roles D19 … D27 (D-20 with review R13; D-21 with effectors time-base row; D-24 with effectors per-issue lock row) |
| D-28 … D-30 | domain-modules D2 … D4 |
| D-31 | domain-modules D5; effectors create-dedup row; edition 2: owner Q-2903, Q-2904, Q-2911 |
| D-32 | domain-modules D7; review R12, R13; edition 2: owner Q-2901, Q-2902 |
| D-33 … D-35 | domain-modules D8 … D10 (D-34 with review R8); edition 2: owner Q-2896…Q-2899, Q-2912, Q-2915 |
| D-36 | domain-modules D12; effectors «where merging lives», §6.1; edition 2: owner Q-2905 |
| D-37 | review R5 |
| D-38 | effectors merged-send identity and `inc` rows |
| D-39, D-40 | domain-modules D13, D14 |
| D-41 | effectors shared-limiter, bucket-algorithm rows, lease alternative; review R2 |
| D-42 … D-44 | effectors long-waits, upstream-429 (with review R8), KV-down rows |
| D-45 | effectors marker-token and marker-family rows; review R7 |
| D-46 | effectors create gate; edition 2: owner Q-2911 |
| D-47 | edition 2: Telegram moved to TODO (owner Q-2898 and the Telegram replies) |
| D-48 | process-roles store inventory; review R1–R4; storage evaluation; edition 2: owner Q-2917, Q-2918, Q-2919 |
| D-49 | edition 2: owner Q-2903, Q-2904 (effector-owned outcome) |
| D-50 | edition 2: owner Q-2911, Q-2913 |
| D-51 | edition 2: owner Q-2896 (close / relink as closure conditions) |
| D-52 | edition 2: owner Q-2916 |
| D-53 | edition 2: owner Q-2906, Q-2907, Q-2908, Q-2910 |
| D-54, D-55 | edition 2: owner request for spans and four-golden-signal metrics after Q-2925 |
| D-56 | edition 2: owner Q-2942, Q-2943, Q-2944 (revised), Q-2945; round-9 choices confirmed in Q-2948…Q-2953, Q-2957, extended by Q-2955, Q-2956 and the Q-2952 addition |

Edition 2 also changed D-13 (rolling restart confirmed, Q-2909), D-16 (command as a closure source), D-17 (platform
readiness, 7-day rollback, Q-2910), D-18, D-24, D-26, D-29, D-35, D-38, D-41, D-43 (Telegram removed, Q-2914) and
D-45 (field marker). D-57 comes from the owner's NATS decisions in SRE-1258 (`questions.md` B-16); it also changed
D-48 and the rollout summary.
