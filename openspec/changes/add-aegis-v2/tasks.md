# Tasks — add-aegis-v2

One ordered checklist. The sections run in order, and a later section starts only when the earlier one is done.
Rollout sections 10–18 follow `MIG-3` steps 1–11. The gating probes (`probes.md` P-1, P-2, P-3) are read before the
steps they gate. Telegram is not part of this change (`questions.md`, Out of scope), so no task builds Telegram.

Archive `add-alert-enrichment` first. `openspec archive add-aegis-v2` refuses its MODIFIED and REMOVED capabilities
until `add-alert-enrichment` is applied.

## 0. Archive order
- [ ] 0.1 Archive `add-alert-enrichment` first (hard prerequisite, proposal «Archive-order dependency»), then re-run `openspec validate add-aegis-v2 --strict` and confirm that the MODIFIED deltas (`PRC-24`, `TEV-1`, `effect-runtime`, `effect-scheduler`, `effector-contract`, `effector-primitives`, `enrichment`, `grafana-library`, `outbox`) resolve

## 1. Probes (read-only, before design values are fixed)
- [ ] 1.1 Read P-3 (`max_payload`, NATS version, JetStream limits). GATING for cutover. Record the result in the rollout record
- [ ] 1.2 Read P-1 (Alertmanager `group_interval`/`repeat_interval` per receiver). GATING for the Alertmanager source and cutover. A receiver below 2 min blocks rollout
- [ ] 1.3 Run P-2 on a YouTrack test project. Check the `Aegis ID` field per production project, run the exact query `Aegis ID: <token>` and measure the index lag. Tunes `youtrack.create_grace` (default 60 s); not a create gate (`YTE-19`)
- [ ] 1.4 Read P-4 (stream first sequence, messages per subject, last sequence vs. the largest v1 episode) and P-5 (storm peak over 30 d)
- [ ] 1.5 Read P-6 (Grafana renderer limits) and P-15/P-16 (the platform instance `nats-aegis` as decided in SRE-1258, the `aegis-nats` PVC to move, bytes and key counts)
- [ ] 1.6 Read P-21 (states `Done`/`Duplicate`, link types `Relates`/`duplicates`, comment edit and delete) and P-25 (comment size, edit keeps the id)
- [ ] 1.7 Read the observability probes P-26…P-29 (OTLP endpoint, scrape of `admin.listen`, NATS metrics under SRE-1258, rule delivery)
- [ ] 1.8 Read the remaining probes P-7…P-19, P-22…P-24 and update the defaults (`IF-14` `max_bytes`, `ingress.dedup_window`, `limits.rate`)
- [ ] 1.30 P-30 **GATING** (`MIG-3` step 4): per-message TTL on a restored copy of the v1 data bucket on the platform NATS version (chart `nats` 2.15.3) — allow it, write `member.` keys with a short TTL, observe expiry and v1's ensure check (`STR-8`)

## 2. Storage and event bus
- [ ] 2.1 `IF-14` store table: every bucket and KV prefix including `memberc.`, the TTLs (`aegis_rate` 24 h; service data 7 d), `max_bytes` per store, and the `AEGIS` stream limits (MaxAge 30 d, 6 GiB, discard new). Add the startup check that the data bucket allows per-key TTL
- [ ] 2.2 `STR-4`…`STR-7`: `nats.replicas` default 3, server time, record location, closed-record retention
- [ ] 2.3 `STR-8`: per-key TTL `nats.member_ttl` (120 d) on `member.*` and `memberc.*` keys from the write, applied by the runtime, not extended by a replay (`LNM-5`, `EFR-4`); startup fails when the data bucket's stream does not allow per-message TTL (`IF-14`); probe P-30 and `MIG-3` step 4 (per-message TTL through the NATS platform values) before the first v2 membership write
- [ ] 2.4 `STR-9` / `LNM-16`: compaction of a closed episode's membership into one summary key `{link, episode, members, first_seq, last_seq}` by the `compact` pending item of `EFR-4` (create first, then list and delete; idempotent on replay). It stays off until `MIG-7` and outside the 7-day window
- [ ] 2.5 `IF-7`, `IF-8`, `IF-9`: subjects and the duplicate window. Build the `aegis provision` command (idempotent; checks stores against `IF-14`, creates consumers, sets no store setting — store settings live in the NATS platform values, SRE-1258) with the stream saturation metric (`aegis_store_bytes` and `aegis_store_max_bytes`, `OBS-12`)
- [ ] 2.6 `IF-25`: `traceparent`/`tracestate` headers on every bus message. The headers never enter message ids or CAS decisions

## 3. Effect runtime, contract, scheduler, outbox
- [ ] 3.1 Effect runtime `EFR-1`…`EFR-29` (process ids `EFR-5`, chain cap `EFR-16`, multi-instance `EFR-24`, waiting signals `EFR-25`, keys `EFR-27`)
- [ ] 3.1a `EFR-28`: all-or-nothing group operation over a ticket's links (output member `group`, steps one at a time in index order, `stale`/`closed` skipped, reverse-order `undo` compensation, `commit`, step wait with one re-send, `compensation_failed`; the final YouTrack write step performed by the runtime after the link steps and before `commit`, its final failure compensates — owner Q-2943, Q-2944 revised, Q-2945, Q-2955, Q-2956). `EFR-29`: consecutive-failure counter `halt.<type>` in `aegis_catalog`, per process type for every kind the type owns (Q-2952), `runtime.group.halt_after` (default 3), non-fatal halt of the type's consumers, `aegis module resume <type>` with a `force` reconciliation of scope `all`
- [ ] 3.2 Effector contract `EFC-1`…`EFC-18`: the waiting frame (`EFC-17`), the `MaxDeliver` formula with `3×(1+repeat_max)` (`EFC-5`), no `uncertain` from a miss (`EFC-6`), the effector-owned eventual outcome (`EFC-18`) and the bridge message id `cmd:<cmd_id>:b<n>` (`EFC-1`)
- [ ] 3.3 Scheduler `SCH-2`, `SCH-3`, `SCH-9`. `SCH-6`: bridge republication of an exhausted write with `sent.<cmd_id>`, at most 2 times
- [ ] 3.4 Outbox `OBX-4`, `OBX-5`. `OBX-9`: store the trace context with each outbox entry and publish it as headers
- [ ] 3.5 Procedure runtime `PRC-1`, `PRC-19`, `PRC-24` (marker helpers, `agg_compose_comment`; no Telegram helper). `PRC-18` retired

## 4. Registry and rate limiting
- [ ] 4.1 Registry `REG-1`…`REG-14`: manifests, `gates` (`aegis_id_field`), `limits.repeat_max`, liveness, core targets, `objects.put`
- [ ] 4.2 Rate limiting `RLM-1`…`RLM-12`: KV limiter in `aegis_rate`, 429 handled inside the effector, pauses that end by time, the waiting-signal threshold, degraded mode at `rate / N` (`RLM-10`), and `reconcile_count` including repeats (`RLM-6`)

## 5. Effectors (built and deployable before any host that calls them)
- [ ] 5.1 Effector primitives `PRIM-1`…`PRIM-20` for multi-instance effectors. `PRIM-17`: pre-write marker, reconciliation and repeat on a reliable miss (`send_seq`, `repeat_max`). `PRIM-3` codes without `uncertain`. `PRIM-20` preflight of the `Aegis ID` field
- [ ] 5.2 YouTrack effector `YTE-1`…`YTE-14`: marker in the `Aegis ID` field (`YTE-2`, `YTE-4`, `YTE-5`, `YTE-6`) and lost-create handling by exact search and repeat (`YTE-7`, `YTE-8`)
- [ ] 5.3 YouTrack two-way comment operations: `count_comments` (`YTE-16`), `delete_comments` (`YTE-17`), `append_comment` with `comment_full` at 16 KiB (`YTE-18`)
- [ ] 5.4 `YTE-19`: `Aegis ID` field check per project and gate `gates.aegis_id_field` (closed by default). `YTE-20`: write allowlists (`allowed_states` `[Done, Duplicate]`, `allowed_link_types` `[Relates, duplicates]`). `YTE-21`: own comment = own author plus a final marker line
- [ ] 5.5 `YTE-22`: eventual outcome of every YouTrack write. One final result, never `uncertain`; `write_not_confirmed` after `repeat_max`
- [ ] 5.6 Grafana render effector with limits from P-6
- [ ] 5.7 `dryrun` effector for shadow mode (`MIG-4`)

## 6. Ingress and ingestion
- [ ] 6.1 Ingress `ING-1`…`ING-12`: auth, the dedup window from P-1, the body limit from P-3, `503` on a full stream, drain. No Telegram route: `/v1/telegram/*` answers `404`
- [ ] 6.2 `ING-13`: start or continue a W3C trace per hook and set the trace headers
- [ ] 6.3 Ingestion `MOD-1`…`MOD-22` (stage consumer, DLQ for oversized records). `MOD-23`: the ingest span is a child of the hook trace

## 7. Module host and domain modules
- [ ] 7.1 Module host `HST-1`…`HST-9` (rolling restart, `HST-4`). Process lifecycle `IF-15`, `IF-18` (no `bots.<bot>`; telemetry keys), `IF-19`, `IF-21`
- [ ] 7.2 Linking `LNM-1`…`LNM-13` and the modified `LNK-*`. `LNM-14`: `relink` signal (`stale`; a target bound to other links is accepted and the link is added to `ticket.<to>`, `YT-5`). `LNM-15`: the «проверить связи» chain. `LNM-16`: compaction flag `linking.compact_membership`. `LNM-17`: group steps (`data.group_op`, TEV-6 held until `commit`, `undo` reopens or moves back; `LNM-8`, `LNM-9`, `LNM-14` take `op`)
- [ ] 7.3 Aggregation `AGG-1`…`AGG-10` without `tg_notify`. `AGG-11`: durable "append, do not write new" target in the aggregator record. `AGG-12`: count own comments, trim, then append
- [ ] 7.4 Ticketing `TKM-1`…`TKM-17`, the modified `YT-*` (states `creating`/`attaching`/`open`/`failed`/`closed`, `YT-11`, `YT-12`), `RV-16`…`RV-21`, `TEV-1`…`TEV-6`. Re-arm with the same marker (`TKM-2`), outcome owned by the effector (`TKM-3`), `retry_create` as the manual lever (`TKM-15`)
- [ ] 7.4a `YT-12`: a create result `failed` `permanent` `write_not_confirmed` moves `ticket` to `failed` `not_confirmed` (no attach, outcome counted); the next repeat or `retry_create` re-arms with the same marker
- [ ] 7.5 `TKM-18`: the ticket record follows a relinked link. `TKM-19`: periodic CEL state poll (`poll.every` 1 h, `poll.when`) that ignores snooze (`TKM-9`)
- [ ] 7.6 Reverse channel `CLM-1`…`CLM-14`. `CLM-6`/`RV-15`: source `command`. `CLM-15`: closure from `/aegis close` and `/aegis relink`. `CLM-16`: resolution after the command's own group operation — close answered `rejected closed`, relink `rejected stale`; allowlisted Duplicate state and link
- [ ] 7.6a Several links per ticket (owner Q-2935): the ticket index `{link, links}` and the `add_link` side write (`YT-5`, `EFR-4`, `LNM-7`, `LNM-14`); closure reads the index at every resolution and closes every listed link as one all-or-nothing group operation (`CLM-2`, `CLM-3`, `CLM-4`, `CLM-11`, `RV-9`, `EFR-28`; owner Q-2943: success only when every link closed, otherwise compensation reopens the links closed); commands act on every current link of the ticket, and `close` and `relink` close or move all of them all-or-nothing, with the YouTrack write as the operation's last step (`CMD-8`, `CMD-16`, `CMD-17`; owner Q-2942, Q-2945, Q-2955, Q-2956); reconciliation categories per listed link (`RCN-4`, `RCN-17`)
- [ ] 7.7 Commands `CMD-1`…`CMD-15`: the verb set, per-verb rights, silence on unknown or denied (no `reply_unknown`/`reply_denied`), and `CMD-13` Telegram out
- [ ] 7.8 Commands `CMD-16` (`close`) and `CMD-17` (`relink`): each an all-or-nothing group operation over every current link, then the YouTrack write(s) as the operation's last step, then `commit`; a final write failure undoes the link steps (Q-2955, Q-2956), `CMD-18` (closure trigger `cmdclose:<root key>`), `CMD-19` (`check` / `check --force`) and `CMD-20` (an edited comment does not run again)
- [ ] 7.9 Reconciliation `RCN-1`…`RCN-13`: modes `report` and `force`; no `repair_enabled`; reports stay 7 d in `aegis_blobs`; the join key is `Aegis ID`
- [ ] 7.10 Reconciliation repairs `RCN-9` (`state_mismatch`), `RCN-14` (`sent_no_done`), `RCN-15` (`link_no_ticket`), `RCN-16` (`marked_no_link`) and `RCN-17` (`ticket_unbound`: duplicate of the ticket of the first listed link already bound to another ticket, owner Q-2946); `RCN-4`/`RCN-9`: a link with an unfinished group step is a `state_mismatch` finding (reconciliation after a halt, `EFR-29`)
- [ ] 7.11 Enrichment `ENR-*` and grafana-library `GRL-*` changes (`GRL-13`, `GRL-14` without `uncertain`)

## 8. Observability
- [ ] 8.1 `OBS-1`, `OBS-2`: OTLP trace export in ingress, host and effector, set by `telemetry.traces.*`. A disabled or failing exporter drops spans and never blocks work
- [ ] 8.2 `OBS-3`…`OBS-5`: one trace per hook path. The W3C context is in the NATS headers of every `aegis.>` message (shadow too), and it is stored with outbox items, timers and the effector's outcome work
- [ ] 8.3 `OBS-6`, `OBS-7`: span names, kinds and attributes with PRIM-18 redaction; `trace_id`/`span_id` in logs
- [ ] 8.4 `OBS-8`: `/metrics` on `admin.listen` for every process kind, plus `build_info`
- [ ] 8.5 `OBS-9`…`OBS-12`: latency, traffic, error and saturation metrics. This includes the `Aegis-Hook-At` header, operator-verb counts with denied and unknown verbs, dead letters, target-check rejections, consumer pending, and limiter wait and fill; `aegis_group_ops_total` and `aegis_module_halted` (`EFR-28`, `EFR-29`)
- [ ] 8.6 `OBS-13`: bounded label sets and the 5,000-series cap with a refused-series counter
- [ ] 8.7 `OBS-14`: recording rules, the alert at p99 queue wait or hook-to-final above 300 s, and the dashboard (delivery per P-29)
- [ ] 8.8 `OBS-15`: no NATS server metrics in aegis. Point the runbook to SRE-1258

## 9. Verification before rollout
- [ ] 9.1 Unit and integration tests per capability on a throwaway local 3-node NATS
- [ ] 9.1a Group-operation tests (`EFR-28`, `EFR-29`, `LNM-17`): two links close together; one link fails and compensation reopens the other; an unanswered undo ends `compensation_failed`; relink of two links; the YouTrack write fails finally and the links are reopened (`close`) or moved back (`relink`) with no `commit`; three consecutive failures halt `closure` while `link` and `ticket` keep running; resume runs the `force` reconciliation
- [ ] 9.2 Effector fault tests: a lost create answer, a reliable miss and a repeat, `write_not_confirmed`, a crash loop and the bridge republication (`YTE-8`, `PRIM-17`, `SCH-6`)
- [ ] 9.3 Trace propagation test: one hook gives one trace through ingress, stage, modules, effector and the result (`OBS-3`)
- [ ] 9.4 Runbook: rollback (`MIG-8`); clearing a rate pause by deleting `rl.<key>` in `aegis_rate`; `/aegis recreate` as the manual lever (same marker, also after `write_not_confirmed`, owner Q-2941); `aegis module resume <type>` after a halt (`EFR-29`); `/aegis check --force`. Backup and restore belong to SRE-1258
- [ ] 9.5 Inventory before cutover (`MIG-2`)

## 10. Rollout step 1 — Platform readiness (`MIG-3` 1)
- [ ] 10.1 Record the NATS backup and restore state of the platform instance `nats-aegis`, read from SRE-1258 (daily CronJob `0 2 * * *` UTC, every stream of the account incl. `KV_*` and `OBJ_*` with `--consumers`, `SHA256SUMS` and manifest, S3 `ak8seu51-nats-backups/ak8seu51/nats-aegis/<UTC>/`, 30 days; restore by KB article). aegis performs and requires no backup of its own

## 11. Rollout steps 2–4 — platform NATS and data move (`MIG-3` 2–4)
- [ ] 11.1 Platform instance `nats-aegis` (`sre/k8s platform/13.nats`, chart `nats` 2.15.3, `nats://nats.nats-aegis.svc:4222`) is up as decided in SRE-1258, without aegis streams in its values (probe P-15): 3 nodes, PVC 30 GiB `dell-sre-ld5`, `max_file_store` 20 GiB, accounts `SYS` and `AEGIS`, users `core`, `probe`, `sys` with the `aegis-nats` passwords
- [ ] 11.2 Using P-3, raise `max_payload` in the platform values to ≥ 4 MiB + 16 KiB, or record acceptance of the reduced `ING-7` body limit (the instance starts at 1 MiB)
- [ ] 11.3 Data move: stop the v1 core; `nats stream backup --consumers` of `AEGIS`, `KV_aegis`, `KV_aegis_records` from `aegis-nats`; restore into the account `AEGIS` of `nats-aegis`; compare messages, last sequence and consumers; declare the three streams in the platform values with replicas 3 and their `IF-14` settings (no per-message TTL yet) and wait until all peers are current; set v1 `nats.url` to `nats://nats.nats-aegis.svc:4222`; start v1 and confirm it runs; then remove the `aegis-nats` release and its PVC
- [ ] 11.4 Declare the v2 `IF-14` stores in the platform values with replicas 3 and their `IF-14` settings; per-message TTL on `KV_aegis` only after P-30; confirm v1 still runs

## 12. Rollout step 5 — Provision (`MIG-3` 5)
- [ ] 12.1 Confirm P-1 and P-30 are read. Set `ingress.dedup_window` under `ING-12`
- [ ] 12.2 Run `aegis provision`: it checks every store against `IF-14` and creates the `stage-ingest` consumer and the non-takeover `proc-<type>` consumers; it sets no store setting
- [ ] 12.3 No v2 membership write before steps 4 and 5 are confirmed (`STR-8`)

## 13. Rollout step 6 — Effectors (`MIG-3` 6, `MIG-10`)
- [ ] 13.1 Start the effector Deployments. Every manifest must be registered and `available` before any calling host starts
- [ ] 13.2 Implement `gates.aegis_id_field` as the field check alone (open while the field is attached in every project). Set `youtrack.create_grace` ≥ the lag measured by P-2 (default 60 s)

## 14. Rollout step 7 — Shadow (`MIG-3` 7, `MIG-4`)
- [ ] 14.1 Start the shadow ingress, the `dryrun` effector and hosts in shadow mode. Observe traces and metrics (`OBS-*`)

## 15. Rollout step 8 — Replay (`MIG-3` 8, `MIG-5`)
- [ ] 15.1 Run the equivalence check with three ingress replicas. It must pass

## 16. Rollout step 9 — Cutover (`MIG-3` 9, `MIG-6`)
- [ ] 16.1 Gate check: P-1 is read with no receiver below 2 min, P-3 is resolved (raised or accepted), and the YouTrack workflow sends `changed_at` (`RV-22`)
- [ ] 16.2 Create the takeover consumers at the v1 ack floor. Let the three-replica ingress take the Service. Stop v1

## 17. Rollout step 10 — Controlled run and observation (`MIG-3` 10, `MIG-9`, `MIG-8`)
- [ ] 17.1 Controlled production run (`MIG-9`, marker checked in the `Aegis ID` field). Enable `create_issue` only with `gates.aegis_id_field` open (field attached in every project, `YTE-19`)
- [ ] 17.2 Observe for 7 days with rollback possible (`MIG-8`). Read the 429, CAS-conflict and storm-latency metrics (`RLM-11`, `OBS-12`, `OBS-14`, P-17) and tune `limits.rate`

## 18. Rollout step 11 — Cleanup (`MIG-3` 11, `MIG-7`)
- [ ] 18.1 After the 7-day window, remove the v1 Deployments, consumers and leftovers per `MIG-7`
- [ ] 18.2 Run the one-off membership compaction of `MIG-7` (`memberc.<H>.<E>`, `STR-9`). After `MIG-7` and the 7-day window, set `linking.compact_membership` true so the close commit compacts (`LNM-16`)
- [ ] 18.3 Later definition and settings changes are made by a rolling restart, and new effectors start at runtime (`MIG-10`)
