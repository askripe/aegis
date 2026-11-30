# Storage evaluation for aegis v2

> **Edition 2 note (non-normative).** The owner closed the questions this evaluation refers to (`questions.md`). Membership: TTL 120 d plus compaction after MIG-7. Retention: stream 30 d / 6 GiB, service data 7 d. Topology: 3 nodes, R3, one zone. No PostgreSQL in v2 (TODO). Backup is SRE-1258. NATS itself moves to the platform instance `nats-aegis` of SRE-1258, whose values own every stream and bucket setting (`questions.md` B-16, §6.1). Telegram is out of this change, so Telegram rows and the `tgk.` prefix below are historical and do not apply. Where this document still says "owner question", the decision in `questions.md` and the requirements win.

This is an attached, non-normative design document. It does not define requirements; where it differs from the specs of this change, the specs (in particular `IF-14`) win. The owner's quotes stay in Russian, as written. Every number that does not come from an input or a fetched document carries an assumption id (A0…A13, §4.4), a derived-fact id (D1…D3, §4.1) or a probe id (P-5…P-16, probes.md).

## 1. Summary

The owner said: "нам сейчас очень комфортно использовать nats для всего / очереди / kv / бд / s3 / но рассмотри целесообразность разнечти это на kafks/redis/pg/minio и оставить как есть / оцени объемы от которых нам станет это удобно" (owner-dialogue-v2.md:67-74).

**Recommendation: keep NATS JetStream for queue, KV/CAS, objects and the limiter in v2**, on a 3-node cluster with R3 for every stream and bucket. Measured and derived load today: about 3,550 webhooks per day (A0, ≈ 0.041/s) and about **7,000 stream messages per day, ≈ 2 per webhook (D1, ≈ 0.08 msg/s)**. The v2 model gives 0.25–0.9 msg/s; the design envelope stays at **1–3 msg/s average** and 100–300 msg/s at storm peak (A2), deliberately above the model (§4.3 explains every multiplier).

On **throughput**, the replacements pay off far above our load: the queue has **≥ ×1,000 headroom for the average and ≥ ×30 for the assumed storm peak**, and this verdict holds even if the unsourced thresholds A10–A12 are 10× too optimistic. Three limits are near-term, and none of them needs a new system:
1. **Disk.** v2 hook messages carry the request body (ING-3), so the average stored v2 stream message is 1.2–2.1 KiB, ×6–11 larger than v1's 190 B (A13, §4.5). Year-1 per-node size is **1.4–7.6 GiB** (modelled range, §4.5) against 2.5 GiB (50% of today's 5 GiB PVC). Fix: `max_bytes` on every bucket and stream (IF-14, sum of caps ≈ 17.5 GiB), `max_file_store` 20 GiB, PVC 30 GiB per node, all in the values of the platform instance `nats-aegis` that replaces `aegis-nats` (§6.1, SRE-1258).
2. **Membership keys in the data bucket.** One `member.<hash>.<episode>.<record-key>.<alert-index>` key per accepted alert (LNK-8), no TTL: 1.3–3.9 × 10^6 keys a year, so the 10^6-key mark is reached in 3–12 months. Fix (decided, Q-2906…Q-2908): per-key TTL 120 d from write plus compaction of closed episodes after MIG-7 (STR-8, STR-9, LNM-16).
3. **Consumer in-flight limit.** `MaxAckPending` is per consumer, not per instance: hosts sharing one durable with `MaxAckPending` 1 still process one message at a time in total. The v2 runtime raises it (EFR-19, default 32) and moves correctness to revision CAS (STR-1, STR-6); v1 procedure consumers stay serial (§5.6). An owner question decides how much storm backlog is acceptable.

The exception that is not about volume: if the owner wants **ad-hoc queries or reports** (owner question on reports), a PostgreSQL *read projection* is the first addition worth making; it is never the system of record and its rebuild is bounded by stream retention (§5.3).

The limiter is now evaluated against the published design RLM-1…RLM-12 (§5.5): adequate at our rates; a lease-held limiter is the cheaper NATS-native fallback if CAS conflicts on `youtrack.write` exceed 20–30% (P-17), which is far from our rates; Redis is not needed.

## 2. Scope and inputs

In scope: queue, KV/state with CAS, database/queries, objects, the shared rate limiter, HA and operations, thresholds, recommendation. Out of scope: process roles, runtime and migration (STR, IF, EFR, REG, ING, MIG), domain modules (LNK, LNM, TKM, RCN), effectors, limiter and aggregation (YTE, RLM, AGG). This document writes no requirements; what it assumes or asks of other requirements is in §10, by requirement id.

Inputs: goal.ru.md, owner-dialogue-v2.md, owner-dialogue-enrichment.md; the specs of this change; the v1 tree (openspec/specs, internal/natsx, internal/store, docs/v1, production-update-record.md, production-update-plan.md).

Documentation fetched on 2026-11-23 and the facts used from it:

| Fact | Source (fetched) |
|---|---|
| `max_payload` default 1 MB; "It is not recommended to use values over 8MB but `max_payload` can be set up to 64MB." | https://docs.nats.io/running-a-nats-service/configuration |
| Per-message TTL (`Nats-TTL` header, stream opt-in `AllowMsgTTL`) introduced in server 2.11; the TTL counts from the write of that message | ADR-43 "JetStream Per-Message TTL", https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-43.md |
| Object Store default chunk size 128 KiB | https://github.com/nats-io/nats.go/blob/main/jetstream/object.go |
| KV buckets are created with `AllowDirect: true`; Direct Get "does not assure read-after-write coherency" | https://github.com/nats-io/nats.go/blob/main/jetstream/kv.go ; ADR-31, https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-31.md |
| Redis replication is asynchronous; `WAIT` does not make it CP; acknowledged writes can be lost on failover | https://redis.io/docs/latest/operate/oss_and_stack/management/replication/ |
| Telegram (future Telegram change, TODO; not used by this change): about 1 message/s per chat, 20 messages/min per group, about 30 messages/s overall | https://core.telegram.org/bots/faq |

Referenced but not fetched (nothing numeric taken): JetStream clustering, disaster recovery and monitoring pages; Kafka, PostgreSQL HA and MinIO documentation. No benchmark was run; throughput figures are assumptions A9–A12, to be replaced by P-17 and post-rollout timing measurements.

## 3. Current storage use

### v1 (deployed)

| Role | Object | Settings | Contents | Access pattern |
|---|---|---|---|---|
| Queue | stream `AEGIS`, `aegis.>` | File, R1, MaxAge 0 (unlimited; internal/natsx/ensure.go:82 expects 0 and reports any other value as a difference), dedup window 2 min, `Nats-Msg-Id` | webhooks (body in the records bucket, not in the message), link and ticket events | 3 durable pull consumers (`linking`, `closure`, `ticket`): AckExplicit, AckWait 30 s, MaxDeliver 20, **MaxAckPending 1** (internal/natsx/bus.go:65) |
| KV / data | `KV_aegis` | No TTL, history 1 | `link.<hash>`, `member.<hash>.<episode>.<record-key>.<alert-index>` (LNK-8), `ticket.<issue>` | point Get / Create / Put. **No CAS** (internal/natsx/store.go:26-56) |
| KV / records | `KV_aegis_records` | TTL 7 d | raw webhook bodies (≤ 4 MiB) | point writes and reads |
| DB / queries | none | — | — | point lookups only |
| Objects | none | — | — | — |

Production: NATS 2.11.4, StatefulSet 1/1, one 5 GiB PVC on storage class `dell-sre-ld5`, while the Helm release manifest still says `vsphere-sc` (production-update-record.md:339-343). One aegis replica. Backups at the Phase 4 snapshot: AEGIS ≈ 16 MiB, KV_aegis ≈ 20 MiB, KV_aegis_records ≈ 99 MiB uncompressed; the stream held 87,835 messages (production-update-record.md:331-337).

### v2 (bucket inventory per IF-14)

| Role | Object | Settings | Contents |
|---|---|---|---|
| Queue | `AEGIS` on `aegis.>`; subjects `aegis.in.alertmanager.notification`, `aegis.in.youtrack.state`, `aegis.in.youtrack.comment` (ING-4), `aegis.cmd.<target>.<op>`, `aegis.cmd.proc.<module>`, `aegis.res.<caller>`, `aegis.wait.<caller type>` (EFC-17), `aegis.timer.<type>`, `aegis.host.started`, `aegis.reconcile.request` (RCN-1), `aegis.dlq.*` | R3 (STR-4), duplicate window `nats.duplicate_window` default 10 min (IF-7); MaxAge 30 d, `max_bytes` 6 GiB, discard policy new (IF-14) | hook envelope **with body** (ING-3), commands ≤ 256 KiB, results, waiting signals ≤ 4 KiB (RLM-9), timers |
| KV / data | data bucket (`nats.kv_bucket`, v1 `KV_aegis`) | no TTL; revision CAS (STR-6) | `link.<H>` is the record location of the `link` process type (STR-7, LNM-1), `member.…` (LNK-8), `ticket.<issue>` (LNM-7), `tkr.<hash>.<episode>` record location of the ticket type (TKM-1, STR-7) |
| KV / records | records bucket | TTL 7 d | raw bodies (MIG-1 keeps it in place) |
| KV / process | `aegis_proc` | TTL 7 d, revision CAS | process records ≤ 768 KiB, including keyed aggregators (EFR-27, AGG-2) and command dedup (CMD-2: terminal records ≥ 7 d) |
| KV / effects | `aegis_effects` | TTL 7 d | `done.`, `sent.`, `mark.`, `tgk.`, `defer.`, `pre.`, `cancel.` (IF-14) |
| KV / outbox, timers, locks | `aegis_outbox` (7 d), `aegis_timers` (no TTL; `t.<timer_id>`, `cron.<type>.<name>`), `aegis_locks` (TTL 60 s: `scheduler`, `outbox-sweep`, `yt.<issue>`, `ytc.<h>`) | — | — |
| KV / limiter | `aegis_rate` | MaxAge 24 h, history 1 (RLM-2, RLM-12, IF-14) | `rl.<limiter key>` |
| KV / registry | `aegis_registry` (max_age 120 s), `aegis_catalog` (no TTL) | REG-1, REG-5 | heartbeats are KV writes only (REG-5) |
| Objects | Object Store `aegis_blobs` | TTL 7 d | Grafana PNG ≤ 5 MiB; references on the bus; `objects.put` objects including reconciliation reports (REG-14, RCN-7) |
| Migration only | `aegis_shadow_effects` | as `aegis_effects` (MIG-4) | dry-run effector markers |

Per-role conclusion: point access, single-key CAS and at-least-once queueing with dedup. That is the shape JetStream and its KV are built for.

## 4. Expected v2 load model

### 4.1 Known and derived numbers

- **Production sample** (production-update-record.md:327-329): 3,550 webhooks stored and linked, 3,547 comments, 3 tickets. **A0: the counts cover a 24 h window.** Under A0: ≈ 148 webhooks/h, **0.041/s**. P-5 confirms it (over 30 d).
- **D1 — derived v1 stream rate.** Two readings on 2026-11-20: 87,835 messages in `AEGIS` at the Phase 4 snapshot, 10:50:34Z (production-update-record.md:331), and stream sequence 89,971 for the first Phase 7 webhook at 18:10:06Z (episode = event sequence; record :461-465). Assuming the first sequence is 1 and nothing was deleted (MaxAge 0), that is 2,136 messages in 7.33 h ≈ **290/h ≈ 7,000/day ≈ 0.08 msg/s**. Against ≈ 148 webhooks/h this is **≈ 2 stream messages per webhook**. Corroboration: the repeated firing webhook seconds later got sequence 89,973, two after the first. P-4/P-4 confirm (first sequence, messages per subject).
- **D2 — v1 message size.** 16 MiB / 87,835 ≈ **190 B per stored message**. v1 messages carry no body (bodies are in the records bucket).
- **D3 — body size.** Records bucket ≈ 99 MiB for 7 d ÷ (7 × 3,550) ≈ **4 KiB per Alertmanager body** (A0).
- **Data bucket.** ≈ 20 MiB. **A7: 250–350 B stored per entry** → about 6–8 × 10^4 keys today, mostly membership (consistent with ≈ 3,550 `member.` keys/day for about three weeks). P-16 counts them.
- **YouTrack writes today:** 3,547 comments against 3,550 webhooks — about **one comment per webhook, ≈ 148/h ≈ 0.041 writes/s**. This is aegis's largest external-write stream.
- Caps: webhook body ≤ 4 MiB in v1, but in v2 ≤ `max_payload` − 16 KiB (ING-7): ≈ 1 MB at the NATS default; process record ≤ 768 KiB; command ≤ 256 KiB; waiting signal ≤ 4 KiB; PNG ≤ 5 MiB.

### 4.2 Unknown (see probes.md)

Storm peak per minute over 30 d (P-5); exact key counts (P-16); open links and tickets (P-16); PNG size (P-6); YouTrack hook rate (post-rollout `aegis.in.youtrack.*` counts); per-message processing time (post-rollout timing); the external facts listed in probes.md (Alertmanager intervals, `max_payload`, marker search lag, Grafana limits).

### 4.3 Per process kind, and the multipliers from today to the v2 envelope

Storm peak = 100 × the v2 average of that kind, for minutes (A2), except effectors, which the limiter caps.

| Process kind | What it writes or reads | Today | v2 model average | Storm peak (A2) |
|---|---|---|---|---|
| Ingress ×3 (EFR-24; stateless, dedup by `in:<dedup_key>`, ING-4) | hook message with body to `AEGIS` | 0.041 alert hooks/s | alert hooks 0.041–0.12/s (×1–×3, A1) + YouTrack hooks ≈ comment rate (A4) 0.04–0.12/s → **0.08–0.25/s** | 8–25/s |
| Module hosts (ingest stage, linking, ticket, closure, enrichment, reconciliation, commands, `aggregate`) | consume; CAS on `aegis_proc` and `link.<H>`; publish commands and process signals | ≈ 1 event per webhook (D1 minus the hook) | 1–2 internal messages per hook → **0.08–0.5/s** | 8–50/s |
| Effectors (YouTrack, Grafana) | `aegis.cmd.*`, `sent`/`done`, `aegis.res.*`, `aegis.wait.*` | 0.041 YouTrack writes/s | 1 command + 1 result per alert hook before aggregation → **0.08–0.25/s**; waiting signals ≤ 4 per command, only on waits > 2 s (RLM-8) | capped by RLM (`youtrack.write`, `grafana.render_panel`); `yt_repeat` (TKM-7) merges repeats |
| Registry heartbeats | **KV writes only** (REG-5); no stream messages | — | 5–11 instances (≥ 2 hosts and ≥ 1 effector instance per target up to `replicas_max`, EFR-24; ingress writes no registry key, ING-1) every 10 s → 0.5–1.1 KV puts/s in `aegis_registry` | same |
| Rate limiter (RLM-3) | Get + CAS per acquire | — | ≈ effector command rate × keys per op (1–2) → 0.1–0.5/s | ≤ 0.12/s on `youtrack.write` |
| Reconciliation (RCN-1) | `store.scan` pages ≤ 500 (REG-14) over `link.`, `sent.`; YouTrack search | — | cron + host start + forced | not storm-driven |
| Tickets | `ticket.<issue>` create | 3/day | ≈ 10/day | bounded by distinct groups |
| Membership | one `member.…` key per accepted alert (LNK-8), no TTL | 3,550/day | 3,550–10,650/day | 100× for minutes |

**Stream total, model:** per alert hook ≈ 4–5 messages (hook, 1–2 internal, command, result, occasional wait/timer) plus 2 per YouTrack hook → **≈ 21,000–76,000 messages/day, 0.25–0.9 msg/s**.

**From today to the envelope, the multipliers are:**

| Step | Factor | Rate |
|---|---|---|
| v1 today (D1) | — | 0.08 msg/s |
| v2 messages per alert hook: 4–5 instead of 2 (body-carrying hook, ingest stage, explicit command and result instead of in-process calls) | ×2–2.5 | 0.16–0.2 |
| YouTrack state/comment hooks enter the stream (A4: ≈ comment rate, 2 messages each) | ×1.5 | 0.25–0.3 |
| growth headroom (A1) | ×1–3 | **0.25–0.9 (model)** |
| design margin for unmodelled kinds (enrichment slices, commands, retries/redeliveries, timers) | ×1.1–4 | **1–3 msg/s (envelope)** |

The envelope (1–3 msg/s ≈ 0.86–2.6 × 10^5 messages/day) is ×12–37 above today; ×3–11 of that is modelled, the rest is declared margin. Throughput headroom is computed against the envelope; disk is computed against the model and capped by `max_bytes` (§4.5), so the margin cannot fill a disk.

### 4.4 Assumption register

| Id | Assumption | Replaced by |
|---|---|---|
| A0 | The 3,550 / 3,547 / 3 counts cover a 24 h window | P-5 |
| A1 | ×1–3 growth over today's volume within year 1 | P-5 (30 d trend), P-16 |
| A2 | Storm peak = 100 × average of each kind, for minutes | P-5 (30 d per-minute peak) |
| A3 | v2: 4–5 stream messages per alert hook, 2 per YouTrack hook (base: D1, ≈ 2 per webhook in v1) | P-4 after v2 shadow run |
| A4 | YouTrack hooks ≈ comment rate | post-rollout `aegis.in.youtrack.*` counts |
| A5 | Heartbeat 10 s, liveness 30 s (REG-5 defaults) | REG-5 (now fixed) |
| A6 | ~100 renders/day at 0.2–0.7 MiB | P-6, §C Grafana probe |
| A7 | 250–350 B stored per data-bucket entry | P-16 |
| A8 | Reconciliation: cron on the gate type plus host start and forced runs (RCN-1), each a paged scan of ≤ 500 keys per page (REG-14) | RCN-1 |
| A9 | 5–20 ms per message per in-flight slot at R3 (fetch, 1–3 KV ops, publish, ack) | post-rollout timing |
| A10 | Kafka worth it from a sustained 10,000 msgs/s | P-17 (local throwaway server) |
| A11 | Redis worth it for KV from 10,000 ops/s, or a sub-ms latency budget | P-17 |
| A12 | R3 KV write 1–5 ms; a CAS limiter degrades above 100–200 acquires/s per key; worth replacing above 20–30% CAS conflicts | P-17 |
| A13 | Per-kind message sizes (stored, incl. subject/headers): Alertmanager hook 4.3–4.5 KiB (D3 + envelope); YouTrack hook 0.5–2 KiB; internal event/signal/keyed call 0.3–1 KiB; command 1–4 KiB (cap 256 KiB); result 0.3–1 KiB; waiting signal 0.6–1 KiB (cap 4 KiB); timer 0.2–0.5 KiB | P-16 after shadow run |

### 4.5 Retained bytes: every bucket of the inventory (IF-14)

Per-node logical size (R3 on 3 nodes puts one replica of every asset on every node, so per-node ≈ logical; §6). **S = Σ over the rows below.** Each row carries the `max_bytes` IF-14 sets as its configurable default (`nats.max_bytes.<store>`, for the stream `nats.max_bytes.stream`); a growth bug then fails one bucket's writes, not the PVC.

**Stream term, from A3 × A13:** per alert hook (hook 4.3–4.5 KiB, 1–2 internal 0.3–2 KiB, command 1–4 KiB, result 0.3–1 KiB, occasional signal/timer ≤ 0.1 KiB) plus its YouTrack hook pair (0.8–3 KiB) ≈ **6.8–14.6 KiB per alert hook**, average stored message 1.2–2.1 KiB (×6–11 the v1 190 B). Low end = today's volume × low sizes; high end = ×3 volume × high sizes:
- per day: 3,550 × 6.8 KiB ≈ **24 MiB** to 10,650 × 14.6 KiB ≈ **152 MiB**;
- at MaxAge 30 d: **0.7–4.5 GiB**; at 7 d: 0.16–1.0 GiB;
- envelope upper bound (2.6 × 10^5 msgs/day × 2.1 KiB, 30 d) ≈ 15.5 GiB — this is why `AEGIS` needs `max_bytes`, not only MaxAge.

| Bucket / asset | Prefixes | TTL / age | Year-1 per node | `max_bytes` (IF-14 default) |
|---|---|---|---|---|
| `AEGIS` stream | `aegis.>` | MaxAge 30 d | 0.7–4.5 GiB (above) | **6 GiB**, discard policy new: a full stream rejects the publish, ingress answers `503` and the sender retries (ING-5); alert at 70 % (see §9) |
| data bucket (`KV_aegis`) | `link.`, `member.`, `ticket.`, `tkr.` | none (STR-7) | 20 MiB + 0.3–1.3 GiB/year if membership is kept (owner question); `tkr.<hash>.<episode>` ≈ one small record per ticket episode, negligible | **4 GiB** (≈ 3 years at the high rate) |
| records bucket (`KV_aegis_records`) | dedup keys | 7 d | 99 MiB × 1–3 ≈ 0.1–0.3 GiB | **1 GiB** |
| `aegis_proc` | process ids (incl. aggregators, command dedup) | 7 d | 25,000–75,000 records in 7 d × 2–8 KiB ≈ 0.05–0.6 GiB | **2 GiB** |
| `aegis_effects` | `done.`, `sent.`, `mark.`, `tgk.`, `defer.`, `pre.`, `cancel.` | 7 d | 25,000–77,000 commands × 2–3 keys × 0.3–1 KiB ≈ 0.02–0.23 GiB | **1 GiB** |
| `aegis_outbox` | outbox entries | 7 d | ≤ 0.05 GiB (entries removed after publish) | **256 MiB** |
| `aegis_timers` | `t.<timer_id>`, `cron.<type>.<name>` (SCH-9) | none (`t.` deleted on fire) | ≤ 10 MiB | **64 MiB** |
| `aegis_locks` | `scheduler`, `outbox-sweep`, `yt.<issue>`, `ytc.<h>` | 60 s | < 1 MiB | **16 MiB** |
| `aegis_rate` | `rl.<key>` | 24 h (RLM-12) | < 1 MiB (tens–hundreds of keys) | **16 MiB** |
| `aegis_registry` | `eff.<target>.<instance>`, `mod.<type>.<instance>` (REG-1) | 120 s | < 1 MiB (5–11 entries; history 1) | **16 MiB** |
| `aegis_catalog` | `manifest.<target>` (incl. core-target manifests, REG-14), `module.<type>`, `reg.<target>.<process type>` (REG-1, EFC-15) | none | < 1 MiB | **16 MiB** |
| Object Store `aegis_blobs` | blob objects (EFC-7), `<caller type>/<name>` of `objects.put` (REG-14), reconciliation reports (RCN-7) | 7 d | 100/day × 0.2–0.7 MiB × 7 ≈ 0.14–0.5 GiB | **2 GiB** |
| `aegis_shadow_effects` (MIG-4, migration only) | as `aegis_effects` | 7 d | ≤ 0.2 GiB while shadow runs | **1 GiB** |
| any further bucket (none: IF-14 forbids other buckets; command dedup lives in `aegis_proc`, CMD-2) | — | — | — | — |
| **S (sum)** | | | **≈ 1.4–7.6 GiB** at MaxAge 30 d (≈ 0.9–4.1 GiB at 7 d); +0.3–1.3 GiB per further year while membership is kept | **Σ caps ≈ 17.5 GiB** → `max_file_store` 20 GiB, **PVC ≥ 30 GiB per node** |

## 5. Per-role evaluation

### 5.1 Queue: JetStream vs Kafka

| Criterion | JetStream (R3) | Kafka (KRaft, RF3) |
|---|---|---|
| Throughput | one RAFT group per stream; comfortable below A10 (assumed) | scales by partitions; worth it above A10 |
| Dedup | `Nats-Msg-Id` window (`in:<dedup_key>`, ING-4; 10 min, IF-7) — three ingress replicas rely on it | idempotent producer per session; no content-key dedup across producers without app logic |
| Per-message ack, redelivery, MaxDeliver, DLQ advisory | native; MaxDeliver formula of EFC-5 and RLM-6 depends on it | offset-based; per-message retry and DLQ are app logic |
| Subject wildcards, filtered consumers per `aegis.cmd.<target>.<op>` | native | topic per target or client-side filter |
| Message size | `max_payload` 1 MB default (ING-7: bodies above ≈ 1 MB get 413 unless raised) | `message.max.bytes` also ≈ 1 MB: no advantage |
| Ops | already deployed | brokers + controllers, JVM, partition planning |

Verdict: JetStream fits. Kafka pays off only from a sustained 10,000 msgs/s (A10), TB-scale retention, months of replay, or many consumer teams / Connect / CDC. Headroom: **≥ ×1,000 for the average, ≥ ×30 for the storm peak**; the verdict holds even if A10 is 10× too optimistic.

### 5.2 KV / state and CAS: NATS KV vs Redis vs PostgreSQL

| Criterion | NATS KV (R3) | Redis (Sentinel / Cluster) | PostgreSQL |
|---|---|---|---|
| CAS | `Update(rev)` / `Create`; writes serialized by the RAFT leader; **reads may be stale** (AllowDirect, ADR-31). A stale read in a CAS loop costs a conflict and a retry, never a lost update | Lua / WATCH; async replication can lose acknowledged writes on failover | `UPDATE … WHERE rev = $n` |
| TTL | per bucket; per message from 2.11 (ADR-43, counted from that write) | per key | none native |
| Watch | native (consumer on `$KV.<bucket>.>`); used for registry liveness (REG-5) | keyspace notifications (lossy) | LISTEN/NOTIFY |
| Value size | ≤ `max_payload`; 768 KiB record fits under 1 MB | large | large |

**Stale direct reads outside a CAS.** Three places read and may act without a CAS; each owner must show that a stale read leads to a CAS conflict or a retry, never to a second external write:
1. the `done.<cmd_id>` lookup before an effector write (EFC-6, PRIM; also `sent.<cmd_id>`, which is safe only because it is created by `Create`);
2. registry liveness read at CEL-evaluation and REG-6 resolution time (REG-5), and the live-instance count N used by limiter degraded mode (RLM-10);
3. the limiter read before acquire (RLM-3) — safe as written, because the write is revision-conditioned; a stale read costs one extra round trip.
The `store.get` core target (REG-14) returns value + revision and inherits the same property.

Verdict: NATS KV fits; its CAS is stronger than Redis under failover. Redis pays off from A11. PostgreSQL as a KV only together with §5.3.

### 5.3 Database and queries: KV plus listings vs PostgreSQL

Reconciliation (RCN-1) and registry reads are paged prefix scans (`store.scan`, ≤ 500 per page, REG-14). Link records stay at `link.<H>` in the data bucket, with no TTL and no idle expiry (STR-7); tickets at `ticket.<issue>` (LNM-7) and ticket records at `tkr.<hash>.<episode>` (TKM-1). Listing cost is driven by the prefix scanned; backup size and per-link `member.<hash>.>` listings are driven by membership.

**Membership retention — the three real options (owner question).** A per-message TTL counts from the write of that message, and member keys are written once, at acceptance (LNK-8, create-or-keep). «N days after close» is therefore not available as a TTL.

| Option | Mechanism | Writes | Consequence |
|---|---|---|---|
| (a) TTL from acceptance | per-message TTL on `member.…` (ADR-43; needs `AllowMsgTTL` on the data bucket, 2.11+) | none extra | membership of a link open longer than N days disappears **while the link is still open**; v1 code during the rollback window sees fewer members |
| (b) compaction at close | at close, one CAS on `link.<H>` adds a member summary; then one delete per member key of the episode | 1 CAS + k deletes per closed episode | LNK-8 changes (keys become deletable); allowed only after MIG-7, since MIG-1 forbids deleting v1 keys before cleanup |
| (c) keep forever | none | none | +1.3–3.9 × 10^6 keys and +0.3–1.3 GiB per year; 10^6 keys within 3–12 months; data bucket `max_bytes` 4 GiB ≈ 3 years |

**Decided (edition 2, Q-2906…Q-2908): (a) and (b) together.** TTL 120 d from write on `member.*` (STR-8), and compaction of closed episodes into `memberc.` after MIG-7 and the 7-day window (STR-9, LNM-16). Option (c) is not used. Closed `link.<H>` and `tkr.` records are few (≤ 1 per alert group episode) and are kept without expiry (LNM-1, TKM-1, STR-7).

The real gap is the *ad-hoc* question ("сколько тикетов по сервису X за месяц", "какие линки открыты > 7 д", joins, history). KV with history 1 and 7 d TTLs cannot answer it.

**Residual case in `aegis_effects`.** Under EFC-6 an effector that finds `sent.<cmd_id>` reconciles within its two reconcile deliveries (EFC-5); SCH-6 finishes a command whose deliveries ran out. A `sent` key without `done` survives only if both paths fail; the 7 d TTL then erases the trace. Reported, not designed here.

**PostgreSQL projection, if wanted (owner question on reports).** Sources: (a) `AEGIS` for events and (b) KV watches on the data bucket, `aegis_proc`, `aegis_effects` for state — or, instead of (b), a domain event for every state change (a change to EFR/OBX). Rebuild is limited to `AEGIS` retention (30 d; with discard new a full stream rejects new publishes instead of dropping old messages, IF-14) and current KV values.

Verdict: stay on KV. Add the projection when reports are requested, history beyond 7 d is needed, or listings exceed 10^6 keys or 10 s per pass.

### 5.4 Objects: NATS Object Store vs MinIO / S3

| Criterion | NATS Object Store | MinIO / S3 |
|---|---|---|
| Model | chunked on a stream (128 KiB chunks); TTL per bucket | buckets, lifecycle, EC, presigned URLs |
| Fits | small to medium blobs, GB-scale total | TB–PB, external access |
| Ops | none extra | extra stateful cluster (≥ 4 drives for EC) |

Our use: PNG ≤ 5 MiB, ~100 renders/day (A6), 7 d → 0.14–0.5 GiB per node, cap 2 GiB. `objects.put` (REG-14) is the only writer; reconciliation reports (RCN-7) are among its objects. Verdict: Object Store fits. MinIO/S3 pays off at ≥ 50–100 GiB retained, objects ≥ 100 MiB, retention ≥ 90 d, or render URLs reachable from YouTrack (an enrichment design input, §7).

### 5.5 Rate limiter: the RLM design vs a lease-held limiter vs Redis

The design evaluated is RLM-1…RLM-12: one token-bucket record `rl.<limiter key>` per key in `aegis_rate` (RLM-2; MaxAge 24 h, RLM-12: a block lasts at most 1 h, RLM-7, so expiry never ends a pause early), acquire = read + revision-conditioned update (RLM-3) with reservation for deferrals; writers' wall clocks corrected by skew measured on the instance's own writes against `entry.Created` (RLM-4 — the single writer-clock exception allowed by REG-13); hold / defer / expire (RLM-5) with deferrals outside the attempt count (RLM-6); shared upstream pauses with `pause_group` (RLM-7); waiting signals on `aegis.wait.<caller type>` (RLM-8, RLM-9, EFC-17); degraded local buckets at rate/N (RLM-10); per-key metrics including CAS conflicts (RLM-11).

Load on the hottest keys: `youtrack.write` ≈ 0.041/s today, 0.12/s at ×3 (§4.1, before `yt_repeat` merging); `grafana.render_panel` ≈ 100/day. Instances per key ≤ `replicas_max` (REG-3, default 3).

> **Future Telegram change (TODO, not part of this change).** A Telegram effector would add `telegram.global` (≤ 25/s at storm) and `telegram.chat.<c>` (≤ 1/s) keys; at 25/s × 2–5 ms with ≤ 3 writers that is ≈ 5–13% busy and ≈ 5–15% CAS conflicts on `telegram.global`, still within the RLM design, with the lease-held limiter as fallback. These numbers are kept only for that change.

| Aspect | RLM design (KV CAS) | Lease-held limiter (alternative) | Redis non-HA |
|---|---|---|---|
| Mechanism | every instance reads and CAS-writes `rl.<key>` per acquire | one holder per effector target elected by a lease in `aegis_locks` (pattern of the SCH scheduler lease); in-memory buckets; `block_until` persisted only on 429 / `Retry-After`; other instances acquire from the holder by request-reply, or the holder runs the sends | atomic Lua per acquire |
| Store ops per acquire | 1 read + 1 R3 write (+1 round trip per stale read or conflict) | 0 KV ops; 1 request-reply for non-holders | 1 Redis call |
| Contention at our rates | ≤ 3 writers; at 25/s × 2–5 ms ≈ 5–13% busy at 0.12/s × 2–5 ms ≈ 0.1% busy → conflicts negligible on `youtrack.write` and `grafana.render_panel` | none | none |
| Time base | writer clocks with measured skew (RLM-4, REG-13 exception); residual error after smoothing ≈ tens of ms ≈ 0.03 token on a 1/s key | holder's monotonic clock; no exception to REG-13 needed | one server clock |
| Failure | CAS never over-grants; store unavailable → RLM-10 local rate/N | holder loss: up to lease TTL (≤ 60 s) without a holder → RLM-10-like local mode; tokens reset to burst on takeover (soft over-grant ≤ burst) | pod loss resets state; second system |
| New interfaces | none beyond RLM | acquire request-reply subject and holder lease key `rl-holder.<target>` (would extend the IF-14 `aegis_locks` prefixes) | Redis client, config, ops |
| Ops | none extra | none extra | 1 pod |

Verdict: **the RLM design is adequate** for our rates and needs no new system; its cost is the REG-13 clock exception and one R3 write per acquire. The lease-held limiter is the cheaper NATS-native fallback, worth switching to if RLM-11 CAS-conflict metrics on `youtrack.write` exceed 20–30% (A12, P-17) or if the clock exception causes incidents. Redis is not worth it below 100–200 acquires/s per key (A12): headroom ≥ ×1,000 on `youtrack.write`. Waiting signals add ≤ 4 stream messages per waiting command (RLM-9 `seq` 1…4), only on waits > 2 s, so they do not change §4.5.

### 5.6 Consumer in-flight limit (the bottleneck before any replacement)

Two facts:
1. **`MaxAckPending` is per consumer, not per instance.** Several host instances fetching from one shared durable with `MaxAckPending` 1 still have exactly one message in flight in total; adding hosts adds availability, not throughput.
2. **v1 is correct partly because of serial delivery.** v1 has no CAS (internal/natsx/store.go:26-56); two concurrent deliveries for one alert identity could both open a link. Raising `MaxAckPending` is safe only together with revision CAS on the link record and per-key ordering or per-link serialisation.

What the v2 designs do: process consumers `proc-<type>` use consumer-wide `MaxAckPending` = `max_in_flight` (default 32, EFR-19), stage `stage-ingest` 32 (ING-9), effectors `max_in_flight` (EFC-5); correctness moves to revision CAS on `aegis_proc` (STR-1) and on `link.*`/`ticket.*` (STR-6); the episode under concurrent delivery is the `event.seq` of the committing transition (LNM-3). v1 procedure consumers keep `MaxAckPending` 1 until MIG-7. With A9 (5–20 ms), one slot gives 50–200 msgs/s; 32 slots give ≥ ×10 headroom over the 8–50/s module storm peak, bounded instead by CAS conflicts on one hot link during a storm of one alert group (P-17). If a deployment keeps 1, the backlog during the storm peak is minutes; an owner question decides.

## 6. HA and operations

- **Cluster:** 3 NATS nodes, **R3 for every stream and bucket**, including records and blobs (decided: R3 does not change per-node sizing, because one replica lands on every node). Each asset is its own RAFT group, quorum 2/3. Anti-affinity across k8s nodes; one zone (decided, Q-2919, STR-4). 5 nodes only to survive two losses.
- **Disk:** per-node ≈ S (§4.5); limits `max_bytes` per bucket and `max_file_store` 20 GiB per server; PVC ≥ 30 GiB.
- **Backups:** out of scope for aegis (edition 2). NATS backup/restore belongs to the NATS platform component, ticket SRE-1258; MIG-3 step 1 only records its state. R3 is not a backup.
- **Monitoring:** `/varz`, `/jsz`; stream and bucket bytes vs `max_bytes`; consumer pending and ack-pending; RAFT leader changes; redeliveries; MAX_DELIVERIES advisories; data-bucket key counts by prefix; CAS conflicts (RLM-11 and runtime metrics).
- **Upgrade:** rolling restart keeps quorum. Per-message TTL needs 2.11 (today `aegis-nats` 2.11.4; the platform instance runs chart `nats` 2.15.3).

### 6.1 The move to the platform NATS instance is a migration step

Today: the `aegis-nats` release (helm-unified, NATS 2.11.4), one node, R1, one 5 GiB PVC on `dell-sre-ld5`. Owner decisions in SRE-1258 (`questions.md` B-16) replace the earlier plan of scaling that StatefulSet in place: NATS leaves the aegis Helm release and becomes the instance `nats-aegis` of the platform component `sre/k8s platform/13.nats` (upstream chart `nats` 2.15.3, `nats://nats.nats-aegis.svc:4222`), 3 nodes, R3, PVC 30 GiB on `dell-sre-ld5`, `max_file_store` 20 GiB; the platform values own every stream and bucket setting of §4.5, and `aegis provision` sets none. Before v2 hosts start, the rollout needs, in order (MIG-3 steps 1–5): (1) record the platform backup state of SRE-1258 (daily, every stream of the account, 30 days in S3; aegis takes no backup of its own); (2) the platform instance is up without aegis streams in its values, and `max_payload` (1 MiB at start) is raised in those values if ING-7 needs it; (3) stop the v1 core, back up `AEGIS`, `KV_aegis`, `KV_aegis_records` from `aegis-nats` with `--consumers`, restore them into the account `AEGIS`, compare the counts, declare them in the platform values with R3 and the §4.5 limits, switch the core's `nats.url`, start it, then remove `aegis-nats` and its PVC; (4) declare the v2 buckets in the values, and per-message TTL on the data bucket after probe P-30; (5) provision: consumers only, then confirm v1 still runs (IF-14 treats a replicas difference as a warning; v1 `ensure.go:82` compares MaxAge, see §10).

**Ops cost of an extra system:**

| Extra system | Stateful pods | New skills / runbooks | Rough cost |
|---|---|---|---|
| Kafka (KRaft) | 3 brokers (+ controllers) | partitions, groups, offsets, DLQ | high |
| Redis HA | 3 (Sentinel) or 6 (Cluster) | failover semantics, persistence | medium |
| Redis non-HA (limiter only) | 1 | small | low |
| PostgreSQL HA | 2–3 | migrations, vacuum, PITR | medium–high |
| PostgreSQL projection, R1 | 1 | migrations; rebuild within retention | low–medium |
| MinIO | ≥ 4 drives/pods | lifecycle, IAM | medium |

## 7. Threshold table

Headroom = threshold ÷ expected v2 value. Figures rest on assumptions A0–A13 (§4.4); throughput headroom is stated as a floor because A9–A12 are unsourced.

| Role | Replacement / action | Worth it at (any of) | Current | Expected v2 | Headroom |
|---|---|---|---|---|---|
| Queue | Kafka | sustained ≥ 10,000 msgs/s (A10); retention ≥ 1 TB or months; many consumer teams / CDC | 0.08 msg/s, ≈ 2 per webhook (D1); 16 MiB | 0.25–0.9 msg/s model, 1–3 envelope; 100–300/s peak | **≥ ×1,000 avg; ≥ ×30 peak** |
| Queue | in-flight per consumer (no replacement) | storm peak > slots × 50–200 msgs/s (A9), or backlog above the owner's limit | `MaxAckPending` 1 (bus.go:65) | 32 per consumer (EFR-19); 8–50/s module peak | ≥ ×10 with 32; ×1–4 if kept at 1 |
| KV / state & CAS | Redis | ≥ 10,000 ops/s or sub-ms budget (A11); conflicts ≥ 20–30% (A12) | < 1 op/s; no CAS | 2–5 ops/s incl. heartbeats | ≥ ×1,000 |
| KV / state & CAS | PostgreSQL | multi-key atomic transactions; > 10^7 keys | 1 key per CAS | 1 key per CAS | design-dependent |
| DB / queries: membership | option (b) after MIG-7, or projection | > 10^6 keys, or pass > 10 s | ~6–8 × 10^4 (A7; P-16) | +1.3–3.9 × 10^6/year if kept (owner question) | **reached in 3–12 months** |
| DB / queries: links | same | same | unknown (P-16) | ≤ 1 per alert group episode | large |
| DB / queries: tickets | same | same | 3/day | ~10/day → ~3,700 `ticket.<issue>` keys/year | ×270/year |
| DB / queries: reports | PostgreSQL projection | ad-hoc reports or joins; history > 7 d | none | depends on the owner question on reports | **0 if the owner wants reports** |
| Objects | MinIO / S3 | ≥ 50–100 GiB retained; object ≥ 100 MiB; retention ≥ 90 d | 0 | 0.14–0.5 GiB (A6) | ×100–700 |
| Objects: input row | MinIO / S3 | render URLs must be reachable from YouTrack (enrichment design input; default: uploaded as attachments) | — | attachments | not triggered by default |
| Rate limiter | lease-held limiter (§5.5) | CAS conflicts > 20–30% on a key (RLM-11, P-17) | — | negligible on `youtrack.write` | ≥ ×100 |
| Rate limiter | Redis (non-HA suffices) | > 100–200 acquires/s per key, or budget < 1 ms (A12) | — | 0.04–0.12/s `youtrack.write` | ≥ ×1,000 YouTrack |
| HA | 5-node cluster | owner requires surviving 2 node losses (owner question) | 1 node | 3 nodes, R3 | owner decision |
| Disk (sizing) | PVC + `max_bytes` | per-node S > 50% of PVC | ~135 MiB on 5 GiB | 1.4–7.6 GiB year 1 (MaxAge 30 d) | **×0.3–1.8 on 5 GiB: near-term**; ×2–10 on 30 GiB |

## 8. Recommendation

1. **Keep NATS for queue, KV/state, CAS, objects and the limiter**, on a 3-node R3 cluster.
2. **Add no new storage system in v2**, unless the owner answers the question on reports with yes — then a PostgreSQL read projection (§5.3) — or a managed S3 becomes available and render URLs become an enrichment requirement.
3. **Size for the near-term limits:** PVC ≥ 30 GiB, `max_file_store` 20 GiB and `max_bytes` on every bucket and stream (§4.5) in the platform values as part of the move to `nats-aegis` (§6.1); a membership decision (owner question); `MaxAckPending` above 1 only with CAS (§5.6).
4. **Keep a migration cheap:** the store adapter boundary and versioned envelope (ING-3 `v`, EFC-17) already exist in the designs; keep NATS types inside the store/bus packages.
5. **Revisit triggers:** any threshold row reaching 10% of its threshold; reports requested; storm peaks > 1,000 msgs/s (P-5); blobs > 5 GiB; a RAFT incident with data loss; CAS conflicts > 20% on a limiter key; a managed MinIO/PostgreSQL/Kafka service becoming available.

## 9. Risks

- **Disk on a 5 GiB PVC:** year-1 S exceeds 50% at the high end. A full JetStream rejects publishes, so ingress answers `503` (ING-5).
- **`AEGIS` reaching `max_bytes`**: the stream uses discard policy new (IF-14), so a full stream rejects the publish instead of dropping the oldest messages; no unacknowledged message (including a hook not yet ingested) is lost silently. Ingress answers `503` and the sender retries (ING-5), so intake stalls until consumers catch up or MaxAge frees space. Alert on stream bytes > 70 % of `max_bytes` and on consumer pending age.
- **Membership growth** without a decision (§5.3).
- **Storm backlog** if an in-flight limit stays at 1 (§5.6).
- **Body size:** at the 1 MB `max_payload` default, bodies of 1–4 MiB that v1 accepted get `413` (ING-7).
- **Estimates** rest on one sample (A0), one stream delta (D1) and assumptions A1–A13.
- **Stale direct reads** acted on without a CAS (§5.2).
- **RAFT behaviour:** higher write latency than R1; seconds of unavailability on leader election; 2 of 3 nodes lost = no writes.
- **Limiter clock exception** (RLM-4): bounded by skew measurement, monitored by RLM-11 skew gauge.
- **Untested restore** (the platform's restore drill, SRE-1258); the `aegis-nats` storage-class drift ends with that release's removal in the move to `nats-aegis` (§6.1).

## 10. Assumptions about other packages (by requirement id)

Where a design differs, the evaluation holds as long as the shape (point access, single-key CAS, at-least-once with dedup) holds. Nothing here designs another package's part.

### Runtime, storage, registry, ingress, migration
- `AEGIS` on `aegis.>`, R3 (STR-4); duplicate window `nats.duplicate_window` default 10 min and ≥ `ingress.dedup_window` (IF-7)
- Ingress subjects, envelope with body, message id `in:<dedup_key>` (ING-3, ING-4); `max_body` ≤ `max_payload` − 16 KiB (ING-7).
- **Registry: heartbeats are KV writes only** (REG-5); liveness by KV watch; nothing heartbeat-related on `aegis.>`.
- `MaxAckPending` is consumer-wide: `max_in_flight` default 32 for process consumers (EFR-19), 32 for `stage-ingest` (ING-9), `max_in_flight` for effectors (EFC-5); raising it is valid only with revision CAS (STR-1, STR-6) and the LNM-3 episode rule; v1 procedure consumers stay at 1 until MIG-7.
- **IF-14:** the inventory of §4.5 with `max_bytes` per bucket and stream, declared in the values of the NATS platform component (SRE-1258; `nats.max_bytes.<store>` in aegis only for creating an absent store), and `max_file_store` per server; `AEGIS` MaxAge 30 d, `max_bytes` 6 GiB, discard new, alert at 70 %; the startup compatibility check expects these limits instead of MaxAge 0 (v1 internal/natsx/ensure.go:82 expects MaxAge 0).
- Data in place (MIG-1) with v1 key names exactly `link.<hash>`, `member.<hash>.<episode>.<record-key>.<alert-index>`, `ticket.<issue>` (LNK-8, LNM-7); `link.<H>` is the record location of the `link` type, no TTL, no idle expiry (STR-7); v2 adds `tkr.<hash>.<episode>` for the ticket type (TKM-1).
- **Migration:** the move to the platform instance `nats-aegis` (backup and restore of the v1 streams, R1 → R3 and the store settings through the platform values) and provisioning without store settings, §6.1, are the first steps of MIG-3.
- Stale direct reads: `done.<cmd_id>` lookup (EFC-6), registry liveness (REG-5, REG-6), `store.get` (REG-14) must lead to a CAS conflict or a retry, never to a second external write (§5.2).
- Reconciliation triggers: `aegis.timer.reconcile_gate` (SCH-9), `aegis.host.started` (HST-6), `aegis.reconcile.request` (RCN-1); scans through `store.scan` (REG-14).

### Domain modules (LNM, TKM, CMD, RCN, CLM)
- Links on `link.<H>` (STR-7, LNM-1), membership per LNK-8, tickets `ticket.<issue>` (LNM-7), ticket records `tkr.<hash>.<episode>` (TKM-1); record location chosen per type (STR-7).
- **Membership retention (LNK-8, owner question):** the three options of §5.3; default keep, compaction at close only after MIG-7.
- Command dedup in `aegis_proc` terminal records ≥ 7 d; no domain module adds a bucket (IF-14).
- Repeat comments through `aggregate` family `yt_repeat` (TKM-7, AGG-2).

### Effectors, limiter, aggregation
- Limiter per RLM-1…RLM-12 in `aegis_rate`, TTL 24 h (RLM-12, §5.5); lease-held alternative recorded for P-17 results; time base per REG-13 (RLM-4 exception only).
- **YouTrack write volume:** ≈ 3,550 comments/day today (≈ 0.041/s, ×3 → 0.12/s) is what `youtrack.write` (RLM-1), the per-issue locks (YTE-12) and `yt_repeat` (AGG-2, TKM-7) must be sized against.
- Waiting signals on `aegis.wait.<caller type>`, ≤ 4 KiB, ≤ 4 per command (RLM-8, RLM-9, EFC-17).
- Aggregation batch identity (AGG-5, non-repeating `inc`): one batch, one `cmd_id`, at most one external write after a crash.
- `aegis_effects` prefixes `done.`, `sent.`, `mark.`, `tgk.`, `defer.`, `pre.`, `cancel.` (IF-14); `MaxDeliver` per EFC-5 and RLM-6.

## 11. Facts to confirm

See probes.md: the external facts with their defaults, and P-1…P-24. Still unmeasured: R3 write latency and throughput on the target hardware (A9–A12; P-17, post-rollout timing), and per-kind message sizes (A13; P-16).
