# Storage Specification

## Purpose

Define persistent record and data-store behaviour exposed to ingestion and procedures.

## Requirements

### Requirement: MOD-5 — Record bucket

Records SHALL be stored in the file-backed KV bucket named by `nats.records_bucket`, with a seven-day TTL.

#### Scenario: Record store is ensured

- **WHEN** the core prepares storage
- **THEN** the configured records bucket SHALL be file-backed and configured with a seven-day TTL

### Requirement: MOD-6 — Immutable records

Record persistence SHALL be create-only. The v2 records adapter SHALL reject `Put` and `Update` with `ErrCreateOnly` and `Delete` with `ErrDeleteNotAllowed` for valid records keys. This policy applies to the stage and to ordered procedures that access the records bucket. A v2 role SHALL reject a configuration that assigns its records bucket to another KV store opened by that role. The platform-managed seven-day expiry in `MOD-5` still applies. An expired record MAY be recreated under its original key from the retained hook as specified in `ING-9`.

#### Scenario: Existing record key

- **WHEN** record creation uses a key that already exists
- **THEN** the operation SHALL report existence and SHALL NOT overwrite the value

#### Scenario: Procedure tries to overwrite a record

- **GIVEN** a v2 record exists at revision R
- **WHEN** an ordered procedure calls `Put` or a store caller calls `Update` at R
- **THEN** the call SHALL return `ErrCreateOnly` and the stored value and revision SHALL remain unchanged

### Requirement: IF-1 — Store-to-bucket mapping

Each logical Store SHALL address exactly one NATS KV bucket.

#### Scenario: Store operation

- **WHEN** a caller uses a Store
- **THEN** the operation SHALL affect only the bucket represented by that Store

### Requirement: IF-2 — Create result contract

`Create` SHALL write only an absent key and SHALL distinguish an existing key from a value rejected for exceeding the server payload limit.

#### Scenario: Create existing key

- **WHEN** `Create` targets an existing key
- **THEN** it SHALL return an error matching `ErrExists` without changing the stored value

#### Scenario: Create oversized value

- **WHEN** NATS rejects the value as larger than the maximum payload
- **THEN** `Create` SHALL return an error matching `ErrTooLarge`

### Requirement: IF-3 — Get result contract

`Get` SHALL return the stored bytes for an existing key and an error matching `ErrNotFound` for an absent key.

#### Scenario: Key is absent

- **WHEN** `Get` reads a key that does not exist
- **THEN** it SHALL return `ErrNotFound`

### Requirement: IF-4 — Key validation

A store operation SHALL return an error matching `ErrInvalidKey` when the key is not valid for NATS KV.

#### Scenario: Invalid key

- **WHEN** a caller supplies an invalid KV key
- **THEN** the Store SHALL reject it before reporting success

### Requirement: IF-5 — Store-call deadline

Each store call SHALL be bounded by a five-second call deadline. A create implementation MAY retry only as permitted by the current NATS operation while remaining bounded by that deadline.

#### Scenario: Store does not answer

- **WHEN** a store operation remains blocked
- **THEN** it SHALL end with its context deadline rather than wait indefinitely

### Requirement: IF-14 — Store compatibility at startup

Change (against the enrichment version): each role ensures only what it uses; adds `aegis_registry`, `aegis_catalog` and `aegis_rate`; IF-14 becomes the single key table: every store with TTL, history, replicas, `max_bytes` and allowed key prefixes, and the `AEGIS` stream with its age and size limits and discard policy; `aegis_effects` holds seven prefixes instead of two; the data bucket now receives link records (`link.`) and ticket records (`tkr.`) from hosts through record locations (`STR-7`); replicas follow `STR-4` (R3 on a three-node cluster in one zone); membership keys carry a per-key TTL of 120 d and are compacted after cutover (`STR-8`, `STR-9`); ingress ensures only the stream; the stream compatibility check expects the stream limits of this table instead of MaxAge 0; the settings of every store are owned by the values of the NATS platform component (SRE-1258), which SHALL declare exactly this table, and aegis sets no setting of an existing store.

The NATS server, the stream and every bucket of this table SHALL be declared and configured in the values of the platform component `sre/k8s platform/13.nats`, instance `nats-aegis` (owner, SRE-1258: «в aegis нужно править k8s значения при необходимости - а вот храним мы их в платформе»): replicas, age, `max_bytes`, discard policy, duplicate window, history, bucket TTLs and per-message TTL. A change of any of them SHALL be made in those values, not in aegis configuration or by an aegis command. aegis roles MAY still create a store that is absent, with the settings of this table; they SHALL NOT change a setting of an existing store, and `aegis provision` (`MIG-3` step 5) SHALL set no store setting.

Startup of each role SHALL ensure the stream and buckets it uses: ingress the stream only (checked, plus read-only consumer info of `stage-ingest`, `ING-9`); hosts the stream (created with `nats.duplicate_window`, `IF-7`), the records and data buckets, `aegis_proc`, `aegis_effects`, `aegis_outbox`, `aegis_timers`, `aegis_locks`, `aegis_registry`, `aegis_catalog` and Object Store `aegis_blobs`; effectors the stream, `aegis_effects`, `aegis_locks`, `aegis_rate` (`RLM-1`, `RLM-12`), `aegis_registry`, `aegis_catalog` and `aegis_blobs`; the shadow `dryrun` effector (`MIG-4`) additionally `aegis_shadow_effects` (settings of `aegis_effects`). The stream, the stores, their settings and the key prefixes each MAY hold SHALL be exactly these (all file storage; replicas per `STR-4` for every row):

| Store | TTL (`max_age`) | History | `max_bytes` (default) | Allowed keys / subjects | Writers |
|---|---|---|---|---|---|
| stream `nats.stream` (`AEGIS`) | 30 d | — | 6 GiB, discard policy **new** | subjects `aegis.>` | ingress, hosts, effectors (publishers of the event-bus subjects) |
| data bucket `nats.kv_bucket` | none (bucket); per-key TTL `nats.member_ttl` (120 d) on `member.` and `memberc.` keys only (`STR-8`); the bucket's stream SHALL allow per-message TTL (`STR-8`, set by the platform values in `MIG-3` step 4) | 1 | 4 GiB | `link.<hash>` (record location of the link type, `LNM-1`, `STR-7`), `member.<hash>.<episode>.<record-key>.<alert-index>` (`LNK-8`, `LNM-5`, TTL `STR-8`), `memberc.<hash>.<episode>` (compacted membership, `STR-9`), `ticket.<issue>` (ticket index `{link, links}`, `LNM-7`, `LNM-14`), `tkr.<hash>.<episode>` (record location of the ticket type, `TKM-1`, `STR-7`), `ingest.<consumer>.<record-key>.<alert-index>` (fan-out journal, `MOD-20`) | hosts (record locations `STR-7`, side writes and ingest); v1 (`link.`, `member.`, `ticket.`) until `MIG-7` |
| records bucket `nats.records_bucket` | 7 d | 1 | 1 GiB | record keys of `STR-*` v1 | hosts (`ingest` stage) |
| `aegis_proc` | 7 d | 1 | 2 GiB | `proc.<type>.<pid>` process records of types without a record location, including aggregators (`AGG-2`), closure records (`CLM-1`) and command dedup records (`CMD-2`); terminal records live until this TTL | hosts |
| `aegis_effects` | 7 d | 1 | 1 GiB | `done.<cmd_id>`, `sent.<cmd_id>` (`EFC-6`, `PRIM-17`), `mark.<h>` (`YTE-7`), `defer.<cmd_id>` (`RLM-6`), `pre.<cmd_id>` (`YTE-9`), `cancel.<cmd_id>` (`EFR-18`), `bridge.<cmd_id>.<n>` (`SCH-6`) | effectors; hosts `cancel.`, advisory bridge markers, and the `sent.`/`done.` keys of core targets (`REG-14`) |
| `aegis_outbox` | 7 d | 1 | 256 MiB | `<kind>.<id>` (`OBX-1`) | hosts |
| `aegis_timers` | none | 1 | 64 MiB | `t.<timer_id>` (`SCH-1`), `cron.<type>.<name>` (`SCH-9`) | hosts |
| `aegis_locks` | 60 s | 1 | 16 MiB | `scheduler` (`SCH-2`), `outbox-sweep` (`OBX-5`), `yt.<issue>` and `ytc.<sha256(marker)[0:40]>` (`YTE-12`) | hosts (`scheduler`, `outbox-sweep`); YouTrack effector (`yt.`, `ytc.`) |
| `aegis_rate` | 24 h | 1 | 16 MiB | `rl.<limiter key>` (`RLM-1`, `RLM-2`, `RLM-7`, `RLM-12`) | effectors |
| `aegis_registry` | 120 s | 1 | 16 MiB | `eff.<target>.<instance>`, `mod.<type>.<instance>` (`REG-1`) | hosts, effectors |
| `aegis_catalog` | none | 5 | 16 MiB | `manifest.<target>` (including core-target manifests, `REG-14`), `module.<type>`, `reg.<target>.<process type>` (`REG-1`, `EFC-15`), `halt.<type>` (group-failure counter and halt flag, `EFR-29`) | hosts, effectors; operator tool `aegis module resume` (`halt.`) |
| Object Store `aegis_blobs` | 7 d | — | 2 GiB | blob objects (`EFC-7`), `<caller type>/<name>` of `objects.put` (`REG-14`), including reconciliation reports (`RCN-7`) | effectors; hosts through `objects.put` |
| `aegis_shadow_effects` and `host.shadow.buckets` (`MIG-4`) | as the store they shadow | as shadowed | `aegis_shadow_effects` 1 GiB; others as shadowed | as shadowed | shadow roles only; deleted at `MIG-7` |

No other bucket SHALL be created; the domain modules add no bucket of their own (command dedup uses `aegis_proc`, `CMD-2`). A write of a key outside its row's prefixes SHALL be a programming error rejected by the store layer. The `max_bytes` values are defaults sized by the capacity model (attached storage evaluation); the aegis configuration keys `nats.max_bytes.<store>` (for the stream `nats.max_bytes.stream`) SHALL equal the platform values and are used only when an aegis role creates an absent store; their sum (about 17.5 GiB) is the basis of the per-server `max_file_store` of 20 GiB and the PVC of 30 GiB per node of the platform instance (`MIG-3` step 2). Retention SHALL be: the stream 30 d (at most 6 GiB, discard new); service data — process records (`aegis_proc`), effector marks (`aegis_effects`), hook records (records bucket) and blobs (`aegis_blobs`) — 7 d; membership 120 d per key plus compaction (`STR-8`, `STR-9`); link and ticket records (`STR-7`) without expiry. aegis SHALL NOT own backup and restore of the stream or buckets: they belong to the NATS platform component (SRE-1258, out of this change: a daily backup of every stream of the account, `KV_*` and `OBJ_*` included, kept 30 days in S3, restore by a KB article). The `aegis_rate` TTL of 24 h is the limiter's (`RLM-12`): a block lasts at most 1 h (`RLM-7`), so expiry never ends a pause early; the TTLs of the `aegis_effects` prefixes are those of the effector and rate-limit requirements.

The stream SHALL use discard policy **new**: when the stream reaches `max_bytes`, a publish SHALL be rejected rather than the oldest message being dropped, so that no unacknowledged message (including a hook not yet ingested) is lost silently; ingress SHALL answer such a rejected publication `503` and the sender SHALL retry (`ING-5`). Stream bytes above 70 % of `max_bytes` SHALL raise an alert; the fill ratio is an aegis saturation metric (observability capability), and the alert rule ships with the deployment. NATS server metrics are not aegis metrics (SRE-1258). The stream compatibility check at startup SHALL expect MaxAge 30 d, the configured `max_bytes` and discard new instead of MaxAge 0; the platform values apply these limits to the restored v1 stream (`MIG-3` step 3).

For `MOD-20`, the host SHALL require limits retention and leader reads on the event stream and SHALL refuse to publish if per-subject eviction, message TTLs, rollups or subject transforms are enabled. The data bucket SHALL have limits retention and discard new so that capacity pressure cannot evict `ingest.` entries. Pending and confirmed entries SHALL have no automatic TTL, including after the seven-day hook record TTL. The journal and stream evidence SHALL be preserved while the original hook can be delivered, including across a host restart. Recovery from destructive changes or an inconsistent backup requires the stream and journal to be reconciled before resuming the stage.

A pre-existing store whose `max_bytes` differs SHALL produce a warning. Concurrent ensure by several instances SHALL be safe: create-if-absent, then compare. Conflicting hard settings SHALL stop startup. These include storage, subjects, TTL, event-stream discard policy, and data-bucket retention, discard policy and per-message TTL support. Differences in duplicate window, history, `max_bytes` or replicas SHALL be warnings, except that ingress SHALL refuse startup if the actual stream duplicate window differs in either direction from `ingress.dedup_window` (`IF-7`, `ING-5`). Records with a record location never expire (`STR-7`), while per-key TTL is required for membership (`STR-8`).

#### Scenario: Ingress touches no bucket

- **WHEN** an ingress instance starts
- **THEN** it SHALL read stream and consumer info only and create or read no KV bucket

#### Scenario: Mismatched duplicate window

- **GIVEN** `ingress.dedup_window` is 10 min and the actual stream duplicate window is 2 min or 20 min
- **WHEN** ingress starts
- **THEN** startup SHALL fail naming `duplicate_window`

#### Scenario: Matching duplicate window

- **GIVEN** the actual stream duplicate window and `ingress.dedup_window` are equal and all other ingress prerequisites are met
- **WHEN** ingress starts
- **THEN** the duplicate-window check SHALL pass

#### Scenario: Data bucket with a TTL

- **GIVEN** the data bucket exists with `max_age` 7 d
- **WHEN** a host starts
- **THEN** startup SHALL fail naming the data bucket and `TTL`

#### Scenario: Limiter prefix in the effects bucket

- **GIVEN** the YouTrack effector defers a command
- **WHEN** it writes `defer.<cmd_id>`
- **THEN** the write SHALL be accepted in `aegis_effects`, while a write of `rl.<key>` there SHALL be rejected

#### Scenario: Ticket record prefix in the data bucket

- **GIVEN** the ticket type opens a record for hash H in episode 4868
- **WHEN** the runtime writes `tkr.H.4868` in the data bucket
- **THEN** the write SHALL be accepted, while a write of `tkx.H.4868` there SHALL be rejected as outside the row's prefixes

#### Scenario: Limiter pause survives past one hour of idleness

- **GIVEN** `rl.youtrack.write` was last written 90 min ago and `aegis_rate` has TTL 24 h
- **WHEN** an effector reads it
- **THEN** the key SHALL still exist

#### Scenario: Full stream rejects instead of discarding

- **GIVEN** the `AEGIS` stream holds 6 GiB with discard policy new and the `ticket` consumer has unacknowledged messages
- **WHEN** an ingress instance publishes an Alertmanager hook
- **THEN** the publish SHALL be rejected, ingress SHALL answer `503`, no stored message SHALL be removed, and the 70 % alert SHALL already be firing

#### Scenario: Configured stream size

- **GIVEN** the stream is absent and `nats.max_bytes.stream: 8GiB` equals the platform values
- **WHEN** a host creates the stream
- **THEN** the stream SHALL have `max_bytes` 8 GiB, MaxAge 30 d and discard policy new

#### Scenario: Platform values own an existing store

- **GIVEN** the platform values declare `AEGIS` with `max_bytes` 6 GiB and an aegis host is configured with `nats.max_bytes.stream: 8GiB`
- **WHEN** the host starts
- **THEN** it SHALL log the `max_bytes` difference as a warning and SHALL NOT change the stream

#### Scenario: Incompatible existing bucket

- **WHEN** a required existing bucket has an incompatible storage or TTL setting
- **THEN** the startup of the instance that ensures it SHALL fail before that instance reports ready

### Requirement: LNK-16 — Mutable link overwrite

The legacy ordered runtime MAY use Store `Put` for mutable link-state transitions. Native v2 SHALL use revision-conditioned `Update` for changes to an existing link (`STR-6`, `EFR-7`). Immutable records SHALL continue to use create-only persistence.

#### Scenario: Closing a link in native v2

- **WHEN** the link process transitions an existing open link to closed
- **THEN** it SHALL replace that link value using its current revision and SHALL leave the original alert record unchanged

### Requirement: STR-1 — Revision-conditioned update

The Store contract SHALL provide `Update(key, value, revision)` that writes only when the key's latest revision equals `revision` and otherwise returns an error matching `ErrRevision` without changing the value, within the `IF-5` deadline.

#### Scenario: Concurrent writer

- **GIVEN** key K at revision 6
- **WHEN** `Update(K, v, 5)` is called
- **THEN** it SHALL return `ErrRevision` and K SHALL remain at revision 6

### Requirement: STR-2 — Revision-conditioned delete

For stores that permit deletion, `Delete(key, revision)` SHALL remove the key only at that revision and otherwise return `ErrRevision`. The v2 records adapter SHALL reject deletion under `MOD-6` even at the current revision.

#### Scenario: Timer re-armed before delete

- **GIVEN** timer key T was read at revision 3 and rewritten at revision 4
- **WHEN** the scheduler calls `Delete(T, 3)`
- **THEN** the delete SHALL fail with `ErrRevision` and the revision-4 value SHALL remain

### Requirement: STR-3 — Revision on read

`Get` SHALL return the latest revision with the value so a caller can condition a later `Update` or `Delete` on it.

#### Scenario: Read then update

- **GIVEN** key K at revision 9 and no other writer
- **WHEN** a caller reads K and calls `Update(K, v, 9)`
- **THEN** the update SHALL succeed and return revision 10

### Requirement: STR-4 — Replication profile

Configuration key `nats.replicas` (1, 3 or 5; default 3) SHALL set the replica count with which a role creates a stream or bucket that is absent. Production SHALL run on the platform NATS instance `nats-aegis` (`sre/k8s platform/13.nats`, `nats://nats.nats-aegis.svc:4222`): 3 nodes in one zone, each with a PVC of 30 GiB, with R3 for the stream and every bucket and Object Store set by the platform values (`MIG-3` steps 3 and 4); the value 1 is for development only. Multi-zone placement is not required. An existing store with fewer replicas than configured SHALL be reported WARN `replicas below profile` and SHALL NOT be changed by aegis.

#### Scenario: Cluster profile

- **GIVEN** `nats.replicas: 3`
- **WHEN** a host creates `aegis_registry`
- **THEN** the bucket SHALL have 3 replicas

### Requirement: STR-5 — Server timestamp on read

`Get`, watch and list SHALL return, together with value and revision (`STR-3`), the server timestamp of that revision. Every duration or liveness decision that involves more than one instance (registry liveness `REG-5`, lease expiry of `scheduler`, `outbox-sweep`, `SCH-2`, `OBX-5`, lock takeover `YTE-12`, timer due times) SHALL be judged against server time: the server timestamp of a revision, compared with the reader's estimate of server time (latest observed server timestamp plus monotonic time elapsed since). No component SHALL use a time written by another instance inside a value for such a decision; the one exception is the limiter, which corrects writers' wall clocks by the skew measured against server timestamps (`RLM-4`). A holder's own self-fencing MAY use its monotonic clock.

#### Scenario: Skewed writer clock

- **GIVEN** an effector whose clock runs 2 min ahead heartbeats
- **WHEN** a host reads its entry
- **THEN** liveness SHALL be computed from the server timestamp, not from any time inside the value

### Requirement: STR-6 — Revision-conditioned writes on the data bucket

`STR-1` and `STR-2` SHALL be available on the data bucket (`nats.kv_bucket`), so that modules running on several hosts change `link.*` and `tkr.*` (the record locations of `STR-7`) and `ticket.*` only by revision CAS; `member.*` side writes (`LNM-5`) are create-only (`STR-1`).

#### Scenario: Two linking deliveries race

- **GIVEN** two hosts update `link.<h>` read at revision 12
- **WHEN** both call `Update(…, 12)`
- **THEN** one SHALL fail with `ErrRevision`

### Requirement: STR-7 — Record location for process types

A process type MAY declare `record: {bucket: data, key: <template>}` (`EFR-21`), where the template is a literal prefix from the data-bucket row of `IF-14` followed by the process key (`EFR-5`). The defined uses are `link.<H>` for the link process type of the linking module (`LNM-1`) and `tkr.<H>.<E>` for the ticket process type of the ticketing module (`TKM-1`); a further type MAY use a location only after its prefix is added to that row of `IF-14`. The runtime SHALL then read and write that type's process record at that key instead of `proc.<type>.<pid>` in `aegis_proc`, with every write revision-conditioned (`STR-1`, `STR-2`), and the record SHALL have no idle expiry (`idle_timeout: none`, `EFR-21`) and no bucket TTL; link and ticket records are kept without expiry (Q-2906); membership retention is `STR-8` and `STR-9`. For `link.<H>` the stored value SHALL be a superset of the v1 link value: top-level `state` (`open`/`closed`), `ticket` and `episode` SHALL keep the v1 names, types and meaning, and runtime fields (revision bookkeeping, slots, event-id window) SHALL be additional members that v1 code ignores. Because the runtime member `state` (the process state, `EFR-4`) and the v1 member `state` share one name, a type with a location over a v1 key SHALL name its process states with the v1 values only (for the link type `open` and `closed`, `LNM-1`), so the runtime member is the v1 member. A location whose prefix is not allowed for its bucket, or that two types declare, SHALL stop host startup.

#### Scenario: Link record readable by v1

- **GIVEN** the link type of `LNM-1` opens a link for hash H with ticket CBR-12 in episode 4711
- **WHEN** v1 code reads `link.H` from the data bucket
- **THEN** it SHALL decode `state` `open`, `ticket` `CBR-12` and `episode` `4711` and ignore the other members

#### Scenario: No expiry of an open link

- **GIVEN** `link.H` is open with a ticket and receives no alert for 30 days
- **WHEN** the scheduler runs
- **THEN** no idle timer SHALL fire for it and the key SHALL remain

#### Scenario: Ticket record outlives the process bucket horizon

- **GIVEN** the ticket type's record `tkr.H.4868` is open with its ticket and sees no transition
- **WHEN** 8 days pass without a transition
- **THEN** `tkr.H.4868` SHALL still exist in the data bucket and no record of it SHALL exist in `aegis_proc`

#### Scenario: Two types claim one location

- **GIVEN** two process types both declare `record: {bucket: data, key: "tkr.<key>"}`
- **WHEN** a host loads the definitions
- **THEN** host startup SHALL fail naming both types

#### Scenario: Default replicas

- **GIVEN** no `nats.replicas` setting
- **WHEN** a host creates `aegis_outbox`
- **THEN** the bucket SHALL have 3 replicas

### Requirement: STR-8 — Membership key TTL

Every `member.*` and every `memberc.*` key in the data bucket SHALL be created with a per-key TTL of `nats.member_ttl` (default 120 d, from the write; range 30–365 d), applied by the runtime to the `LNM-5` put and the `LNM-16` compaction item (`EFR-4`), never chosen by a transition, using the NATS per-message TTL; no other key of the data bucket SHALL carry a TTL. The platform SHALL enable per-message TTL on the fresh data-bucket stream when creating it. For an installation migrating an existing v1 bucket, `MIG-3` step 4 governs enabling per-message TTL before the first v2 membership write, and `MIG-4` governs shadow data buckets. A host whose data bucket does not allow per-message TTL SHALL fail at startup (`IF-14`) rather than write membership without TTL. An episode open longer than the TTL MAY therefore lose its earliest membership keys; this SHALL be accepted and SHALL NOT be treated as an inconsistency by reconciliation. A v1 `member.*` key written without TTL SHALL be removed only by compaction (`STR-9`).

#### Scenario: Old membership expires

- **GIVEN** `member.H.4711.R.0` was written 121 days ago and the episode is still open
- **WHEN** a host lists the members of H in episode 4711
- **THEN** that key SHALL be absent and `link.H` SHALL be unchanged

#### Scenario: Link keeps no TTL

- **WHEN** the link type writes `link.H`
- **THEN** the key SHALL carry no TTL

#### Scenario: Data bucket without per-message TTL

- **GIVEN** the platform values have not yet allowed per-message TTL on the stream of the data bucket
- **WHEN** a host starts
- **THEN** it SHALL fail at startup and no `member.` key SHALL be written without TTL

### Requirement: STR-9 — Membership compaction of closed episodes

The compacted membership of a closed episode SHALL be one data-bucket key `memberc.<H>.<E>` with value `{link, episode, members, first_seq, last_seq}` (the link id, the episode, the member count and the first and last sequence; no record keys), carrying the per-key TTL `nats.member_ttl` of `STR-8` (120 d from the write, Q-2937). It SHALL be written only by the `compact` pending item (`EFR-4`) of the link close commit of `LNM-16` behind `linking.compact_membership` (create-only, before the deletes of `member.<H>.<E>.*`), which SHALL stay false until `MIG-7` has completed and the 7-day rollback window (`MIG-8`) has passed. No other writer of `memberc.` SHALL exist, except one one-off compaction of all already closed episodes run as part of `MIG-7` with the same key shape, value, TTL and order (create-only `memberc.`, then the deletes).

#### Scenario: Compaction before cleanup is refused

- **GIVEN** `MIG-7` has not completed, so `linking.compact_membership` is false
- **WHEN** episode 4711 of link H closes
- **THEN** all `member.H.4711.*` keys SHALL remain and no `memberc.H.4711` SHALL exist

#### Scenario: Compaction after cleanup

- **GIVEN** `MIG-7` has completed, the rollback window has passed, `linking.compact_membership` is true and episode 4711 of H with 5 members closes
- **WHEN** the close commit's compaction item (`LNM-16`) runs
- **THEN** `memberc.H.4711` SHALL record 5 members with a TTL of `nats.member_ttl` and no `member.H.4711.*` key SHALL remain
