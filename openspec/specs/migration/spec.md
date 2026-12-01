# migration Specification

## Purpose

Define the move from the single v1 `aegis` process to the three v2 roles: what happens to the v1 link data and open links, the rollout order (including the move of the v1 streams and buckets from the `aegis-nats` release to the platform NATS instance `nats-aegis` of SRE-1258), the cutover of consumers without double or lost processing, the equivalence check with three ingress replicas, the controlled production run after cutover, rollback within a 7-day window and cleanup with membership compaction. Backup and restore of NATS are out of this change (SRE-1258).

The supported v2.0.0 profile is a [clean installation](../../../docs/v2/clean-install.md) on isolated, platform-provided empty stores. `aegis provision` checks those stores and prepares the applicable consumers. Normal hosts ensure the remaining native consumers under [`IF-15`](../process-lifecycle/spec.md). Shared storage and process contracts apply to this profile.

The `MIG-*` requirements below describe the historical v1 migration path. Inventory, takeover, replay, v1/v2 equivalence and production verification after cutover, rollback to v1, and migration cleanup are outside the supported v2.0.0 installation contract. The retained legacy tooling is scheduled for review and removal in v2.1. The `MIG-6` test uses a native v2 alert to establish delivery at F + 1 and processing of that alert; processing a historical v1 payload and `MIG-5`/`MIG-9` equivalence remain unverified. [Traceability](../../../docs/v2/traceability.md)

## Requirements

### Requirement: MIG-1 — Data stays in place

The v1 data bucket (`nats.kv_bucket`) with exactly the keys `link.<hash>`, `member.<hash>.<episode>.<record-key>.<alert-index>` (`LNK-8`) and `ticket.<issue>` (ticket index), and the records bucket (`nats.records_bucket`) SHALL be used by v2 in place, with the same key names; migration SHALL copy, rewrite or delete no key. The v2 writers SHALL be: for `link.<hash>`, the link process type of the linking module (`LNM-1`), whose process record has the record location `link.<H>` in the data bucket (`STR-7`), so that the v1 link key is the v2 process record and no separate link copy exists in `aegis_proc`; for `member.*`, the linking module's create-only side write (`LNM-5`); for `ticket.<issue>`, the link process type in the commit that applies the attach signal of the ticket module (`LNM-7`, `TKM-4`). Any v2 write to a v1 key SHALL be revision-conditioned (`STR-1`, `STR-6`). The v2 `link.<hash>` value SHALL be a superset of the v1 value: `state`, `ticket` and `episode` SHALL keep the v1 names, types and meaning, and the `member.*` and `ticket.<issue>` values SHALL keep the v1 formats, so that v1 code reads every such key written by v2 until `MIG-7` completes. A v1 link key read by v2 for the first time (no runtime members) SHALL be taken as a link record in its v1 state, without a rewrite until the next transition.

#### Scenario: Link unchanged by migration

- **GIVEN** `link.<h>` = `{"state":"open","ticket":"CBR-12","episode":"4711"}` before cutover
- **WHEN** the migration completes
- **THEN** the key SHALL hold the same value and revision until a v2 module changes it

#### Scenario: v2 repeat on a v1 link

- **GIVEN** `link.<h>` = `{"state":"open","ticket":"CBR-12","episode":"4711"}` written by v1
- **WHEN** after cutover a firing alert for the same hash with record key R arrives as alert index 0
- **THEN** the link process type SHALL update `link.<h>` by revision CAS keeping `state` `open`, `ticket` `CBR-12` and `episode` `4711`, and SHALL create `member.<h>.4711.R.0`

### Requirement: MIG-2 — Inventory before cutover

Before cutover the operator SHALL run the read-only `aegis migrate inventory`, which reads the data bucket and writes a JSON report to stdout with counts of links by state, links with a ticket and no `ticket.<issue>` index, index entries whose link is missing or names another ticket, open links without ticket, and the v1 consumers' ack floor and pending counts. It SHALL write nothing to NATS. A non-empty inconsistency list SHALL NOT block cutover; it is the baseline for the reconciliation module's first report.

#### Scenario: Index without link

- **GIVEN** `ticket.CBR-9` names `link.<h>` which does not exist
- **WHEN** inventory runs
- **THEN** the report SHALL list `CBR-9` under `index_without_link` and NATS SHALL be unchanged

### Requirement: MIG-3 — Rollout order

The rollout SHALL proceed as one ordered list; each step SHALL be reversible before the next starts, and a step SHALL start only when the previous one is confirmed:

1. **Platform readiness.** Record in the rollout record the state of NATS backup and restore of the platform instance `nats-aegis`, read from SRE-1258 (a daily CronJob of the platform component, `0 2 * * *` UTC, every stream of the account including `KV_*` and `OBJ_*` with `--consumers`, `SHA256SUMS` and a manifest, to `s3://ak8seu51-nats-backups/ak8seu51/nats-aegis/<UTC>/`, kept 30 days; restore by a KB article). aegis SHALL NOT perform or require a backup step of its own.
2. **Platform NATS instance.** The NATS cluster for aegis SHALL be the instance `nats-aegis` of the platform component `sre/k8s platform/13.nats` (upstream chart `nats` 2.15.3, release `nats`, namespace `nats-aegis`, address `nats://nats.nats-aegis.svc:4222`), not a release of aegis: 3 nodes in one zone on different Kubernetes nodes, PVC 30 GiB per node on `dell-sre-ld5`, `max_file_store` 20 GiB (the sum of the `max_bytes` defaults of `IF-14` plus headroom), accounts `SYS` (user `sys`) and `AEGIS` (users `core` and `probe` with the passwords of `aegis-nats` carried over as they are, plus the platform's `backup` user). Its values SHALL NOT yet declare the aegis streams and buckets, so that step 3 can restore them. In the same step the platform's `max_payload` SHALL be read: it is 1 MiB until the platform values raise it; it SHALL be raised there to at least 4 MiB + 16 KiB, or the reduced body limit of `ING-7` SHALL be accepted and recorded in the rollout record.
3. **Data move**, in this order: stop the v1 core; `nats stream backup --consumers` the `AEGIS` stream and the streams of both v1 buckets (`KV_<nats.kv_bucket>`, `KV_<nats.records_bucket>`) from `aegis-nats`; restore them into the account `AEGIS` of `nats-aegis`; compare messages, last sequence and consumers of every restored stream with the backup; declare these three streams in the values of the platform component with replicas 3 (`STR-4`) and their `IF-14` settings (age, `max_bytes`, discard policy, duplicate window `nats.duplicate_window` of `IF-7`, history, bucket TTLs; not yet per-message TTL) and wait until every peer is current; set the v1 core `nats.url` to `nats://nats.nats-aegis.svc:4222` and start it; confirm that v1 runs. Only then remove the `aegis-nats` release and its PVC. If any count differs, the core SHALL NOT be started on the new address and the step SHALL be rolled back by starting the core on `aegis-nats` again.
4. **Remaining store configuration through the platform values.** Declare the v2 rows of `IF-14` (`aegis_proc`, `aegis_effects`, `aegis_outbox`, `aegis_timers`, `aegis_locks`, `aegis_rate`, `aegis_registry`, `aegis_catalog`, `aegis_blobs`) in the platform values with replicas 3 and exactly their `IF-14` settings, and let the platform create them. Per-message TTL on the stream of the v1 data bucket (`STR-8`) SHALL be declared only after probe P-30 has passed on a copy of that bucket on the platform server version (the setting cannot be withdrawn, so the step is confirmed only when v1's own ensure check is shown to accept it). Confirm that v1 still runs. The 70 % stream alert ships with the aegis deployment (`IF-14`).
5. **Provision.** `aegis provision` (idempotent, run with the host configuration) SHALL NOT set limits, replicas, TTL or any other store setting: it checks every store against the hard requirements of `IF-14` and creates `stage-ingest` and every `proc-<type>` consumer of the loaded definitions that does not take over a v1 subject (those are created at cutover, `MIG-6`), so that no consumer is missing when its first message is published. The Alertmanager route intervals SHALL be read and `ingress.dedup_window` set under `ING-12`. No v2 membership write (shadow or production) SHALL happen before steps 4 and 5 are confirmed.
6. **Effectors.** Effector Deployments start and register manifests (`REG-3`); nothing calls them yet. Every effector target SHALL be running and registered before any host that calls it starts, in shadow or in production.
7. **Shadow.** The shadow ingress, the `dryrun` effector and hosts in shadow mode start (`MIG-4`).
8. **Replay.** The equivalence check with three ingress replicas runs and passes (`MIG-5`).
9. **Cutover** (`MIG-6`): v2 consumers that take over v1 subjects are created at the v1 ack floor; the ingress Deployment with three replicas takes the Service; v1 stops.
10. **Controlled production run** (`MIG-9`), then observation for 7 days with rollback possible (`MIG-8`).
11. **Cleanup** (`MIG-7`), including the one-off membership compaction (`STR-9`).

#### Scenario: Effectors before hosts

- **WHEN** step 7 or step 9 starts
- **THEN** every effector target used by an enabled type SHALL resolve `available`

#### Scenario: Default max_payload at cutover

- **GIVEN** production NATS still has `max_payload` 1 MB and nobody recorded acceptance of the reduced body limit
- **WHEN** step 9 is about to start
- **THEN** the rollout SHALL NOT proceed to cutover

#### Scenario: Provision before the data move

- **GIVEN** the v1 core still uses the one-node `aegis-nats` release
- **WHEN** the operator tries to run step 5
- **THEN** the rollout SHALL NOT proceed, because steps 2 to 4 (platform instance `nats-aegis`, data move, store configuration through the platform values) are not confirmed

#### Scenario: Provision sets no store limits

- **GIVEN** the platform values declare the `AEGIS` stream with `max_bytes` 6 GiB
- **WHEN** `aegis provision` runs
- **THEN** it SHALL change no stream or bucket setting and SHALL only check the stores and create the missing consumers

#### Scenario: Per-message TTL before the first membership write

- **GIVEN** probe P-30 has not been read, or the platform values do not yet allow per-message TTL on the data bucket's stream
- **WHEN** step 7 (shadow) is about to start
- **THEN** the rollout SHALL NOT proceed, because no v2 membership write may happen without the `STR-8` TTL

#### Scenario: Restore before the platform declares the streams

- **GIVEN** the platform values of `nats-aegis` already declare the `AEGIS` stream, so the platform has created it empty
- **WHEN** step 3 is about to restore `AEGIS`
- **THEN** the restore SHALL NOT proceed into the existing stream; the declaration SHALL be removed and the empty stream deleted first, and the streams SHALL be declared only after their restore and count check in step 3

#### Scenario: Counts differ after the restore

- **GIVEN** the restored `AEGIS` stream on `nats-aegis` has fewer messages than the backup taken from `aegis-nats`
- **WHEN** step 3 compares the counts
- **THEN** the v1 core SHALL NOT be started on `nats://nats.nats-aegis.svc:4222`, it SHALL be started on `aegis-nats` again, and `aegis-nats` SHALL NOT be removed

### Requirement: MIG-4 — Shadow hosts

Before cutover v1 serves HTTP itself and nothing publishes `aegis.in.>`, so shadow input SHALL come from a shadow ingress Deployment (`ingress.subject_prefix: aegis.shadow.`) receiving a mirror of the production Kubernetes Ingress traffic and publishing `aegis.shadow.in.<source>.<type>`. A host started with `host.mode: shadow` SHALL rewrite every subject its loaded definitions declare (start, signal, call, result, waiting, timer and emitted subjects) by inserting the `aegis.shadow.` prefix (`HST-9`); definitions SHALL NOT carry the prefix and SHALL be loaded unchanged in both modes. It SHALL use durable consumers named `shadow-<type>` and `shadow-stage-ingest`, SHALL use the bucket names given under `host.shadow.buckets` (defaults: v1 bucket names suffixed `_shadow`, seeded once by `aegis migrate seed-shadow` as a copy of the data bucket), SHALL consume and publish only subjects under `aegis.shadow.` (its own `ingest` stage produces `aegis.shadow.alert`; v1's `aegis.alert` SHALL NOT be consumed), and SHALL resolve targets against the production registry read-only. Its commands, on `aegis.shadow.cmd.<target>.<op>`, SHALL be consumed by a `dryrun` effector Deployment (`--roles effector:dryrun`, the one documented exception to the one-target rule of `EFC-16`; it registers no manifest), which records each command in `aegis_shadow_effects` (`IF-14`) and answers on `aegis.shadow.res.<caller type>` with the output fixture configured per operation (for `create_issue`: issue id `SHADOW-<n>`). Shadow ingress, hosts and the dry-run effector SHALL make no external call and SHALL write no production key.

#### Scenario: Shadow ticket creation

- **GIVEN** a mirrored Alertmanager hook reached v1 and the shadow ingress, and a shadow host processes the resulting `aegis.shadow.alert`
- **WHEN** the shadow ticket module calls `youtrack.create_issue`
- **THEN** no YouTrack request SHALL be made, `aegis_shadow_effects` SHALL record the command and the shadow link SHALL receive `SHADOW-<n>`

#### Scenario: Same definitions in shadow

- **GIVEN** the linking definition declares start subject `aegis.alert`
- **WHEN** a shadow host loads it
- **THEN** its consumer `shadow-link` SHALL filter `aegis.shadow.alert` and the definition file SHALL be byte-identical to the production one

### Requirement: MIG-5 — Equivalence check with three ingress replicas

Before cutover the equivalence check SHALL replay one corpus through v1 (one process, test NATS, test YouTrack) and through v2 (three ingress replicas behind a round-robin balancer, two hosts, the YouTrack effector) and compare; the v1 and v2 runs SHALL use separate test YouTrack projects (or instances), so that neither run can find the other's issues by marker. The corpus SHALL be the Alertmanager bodies of the production records bucket for at least the last 7 days plus recorded YouTrack state callbacks, replayed in received order, and SHALL be extended with: every hook resent once to a different replica within 10 s; one ingress replica killed during the run; one host killed during the run. The check SHALL pass only if every row of the equality table holds, except for the differences of the expected-differences table, and no other difference occurs:

| Compared | Rule |
|---|---|
| link keys and `state`, `ticket` presence, episode count per link | equal |
| memberships | equal after mapping record ids to `(dedup_key, alert index)`, except expected differences 2 and 3 |
| YouTrack issues created per alert identity, closures | equal counts in the test YouTrack |
| comments per issue | equal, except expected difference 1 |
| duplicates from resends and kills | zero extra records, events, issues or comments |
| lost hooks | zero: every corpus hook produced its records and events |

Expected differences (each SHALL be reported with its class and SHALL NOT fail the check while within its bound):

| # | What may differ | Bound | Why |
|---|---|---|---|
| 1 | fewer repeat comments per issue in v2 | v2 comments ≥ 1 per v1 comment burst; per issue, the v1 repeats falling inside one merge window (`TKM-7` `merge_window`, family window of `AGG-2`) form at most `max_comment_parts` comments, each listing the merged repeats; the set of repeats mentioned across v2 comments equals the v1 set minus difference 2 | merged repeat comments (`TKM-7`, `AGG-2`) |
| 2 | fewer records, memberships and repeat events for byte-identical Alertmanager bodies | only bodies identical to an earlier corpus body within `ingress.dedup_window` (`ING-4`, `ING-12`); each such group counts once | Alertmanager body dedup (`ING-4`) |
| 3 | episode value of a link (and the member keys that carry it) | only where two or more firing events for the same hash were in flight concurrently; the v2 episode SHALL be the `event.seq` of one of them (`LNM-3`); episode count per link stays equal | episode under concurrent delivery (`LNM-3`) |

Every other difference, and any expected difference beyond its bound, SHALL fail the check. The check SHALL emit a report listing every difference with key, v1 value, v2 value and its class (expected 1–3 or failing).

#### Scenario: Resend to another replica

- **GIVEN** a corpus hook sent to replica A and again to replica C 3 s later
- **WHEN** the replay finishes
- **THEN** v2 SHALL hold one record and one set of alert events for it, as v1 holds for the single send

#### Scenario: Merged repeats are expected

- **GIVEN** a firing alert repeats 6 times within one merge window on an open ticket, and v1 wrote 6 comments
- **WHEN** v2 writes 2 comments that together list all 6 repeats, with `max_comment_parts` 4
- **THEN** the report SHALL list the issue under expected difference 1 and the check SHALL pass

#### Scenario: Unexpected difference fails

- **GIVEN** v2 created two issues for one alert identity where v1 created one
- **WHEN** the replay finishes
- **THEN** the check SHALL fail and report the identity as a failing difference

### Requirement: MIG-6 — Consumer cutover

Cutover SHALL stop the v1 process gracefully (`IF-21`), read the ack floor stream sequence F of each v1 consumer, and create each v2 consumer that takes over a v1 subject with deliver policy by start sequence F + 1; the unacknowledged messages after F SHALL therefore be delivered to v2, whose handling SHALL be redelivery-safe. The Service SHALL be switched to the ingress Deployment only after the v2 consumers exist. Hooks arriving while no ingress instance is ready SHALL be retried by their senders (Alertmanager retries; the YouTrack workflow SHALL retry, `RV-22`, `RV-23`).

| v1 consumer | subject | v2 consumer |
|---|---|---|
| linking procedure | `aegis.alert` | linking module `proc-<type>` |
| ticket procedure | `aegis.link` | ticket module `proc-<type>` |
| closure procedure | `aegis.youtrack` | none: closure consumes `aegis.in.youtrack.state`. The migration replay tool uses `yts-req:v1seq:<v1 stream sequence>` to deduplicate repeated runs. This replay identity does not bypass the state payload validation in `RV-8`. |

Before using closure replay in a migration, verify that its inputs carry the actual YouTrack issue-change time as valid `changed_at`. The legacy replay path requires separate review if the source messages lack that time. The clean installation profile does not use closure replay.

#### Scenario: Message in flight at cutover

- **GIVEN** v1 linking had delivered `aegis.alert` seq 1001 and not acknowledged it when stopped, with ack floor 1000
- **WHEN** the v2 linking consumer is created
- **THEN** it SHALL start at 1001 and process 1001 once under CAS

### Requirement: MIG-9 — Controlled production run after cutover

Within the first day after cutover (`MIG-6`), and before the observation period of `MIG-3` step 10 counts as started, the operator SHALL repeat the controlled production equivalence run of v1 phase 7 («как в фазе 7, на трёх репликах входа») against production, with the ingress Deployment at three replicas, as one uniquely named alert identity: (1) a first firing that SHALL create exactly one link, one membership and one YouTrack issue whose custom field `Aegis ID` holds the aegis marker; (2) a repeated firing that SHALL keep the link open in the same episode and ticket and add exactly one repeat comment, with no second issue; (3) resolution of the issue by a person through the installed YouTrack workflow, after which the link SHALL be `closed` with the same ticket and episode and its `ticket.<issue>` index intact; (4) the same YouTrack callback sent once more, which SHALL change nothing; (5) a new firing of the same identity, which SHALL open a new episode with exactly one new issue. During steps 1–3 one Alertmanager hook SHALL be resent to a different ingress replica within 10 s, and one ingress replica SHALL be killed; neither SHALL produce an extra record, event, issue or comment, and no hook SHALL be lost. Evidence SHALL be read from NATS keys and YouTrack state (read-only), not from logs alone. Any failure SHALL stop the rollout and be decided under `MIG-8`.

#### Scenario: Resend and kill in the controlled run

- **GIVEN** the first firing hook of the run was accepted by replica A
- **WHEN** it is resent to replica B 3 s later and replica C is killed before the repeat
- **THEN** there SHALL be one record, one issue, and after the repeat exactly one comment, and all v2 consumers SHALL end with zero pending

#### Scenario: Closure through the installed workflow

- **GIVEN** step 3 of the run moved the issue to Done in YouTrack
- **WHEN** the closure has been processed
- **THEN** `link.<hash>` SHALL read `state` `closed`, the run's ticket and episode, and a duplicate callback SHALL leave it unchanged

### Requirement: MIG-7 — Cleanup

For installations that cut over from v1 under `MIG-6`, after the 7-day observation period (`MIG-8`) the v1 durable consumers SHALL be deleted, the `aegis.youtrack` subject SHALL receive no publications, the shadow ingress and dry-run effector Deployments, the shadow buckets and consumers SHALL be deleted, and HTTP-triggered procedures SHALL be removed from `procedures/` (`PRC-18`). As its last step cleanup SHALL run the one-off compaction of closed episodes' membership (`STR-9`) and SHALL then enable compaction on episode close; after that step rollback to v1 is no longer possible. Fresh installations start native `proc-closure` under `IF-15`.

#### Scenario: v1 consumer removed

- **WHEN** cleanup completes
- **THEN** no consumer SHALL filter `aegis.youtrack` and inventory SHALL show no v1 consumer

#### Scenario: Cleanup compacts membership

- **GIVEN** link H has closed episode 4711 with 3 `member.H.4711.*` keys when cleanup starts
- **WHEN** cleanup completes
- **THEN** `memberc.H.4711` SHALL exist and no `member.H.4711.*` key SHALL remain

### Requirement: MIG-8 — Rollback

The rollback window SHALL be 7 days after cutover (`MIG-6`), counted from the end of the controlled production run (`MIG-9`); cleanup (`MIG-7`) SHALL NOT start before it ends and rollback SHALL NOT be offered after cleanup began. Within the window, rollback SHALL be: run `aegis migrate inventory`, which additionally lists v2 processes in `aegis_proc` with armed slots (their work is abandoned and reported, not resumed); switch the Service back to the v1 Deployment, stop hosts and ingress; and restart v1 with its consumers set to start after the v2 consumers' ack floor on the shared subjects. Because v2 keeps v1 value formats (`MIG-1`), v1 SHALL read every link, membership and index written by v2; of a ticket index bound to several links by `relink` (`LNM-14`) v1 reads only `link`, the first bound link, so after a rollback the resolution of such a ticket closes only that link and the others are closed by hand or by their own later ticket; `aegis migrate inventory` SHALL list such indexes. Hook messages on `aegis.in.*` not yet consumed at rollback SHALL be replayed by `aegis migrate replay-hooks` into the v1 HTTP endpoints. Links opened by v2 that have no ticket SHALL be re-emitted on the v1 subject `aegis.link` by `aegis migrate replay-links`, so that the v1 ticket procedure creates their tickets.

#### Scenario: Rollback after one day

- **GIVEN** v2 opened link L and created ticket T during day 1
- **WHEN** the operator rolls back
- **THEN** v1 SHALL close L when T is resolved via its reverse callback

#### Scenario: Cleanup before the window ends

- **GIVEN** cutover and the controlled run ended 5 days ago
- **WHEN** the operator starts cleanup
- **THEN** the rollout SHALL refuse it until 7 days have passed

#### Scenario: Rollback with an unticketed v2 link

- **GIVEN** v2 opened link L and the ticket module had not yet created its ticket when the operator rolls back
- **WHEN** `aegis migrate replay-links` runs
- **THEN** one `aegis.link` event for L SHALL be published and v1 SHALL create its ticket

### Requirement: MIG-10 — Definition and settings changes after cutover

After cutover, a change of process definitions or settings SHALL be rolled out by a rolling restart of the host Deployment (one instance at a time, the next only after the previous reports ready), with no stop of the whole role; a new effector target SHALL be added at runtime by starting its Deployment, which registers its manifest (`REG-3`) before any host definition that calls it is rolled out. During a rolling restart, hosts with the old and the new definitions MAY run together and SHALL share the consumers.

#### Scenario: Settings change

- **GIVEN** three hosts and a changed `settings/closure.yaml`
- **WHEN** the change is rolled out
- **THEN** at least two hosts SHALL stay ready throughout and no hook SHALL be lost
