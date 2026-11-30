# effect-scheduler Specification (delta against add-alert-enrichment)

## MODIFIED Requirements

### Requirement: SCH-2 — Leader lease

Change: the lease is contended by all module hosts (not "core instances"); the lease value carries the holder and a fencing epoch; firing stops on any renewal failure.

At most one host SHALL fire timers at a time, holding key `scheduler` in KV bucket `aegis_locks` as `{"holder":<instance id>,"epoch":<integer>,"until"}`. A host SHALL acquire an absent or expired lease by `Create` or by revision-conditioned `Update` (`STR-1`) incrementing `epoch`, and SHALL renew it by revision-conditioned update every 5 s with a lease of 15 s. A holder whose renewal fails, or for which more than two-thirds of the lease (10 s) have passed by its monotonic clock since it *sent* the request of its last successful renewal, SHALL stop firing at once. The `epoch` is informational (logs, metrics); fencing is by lease revision (`SCH-3`). Expiry SHALL be judged by the revision's server timestamp plus 15 s. A stopping holder SHALL release the lease by revision-conditioned delete (`IF-21`). Ingress and effectors SHALL NOT contend.

#### Scenario: Leader host killed

- **GIVEN** host A holds the lease with epoch 7
- **WHEN** A is killed and 15 s pass since its last renewal
- **THEN** host B SHALL acquire the lease with epoch 8 and fire overdue timers

#### Scenario: Partitioned leader

- **GIVEN** host A cannot reach NATS for 11 s
- **WHEN** its renewal fails
- **THEN** A SHALL fire no timer until it holds the lease again

### Requirement: SCH-3 — Firing

Change: firing is fenced by the lease revision the leader holds; a double firing across a handover is harmless because the message id is fixed.

The leader SHALL publish a due timer's `data` on its `subject` with its `msg_id`, and only while it holds the lease; it SHALL afterwards re-read `scheduler` and delete `t.<timer_id>` conditioned on the revision it read only if the lease revision still equals the one it last wrote, and otherwise stop firing. A timer SHALL NOT be fired before `due`; it MAY be fired late, by at most the scan interval (1 s) plus one lease period on failover in normal operation. Overdue timers found at startup or acquisition SHALL be fired. Two leaders firing the same timer across a handover SHALL produce one stream message within the duplicate window (`IF-7`); a later duplicate SHALL be dropped by the slot generation or timer generation check (`SCH-4`).

#### Scenario: Crash between publish and delete

- **GIVEN** timer X was published and `t.X` still exists
- **WHEN** another host acquires the lease
- **THEN** it SHALL publish timer X again with the same message id and delete `t.X`

### Requirement: SCH-6 — Exhausted-delivery bridge

Change: the bridge runs in every module host (not in ingress or effectors); effectors outside the core binary are covered without running bridge code themselves; for a write whose `sent.<cmd_id>` exists the bridge first hands the command back to the effector for reconciliation, so that the effector still owns its outcome (`EFC-18`).

Every host SHALL subscribe to `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.*` and, for an advisory naming a consumer beginning with `eff-`, SHALL load the stream message by sequence, decode the command, wait one `AckWait` of that consumer (read from consumer info) and re-read `done.<cmd_id>`. If it is still absent and `sent.<cmd_id>` exists, the bridge SHALL republish the unchanged command on its subject with message id `cmd:<cmd_id>:b<n>`, where n (1…2) is the number of such republications, kept by create-only key `bridge.<cmd_id>.<n>` in `aegis_effects` (bucket TTL 7 d), so that the effector reconciles it under `PRIM-17` (a found `sent.<cmd_id>` never leads to a first send). Only when `done.<cmd_id>` is absent and either `sent.<cmd_id>` is absent or two republications were already made, it SHALL finish the command with status `exhausted`, class `exhausted` and code `write_sent` when `sent.<cmd_id>` exists or `no_outcome` otherwise, under `EFC-6` and `EFC-9`; this happens only after repeated crashes of the effector. Duplicate handling by several hosts SHALL be resolved by the create-only `done` and `bridge` records. Advisories for other consumers SHALL only be logged. The bridge SHALL NOT write process state.

#### Scenario: Advisory reaches three hosts

- **GIVEN** command C without `sent.C` reached `MaxDeliver` and three hosts receive the advisory
- **WHEN** they finish C
- **THEN** `done.C` SHALL be created once and one result SHALL be stored in the stream (message id `res:<cmd_id>`)

#### Scenario: Sent write handed back for reconciliation

- **GIVEN** write command C reached `MaxDeliver` after an effector crash loop, `sent.C` exists and no `bridge.C.*` key exists
- **WHEN** the bridge handles the advisory
- **THEN** it SHALL create `bridge.C.1`, republish C with message id `cmd:C:b1`, and publish no result

## ADDED Requirements

### Requirement: SCH-9 — Recurring timers

A process definition MAY declare `schedules`, a list of `{name, cron, key}` where `cron` is a five-field cron expression in UTC with minimum period 1 min and `key` a constant string. At startup each host enabling the type SHALL ensure `cron.<type>.<name>` in `aegis_timers` as `{"cron","subject":"aegis.timer.<type>","key","def_rev","last_due"}` by `Create` when absent; it SHALL update `cron` and `def_rev` (keeping `last_due`) only when its own `def_rev` equals `module.<type>` (`REG-7`) and the stored `cron` differs. For each due instant d later than `last_due`, the leader SHALL first advance `last_due` to d by revision-conditioned update and only then publish on `aegis.timer.<type>` the event `{"v":1,"kind":"timer","name","type","key","due":d,"recurring":true}` with message id `cron:<type>:<name>:<d as epoch ms>`; when several instants were missed only the most recent one SHALL be fired. A recurring timer event SHALL be handled as a start event of the root keyed by `<key>:<d as epoch ms>`; a non-terminal root of the type whose definition declares `aegis.timer.<type>` among its signals with key `key` SHALL instead receive it as a signal under `EFR-6`. A `cron.<type>.*` key for which no live `mod.<type>.*` entry has been seen for 7 days SHALL NOT be fired and SHALL be deleted by the leader with a revision-conditioned delete.

#### Scenario: Nightly reconciliation

- **GIVEN** type `lost_check` declares schedule `{name: nightly, cron: "0 3 * * *", key: "nightly"}`
- **WHEN** 03:00 UTC passes
- **THEN** exactly one stream message `cron:lost_check:nightly:<ms>` SHALL be published even if the lease moved at 03:00

#### Scenario: Second night after a finished run

- **GIVEN** the root `nightly:<ms of night 1>` of `lost_check` finished
- **WHEN** 03:00 UTC of night 2 passes
- **THEN** a new root keyed `nightly:<ms of night 2>` SHALL start, not be dropped as `terminal_process`

#### Scenario: Reconciliation cron delivered to the long-lived gate

- **GIVEN** type `reconcile_gate` declares schedule `{name: cron, cron: "17 */6 * * *", key: "all"}` and lists `aegis.timer.reconcile_gate` among its signals, and the root `all` is open (`RCN-1`)
- **WHEN** 06:17 UTC passes
- **THEN** one message `cron:reconcile_gate:cron:<ms>` SHALL be published on `aegis.timer.reconcile_gate` and delivered as a signal to the root `all`, not as a start of a new root (`RCN-1`)

#### Scenario: Late takeover does not re-fire

- **GIVEN** `last_due` is 03:00 today and the new leader acquires the lease at 03:20
- **WHEN** it scans `cron.lost_check.nightly`
- **THEN** it SHALL publish nothing until 03:00 tomorrow
