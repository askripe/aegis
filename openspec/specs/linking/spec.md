# Linking Specification

## Purpose

Define how persisted Alertmanager alerts are assigned to links and episodes, recorded as membership and emitted for ticketing.

## Requirements

### Requirement: LNK-1 — Linking consumer

Linking SHALL run as process type `link` (LNM-1) on the durable process consumer `proc-link` (EFR-2), shared by every
module host instance. The v1 ordered procedure `linking` and its consumer SHALL run unchanged until MIG-7 and SHALL then
be removed; it is not restated by this change (cutover MIG-6, rollback MIG-8). (Was: consumer `linking` on
`aegis.alert` in the ordered runner.)

#### Scenario: Two host instances
- **GIVEN** two module host instances load `link`
- **WHEN** `aegis.alert` messages arrive
- **THEN** both SHALL fetch from the one consumer `proc-link` and each message SHALL be applied by one committed transition

#### Scenario: Linking starts
- **WHEN** the module host loads process type `link`
- **THEN** consumer `proc-link` SHALL listen on `aegis.alert`

### Requirement: LNK-2 — Linking input

Linking SHALL derive its decision only from the [`MOD-24` alert-event payload](../ingestion/spec.md#requirement-mod-24--v2-alert-event-payload),
`event.seq` and the current link record. It SHALL NOT read the stored Alertmanager record. `LNK-12` defines the failure boundary for invalid input.

#### Scenario: Event carries the alert
- **GIVEN** an `aegis.alert` event with `alertname` `AegisRoute` and `status` `firing`
- **WHEN** the `link` transition runs
- **THEN** it SHALL decide without a store read and without a call

#### Scenario: Event selects one alert
- **WHEN** an event names record R and alert index N
- **THEN** linking SHALL process the alert fields carried in the event payload for element N of R without reading R

### Requirement: LNK-3 — Alert identity

Alert identity SHALL be the string value of `labels.alertname` alone. Its hash SHALL be the 64-character lowercase hexadecimal SHA-256 of the identity's UTF-8 bytes.

#### Scenario: Two instances share alertname

- **WHEN** two alerts have the same `alertname` and different other labels
- **THEN** linking SHALL derive the same identity hash for both

### Requirement: LNK-4 — Link key

The current link for an identity SHALL be the record of the `link` process root for key `H`, stored at the declared
record location `link.<H>` in the data bucket (`nats.kv_bucket`, STR-7), the same key as in v1 (MIG-1). No copy
of the link SHALL be kept in `aegis_proc`. Other modules SHALL read it only through `store.get` with `bucket_alias`
`data` and key `link.<H>` (REG-14) and SHALL NOT write it. (Was: stored under `link.<hash>` by the ordered procedure.)

#### Scenario: Lookup by identity
- **GIVEN** alert identity hash `H`
- **WHEN** any module needs the current link
- **THEN** it SHALL read `link.<H>` through `store.get {bucket_alias: data, key: "link.<H>"}` and SHALL find no `link` record in `aegis_proc`

#### Scenario: Identity is hashed
- **WHEN** linking derives an alert identity hash H
- **THEN** it SHALL read and write the link key `link.H`

### Requirement: LNK-5 — Link value written by linking

The value at `link.<H>` SHALL be a superset of the v1 value: top-level `state` (`open` or `closed`, both non-terminal,
LNM-3), `episode` and `ticket` (omitted until attached, as in v1) SHALL keep their v1 names and meanings, so that v1
code reads them unchanged until MIG-7 (MIG-1). The record SHALL add only fields v1 ignores: `data` with exactly `link`
(`"link.<H>"`), `opened_seq`, `last_seq` and `members` (count), and the runtime fields of the process record (EFR-5,
EFR-8, EFR-13 as restated for record locations by STR-7). The logical link id carried in events SHALL be `link.<H>`; in
events and transition input a missing `ticket` SHALL read as `""`. (Was: KV value `{"state":"open","episode":"<episode>"}`
at `link.<H>`, `ticket` added by ticketing.)

#### Scenario: Absent link opens
- **GIVEN** no value at `link.H`
- **WHEN** a firing alert with `event.seq` 42 arrives
- **THEN** `link.H` SHALL hold `state: open`, `episode: "42"`, no `ticket`, and `data.link` `link.H`

#### Scenario: v1 reads a v2 link
- **GIVEN** v2 attached SRE-12 to `link.H` in episode 42
- **WHEN** v1 code reads `link.H` during the rollback window (MIG-8)
- **THEN** it SHALL see `state` `open`, `episode` `"42"` and `ticket` `SRE-12`

### Requirement: LNK-6 — Linking state ownership

Only `link` transitions SHALL change a link. An `aegis.alert` start or signal SHALL only open an absent or
`closed` link and SHALL never change an open link's episode or ticket; `ticket` SHALL change only by the `attach` signal
(LNM-7) or the `relink` signal (LNM-14) and `state` to `closed` only by the `close` signal (LNM-8).

#### Scenario: Existing open link
- **WHEN** any alert maps to an open link
- **THEN** the episode and ticket SHALL stay unchanged

### Requirement: LNK-7 — Episode identifier

The episode of a newly opened or reopened link SHALL be the decimal `event.seq` (stream sequence of the triggering
message carried in the transition input, EFR-3) of the event whose transition committed the opening (LNM-3),
without leading zeros. Because v1 episodes are sequences of the same stream, every v2 episode SHALL be above every
episode found in place at cutover. Later alerts and writers SHALL retain that episode until closure. (Was: the
configured-stream sequence read by the ordered procedure.)

#### Scenario: Episode from the opening event
- **WHEN** firing event with `event.seq` 4868 opens `link.H`
- **THEN** `data.episode` SHALL be `"4868"` and SHALL stay so while the link is open

#### Scenario: Event 42 opens link
- **WHEN** input event sequence 42 opens an absent or closed link
- **THEN** the link and membership SHALL use episode `"42"`

### Requirement: LNK-8 — Membership

For every alert accepted into an open link, linking SHALL create-or-keep `member.<hash>.<episode>.<record-key>.<alert-index>` with value containing exactly `link`, `episode`, `record` and `alert`. An existing key SHALL count as already written and SHALL not be overwritten.

#### Scenario: Delivery is repeated

- **WHEN** the same event tries to create the same membership again
- **THEN** the existing membership SHALL be accepted without modification

### Requirement: LNK-9 — Link event

For every accepted alert the transition SHALL emit `aegis.link` with `link`, `record`, `alert`, `episode`, `opened`
(boolean), `ticket` (the link's current `data.ticket`, `""` when none) and the alert fields of LNK-2, message id
`linking:<event.seq>`, supplied by the transition (EFR-4), through the pending path (EFR-8) so that it is
published only after the commit. (Was: exactly `link`, `record`, `alert`, published by the procedure.)

#### Scenario: Alert is linked
- **WHEN** event seq 812 is accepted into open link `link.H`
- **THEN** `aegis.link` SHALL be published once with message id `linking:812`, `opened: false` and the link's `ticket`

### Requirement: LNK-10 — Linking commit order

The link CAS commit SHALL include the membership put (LNM-5) and the `aegis.link` emission; the put SHALL be applied
and the event published only after the commit succeeded. (Was: link write → membership → publish in one delivery.)

#### Scenario: Commit conflict
- **WHEN** the CAS commit fails on a revision conflict
- **THEN** no membership put and no `aegis.link` SHALL be applied for that evaluation and the event SHALL be re-evaluated on fresh state

#### Scenario: New link completes
- **WHEN** a firing alert opens an absent link successfully
- **THEN** observers SHALL see the committed link before the membership and event effects

### Requirement: LNK-12 — Linking failure boundary

When a decoded `aegis.alert` object fails the linking field checks, the link process SHALL handle the delivery as `bad_payload`. For an absent link it SHALL decline the start, log `event dropped` with reason `declined:bad_payload`, and create no record. For a running link in `open` or `closed` it SHALL keep the process running with the same state and domain data, and log outcome `alert not linked` with reason `bad_payload`. The existing process record MAY advance its runtime event accounting (`EFR-13`). Both paths SHALL acknowledge the delivery without adding membership or emitting publications for it. A later valid alert SHALL follow the normal linking rules.

A CEL evaluation failure or invalid transition output SHALL follow `EFR-14`. Store and bus failures SHALL follow the runtime's retry rules (`IF-11`, `EFR-8`), with effects applied only after a successful state commit (`LNK-10`).

#### Scenario: Missing alertname
- **WHEN** an `aegis.alert` payload lacks `alertname`
- **THEN** no link SHALL be written and `event dropped` SHALL be logged with reason `declined:bad_payload`

#### Scenario: Missing record field for an absent link
- **GIVEN** the alert identity has no link
- **WHEN** the payload lacks the `record` field
- **THEN** the start SHALL decline with `bad_payload` without writing a link, and the next valid firing SHALL be able to open it

#### Scenario: Invalid alert for an existing link
- **GIVEN** the identity has a running link in `open` or `closed`
- **WHEN** the alert lacks a required field or has a non-string label value
- **THEN** the state, episode, ticket and membership SHALL remain unchanged, no publication SHALL be emitted for the delivery, and the next valid alert SHALL still be processed

### Requirement: LNK-13 — Linking redelivery safety

`ING-9` and `MOD-20` preserve the original alert stream sequence when the same stored hook is retried. The following rules protect the link transition when its alert delivery is itself retried.

Redelivery SHALL be deduplicated by `event.id` (EFR-13); an event already applied SHALL not open, count or emit again.
Because EFR-13 retains only a bounded window of event ids, the transition SHALL also drop by sequence: an `aegis.alert`
whose `event.seq` is not greater than `data.last_seq` SHALL produce only its create-or-keep membership put, SHALL NOT
change `members` or `last_seq` and SHALL NOT emit `aegis.link` (outcome `stale`). Membership puts SHALL be
create-or-keep.

#### Scenario: Ack lost after commit
- **GIVEN** event 42 opened `link.H` and the ack was lost
- **WHEN** event 42 is redelivered
- **THEN** the record SHALL be unchanged and `aegis.link` SHALL not be published a second time

#### Scenario: Redelivery outside the event-id window
- **GIVEN** `link.H` has `last_seq` 5000 and event 812 is no longer retained under EFR-13
- **WHEN** event 812 is redelivered
- **THEN** only the create-or-keep member put SHALL be applied and no `aegis.link` SHALL be published

#### Scenario: Link write succeeded but delivery failed later
- **WHEN** redelivery finds the same link already open with the input episode
- **THEN** linking SHALL retain it and SHALL NOT open, count or emit `aegis.link` again

### Requirement: LNK-14 — Linking progress points

`InProgress` handling SHALL be the module host's (HST-2); the `link` transition has no progress points.

#### Scenario: No procedure progress
- **WHEN** `link` handles an event
- **THEN** progress SHALL be sent only by the host under its own rule

#### Scenario: Progress fails before membership
- **WHEN** `InProgress` fails while `link` handles an event
- **THEN** handling SHALL follow the host's rule (HST-2) and the `link` transition SHALL have no membership progress point

### Requirement: LNM-1 — Link process type

`processes/link.yaml` SHALL define root process type `link` with `start` and `signals` `[{subject: aegis.alert, key:
<sha256 of alertname>}]`, signal `aegis.sig.link` keyed by `H`, `lifetime: open`, no `close_on`, no state declared
`terminal`, `max_slots: 0`, empty `targets`, record location bucket `data` with key template `link.<key>` (STR-7) and
`idle_timeout: none` (EFR-21). A link SHALL therefore never expire: no `sys:idle` timer is armed and the data bucket has
no TTL. A `closed` link record SHALL be kept by default: no retention removes `link.<H>` after closure in this change;
membership retention is decided by LNM-5 and LNM-16; any later retention of closed links SHALL NOT change the key name or
value. Subjects SHALL be declared without any shadow prefix (LNM-13).

#### Scenario: Load
- **WHEN** the host loads `link`
- **THEN** it SHALL register process type `link` with consumer `proc-link`, record location `link.<key>` in `data` and no call targets

#### Scenario: Ticketed link stays open without alerts
- **GIVEN** `link.H` is open with SRE-12 and sees no alert for 30 d
- **WHEN** time passes
- **THEN** `link.H` SHALL still be `open` with SRE-12 and no `expired` status SHALL be committed

### Requirement: LNM-2 — Decision table

For `aegis.alert` (after the LNK-13 sequence check): an absent record, or a record in `closed`, with
`status` `firing` SHALL open (LNM-3); an absent record with another status SHALL decline the start with
reason `not_firing` (EFR-6); `closed` with another status SHALL change nothing (outcome `not_linked`); `open` with
any status SHALL accept (LNM-5, LNK-9) and keep the episode. Any other stored state (including a terminal status)
SHALL be a transition error (EFR-14). Nothing SHALL be written or published for a non-accepted alert except as stated here.

#### Scenario: Resolved without a link
- **GIVEN** no record for `H`
- **WHEN** a resolved alert for `H` arrives
- **THEN** no record SHALL be written and the message SHALL be acknowledged

#### Scenario: Resolved on an open link
- **GIVEN** `link.H` is open in episode 42
- **WHEN** a resolved alert arrives with seq 50
- **THEN** a membership put and `aegis.link` `opened: false` with episode `"42"` SHALL follow

### Requirement: LNM-3 — Episode and restart

The episode of an opened link SHALL be the decimal `event.seq` of the event whose transition committed the opening
(LNK-7). Hosts process events of one consumer without order (HST-2), so when several firing events race for an
absent or `closed` `H`, the episode SHALL be the sequence of the CAS winner (LNM-4), which may be greater than the
first sequence in stream order that v1 would have used; no ordering requirement is placed on hosts, and this
difference is an expected difference of the equivalence check (LNM-13, MIG-5). `closed` SHALL be a non-terminal state: a
firing `aegis.alert` on a `closed` record SHALL be applied as a signal and SHALL reopen the same record in place
(`state` `open`, new `episode`, `ticket` removed, `opened_seq` = `event.seq`, `members` 0) and emit `aegis.link` with
`opened: true`. Because a link never expires (LNM-1), the EFR-21 restart of an `expired` record SHALL NOT occur for
`link`.

#### Scenario: Reopen after closure
- **GIVEN** `link.H` is `closed` in episode 42 with ticket SRE-12
- **WHEN** a firing alert with seq 900 arrives
- **THEN** `link.H` SHALL be `open` in episode `"900"` without `ticket` and one `aegis.link` with `opened: true` SHALL be emitted

#### Scenario: Out-of-order opening
- **GIVEN** no value at `link.H` and firing events 42 and 43 for `H` delivered to two hosts
- **WHEN** the transition for 43 commits the opening first
- **THEN** the episode SHALL be `"43"`, event 42 SHALL be handled under LNK-13 (seq not above `last_seq`: member put only, outcome `stale`) and no second episode SHALL open

### Requirement: LNM-4 — Concurrency across hosts

Concurrent events for one `H` SHALL be serialised by the record CAS: a losing evaluation SHALL be re-evaluated on the
new revision. Two firing events for an absent `H` SHALL yield exactly one opened episode.

#### Scenario: Two firings race
- **GIVEN** host A and host B evaluate firing events 42 and 43 for absent `H`
- **WHEN** A commits first
- **THEN** B's re-evaluation SHALL see `open` episode `"42"` and accept 43 into it

### Requirement: LNM-5 — Membership side write

Each accepted alert SHALL produce one create-or-keep put of the v1 key
`member.<H>.<episode>.<record-key>.<alert-index>` (LNK-8, MIG-1) in the data bucket with exactly `link`, `episode`,
`record`, `alert` (LNK-8 value), applied after commit (EFR-8). No transition SHALL read membership. Each membership put
SHALL carry the per-key TTL `nats.member_ttl` of STR-8 (default 120 d, Q-2908) counted from the write, which the
runtime applies to the put itself (EFR-4; the transition names no TTL), so an episode open longer than the TTL loses
its earliest membership keys; a create-or-keep replay of an existing key SHALL NOT extend its TTL. Membership of a closed episode is additionally compacted under LNM-16. The key name and value SHALL NOT
change.

#### Scenario: Membership expires after 120 days
- **GIVEN** `member.H.42.R.0` was written 121 days ago
- **WHEN** the data bucket is read
- **THEN** the key SHALL be gone and `link.H` SHALL be unchanged

#### Scenario: Put replay
- **GIVEN** the commit succeeded and the host crashed before the put
- **WHEN** the host or sweep replays the pending put
- **THEN** the member key SHALL exist exactly once

### Requirement: LNM-6 — Opened flag starts the ticket module

`aegis.link` with `opened: true` SHALL be emitted only by the transition that opened the episode. The ticket module
SHALL create an issue only for an episode whose `aegis.link` carries `ticket` `""` (TKM-16), whichever `opened` value
reaches it first.

#### Scenario: Only the opening event starts a ticket
- **WHEN** link `H` opens in episode 42 and later accepts 43
- **THEN** exactly one `aegis.link` with `opened: true` SHALL exist for episode 42

### Requirement: LNM-7 — Attach signal

On signal `attach {ticket, episode, alert}` the link SHALL, when `open`, same episode and no `ticket`, set top-level `ticket`,
add `link.<H>` to the v1 index key `ticket.<T>` by the `add_link` side write (EFR-4, YT-5, MIG-1), emit TEV-1 as a pending item of the same commit
(TEV-2), and signal `ticket` `attached`. Same ticket already attached SHALL answer `attached` without a write. Another ticket SHALL answer
`rejected {reason: other_ticket, ticket}`; other episode or closed SHALL answer `rejected {reason: stale}`.

#### Scenario: Duplicate attach
- **GIVEN** `link.H` carries SRE-12
- **WHEN** `attach SRE-13` arrives
- **THEN** the link SHALL keep SRE-12 and answer `rejected` `other_ticket` naming SRE-12

### Requirement: LNM-8 — Close signal

On signal `close {ticket, episode?}` from `closure`, or from `command` as a step of the group operation of
`/aegis close` (EFR-28, CMD-16, Q-2956: it always carries `op`), an `open` link whose `data.ticket` equals `ticket` (and whose
episode equals `episode` when given) SHALL emit TEV-6 as a pending item of the same commit, move to `closed` keeping
`episode` and `ticket` (RV-10), and answer `close_result closed` on the signal subject of the operation's owner
(`aegis.sig.closure` keyed `T` for `closure`, `aegis.sig.command` keyed `yt:<comment_id>` for `command`, LNM-9); a `closed` link with that ticket SHALL answer
`close_result rejected {reason: closed}`; any other case SHALL answer `close_result rejected {reason: stale}`; no
rejection SHALL change the record. A `close` carrying `op` (a step of the all-or-nothing group operation of EFR-28) SHALL
move the link to `closed` in the same way but SHALL record `data.group_op {op, prev}` and SHALL hold TEV-6 until
`commit {op}` (LNM-17), so that a compensated close leaves no `aegis.ticket.closed` behind.

#### Scenario: Stale close
- **GIVEN** `link.H` is open in episode 900 with ticket SRE-40
- **WHEN** `close {SRE-12, 42}` arrives
- **THEN** the link SHALL stay open and the answer SHALL be `rejected` `stale`

### Requirement: LNM-9 — Signals only from declared senders

`attach` SHALL be accepted only with `from` `ticket`, `close` with `from` `closure`, or with `from` `command` only as a
step carrying `op` of the group operation of CMD-16 (EFR-28, Q-2956), and `relink` (LNM-14) only
with `from` `command`; `commit` and `undo` (LNM-17) SHALL be accepted with `from` `closure` or `command` (sent by the
runtime on behalf of the process that owns the group operation, EFR-28); a signal with another sender SHALL be dropped
with reason `bad_sender`. Reconciliation SHALL reach
the link only through `ticket` and `closure`; commands SHALL reach it only through the `close` and `relink` steps of
their group operations (CMD-16, CMD-17, EFR-28; the resolution for the ticket still travels through `closure`, CMD-18).

#### Scenario: Command tries to close directly
- **GIVEN** no group operation is running
- **WHEN** a `close` signal carries `from: command` without `op`
- **THEN** it SHALL be dropped and the link SHALL stay unchanged

### Requirement: LNM-10 — Record bounds

A link record SHALL carry no labels or alert bodies beyond `data` of LNK-5 and SHALL stay within EFR-23.

#### Scenario: Flapping alert
- **WHEN** 10 000 alerts are accepted in one episode
- **THEN** the record SHALL hold only the member count, not the members

### Requirement: LNM-11 — Linking outcome records

Every `link` transition SHALL emit an outcome record (logged by the host, EFR-20): INFO `alert linked` (`link`,
`episode`, `seq`, `opened`), `alert not linked` (`link`, `reason`), `ticket attached` / `attach rejected`, `link relinked` / `relink rejected` and `link
closed` / `close rejected`, without labels or bodies. (Replaces LNK-18.)

#### Scenario: Open
- **WHEN** event 42 opens `link.H`
- **THEN** one `alert linked` record with `opened: true` SHALL be logged

### Requirement: LNM-12 — Independence from downstream modules

Linking SHALL NOT depend on `ticket`, `closure`, `enrich` or any effector being loaded or healthy.

#### Scenario: YouTrack down
- **GIVEN** every YouTrack call fails
- **WHEN** alerts arrive
- **THEN** links SHALL open and membership SHALL be written

### Requirement: LNM-13 — Shadow mode and expected differences

The `link` definition SHALL declare only production subjects and the bucket alias `data`; in shadow mode the host
rewrites subjects with the `aegis.shadow.` prefix and maps buckets to their shadow names (MIG-4), and the
definition SHALL NOT carry the prefix. Against v1 in the equivalence check (MIG-5) linking SHALL introduce exactly
one expected difference: the episode value of a link whose opening raced under out-of-order delivery (LNM-3),
with the same episode count per link; every other difference in link keys, `state`, `ticket` presence, or membership
SHALL fail the check.

#### Scenario: Shadow host
- **GIVEN** a host started with `host.mode: shadow`
- **WHEN** it loads `link`
- **THEN** `link` SHALL consume `aegis.shadow.alert` and write `link.<H>` in the shadow data bucket without any change to `processes/link.yaml`

#### Scenario: Racing opening in the replay
- **GIVEN** v1 opened `link.H` in episode `"42"` and v2 opened it in episode `"43"` (LNM-3)
- **WHEN** MIG-5 compares the runs
- **THEN** the difference SHALL be reported as expected and SHALL NOT fail the check

### Requirement: LNM-14 — Relink signal

On signal `relink {from: command, ticket, to, episode, by}` (CMD-17) an `open` link whose `data.ticket` equals `ticket`
and whose episode equals `episode` SHALL, in one commit, set top-level `ticket` to `to`, put create-or-keep the index
key `ticket.<to>` by the `add_link` side write (EFR-4, YT-5) and keep `ticket.<ticket>` unchanged, and answer
`relink_result relinked`; the episode and membership SHALL stay unchanged. Several links MAY point to one ticket
(Q-2935): when `ticket.<to>` already lists other links, the relink SHALL still succeed and `link.<H>` SHALL be added to
the list, and no links SHALL be merged; `to` equal to the current ticket
SHALL answer `relinked` without a write; a closed link, another ticket or another episode SHALL answer `relink_result
rejected {reason: stale}`. Every `relink_result` SHALL be sent as a signal on `aegis.sig.command` keyed `yt:<comment_id>`
of the requesting command, with message id `sig:<pid>:<event.id>:<n>`. A `relink` carrying `op` (a step of the
group operation of EFR-28) SHALL also record `data.group_op {op, prev}` with the previous ticket so that `undo {op}`
can move the link back (LNM-17); the `relink_result` SHALL carry `op`. Because the link then carries `to`, a later resolution of `ticket` SHALL be answered
`rejected {reason: stale}` by LNM-8 and SHALL NOT close the link; a resolution of `to` SHALL close it together with every other link bound to `to` (CLM-3).

#### Scenario: Relink to an unbound ticket
- **GIVEN** `link.H` is open in episode 42 with SRE-12 and no `ticket.SRE-40` exists
- **WHEN** `relink {from: command, ticket: SRE-12, to: SRE-40, episode: "42"}` arrives
- **THEN** `link.H` SHALL carry SRE-40, `ticket.SRE-40` SHALL list `link.H` and the answer SHALL be `relinked`

#### Scenario: Relink to a ticket already bound to another link
- **GIVEN** `link.K` is open with SRE-40 and `ticket.SRE-40` lists `link.K`
- **WHEN** a `relink` of `link.H` from SRE-12 to SRE-40 arrives
- **THEN** the answer SHALL be `relinked`, `link.H` and `link.K` SHALL both carry SRE-40, `ticket.SRE-40` SHALL list `link.K` and `link.H`
- **AND WHEN** SRE-40 is resolved
- **THEN** both `link.H` and `link.K` SHALL close

#### Scenario: Old ticket resolved after relink
- **GIVEN** `link.H` was relinked from SRE-12 to SRE-40
- **WHEN** `close {SRE-12, 42}` arrives from `closure`
- **THEN** the link SHALL stay open and the answer SHALL be `rejected` `stale`

### Requirement: LNM-15 — Link check chain («проверить связи»)

Checking the links of an alert SHALL follow exactly the chain alert → `link.<H>` with `H` the SHA-256 of `alertname`
(LNM-1) → its open episode → its `ticket` (Q-2915). No relation between different links (cross-link relations, for
example by shared labels or by ticket links in YouTrack) SHALL be stored, derived or checked by linking, by `status`
(CMD-8) or by `check` (CMD-19). The list of links in the ticket index (YT-5), filled when several links point to one
ticket after `relink` (LNM-14), records the binding of each link to the ticket, not a relation between links; `status`
reports the chain above for each link bound to the ticket.

#### Scenario: Status of an alert's link
- **GIVEN** alert `AegisRoute` maps to `link.H` open in episode 42 with SRE-12
- **WHEN** the links are checked for that alert
- **THEN** the result SHALL be `link.H` → episode `"42"` → SRE-12 and no other link SHALL be consulted

### Requirement: LNM-16 — Membership compaction at closure

Only when `linking.compact_membership` is true (default false; it MUST stay false until v1 is switched off and cleaned
up under MIG-7 and the 7-day rollback window of MIG-8 has passed, because v1 reads `member.*`), the commit of a `close`
(LNM-8) SHALL return one `compact` item `{link, episode, value}` (EFR-4) with `value` =
`{link, episode, members, first_seq, last_seq}`; the runtime applies it after the commit (EFR-8): it first create-only
writes the compacted key `memberc.<H>.<episode>` with the per-key TTL `nats.member_ttl` of STR-8, and only then lists
and deletes the `member.<H>.<episode>.*` keys of that episode. The key and value are defined by STR-9. The item SHALL be
idempotent: a replay SHALL keep the existing `memberc.` key and delete only keys still present. No transition SHALL read the compacted key.

#### Scenario: Compaction after cutover
- **GIVEN** `linking.compact_membership` is true and `link.H` episode 42 has 300 membership keys
- **WHEN** `close {SRE-12, 42}` commits
- **THEN** one key `memberc.H.42` SHALL remain for episode 42 and no `member.H.42.*` key SHALL remain

#### Scenario: Compaction disabled during rollback window
- **GIVEN** `linking.compact_membership` is false
- **WHEN** `link.H` closes
- **THEN** every `member.H.42.*` key SHALL stay and no `memberc.H.42` SHALL exist

### Requirement: LNM-17 — Group steps: commit and undo

A link that applied a step of a group operation (EFR-28: `close` of LNM-8 or `relink` of LNM-14 carrying `op`) SHALL
keep `data.group_op {op, kind, prev}` until the operation ends. On signal `commit {op}` with the same `op` it SHALL clear
`data.group_op` and, for kind `close`, emit TEV-6 as a pending item of the same commit. On signal `undo {op}` with the
same `op` it SHALL restore `prev` in one commit (kind `close`: back to `open` with the same `ticket` and `episode`;
kind `relink`: top-level `ticket` back to the previous ticket, the entry added to `ticket.<to>` is left in place because a
listed link is bound only while it carries the ticket, YT-5), clear `data.group_op`, emit outcome `link step undone` and
answer `undo_result {op, outcome: undone}` on the subject of the step's answer. `commit` or `undo` for an `op` the link
does not hold SHALL be answered `undo_result {op, outcome: undone}` for `undo` (idempotent repeat) and dropped for
`commit`, without a change. A forward group step with a new `op` reaching a link that still holds an older `op` SHALL
first restore `prev` of the older one and then apply the new step (an unfinished operation is rolled back, never half
kept). The link SHALL make no decision about the operation's outcome; it only applies and undoes single steps.

#### Scenario: Close held until commit
- **GIVEN** `link.H` is open with SRE-40
- **WHEN** `close {ticket: SRE-40, op: o1}` and then `commit {op: o1}` arrive
- **THEN** `link.H` SHALL be `closed` after the first signal and `aegis.ticket.closed` SHALL be emitted only with the commit

#### Scenario: Undo reopens a closed link
- **GIVEN** `link.H` was closed by `close {ticket: SRE-40, op: o1}` and no commit arrived
- **WHEN** `undo {op: o1}` arrives
- **THEN** `link.H` SHALL be `open` with SRE-40 in the same episode, no `aegis.ticket.closed` SHALL have been emitted and the answer SHALL be `undo_result undone`

#### Scenario: Undo moves a relinked link back
- **GIVEN** `link.A` was relinked from SRE-12 to SRE-40 by `relink {op: o2}`
- **WHEN** `undo {op: o2}` arrives
- **THEN** `link.A` SHALL carry SRE-12 again and `ticket.SRE-40` SHALL keep its entry for `link.A`
