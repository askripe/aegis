# Reverse Channel Specification (delta)

## Purpose

Give closure one path: the YouTrack state hook accepted by ingress (ING-2, ING-10), and the synthetic resolutions
published on the same subject reach the `closure` process module, which alone asks the
link to close. The v1 ordered closure procedure and its consumer run unchanged until MIG-7 and are then removed
(CLM-14); their lifecycle requirements are REMOVED in the `process-lifecycle` delta instead of being restated.

## MODIFIED Requirements

### Requirement: RV-3 — Raw webhook publication

Change: the core endpoint that published `aegis.youtrack` is replaced by the ingress state-hook route and subject `aegis.in.youtrack.state`.

The YouTrack state hook SHALL be accepted by ingress and published on `aegis.in.youtrack.state` (ING-2, ING-3);
the core SHALL no longer serve `POST /v1/youtrack` after migration (MIG-7). `closure` SHALL take resolutions only from that
subject (one closure path; synthetic resolutions use the same subject, ING-10).

#### Scenario: Hook through ingress
- **WHEN** the YouTrack workflow posts `{issue:"SRE-12", resolved:true}` to ingress
- **THEN** `closure` for SRE-12 SHALL receive it as a message on the state subject

#### Scenario: Non-object JSON
- **WHEN** the ingress state-hook route receives the valid JSON value `null`
- **THEN** it SHALL publish `null` on `aegis.in.youtrack.state` and leave payload interpretation to `closure`

### Requirement: RV-8 — Closure payload gate

Change: the gate is applied by the `closure` process module instead of the ordered closure procedure, and state-hook resolutions are ordered by `changed_at`.

`closure` SHALL proceed only on a payload object with string `issue` and `resolved` boolean true; `resolved` false
SHALL be recorded as `reopen_seen` on an existing record or decline the start; any other shape SHALL decline the start
or drop the signal with reason `bad_payload`. A state-hook resolution SHALL be ordered by its `changed_at` (ING-4,
ING-10, CLM-12).

#### Scenario: Reopened notification
- **WHEN** `{issue:"SRE-12", resolved:false}` arrives for an existing record
- **THEN** the link SHALL not change

### Requirement: RV-9 — Indexed closure decision

Change: the decision comes from the `closure` record filled by `aegis.ticket` instead of a read of `ticket.<T>` in the closure transition; the open-link check moves to `link` (LNM-8).

The ticket-to-link decision SHALL come from the `closure` record keyed by ticket (CLM-1), filled by `aegis.ticket`
(TEV-1 `link`, `episode`), together with the links listed in the index `ticket.<T>` read through `store.get` at
resolution (CLM-2, CLM-3; several links may be bound to one ticket, YT-5, LNM-14); the transition SHALL NOT read
`ticket.<T>` itself. Whether each link is open with that ticket SHALL be decided by `link` (LNM-8).

#### Scenario: Unknown ticket
- **WHEN** a resolution arrives for SRE-99, which aegis never attached
- **THEN** `closure` SHALL wait in `pending`, find no `ticket.SRE-99` (CLM-2) and end on the `pending_expiry` timer without a signal to any link

#### Scenario: Matching open link
- **WHEN** the `closure` record points to a link that `link` finds open with the payload ticket
- **THEN** closure SHALL select that link, and every other link listed in `ticket.<T>`, for the RV-10 write

#### Scenario: Stale ticket notification
- **WHEN** the recorded link is open with a different ticket
- **THEN** `link` SHALL answer `rejected stale` without a write

### Requirement: RV-10 — Close-link write

Change (against add-alert-enrichment RV-10): the close write is no longer an outbox entry written before a direct link overwrite by the ordered closure procedure; it is the `link` transition of LNM-8, which commits the closed record and the TEV-6 entry together in one revision-CAS commit, so the write-order rule and the separate outbox-failure path no longer apply.

The close write SHALL be the `link` transition of LNM-8: terminal `closed`, episode and ticket unchanged, TEV-6 entry
in the same commit.

#### Scenario: Link is closed
- **WHEN** `close {SRE-12, 4868}` matches open `link.H`
- **THEN** the record SHALL be `closed` with ticket SRE-12 and episode `"4868"`

### Requirement: RV-11 — Closure failure boundary

Change (against add-alert-enrichment RV-11): failures no longer fail an ordered closure delivery; a malformed payload declines or drops, store and bus failures are retried by the runtime without a partial commit, and `closure` publishes no event itself (TEV-6 is emitted by `link`, RV-10).

A malformed resolution payload SHALL decline the start or drop the signal (`bad_payload`) and SHALL change no link.
`closure` SHALL make no YouTrack request and no write call (CLM-7); store and bus failures SHALL be retried by the
runtime (IF-11) without a partial commit.

#### Scenario: Body is not an object
- **WHEN** the state subject carries `"resolved"` as a bare string
- **THEN** no `closure` record SHALL be written and no `close` SHALL be sent

#### Scenario: Closed-link write fails
- **WHEN** the `link` close commit fails in the store
- **THEN** the runtime SHALL retry it (IF-11) without a partial commit and no TEV-6 entry SHALL be published

### Requirement: RV-12 — Closure redelivery safety

Change: duplicates are absorbed by the ingress message id and the `closure` record state instead of by re-reading the link.

Duplicate resolution messages (ingress replicas, workflow retries, poll and hook for one resolution) SHALL be
absorbed: messages with equal `issue`, `resolved` and `changed_at` share message id `in:yts:<h40>` (ING-4, ING-10) and
are stored once within the window; beyond it, in `closing` or `closed` a further resolution SHALL be dropped; a repeated `close` to a closed link SHALL be
answered `rejected closed` without a write.

#### Scenario: Hook and poll both report
- **GIVEN** the hook moved `closure` SRE-12 to `closing`
- **WHEN** the synthetic resolution from the poll arrives after the dedup window
- **THEN** no second `close` SHALL be sent

#### Scenario: Write result was lost
- **WHEN** a close-link write succeeded but its result was not observed and `close` is repeated
- **THEN** the closed link SHALL answer `rejected closed` without writing it again

### Requirement: RV-13 — Closure progress points

Change: progress is sent by the module host; the closure procedure's own progress points are gone.

Progress SHALL be the module host's; `closure` has none.

#### Scenario: No procedure progress
- **WHEN** `closure` handles a message
- **THEN** only the host SHALL send progress

#### Scenario: Progress fails before link write
- **WHEN** the host's progress fails while `closure` handles a resolution
- **THEN** the link SHALL not be overwritten

### Requirement: RV-15 — Exclusive closure writer

Change: the exclusive writer is the `closure` module for the resolution sources (`workflow`, `poll`, `reconcile`); poll and reconciliation report a resolution only as a synthetic resolution on the state subject; the commands `close` and `relink` become a closure trigger through a synthetic resolution with source `command` (CMD-18), and the link operations of both verbs run as group operations of the runtime owned by `command` (EFR-28, Q-2955, Q-2956).

`closure` SHALL be the only sender of `close` outside the group-operation steps of CMD-16 (LNM-9) and the only consumer of resolution messages. Ticketing (poll
branch) and reconciliation (repair, RCN-9) SHALL report a resolution they observe in YouTrack only as a synthetic
resolution on `aegis.in.youtrack.state` (ING-10) whose `changed_at` is YouTrack's own resolution time (`resolved` of
YTE-4), never the poll time (ING-10). No other subject SHALL carry a resolution; the command closure trigger (CMD-18, CLM-15) SHALL use the same subject, and the commands module SHALL NOT signal `link` or `closure` to close outside the steps of its group operations (the runtime sends those on behalf of the operation's owner, EFR-28, Q-2956).

#### Scenario: Poll detects resolution
- **WHEN** `ticket` finds SRE-12 resolved at YouTrack time 1795430400000
- **THEN** it SHALL publish a synthetic resolution with `changed_at` 1795430400000 on `aegis.in.youtrack.state` and
  SHALL NOT signal `link`

#### Scenario: Ticket poll detects resolution
- **WHEN** ticketing detects that an attached issue is resolved
- **THEN** it SHALL publish a synthetic resolution on `aegis.in.youtrack.state` rather than write the link closed itself

### Requirement: RV-22 — External workflow payload

Change: the payload gains `changed_at`; a payload without it is accepted as legacy and unordered.

The external YouTrack workflow payload SHALL be `{issue, resolved, changed_at}`, where `changed_at` is the epoch
millisecond time of the issue change that set the resolution state (ING-4, ING-10); the workflow SHALL send it. A legacy
payload without `changed_at` is accepted by ingress without dedup (ING-4 `yts-req`) and SHALL be handled by `closure`
as unordered (CLM-12). Ingress MAY add `hook_id` and `source`. The native YouTrack webhook schema SHALL NOT be the
closure contract.

#### Scenario: Ingress adds hook id
- **WHEN** ingress publishes the state hook with `hook_id`
- **THEN** `closure` SHALL ignore members other than `issue`, `resolved` and `changed_at` for the decision

#### Scenario: Issue becomes resolved
- **WHEN** the external workflow reports the transition
- **THEN** its request body SHALL identify the readable issue id, set `resolved` to true and carry `changed_at`

### Requirement: RV-23 — External delivery prerequisite

Change: the workflow reaches the ingress state-hook route instead of the core path `/v1/youtrack` behind an authenticating ingress.

The external YouTrack workflow SHALL reach the ingress state-hook route (ING-2), which authenticates the
request; workflow installation, ingress exposure and credentials are deployment prerequisites.

#### Scenario: Unauthenticated hook
- **WHEN** a request to the ingress state path fails ingress authentication
- **THEN** no message SHALL reach `closure`

#### Scenario: Request reaches the core
- **WHEN** ingress accepts an authenticated workflow request
- **THEN** it SHALL publish the request on `aegis.in.youtrack.state` (ING-2) instead of forwarding it to the core's `/v1/youtrack` route

## REMOVED Requirements

### Requirement: RV-1 — YouTrack webhook endpoint
**Reason**: the core no longer serves `POST /v1/youtrack`.
**Migration**: replaced by ING-2 (state hook route).

### Requirement: RV-2 — Webhook input and response boundary
**Reason**: the HTTP boundary moves to ingress.
**Migration**: replaced by the ingress HTTP boundary (ING-2, ING-4).

### Requirement: RV-4 — Webhook event identity
**Reason**: the per-request ULID message id is replaced by the ingress hook dedup key.
**Migration**: replaced by the dedup key of ING-4; `closure` dedups again by its record (RV-12).

### Requirement: RV-5 — HTTP trigger progress
**Reason**: no HTTP-triggered procedure remains.
**Migration**: replaced by ingress (ING-2), which holds no bus delivery.

### Requirement: RV-26 — Shared HTTP route composition
**Reason**: the core HTTP router no longer carries the YouTrack route.
**Migration**: replaced by the ingress routes (ING-2).

### Requirement: RV-28 — Reverse-channel outcome records
**Reason**: `youtrack webhook published` belongs to ingress and the closure records to the module.
**Migration**: replaced by the ingress records and CLM-9, LNM-11.

## ADDED Requirements

### Requirement: CLM-1 — Closure process type

`processes/closure.yaml` SHALL define root type `closure` keyed by ticket id `T`, with start and signal subjects
`aegis.ticket` (key `ticket`), and `aegis.in.youtrack.state` (key `body.issue`, ING-2); signals `aegis.ticket.closed` (key `ticket`), `aegis.sig.closure` and timers `aegis.timer.closure`; the only
target the core target `store.get` (read class, REG-14, CLM-7). Subjects SHALL be named without the shadow prefix; in
shadow mode the host rewrites them (HST-9).

Record location (STR-7): `closure` SHALL keep its record in `aegis_proc` with no declared record location, `lifetime:
open` and `idle_timeout` 6 d (within the bucket horizon of 7 d). Justification: the durable ticket-to-link binding is
held by `link.<H>` (no expiry, STR-7) and the v1 index `ticket.<T>` (IF-14); a `closure` record holds only transient
state (`pending`, `closing`, the links still to answer, `last_state_ms`), and a record that expired while its link stayed open is rebuilt by
CLM-2 from `ticket.<T>` on the next resolution. The only state lost by expiry is `last_state_ms` (CLM-12), so a
resolution older than an earlier reopen that arrives more than 6 d later is not recognised as stale; LNM-8 still
refuses a `close` for a link that is not open with that ticket.

#### Scenario: Started by the ticket event
- **WHEN** `aegis.ticket` for SRE-12 arrives
- **THEN** `closure` SRE-12 SHALL start in `known` with link and episode from TEV-1

### Requirement: CLM-2 — Pending resolution

A resolution for a record without a known link (a start, or a restart after expiry) SHALL put it in `pending` with
`resolved_seen`, SHALL arm `store.get {bucket_alias:"data", key:"ticket.<T>"}` (REG-14) and SHALL arm domain timer `pending_expiry` (SCH-5) due
`closure.pending_ttl` later (default 1 h). A found index (YT-5) SHALL move to `closing` and start the group operation of
CLM-3 with `close {ticket}` without an episode (LNM-8 matches by ticket) for every link in its `links`; a later
`aegis.ticket` SHALL do the same with its episode for its link; the
`aegis.timer.closure` `pending_expiry` event SHALL end the record terminal `skipped` with outcome
`unknown_ticket`.

#### Scenario: Hook before ticket event
- **GIVEN** the state hook for SRE-12 arrived before `aegis.ticket`
- **WHEN** `aegis.ticket` SRE-12 arrives 2 s later
- **THEN** `close {SRE-12, episode}` SHALL be signalled once

#### Scenario: Closure record expired before the hook
- **GIVEN** the `closure` record of SRE-7 expired while its link stayed open
- **WHEN** the resolution hook for SRE-7 arrives
- **THEN** `store.get ticket.SRE-7` SHALL find the listed links and one `close {SRE-7}` SHALL be signalled to each of them

### Requirement: CLM-3 — Close request

In `known`, a resolution SHALL move to `closing` and arm `store.get {bucket_alias:"data", key:"ticket.<T>"}`
(REG-14); on its result `closure` SHALL close every link bound to T, because a relink (LNM-14) may have bound further
links to T, as one all-or-nothing group operation of the runtime (EFR-28, owner Q-2943, Q-2944 revised): output member
`group {op, kind: close, ticket: T, steps, step_wait: <closure.close_wait>}` whose steps are, in this order, the known
link with signal `close {ticket, episode, from:"closure", source, op}` and every other link listed in the index (YT-5,
list order) with `close {ticket, from:"closure", source, op}` without an episode. `closure` SHALL NOT send `close`
signals, count answers or compensate itself; the runtime does (EFR-28).

#### Scenario: Hook
- **WHEN** a resolution for known SRE-12 arrives and `ticket.SRE-12` lists only that link
- **THEN** exactly one `close` SHALL be emitted

#### Scenario: Ticket shared after relink
- **GIVEN** `closure` SRE-40 is `known` with `link.K` and `ticket.SRE-40` lists `link.K` and `link.H`
- **WHEN** a resolution for SRE-40 arrives
- **THEN** one `close` SHALL be emitted to `link.K` and one to `link.H`

### Requirement: CLM-4 — Completion

Closure of a ticket with several links SHALL be all-or-nothing («либо все, либо никто», Q-2943): `closure` SHALL
end on the `group` event of its operation (EFR-28). Outcome `committed` SHALL end the record `closed` (terminal) with
`outcome` `closed` (every bound link closed, links that no longer carried T skipped). Outcome `skipped` (no link carried
T) SHALL end it `closed` with `outcome` `rejected:<reason>` of the first step and log WARN `closure rejected`. Outcome
`compensated` or `compensation_failed` SHALL end it `closed` with `outcome` `failed:<reason>` and log WARN `closure
failed` (`failed_step`, `reason`, `not_undone`): every link closed in the operation was reopened (or, for
`compensation_failed`, is left to reconciliation), the ticket stays resolved in YouTrack and reconciliation reports it
as `state_mismatch` (RCN-4, RCN-9); repeated failures halt the `closure` type (EFR-29).

#### Scenario: Stale ticket
- **WHEN** the link answers `rejected stale`
- **THEN** `closure` SHALL be terminal with `outcome` `rejected:stale`

#### Scenario: Two links close together
- **GIVEN** `ticket.SRE-40` lists `link.K` and `link.H`, both open with SRE-40
- **WHEN** SRE-40 is resolved and both links answer `closed`
- **THEN** `closure` SHALL end with `outcome` `closed` and `aegis.ticket.closed` SHALL be emitted for both links after the commit

#### Scenario: One link fails
- **GIVEN** `ticket.SRE-40` lists `link.K` and `link.H` and `link.K` answered `closed`
- **WHEN** `link.H` does not answer within two `close_wait` periods
- **THEN** the runtime SHALL send `undo` to `link.K`, `link.K` SHALL be open again, and `closure` SHALL end with `outcome` `failed:no_answer`

### Requirement: CLM-5 — Reopen does not reopen

A `resolved:false` after `closed` SHALL be dropped (`terminal_process`); a new episode SHALL only come from a firing
alert (LNM-3).

#### Scenario: Ticket reopened by a human
- **WHEN** SRE-12 is reopened after its link closed
- **THEN** no link SHALL change until a firing alert arrives

### Requirement: CLM-6 — Closure sources

`source` SHALL be `workflow` (hook on `aegis.in.youtrack.state` with `principal` other than `aegis`), `poll` or
`reconcile` (synthetic resolutions on the same subject, `principal: "aegis"`, ING-10, RV-15), or `command` (synthetic resolution of CMD-18 on the same subject, `principal: "aegis"`, CLM-15); every source SHALL follow the same transitions.

#### Scenario: Reconciliation repair
- **WHEN** a synthetic resolution from reconciliation (RCN-9) arrives for known SRE-12
- **THEN** `closure` SHALL send `close` exactly as for a hook

### Requirement: CLM-7 — No calls

`closure` SHALL make no write call and no YouTrack or Grafana call; its only call SHALL be the read `store.get` of
CLM-2. Pictures at closure («при закрытии - возможно тоже проверить и приложить
картинок») SHALL be the `enrich` reaction to `aegis.ticket.closed`, not a closure step.

#### Scenario: Grafana down
- **WHEN** Grafana is unreachable
- **THEN** closure SHALL complete unaffected

### Requirement: CLM-8 — Concurrency

Resolutions for one ticket handled by several hosts SHALL be serialised by the record CAS and SHALL emit at most one
`close`.

#### Scenario: Two replicas forward one hook twice
- **WHEN** two messages with different hook ids carry the same resolution
- **THEN** one `close` SHALL be emitted

### Requirement: CLM-9 — Closure outcome records

Every `closure` transition SHALL emit an outcome record (logged by the host): INFO `closure requested`
(`ticket`, `source`, `link`, `episode`), `closure pending` and `closure skipped` (`reason`), and WARN `closure
rejected` and `closure failed` (`failed_step`, `reason`, CLM-4).

#### Scenario: Pending expires
- **WHEN** the `pending_expiry` timer of a `pending` record fires
- **THEN** `closure skipped` with reason `unknown_ticket` SHALL be logged

### Requirement: CLM-10 — Migration of open links

A migrated `closure` record in `known` (if migration creates one, MIG-1) SHALL behave as CLM-3; a v1 ticket without a
migrated record SHALL be found through `ticket.<T>` (CLM-2).

#### Scenario: Migrated link
- **GIVEN** v1 link `link.H` open with SRE-7 was migrated
- **WHEN** SRE-7 is resolved
- **THEN** `close {SRE-7, E}` SHALL be emitted

### Requirement: CLM-11 — Close answer wait

`closure.close_wait` (default 10 min) SHALL be the step wait of the closure's group operation (EFR-28): when a link
has not answered its `close` within it, the runtime SHALL re-send the same `close` once; when it has still not answered
after the second wait, the step SHALL fail with reason `no_answer`, the links already closed in the operation SHALL be
reopened by compensation, and `closure` SHALL end terminal `closed` with outcome `failed:no_answer` and WARN `closure
failed` (CLM-4), which reconciliation reports as `state_mismatch`.

#### Scenario: Link record absent
- **GIVEN** `close {SRE-12}` was dropped `no_process` because the link record vanished
- **WHEN** the step wait `close_wait` passes twice
- **THEN** one re-sent `close` SHALL have been emitted and `closure` SHALL end `failed:no_answer`

### Requirement: CLM-12 — Resolution order

`closure` SHALL keep `data.last_state_ms`, the largest `changed_at` (ING-4, ING-10) of an applied message on
`aegis.in.youtrack.state`, hooks and synthetic resolutions alike. A message whose `changed_at` is not greater than
`last_state_ms` SHALL be dropped with outcome `stale_hook`; a newer `resolved:false` in `known` SHALL record
`reopen_seen` and update `last_state_ms`. A legacy hook without `changed_at` (RV-22) carries no `changed_at`; it SHALL be applied unordered and SHALL NOT change `last_state_ms`.

#### Scenario: Old resolution after a reopen
- **GIVEN** `closure` SRE-12 applied `resolved:false` with `changed_at` 2000
- **WHEN** a `resolved:true` hook with `changed_at` 1500 arrives from another ingress replica
- **THEN** it SHALL be dropped `stale_hook` and no `close` SHALL be sent

### Requirement: CLM-13 — Settings

`settings/closure.yaml` SHALL hold `pending_ttl` (1 min–24 h) and `close_wait` (1–60 min), validated at load (EFR-22).

#### Scenario: Bad close wait
- **WHEN** `close_wait` is 0
- **THEN** settings load SHALL fail

### Requirement: CLM-14 — v1 closure procedure until cleanup

The v1 ordered closure procedure, its durable consumer and the core route `/v1/youtrack` SHALL run unchanged until
MIG-7 and SHALL then be removed; their v1 requirements (RV-6, RV-7, RV-14, RV-25, RV-27) are not restated. Before
MIG-7 the v2 `closure` type runs only as migration sets it (shadow or cutover, MIG-1, MIG-5). The `closure` module
introduces no expected difference for MIG-5 beyond the ingress dedup of resolutions (ING-4).

#### Scenario: After cleanup
- **GIVEN** MIG-7 has completed
- **WHEN** a YouTrack resolution hook arrives
- **THEN** only the `closure` process SHALL handle it and no v1 closure consumer SHALL exist

### Requirement: CLM-15 — Closure requested by a command

`closure` SHALL accept, for an accepted `/aegis close` or `/aegis relink <ticket>` on ticket T (verbs, rights, the link
operation and the YouTrack write owned by the commands capability as the owner of the group operation, CMD-16, CMD-17,
EFR-28, Q-2955, Q-2956), a synthetic resolution on `aegis.in.youtrack.state` with `principal: "aegis"`,
`source: "command"` and message id `cmdclose:<root key>` published by `command` after its group operation committed
(CMD-18). `closure` SHALL treat it as a resolution of source `command`: in `known` it SHALL follow CLM-3, without a
known link it SHALL follow CLM-2. Because the command's operation has already closed (`close`) or moved (`relink`)
every current link of T, the close steps SHALL be answered `rejected closed` or `rejected stale` and the outcome SHALL
be `skipped` with that reason (CLM-4); this is the expected bookkeeping end of a command resolution, not a failure
(CLM-16). No signal on `aegis.sig.closure` SHALL carry a command closure request. The state hook that YouTrack later
sends for the same change SHALL find `closure` terminal and SHALL be dropped (CLM-5, CLM-12) or deduplicated, so each
bound link is closed once.

#### Scenario: Close by command

- **GIVEN** an allowed author writes `/aegis close` on SRE-12 and the group operation of CMD-16 commits (the only link listed in `ticket.SRE-12` is closed by it)
- **WHEN** `closure` SRE-12 receives the synthetic resolution on `aegis.in.youtrack.state` with `source: "command"` and message id `cmdclose:<root key>`
- **THEN** its close step for `link` H SHALL be answered `rejected closed`, no link SHALL change, and `closure` SHALL end with outcome `rejected:closed` (CLM-16)

#### Scenario: Workflow hook after command close

- **GIVEN** `closure` SRE-12 ended `closed` after a command resolution
- **WHEN** the YouTrack workflow hook for the resulting `Done` arrives
- **THEN** no second `close` SHALL be emitted

### Requirement: CLM-16 — Command resolution after the command's own group operation

After `/aegis close` on ticket T (CMD-16) or a `relink <ticket T2>` on T (CMD-17, LNM-14), the command-source
resolution for T (CMD-18) arrives after the command's group operation has committed. For `close`, every current link of
T is already closed by the command's operation, and the resolution's close steps SHALL be answered `rejected closed`;
for `relink`, the links have moved to T2, and the close steps SHALL be answered `rejected stale` because they now carry
T2. `closure` SHALL end with outcome `rejected:<reason>` (`closed` or `stale`; the episode is superseded, CLM-5
terminal rule) and SHALL log `closure requested` with `source: command`; this outcome is the expected bookkeeping end
of a command resolution, not a malfunction. The YouTrack side (state `Done` for `close`; state `Duplicate` and link
type `duplicates` from T to T2 for `relink`) SHALL be written as the last step of the command's group operation through
the YouTrack effector, using only the states and link types allowed by settings (CMD-15, CMD-16, CMD-17, YTE-20,
Q-2955, Q-2956).

#### Scenario: Relink to another ticket

- **GIVEN** link H open with SRE-12 and an allowed author writes `/aegis relink SRE-40` on SRE-12, and the group operation of CMD-17 commits (the link now carries SRE-40; SRE-40 may also be bound to other links)
- **WHEN** `closure` SRE-12 handles the command-source resolution and sends `close` for SRE-12
- **THEN** `link` SHALL answer `rejected stale`, the link SHALL stay open on SRE-40, and `closure` SHALL end with outcome `rejected:stale` and `closure requested` logged with `source: command`

#### Scenario: Close by command

- **GIVEN** an allowed author writes `/aegis close` on SRE-12 and the group operation of CMD-16 commits
- **WHEN** `closure` SRE-12 handles the command-source resolution and sends `close` for SRE-12
- **THEN** `link` SHALL answer `rejected closed`, the link SHALL stay closed, and `closure` SHALL end with outcome `rejected:closed` and `closure requested` logged with `source: command`

