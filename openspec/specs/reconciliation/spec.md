# Reconciliation Specification

## Purpose

Define the `reconcile` module behind the command `check` («проверь нет ли потеряшек»): it compares the intents
recorded on the bus with the facts in YouTrack and reports every loss or inconsistency in five categories. `check`
without parameters is a check (report only); `check --force` repairs every finding of all five categories through the
existing module and effector paths. Runs are also started by cron and, when enabled, at host start.

## Requirements

### Requirement: RCN-1 — Process types and triggers

Reconciliation SHALL use two root types. Their definitions SHALL name subjects without the shadow prefix; in shadow
mode the host rewrites them (MIG-4).
- `processes/reconcile_gate.yaml`: root type `reconcile_gate` keyed `<scope>` (`all` or a ticket id), `lifetime:
  open` (`idle_timeout` 6 d; an expired gate restarts under EFR-21 with no run in progress). It SHALL be triggered by
  exactly three sources (SCH-9, HST-6):
  - cron: the definition SHALL declare the recurring schedule `{name: "cron", cron: <reconcile.cron>, key: "all"}`
    (SCH-9; default `17 */6 * * *`), delivered as `aegis.timer.reconcile_gate` to the non-terminal gate `all` as a
    signal (SCH-9, EFR-6), mode `report`; RCN-13 keeps the cron period below the gate's idle timeout;
  - host start: `aegis.host.started {instance, at}` with message id `host-started:<instance>`, published after a host
    becomes ready (HST-6), honoured only when `reconcile.on_start` is true (default false), scope `all`, mode
    `report`; several hosts starting together are reduced to one run by `min_interval` (RCN-2);
  - request: `aegis.reconcile.request {scope, mode, by, request_id?, reply_to?}` from the `command` module (`check`
    gives mode `report`, `check --force` gives mode `force`, CMD-19) or an operator. An operator request SHALL carry
    `request_id` (a ULID or any unique token the operator chooses) and be published with message id
    `rcnreq:op:<request_id>`; the `command` module publishes with message id `rcnreq:cmd:<root key>` (CMD-9). A
    request published without a message id SHALL be accepted; a duplicate of it is then caught by the gate's
    `min_interval` (declined `recent`, RCN-2), so the worst case is one declined reply, never two runs.

  Signal `aegis.sig.reconcile_gate` (`finished`); timers `aegis.timer.reconcile_gate` (cron and domain timer
  `run_watch`); target `youtrack.comment` for declined-request replies.
- `processes/reconcile.yaml`: root type `reconcile`, closed lifetime, keyed `<run>` where `run` is `<scope>:<trigger
  id>` (the cron `due` in epoch ms, the request message id or the host-start message id), started only by
  `aegis.reconcile.run {run, scope, mode, by, trigger, reply_to?}` that the gate emits with message id `rcn-run:<run>`.
  It SHALL end terminal at the end of the run and signal the gate `finished {run, finished_at}`. Its targets SHALL be
  the core targets `store.scan`, `store.get` and `objects.put` (REG-14), `youtrack.search_issues`,
  `youtrack.get_issue` (YTE-4, YTE-5), `youtrack.comment`, and for `force` runs `youtrack.set_state` (YTE-10) and
  `youtrack.link_issues` (YTE-11).

`reply_to` SHALL be `{source:"youtrack", issue, comment_id}`; Telegram replies are not part of this change (TODO).

#### Scenario: Requested run
- **WHEN** `aegis.reconcile.request {scope:"all", mode:"report", by:"cli"}` is published and the gate for `all` is idle
- **THEN** the gate SHALL emit one `aegis.reconcile.run` and one `reconcile` run keyed `all:<request id>` SHALL start

#### Scenario: Second cron run
- **GIVEN** the cron run of 06:17 ended terminal
- **WHEN** the 12:17 cron timer reaches the gate `all`
- **THEN** a new `reconcile` record keyed `all:<12:17 due>` SHALL start in mode `report`, unaffected by the terminal 06:17 record

#### Scenario: Host start with on_start disabled
- **GIVEN** `reconcile.on_start` is false
- **WHEN** `aegis.host.started {instance:"h2"}` arrives
- **THEN** the gate SHALL start no run and SHALL record outcome `on_start_disabled`

### Requirement: RCN-2 — One run per scope

The gate SHALL hold `data.running` (run id or `""`), `data.last_finished_ms` and `data.run_deadline_ms`. A trigger
while `running` is set SHALL be declined with reason `already_running`; a request or host start within
`reconcile.min_interval` (default 10 min) of `last_finished_ms`, measured with `event.at` (server time, REG-13), SHALL
be declined with reason `recent`; the cron trigger is exempt from `min_interval` only. An accepted trigger SHALL set
`running`, emit `aegis.reconcile.run` and arm domain timer `run_watch` due `reconcile.max_run` + 5 min later. Signal
`finished` for the running run SHALL clear `running`, set `last_finished_ms` and cancel `run_watch`; the `run_watch`
timer event SHALL clear `running` with outcome `lost_run`. A declined request carrying `reply_to` SHALL be answered by
the gate with the reason through `youtrack.comment` (with a `Comment` marker, YTE-2; not merged, AGG-1).

#### Scenario: Three hosts start
- **WHEN** three hosts publish `aegis.host.started` within one minute and `on_start` is true
- **THEN** at most one run SHALL start and the other two triggers SHALL be declined `already_running` or `recent`

#### Scenario: Repeated check by command
- **GIVEN** a forced run of `all` finished 3 min ago
- **WHEN** `aegis.reconcile.request {scope:"all", reply_to:{source:"youtrack", issue:"SRE-1", comment_id:"8-9"}}` arrives
- **THEN** no run SHALL start and the gate SHALL arm one reply comment on SRE-1 saying the last run is recent

### Requirement: RCN-3 — Fact collection through read operations

The run SHALL collect facts only through read-class calls (REG-14, YTE-4, YTE-5):
- `store.scan {bucket_alias:"data", prefix:"link."}` and `{bucket_alias:"data", prefix:"ticket."}` (v1 key names,
  MIG-1), and `store.scan {bucket_alias:"effects", prefix:"sent."}` / `{prefix:"done."}`;
- `store.get` of single records, including reads of `ticket` process records `tkr.<H>.<E>` (TKM-1) to learn whether a
  link without a ticket has a create in progress or a `failed` create;
- `youtrack.search_issues {filter:{own_only:true, updated_since:<now − reconcile.lookback>}, limit:500}` (YTE-5;
  default lookback 14 d), whose items carry the `Aegis ID` field value (YTE-2);
- `youtrack.get_issue` (YTE-4) for ticketed links.

It SHALL page with cursors (`store.scan` page ≤ 500), one slot per page kind, and SHALL NOT read external systems
directly. A `search_issues` result with `truncated: true` SHALL make the report `partial: true`.

#### Scenario: Paging
- **GIVEN** 1 200 link records
- **WHEN** the run scans with page size 500
- **THEN** three `store.scan` results SHALL be consumed in order

### Requirement: RCN-4 — Finding categories

Findings SHALL be computed by pure CEL in exactly five categories, in every run whatever its mode (a check covers all
categories, not only lost items):
- `sent_no_done`: a write `sent.<cmd_id>` older than `reconcile.grace` (default 30 min) without `done.<cmd_id>`;
- `link_no_ticket`: an open link record `link.<H>` without `ticket` opened more than `reconcile.grace` ago; the
  finding SHALL carry `create_state` (`none`, `creating` or `failed`, from the `ticket` record, TKM-1);
- `marked_no_link`: an own YouTrack issue whose `Aegis ID` (YTE-2) names `(H, episode)` while `link.<H>` does not
  carry that ticket and the index `ticket.<T>` is absent or does not list `link.<H>` (YT-5);
- `state_mismatch`: an open link whose ticket is resolved in YouTrack, or a closed link whose ticket is unresolved and
  whose episode is the link's current one, or a link holding an unfinished group step `data.group_op` (LNM-17) older
  than `reconcile.grace` (left by `compensation_failed` or a halt, EFR-28, EFR-29), or a group operation whose outcome
  `compensation_failed` lists a written YouTrack item in `not_undone` (a partial write, EFR-28 rule 4; found by
  `store.scan` of the `command` records, alias `proc`, REG-14, within their retention);
- `ticket_unbound`: an unresolved ticket with a `ticket.<T>` index none of whose listed links (YT-5; several after
  `relink`, LNM-14) is present and carries that ticket. (Link records have no idle expiry and no TTL, STR-7, so expiry is not a cause.)

#### Scenario: Lost closure
- **GIVEN** `link.H` is open with SRE-12 and SRE-12 is resolved
- **WHEN** the run computes findings
- **THEN** one `state_mismatch` finding SHALL name SRE-12 and `link.H`

#### Scenario: Failed create is reported
- **GIVEN** `link.H` is open without a ticket and `ticket` `H:4868` is `failed` with `fail_reason` `terminal`
- **WHEN** the run computes findings
- **THEN** one `link_no_ticket` finding with `create_state: failed` SHALL be reported

### Requirement: RCN-5 — Marker is the join key

The join between YouTrack issues and links SHALL use only the issue marker held in the custom field `Aegis ID` (YTE-2:
link hash and episode) and the ticket id; summary text (`AEGIS-<episode>`) and description text SHALL NOT be parsed.

#### Scenario: Field cleared by a human
- **GIVEN** a human cleared the `Aegis ID` field of SRE-12
- **WHEN** the run executes
- **THEN** SRE-12 SHALL be matched only through `ticket.SRE-12` and its link

### Requirement: RCN-6 — Report first

Every run SHALL prepare one report `{run, scope, mode, started_at, finished_at, partial, counts, findings[≤ 500], repairs[], stopped}` and attempt to write it to `aegis_blobs` with `objects.put {name: "reconcile/<h>.json"}` (`REG-14`), where `h` is the full lowercase hexadecimal SHA-256 of the UTF-8 bytes of the original `run`. Once that write succeeds, the run SHALL publish the report on `aegis.reconcile.report` with message id `rcn:<run>`. A `force` run SHALL wait for both confirmed storage and publication of the audit event before producing repair effects. It SHALL then repair under `RCN-9` and `RCN-14`–`RCN-17`, attempt to store `reconcile/<h>.repairs.json` with the actions and their results, and report repair counts in the reply. Both object payloads and the audit event SHALL carry the original `run` verbatim. Retries SHALL use the same object name and content. In `report` mode, the initial put SHALL be the only storage write besides report and reply sends.

If the initial put fails definitively or the retry budget expires (`RCN-7`), the run SHALL still queue the original report as an audit event and SHALL perform zero repairs. The audit event carries the collected report and its collection `partial` flag. Its publication does not confirm Object Store persistence. No module SHALL be required to consume it, and its retention follows `IF-14`. `stopped` SHALL be null unless collection recorded where it stopped, in which case it SHALL contain `{at, reason}`.

#### Scenario: Repair waits for the report
- **GIVEN** `mode: force`
- **WHEN** findings exist
- **THEN** the initial report SHALL be stored and the audit event published before the first repair action

#### Scenario: Initial report write fails in force mode
- **GIVEN** a `force` run has collected repairable findings
- **WHEN** storing the initial report fails definitively or its retry budget expires
- **THEN** the run SHALL queue the audit event, perform no repairs and report the failed write under `RCN-7`

### Requirement: RCN-7 — Report sinks

The summary SHALL be sent to the sink of `reconcile.report` (default: a comment on `reconcile.report_issue` when set,
through `youtrack.comment`, not merged, AGG-1); a run with zero findings SHALL send nothing unless `report_empty` is
true or the run carries `reply_to`. A run with `reply_to` SHALL reply to it with the summary (and in mode `force` the
repair counts when the repair phase ran) through `youtrack.comment` on the command's issue (`Comment` marker of YTE-2, not merged, AGG-1). Report and reply sends SHALL use bounded attempts; a definite sink failure SHALL end that send. A transient, timeout or expired report put MAY retry with the same name and content while `max_run` still allows a retry (`RCN-10`).

Summaries and replies SHALL use the object names defined by `RCN-6`. After terminal failure of the initial put, any configured summary or requested reply SHALL report that the report was not stored, without advertising its retention or claiming repairs. The run SHALL finish with `partial: true`, `repaired: 0` and `sink_failure {slot: "report", class, code}` in its result and gate-finished signal. The finished outcome log SHALL also report the sink failure (`RCN-12`). Storage may remain unconfirmed when an answer is lost. If only the repairs-report put fails, the summary and reply SHALL retain the already performed repair counts and report that the repairs object was not stored.

The report object SHALL live 7 d in `aegis_blobs`: its retention is the bucket TTL of `aegis_blobs` (7 d, IF-14), the
`objects.put` call SHALL pass no `ttl` longer than the bucket's, and summaries and replies that reference a successfully stored report object SHALL state that it is kept for 7 d. A report older than 7 d is gone; the `aegis.reconcile.report` event and the
`reconcile finished` outcome record (RCN-12) remain the only longer trace.

#### Scenario: Clean cron run
- **WHEN** a cron run finds nothing
- **THEN** only the report object and event SHALL be produced

#### Scenario: Forced by a command
- **WHEN** a run with `reply_to {source:"youtrack", issue:"SRE-1"}` finishes with 2 findings
- **THEN** one reply comment on SRE-1 SHALL carry the counts and the report object name

#### Scenario: Report write expires at the retry limit
- **GIVEN** a report write has timed out and no retry remains in the run budget
- **WHEN** the run settles its report sinks
- **THEN** the result and gate-finished signal SHALL mark the run partial with `sink_failure.slot: "report"`, and any requested reply SHALL report that the object was not stored

#### Scenario: Report retention
- **GIVEN** run `all:<due>` wrote its `reconcile/<h>.json` report to `aegis_blobs` under `RCN-6`
- **WHEN** 7 d have passed since the write
- **THEN** the object SHALL have been removed by the `aegis_blobs` bucket TTL and no component SHALL delete it earlier

### Requirement: RCN-8 — Modes

`mode` SHALL be `report` (the default: `/aegis check` without parameters, cron and host-start runs) or `force`
(`/aegis check --force`, or an operator request with `mode: force`). There SHALL be no global repair switch and no
per-category repair allowlist in settings: a `force` run repairs every finding of all five categories (RCN-9,
RCN-14…RCN-17). Who may request `force` SHALL be decided only by the per-verb rights of `check` in the commands
settings (CMD-6) or by operator access to the bus. A request with another `mode` value SHALL be declined `bad_mode`.

#### Scenario: Check without parameters
- **WHEN** `/aegis check` on SRE-1 is accepted
- **THEN** the run SHALL be `report`, SHALL compute all five categories and SHALL make no repair

#### Scenario: Check with force
- **WHEN** `/aegis check --force` by an allowed author is accepted
- **THEN** the run SHALL be `force` and SHALL repair after publishing the report

### Requirement: RCN-9 — Repair principles and state_mismatch

A `force` run SHALL repair only through existing module paths and effector operations, never by writing a store record
other than its report objects, and every repair action SHALL be idempotent so that a second `force` run over the same
facts changes nothing. Actions SHALL be bounded by `reconcile.max_yt_calls` (RCN-10); a finding left unrepaired SHALL be
listed in `repairs` with its reason. For `state_mismatch`:
- an open link whose ticket is resolved: the run SHALL publish a synthetic resolution on `aegis.in.youtrack.state`
  (ING-10): the envelope of ING-3 with body `{issue, resolved:true, changed_at}`, where `changed_at` is YouTrack's own
  resolution time (`resolved` of YTE-4, never the run time) and `dedup_key` `yts:<h40>` of ING-4, so that it dedups
  against the real hook and closure proceeds through the `closure` module;
- a closed link whose ticket is unresolved in the link's current episode: the run SHALL call `youtrack.set_state
  {issue, state: <commands.close.state>, only_if: <reconcile.unresolved_states>}` (YTE-10): the same target state as
  the `close` command (CMD-15, CMD-16), with an added `only_if` guard so that a ticket resolved meanwhile is not
  overwritten.
- a link holding an unfinished group step (LNM-17): when its ticket is resolved in YouTrack, the run SHALL publish the
  synthetic resolution above, so that a new closure group operation (CLM-3, EFR-28) first rolls the older step back and
  then closes every bound link (LNM-17); otherwise the finding SHALL be listed unrepaired with reason
  `group_op_pending` for an operator (the owner asked for this reconciliation to be designed, Q-2943; this is the
  minimal design of this change).
- a partial write of a group operation (a written YouTrack item in `not_undone`, EFR-28 rule 4): the finding SHALL be
  listed unrepaired with reason `partial_write` and the written item; a `force` run SHALL NOT remove or complete it
  (owner Q-2973: aegis leaves the written item in YouTrack and reports the breakage).

#### Scenario: Repair a lost closure
- **GIVEN** `mode: force`
- **WHEN** SRE-12 is resolved while `link.H` is open
- **THEN** a synthetic resolution with SRE-12's YouTrack resolution time as `changed_at` SHALL be published on
  `aegis.in.youtrack.state` and closure SHALL proceed through the `closure` module

#### Scenario: Ticket left open after the link closed
- **GIVEN** `mode: force` and `link.H` closed episode 4868 while SRE-12 is still `Open`
- **WHEN** the run repairs
- **THEN** one `set_state {issue: SRE-12, state: Done}` SHALL be called

### Requirement: RCN-10 — Bounds

A run SHALL stop at `reconcile.max_run` (default 15 min) or `max_findings` (500) and report `partial: true`; per-run
YouTrack calls SHALL be at most `reconcile.max_yt_calls` (default 200). An expired scan page MAY be retried at the same cursor within the run budget; an unrecovered page failure SHALL be reported with the partial results collected so far.

#### Scenario: Large backlog
- **WHEN** 800 findings exist
- **THEN** 500 SHALL be reported with `partial: true`

### Requirement: RCN-11 — Waiting reaction

On a waiting signal (`aegis.wait.reconcile` / `aegis.wait.reconcile_gate`, EFC-17, RLM-9) the reaction SHALL be
**defer** for every slot: keep the slot armed, record `expected_start` and continue on the result. The signal never
moves the slot deadline (EFR-25, EFC-17); a read page whose wait exceeds its deadline ends `expired` (`not_after` ≤
deadline) and SHALL be retried once as a new call (change) only while `max_run` leaves room, otherwise the run reports
`partial: true`. A sink send SHALL never be skipped.

#### Scenario: YouTrack rate limit
- **WHEN** `youtrack.search_issues` receives a waiting signal with `expected_start` 30 s ahead
- **THEN** the run SHALL keep the slot and continue after the result without restarting

#### Scenario: Wait beyond the deadline
- **GIVEN** a `get_issue` slot whose waiting signal carries `expected_start` beyond the slot deadline
- **WHEN** the call ends `expired` with 2 min of `max_run` left
- **THEN** one new `get_issue` call SHALL be armed

### Requirement: RCN-12 — Reconciliation outcome records

Every `reconcile` and `reconcile_gate` transition SHALL emit an outcome record (logged by the host): INFO `reconcile
started` (`run`, `scope`, `trigger`, `mode`), `reconcile declined` (`scope`, `reason`), `reconcile finished`
(`counts`, `partial`, `repaired`, and `sink_failure` when a sink failed) and `reconcile repair` per action (`category`, `action`, `result`); no labels or
bodies.

#### Scenario: Finished
- **WHEN** a run ends
- **THEN** one `reconcile finished` record SHALL carry counts per category

### Requirement: RCN-13 — Settings

`settings/reconcile.yaml` SHALL hold `cron`, `on_start` (default false), `min_interval`, `lookback`, `grace`,
`max_run`, `max_findings`, `max_yt_calls`, `report`, `report_empty` and `unresolved_states` (list of YouTrack state
names counted as unresolved for the `only_if` guard of repairs, RCN-9, RCN-16, RCN-17; default `[Open, In Progress]`,
non-empty, validated at load). A `cron` whose period
exceeds 5 d SHALL fail to load. The keys `repair_enabled` and `repair.categories` SHALL NOT exist; a settings file that
carries either SHALL fail to load.

#### Scenario: Empty unresolved states
- **WHEN** `settings/reconcile.yaml` contains `unresolved_states: []`
- **THEN** settings load SHALL fail

#### Scenario: Obsolete repair switch
- **WHEN** `settings/reconcile.yaml` contains `repair_enabled: true`
- **THEN** settings load SHALL fail

#### Scenario: Host-start run enabled
- **WHEN** `on_start` is true and a host becomes ready
- **THEN** the gate SHALL accept one `report` run for scope `all` unless declined by RCN-2

### Requirement: RCN-14 — Repair of sent_no_done

For a `sent_no_done` finding a `force` run SHALL NOT repeat the write and SHALL NOT write `done.<cmd_id>`: the
outcome of every accepted write is owned by its effector (effector contract). The run SHALL publish a recheck request
`aegis.effect.recheck.<target> {target, cmd_id}` with message id `recheck:<cmd_id>` to the effector that owns `sent.<cmd_id>`,
which SHALL handle it under `EFC-19` (marker reconciliation and its single final event); the run records the
request as the action and SHALL NOT wait for the event.

#### Scenario: Stuck comment write
- **GIVEN** `sent.c7` for `youtrack.comment` is 2 h old without `done.c7`
- **WHEN** a `force` run repairs
- **THEN** one `aegis.effect.recheck.youtrack {target: youtrack, cmd_id: c7}` SHALL be published and no comment SHALL be written by the run

### Requirement: RCN-15 — Repair of link_no_ticket

For a `link_no_ticket` finding a `force` run SHALL signal `retry_create {from: "reconcile", by}` on `aegis.sig.ticket`
keyed `<H>:<E>` (TKM-15) when the `ticket` record exists with `create_state` `failed` or `creating`; the re-armed
create carries the same `Aegis ID` marker, so an issue that already exists is reused and never duplicated (TKM-3). When
no `ticket` record exists, or it ended by a transition error, the finding SHALL stay unrepaired with reason
`no_ticket_process` for a human (`recreate` is not possible on a terminal record).

#### Scenario: Failed create repaired
- **GIVEN** `link.H` is open without a ticket and `ticket` `H:4868` is `failed`
- **WHEN** a `force` run repairs
- **THEN** one `retry_create {from: reconcile}` keyed `H:4868` SHALL be signalled

### Requirement: RCN-16 — Repair of marked_no_link

For a `marked_no_link` issue T whose `Aegis ID` names `(H, E)`, a `force` run SHALL: when `link.<H>` is open in
episode E without a ticket, signal `retry_create {from: "reconcile"}` to `ticket` `<H>:<E>` (RCN-15), whose create is
answered with T by marker (`reused: true`) and attached through the normal path (TKM-4); when `link.<H>` carries another
ticket T' in episode E, close T as a duplicate of T' by `youtrack.link_issues {issue: T, other: T', link_type:
<commands.relink.link_type>, direction: "outward"}` (YTE-11) followed by `youtrack.set_state {issue: T, state:
<commands.relink.state>, only_if: <reconcile.unresolved_states>}` (YTE-10); otherwise (episode closed or superseded)
call `youtrack.set_state {issue: T, state: <commands.close.state>, only_if: <reconcile.unresolved_states>}`. The values
come from the commands settings (CMD-15, validated against YTE-20), so a repair writes the same state and link type as
the `close` and `relink` commands.

#### Scenario: Lost race leaves a duplicate
- **GIVEN** SRE-12 carries `Aegis ID` `aegis2i<H>e4868` and `link.H` episode 4868 carries SRE-11
- **WHEN** a `force` run repairs
- **THEN** SRE-12 SHALL be linked `duplicates` to SRE-11 and set to `Duplicate`

### Requirement: RCN-17 — Repair of ticket_unbound

For a `ticket_unbound` ticket T, a `force` run SHALL: when one or more links listed in `ticket.<T>` still reference T
but are already bound to another ticket (the link record is present and carries a ticket other than T), close T as a
duplicate of the ticket T' carried by the first of those links in the list order of `ticket.<T>` (YT-5; owner
Q-2946), by `link_issues {issue: T, other: T', link_type: <commands.relink.link_type>, direction: outward}` then
`set_state {issue: T, state: <commands.relink.state>}`, as RCN-16; when every listed link is absent, call `youtrack.set_state {issue: T, state: <commands.close.state>, only_if:
<reconcile.unresolved_states>}`. It SHALL NOT change the index `ticket.<T>` (YT-5) or the link record.

#### Scenario: Index points to a relinked link
- **GIVEN** `ticket.SRE-12` lists only `link.H`, `link.H` carries SRE-40 and SRE-12 is unresolved
- **WHEN** a `force` run repairs
- **THEN** SRE-12 SHALL be linked `duplicates` to SRE-40 and set to `Duplicate`, and `ticket.SRE-12` SHALL stay unchanged

#### Scenario: Several listed links bound to other tickets
- **GIVEN** SRE-12 is unresolved, `ticket.SRE-12` lists `link.X`, `link.H` and `link.K` in this order, `link.X` is absent, `link.H` carries SRE-40 and `link.K` carries SRE-55
- **WHEN** a `force` run repairs the `ticket_unbound` finding for SRE-12
- **THEN** SRE-12 SHALL be linked `duplicates` to SRE-40 (the ticket of `link.H`, the first listed link bound to another ticket) and set to `Duplicate`, and no write SHALL name SRE-55
