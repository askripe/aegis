# Commands Specification

## Purpose

Define the `command` module: it reads YouTrack comments delivered by ingress, executes only strictly formatted and
permitted commands, at most once per comment, never reacts to aegis's own output, stays silent on unknown verbs and
denied authors, dispatches each command as a signal, a closure trigger or a reconciliation request, and replies through
the YouTrack effector. Telegram commands are out of this change (TODO, CMD-13).

## Requirements

### Requirement: CMD-1 — Process type

`processes/command.yaml` SHALL define root type `command` started by `aegis.in.youtrack.comment` (key
`"yt:" + comment_id`) (ING-2, ING-10), closed lifetime, `max_slots` 4, waiting signals `aegis.wait.command` (EFC-17), signals `aegis.sig.command` (keyed `yt:<comment_id>`, carrying `close_result`, `relink_result` and `undo_result` from `link` as the answers of its group operations, LNM-8, LNM-14, LNM-17),
targets `youtrack.comment`, `youtrack.set_state` (YTE-10), `youtrack.link_issues` (YTE-11) and `store.get` (REG-14). It
SHALL declare no Telegram start subject and no `aggregate` target (CMD-13).

#### Scenario: Comment hook
- **WHEN** comment 8-123 on OPS-12 arrives
- **THEN** the root key SHALL be `yt:8-123`

### Requirement: CMD-2 — Dedup by source id

A start for an existing or terminal `command` record SHALL be dropped (`already_started`, `terminal_process`). The
`command` record SHALL stay in the `proc` bucket (`aegis_proc`) under the runtime's record key for type `command` and
the root key of CMD-1 (`yt:<comment_id>`); it declares no record location (STR-7) and
command dedup needs no new bucket and no new data-bucket prefix (IF-14). The dedup horizon SHALL be the `aegis_proc`
TTL (7 d, EFR-21). To stay safe beyond that horizon, a start whose source time (`created_ms` of the comment, carried in the
hook `body`, ING-3) is older than `commands.max_age` (default 1 h, range 1 min–24 h) at `event.at` SHALL be
declined with reason `stale`; since `max_age` is far below the horizon, a redelivery inside the horizon is dropped by
the record and one after it by `stale`. Edited comments are covered by CMD-20.

#### Scenario: Hook delivered twice by two ingress replicas
- **WHEN** comment 8-123 arrives twice with different hook ids
- **THEN** the command SHALL run once

#### Scenario: Hook re-delivered after the record vanished
- **GIVEN** comment 8-123 was created 9 days ago and its `command` record is gone
- **WHEN** its hook is delivered again
- **THEN** the start SHALL be declined `stale` and nothing SHALL be dispatched

### Requirement: CMD-3 — Own-output loop guard

A YouTrack comment whose `author_login` equals the own YouTrack identity (`commands.self.youtrack_login`, defaulting to
the YouTrack effector's manifest `identity`, REG-3, YTE-13), or whose last non-empty line is an aegis comment marker line of
YTE-2 (`Aegis-<Kind>-ID: <value>` with `<Kind>` `Enrichment` or `Comment`; the issue marker is the `Aegis ID` field, not a
line, Q-2911, Q-2912), SHALL decline the start with
reason `self`, and no reply SHALL be sent. A marker line anywhere else in the text (for example a quoted aegis comment
followed by a human command) SHALL NOT make the comment own output; such a comment SHALL be parsed under CMD-4.

#### Scenario: aegis reply comes back as a hook
- **WHEN** the hook for aegis's reply comment 8-124, ending with its `Aegis-Comment-ID:` line, arrives
- **THEN** no `command` record SHALL be written and no reply SHALL be sent

#### Scenario: Human quotes an aegis comment
- **GIVEN** `ivanov` quotes an aegis comment including its marker line and adds `/aegis refresh` as the first line
- **WHEN** the hook arrives
- **THEN** the start SHALL NOT be declined `self` and the command SHALL be parsed

### Requirement: CMD-4 — Strict grammar

Only a text whose first line matches `^/aegis ([a-z]+)((?: [A-Za-z0-9._:-]+){0,3})\s*$` SHALL be a command; any
other text SHALL decline with `not_command` and no reply. Leading whitespace, other prefixes or mentions SHALL NOT be
accepted; a `@name` suffix after `/aegis` SHALL decline with `not_command`. Lines after the first SHALL be ignored.
The argument pattern admits the flag `--force` (CMD-19).

#### Scenario: Prose mentioning aegis
- **WHEN** a comment reads `please /aegis refresh`
- **THEN** it SHALL decline with `not_command`

#### Scenario: Force flag
- **WHEN** a comment's first line reads `/aegis check --force`
- **THEN** it SHALL be parsed as verb `check` with argument `--force`

### Requirement: CMD-5 — Closed verb set

Verbs SHALL be exactly `help`, `status`, `refresh`, `snooze <dur>`, `unsnooze`, `check [<scope>] [--force]`,
`recreate`, `close` and `relink <ticket>` (Q-2896), with the argument rules of design §8 (`snooze` duration
`^[0-9]{1,3}[mhd]$` within 15m–7d; `check` scope `all` or a ticket id, default `all`; `relink` exactly one ticket id
`^[A-Z][A-Z0-9]+-[0-9]+$` other than the comment's issue; every other verb takes no argument). `recreate` requests
`retry_create` (TKM-15), which is only a manual lever: no automatic path requests it. An unknown verb or bad argument
SHALL record `rejected` and SHALL produce no YouTrack comment at all (Q-2898); the attempt SHALL only be logged (CMD-14)
and counted in the command metric of the observability capability. There SHALL be no verb that clears a rate-limit
pause (no `rate_reset`, Q-2896): rate limiting belongs to the effector.

#### Scenario: Unknown verb
- **WHEN** `/aegis reopen` arrives from any author
- **THEN** no dispatch SHALL happen, no comment SHALL be written and `command rejected` SHALL be logged

#### Scenario: Bad argument
- **WHEN** `/aegis snooze 30d` arrives from an allowed author
- **THEN** it SHALL record `rejected` and no comment SHALL be written

#### Scenario: No rate reset verb
- **WHEN** `/aegis rate_reset` arrives from an allowed author
- **THEN** it SHALL fail the grammar or verb set, record `rejected`, write no comment and leave the limiter unchanged

### Requirement: CMD-6 — Rights

Each verb SHALL have an allowlist of YouTrack logins in `settings/commands.yaml` (`verbs.<verb>.allow`, Q-2897).
Defaults SHALL be: `help` and `status` `["*"]` (anyone whose comment reached the issue, that is anyone who can write
to it); `refresh`, `snooze`, `unsnooze`, `check` (with or without `--force`), `close` and `relink` an explicit list
(empty until configured); `recreate` the empty list. Rights SHALL be checked before any store read or reply. A denied
command SHALL record `denied` and SHALL produce no YouTrack comment (Q-2898); it SHALL only be logged (CMD-14) and
counted. Telegram rights are out of this change (TODO).

#### Scenario: Unlisted author
- **WHEN** `ivanov` writes `/aegis snooze 2h` and is not in `snooze`
- **THEN** no snooze SHALL be signalled and no comment SHALL be written

#### Scenario: Status for anyone
- **GIVEN** `verbs.status.allow` is the default
- **WHEN** `petrov`, not listed anywhere, writes `/aegis status` on OPS-12
- **THEN** the status SHALL be read and replied

#### Scenario: Recreate not allowed by default
- **GIVEN** `verbs.recreate.allow` is not configured
- **WHEN** `/aegis recreate` is written on OPS-12
- **THEN** the command SHALL be `denied`, no `retry_create` SHALL be signalled and no comment SHALL be written

### Requirement: CMD-7 — Ticket binding

A command SHALL bind to the issue of its comment; a ticket argument SHALL NOT rebind it (the `relink` argument is the
target, not the binding, CMD-17). Binding a command to a ticket from another channel is out of this change (Telegram
TODO, B-1.4).

#### Scenario: Comment binding
- **WHEN** `/aegis snooze 2h` is written on OPS-12
- **THEN** the command SHALL bind to OPS-12

### Requirement: CMD-8 — Aegis ticket check

Every verb other than `help` and `check` with scope `all` SHALL first call `store.get` (REG-14) with `{bucket_alias: "data", key:
"ticket.<T>"}` (IF-14), then `{bucket_alias: "data", key: "link.<H>"}` for each link listed in the index in turn (YT-5,
STR-7; several links may be bound to one ticket after `relink`, LNM-14) and, for `refresh` and
`status`, `{bucket_alias: "proc", key}` for the `enrich` record of `T`. `status` SHALL report only the chain of LNM-15
(link, episode, ticket) for each listed link plus the enrichment state, never relations between links. The listed
links that are open and carry `T` are the current links of `T`; `snooze`, `unsnooze`, `recreate` and `relink` SHALL
dispatch to each current link (one signal per link, keyed by its `H` or `<H>:<E>`). A ticket not indexed by aegis
(`absent`) SHALL reply `not an aegis ticket` and dispatch nothing; when no listed link carries `T` while open the
command SHALL reply `not the current ticket`; `close` and `relink` when no listed link is open SHALL reply `link not
open`; `refresh` without a non-terminal `enrich` record SHALL reply `enrichment not active` and dispatch
nothing. The `store.get` result SHALL be the trigger of the next read or of the dispatch transition.

#### Scenario: Foreign ticket
- **WHEN** `/aegis refresh` is written on OPS-999 without `ticket.OPS-999`
- **THEN** no refresh signal SHALL be sent

#### Scenario: Refresh without enrichment
- **GIVEN** `ticket.OPS-12` exists and no `enrich` record for OPS-12
- **WHEN** an allowed `/aegis refresh` on OPS-12 is accepted
- **THEN** the reply SHALL say enrichment is not active and no `aegis.enrich.refresh` SHALL be emitted

### Requirement: CMD-9 — Dispatch

Dispatch SHALL be only: signal `aegis.ticket.snooze {ticket, link, episode, until, by}` keyed `<H>:<E>` of the
current episode (TKM-11), and for `unsnooze` the same signal with `until` 0; signal `retry_create {from: "command", by}`
on `aegis.sig.ticket` keyed `<H>:<E>` of the current episode (TKM-15); signal `aegis.enrich.refresh {ticket, by}` keyed
`T`; publish `aegis.reconcile.request` (CMD-19); the `close` group operation of CMD-16 and the `relink` group operation
of CMD-17 (the link steps, the final YouTrack write step and the `commit`/`undo` of both are performed by the runtime,
EFR-28, Q-2955, Q-2956); the closure trigger of CMD-18; or, for `status`, the `store.get` calls of CMD-8. Signals SHALL
carry the cross-process signal message id `sig:<pid>:<event.id>:<n>`. All emissions SHALL go through the pending path.
The module SHALL NOT signal `closure` or send `link` any signal other than the `close` and `relink` steps of its group
operations (sent by the runtime, which also performs their write step and sends `commit` and `undo` on the module's
behalf, EFR-28, LNM-17).

#### Scenario: Snooze dispatch
- **GIVEN** OPS-12 belongs to `link.H` episode 4868
- **WHEN** an allowed `/aegis snooze 2h` on comment 8-123 is accepted
- **THEN** one `aegis.ticket.snooze` keyed `H:4868` SHALL be emitted with message id `sig:<pid(command yt:8-123)>:<event.id>:0` and the reply SHALL say the snooze was requested

#### Scenario: Recreate dispatch
- **GIVEN** `ivanov` is allowed `recreate` and OPS-12 belongs to `link.H` episode 4868
- **WHEN** `/aegis recreate` on OPS-12 is accepted
- **THEN** one `retry_create {from: command, by: ivanov}` keyed `H:4868` SHALL be emitted and the reply SHALL say the request was accepted

### Requirement: CMD-10 — Reply through effectors

A reply SHALL be sent only through `youtrack.comment` on the command's issue, with the comment marker of YTE-2/YTE-3
(`marker_kind` `Comment`, value `v2:command:<comment_id>`), class essential, never through `aggregate` (AGG-1). Only an
accepted command (allowed author, known verb, valid argument) SHALL be replied to (CMD-5, CMD-6). A reply SHALL quote
the verb and the outcome as far as `command` knows it: `snooze`, `unsnooze`, `refresh` and `recreate` reply that the
request was accepted, `close` and `relink` reply after their group operation has ended — its last step is the
YouTrack write (CMD-16, CMD-17, Q-2955, Q-2956), `check` replies
nothing itself (the gate or run replies, RCN-2, RCN-7). The YouTrack effector owns the eventual outcome of the reply
write; `command` publishes it and waits only for the one final event. A reply failure SHALL NOT undo the dispatch.

#### Scenario: Reply fails
- **WHEN** the snooze signal was emitted and `youtrack.comment` fails terminally
- **THEN** the snooze SHALL stay in effect and `reply failed` SHALL be logged

### Requirement: CMD-11 — Waiting reaction

A reply slot SHALL be armed with deadline `commands.reply_max_wait` (default 10 min). A waiting signal on
`aegis.wait.command` (EFC-17, RLM-9) SHALL be handled by the reaction `defer`: the slot SHALL stay armed with its
deadline and `not_after` unchanged (EFR-25); `command` SHALL use neither `skip` nor `change`. A wait beyond the
deadline SHALL end as `expired` through `not_after ≤ deadline` or by the slot `timeout` result (EFR-10), and that
result SHALL be the trigger that ends the process with outcome `reply_skipped`.

#### Scenario: YouTrack limited
- **WHEN** a waiting signal says the YouTrack reply starts 15 min ahead
- **THEN** the slot SHALL stay armed and the `expired` or `timeout` result SHALL end the process with `reply_skipped`

### Requirement: CMD-12 — Cost bounded by the target

A command SHALL add no work beyond the target's own bounds: `check` SHALL be bounded by RCN-2 (one run per scope,
`min_interval` for requests), `refresh` by ENR-8 `min_interval` and ENR-9 `max_slices`, `snooze` by its range, `recreate` by TKM-15, `close` and `relink` by the idempotent YouTrack writes of YTE-10 and
YTE-11. The
module SHALL keep no per-author counter.

#### Scenario: Repeated check
- **WHEN** `/aegis check` is written twice within 5 min
- **THEN** the second request SHALL be declined by the gate (RCN-2) with `already_running` or `recent` and the gate SHALL reply to the second comment

### Requirement: CMD-13 — Telegram out of this change

The Telegram command path SHALL NOT exist in this change: no Telegram start subject, no Telegram reply family, no
Telegram rights or settings. It is a TODO (fine-grained Telegram rights and their configuration, ticket binding B-1.4,
exposure and delivery B-7). Adding it later SHALL be a new change.

#### Scenario: Telegram hook path absent
- **WHEN** a request arrives on `/v1/telegram/<bot>`
- **THEN** ingress SHALL answer 404 and no `command` record SHALL be written

#### Scenario: Telegram start subject declared
- **WHEN** `processes/command.yaml` declares a Telegram start subject
- **THEN** load SHALL fail

### Requirement: CMD-14 — Audit records

Every `command` transition SHALL emit an outcome record (logged by the host): INFO `command accepted` /
`command rejected` / `command denied` / `command declined` with
`source` (`youtrack`), `key`, `verb`, `author`, `ticket`, `outcome` and `reason`, never the full text. `reason` SHALL be
`unknown_verb` or `bad_argument` for `rejected` (CMD-4, CMD-5), the allowlist miss for `denied` (CMD-6) and `self`,
`not_command` or `stale` for `declined` (CMD-2, CMD-3); the command metric mirrors `outcome` and the `rejected` reason as
one bounded label (OBS-10). Starts dropped as `already_started` (including an edited comment, CMD-20) are host-level
drops, not command outcomes. Silent outcomes (`rejected`, `denied`, CMD-5, CMD-6) SHALL be visible only through these records
and the command metric.

#### Scenario: Accepted
- **WHEN** a snooze is dispatched
- **THEN** one `command accepted` record SHALL be logged

#### Scenario: Unknown verb recorded with reason
- **WHEN** `/aegis reopen` arrives
- **THEN** one `command rejected` record with `reason: unknown_verb` SHALL be logged

### Requirement: CMD-15 — Settings

`settings/commands.yaml` SHALL hold `self.youtrack_login`, `verbs.<verb>.allow`, `reply_max_wait`, `max_age`,
`close.state` (default `Done`), `relink.state` (default `Duplicate`) and `relink.link_type` (default `duplicates`),
validated at load. An allowlist entry for a verb not in CMD-5 SHALL fail load; a state or link type not listed in
`youtrack.allowed_states` / `youtrack.allowed_link_types` (Q-2913) SHALL fail load; the keys `reply_unknown`,
`reply_denied` and any Telegram key SHALL fail load.

#### Scenario: Unknown verb in settings
- **WHEN** `verbs.rate_reset` is configured
- **THEN** settings load SHALL fail

#### Scenario: State not writable
- **GIVEN** `youtrack.allowed_states` is `[Done, Duplicate]`
- **WHEN** `close.state` is `Fixed`
- **THEN** settings load SHALL fail

### Requirement: CMD-16 — Close verb

An accepted `close` on `T` (CMD-6, CMD-8) SHALL close every current link of `T` as one all-or-nothing group operation
of the runtime (EFR-28, Q-2956) and write YouTrack as the operation's last step: output member `group {op, kind: close,
ticket: T, steps, write}` with, in the list order of `ticket.<T>` (YT-5), one step per current link carrying
`close {ticket: T, episode: E, from: "command", op}` on `aegis.sig.link` keyed `H` (LNM-8), and `write`
`[{slot, target: youtrack.set_state, args: {issue: T, state: <close.state>}, timeout}]` (YTE-10). The runtime closes the
links through the group's `aegis.sig.link` steps (each holds its `aegis.ticket.closed` until `commit`, LNM-17), then performs the write, then `commit`. On outcome
`committed` `command` SHALL reply `closed as <state>` and publish a state notification only under CMD-18; on outcome `skipped` (no
current link carried `T`) it SHALL reply with the reason of the first step and write nothing to YouTrack; on outcome
`compensated` or `compensation_failed` (a link step failed, or the YouTrack write failed finally — its final failure
reopens the links the operation closed, LNM-17, Q-2956) it SHALL reply `close failed` with the reason. Repeated failures
halt the `command` type (EFR-29). `command` SHALL NOT retry or reconcile the write itself (the effector owns its
eventual outcome, EFC-18).

#### Scenario: Close accepted
- **GIVEN** `ivanov` is allowed `close` and OPS-12 is the open ticket of `link.H` episode 42
- **WHEN** `/aegis close` on OPS-12 is accepted and the group operation commits
- **THEN** `link.H` SHALL have been closed before the `youtrack.set_state OPS-12 Done` write, `aegis.ticket.closed` SHALL be emitted with the commit, and the reply SHALL say `closed as Done`; the notification follows CMD-18

#### Scenario: Close refused by workflow
- **WHEN** the group's `set_state` write ends finally `failed` `permanent`
- **THEN** the runtime SHALL reopen the links the operation closed (`link.H` open again), no closure trigger SHALL be emitted, no `aegis.ticket.closed` SHALL have been published and the reply SHALL say `close failed`

### Requirement: CMD-17 — Relink verb

An accepted `relink <T2>` on `T` (CMD-6, CMD-8) SHALL move every current link `H` of `T` (open with `T` in
episode `E`) to `T2` («relink переносит их все», Q-2942) as one all-or-nothing group operation of the runtime (EFR-28,
Q-2945) and write YouTrack as the operation's last step: output member `group {op, kind: relink, ticket: T, steps,
write}` with, in the list order of `ticket.<T>` (YT-5), one step per current link carrying `link` `relink {from:
command, ticket: T, to: T2, episode: E, by, op}` on `aegis.sig.link` keyed `H` (LNM-14), and `write`
`[{slot, target: youtrack.link_issues, args: {issue: T, other: T2, link_type: <relink.link_type>, direction: outward},
timeout}, {slot, target: youtrack.set_state, args: {issue: T, state: <relink.state>}, timeout}]` (YTE-10, YTE-11) —
the YouTrack writes are performed by the runtime in this order after every link step is `done`, before `commit`
(Q-2955: «запись в YouTrack при relink … последний шаг групповой операции»). A target `T2` already bound to other links
SHALL NOT be refused (Q-2935). On outcome `skipped` (every current link answered `rejected` `stale`) it SHALL reply
with the reason (`stale`); the write SHALL NOT be performed. On outcome `committed` (every current link `relinked` and
both writes `ok`) it SHALL reply `relinked to <T2>` and publish a state notification for `T` only under CMD-18.
Every moved link already carries `T2`, so a later resolution of `T` cannot close it (`LNM-8`). On outcome
`compensated` or `compensation_failed` (a link failed, or a YouTrack write failed finally — its final failure makes the
runtime move the links back, LNM-17, Q-2955) it SHALL reply `relink failed`; repeated failures halt the `command` type
(EFR-29). `command` SHALL NOT undo moves itself.

#### Scenario: Relink accepted
- **GIVEN** OPS-12 is the open ticket of `link.H` episode 42 (OPS-40 may already be bound to other links)
- **WHEN** an allowed `/aegis relink OPS-40` on OPS-12 is accepted and the group operation commits
- **THEN** `link.H` SHALL carry OPS-40, the writes `link_issues` `duplicates` and `set_state` `Duplicate` SHALL have been the last step of the operation, OPS-12 SHALL get link `duplicates` to OPS-40 and state `Duplicate`, and the reply SHALL say `relinked to OPS-40`

#### Scenario: Relink of two links
- **GIVEN** OPS-12 is bound to `link.A` and `link.B`, both open with OPS-12
- **WHEN** an allowed `/aegis relink OPS-40` on OPS-12 is accepted, both links answer `relinked` and both writes end `ok`
- **THEN** `link.A` and `link.B` SHALL both carry OPS-40, OPS-12 SHALL get link `duplicates` to OPS-40 and state `Duplicate`, a subsequent resolution notification for OPS-12 SHALL close neither link, and the reply SHALL say `relinked to OPS-40`

#### Scenario: One link fails during relink
- **GIVEN** OPS-12 is bound to `link.A` and `link.B` and `link.A` answered `relinked`
- **WHEN** `link.B` does not answer within two step waits
- **THEN** the runtime SHALL send `undo` to `link.A`, `link.A` SHALL carry OPS-12 again, no YouTrack write SHALL be sent and the reply SHALL say `relink failed`

#### Scenario: The relink write fails finally
- **GIVEN** OPS-12 is bound to `link.A` and `link.B`, both answered `relinked`, and the `link_issues` write ended `ok`
- **WHEN** the `set_state` write ends finally `failed` `permanent`
- **THEN** the runtime SHALL send `undo` to `link.B` and then to `link.A`, both SHALL carry OPS-12 again, no `commit` SHALL be sent, no closure trigger SHALL be emitted and the reply SHALL say `relink failed`

#### Scenario: Relink rejected as stale
- **WHEN** every current link answers `rejected` `stale`
- **THEN** no YouTrack write SHALL be sent and the reply SHALL name the reason

### Requirement: CMD-18 — Closure trigger from commands

After the `close` or `relink` group has committed (`EFR-28`), `command` SHALL publish a synthetic resolution through the pending path only if its final event carries `changed_at` from the successful YouTrack write (`YTE-4`, `YTE-10`). It SHALL use `aegis.in.youtrack.state` (`ING-10`), message id `cmdclose:<root key>`, and the `ING-3` hook envelope with `principal: "aegis"`, `source: "youtrack"` and `type: "state"`. The body SHALL identify the original ticket, carry `resolved: true`, the written state, `by`, `source: "command"` and the resolution time in `changed_at`. If the final event lacks `changed_at`, the group result and normal reply SHALL stand without a synthetic resolution. Command link changes use the group's `aegis.sig.link` steps. `command` SHALL NOT signal `closure` directly. Post-commit notifications follow `CLM-12`, `CLM-15` and `CLM-16`.

#### Scenario: Committed group without a resolution time
- **GIVEN** a `close` or `relink` group commits and its final event omits `changed_at`
- **WHEN** `command` handles the result
- **THEN** the committed group result SHALL stand, the normal success reply SHALL be emitted, and no synthetic resolution SHALL be published

#### Scenario: Close produces one closure
- **GIVEN** `/aegis close` on OPS-12 ended `ok` (its group operation committed)
- **WHEN** both the synthetic resolution `source: command` and the YouTrack workflow hook arrive
- **THEN** every link bound to OPS-12 (`ticket.OPS-12`) SHALL have been closed exactly once, by the group operation of CMD-16, and the resolution and the hook SHALL close none again (the close steps are answered `rejected closed`, CLM-15)

#### Scenario: Relink closes the old ticket only
- **GIVEN** `link.H` was relinked from OPS-12 to OPS-40
- **WHEN** the synthetic resolution for OPS-12 reaches `closure`
- **THEN** `link` SHALL answer `rejected` `stale` and `link.H` SHALL stay open with OPS-40; a later resolution of OPS-40 SHALL close `link.H` and every other link bound to OPS-40

### Requirement: CMD-19 — Check and check --force

`/aegis check [<scope>]` without `--force` SHALL publish `aegis.reconcile.request {scope, mode: "report", by, reply_to:
{source: "youtrack", issue, comment_id}}` (RCN-1) with message id `rcnreq:cmd:<root key>`: a report of all finding
categories (RCN-4), not only lost items, with no repair. `/aegis check [<scope>] --force` SHALL publish the same
request with `mode: "force"`, which repairs all five categories `sent_no_done`, `link_no_ticket`, `marked_no_link`,
`state_mismatch`, `ticket_unbound` by their per-category actions (RCN-8, RCN-9) with no global repair switch (Q-2901,
Q-2902). Both forms SHALL require the `check` allowlist (CMD-6). The same reconciliation also runs by cron and, by
setting, at host start (RCN-1).

#### Scenario: Plain check reports
- **WHEN** an allowed `/aegis check` is accepted
- **THEN** one `aegis.reconcile.request` with `scope: all` and `mode: report` SHALL be published

#### Scenario: Forced check repairs
- **WHEN** an allowed `/aegis check OPS-12 --force` is accepted
- **THEN** one `aegis.reconcile.request` with `scope: OPS-12` and `mode: force` SHALL be published

#### Scenario: Force by an unlisted author
- **WHEN** `petrov`, not in `verbs.check.allow`, writes `/aegis check --force`
- **THEN** nothing SHALL be published and no comment SHALL be written

### Requirement: CMD-20 — Edited comment does not run again

An edit of a comment SHALL NOT run its command again, whatever the new text (Q-2899): a hook for an edited comment
carries the same comment id and SHALL be dropped by CMD-2 (`already_started`) or, after the record horizon, declined
`stale` by its original `created_ms`. `command` SHALL NOT try to tell an edit from a redelivery, and no separate edit
outcome SHALL exist. A corrected command SHALL need a new comment.

#### Scenario: Typo corrected by edit
- **GIVEN** comment 8-123 `/aegis snoze 2h` was rejected
- **WHEN** it is edited to `/aegis snooze 2h`
- **THEN** no snooze SHALL be signalled and no comment SHALL be written
