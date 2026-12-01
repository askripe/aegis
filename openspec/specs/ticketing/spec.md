# Ticketing Specification

## Purpose

Define how link events create, index and attach YouTrack issues, update existing issues and bridge already-resolved tickets into the reverse channel.

## Requirements

### Requirement: YT-1 — Ticket consumer

Ticketing SHALL run as process type `ticket` (TKM-1) on consumer `proc-ticket`. The v1 ordered `ticket` procedure and
the in-core YouTrack client SHALL run unchanged until cleanup (MIG-7) and SHALL then be removed; no v2 requirement
restates their behaviour.

#### Scenario: Module host runs ticketing
- **WHEN** `aegis.link` with `opened: true` arrives after cutover (MIG-6)
- **THEN** it SHALL start a `ticket` root and no ordered procedure SHALL handle it

#### Scenario: Ticketing starts
- **WHEN** a host enabling process type `ticket` is started
- **THEN** consumer `proc-ticket` SHALL listen on `aegis.link`

### Requirement: YT-2 — Ticketing input

Ticketing SHALL use only the `aegis.link` v2 payload (LNK-9), its own record and call results. It SHALL NOT read the
link, the record or the alert from the store.

#### Scenario: Creation needs no reads
- **WHEN** `ticket` starts
- **THEN** its first transition SHALL arm `create_issue` from the event payload alone

#### Scenario: Link event is processed
- **WHEN** a valid `aegis.link` payload arrives
- **THEN** ticketing SHALL base its decision on the `aegis.link` payload, its own record and call results, without reading the link, the record or the alert from the store

### Requirement: YT-3 — Ticket-readable link

Ticketing SHALL learn the link only from the `aegis.link` payload (LNK-9: `link`, `episode`, `ticket`, `opened`) and
from `attach` answers; it SHALL NOT read the link record. An empty `ticket` SHALL mean no attached ticket. (Was: the
ticket procedure read the JSON link value at `link.<H>`.)

#### Scenario: Repeat carries the attached ticket
- **WHEN** `aegis.link` arrives with `opened: false` and `ticket` `OPS-12`
- **THEN** `ticket` SHALL use OPS-12 without a store read

#### Scenario: Open link has null ticket
- **WHEN** ticketing receives an `aegis.link` payload for an open link whose `ticket` is JSON null
- **THEN** it SHALL fail validation rather than treat the link as ticketless

### Requirement: YT-4 — Attach ticket to open link

Ticketing SHALL attach a created or found issue only by signalling `attach` to `link` (LNM-7); it SHALL NOT write a
link.

#### Scenario: Issue created
- **WHEN** `create_issue` returns OPS-12
- **THEN** `ticket` SHALL emit signal `attach {OPS-12, episode}` and move to `attaching`

#### Scenario: New issue is attached
- **WHEN** issue T is created for open episode E
- **THEN** `ticket` SHALL signal `attach {T, E}` to `link` and SHALL NOT write the link itself

### Requirement: YT-5 — Ticket index

The v1 index key `ticket.<issue>` (MIG-1) in the data bucket SHALL list every link bound to the issue: value
`{"link":"<first link key>","links":["<link key>",...]}`, where `link` is the first bound link, kept unchanged so that
v1 still reads it (MIG-1, MIG-8), and `links` holds every link ever bound to the issue by attach (LNM-7) or relink
(LNM-14), in binding order (Q-2935: several links may point to one ticket). It SHALL be written only by `link`
through the `add_link` side write of EFR-4 (create when absent, otherwise add the link unless already listed), and
SHALL never lose an entry or be deleted. A v1 value without `links` SHALL be read as `links` = [`link`]. Readers SHALL
treat a listed link as bound to the issue only while `link.<H>` carries the issue (a link relinked away stays listed).

#### Scenario: Index exists
- **WHEN** an attach is replayed
- **THEN** the index SHALL be kept unchanged

#### Scenario: Index already exists on redelivery
- **WHEN** `link` adds `link.<H>` to an index key `ticket.<issue>` at attach that already lists it
- **THEN** it SHALL retain the existing value and continue

#### Scenario: Second link bound by relink
- **GIVEN** `ticket.OPS-40` = `{"link":"link.K","links":["link.K"]}`
- **WHEN** `link.H` is relinked to OPS-40 (LNM-14)
- **THEN** `ticket.OPS-40` SHALL be `{"link":"link.K","links":["link.K","link.H"]}`

### Requirement: YT-6 — Ticket creation commit order

Issue creation (effector) SHALL precede the attach signal; the link commit SHALL include the index side write (`add_link`, YT-5) and the TEV-1
pending item (TEV-2); TEV-1 SHALL be published only after the link commit.

Change: against the enrichment text (create → index → `ticket_created.<T>` outbox entry → link update in one ordered
delivery, failure of the index or outbox write fails the run), the index put and the ticket-created event are now items
of the `link` attach CAS commit (LNM-7), and the `ticket` process only signals `attach` after the create.

#### Scenario: Link commit fails
- **WHEN** the attach CAS conflicts
- **THEN** no index put and no TEV-1 SHALL be applied for that evaluation and the signal SHALL be re-evaluated

#### Scenario: Index write fails
- **WHEN** issue creation succeeds and the `link` attach commit carrying the index put fails
- **THEN** no TEV-1 SHALL be published and the ticket id SHALL NOT be written into the link

### Requirement: YT-7 — Issue summary

A new issue summary SHALL be `test AEGIS-<episode padded to at least 8 bytes> <alertname>`. Episodes already eight bytes or longer SHALL not be truncated.

#### Scenario: Short episode

- **WHEN** episode is `4868` and alertname is `AegisRoute`
- **THEN** the summary SHALL be `test AEGIS-00004868 AegisRoute`

### Requirement: YT-8 — Issue description

**Legacy — historical reference.** The v1 ticket procedure built `<externalURL>\n\n<status>  <alertname>  since <startsAt>` from the stored Alertmanager notification and selected alert. Native v2 uses [YT-20](#requirement-yt-20--v2-issue-description).

### Requirement: YT-20 — v2 issue description

The native `ticket` process SHALL build a new issue description from the `aegis.link` payload (`LNK-9`, `YT-2`). The description SHALL be `<externalURL>\n\n<status>  <alertname>  since <starts_at>`, with the four named string fields from that event. Required-field validation follows `YT-10`.

#### Scenario: Description from the link event

- **GIVEN** a ticketless `aegis.link` event with `externalURL` `https://alerts.example`, `status` `firing`, `alertname` `AegisRoute` and `starts_at` `2026-11-22T10:00:00Z`, with the remaining creation fields valid
- **WHEN** the process arms the initial `create_issue`
- **THEN** its description SHALL be `https://alerts.example\n\nfiring  AegisRoute  since 2026-11-22T10:00:00Z` without reading the stored notification

#### Scenario: Missing or empty event URL

- **GIVEN** two otherwise valid ticketless link events, one missing `externalURL` and one carrying an empty string
- **WHEN** each is evaluated independently for creation
- **THEN** the missing URL SHALL cause the first creation to be declined and the second description SHALL start with two newline characters

### Requirement: YT-9 — Existing-ticket comment

Each Alertmanager repeat contribution SHALL use `Alertmanager: <status>  <alertname>  since <startsAt>` with the specified spacing. In the native v2 `ticket` process this text is the item payload. RV-18, TKM-7 and the aggregation capability define when and how YouTrack receives the resulting comment.

#### Scenario: Repeat text is submitted for aggregation

- **WHEN** a repeat qualifies for a comment under RV-18
- **THEN** the aggregation item SHALL carry the required text exactly, using the selected alert's start timestamp

### Requirement: YT-10 — Branch-specific required fields

Ticketing SHALL validate text fields only in the branch that uses them. A missing, null or non-string required field SHALL fail that branch; a present empty string SHALL be used unchanged, subject to the snapshot size rules in `TKM-14`. The native create path requires a string `runbook_url` even though `YT-20` does not use it to format the description.

#### Scenario: Resolved ticket and incomplete comment fields

- **WHEN** an existing ticket is resolved but the alert lacks a comment-only field
- **THEN** ticketing SHALL publish closure without evaluating the unused comment text

### Requirement: YT-11 — Ticketing state behaviour

`ticket` states SHALL be `creating`, `attaching`, `open`, `failed` and terminal `closed`. There SHALL be no
`confirming` state and no `failed_create` state with an `uncertain` reason: the outcome of a create is owned by the
YouTrack effector (TKM-3). Repeats SHALL be polled only in `open` (RV-16).

#### Scenario: Repeat while creating
- **GIVEN** `ticket` is `creating`
- **WHEN** a repeat `aegis.link` arrives
- **THEN** it SHALL be counted in `data.pending_repeat` and SHALL NOT poll

#### Scenario: Closed link event arrives
- **GIVEN** `ticket` is `closed`
- **WHEN** a repeat `aegis.link` arrives
- **THEN** it SHALL be ignored without contacting YouTrack

### Requirement: YT-12 — Ticketing failure boundary

Only a definite rejection by YouTrack of `create_issue` (effector result class `invalid`, `precondition` or
`unauthorized`) SHALL move the record to `failed` with `data.fail_reason` `terminal` and emit outcome `ticket failed`
with class and code; the next repeat SHALL re-arm creation (TKM-2) and `retry_create` (TKM-15) MAY re-arm it at once.
A create that the effector has accepted SHALL never be reported to `ticket` as uncertain (TKM-3); a create result
`expired` or a `create` slot timeout SHALL keep the record in `creating` and re-arm the create with the same marker
under TKM-2, and only after `ticket.create_retries` re-arms SHALL move to `failed` with `fail_reason` `overdue`. A
create result `failed` `permanent` `write_not_confirmed` (EFC-18, YTE-22: the write was not found after
`youtrack.repeat_max` reliable misses) SHALL move the record to `failed` with `fail_reason` `not_confirmed`, signal no
attach (the episode stays without a ticket) and emit outcome `ticket failed` with class and code, counted as an error
(observability capability); as for `terminal`, the next repeat SHALL re-arm creation (TKM-2) and `retry_create`
(TKM-15, `/aegis recreate`) MAY re-arm it at once, with the same marker, so that the effector searches by it before
writing again (YTE-22); a new marker SHALL NOT be used for this retry (owner Q-2941). A transition error SHALL end the process (EFR-14); reconciliation SHALL report the link as `link_no_ticket`, and the
next repeat SHALL NOT restart it (EFR-6 `terminal_process`); a `check --force` repairs it under RCN-15.

#### Scenario: Missing project
- **WHEN** `create_issue` fails `precondition` `unknown_project`
- **THEN** `ticket` SHALL be `failed` with `fail_reason` `terminal` and no attach SHALL be signalled

#### Scenario: Write not confirmed
- **GIVEN** `youtrack.repeat_max` is 3
- **WHEN** the `create` result is `failed` `permanent` `write_not_confirmed`
- **THEN** `ticket` SHALL be `failed` with `fail_reason` `not_confirmed`, no attach SHALL be signalled and outcome `ticket failed` SHALL carry code `write_not_confirmed`
- **AND WHEN** the next repeat of the alert reaches `ticket`
- **THEN** `create_issue` SHALL be re-armed with the same marker and `data.create_rearms` 0

#### Scenario: YouTrack create times out
- **GIVEN** `ticket.create_retries` is 3 and `ticket.create_retry_after` is 2 min
- **WHEN** the `create` slot times out
- **THEN** `ticket` SHALL stay `creating`, timer `create_retry` SHALL be armed 2 min later, and its event SHALL re-arm
  `create_issue` in a new slot generation with the same `marker`
- **AND WHEN** the third re-armed create also ends without a final event before its deadline
- **THEN** `ticket` SHALL be `failed` with `fail_reason` `overdue` and no attach SHALL be signalled

### Requirement: YT-13 — Ticketing redelivery semantics

A duplicate issue after a lost answer SHALL NOT be accepted: every `create_issue` carries the issue marker of the
link and episode (TKM-2, YTE-2, YTE-3), which the effector writes into the custom field `Aegis ID` and searches by an
exact field query before every create and after a lost answer (YTE-7, YTE-8). `ticket` SHALL NOT search for its issue
itself; a re-armed create with the same marker SHALL be answered by the effector with the existing issue (`reused:
true`). A ticket attached to the link SHALL prevent another creation for that episode, and a ticket-created event SHALL
be published only for the ticket attached to the link (TEV-1). Redelivered events SHALL be deduplicated by `event.id`
(EFR-13); repeated comments SHALL be prevented by the aggregator's batch identity and comment marker (AGG-5, YTE-2,
PRIM-16).

Change: against the enrichment text, which restarted from fresh reads and accepted duplicate issues, stale index
entries, orphaned outbox entries and repeated comments after a lost result, duplicates are now prevented by the
`Aegis ID` marker that the effector reconciles by itself (TKM-3) and by the aggregator identity; nothing is accepted
as a duplicate.

#### Scenario: Lost create answer
- **GIVEN** OPS-12 was created and the `create` slot timed out before any result arrived
- **WHEN** timer `create_retry` re-arms `create_issue` with the same marker
- **THEN** the effector SHALL find OPS-12 by `Aegis ID` and answer `ok` `reused: true`, and `ticket` SHALL attach
  OPS-12 without a second issue

#### Scenario: Link update acknowledgement is lost
- **WHEN** the attach commit succeeded but the `aegis.link` event is redelivered
- **THEN** it SHALL be deduplicated by `event.id` and SHALL not create another issue

### Requirement: YT-14 — Ticketing progress points

Progress SHALL be the module host's and the effector's; `ticket` has no progress points.

#### Scenario: Long create
- **WHEN** `create_issue` takes 8 s
- **THEN** the slot deadline, not `InProgress`, SHALL bound the wait

#### Scenario: Progress fails before issue creation
- **WHEN** `ticket` arms `create_issue`
- **THEN** `ticket` SHALL send no `InProgress`, so no progress failure can prevent the issue-create request

### Requirement: YT-16 — Project resolution cache

Project resolution SHALL be the YouTrack effector's (YTE-6); `ticket` SHALL pass the project short name from
`settings/ticket.yaml`.

#### Scenario: Settings name the project
- **WHEN** `create_issue` is armed
- **THEN** its args SHALL carry the project short name, not an id

#### Scenario: Resolution fails
- **WHEN** the YouTrack effector's project resolution fails for one `create_issue`
- **THEN** `ticket` SHALL cache nothing and a later `create_issue` SHALL again carry the project short name for the effector to resolve (YTE-6)

### Requirement: RV-16 — Poll-before-comment branch

Only a `ticket` record in `open` with a non-empty `data.ticket` SHALL poll before commenting. The create path SHALL
NOT poll its new issue; repeats in other states SHALL be held (TKM-5) or ignored in `closed`. (Was: an open link with a
ticket polled, read from the link.)

#### Scenario: Repeat after attach
- **GIVEN** `ticket` `H:4868` is `open` with OPS-12
- **WHEN** a repeat arrives
- **THEN** one `get_issue` SHALL be armed before any comment

#### Scenario: Open ticketed link
- **WHEN** a `ticket` record in `open` with `data.ticket` T receives a repeat
- **THEN** it SHALL poll T before deciding whether to comment or publish closure

### Requirement: RV-17 — Poll request and result

Polling SHALL call `youtrack.get_issue {issue}` (YTE-4); an `ok` result with `output.resolved` null SHALL mean
unresolved and an epoch-millisecond number in the RV-17 range resolved, that number being YouTrack's resolution time.
Every other result, including `output.outcome` `not_found`, SHALL count as a failed poll (no comment, no synthetic
resolution).

#### Scenario: Poll fails
- **WHEN** `get_issue` ends `transient` after retries
- **THEN** no comment and no synthetic resolution SHALL be made and `poll failed` SHALL be logged

#### Scenario: YouTrack returns null
- **WHEN** `get_issue` ends `ok` with `output.resolved` null
- **THEN** ticketing SHALL treat the issue as unresolved

#### Scenario: Resolution timestamp is implausible
- **WHEN** `get_issue` ends `ok` with a numeric `output.resolved` value outside the accepted epoch-millisecond range
- **THEN** the poll SHALL count as a failed poll

### Requirement: RV-18 — Comment unresolved ticket

When the poll says unresolved and the ticket is not snoozed, `ticket` SHALL submit the YT-9 text as one item of the
`yt_repeat` aggregation family (TKM-7), SHALL emit outcome `comment added` only on that item's `ok` answer (AGG-7),
and on that answer SHALL emit TEV-5 with message id `ticket-repeat:<T>:<S>` as a pending item of the same commit. The
comment marker SHALL be the aggregator's (AGG-5, YTE-2); `ticket` SHALL NOT add one. An item that does not end `ok`
SHALL emit no TEV-5 and SHALL NOT be re-submitted.

Change: against the enrichment text (direct comment, then `ticket_repeat` outbox entry, acknowledgement only after the
write and flush), the comment goes through the `yt_repeat` aggregation family and TEV-5 is a pending item of the
`ticket` CAS commit; there is no outbox entry and no acknowledgement ordering of an ordered run.

#### Scenario: Unresolved repeat
- **WHEN** repeat seq 812 polls unresolved for OPS-12
- **THEN** one `yt_repeat` item `repeat:OPS-12:812` and, on its `ok`, one `aegis.ticket.repeat` `ticket-repeat:OPS-12:812` SHALL follow

#### Scenario: Poll says unresolved
- **WHEN** an existing ticket poll succeeds with unresolved state and the ticket is not snoozed
- **THEN** ticketing SHALL submit one `yt_repeat` item and emit TEV-5 only after that item's `ok` answer

### Requirement: RV-19 — Synthetic closure event

On resolved, `ticket` SHALL NOT comment and SHALL publish, as a pending item of the transition's commit (null guard),
one synthetic resolution on `aegis.in.youtrack.state` with the hook envelope of ING-3 and the fields of ING-10
(`source: "youtrack"`, `type: "state"`, `principal: "aegis"`, `ingress` the publishing host instance) and body
`{issue, resolved: true, changed_at}`, where `changed_at` SHALL be `output.resolved` of the poll (YouTrack's own
resolution time, ING-10), never the poll time or `event.at`. Its `dedup_key` SHALL be `yts:<h40>` of
`<issue>\n<resolved>\n<changed_at>` (ING-4) and its message id `in:<dedup_key>`, so that it is deduplicated against
the real YouTrack hook for the same change. It SHALL NOT publish on `aegis.youtrack` or on any other subject.
A non-null poll resolution SHALL be an integer epoch millisecond value at or after 2000-01-01T00:00:00Z and before 2100-01-01T00:00:00Z. A poll result outside that range or with a non-integer resolution SHALL follow the `poll_failed` branch and SHALL NOT publish a synthetic resolution. The HTTP ingress uses the separate `ING-4` validation rule.

#### Scenario: Poll says resolved
- **GIVEN** OPS-12 was resolved in YouTrack at epoch ms 1795430400123
- **WHEN** repeat seq 812 polls resolved for OPS-12
- **THEN** one `aegis.in.youtrack.state` message with body `{issue: OPS-12, resolved: true, changed_at: 1795430400123}` and message id `in:yts:<h40>` SHALL be published

#### Scenario: Real hook already arrived
- **GIVEN** the YouTrack workflow already delivered the resolution of OPS-12 with the same `changed_at`
- **WHEN** the poll publishes the synthetic resolution within the duplicate window
- **THEN** the stream SHALL keep one message for that change

### Requirement: RV-20 — Poll-branch failure and progress

A poll that does not end `ok`, or whose result is unreadable, SHALL make no comment and no synthetic resolution and
SHALL emit outcome `poll failed`; the repeat SHALL NOT be retried by `ticket` beyond the effector's own retry. `ticket`
SHALL send no `InProgress` (YT-14). (Was: poll and synthetic-publish failures failed the run; `InProgress` before poll
and publish.)

#### Scenario: Poll unauthorized
- **WHEN** `get_issue` ends `unauthorized`
- **THEN** no comment and no synthetic resolution SHALL follow and the record SHALL stay `open`

#### Scenario: Poll returns malformed JSON
- **WHEN** a `get_issue` `ok` result has no readable `output.resolved` member
- **THEN** ticketing SHALL make no comment and no synthetic resolution and SHALL emit outcome `poll failed`

### Requirement: RV-21 — Poll-branch redelivery

A redelivered repeat SHALL be deduplicated by `event.id` (EFR-13) and SHALL not poll again. A resolved poll SHALL
always publish with the message id of RV-19, which depends only on the issue and YouTrack's resolution time, so a
second poll of the same resolution yields the same message id; a lost item answer SHALL be resolved by the
aggregator's identity and the comment marker (AGG-5, PRIM-16), not repeated.

Change: against the enrichment text (redelivery re-read the link and re-polled; an unresolved re-poll could repeat a
comment and rewrote the `ticket_repeat` outbox entry under the same key), redelivery is deduplicated by `event.id` and
does not poll again, and no outbox entry exists.

#### Scenario: Repeat redelivered after commit
- **WHEN** repeat 812 is redelivered after its poll was armed
- **THEN** no second `get_issue` SHALL be armed

#### Scenario: Closure completed before redelivery
- **WHEN** a repeat is redelivered after the closure completed
- **THEN** it SHALL be deduplicated by `event.id` without polling or publishing again

### Requirement: TEV-1 — Ticket-created event

After an issue T is attached to link L (LNM-7, YT-4), the `link` attach transition SHALL publish on `aegis.ticket` one
JSON object of at most 16 KiB with exactly `schema_version` (1), `ticket`, `link`, `episode`, `record` (record key),
`alert` (alert index), `alertname`, `labels` (the alert's label map), `labels_truncated` (boolean), `starts_at` (the
alert's `startsAt` text), `runbook_url` (the alert's `runbook_url` annotation, or `""` when absent or longer than
2 KiB) and `created_at` (the attach commit time), with message id `ticket-created:<T>`, built from the alert snapshot
carried in the `attach` signal. A label whose value exceeds 1 KiB SHALL be omitted; when the object would still exceed
16 KiB, labels SHALL be omitted in descending lexical key order until it fits; in both cases `labels_truncated` SHALL
be true. No other annotation SHALL be carried. For this event `event.at` (EFR-3) SHALL be `created_at`.

Change: against the enrichment text, the payload, size rules and message id are unchanged; the emitter is the `link`
attach transition instead of the core ticketing run, and `created_at` is the attach commit time instead of the OBX-1
entry time.

#### Scenario: Attach emits
- **WHEN** `link.H` attaches OPS-12
- **THEN** `aegis.ticket` SHALL carry the TEV-1 members with message id `ticket-created:OPS-12`

#### Scenario: Oversized label value
- **GIVEN** the alert has label `description` with a 3 KiB value
- **WHEN** the ticket-created event is built
- **THEN** `labels` SHALL NOT contain `description` and `labels_truncated` SHALL be true

### Requirement: TEV-2 — Ticket-created outbox entry

The ticket-created event SHALL be a pending item of the `link` record written in the attach CAS commit (EFR-8) with a null guard: being in the same commit as `data.ticket`, it needs none. It SHALL NOT be an
`aegis_outbox` entry with a data-store guard.

Change: against the enrichment text (outbox entry `ticket_created.<T>` in `aegis_outbox` guarded by the data-store
link's `ticket` member), the event is a pending item of the `link` record's attach commit with a null guard.

#### Scenario: Crash after attach commit
- **WHEN** the host crashes before the flush
- **THEN** the pending sweep SHALL publish `aegis.ticket` once with message id `ticket-created:<T>`

### Requirement: TEV-3 — No ticket-created event on other branches

Only the `link` attach transition (LNM-7) SHALL emit `aegis.ticket`. `ticket` transitions for repeats, polls, failures
and rejected attaches SHALL NOT emit it; `ticket` SHALL report a repeat only through TEV-5. (Was: the poll and skip
branches of the ordered procedure.)

Change: against the enrichment text, the only emitter is the `link` attach transition; no outbox entry exists.

#### Scenario: Rejected attach
- **WHEN** the link answers `rejected other_ticket`
- **THEN** no `aegis.ticket` SHALL be emitted for the rejected issue

### Requirement: TEV-4 — Independence from consumers

Ticket creation, commenting, closure and link attachment by the `ticket`, `link` and `closure` modules SHALL NOT
depend on any consumer of `aegis.ticket`, `aegis.ticket.repeat` or `aegis.ticket.closed` being loaded, reachable or
successful.

#### Scenario: No enrich host
- **GIVEN** no host loads `enrich`
- **WHEN** a ticket is created, repeated and closed
- **THEN** every `link`, `ticket` and `closure` transition SHALL complete as with `enrich`

Change: against the enrichment text, stated for the `ticket`, `link` and `closure` modules instead of the core.

### Requirement: TEV-5 — Ticket-repeat event

After an unresolved poll of ticket T for input sequence S of `aegis.link`, `ticket` SHALL publish on
`aegis.ticket.repeat` one JSON object of at most 16 KiB with the TEV-1 members built from the repeat's `aegis.link`
payload, plus `status` (the alert's status text) and the optional boolean `snoozed` (absent means `false`), with
message id `ticket-repeat:<T>:<S>`, as a pending item of the `ticket` record (null guard). It SHALL be emitted after the
comment item's `ok` answer (TKM-7), or without a comment and with `snoozed: true` when the ticket is snoozed (TKM-9).
`schema_version` SHALL stay `1`. The event SHALL carry no occurrence counter. (Changes TEV-5: adds optional `snoozed`;
the emitter is the `ticket` process instead of the ordered poll branch.)

Change: against the enrichment text, the event is a pending item of the `ticket` record instead of outbox entry
`ticket_repeat.<T>.<S>`, it follows the aggregated comment item's `ok` answer, and it gains the optional `snoozed`.

#### Scenario: Snoozed repeat
- **GIVEN** OPS-12 is snoozed
- **WHEN** repeat 812 polls unresolved
- **THEN** no comment SHALL be posted and `aegis.ticket.repeat` SHALL carry `snoozed: true`

### Requirement: TEV-6 — Ticket-closed event

When link L closes for ticket T in episode E (LNM-8, RV-10), the `link` close transition SHALL publish on
`aegis.ticket.closed` exactly `{"schema_version":1,"ticket":"<T>","link":"<L>","episode":"<E>","created_at":<close
commit time>}` with message id `ticket-closed:<T>:<E>`. The event SHALL be a pending item of the close CAS commit with
a null guard, so that it is published only after the link is `closed` and at most once per ticket and episode.

Change: against the enrichment text (outbox entry `ticket_closed.<T>.<E>` written before the close-link write and
guarded by the data-store link `state`), the payload and message id are unchanged; the emitter is the `link` close
transition and the event is a pending item of that commit, so no guard and no write-order rule are needed.

#### Scenario: Close emits
- **WHEN** `link.H` closes for OPS-12 episode 4868
- **THEN** `aegis.ticket.closed` SHALL be published once with message id `ticket-closed:OPS-12:4868`

### Requirement: TKM-1 — Ticket process type

`processes/ticket.yaml` SHALL define root type `ticket` with key CEL `link.substring(5) + ":" + episode` over the
payload (so `link.H` episode 4868 gives `H:4868`), started by `aegis.link` (both `opened` values, TKM-16) and declaring
`aegis.link` also as a signal; signals `aegis.sig.ticket`, `aegis.ticket.snooze` (keyed by the same CEL over its
payload members `link` and `episode`, TKM-11), `aegis.ticket.closed` (same CEL over `link` and `episode`), waiting
signals `aegis.wait.ticket` (EFC-17, TKM-8) and timers `aegis.timer.ticket` (`create_retry`, `state_poll`);
`lifetime: open`; targets `youtrack.create_issue`, `youtrack.get_issue` and the keyed module `aggregate` (EFR-27,
AGG-2). The type SHALL declare a record location (STR-7): the data bucket, key `tkr.<H>.<E>`, `idle_timeout: none`, no
bucket TTL. Justification: a snooze of up to 7 d, the pending state-poll timer (TKM-19) and `data.fail_reason` are
state that the `aegis.link` payload cannot rebuild. The prefix `tkr.` SHALL be listed for the data bucket in the bucket
inventory (IF-14). A terminal (`closed`) record SHALL be kept under the retention of closed `link.<H>` records and
episode membership (storage capability: membership TTL 120 d from write and compaction of a closed episode after
cleanup, MIG-7).

#### Scenario: Load with an unregistered effector
- **GIVEN** a host enabling the `ticket` type
- **WHEN** `youtrack.get_issue` is not in the registry at load
- **THEN** the host SHALL block the `ticket` type, keep its consumer without fetching, log ERROR `process blocked` naming the missing target, and start fetching once the target registers (REG-8)

#### Scenario: Quiet open ticket
- **GIVEN** `ticket` `H:4868` is `open` with OPS-12 and no event arrives for 30 days
- **WHEN** the next repeat arrives
- **THEN** the record at `tkr.H.4868` SHALL still exist and the repeat SHALL be handled under RV-16

### Requirement: TKM-2 — Create with marker

The start transition SHALL arm slot `create` with `youtrack.create_issue {project, summary (YT-7), description,
fields (YT-10), marker}`, where `marker` SHALL be the issue marker token of YTE-2 built from the link hash and the
episode only (`"aegis2i" + H + "e" + string(episode)`, YTE-3), which the effector stores in the custom field `Aegis ID`
(not as a description line), so that every re-arm and every later create for the same link and episode carries the
same marker; class `essential`, not aggregated (AGG-1: only `aggregate` calls are merged), deadline
`ticket.create_deadline` (default 10 min). A `create` result `expired` or a slot timeout SHALL keep the record in
`creating`; if `data.create_rearms` is below `ticket.create_retries` (default 3) it SHALL increment `data.create_rearms`
and arm domain timer `create_retry` (SCH-5) due `ticket.create_retry_after` later (default 2 min), otherwise it SHALL
move to `failed` with `fail_reason` `overdue` (YT-12). The `aegis.timer.ticket` `create_retry` event SHALL re-arm slot
`create` (new generation and `cmd_id`, EFR-9, EFR-11) with the same args and the same `marker`. Such a re-arm SHALL be
safe because the effector reconciles every accepted write by the marker and answers an existing issue with `reused:
true` (YTE-7, YTE-8). While the `create_retry` timer is pending no slot is armed, so no waiting signal can be applied
(EFR-25) and no waiting reason SHALL be reported. Every other arming of `create` (start, re-arm from `failed`,
`retry_create`) SHALL set `data.create_rearms` to 0.

The description SHALL follow [YT-20](#requirement-yt-20--v2-issue-description).

#### Scenario: Start
- **WHEN** `aegis.link` opened for `link.H` episode 4868
- **THEN** one `create_issue` SHALL be armed with `marker` `aegis2i<H>e4868`

#### Scenario: Re-arm finds the earlier issue
- **GIVEN** the first `create` slot timed out after the effector had created OPS-12 with `Aegis ID` `aegis2i<H>e4868`
- **WHEN** `create_retry` re-arms the create
- **THEN** the result SHALL be `ok` OPS-12 `reused: true` and `attach OPS-12` SHALL be signalled

### Requirement: TKM-3 — Create outcome owned by the effector

`ticket` SHALL publish `create_issue` and leave its eventual outcome to the YouTrack effector, which reconciles the write
by the `Aegis ID` marker after the verified index lag, repeats it with the same marker only on a reliable "not found",
and publishes exactly one final result (effector contract). `ticket` SHALL NOT arm `youtrack.search_issues`, SHALL
have no `confirming` state, no `find_retry` timer and no `uncertain` failure reason, and SHALL NOT request the release
of an earlier create. A final `ok` result (`reused` any) SHALL signal `attach` (YT-4); the `duplicates` member of a
result, when present, SHALL be logged as WARN `duplicate tickets` and left to reconciliation (`marked_no_link`, RCN-16).

#### Scenario: Effector answers after its own reconciliation
- **GIVEN** the YouTrack answer to the create request was lost
- **WHEN** the effector finds OPS-12 by `Aegis ID` and publishes `ok` OPS-12 `reused: true`
- **THEN** `ticket` SHALL signal `attach OPS-12` and SHALL arm no search and no second create

#### Scenario: No uncertain state
- **WHEN** any `create` result arrives
- **THEN** the record SHALL move only to `attaching`, stay `creating` (TKM-2) or move to `failed` (YT-12), never to a state that waits for a release

### Requirement: TKM-4 — Attach handshake

In `attaching`, signal `attached` SHALL move to `open`. `rejected other_ticket {ticket: T'}` SHALL set `data.ticket`
to `T'`, set `data.duplicate` to its own issue, move to `open`, handle `pending_repeat` as after `attached` and emit
WARN `duplicate ticket` naming both issues; it SHALL make no comment on its own issue, which reconciliation reports as
`marked_no_link` and `check --force` closes as a duplicate of the link's ticket (RCN-16). `rejected stale` or `rejected closed` SHALL end `closed`.

#### Scenario: Lost race
- **GIVEN** `ticket` created OPS-12 while the link already carries OPS-11
- **WHEN** the link answers `rejected other_ticket OPS-11`
- **THEN** `ticket` SHALL be `open` serving OPS-11 with `data.duplicate` OPS-12, and later repeats SHALL poll OPS-11

### Requirement: TKM-5 — Repeats before attach

Repeats received before `open` SHALL be coalesced into `data.pending_repeat` (latest event kept, count); on `open` one
poll (RV-17) SHALL run for the latest.

#### Scenario: Two repeats while creating
- **WHEN** repeats 50 and 51 arrive before `attached`
- **THEN** after `attached` one poll for 51 SHALL run

### Requirement: TKM-6 — One poll at a time

While a `poll` slot is armed, a further repeat SHALL be held as `pending_repeat` (latest kept, count); the held repeat
SHALL be handled by the transition triggered by the poll result. A repeat that arrives while only comment slots are
armed SHALL poll normally (TKM-7).

#### Scenario: Repeat during poll
- **WHEN** repeat 52 arrives while `poll` is armed
- **THEN** no second `get_issue` SHALL be armed until the first ends

### Requirement: TKM-7 — Aggregated repeat comment

A repeat comment SHALL be submitted only as a call to the keyed module `aggregate` (EFR-27, AGG-1) with AGG-2 args
`{family: "yt_repeat", key: "yt_repeat:<T>", item_key: "repeat:<T>:<S>", payload: <YT-9 text>, sink_args: {issue: "<T>"}}`,
in its own slot `comment.<n>`. The family `yt_repeat` (sink `youtrack.comment`, window 30 s) is defined by the
aggregation family table (AGG-1); `ticket` SHALL NOT choose window, mode or marker. An armed item SHALL never be
cancelled and re-armed to merge it, because the cancel races a write already in progress. A further unresolved repeat
while an item is armed (waiting or not) SHALL submit its own item, so that the aggregator merges the items into one
external write; at most `ticket.max_comment_parts` (default 4) item slots SHALL be armed, and a repeat beyond that
SHALL be held in `pending_repeat`. TEV-5 SHALL be emitted per item on that item's `ok` answer (AGG-7). The `aggregate`
call SHALL NOT count as a depth level (EFR-16, EFR-27).

#### Scenario: Waiting then repeat
- **GIVEN** item `repeat:OPS-12:812` is armed and received a waiting signal
- **WHEN** repeat 813 polls unresolved
- **THEN** item `repeat:OPS-12:813` SHALL be submitted to key `yt_repeat:OPS-12`, the first item SHALL stay armed, and one TEV-5 SHALL follow each item's `ok`

### Requirement: TKM-8 — Waiting reaction

A waiting signal on `aegis.wait.ticket` (EFC-17, content RLM-9) applied to an armed slot (EFR-25) SHALL be handled by
the reaction `defer` for every slot (`create`, `poll`, `comment.<n>`): the slot SHALL stay armed, its deadline and
`not_after` SHALL NOT change, and the transition SHALL only record `expected_start` and `reason` in `data.waiting` for
status replies. `ticket` SHALL use neither `skip` (cancel) nor `change` (cancel and new call). A wait beyond the slot
deadline SHALL end through the effector's `not_after ≤ deadline` as `expired` or through the slot timeout: for `create`
both SHALL be handled under TKM-2 (re-arm via `create_retry` with the same marker, then `failed` `overdue`, YT-12); for
`poll` it is a failed poll (RV-20); for a comment item it emits no TEV-5 (RV-18).

#### Scenario: Rate-limited create
- **GIVEN** `create` has its deadline 1 min ahead
- **WHEN** a waiting signal with `expected_start` 3 min ahead arrives
- **THEN** the slot SHALL stay armed with the unchanged deadline, and no second create SHALL be armed while the slot waits

### Requirement: TKM-9 — Snooze

Signal `aegis.ticket.snooze {ticket, link, episode, until, by}` (TKM-11) whose `ticket` equals `data.ticket` SHALL set
`data.snooze_until` (or clear it when `until` is null); another ticket SHALL be dropped with outcome `snooze_mismatch`.
While `event.at < until` a repeat SHALL poll but SHALL NOT submit a comment item and SHALL emit TEV-5 with
`snoozed: true`. Items already submitted SHALL NOT be cancelled (TKM-7); they complete and emit TEV-5 as usual. Snooze
SHALL NOT stop or delay the periodic state poll (TKM-19).

#### Scenario: Snooze stops new comments
- **GIVEN** item `repeat:OPS-12:812` is armed
- **WHEN** snooze until 12:00 arrives at 10:00 and repeat 813 polls unresolved at 10:05
- **THEN** item 812 SHALL stay armed, no item for 813 SHALL be submitted and TEV-5 for 813 SHALL carry `snoozed: true`

#### Scenario: Snoozed ticket is still polled
- **GIVEN** OPS-12 is snoozed until tomorrow
- **WHEN** the `state_poll` timer fires
- **THEN** one `get_issue` SHALL be armed for OPS-12

### Requirement: TKM-10 — Termination

`aegis.ticket.closed` for the record's ticket and episode SHALL cancel armed slots other than comment items, which
complete under TKM-7, cancel the `state_poll` timer and end `closed`. This SHALL hold whatever closed the link: a
YouTrack state hook, a synthetic resolution of the state poll (RV-19, TKM-19), or the commands `close` and `relink`,
which reach the link through the closure path and the `relink` link signal (LNM-14), never through `ticket`. The record
has no idle expiry (TKM-1).

#### Scenario: Closed while polling
- **WHEN** `aegis.ticket.closed` arrives while `poll` is armed
- **THEN** the slot SHALL be cancelled and the process SHALL be terminal

#### Scenario: Closed by command
- **GIVEN** `/aegis close` on OPS-12 set OPS-12 to `Done` and the closure path closed `link.H` episode 4868
- **WHEN** `aegis.ticket.closed {ticket: OPS-12, episode: 4868}` arrives
- **THEN** `ticket` `H:4868` SHALL end `closed` and its `state_poll` timer SHALL be cancelled

### Requirement: TKM-11 — Snooze signal key

`aegis.ticket.snooze` SHALL carry the payload `{ticket, link, episode, until, by}` and SHALL be keyed `<H>:<E>` by the
TKM-1 key CEL over its `link` and `episode` members, which the command module takes from `ticket.<T>` and the link
record `link.<H>` by `store.get` (REG-14, CMD-8, CMD-9). There is no ticket alias in the runtime; a signal for a key with no record SHALL be dropped
`no_process`.

#### Scenario: Snooze for unknown ticket
- **WHEN** a snooze names a key with no record
- **THEN** it SHALL be dropped with reason `no_process`

### Requirement: TKM-12 — Settings

`settings/ticket.yaml` SHALL hold `project`, `fields`, `create_deadline`, `create_retry_after` (default 2 min,
range 10 s–30 min), `create_retries` (default 3, range 0–10), `max_comment_parts` (range 1–8) and the state-poll
settings `poll.every` (default 1 h, range 5 min–24 h) and `poll.when` (CEL expression, default `true`, TKM-19),
validated by schema at load (EFR-22); `poll.when` SHALL be compiled at load and a compile error SHALL fail the load.
The comment window and the append behaviour are the `yt_repeat` family's (AGG-1, AGG-11), not `ticket` settings.
`find_retry` and `find_spacing` SHALL NOT exist.

#### Scenario: Bad part limit
- **WHEN** `max_comment_parts` is 20
- **THEN** settings load SHALL fail (range 1–8)

#### Scenario: Bad poll expression
- **WHEN** `poll.when` does not compile as CEL
- **THEN** settings load SHALL fail

### Requirement: TKM-13 — Ticket outcome records

Every `ticket` transition SHALL emit an outcome record (logged by the host, EFR-20): INFO `ticket created`
(`link`, `episode`, `ticket`, `created`, `reused`), `comment added`, `ticket skipped` (`reason`), `ticket failed`
(`class`, `code`, `fail_reason`), `retry_ignored`, `ticket relinked` (`from`, `to`), `state polled` (`ticket`,
`resolved`), `poll failed` and WARN `duplicate ticket`. (Replaces YT-19.)

#### Scenario: Reused issue
- **WHEN** a re-armed create is answered `ok` OPS-12 `reused: true`
- **THEN** `ticket created` SHALL be logged with `ticket` OPS-12 and `reused: true`

### Requirement: TKM-14 — No secrets or bodies in records

The alert data stored in a `ticket` record SHALL be limited to the TEV-1 snapshot (≤ 16 KiB), without any token or YouTrack body. The snapshot SHALL use an empty string in place of `runbook_url` values above 2 KiB. A create whose required snapshot still exceeds the size limit SHALL decline with `oversized_snapshot`.

#### Scenario: Record content
- **WHEN** a `ticket` record is read
- **THEN** it SHALL contain no description text

### Requirement: TKM-15 — Retry create on request

Signal `retry_create {from, by}` on `aegis.sig.ticket` SHALL be the manual lever behind the `recreate` command and the
`link_no_ticket` repair of `check --force`; it SHALL be accepted only with `from` `command` (CMD-9), `reconcile`
(RCN-15) or `operator`, and only in `failed` (any `fail_reason`, including `not_confirmed`) or `creating` without an armed `create` slot. It SHALL arm slot `create`
with TKM-2's args and the same `marker`, and SHALL set `data.create_rearms` to 0. It SHALL carry no release flag: the
effector answers an existing issue for the marker with `reused: true` (TKM-3). Nothing SHALL send `retry_create`
automatically on a timer. In any other state, or with another `from`, the signal SHALL be dropped with outcome
`retry_ignored`; for an absent or terminal record the runtime drops it (`no_process`, `terminal_process`).

#### Scenario: Recreate after a terminal failure
- **GIVEN** `ticket` `H:4868` is `failed` with `fail_reason` `terminal` after the project field was fixed
- **WHEN** `retry_create {from: command, by: ivanov}` arrives
- **THEN** one `create_issue` with marker `aegis2i<H>e4868` SHALL be armed

#### Scenario: Recreate after write_not_confirmed uses the same marker
- **GIVEN** `ticket` `H:4868` is `failed` with `fail_reason` `not_confirmed` after a create with marker `aegis2i<H>e4868`
- **WHEN** `retry_create {from: command, by: ivanov}` arrives for `/aegis recreate`
- **THEN** one `create_issue` with the same marker `aegis2i<H>e4868` SHALL be armed, and the effector SHALL search YouTrack by that marker before it creates (YTE-8, YTE-22)

#### Scenario: Retry while a create is armed
- **GIVEN** `ticket` `H:4868` is `creating` with the `create` slot armed
- **WHEN** `retry_create {from: reconcile}` arrives
- **THEN** it SHALL be dropped with `retry_ignored`

### Requirement: TKM-16 — Start by any `aegis.link`

Both `aegis.link` values SHALL be start subjects, so that a repeat processed before the opening event, or for a
link that has no `ticket` record (a link ticketed by v1 before cutover, MIG-1), is not lost. A start with `ticket` `""` (either `opened` value) SHALL create the record in
`creating` and arm TKM-2 from the payload; a later `aegis.link` with `opened: true` for the same key SHALL be handled
as a signal and SHALL NOT arm a second create. A start with a non-empty `ticket` SHALL create the record in `open` with
that ticket and handle the event as a repeat (RV-16).

#### Scenario: Repeat overtakes the opening event
- **WHEN** `aegis.link {opened:false, ticket:""}` for `H:4868` is applied before `{opened:true}`
- **THEN** one `create_issue` SHALL be armed and the later opening event SHALL arm none

#### Scenario: Link ticketed before cutover
- **GIVEN** v1 attached OPS-12 to `link.H` episode 4868 and no `ticket` record `H:4868` exists
- **WHEN** `aegis.link {opened:false, ticket:"OPS-12"}` arrives
- **THEN** a new record SHALL be `open` with OPS-12 and one `get_issue` SHALL be armed

### Requirement: TKM-17 — Expected differences from v1

The migration equivalence check (MIG-5) SHALL accept exactly these differences introduced by ticketing: (a)
fewer repeat comments than v1, because repeat comments of one ticket inside the `yt_repeat` window are merged into one
comment (at most `ticket.max_comment_parts` parts per window), or appended to one comment when the family's append
behaviour is active (AGG-11), while one TEV-5 per repeat stays; (d) synthetic resolutions from the hourly state poll
(TKM-19) that v1 did not produce; (b) a synthetic
resolution is a message on `aegis.in.youtrack.state` deduplicated against the real hook (RV-19) instead of a separate
`aegis.youtrack` message; (c) the episode in the ticket summary and marker follows LNM-3. In shadow mode the
host rewrites (MIG-4) the subjects declared by `ticket` with the `aegis.shadow.` prefix; the definition SHALL NOT carry it.

#### Scenario: Three repeats inside the window
- **WHEN** three unresolved repeats of OPS-12 arrive within 30 s in the replay
- **THEN** one YouTrack comment and three `aegis.ticket.repeat` events SHALL be accepted as equivalent to v1's three comments

### Requirement: TKM-18 — Relinked ticket

When an `aegis.link` repeat for the record's key carries a non-empty `ticket` that differs from `data.ticket` (the link
was relinked by the `relink` command, LNM-14), the transition SHALL set `data.relinked_from` to the old ticket and
`data.ticket` to the payload's ticket, emit outcome `ticket relinked`, and handle the repeat for the new ticket
(RV-16). From then on polls, comments, snooze matching (TKM-9) and termination (TKM-10) SHALL use the new ticket;
comment items already armed for the old ticket SHALL complete unchanged (TKM-7).

#### Scenario: Repeat after relink
- **GIVEN** `ticket` `H:4868` is `open` with OPS-12 and `link.H` was relinked to OPS-40
- **WHEN** a repeat `aegis.link {opened:false, ticket:"OPS-40"}` arrives
- **THEN** `data.ticket` SHALL be OPS-40, `data.relinked_from` OPS-12, and one `get_issue` SHALL be armed for OPS-40

### Requirement: TKM-19 — Periodic state poll

While the record is `open`, `ticket` SHALL keep one domain timer `state_poll` (SCH-5) armed, due `ticket.poll.every`
(default 1 h) after the last poll; the `aegis.timer.ticket` `state_poll` event SHALL evaluate the CEL expression
`ticket.poll.when` over the record (`data`, `now`) and, when it yields true and no `poll` slot is armed, SHALL arm one
`get_issue` (RV-17) and re-arm the timer; otherwise it SHALL only re-arm the timer. A resolved result SHALL publish the
synthetic resolution of RV-19; an unresolved result SHALL make no comment and emit no TEV-5. The poll is the fallback
closure path for a lost YouTrack hook and SHALL continue regardless of `snooze` (TKM-9). The timer SHALL be armed on
entering `open` and cancelled on `closed`.

#### Scenario: Lost hook is caught within the hour
- **GIVEN** OPS-12 was resolved in YouTrack and the state hook was lost
- **WHEN** the next `state_poll` timer fires within `poll.every`
- **THEN** `get_issue` SHALL report it resolved and one synthetic resolution SHALL be published on `aegis.in.youtrack.state`

#### Scenario: Unresolved hourly poll
- **WHEN** the `state_poll` poll reports OPS-12 unresolved
- **THEN** no comment and no TEV-5 SHALL follow and the timer SHALL be due 1 h later
