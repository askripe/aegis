# Ticketing Specification

## Purpose

Define how link events create, index and attach YouTrack issues, update existing issues and bridge already-resolved tickets into the reverse channel.

## Requirements

### Requirement: YT-1 — Ticket consumer

Ticketing SHALL consume `aegis.link` through the durable consumer named `ticket` using the shared event-bus settings.

#### Scenario: Ticketing starts

- **WHEN** the active procedure set is started
- **THEN** consumer `ticket` SHALL listen on `aegis.link`

### Requirement: YT-2 — Ticketing input

Ticketing SHALL read the link named by the event, then the record and selected alert. The payload SHALL contain exactly string `link`, string `record` and non-negative integer `alert`.

#### Scenario: Link event is processed

- **WHEN** a valid `aegis.link` payload arrives
- **THEN** ticketing SHALL base its decision on the current stored link and the event's stored alert

### Requirement: YT-3 — Ticket-readable link

A link SHALL be a JSON object with string `state`. An open link SHALL have string `episode`; its optional `ticket` SHALL be a string, where absent or empty means no attached ticket.

#### Scenario: Open link has null ticket

- **WHEN** ticketing reads an open link whose `ticket` is JSON null
- **THEN** it SHALL fail validation rather than treat the link as ticketless

### Requirement: YT-4 — Attach ticket to open link

Ticketing SHALL write a link only when it is open without a ticket, replacing it with exactly `state: open`, the new readable ticket id and the unchanged episode.

#### Scenario: New issue is attached

- **WHEN** issue T is created for open episode E
- **THEN** the link SHALL become `{"state":"open","ticket":"T","episode":"E"}`

### Requirement: YT-5 — Ticket index

Ticketing SHALL create-or-keep `ticket.<readable-id>` with exactly `{"link":"<link-key>"}` in the data store. An existing index SHALL count as written and SHALL not be overwritten or deleted.

#### Scenario: Index already exists on redelivery

- **WHEN** ticketing creates an index key that already exists
- **THEN** it SHALL retain the existing value and continue

### Requirement: YT-6 — Ticket creation commit order

On the creation branch, issue creation SHALL precede ticket-index creation, which SHALL precede the ticket-created outbox entry (`TEV-2`), which SHALL precede the link update. Success SHALL be returned only after the link update. A failure of the index or outbox write SHALL fail the run without writing the ticket id into the link.

#### Scenario: Index write fails

- **WHEN** issue creation succeeds and index persistence fails
- **THEN** ticketing SHALL fail without writing the outbox entry or the ticket id into the link

#### Scenario: Outbox write fails

- **GIVEN** issue T was created for open link L
- **WHEN** the index write succeeds and the outbox write fails
- **THEN** ticketing SHALL fail without writing the ticket id into the link

### Requirement: YT-7 — Issue summary

A new issue summary SHALL be `test AEGIS-<episode padded to at least 8 bytes> <alertname>`. Episodes already eight bytes or longer SHALL not be truncated.

#### Scenario: Short episode

- **WHEN** episode is `4868` and alertname is `AegisRoute`
- **THEN** the summary SHALL be `test AEGIS-00004868 AegisRoute`

### Requirement: YT-8 — Issue description

A new issue description SHALL be `<externalURL>\n\n<status>  <alertname>  since <startsAt>` using the stored record body and selected alert.

#### Scenario: Description is built

- **WHEN** the creation branch has all required string fields
- **THEN** the description SHALL preserve the specified line break and spacing exactly

### Requirement: YT-9 — Existing-ticket comment

The comment text SHALL be `Alertmanager: <status>  <alertname>  since <startsAt>` with the specified spacing.

#### Scenario: Unresolved ticket is updated

- **WHEN** polling says the attached ticket is unresolved
- **THEN** ticketing SHALL add exactly the required comment text

### Requirement: YT-10 — Branch-specific required fields

Ticketing SHALL validate text fields only in the branch that uses them. A missing, null or non-string required field SHALL fail that branch; a present empty string SHALL be used unchanged.

#### Scenario: Resolved ticket and incomplete comment fields

- **WHEN** an existing ticket is resolved but the alert lacks a comment-only field
- **THEN** ticketing SHALL publish closure without evaluating the unused comment text

### Requirement: YT-11 — Ticketing state behaviour

An absent or malformed link SHALL fail. An open link without a ticket SHALL run the creation branch. An open link with a non-empty ticket SHALL run the poll branch. A closed link or another string state SHALL be acknowledged without a YouTrack request or store write.

#### Scenario: Closed link event arrives

- **WHEN** ticketing reads a closed link
- **THEN** it SHALL log a skip and acknowledge without contacting YouTrack

### Requirement: YT-12 — Ticketing failure boundary

Malformed payload, record, alert or link data and any required store, YouTrack, bus or progress failure SHALL fail the run. No action after the failing point SHALL occur; earlier external effects SHALL remain. Store/bus calls SHALL be bounded by five seconds and YouTrack calls by ten seconds.

#### Scenario: YouTrack create times out

- **WHEN** issue creation exceeds its ten-second deadline
- **THEN** the run SHALL fail without creating an index or updating the link

### Requirement: YT-13 — Ticketing redelivery semantics

Redelivery SHALL restart from fresh reads. Duplicate issue creation, stale index entries, orphaned ticket-created outbox entries and repeated comments are accepted when an external effect succeeded but its result was lost. A successfully attached ticket SHALL prevent another creation branch on later delivery. A ticket-created event SHALL be published only for the ticket attached to the link.

#### Scenario: Link update acknowledgement is lost

- **WHEN** the link update succeeded but the delivery is retried
- **THEN** the new run SHALL read the attached ticket and SHALL not create another issue

#### Scenario: Duplicate issue after crash

- **GIVEN** issue T1 and its `staged` outbox entry were written and the run crashed before the link update
- **WHEN** redelivery creates issue T2 and attaches it
- **THEN** `aegis.ticket` SHALL be published for T2 and the entry for T1 SHALL become orphaned without publication

### Requirement: YT-14 — Ticketing progress points

For a bus delivery, ticketing SHALL send `InProgress` immediately before each store read/write, project resolution, issue create, poll, comment and event publish. A progress failure SHALL prevent the associated call.

#### Scenario: Progress fails before issue creation

- **WHEN** `InProgress` fails after a successful project resolution
- **THEN** the issue-create request SHALL not be sent

### Requirement: YT-16 — Project resolution cache

Project short-name resolution SHALL be cached only after a successful response. Creation SHALL reuse a cached project id; comment and poll branches SHALL not resolve a project.

#### Scenario: Resolution fails

- **WHEN** project resolution fails on one delivery
- **THEN** the failure SHALL not be cached and a later creation attempt SHALL resolve again

### Requirement: YT-18 — YouTrack connection configuration

`youtrack.base_url` and at least one token source (`youtrack.token_file` or `YOUTRACK_TOKEN`) SHALL be required; when both are set the file source SHALL be used, and they SHALL be validated at process startup without a reachability request. A token from `youtrack.token_file` SHALL be read by the file token source of PRIM-19 (reading, re-read on change, validation and keep-last-good only). The authentication-failure handling of effectors (PRIM-22) SHALL NOT apply to the ticket path: a YouTrack answer to a ticket-path request, including 401, SHALL keep its current ticketing failure behaviour. Requests SHALL append API paths to the base URL, send the token as Bearer authentication and never expose it in logs or errors. The ticket path and the YouTrack effector SHALL share one token source.

#### Scenario: Valid client starts

- **WHEN** base URL and token are valid
- **THEN** startup SHALL construct the client without sending a YouTrack request

#### Scenario: Token from file

- **GIVEN** `youtrack.token_file` points to a valid file and `YOUTRACK_TOKEN` is empty
- **WHEN** the process starts
- **THEN** startup SHALL succeed and requests SHALL use the file token

#### Scenario: Both sources set

- **GIVEN** `youtrack.token_file` points to a valid file and `YOUTRACK_TOKEN` is also set
- **WHEN** a request is sent
- **THEN** it SHALL use the file token

#### Scenario: 401 on the ticket path

- **GIVEN** `youtrack.token_file` is set
- **WHEN** a ticket-path YouTrack request answers 401
- **THEN** the request SHALL fail as it does without a token file, and no effector re-read retry or `unauthorized` result SHALL be involved

### Requirement: YT-19 — Ticketing outcome records

Ticketing SHALL emit INFO `ticket created`, `comment added` or `ticket skipped` with `consumer`, `seq` and the defined link/episode/ticket/state fields. `ticket created` SHALL be written after a readable issue id is received and before index persistence. Publication of the ticket-created and ticket-repeat events SHALL be recorded by the outbox records of `OBX-8`.

#### Scenario: Created issue later fails to index

- **WHEN** issue creation returns T and the subsequent index write fails
- **THEN** the log SHALL already contain one `ticket created` record naming T

#### Scenario: Repeat event published

- **GIVEN** ticketing commented unresolved ticket T for input sequence 812
- **WHEN** the repeat entry is published
- **THEN** one INFO `outbox published` record SHALL name subject `aegis.ticket.repeat` and message id `ticket-repeat:T:812`

### Requirement: RV-16 — Poll-before-comment branch

Only an open link with a non-empty ticket id SHALL poll before commenting. The creation branch SHALL not poll its new issue, and closed or other-state links SHALL retain their skip behaviour.

#### Scenario: Open ticketed link

- **WHEN** ticketing reads an open link with ticket T
- **THEN** it SHALL poll T before deciding whether to comment or publish closure

### Requirement: RV-17 — Poll request and result

Polling SHALL send authenticated `GET /api/issues/<id>?fields=resolved`. A 2xx response SHALL mean resolved only when `resolved` is a JSON number from `946684800000` inclusive to `4102444800000` exclusive; JSON null SHALL mean unresolved. Other status or body forms SHALL fail.

#### Scenario: YouTrack returns null

- **WHEN** polling returns 2xx JSON with `resolved: null`
- **THEN** ticketing SHALL treat the issue as unresolved

#### Scenario: Resolution timestamp is implausible

- **WHEN** polling returns a numeric `resolved` value outside the accepted epoch-millisecond range
- **THEN** the poll SHALL fail as an unreadable state

### Requirement: RV-18 — Comment unresolved ticket

When polling says unresolved, ticketing SHALL add the YT-9 comment and SHALL emit `comment added` only after the request succeeds. After the comment succeeds it SHALL write the ticket-repeat outbox entry (`TEV-5`), and it SHALL acknowledge only after that write succeeded and the `OBX-4` ready marking and flush were attempted. A failure of the outbox write SHALL fail the run.

#### Scenario: Poll says unresolved

- **WHEN** an existing ticket poll succeeds with unresolved state
- **THEN** ticketing SHALL comment once and acknowledge after the comment and the repeat outbox write succeed

#### Scenario: Repeat outbox write fails

- **GIVEN** the comment on unresolved ticket T succeeded
- **WHEN** writing entry `ticket_repeat.T.<input seq>` fails
- **THEN** the run SHALL fail and the delivery SHALL be redelivered under `IF-11`

### Requirement: RV-19 — Synthetic closure event

When polling says resolved, ticketing SHALL publish instead of comment one `aegis.youtrack` event with exactly `{"issue":"<ticket>","resolved":true}` and message id `ticket:<input-sequence>`. It SHALL acknowledge only after publication acknowledgement.

#### Scenario: Poll says resolved

- **WHEN** attached ticket T is resolved
- **THEN** ticketing SHALL publish the synthetic closure event and SHALL NOT add the current alert comment

### Requirement: RV-20 — Poll-branch failure and progress

Poll transport, timeout, non-2xx or unreadable-state failures and synthetic publish failures SHALL fail the run before later effects. Bus deliveries SHALL send `InProgress` immediately before poll and publish.

#### Scenario: Poll returns malformed JSON

- **WHEN** a 2xx poll response has no readable `resolved` member
- **THEN** ticketing SHALL fail without commenting or publishing closure

### Requirement: RV-21 — Poll-branch redelivery

Redelivery SHALL re-read the link and re-poll only if it remains open with a ticket. A now-closed link SHALL skip. A resolved re-poll SHALL reuse the same synthetic message id; an unresolved re-poll MAY repeat a comment whose prior result was lost and SHALL write the ticket-repeat outbox entry under the same key and message id `ticket-repeat:<T>:<input seq>`, keeping an existing entry.

#### Scenario: Closure completed before redelivery

- **WHEN** redelivery finds the link already closed
- **THEN** ticketing SHALL acknowledge the skip without polling or publishing again

#### Scenario: Redelivery after the repeat entry was written

- **GIVEN** entry `ticket_repeat.T.812` was written and the run crashed before acknowledgement
- **WHEN** input sequence 812 is redelivered and the re-poll says unresolved
- **THEN** the entry SHALL be kept, marked `ready` and published with message id `ticket-repeat:T:812` at most once within the duplicate window

### Requirement: TEV-1 — Ticket-created event

After an issue T is attached to link L (`YT-4`), the core SHALL publish on `aegis.ticket` one JSON object of at most 16 KiB with exactly `schema_version` (1), `ticket`, `link`, `episode`, `record` (record key), `alert` (alert index), `alertname`, `labels` (the alert's label map), `labels_truncated` (boolean), `starts_at` (the alert's `startsAt` text), `runbook_url` (the alert's `runbook_url` annotation, or `""` when absent or longer than 2 KiB) and `created_at` (`OBX-1`), with message id `ticket-created:<T>`. A label whose value exceeds 1 KiB SHALL be omitted; when the object would still exceed 16 KiB, labels SHALL be omitted in descending lexical key order until it fits; in both cases `labels_truncated` SHALL be true. No other annotation SHALL be carried. For this event `event.at` (`EFR-3`) SHALL be `created_at`.

#### Scenario: New issue attached

- **GIVEN** `link.H` is open in episode 4868 without a ticket, for record R alert 0 with alertname `CbRtOrderExecLatency`, labels `{"alertname":"CbRtOrderExecLatency","team":"cbridge"}`, startsAt `2026-11-22T10:00:00Z` and annotation `runbook_url` `https://yt.example/articles/ITI-A-449`
- **WHEN** ticketing attaches SRE-12 to `link.H` and the entry was created at `2026-11-22T10:00:05.120Z`
- **THEN** `aegis.ticket` SHALL carry `{"schema_version":1,"ticket":"SRE-12","link":"link.H","episode":"4868","record":"R","alert":0,"alertname":"CbRtOrderExecLatency","labels":{"alertname":"CbRtOrderExecLatency","team":"cbridge"},"labels_truncated":false,"starts_at":"2026-11-22T10:00:00Z","runbook_url":"https://yt.example/articles/ITI-A-449","created_at":"2026-11-22T10:00:05.120Z"}` with message id `ticket-created:SRE-12`

#### Scenario: Oversized label value

- **GIVEN** the alert has label `description` with a 3 KiB value
- **WHEN** the ticket-created event is built
- **THEN** `labels` SHALL NOT contain `description` and `labels_truncated` SHALL be true

### Requirement: TEV-2 — Ticket-created outbox entry

The creation branch SHALL write outbox entry `ticket_created.<T>` (`OBX-1`, state `staged`) holding the `TEV-1` event, subject `aegis.ticket`, message id `ticket-created:<T>` and guard `{"store":"data","key":"<L>","member":"ticket","equals":"<T>"}`. The key is in bucket `aegis_outbox` and is distinct from the data-store ticket index `ticket.<T>` (`YT-5`). The successful run SHALL mark it `ready` under `OBX-4`.

#### Scenario: Crash after link write

- **GIVEN** the link update for T succeeded and the process crashed before marking or publishing the entry
- **WHEN** the relay processes `staged` entry `ticket_created.<T>`
- **THEN** the guard SHALL hold and `aegis.ticket` SHALL be published once with message id `ticket-created:<T>`

### Requirement: TEV-3 — No ticket-created event on other branches

The poll branch, the skip branch and failed runs SHALL NOT write a ticket-created outbox entry or publish `aegis.ticket`. The poll branch SHALL report a repeat only through `TEV-5`.

#### Scenario: Existing ticket is commented

- **GIVEN** `link.H` carries unresolved ticket T
- **WHEN** ticketing comments T
- **THEN** no `aegis.ticket` event SHALL be published and one `aegis.ticket.repeat` event SHALL be published

### Requirement: TEV-4 — Independence from consumers

Ticket creation, commenting, closure and link attachment SHALL NOT depend on any consumer of `aegis.ticket`, `aegis.ticket.repeat` or `aegis.ticket.closed` being configured, reachable or successful.

#### Scenario: Enrichment consumer is failing

- **GIVEN** a consumer of `aegis.ticket` is configured
- **WHEN** every delivery to it fails
- **THEN** ticketing SHALL still create, index and attach issues and acknowledge its deliveries

### Requirement: TEV-5 — Ticket-repeat event

After the poll branch commented unresolved ticket T (`RV-18`) for input sequence S of `aegis.link`, the core SHALL publish on `aegis.ticket.repeat` one JSON object of at most 16 KiB with the `TEV-1` members, built under the same rules from the current event, link and alert, plus `status` (the alert's status text), with message id `ticket-repeat:<T>:<S>`. The event SHALL be written as outbox entry `ticket_repeat.<T>.<S>` with a null guard and marked `ready` by the successful run (`OBX-4`). The event SHALL carry no occurrence counter.

#### Scenario: Repeat firing on an open ticket

- **GIVEN** `link.H` carries unresolved ticket SRE-12 in episode 4868 and `aegis.link` message 812 reports the alert firing again
- **WHEN** ticketing comments SRE-12 and the run succeeds
- **THEN** `aegis.ticket.repeat` SHALL carry the `TEV-1` members for SRE-12 plus `"status":"firing"` with message id `ticket-repeat:SRE-12:812`

#### Scenario: Run fails after the entry was written

- **GIVEN** entry `ticket_repeat.SRE-12.812` was written and every later delivery of message 812 fails
- **WHEN** `outbox.orphan_after` has passed
- **THEN** the entry SHALL become `orphaned` and no repeat event SHALL be published

### Requirement: TEV-6 — Ticket-closed event

When closure closes link L for ticket T in episode E (`RV-10`), the core SHALL publish on `aegis.ticket.closed` exactly `{"schema_version":1,"ticket":"<T>","link":"<L>","episode":"<E>","created_at":<OBX-1 time>}` with message id `ticket-closed:<T>:<E>`. Closure SHALL write outbox entry `ticket_closed.<T>.<E>` before the close-link write with guard `{"store":"data","key":"<L>","member":"state","equals":"closed"}`, and the successful run SHALL mark it `ready` under `OBX-4`, so that the event is published only after the close-link write. The entry SHALL be written before the close-link write because `RV-12` skips an already-closed link on redelivery, so an entry written after the link write would be lost on a crash between the two; the guard keeps the event unpublished until the link is closed.

#### Scenario: Link closed

- **GIVEN** open link `link.H` carries ticket SRE-12 in episode 4868
- **WHEN** closure closes it
- **THEN** `aegis.ticket.closed` SHALL be published once with message id `ticket-closed:SRE-12:4868`

#### Scenario: Crash between entry and link write

- **GIVEN** closure wrote `staged` entry `ticket_closed.SRE-12.4868` and crashed before the close-link write
- **WHEN** the relay evaluates the entry before the redelivery runs
- **THEN** the guard SHALL be false and no event SHALL be published until the redelivered run closes the link
