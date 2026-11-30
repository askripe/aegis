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

On the creation branch, issue creation SHALL precede ticket-index creation, which SHALL precede the link update. Success SHALL be returned only after the link update.

#### Scenario: Index write fails

- **WHEN** issue creation succeeds and index persistence fails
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

Redelivery SHALL restart from fresh reads. Duplicate issue creation, stale index entries and repeated comments are accepted when an external effect succeeded but its result was lost. A successfully attached ticket SHALL prevent another creation branch on later delivery.

#### Scenario: Link update acknowledgement is lost

- **WHEN** the link update succeeded but the delivery is retried
- **THEN** the new run SHALL read the attached ticket and SHALL not create another issue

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

`youtrack.base_url` and `YOUTRACK_TOKEN` SHALL be required and validated at process startup without a reachability request. Requests SHALL append API paths to the base URL, send the token as Bearer authentication and never expose it in logs or errors.

#### Scenario: Valid client starts

- **WHEN** base URL and token are valid
- **THEN** startup SHALL construct the client without sending a YouTrack request

### Requirement: YT-19 — Ticketing outcome records

Ticketing SHALL emit INFO `ticket created`, `comment added` or `ticket skipped` with `consumer`, `seq` and the defined link/episode/ticket/state fields. `ticket created` SHALL be written after a readable issue id is received and before index persistence.

#### Scenario: Created issue later fails to index

- **WHEN** issue creation returns T and the subsequent index write fails
- **THEN** the log SHALL already contain one `ticket created` record naming T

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

When polling says unresolved, ticketing SHALL add the YT-9 comment and SHALL emit `comment added` only after the request succeeds.

#### Scenario: Poll says unresolved

- **WHEN** an existing ticket poll succeeds with unresolved state
- **THEN** ticketing SHALL comment once and acknowledge after the comment succeeds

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

Redelivery SHALL re-read the link and re-poll only if it remains open with a ticket. A now-closed link SHALL skip. A resolved re-poll SHALL reuse the same synthetic message id; an unresolved re-poll MAY repeat a comment whose prior result was lost.

#### Scenario: Closure completed before redelivery

- **WHEN** redelivery finds the link already closed
- **THEN** ticketing SHALL acknowledge the skip without polling or publishing again
