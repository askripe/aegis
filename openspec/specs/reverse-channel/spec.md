# Reverse Channel Specification

## Purpose

Define how YouTrack resolution notifications enter the core and close the currently indexed alert link.

## Requirements

### Requirement: RV-1 — YouTrack webhook endpoint

The core SHALL serve concurrent `POST /v1/youtrack` requests on its shared HTTP server. Other methods on that exact path SHALL return `405` with `Allow: POST`; non-exact paths SHALL return `404`. Authentication SHALL remain an external ingress responsibility.

#### Scenario: Unsupported method

- **WHEN** a client sends `GET /v1/youtrack`
- **THEN** the core SHALL return `405` with `Allow: POST` without running the procedure

### Requirement: RV-2 — Webhook input and response boundary

The endpoint SHALL accept a valid JSON body of at most 4 MiB. Invalid JSON, invalid UTF-8 or another body-read failure SHALL return `400`; a body exceeding the read limit or publishable message size SHALL return `413`; another procedure failure SHALL return `500`. Each non-success response SHALL contain only the HTTP status text. A successful run SHALL return `200` with an empty body. Processing after the body read SHALL not be cancelled by client disconnect.

#### Scenario: Client disconnects after upload

- **WHEN** a valid request body has been read and the client disconnects
- **THEN** publication SHALL continue and its outcome SHALL still be recorded

#### Scenario: Oversized body

- **WHEN** the request body exceeds 4 MiB
- **THEN** the endpoint SHALL return `413` without publishing an event

### Requirement: RV-3 — Raw webhook publication

For every accepted JSON body, the endpoint SHALL publish its raw body as one `aegis.youtrack` event and wait for publication acknowledgement. It SHALL NOT validate the object shape, store the body, or retain request headers, credentials or client address.

#### Scenario: Non-object JSON

- **WHEN** the endpoint receives the valid JSON value `null`
- **THEN** it SHALL publish `null` and leave payload interpretation to the consumer

### Requirement: RV-4 — Webhook event identity

The webhook event message id SHALL be `youtrack:<request-ulid>`, using a new ULID for each request. Retrying the same body as a new HTTP request SHALL therefore create a distinct event.

#### Scenario: Sender retries a body

- **WHEN** two accepted requests contain identical bodies
- **THEN** their publication message ids SHALL differ

### Requirement: RV-5 — HTTP trigger progress

The HTTP-triggered webhook procedure SHALL NOT issue consumer `InProgress` acknowledgements because it does not hold a bus delivery.

#### Scenario: Webhook is published

- **WHEN** the HTTP procedure publishes its event
- **THEN** it SHALL wait for the publication result without sending `InProgress`

### Requirement: RV-8 — Closure payload gate

Closure SHALL require the payload to be a JSON object. It SHALL proceed only when `resolved` is boolean true. An object with absent, null, false or non-boolean `resolved` SHALL be acknowledged as `not resolved` without store access; a non-object payload SHALL fail.

#### Scenario: Reopened notification

- **WHEN** a closure payload contains `resolved: false`
- **THEN** closure SHALL acknowledge it without reading or writing the store

### Requirement: RV-9 — Indexed closure decision

For a proceeding payload, closure SHALL require string `issue`, read `ticket.<issue>`, decode its string `link`, then read that link. Missing index or link SHALL be acknowledged as `no index` or `no link`. A non-open link SHALL be acknowledged with its state. An open link with no ticket SHALL be acknowledged as `no ticket`; one attached to another ticket SHALL be acknowledged as `other ticket`. Malformed required values or other read failures SHALL fail.

#### Scenario: Matching open link

- **WHEN** the index points to an open link whose ticket equals the payload issue
- **THEN** closure SHALL select that link for the RV-10 write

#### Scenario: Stale ticket notification

- **WHEN** the indexed link is open with a different ticket
- **THEN** closure SHALL acknowledge `other ticket` without a write

### Requirement: RV-10 — Close-link write

For the matching open-link case, closure SHALL first write the ticket-closed outbox entry (`TEV-6`) and then perform exactly one overwrite with `{"state":"closed","ticket":"<unchanged-ticket>","episode":"<unchanged-episode>"}`, and acknowledge only after the write succeeds and the `OBX-4` ready marking and flush were attempted. Apart from that one outbox entry it SHALL neither write another store nor delete data. A failure of the outbox write SHALL fail closure without the link write. The entry SHALL be written before, not after, the link write and SHALL be guarded by the link state (`TEV-6`), because `RV-12` skips an already-closed link on redelivery and an entry written after the link write would be lost on a crash between the two.

#### Scenario: Link is closed

- **WHEN** closure reads open link L for matching ticket T and episode E
- **THEN** it SHALL overwrite L with exactly `{"state":"closed","ticket":"T","episode":"E"}`

#### Scenario: Closure announces the closed ticket

- **GIVEN** open link L carries ticket T in episode E
- **WHEN** closure succeeds
- **THEN** outbox entry `ticket_closed.T.E` SHALL have been written before the link overwrite and `aegis.ticket.closed` SHALL be published with message id `ticket-closed:T:E`

#### Scenario: Outbox write fails

- **GIVEN** closure selected open link L for ticket T in episode E
- **WHEN** writing entry `ticket_closed.T.E` fails
- **THEN** closure SHALL fail the delivery and SHALL NOT overwrite the link

### Requirement: RV-11 — Closure failure boundary

Malformed payload, index or link data and any required progress, store-read, outbox-write or store-write failure SHALL fail closure. No action after the failing step SHALL occur; earlier external effects SHALL remain. Closure SHALL make no YouTrack request and SHALL publish no event other than the ticket-closed event of `TEV-6`, which it SHALL publish only through the outbox (`OBX-2`).

#### Scenario: Closed-link write fails

- **WHEN** the final store overwrite fails
- **THEN** closure SHALL fail the delivery without a later action and the `staged` ticket-closed entry SHALL NOT be published while its guard is false

#### Scenario: Not-resolved notification

- **GIVEN** a closure payload that does not select a matching open link under `RV-8` or `RV-9`
- **WHEN** closure acknowledges a payload as `not resolved`, `no index`, `no link`, `no ticket` or `other ticket`
- **THEN** it SHALL write no outbox entry and publish no event

### Requirement: RV-12 — Closure redelivery safety

Redelivery SHALL restart closure with fresh reads. If a prior write succeeded, the new run SHALL observe the link as closed or subsequently changed and SHALL not repeat that write. Duplicate webhook and synthetic closure events SHALL therefore be safe for the same current link state.

#### Scenario: Write result was lost

- **WHEN** a close-link write succeeded but its result was not observed and the event is redelivered
- **THEN** the new run SHALL read the current non-open link and acknowledge without writing it again

### Requirement: RV-13 — Closure progress points

For a bus delivery, closure SHALL send `InProgress` immediately before the index read, link read and close-link write. A progress failure SHALL prevent the associated store call.

#### Scenario: Progress fails before link write

- **WHEN** `InProgress` fails after the matching open link was read
- **THEN** closure SHALL fail without overwriting the link

### Requirement: RV-15 — Exclusive closure writer

Closure SHALL be the only active procedure that changes a link from open to closed. The webhook procedure SHALL only publish, and ticketing SHALL only request closure through an event.

#### Scenario: Ticket poll detects resolution

- **WHEN** ticketing detects that an attached issue is resolved
- **THEN** it SHALL publish a closure event rather than write the link closed itself

### Requirement: RV-22 — External workflow payload

The external YouTrack workflow SHALL notify the core with its own JSON object containing string `issue` and boolean `resolved`. The repository SHALL NOT treat YouTrack's native webhook schema as the closure contract.

#### Scenario: Issue becomes resolved

- **WHEN** the external workflow reports the transition
- **THEN** its request body SHALL identify the readable issue id and set `resolved` to true

### Requirement: RV-23 — External delivery prerequisite

The external workflow SHALL reach the deployed exact path `/v1/youtrack` through an ingress that authenticates the request. Workflow installation, ingress exposure and credentials are deployment prerequisites outside the core implementation.

#### Scenario: Request reaches the core

- **WHEN** ingress accepts an authenticated workflow request
- **THEN** it SHALL forward the request to the core's `/v1/youtrack` route

### Requirement: RV-26 — Shared HTTP route composition

The YouTrack endpoint SHALL be composed with the Alertmanager endpoint in one exact-path HTTP router and one server. Adding the route SHALL NOT relax either endpoint's path or method matching.

#### Scenario: Unclean route form

- **WHEN** a client sends `POST /v1/youtrack/`
- **THEN** the shared router SHALL return `404`

### Requirement: RV-28 — Reverse-channel outcome records

The reverse channel SHALL emit INFO `youtrack webhook published` with `status` and event sequence, INFO `closure skipped` with consumer, sequence and state, and INFO `link closed` with consumer, sequence, issue, link, episode and ticket. A synthetic resolved-event publication SHALL emit INFO `closure published` with consumer, sequence, link, episode and ticket. Refused webhook requests SHALL use the shared WARN `webhook refused` record. These records SHALL contain no body or secret.

#### Scenario: Closure succeeds

- **WHEN** closure overwrites a matching open link
- **THEN** it SHALL emit `link closed` with the link identity and preserved episode and ticket

#### Scenario: Webhook input is refused

- **WHEN** the webhook endpoint rejects invalid JSON
- **THEN** it SHALL emit `webhook refused` without the request body
