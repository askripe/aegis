# Ingestion Specification

## Purpose

Define the observable contract of the hard-coded Alertmanager webhook ingestion path: immutable record creation, alert-event publication and the HTTP result.

## Requirements

### Requirement: MOD-1 — One record per accepted webhook

Every `POST /v1/alertmanager` request answered with `200` SHALL create exactly one new record. Ingestion SHALL NOT merge or deduplicate records.

#### Scenario: Accepted webhook

- **WHEN** a valid webhook is accepted
- **THEN** exactly one new record SHALL exist for that request

### Requirement: MOD-2 — Repeated webhooks remain independent

An identical repeated webhook SHALL create a different record with its own events.

#### Scenario: Byte-identical repeat

- **GIVEN** a webhook has completed successfully
- **WHEN** the same body is submitted again
- **THEN** the second request SHALL receive a different record key and independent events

### Requirement: MOD-3 — Record key and identifier

A record key SHALL be `record.<id>`, where `<id>` is a 26-character uppercase Crockford-base32 ULID generated from the receive time and cryptographic randomness.

#### Scenario: Record key is generated

- **WHEN** ingestion starts handling a valid request
- **THEN** it SHALL generate a key matching `^record\.[0-9A-HJKMNP-TV-Z]{26}$`

### Requirement: MOD-4 — Collision retry

When create-only persistence reports that a generated record key exists, ingestion SHALL generate one replacement id and retry once. A second collision SHALL fail the request as a storage failure.

#### Scenario: Two consecutive collisions

- **GIVEN** both the initial and replacement record keys already exist
- **WHEN** ingestion attempts to persist the record
- **THEN** it SHALL stop after the second collision and return the storage-failure outcome

### Requirement: MOD-7 — Record value schema

The record value SHALL be one JSON object containing exactly `id`, `received_at`, `path` and `body`. `id` SHALL equal the ULID in the key, `received_at` SHALL be a UTC RFC3339 timestamp, and `path` SHALL be `/v1/alertmanager`.

#### Scenario: Stored record shape

- **WHEN** a webhook record is persisted
- **THEN** its value SHALL contain exactly the four required fields with the generated id and received request body

### Requirement: MOD-8 — JSON-equivalent body preservation

The record `body` SHALL preserve the webhook as the same JSON value without adding, removing or renaming fields. Ingestion SHALL NOT store request headers, credentials, client address or other request metadata.

#### Scenario: Body contains formatting and headers

- **WHEN** ingestion stores a valid JSON request with HTTP headers
- **THEN** the stored `body` SHALL be JSON-equivalent to the request body and SHALL contain none of the headers

### Requirement: MOD-9 — Alert counting

Ingestion SHALL publish events for the elements of the top-level `alerts` array. A missing, null or non-array `alerts` member SHALL mean zero alerts. If `alerts` occurs more than once, the last member SHALL determine the count.

#### Scenario: No usable alerts array

- **WHEN** the valid JSON body has no top-level array-valued `alerts`
- **THEN** ingestion SHALL treat the request as containing zero alerts

### Requirement: MOD-10 — Invalid request body

A body that cannot be read, is not valid UTF-8 or is not valid JSON SHALL produce HTTP `400` and SHALL create no record or event. A UTF-8 BOM before the JSON value SHALL be invalid JSON.

#### Scenario: Invalid JSON

- **WHEN** `/v1/alertmanager` receives an invalid JSON body
- **THEN** the response SHALL be `400` and no ingestion state SHALL be written

### Requirement: MOD-11 — Oversized record

When the encoded record does not fit in one NATS message, ingestion SHALL return HTTP `413` and SHALL create no record or event.

#### Scenario: Record exceeds maximum payload

- **WHEN** record persistence is refused as too large
- **THEN** ingestion SHALL return `413` without publishing an alert event

### Requirement: MOD-12 — Record-store failure

When record persistence fails for a reason other than an oversized value, ingestion SHALL return HTTP `500` and SHALL publish no event. A timed-out write MAY have reached storage and is not rolled back.

#### Scenario: Store returns an error

- **WHEN** the record store reports a non-size failure
- **THEN** ingestion SHALL return `500` and SHALL NOT attempt event publication

### Requirement: MOD-13 — One event per alert

A record with N elements in `body.alerts` SHALL produce exactly N alert events, one for each zero-based alert index.

#### Scenario: Three alerts

- **WHEN** a persisted record contains three alert elements
- **THEN** ingestion SHALL publish exactly three alert events for indexes 0, 1 and 2

### Requirement: MOD-14 — Alert-event subject and stream

Alert events SHALL be published on `aegis.alert` in the file-backed stream named by `nats.stream`, configured for `aegis.>` subjects.

#### Scenario: Alert event is persisted

- **WHEN** ingestion publishes an alert event
- **THEN** the event SHALL be acknowledged from subject `aegis.alert` in the configured stream

### Requirement: MOD-15 — Alert-event payload

An alert-event payload SHALL be exactly `{"record":<record-key>,"alert":<zero-based-index>}` as a JSON object with `record` and `alert` and no copied alert fields.

#### Scenario: Second alert is published

- **WHEN** ingestion publishes the event for alert index 1
- **THEN** the payload SHALL name the persisted record and integer index 1 only

### Requirement: MOD-16 — Alert-event message identifier

An alert event SHALL use message id `alertmanager:<record-id>:<alert-index>`.

#### Scenario: Message id is derived

- **WHEN** ingestion publishes an event for a record and alert index
- **THEN** its message id SHALL contain that record ULID and index in the required form

### Requirement: MOD-18 — Persist-before-publish ordering

The record write SHALL be acknowledged before the first event is published. Events for one record SHALL be published serially in increasing alert-index order, each after the preceding acknowledgement.

#### Scenario: Multi-alert request

- **WHEN** a webhook contains multiple alerts
- **THEN** the record SHALL exist before every event and event acknowledgements SHALL follow index order

### Requirement: MOD-19 — Zero-alert success

A valid webhook with zero alerts SHALL create one record, publish no event and return HTTP `200`.

#### Scenario: Missing alerts

- **WHEN** a valid body has no `alerts` member
- **THEN** ingestion SHALL return `200` with one record and zero event sequences

### Requirement: MOD-20 — Event-publication failure

Ingestion SHALL return `200` only after all events are acknowledged. On a publish failure it SHALL stop later publications and return `500`; the record and already acknowledged events SHALL remain.

#### Scenario: Middle event fails

- **GIVEN** an earlier event for the request was acknowledged
- **WHEN** the next event publish fails
- **THEN** ingestion SHALL return `500`, retain prior writes and publish no later event for that request

### Requirement: MOD-21 — Success response

A successful response SHALL be JSON `{"record":"record.<id>","events":[<seq>,...]}` with acknowledged stream sequences in alert-index order. `events` SHALL be an array and SHALL be empty for zero alerts.

#### Scenario: Successful two-alert request

- **WHEN** both alert events are acknowledged
- **THEN** the `200` response SHALL contain the record key and both sequences in publication order

### Requirement: MOD-22 — Work survives client cancellation

After the request body has been read, record and event operations SHALL continue independently of client cancellation while retaining their own call deadlines.

#### Scenario: Client disconnects after upload

- **WHEN** the client disconnects after the complete body is read
- **THEN** ingestion SHALL continue its bounded persistence and publication work

### Requirement: IF-23 — Detached ingestion context

The context used for persistence and publication after body read SHALL not be cancelled solely because the HTTP client connection ended.

#### Scenario: Request context is cancelled

- **GIVEN** ingestion has read the complete body
- **WHEN** the original request context is cancelled
- **THEN** downstream store and bus calls SHALL run under a detached bounded context
