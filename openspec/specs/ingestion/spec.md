# Ingestion Specification

## Purpose

Define the observable contract of the hard-coded Alertmanager webhook ingestion path: immutable record creation, alert-event publication and the HTTP result.

## Requirements

### Requirement: MOD-1 — One record per accepted webhook

Change: one record per stored hook message instead of per answered request; ingress retries within the deduplication window collapse into one message (`ING-5`).

Every hook message stored on `aegis.in.alertmanager.notification` SHALL lead to exactly one record. The `ingest` stage SHALL NOT merge records of different hook messages.

#### Scenario: Retry to another replica

- **GIVEN** one notification answered by replica A with a lost answer and retried to replica B within the window
- **WHEN** the stage processes the bus
- **THEN** exactly one record SHALL exist for the notification

#### Scenario: Accepted webhook

- **WHEN** a hook message is stored on `aegis.in.alertmanager.notification`
- **THEN** exactly one new record SHALL exist for that hook message

### Requirement: MOD-2 — Repeated webhooks remain independent

Change: identical bodies within `ingress.dedup_window` are one notification; outside the window they remain independent. v1 created one record per request, so a byte-identical body sent twice inside the window by Alertmanager itself (not by a retry) was two records in v1 and is one in v2; the window is fixed only after the route-interval gate of `ING-12` so that this does not occur for the deployed receivers.

Identical Alertmanager bodies (equal `am:<h40>`, `ING-4`) received within `ingress.dedup_window` SHALL be one notification: one hook message, one record and one set of alert events. An identical webhook received after the window SHALL create a different record with its own events.

#### Scenario: Repeat notification hours later

- **GIVEN** `ingress.dedup_window` is 10 min
- **WHEN** Alertmanager resends an identical group 4 h later
- **THEN** a second record with its own events SHALL be created

#### Scenario: Identical body inside the window

- **GIVEN** `ingress.dedup_window` is 10 min
- **WHEN** Alertmanager sends a byte-identical group body twice 3 min apart
- **THEN** exactly one record and one set of alert events SHALL exist for both

#### Scenario: Byte-identical repeat

- **GIVEN** a webhook has completed successfully and `ingress.dedup_window` has elapsed
- **WHEN** the same body is submitted again
- **THEN** the second request SHALL lead to a different record key and independent events

### Requirement: MOD-3 — Record key and identifier

Change: the ULID is derived deterministically from the hook message so that a redelivered stage execution writes the same key.

A record key SHALL be `record.<id>`, where `<id>` is a 26-character uppercase Crockford-base32 ULID whose 48-bit time is the hook message's `received_at` in epoch milliseconds and whose 80-bit randomness is the first 80 bits of the SHA-256 of the hook message's `dedup_key` and stream sequence (`<dedup_key>\n<sequence>`). `received_at` in the record SHALL be the hook message's `received_at`. A directly delivered hook with an invalid envelope, body JSON, or `received_at` outside the 48-bit ULID time range SHALL fail before any record Create or alert publication.

#### Scenario: Same id on redelivery

- **GIVEN** a hook message delivered to the `ingest` stage
- **WHEN** the stage processes the same stream message twice
- **THEN** both executions SHALL compute the same record id

#### Scenario: Record key is generated

- **WHEN** the `ingest` stage starts processing a hook message
- **THEN** it SHALL compute a key matching `^record\.[0-9A-HJKMNP-TV-Z]{26}$`

### Requirement: MOD-4 — Collision retry

Change: `ErrExists` on a deterministic key means a previous execution wrote it.

When `Create` of the record reports that the key exists, the stage SHALL read it; if its `body` and `received_at` equal the message's, it SHALL continue with event publication; otherwise it SHALL terminate the delivery, log ERROR `record collision` and publish the message to `aegis.dlq.stage.ingest` with message id `dlq:seq:<n>`, where `<n>` is the stream sequence of the hook message.

#### Scenario: Previous execution wrote the record

- **GIVEN** `record.<id>` exists with the same body
- **WHEN** the stage redelivers
- **THEN** it SHALL publish the alert events and acknowledge

#### Scenario: Two consecutive collisions

- **GIVEN** `record.<id>` already exists with a different `body` or `received_at`
- **WHEN** the stage attempts to persist the record
- **THEN** it SHALL terminate the delivery, log ERROR `record collision` and publish the hook message to `aegis.dlq.stage.ingest` with message id `dlq:seq:<n>`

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

Change: the size check moves to ingress; the stage no longer answers HTTP.

A body whose hook message would exceed the server's maximum payload SHALL be answered `413` by ingress and SHALL NOT be published (`ING-3`, `ING-7`), so no record or event SHALL be created for it. If the stage nevertheless finds the encoded record refused as too large, it SHALL terminate the delivery, log ERROR `record too large` and publish the hook message to `aegis.dlq.stage.ingest` with message id `dlq:seq:<n>` (`MOD-4`), publishing no alert event.

#### Scenario: Body over the effective limit

- **GIVEN** the effective body limit is about 1 MB
- **WHEN** a 2 MiB Alertmanager body arrives at ingress
- **THEN** ingress SHALL answer `413`, no hook message SHALL be published and no record or event SHALL exist

#### Scenario: Record exceeds maximum payload

- **WHEN** record persistence is refused as too large
- **THEN** the stage SHALL terminate the delivery, log ERROR `record too large` and publish the hook message to `aegis.dlq.stage.ingest` without publishing an alert event

### Requirement: MOD-12 — Record-store failure

Change: a record failure no longer produces HTTP 500; the stage retries.

When record persistence fails other than by `ErrExists`, the stage SHALL publish no event and negatively acknowledge under `IF-11`; a timed-out write that reached storage SHALL be handled by `MOD-4` on redelivery.

#### Scenario: Store timeout

- **GIVEN** a hook message being processed by the `ingest` stage
- **WHEN** the record write times out
- **THEN** the delivery SHALL be retried and no duplicate record SHALL result

#### Scenario: Store returns an error

- **WHEN** the record store reports a failure other than `ErrExists`
- **THEN** the stage SHALL negatively acknowledge and SHALL NOT attempt event publication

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

**Legacy — historical reference.** In v1, `aegis.alert` carried exactly `{"record":<record-key>,"alert":<zero-based-index>}`. The ordered linking procedure looked up `body.alerts[alert]` in that record. Native v2 uses [MOD-24](#requirement-mod-24--v2-alert-event-payload).

### Requirement: MOD-16 — Alert-event message identifier

An alert event SHALL use message id `alertmanager:<record-id>:<alert-index>`.

#### Scenario: Message id is derived

- **WHEN** ingestion publishes an event for a record and alert index
- **THEN** its message id SHALL contain that record ULID and index in the required form

### Requirement: MOD-18 — Persist-before-publish ordering

Change: applies to the stage instead of the HTTP handler.

The record write SHALL be acknowledged before the first alert event is published, and events for one record SHALL be published serially in increasing alert-index order, each after the preceding acknowledgement, within one stage execution.

#### Scenario: Ordering

- **GIVEN** a hook message whose body carries two alerts
- **WHEN** a record with two alerts is processed
- **THEN** event 0 SHALL be acknowledged before event 1 is published

#### Scenario: Multi-alert request

- **WHEN** a hook message contains multiple alerts
- **THEN** the record SHALL exist before every event and event acknowledgements SHALL follow index order

### Requirement: MOD-19 — Zero-alert success

Change: the stage acknowledges instead of answering HTTP `200` with zero event sequences.

A hook message whose body has zero alerts (`MOD-9`) SHALL create one record, publish no alert event and be acknowledged; ingress has already answered `200` under `ING-5`.

#### Scenario: Missing alerts

- **GIVEN** a stored hook message whose body has no `alerts` member
- **WHEN** the `ingest` stage processes it
- **THEN** exactly one record SHALL exist, no alert event SHALL be published and the message SHALL be acknowledged

### Requirement: MOD-20 — Event-publication failure

Before publishing an alert, the stage SHALL use a create-only or revision-conditioned journal entry in `IF-14` for the stage, record and index. The entry SHALL identify the stream by name and creation time, bind the alert payload to its digest and store the expected stream tail. Hosts SHALL use the stored tail as a broker-enforced `Nats-Expected-Last-Sequence` predicate on the configured stream. Publish conditions SHALL apply to that alert publication only. A normal PubAck for the expected next sequence SHALL confirm the publication. A duplicate PubAck SHALL be verified against a stored message with the same subject, message id and payload.

On a publish failure the stage SHALL stop later publications and negatively acknowledge with delay. A redelivery SHALL skip confirmed entries and recover a pending attempt from the stream leader. If the tail is unchanged, it MAY retry with the same predicate. If the tail advanced, it SHALL read exactly the next sequence after the stored tail. A matching message confirms the publication. A different message at that position proves the previous predicate can no longer succeed, allowing a revision-conditioned update to a new tail. A missing position, an identity conflict or an inconsistent stream and journal SHALL leave the hook unacknowledged for recovery. When a publication is confirmed, the stage SHALL record its sequence durably before processing the next index.

#### Scenario: Second event fails

- **GIVEN** a record with three alerts, event 0 confirmed and a publication failure at event 1
- **WHEN** the delivery is retried after the duplicate window
- **THEN** it SHALL skip event 0 and complete events 1 and 2 in order

#### Scenario: Middle event fails

- **GIVEN** an earlier event for the record was acknowledged
- **WHEN** the next event publish fails
- **THEN** the stage SHALL negatively acknowledge, retain prior writes and publish no later event in that execution

#### Scenario: Confirmed storage with lost PubAck

- **GIVEN** the stream stored event 0 at the expected next sequence and its PubAck was lost before the journal was confirmed
- **WHEN** another host handles the hook after the duplicate window
- **THEN** the host SHALL confirm event 0 from the stored message, without a second publication, and finish the remaining events before acknowledging the hook

### Requirement: MOD-21 — Success response

Change: the HTTP response no longer carries record key and event sequences, because they are produced after the answer.

A successful Alertmanager request SHALL be answered as in `ING-5`: `200` with `{"accepted":"in:<dedup_key>","duplicate":<bool>}`.

#### Scenario: Accepted notification

- **GIVEN** a valid Alertmanager hook
- **WHEN** ingress acknowledges an Alertmanager hook
- **THEN** the response body SHALL carry its message id and duplicate flag

#### Scenario: Successful two-alert request

- **WHEN** ingress acknowledges a hook whose body carries two alerts
- **THEN** the `200` response SHALL be `{"accepted":"in:<dedup_key>","duplicate":<bool>}` without record key or event sequences

### Requirement: MOD-22 — Work survives client cancellation

Change: after the body is read only the hook publication remains in the HTTP request; record and event work runs in the stage, independent of any client.

After the request body has been read, the hook publication SHALL continue independently of client cancellation within its own deadline (`ING-5`, `IF-23`). Record and event operations SHALL run in the `ingest` stage (`ING-9`) and SHALL NOT depend on the HTTP connection.

#### Scenario: Client disconnects after upload

- **GIVEN** ingress has read a complete Alertmanager body
- **WHEN** the client disconnects before the answer
- **THEN** the publication SHALL complete within its deadline and the stage SHALL create the record and events from the stored hook message

### Requirement: IF-23 — Detached ingestion context

The context used for persistence and publication after body read SHALL not be cancelled solely because the HTTP client connection ended.

#### Scenario: Request context is cancelled

- **GIVEN** ingestion has read the complete body
- **WHEN** the original request context is cancelled
- **THEN** downstream store and bus calls SHALL run under a detached bounded context

### Requirement: MOD-23 — Trace context through the ingest stage

The `ingest` stage SHALL handle a hook message in a span that is a child of the hook message's trace context (`ING-13`, `IF-25`), and every alert event it publishes for that hook SHALL carry that trace in its `traceparent` header. Missing or invalid input context SHALL start a local root. The stage SHALL derive `Aegis-Hook-At` and `Aegis-Hook-Source` on its outputs from the stored hook envelope (`ING-3`, `OBS-9`). A redelivery SHALL keep the trace of the stored hook message; an alert event deduplicated by its message id keeps the headers of its first publication.

#### Scenario: Alert events in the hook's trace

- **GIVEN** a hook message with trace T that contains two alerts
- **WHEN** the `ingest` stage publishes alert events 0 and 1
- **THEN** both events SHALL carry a `traceparent` with trace T

### Requirement: MOD-24 — v2 alert-event payload

For each alert element, the native `ingest` stage SHALL publish a JSON object on `aegis.alert` containing `schema_version` (integer `2`), `record` (the persisted record key as a string) and `alert` (the zero-based array index as an integer).

The stage SHALL include the notification's `externalURL` when it is a string. For an alert element that can be decoded as an object with string-or-null `status` and `startsAt` and object-or-null `labels` and `annotations`, the stage SHALL copy the available fields below. If the element cannot be decoded in that form, the stage SHALL omit all fields derived from that element.

| Event field | Source and type |
|---|---|
| `status` | Alert `status` string |
| `alertname` | Alert `labels.alertname` string |
| `labels` | Alert `labels` object, with its original JSON values |
| `starts_at` | Alert `startsAt` string |
| `runbook_url` | Alert `annotations.runbook_url` string |
| `externalURL` | Notification `externalURL` string, shared by all events for the notification |

The stage SHALL omit missing, null or incorrectly typed source fields and SHALL NOT copy any other fields into the event. Publication of an event does not imply that it has the fields needed for native linking. `LNK-12` defines how linking handles invalid input.

#### Scenario: Two alerts carry their own fields

- **GIVEN** a notification with a string `externalURL`, two alerts with different names and statuses, and a string runbook URL on only the first alert
- **WHEN** the stage publishes their alert events
- **THEN** both events SHALL carry version `2`, the same `record` and `externalURL`, and their respective indexes and alert fields, with `runbook_url` present only on the first event

#### Scenario: An alert label has the wrong type

- **GIVEN** a decodable alert element with a numeric `labels.alertname`
- **WHEN** the stage publishes its alert event
- **THEN** the event SHALL carry version, record, index and the original `labels` object, and SHALL omit the top-level `alertname` field

#### Scenario: An alert element cannot be decoded

- **GIVEN** an alert element with a numeric `status` and an otherwise valid `labels` object in a notification with a string `externalURL`
- **WHEN** the stage publishes its alert event
- **THEN** the event SHALL carry only version, record, index and the notification's `externalURL`
