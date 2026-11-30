# ingestion Specification (delta)

## MODIFIED Requirements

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

A record key SHALL be `record.<id>`, where `<id>` is a 26-character uppercase Crockford-base32 ULID whose 48-bit time is the hook message's `received_at` in epoch milliseconds and whose 80-bit randomness is the first 80 bits of the SHA-256 of the hook message's `dedup_key` and stream sequence (`<dedup_key>\n<sequence>`). `received_at` in the record SHALL be the hook message's `received_at`.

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

Change: a publish failure negatively acknowledges the hook message instead of answering 500.

On a publish failure the stage SHALL stop later publications and negatively acknowledge; the record and acknowledged events SHALL remain and the redelivery SHALL publish the remaining events with their fixed message ids (`MOD-16`).

#### Scenario: Second event fails

- **GIVEN** a record with three alerts and event 0 acknowledged
- **WHEN** event 1 of 3 fails to publish
- **THEN** the redelivery SHALL deduplicate event 0 and publish events 1 and 2

#### Scenario: Middle event fails

- **GIVEN** an earlier event for the record was acknowledged
- **WHEN** the next event publish fails
- **THEN** the stage SHALL negatively acknowledge, retain prior writes and publish no later event in that execution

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

## ADDED Requirements

### Requirement: MOD-23 — Trace context through the ingest stage

The `ingest` stage SHALL handle a hook message in a span that is a child of the hook message's trace context (`ING-13`, `IF-25`), and every alert event it publishes for that hook SHALL carry that trace in its `traceparent` header. A redelivery SHALL keep the trace of the stored hook message; an alert event deduplicated by its message id keeps the headers of its first publication.

#### Scenario: Alert events in the hook's trace

- **GIVEN** a hook message with trace T that contains two alerts
- **WHEN** the `ingest` stage publishes alert events 0 and 1
- **THEN** both events SHALL carry a `traceparent` with trace T

