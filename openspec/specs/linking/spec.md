# Linking Specification

## Purpose

Define how persisted Alertmanager alerts are assigned to links and episodes, recorded as membership and emitted for ticketing.

## Requirements

### Requirement: LNK-1 — Linking consumer

Linking SHALL consume `aegis.alert` through the durable consumer named `linking` using the shared event-bus settings.

#### Scenario: Linking starts

- **WHEN** the active procedure set is started
- **THEN** consumer `linking` SHALL listen on `aegis.alert`

### Requirement: LNK-2 — Linking input

Linking SHALL read the record named by the event and select `body.alerts[alert]`. It SHALL derive its decision only from the event, stored record, current link and alert `status` and `labels.alertname`.

#### Scenario: Event selects one alert

- **WHEN** an event names record R and alert index N
- **THEN** linking SHALL process element N of R's stored `body.alerts`

### Requirement: LNK-3 — Alert identity

Alert identity SHALL be the string value of `labels.alertname` alone. Its hash SHALL be the 64-character lowercase hexadecimal SHA-256 of the identity's UTF-8 bytes.

#### Scenario: Two instances share alertname

- **WHEN** two alerts have the same `alertname` and different other labels
- **THEN** linking SHALL derive the same identity hash for both

### Requirement: LNK-4 — Link key

The current link for an identity SHALL be stored under `link.<hash>` in the data store.

#### Scenario: Identity is hashed

- **WHEN** linking derives an alert identity hash H
- **THEN** it SHALL read and write the link key `link.H`

### Requirement: LNK-5 — Link value written by linking

When linking opens a link it SHALL write exactly `{"state":"open","episode":"<episode>"}`. Linking SHALL write no ticket field.

#### Scenario: Absent link opens

- **WHEN** a firing alert has no current link
- **THEN** linking SHALL create the two-field open-link value

### Requirement: LNK-6 — Linking state ownership

Linking SHALL write a link only when it is absent or closed, and SHALL transition it only to open. It SHALL never overwrite an open link.

#### Scenario: Existing open link

- **WHEN** any alert maps to an open link
- **THEN** linking SHALL retain the existing link value and episode

### Requirement: LNK-7 — Episode identifier

The episode of a newly opened link SHALL be the decimal configured-stream sequence of the opening `aegis.alert` event without leading zeros. Later alerts and writers SHALL retain that episode until closure.

#### Scenario: Event 42 opens link

- **WHEN** input event sequence 42 opens an absent or closed link
- **THEN** the link and membership SHALL use episode `"42"`

### Requirement: LNK-8 — Membership

For every alert accepted into an open link, linking SHALL create-or-keep `member.<hash>.<episode>.<record-key>.<alert-index>` with value containing exactly `link`, `episode`, `record` and `alert`. An existing key SHALL count as already written and SHALL not be overwritten.

#### Scenario: Delivery is repeated

- **WHEN** the same event tries to create the same membership again
- **THEN** the existing membership SHALL be accepted without modification

### Requirement: LNK-9 — Link event

Linking SHALL publish `aegis.link` with exactly `link`, `record` and `alert`, using message id `linking:<input-sequence>`, and SHALL wait for acknowledgement.

#### Scenario: Alert is linked

- **WHEN** membership persistence succeeds
- **THEN** linking SHALL publish the link event with the input event's sequence in its message id

### Requirement: LNK-10 — Linking commit order

For one input, a required link write SHALL occur before membership creation, membership SHALL occur before link-event publication, and success SHALL be returned only after publication acknowledgement.

#### Scenario: New link completes

- **WHEN** a firing alert opens an absent link successfully
- **THEN** observers SHALL see link, membership and event effects in that order

### Requirement: LNK-11 — Linking behaviour table

Only `firing` MAY open an absent or closed link. Firing on an open link and any status on an open link SHALL add membership and publish while retaining its episode. A non-firing alert with an absent or closed link, or any alert with another link state, SHALL write and publish nothing and SHALL complete successfully.

#### Scenario: Resolved alert has no open link

- **WHEN** a resolved alert maps to an absent or closed link
- **THEN** linking SHALL acknowledge it without link, membership or event writes

#### Scenario: Resolved alert has open link

- **WHEN** a resolved alert maps to a valid open link
- **THEN** linking SHALL add membership and publish `aegis.link` using the existing episode

### Requirement: LNK-12 — Linking failure boundary

Malformed payload, record, alert or link values and any required store, bus or progress failure SHALL fail the run. No action after the failing point SHALL occur; earlier acknowledged effects SHALL remain.

#### Scenario: Record does not exist

- **WHEN** linking cannot read the event's record
- **THEN** it SHALL fail before reading or writing a link

### Requirement: LNK-13 — Linking redelivery safety

Redelivery SHALL re-read current state. A link already opened by an earlier attempt SHALL not be overwritten; membership create-or-keep and message-id deduplication SHALL make repeated effects safe within their defined guarantees.

#### Scenario: Link write succeeded but delivery failed later

- **WHEN** redelivery finds the same link already open with the input episode
- **THEN** linking SHALL retain it and continue with the same membership and event identity

### Requirement: LNK-14 — Linking progress points

For a bus delivery, linking SHALL send `InProgress` immediately before each record/link read, link/member write and event publish. A progress failure SHALL prevent the associated external call.

#### Scenario: Progress fails before membership

- **WHEN** `InProgress` fails at the membership point
- **THEN** membership creation and event publication SHALL not occur

### Requirement: LNK-18 — Linking outcome records

Successful publication SHALL emit INFO `alert linked` with `consumer`, `seq`, `link`, `episode` and boolean `opened`. A successful skip SHALL emit INFO `alert not linked` with `consumer`, `seq`, `link` and `state`. Neither record SHALL contain alert labels or record bodies.

#### Scenario: Firing opens a link

- **WHEN** linking opens, records and publishes an alert successfully
- **THEN** it SHALL emit one `alert linked` record with `opened: true`
