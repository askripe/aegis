# Storage Specification

## Purpose

Define persistent record and data-store behaviour exposed to ingestion and procedures.

## Requirements

### Requirement: MOD-5 — Record bucket

Records SHALL be stored in the file-backed KV bucket named by `nats.records_bucket`, with a seven-day TTL.

#### Scenario: Record store is ensured

- **WHEN** the core prepares storage
- **THEN** the configured records bucket SHALL be file-backed and configured with a seven-day TTL

### Requirement: MOD-6 — Immutable records

Record persistence SHALL be create-only. The core SHALL NOT update or delete a record after creation.

#### Scenario: Existing record key

- **WHEN** record creation uses a key that already exists
- **THEN** the operation SHALL report existence and SHALL NOT overwrite the value

### Requirement: IF-1 — Store-to-bucket mapping

Each logical Store SHALL address exactly one NATS KV bucket.

#### Scenario: Store operation

- **WHEN** a caller uses a Store
- **THEN** the operation SHALL affect only the bucket represented by that Store

### Requirement: IF-2 — Create result contract

`Create` SHALL write only an absent key and SHALL distinguish an existing key from a value rejected for exceeding the server payload limit.

#### Scenario: Create existing key

- **WHEN** `Create` targets an existing key
- **THEN** it SHALL return an error matching `ErrExists` without changing the stored value

#### Scenario: Create oversized value

- **WHEN** NATS rejects the value as larger than the maximum payload
- **THEN** `Create` SHALL return an error matching `ErrTooLarge`

### Requirement: IF-3 — Get result contract

`Get` SHALL return the stored bytes for an existing key and an error matching `ErrNotFound` for an absent key.

#### Scenario: Key is absent

- **WHEN** `Get` reads a key that does not exist
- **THEN** it SHALL return `ErrNotFound`

### Requirement: IF-4 — Key validation

A store operation SHALL return an error matching `ErrInvalidKey` when the key is not valid for NATS KV.

#### Scenario: Invalid key

- **WHEN** a caller supplies an invalid KV key
- **THEN** the Store SHALL reject it before reporting success

### Requirement: IF-5 — Store-call deadline

Each store call SHALL be bounded by a five-second call deadline. A create implementation MAY retry only as permitted by the current NATS operation while remaining bounded by that deadline.

#### Scenario: Store does not answer

- **WHEN** a store operation remains blocked
- **THEN** it SHALL end with its context deadline rather than wait indefinitely

### Requirement: IF-14 — Store compatibility at startup

Startup SHALL ensure the required buckets. A pre-existing bucket whose hard requirements conflict with v1 SHALL stop startup; non-critical differences MAY be reported as warnings.

#### Scenario: Incompatible existing bucket

- **WHEN** a required existing bucket has an incompatible storage or TTL setting
- **THEN** startup SHALL fail before opening the HTTP listener

### Requirement: LNK-16 — Mutable link overwrite

The Store contract SHALL provide overwrite `Put` for mutable link-state transitions. Immutable records SHALL continue to use create-only persistence.

#### Scenario: Closing a link

- **WHEN** the reverse channel transitions an existing open link to closed
- **THEN** it SHALL be able to replace that link value with `Put` without changing any record
