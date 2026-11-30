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

Startup SHALL ensure the required buckets: the records and data buckets and, when any process, effector or `emit` step is configured, KV `aegis_proc` (file, history 1, TTL 7 days), `aegis_effects` (file, history 1, TTL 7 days), `aegis_outbox` (file, history 1, TTL 7 days), `aegis_timers` (file, history 1, no TTL), `aegis_locks` (file, history 1, TTL 60 s) and Object Store `aegis_blobs` (file, TTL 7 days). `aegis_effects` SHALL hold only `done.<cmd_id>` and `sent.<cmd_id>` keys (`EFC-6`); the data bucket SHALL receive no keys from processes or effectors. Because `procedures/now/ticket.yaml` uses `emit` (`TEV-2`), the runtime buckets are required in the v1 production configuration. A pre-existing store whose hard requirements (storage and subjects for the stream; storage and TTL for buckets) conflict SHALL stop startup; non-critical differences such as duplicate window or history MAY be reported as warnings.

#### Scenario: Incompatible existing bucket

- **WHEN** a required existing bucket has an incompatible storage or TTL setting
- **THEN** startup SHALL fail before opening the HTTP listener

#### Scenario: Runtime buckets not needed

- **GIVEN** a procedures directory with no process file, no configured effector and no `emit` step
- **WHEN** the core starts
- **THEN** startup SHALL NOT create the runtime buckets

### Requirement: LNK-16 — Mutable link overwrite

The Store contract SHALL provide overwrite `Put` for mutable link-state transitions. Immutable records SHALL continue to use create-only persistence.

#### Scenario: Closing a link

- **WHEN** the reverse channel transitions an existing open link to closed
- **THEN** it SHALL be able to replace that link value with `Put` without changing any record

### Requirement: STR-1 — Revision-conditioned update

The Store contract SHALL provide `Update(key, value, revision)` that writes only when the key's latest revision equals `revision` and otherwise returns an error matching `ErrRevision` without changing the value, within the `IF-5` deadline.

#### Scenario: Concurrent writer

- **GIVEN** key K at revision 6
- **WHEN** `Update(K, v, 5)` is called
- **THEN** it SHALL return `ErrRevision` and K SHALL remain at revision 6

### Requirement: STR-2 — Revision-conditioned delete

The Store contract SHALL provide `Delete(key, revision)` that removes the key only at that revision and otherwise returns `ErrRevision`; it SHALL NOT be used on the records bucket (`MOD-6`).

#### Scenario: Timer re-armed before delete

- **GIVEN** timer key T was read at revision 3 and rewritten at revision 4
- **WHEN** the scheduler calls `Delete(T, 3)`
- **THEN** the delete SHALL fail with `ErrRevision` and the revision-4 value SHALL remain

### Requirement: STR-3 — Revision on read

`Get` SHALL return the latest revision with the value so a caller can condition a later `Update` or `Delete` on it.

#### Scenario: Read then update

- **GIVEN** key K at revision 9 and no other writer
- **WHEN** a caller reads K and calls `Update(K, v, 9)`
- **THEN** the update SHALL succeed and return revision 10
