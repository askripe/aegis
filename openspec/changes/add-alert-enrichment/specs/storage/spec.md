# Storage Specification (delta)

## MODIFIED Requirements

### Requirement: IF-14 — Store compatibility at startup

Startup SHALL ensure the required buckets: the records and data buckets and, when any process, effector or `emit` step is configured, KV `aegis_proc` (file, history 1, TTL 7 days), `aegis_effects` (file, history 1, TTL 7 days), `aegis_outbox` (file, history 1, TTL 7 days), `aegis_timers` (file, history 1, no TTL), `aegis_locks` (file, history 1, TTL 60 s) and Object Store `aegis_blobs` (file, TTL 7 days). `aegis_effects` SHALL hold only `done.<cmd_id>` and `sent.<cmd_id>` keys (`EFC-6`); the data bucket SHALL receive no keys from processes or effectors. Because `procedures/now/ticket.yaml` uses `emit` (`TEV-2`), the runtime buckets are required in the v1 production configuration. A pre-existing store whose hard requirements (storage and subjects for the stream; storage and TTL for buckets) conflict SHALL stop startup; non-critical differences such as duplicate window or history MAY be reported as warnings.

#### Scenario: Incompatible existing bucket

- **WHEN** a required existing bucket has an incompatible storage or TTL setting
- **THEN** startup SHALL fail before opening the HTTP listener

#### Scenario: Runtime buckets not needed

- **GIVEN** a procedures directory with no process file, no configured effector and no `emit` step
- **WHEN** the core starts
- **THEN** startup SHALL NOT create the runtime buckets

## ADDED Requirements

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
