# Reverse Channel Specification (delta)

## MODIFIED Requirements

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
