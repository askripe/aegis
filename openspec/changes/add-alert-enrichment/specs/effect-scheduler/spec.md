# effect-scheduler Specification

## Purpose

Define durable timers and the exhausted-delivery bridge that turn timeouts, delays and exhausted effector delivery into explicit events without relying on delayed-message headers.

## ADDED Requirements

### Requirement: SCH-1 — Durable timers

A timer SHALL be stored at `t.<timer_id>` in KV bucket `aegis_timers` as `{"due","subject","msg_id","data"}`, where `subject` is `aegis.timer.<type>` and `msg_id` is `timer:<timer_id>`. Timers SHALL be armed with create-or-keep and cancelled with delete, only through a process `pending` list (`EFR-8`). The timer id SHALL be the first 40 characters of the lowercase hexadecimal SHA-256 of the UTF-8 text `<pid>\n<timer name>\n<gen>`, where `gen` is the decimal generation of the timer name in the process record (`EFR-13`) and slot deadline timers use name `slot:<slot>` and the slot generation.

#### Scenario: Timer armed twice

- **GIVEN** no key `t.X` exists
- **WHEN** a pending flush arms timer id X twice
- **THEN** one timer key SHALL exist with the first stored value

### Requirement: SCH-2 — Leader lease

At most one scheduler instance SHALL fire timers at a time, holding key `scheduler` in KV bucket `aegis_locks` by revision-conditioned renewal every 5 s with a lease of 15 s. An instance that fails to renew SHALL stop firing before its lease ends. A stopping leader SHALL release the lease under `IF-21`.

#### Scenario: Leader dies

- **GIVEN** the leader stops renewing
- **WHEN** the lease end passes
- **THEN** another instance SHALL acquire the lease and fire due timers

### Requirement: SCH-3 — Firing

The leader SHALL publish a due timer's `data` on its `subject` with its `msg_id` and afterwards delete `t.<timer_id>` conditioned on the revision it read. A timer SHALL NOT be fired before `due`; it MAY be fired late. Overdue timers found at startup or leadership acquisition SHALL be fired.

#### Scenario: Crash between publish and delete

- **GIVEN** timer X was published and `t.X` still exists
- **WHEN** the scheduler restarts
- **THEN** it SHALL publish timer X again with the same message id

### Requirement: SCH-4 — Timer event payload

A timer event SHALL be `{"v":1,"kind":"timer","timer_id","name","pid","type","gen","due"}`. The process runtime SHALL apply a `slot:<slot>` timer only under `EFR-10` and a domain timer only under `EFR-13`.

#### Scenario: Deadline timer after completion

- **GIVEN** slot `q` completed and its timer cancel was lost
- **WHEN** timer `slot:q` fires
- **THEN** the process SHALL drop it with reason `not_armed`

### Requirement: SCH-5 — Domain timers

A transition MAY arm `{name, after}` timers due at the commit time of `EFR-10` plus `after`, with `after` between 1 s and the process `max_lifetime`, or between 1 s and 6 days for an open-lifetime process (`EFR-21`); names beginning with `sys:` are reserved for the runtime; the transition SHALL receive the timer as an event of kind `timer`.

#### Scenario: Repeat after ten minutes

- **GIVEN** a transition committed at time c arms timer `repeat` with `after: 10m`
- **WHEN** the timer fires
- **THEN** a `timer` event named `repeat` SHALL reach the process no earlier than c + 10 min

### Requirement: SCH-6 — Exhausted-delivery bridge

Every core instance SHALL subscribe to `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.*` and, for an advisory naming a consumer whose name begins with `eff-`, SHALL load the stream message by its sequence, decode the command, wait one `AckWait` of that consumer, re-read `done.<cmd_id>` and, if still absent, finish it with status `exhausted`, class `exhausted` and code `write_sent` when `sent.<cmd_id>` exists or `no_outcome` otherwise, under `EFC-6` and `EFC-9`. This path SHALL cover every command whose `MaxDeliver` deliveries, including the two reserved for the reconcile grace and reconciliation of `EFC-6`, were used up without an outcome, such as by a crash loop. Duplicate handling by several instances SHALL be resolved by the create-only `done` record. Advisories for other consumers SHALL only be logged. The bridge SHALL NOT write process state.

#### Scenario: Effector crashed on every attempt

- **GIVEN** command C reached `MaxDeliver` without any handler outcome
- **WHEN** the advisory arrives at two instances
- **THEN** `done.C` SHALL be created once with `exhausted` and the same result and dead letter SHALL be published

#### Scenario: Write marker present

- **GIVEN** command C on `aegis.cmd.youtrack.comment` reached `MaxDeliver`, `sent.C` exists and `done.C` does not
- **WHEN** the bridge finishes C after the grace
- **THEN** the result SHALL have status `exhausted` and code `write_sent`

#### Scenario: Late attempt finished during the grace

- **GIVEN** the advisory for C arrived and a still-running attempt created `done.C` with `ok` within the grace
- **WHEN** the bridge re-reads `done.C`
- **THEN** it SHALL publish nothing of its own

### Requirement: SCH-7 — Missed advisories

A missed or unreadable advisory SHALL NOT leave a process waiting indefinitely; the caller's deadline timer (`EFR-10`) SHALL be the backstop.

#### Scenario: Bridge was down

- **GIVEN** no instance was subscribed when the advisory for C was sent
- **WHEN** the deadline of the slot waiting for C passes
- **THEN** the waiting slot SHALL become `timed_out`

### Requirement: SCH-8 — No delayed-message dependency

Timeouts, delays and exhausted-delivery outcomes SHALL NOT depend on a delayed-delivery message header, per-message TTL scheduling or advisory content being stored as domain state.

#### Scenario: Server lacks message scheduling

- **GIVEN** a NATS server without message scheduling headers
- **WHEN** a timer becomes due
- **THEN** it SHALL still fire through the scheduler
