# effect-runtime Specification

## Purpose

Define processes: pure CEL transitions over stored state, immutable settings and incoming events that issue typed calls, wait for their results in explicit slots, and commit state and outgoing messages atomically by compare-and-set.

## ADDED Requirements

### Requirement: EFR-1 — Process file kind

The core SHALL load every `*.yaml` file in `<procedures.dir>/processes/` once at startup as a process definition with `kind: process`, a unique process type `name` matching `[a-z][a-z0-9_]{0,30}`, a closed set of fields and compiled CEL transitions. A definition MAY declare `settings: {file, schema}`, naming a settings file and its JSON Schema file, both relative to `<procedures.dir>/settings/`; that directory SHALL NOT be scanned for process definitions. A load failure of a process definition (YAML, fields, CEL, targets) SHALL stop startup under `PRC-1`; a settings failure SHALL be handled under `EFR-22`. The name `proc` SHALL be reserved and SHALL NOT be used as a process type or effector target.

#### Scenario: Process type name collides

- **GIVEN** two process files declare `name: enrich`
- **WHEN** the core starts
- **THEN** loading SHALL fail naming both files and no NATS connection SHALL be opened

#### Scenario: Settings file is not a process definition

- **GIVEN** `<procedures.dir>/settings/enrichment.yaml` exists and process `enrich` declares `settings.file: enrichment.yaml`
- **WHEN** the core loads process definitions
- **THEN** it SHALL load only the files in `processes/` as definitions and SHALL read `enrichment.yaml` only as the settings of `enrich`

### Requirement: EFR-2 — Process entry points

A process definition SHALL declare exactly one of `start` (a root process: a non-empty list of `{subject, key}`, each subject under `aegis.` and each CEL `key` evaluating to a non-empty string) or `callable: true` (a process module started by commands on `aegis.cmd.proc.<name>`). It MAY declare `signals`, a list of `{subject, key}` that deliver events to an existing process; a subject MAY appear both as a start subject and as a signal. A root process MAY declare `lifetime: open` under `EFR-21`. Each enabled process type SHALL have one durable consumer `proc-<name>` filtering its start or command subjects, its signal subjects, `aegis.res.<name>`, `aegis.timer.<name>` and `aegis.sig.<name>` through `FilterSubjects`. When any process type is enabled, startup SHALL fail if the connected NATS server is older than 2.10.

#### Scenario: Root process consumer

- **GIVEN** process `enrich` with start subjects `aegis.ticket` and `aegis.ticket.repeat` and signal subjects `aegis.ticket`, `aegis.ticket.repeat` and `aegis.ticket.closed`
- **WHEN** the core starts
- **THEN** durable `proc-enrich` SHALL filter `aegis.ticket`, `aegis.ticket.repeat`, `aegis.ticket.closed`, `aegis.res.enrich`, `aegis.timer.enrich` and `aegis.sig.enrich`

#### Scenario: Old NATS server

- **GIVEN** an enabled process type and a NATS server reporting version 2.9.25
- **WHEN** the core starts
- **THEN** startup SHALL fail naming the server version before any consumer is created

### Requirement: EFR-3 — Pure transition input

A transition SHALL be a CEL program evaluated with exactly the variables `state`, `data`, `event`, `slot`, `result`, `slots`, `start_at`, `settings`, `settings_revision` and, for process modules, `params`. `event` SHALL contain `kind` (`start`, `signal`, `result` or `timer`), `id` (the message's `Nats-Msg-Id` header when present, otherwise `seq:<stream sequence>`), `subject`, `at` (the RFC 3339 time carried by the triggering envelope — `issued_at` of a command, `finished_at` of a result, `due` of a timer, `created_at` of an outbox-published event — or, for events without one, the stream message time), `data` and `restarted` (a boolean, `true` only for the start event that replaces an expired open-lifetime record under `EFR-21`, otherwise `false`). `state`, `data` and `slots` come from the stored record, which also carries the immutable `start_at` (the `event.at` of the creating start event or command); time windows that must stay fixed from the first attempt SHALL be computed from `start_at` or from values stored in `data`. `settings` SHALL be the immutable settings value of the process type (`EFR-22`) or null when none is declared, and `settings_revision` its revision string or `""`. The transition SHALL have no access to a clock, store, bus, network or randomness, and SHALL use only the CEL surface of `PRC-23` and `PRC-24` within the limits of `PRC-25`.

#### Scenario: Redelivered event sees the same time

- **GIVEN** a start event first delivered at 10:00 and redelivered at 10:05
- **WHEN** the transition evaluates `event.at`
- **THEN** both evaluations SHALL see the same value

#### Scenario: Transition reads settings

- **GIVEN** process type `enrich` loaded settings with revision R
- **WHEN** any transition of `enrich` evaluates `settings_revision`
- **THEN** it SHALL see R in every transition until the core restarts

### Requirement: EFR-4 — Transition output

A transition SHALL return a map with string `state` and optional `data` (map, replaces the stored data), `calls` (list of `{slot, target, args, timeout}`), `timers` (list of `{name, after}`), `cancel` (list of slot names), `result` (map) and `note` (a scalar string of at most 200 characters stating why the transition decided as it did; it SHALL NOT be stored in the record and SHALL be logged as `reason` under `EFR-20`). A state declared `terminal` SHALL require `result`. Any other shape SHALL be a transition error under `EFR-14`.

#### Scenario: Call list is not a list

- **GIVEN** a running process
- **WHEN** a transition returns `calls` as a map
- **THEN** the event SHALL be handled as a transition error and no command SHALL be published

#### Scenario: Transition explains a suppressed repeat

- **GIVEN** a running process receives a repeat signal
- **WHEN** its transition returns `{state: "idle", note: "repeat_suppressed_interval"}` and no calls
- **THEN** the commit SHALL succeed without storing `note` and the `process transition` record SHALL carry `reason` `repeat_suppressed_interval`

### Requirement: EFR-5 — Process identity

The process id of a root process SHALL be the first 32 characters of the lowercase hexadecimal SHA-256 of `<type>\n<key>`. The process id of a process module instance SHALL be the first 32 characters of the lowercase hexadecimal SHA-256 of the invoking command's `cmd_id`. The process record SHALL be stored at `proc.<type>.<pid>` in KV bucket `aegis_proc`.

#### Scenario: Duplicate start event

- **GIVEN** process `enrich` keyed by ticket and an existing record for ticket `SRE-12`
- **WHEN** a second `aegis.ticket` event for `SRE-12` with a different message id arrives
- **THEN** it SHALL address the existing record and SHALL NOT create a second process

### Requirement: EFR-6 — Start and signal handling

A start event whose process record is absent SHALL create the record in the definition's initial state and apply the start transition. A start event whose record exists and is not terminal SHALL be handled as a `signal` if the definition declares its subject among its signals and SHALL otherwise be acknowledged and logged `event dropped` with reason `already_started`. A start event whose record is terminal SHALL be handled under `EFR-21` for an open-lifetime type and otherwise dropped with reason `terminal_process`. A signal whose record is absent or terminal SHALL be dropped with reason `no_process` or `terminal_process`, except that a cancel signal (`EFR-18`) for an absent module pid SHALL `Create` a record `{status: cancelled}` at that pid; a later start command that finds this record SHALL publish a `cancelled` result to its `reply_to` and SHALL NOT start the process.

#### Scenario: Cancel arrives before the start command

- **GIVEN** no record exists for module pid C
- **WHEN** a cancel signal for C is applied and then the start command for C arrives
- **THEN** the runtime SHALL create a cancelled record, publish one `cancelled` result for the start command and start no transition

#### Scenario: Signal for finished process

- **GIVEN** the process record is in a terminal state
- **WHEN** a signal event arrives for its key
- **THEN** the runtime SHALL acknowledge it, log `event dropped` with `terminal_process` and change nothing

#### Scenario: Repeat arrives before the created event

- **GIVEN** process `enrich` declares `aegis.ticket` and `aegis.ticket.repeat` both as start subjects and as signals, and no record exists for ticket `SRE-12`
- **WHEN** an `aegis.ticket.repeat` event for `SRE-12` arrives and later the `aegis.ticket` event for `SRE-12`
- **THEN** the repeat SHALL create the record with a `start` transition and the created event SHALL be applied to the same record as a `signal`

### Requirement: EFR-7 — Compare-and-set state commit

Every process record change SHALL be written with `Create` for a new record or a revision-conditioned `Update` (`STR-1`) against the revision read for the same delivery. On a revision conflict the runtime SHALL re-read and re-evaluate the event at most three times and then negatively acknowledge the delivery with a random delay between 100 ms and 500 ms. The runtime SHALL NOT acknowledge an event before its commit succeeded or the event was classified as dropped.

#### Scenario: Two results race for one process

- **GIVEN** two result events for different slots of one process are handled concurrently
- **WHEN** both read revision 5 and the first commits revision 6
- **THEN** the second commit SHALL fail on revision, re-read revision 6 and apply its result on top of it

#### Scenario: Six results fan in at once

- **GIVEN** six result events for slots `render.0`…`render.5` of one process arrive together at a consumer with `MaxAckPending` 8 and `MaxDeliver` 20
- **WHEN** they are handled concurrently and conflict on the record revision
- **THEN** each result SHALL be applied exactly once, no delivery SHALL reach `MaxDeliver` and no dead letter SHALL be published

### Requirement: EFR-8 — Atomic pending outbox

Commands, timer arm/cancel operations, child cancel signals and a module's result to its caller produced by a transition SHALL be stored in the record's `pending` list in the same write as the new state, each with a unique item id `<transition number>.<index>`. The runtime SHALL publish them only after that write succeeds, in list order, as defined by `OBX-2`, and SHALL then remove exactly the item ids it published by a revision-conditioned update, re-reading and retrying on `ErrRevision` against the fresh record. Before applying any event, the runtime SHALL flush a non-empty `pending` left by an earlier delivery.

#### Scenario: Concurrent flushes

- **GIVEN** delivery D1 published pending items `3.0` and `3.1` while delivery D2 committed item `4.0`
- **WHEN** D1's removal fails on revision and is retried on the fresh record
- **THEN** only `3.0` and `3.1` SHALL be removed and `4.0` SHALL remain pending

#### Scenario: Crash after commit, before publish

- **GIVEN** a transition committed state `rendering` with two pending commands
- **WHEN** the process crashes before publishing them and the next event for the process arrives
- **THEN** the runtime SHALL first publish both commands with their original message ids and then apply the new event

### Requirement: EFR-9 — Waiting slot lifecycle

Each outstanding call SHALL occupy one named slot whose name matches `[a-z][a-z0-9_]{0,30}(\.[0-9]{1,4})?`. A slot SHALL have status `idle`, `armed`, `completed`, `failed`, `timed_out` or `cancelled` and an integer generation. Arming SHALL be allowed only from a non-armed status, SHALL increment the generation and SHALL record `cmd_id`, `corr`, `target`, `deadline` and `timer_id`. Arming an already armed slot SHALL be a transition error. A process SHALL have at most its declared `max_slots` (≤ 64) slots.

#### Scenario: Re-arm after failure

- **GIVEN** slot `render.0` is `failed` with generation 1
- **WHEN** a transition calls slot `render.0` again
- **THEN** the slot SHALL become `armed` with generation 2 and a new `cmd_id`

### Requirement: EFR-10 — Mandatory call deadline

Every call SHALL carry a `timeout` between 1 s and 24 h; for a process that is not of open lifetime it SHALL also not exceed the process `max_lifetime`. The runtime SHALL take the commit time c = max(`event.at`, the worker's clock when building the commit), store it in the slot, arm a deadline timer `slot:<slot>` for generation `gen` due at c + `timeout` and set the command's `not_after` to the same instant. When the deadline timer is applied to a slot still armed with the same generation, the slot SHALL become `timed_out`, the cancel side effects of `EFR-18` SHALL be applied to it, and the transition SHALL receive a result with `status: expired` and error class `expired`.

#### Scenario: Call issued after a backlog

- **GIVEN** a result event with `event.at` 10:00 is handled at 10:30 and the transition calls with timeout 60 s
- **WHEN** the commit is built
- **THEN** the deadline and `not_after` SHALL be 10:31 or later

#### Scenario: Effector never answers

- **GIVEN** slot `q` armed with timeout 60 s and no result arrives
- **WHEN** the scheduler fires timer `slot:q` for that generation
- **THEN** the slot SHALL become `timed_out` and the transition SHALL run with an `expired` result

### Requirement: EFR-11 — Deterministic command identifier

The `cmd_id` of a call SHALL be the first 40 characters of the lowercase hexadecimal SHA-256 of the UTF-8 text `<pid>\n<slot>\n<gen>\n<subject suffix>\n<canonical args>`, and the `effect_key` the first 40 characters of the same hash of `<pid>\n<slot base>\n<subject suffix>\n<canonical args>`. `gen` is decimal; the subject suffix is `<target>.<op>` for an effector and `proc.<module>` for a module; the slot base is the slot name; canonical args is compact JSON with object keys sorted and numbers under the `PRC-8` rules. Neither SHALL depend on delivery attempt, wall-clock time, worker instance or stream sequence. The correlation id SHALL be `<pid>.<slot>.<gen>`. `effect_key` is stable only while the calling pid is stable; external identities that must survive a re-arm above the caller SHALL be supplied in `args` under `EFC-11`.

#### Scenario: Re-arm keeps the effect key

- **GIVEN** slot `att.0` timed out in generation 1 and is re-armed with the same target and args
- **WHEN** the generation 2 command is built
- **THEN** its `cmd_id` SHALL differ and its `effect_key` SHALL equal the generation 1 value

#### Scenario: Transition re-evaluated after lost commit acknowledgement

- **GIVEN** a delivery evaluated a transition and its commit result was lost
- **WHEN** the event is redelivered and re-evaluated from the same stored revision
- **THEN** the produced command SHALL have the identical `cmd_id` and message id

### Requirement: EFR-12 — Result matching

A result event SHALL be applied only when the process record exists, is not terminal, has the slot named by `caller.slot`, that slot is `armed`, and the result's `caller.gen`, `corr` and `cmd_id` equal the slot's stored values. Otherwise the runtime SHALL acknowledge the result, change nothing and log `result dropped` with exactly one reason from `no_process`, `terminal_process`, `unknown_slot`, `stale_generation`, `not_armed` or `id_mismatch`.

#### Scenario: Late result of a previous generation

- **GIVEN** slot `render.0` is armed with generation 2
- **WHEN** a result for generation 1 arrives
- **THEN** it SHALL be dropped with reason `stale_generation`

#### Scenario: Duplicate result after completion

- **GIVEN** slot `render.0` generation 2 already completed with command C
- **WHEN** a second result for C arrives outside the stream duplicate window
- **THEN** it SHALL be dropped with reason `not_armed`

### Requirement: EFR-13 — Event deduplication

The record SHALL keep `timers` as a map from domain timer name to `{gen, due, timer_id, status}`. Arming a name SHALL increment its `gen` and set status `pending`; a domain timer event SHALL be applied only if `timers[name].gen` equals the event's `gen` and its status is `pending`, and applying it SHALL set status `fired`; otherwise it SHALL be dropped with reason `stale_timer`. The record SHALL retain the `event.id` values of the last 64 applied start and signal events; such an event whose id is retained SHALL be acknowledged without re-evaluation.

#### Scenario: Timer fired twice

- **GIVEN** domain timer `repeat` generation 1 was applied and is `fired`
- **WHEN** the same timer event is delivered again after the duplicate window
- **THEN** it SHALL be dropped with reason `stale_timer` without a transition

#### Scenario: Timer re-armed after firing

- **GIVEN** domain timer `repeat` generation 1 is `fired`
- **WHEN** a transition arms `repeat` again
- **THEN** a new timer id for generation 2 SHALL be armed and its event SHALL be applied once

### Requirement: EFR-14 — Transition errors are terminal for the process

A CEL evaluation error, a cost-limit violation (`PRC-25`), an invalid output shape, a slot rule violation, a call to an undeclared target (`EFR-15`), a size violation (`EFR-23`, `EFC-2`) or a limit violation (`EFR-16`) SHALL commit the process to status `failed` with `result.error.class == "transition_error"` and a secret-free message, SHALL cancel its armed slots and timers with the side effects of `EFR-18`, SHALL return the error result to the caller of a process module, and SHALL acknowledge the event. It SHALL NOT cause redelivery.

#### Scenario: CEL error in result handler

- **GIVEN** a running process with a matching result event
- **WHEN** the transition fails with a CEL error
- **THEN** the process SHALL become `failed` and the event SHALL be acknowledged once

### Requirement: EFR-15 — Process module calls and the helper rule

A process definition SHALL declare `targets`, the list of call targets its transitions may use. A target that is a single token SHALL address process module `<target>` and SHALL be published on `aegis.cmd.proc.<target>`; a target `<target>.<op>` SHALL be published on `aegis.cmd.<target>.<op>`. The loader SHALL reject a declared target that resolves to neither a loaded callable process nor a configured effector operation (`IF-18`), and a call at run time to a target not in `targets` SHALL be a transition error. A callable process whose `targets` list is empty SHALL be rejected at load: a level that does not wait on its own calls SHALL be expressed as a pure CEL helper (`PRC-3`, `PRC-24`), not as a process module. When a process module instance reaches a terminal state, its result envelope (`EFC-3`) SHALL be emitted to the invoking command's `reply_to` with the invoking `cmd_id`, `corr` and `caller`. A module instance SHALL arm its lifetime timer at the earlier of creation plus `max_lifetime` and the invoking command's `not_after`. A duplicate start command for an existing child record SHALL republish the child's result when the child is terminal and SHALL otherwise be dropped with reason `already_started`.

#### Scenario: High-level module calls a lower module

- **GIVEN** module `context_alert` calls module `panel_render_attach`, which calls effector operation `grafana.render_panel`
- **WHEN** the render result returns and `panel_render_attach` terminates
- **THEN** `context_alert` SHALL receive one result on `aegis.res.context_alert` matching its own slot

#### Scenario: Pure level declared as a module

- **GIVEN** a process file with `callable: true` and `targets: []`
- **WHEN** the core loads it
- **THEN** loading SHALL fail naming the file and stating that a level without calls must be a helper

#### Scenario: Target of a disabled operation

- **GIVEN** process `enrich` declares target `grafana.render_panel` and no `effectors.grafana.render_panel` block is configured
- **WHEN** the core starts
- **THEN** startup SHALL fail naming `enrich` and `grafana.render_panel`

### Requirement: EFR-16 — Process limits

Each process SHALL enforce `max_slots` (≤ 64), a call depth of at most 4, where depth is the caller's depth plus one and a root process's calls have depth 1, and, unless it is of open lifetime (`EFR-21`), `max_lifetime` (≤ 24 h, enforced by a lifetime timer armed at creation) and `max_transitions` (≤ 1000). For a module command exceeding depth 4 the module worker SHALL `Create` a terminal record `{status: failed, class: invalid}` at the child pid and publish the result from that record, so that a duplicate command republishes identical content; an effector receiving such a command SHALL finish it with class `invalid` under `EFC-13`.

#### Scenario: Lifetime expires while waiting

- **GIVEN** a running short-lived process with armed slots
- **WHEN** its lifetime timer fires
- **THEN** the process SHALL become `failed` with class `expired` and its armed slots SHALL be cancelled

#### Scenario: Four-level chain fits the cap

- **GIVEN** root `enrich` calls module `context_alert` (depth 1), which calls module `panel_render_attach` (depth 2), which calls `youtrack.attach` (depth 3)
- **WHEN** the attach command is handled
- **THEN** it SHALL be accepted and SHALL NOT be rejected for depth

#### Scenario: Depth 4 accepted

- **GIVEN** a module command with `caller.depth` 4
- **WHEN** the module worker receives it
- **THEN** it SHALL NOT be rejected for depth, and any call that module makes SHALL carry depth 5 and be rejected

#### Scenario: Depth exceeded

- **GIVEN** a module command with `caller.depth` 5
- **WHEN** the module worker receives it
- **THEN** it SHALL create a terminal child record with class `invalid` and publish one `failed` result

### Requirement: EFR-17 — Isolation between processes and calls

Two processes SHALL NOT share a record, slot, command id or effect-done record. Several calls in one process SHALL be distinguished by slot name and generation; a result SHALL complete at most the one slot it matches.

#### Scenario: Two processes render the same panel

- **GIVEN** processes P1 and P2 call `grafana.render_panel` with identical arguments
- **WHEN** both commands are handled
- **THEN** their `cmd_id`s SHALL differ and each process SHALL receive only its own result

### Requirement: EFR-18 — Cancellation

A transition MAY cancel armed slots. A cancelled slot SHALL become `cancelled` and its deadline timer SHALL be cancelled. Whenever a slot leaves `armed` other than by a matching result (cancel, `EFR-10` timeout, `EFR-14` failure, `EFR-16` lifetime, `EFR-21` close or idle expiry, or the process becoming terminal) and its target is a process module, a cancel signal `{"pid":<child pid>,"op":"cancel"}` SHALL be published on `aegis.sig.<module>` with message id `sig:<child pid>:cancel`. Later results for the slot SHALL be dropped under `EFR-12`.

#### Scenario: Module slot times out

- **GIVEN** slot `ctx` targets module `context_alert` with child pid C
- **WHEN** the deadline timer of `ctx` is applied
- **THEN** a cancel signal for C SHALL be stored in `pending` in the same commit

#### Scenario: Result after cancel

- **GIVEN** slot `snap` was cancelled
- **WHEN** its effector result arrives
- **THEN** it SHALL be dropped with reason `not_armed`

### Requirement: EFR-19 — Process consumer settings

A process consumer SHALL be durable with explicit acknowledgement, `AckWait` 30 s, `MaxDeliver` 20, deliver-new on first creation and `MaxAckPending` 8. A revision-conflict delay under `EFR-7` SHALL NOT count as a failure in logs. An exhausted process-consumer delivery SHALL be terminated, logged as `message abandoned` under `IF-12` and published to `aegis.dlq.proc.<type>` as `{"event":<payload>,"subject":<subject>,"reason":"exhausted"}` with message id `dlq:seq:<stream sequence>`.

#### Scenario: Start event exhausted

- **GIVEN** an `aegis.ticket` start event for `proc-enrich` failed 19 times
- **WHEN** delivery 20 fails
- **THEN** it SHALL be terminated and one dead letter SHALL be published on `aegis.dlq.proc.enrich`

#### Scenario: Process consumer is created

- **GIVEN** process `enrich` is loaded
- **WHEN** the core creates consumer `proc-enrich`
- **THEN** it SHALL use the listed settings

### Requirement: EFR-20 — Process outcome records

The runtime SHALL log INFO `process started`, `process transition`, `process finished` and WARN `result dropped`, `event dropped`, each with `type`, `pid`, and where applicable `state`, `slot`, `gen`, `cmd_id` and `reason`; the `reason` of `process transition` SHALL be the transition's `note` (`EFR-4`) when one was returned and SHALL be absent otherwise; it SHALL log ERROR `process failed` for `EFR-14` and ERROR `process settings rejected` for `EFR-22`. Records SHALL NOT contain `args`, `output`, `data` or `settings` values.

#### Scenario: Stale result is logged

- **GIVEN** slot `render.0` is armed with generation 2
- **WHEN** a result for generation 1 is dropped as `stale_generation`
- **THEN** one WARN `result dropped` record SHALL name type, pid, slot, the result generation and reason

#### Scenario: Transition note is logged

- **GIVEN** a transition returns `note: "cap_reached"`
- **WHEN** its commit succeeds
- **THEN** one INFO `process transition` record SHALL carry `reason` `cap_reached`

### Requirement: EFR-21 — Open-lifetime root process

A root process definition MAY declare `lifetime: open` with an OPTIONAL `close_on` (a subset of its signal subjects; it MAY be absent or empty) and `idle_timeout` (a duration from 1 h to 6 days, default 6 days, so that it stays at least one day below the TTL of the process record bucket). Such a process SHALL NOT be bounded by `max_lifetime` or `max_transitions`; the record size cap (`EFR-23`) SHALL apply. The runtime SHALL re-arm the reserved domain timer named `sys:idle` due at the commit time plus `idle_timeout` with every committed start or signal transition, whether or not slots are armed. When `close_on` is declared, after applying the transition of a `close_on` signal the runtime SHALL commit the process as terminal with status `closed`. A process that declares no `close_on` SHALL end itself by a transition that reaches a state declared `terminal` (for example after an in-flight plan has finished or been abandoned on a closing signal); the `sys:idle` timer SHALL remain the backstop for every open-lifetime process. When the `sys:idle` timer is applied, the runtime SHALL commit the process as terminal with status `expired` without evaluating a transition. In every case armed slots SHALL be cancelled under `EFR-18`. A transition that arms or cancels a timer named `sys:idle` (or any name beginning with `sys:`) SHALL be a transition error under `EFR-14`. A record that vanished by bucket TTL SHALL be treated as `expired`: a later start event SHALL create a fresh record, and module children that were still armed and received no cancel signal SHALL end by their own `not_after`. A start event that finds a terminal record of an open-lifetime type with status `expired` and whose `event.id` is not retained under `EFR-13` SHALL replace the record by revision-conditioned `Update` with a new record in the initial state, keeping the retained event ids and the generation counters of every slot and timer name, and SHALL apply the start transition with `event.restarted` set to `true`; `event.restarted` SHALL be `false` on every other event. Any other start event that finds a terminal record SHALL be dropped with reason `terminal_process`. The new record SHALL NOT carry over `data`.

#### Scenario: Transition arms the reserved idle timer

- **GIVEN** open-lifetime process `enrich` in state `running`
- **WHEN** a transition arms a timer named `sys:idle`
- **THEN** the process SHALL commit as `failed` with class `transition_error` under `EFR-14` and no timer SHALL be armed

#### Scenario: Ticket closes

- **GIVEN** open-lifetime process `enrich` for ticket `SRE-12` declares `close_on: [aegis.ticket.closed]` and has slot `snap` armed
- **WHEN** an `aegis.ticket.closed` event for `SRE-12` is applied
- **THEN** the process SHALL become terminal with status `closed` and slot `snap` SHALL be cancelled

#### Scenario: Process without close_on finishes its plan after closure

- **GIVEN** open-lifetime process `enrich` declares no `close_on`, lists `aegis.ticket.closed` as a signal and has slot `ctx` armed
- **WHEN** an `aegis.ticket.closed` event is applied and later the result for `ctx` arrives
- **THEN** the closing signal SHALL be handled by its transition without forced termination, and the process SHALL become terminal only when a transition reaches a state declared `terminal`

#### Scenario: Start event restarts an expired record

- **GIVEN** open-lifetime process `enrich` for ticket `SRE-14` has a terminal record with status `expired`
- **WHEN** a start event for `SRE-14` whose `event.id` is not retained arrives
- **THEN** the record SHALL be replaced with empty `data` and the start transition SHALL see `event.restarted` `true`
- **AND** a start event that creates an absent record SHALL see `event.restarted` `false`

#### Scenario: Idle timer re-armed while a slot is armed

- **GIVEN** open-lifetime process `enrich` with `idle_timeout` 6 days and slot `ctx` armed
- **WHEN** a signal transition commits at time c
- **THEN** `sys:idle` SHALL be re-armed due at c + 6 days

#### Scenario: Idle expiry and later repeat

- **GIVEN** process `enrich` for ticket `SRE-12` received no start or signal event for `idle_timeout` and became terminal with status `expired`
- **WHEN** a new `aegis.ticket.repeat` start event for `SRE-12` arrives
- **THEN** the record SHALL be replaced by a fresh record without the earlier `data`, slot generations SHALL continue from their stored values and the start transition SHALL be applied

#### Scenario: Old created event after close

- **GIVEN** process `enrich` for ticket `SRE-12` is terminal with status `closed`
- **WHEN** an `aegis.ticket` event for `SRE-12` is delivered again after the duplicate window
- **THEN** it SHALL be dropped with reason `terminal_process` and no process SHALL start

#### Scenario: Many repeats over days

- **GIVEN** an open-lifetime process that has applied 1500 transitions over five days
- **WHEN** another signal arrives
- **THEN** it SHALL be applied without a `max_transitions` limit violation

### Requirement: EFR-22 — Process settings input

When a process definition declares `settings`, the core SHALL read the settings file (YAML, at most 1 MiB) once at startup, validate it against the declared JSON Schema and the effector registrations of `EFC-15`, and expose its value to every transition of that type as the immutable variable `settings` with `settings_revision` equal to the lowercase hexadecimal SHA-256 of the canonical JSON encoding of the value (`EFR-11` canonical rules). Settings SHALL NOT be reloaded while the core runs; a change takes effect on restart. A settings file that is missing, unreadable, too large, not valid YAML, invalid against its schema or rejected by a registration SHALL disable that process type: the core SHALL log ERROR `process settings rejected` naming the type, the file and the failing path, SHALL create no consumer for that type, SHALL also disable every enabled process type that declares a disabled type as a target (logging the same record with reason `target_disabled`), and SHALL continue startup. An invalid process definition SHALL still stop startup under `PRC-1`.

#### Scenario: Invalid settings do not stop ticketing

- **GIVEN** process `enrich` declares settings file `enrichment.yaml` that violates its schema
- **WHEN** the core starts
- **THEN** it SHALL log `process settings rejected` for `enrich`, create no consumer `proc-enrich` and still start the ticketing consumers and the HTTP listener

#### Scenario: Settings changed without restart

- **GIVEN** the core started with settings revision R1
- **WHEN** the settings file is replaced on disk with revision R2
- **THEN** transitions SHALL keep seeing R1 until the core restarts

### Requirement: EFR-23 — Process record size cap

The encoded process record, including `data`, `slots`, `timers`, retained event ids and `pending` with full command payloads, SHALL NOT exceed 768 KiB. The runtime SHALL check the size of the next record before its commit; a transition whose next record would exceed the cap SHALL be a transition error under `EFR-14`, and the failed record committed instead SHALL omit the transition's `data`, calls and pending items so that it fits.

#### Scenario: Record too large

- **GIVEN** a process whose record is 700 KiB
- **WHEN** a transition returns `data` that would make the next record 800 KiB
- **THEN** no command SHALL be published, the process SHALL become `failed` with class `transition_error` and the event SHALL be acknowledged once

### Requirement: EFR-24 — Replica independence

The correctness of processes, effectors, the outbox relay, the scheduler and the advisory bridge SHALL NOT depend on the number of core replicas: process records change only by revision CAS, outcomes are decided by create-only records, and timers fire under a lease. The supported deployment SHALL be one replica; per-target serialization that an effector operation performs in memory SHALL be stated by that operation as valid within one instance.

#### Scenario: Two replicas handle one process

- **GIVEN** two core replicas consume `proc-enrich`
- **WHEN** both receive events for the same pid at the same time
- **THEN** each event SHALL be applied at most once and the record SHALL reflect both under `EFR-7`
