# effect-runtime Specification

## Purpose

Define processes: pure CEL transitions over stored state, immutable settings and incoming events that issue typed calls, wait for their results in explicit slots, and commit state and outgoing messages atomically by compare-and-set.

## Requirements

### Requirement: EFR-1 — Process file kind

Change: definitions are loaded by module hosts, not by "the core"; the closed field set gains `dynamic_targets`, `dynamic_targets_ack`, `args_schema`, `output_schema`, `on_waiting`, `schedules`, `record` (`EFR-5`), `keyed` and `depth` (`EFR-27`); a target load failure no longer stops startup (it blocks the type, `REG-8`).

Every module host SHALL load every `*.yaml` file in `<procedures.dir>/processes/` once at startup as a process definition with `kind: process`, a unique process type `name` matching `[a-z][a-z0-9_]{0,30}`, a closed set of fields and compiled CEL transitions. A definition MAY declare `settings: {file, schema}` (relative to `<procedures.dir>/settings/`, which SHALL NOT be scanned for definitions), `dynamic_targets` and `dynamic_targets_ack` (`EFR-26`), `args_schema` and `output_schema` (callable types only, `REG-7`), `on_waiting` (`EFR-25`), `schedules` (root types only, `SCH-9`), `record` (root types only, `EFR-5`) and `keyed` and `depth` (callable types only, `EFR-27`). A YAML, field or CEL failure SHALL stop host startup under `PRC-1`; an unknown target SHALL block the type under `REG-8`; a settings failure SHALL be handled under `EFR-22`. The name `proc` SHALL be reserved.

#### Scenario: Process type name collides

- **GIVEN** two process files declare `name: enrich`
- **WHEN** a host starts
- **THEN** loading SHALL fail naming both files and the host SHALL not become ready

#### Scenario: Unknown target does not stop the host

- **GIVEN** process `a` declares target `nosuch.op` and process `b` is valid
- **WHEN** the host starts
- **THEN** `a` SHALL be blocked and `b` SHALL start

### Requirement: EFR-2 — Process entry points

Change: the shared consumer is used by every host instance; the filter gains the waiting-signal subject `aegis.wait.<name>`; root start subjects may be hook subjects `aegis.in.<source>.<type>`.

A process definition SHALL declare exactly one of `start` (a root process: a non-empty list of `{subject, key}`, each subject under `aegis.` and each CEL `key` evaluating to a non-empty string) or `callable: true` (a process module started by commands on `aegis.cmd.proc.<name>`). It MAY declare `signals`, a list of `{subject, key}` delivering events to an existing process; a subject MAY be both a start subject and a signal. A root MAY declare `lifetime: open` under `EFR-21`. Each enabled process type SHALL have one durable consumer `proc-<name>`, shared by all host instances that enable the type (`HST-2`), filtering its start or command subjects, its signal subjects, `aegis.res.<name>`, `aegis.wait.<name>`, `aegis.timer.<name>` and `aegis.sig.<name>` through `FilterSubjects`. When any process type is enabled, host startup SHALL fail if the connected NATS server is older than 2.10.

#### Scenario: Two hosts, one consumer

- **GIVEN** hosts A and B enable `closure`
- **WHEN** both start
- **THEN** exactly one durable consumer `proc-closure` SHALL exist and both SHALL fetch from it

#### Scenario: Old NATS server

- **GIVEN** an enabled process type and a NATS server reporting version 2.9.25
- **WHEN** a host starts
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

Change (against add-alert-enrichment EFR-4): adds the members `decline`, `puts`, `compact` (`LNM-16`), `publish`, `outcome`, `wait` (`EFR-25`) and `replies` (`EFR-27`), and the per-call `opts` of `EFC-2`, which the domain modules (`LNM-2`, `LNM-5`, `TKM-1`, `CLM-3`, `CMD-9`) use.

A transition SHALL return a map with string `state` and optional `data` (map, replaces the stored data), `calls` (list of `{slot, target, args, timeout, key?, opts?}`, `key` under `EFR-27`, `opts` under `EFC-2`), `timers` (list of `{name, after}`), `cancel` (list of slot names), `result` (map), `note` (a scalar string of at most 200 characters stating why the transition decided as it did; it SHALL NOT be stored in the record and SHALL be logged as `reason` under `EFR-20`), `puts` (list of `{bucket_alias, key, value, mode}`; `bucket_alias` SHALL be `data` (`REG-14`); `mode` SHALL be `create_or_keep` with a `key` starting with `member.` (the membership side write of `LNM-5`), or `add_link` with a `key` starting with `ticket.` (the ticket index of `LNM-7` and `LNM-14`): the runtime SHALL create an absent key with `{"link": L, "links": [L]}`, where `L` is `value.link`, and otherwise add `L` to `links` by a revision-conditioned update (`STR-6`) unless it is already present, never changing `link`, so a replay is a no-op; a put item SHALL carry no TTL: the runtime SHALL apply the per-key TTL `nats.member_ttl` of `STR-8` to every `member.` put itself, and a create-or-keep replay of an existing key SHALL NOT extend it), `compact` (list of `{link, episode, value}`, allowed only for process type `link` (`LNM-16`); the runtime SHALL apply each item as one pending item: a create-only write of `memberc.<H>.<episode>` = `value` with the `STR-8` TTL, keeping an existing key, then a listing of the keys `member.<H>.<episode>.*` and a delete of each key still listed; a replay repeats the listing and the deletes and is therefore idempotent; the key and value are those of `STR-9`), `publish` (list of `{subject, data, msg_id}`, `msg_id` supplied by the transition; `subject` SHALL NOT match `aegis.cmd.>`, `aegis.res.>`, `aegis.wait.>`, `aegis.timer.>`, `aegis.dlq.>` or `aegis.in.>`, except `aegis.in.youtrack.state` for a synthetic resolution (`RV-19`, `ING-10`), published only by the types that declare it), `outcome` (a scalar string naming the outcome record the host logs for the transition, not stored), `wait` (the boolean `true`, allowed only in an `on_waiting` transition of a callable module; the runtime then forwards the received waiting signal to the module's invoking caller as stated in `EFR-25`; any other value or use is a transition error) and `replies` (`EFR-27`). A `puts` item with another alias, mode or key prefix (or a mode not allowed for its prefix), a `compact` item from another process type, and a `publish` item on a forbidden subject, SHALL be a transition error under `EFR-14`: nothing of the transition SHALL be committed or published. `puts`, `compact` and `publish` SHALL be pending items of the same write as the new state and SHALL be applied after the commit under `EFR-8`, each `publish` item with its `msg_id` as `Nats-Msg-Id`. A transition of a start event for which no record exists MAY instead return only `{decline: <reason>}`; then, in addition to the cases of `EFR-6`, no record SHALL be created, nothing SHALL be published, the message SHALL be acknowledged and `event dropped` SHALL be logged with reason `declined:<reason>`. A state declared `terminal` SHALL require `result`. Any other shape SHALL be a transition error under `EFR-14`.

#### Scenario: Call list is not a list

- **GIVEN** a running process
- **WHEN** a transition returns `calls` as a map
- **THEN** the event SHALL be handled as a transition error and no command SHALL be published

#### Scenario: Transition explains a suppressed repeat

- **GIVEN** a running process receives a repeat signal
- **WHEN** its transition returns `{state: "idle", note: "repeat_suppressed_interval"}` and no calls
- **THEN** the commit SHALL succeed without storing `note` and the `process transition` record SHALL carry `reason` `repeat_suppressed_interval`

#### Scenario: Declined start

- **GIVEN** no `link` record exists for hash H
- **WHEN** the start transition for an alert with status `resolved` returns `{decline: "not_firing"}`
- **THEN** no record SHALL be created, no message SHALL be published and the message SHALL be acknowledged

#### Scenario: Published event carries the transition's message id

- **GIVEN** a transition returns `publish: [{subject: "aegis.link", data: {...}, msg_id: "linking:42"}]`
- **WHEN** the commit succeeds
- **THEN** the event SHALL be published after the commit with `Nats-Msg-Id` `linking:42`, and a redelivered flush SHALL be dropped by the stream's duplicate window

#### Scenario: Publish on a reserved subject is refused

- **GIVEN** a running process
- **WHEN** its transition returns `publish: [{subject: "aegis.cmd.youtrack.comment", data: {...}, msg_id: "x:1"}]`
- **THEN** the event SHALL be handled as a transition error under `EFR-14`, the state SHALL NOT be committed and nothing SHALL be published

#### Scenario: Side write outside the allowed keys is refused

- **GIVEN** a running process
- **WHEN** its transition returns `puts: [{bucket_alias: "proc", key: "proc.link.H2", value: {...}, mode: "put"}]`
- **THEN** the event SHALL be handled as a transition error under `EFR-14` and no key SHALL be written

#### Scenario: Ticket index gains a second link

- **GIVEN** `ticket.SRE-40` = `{"link": "link.K", "links": ["link.K"]}`
- **WHEN** a committed transition of `link.H` carries `puts: [{bucket_alias: "data", key: "ticket.SRE-40", value: {link: "link.H"}, mode: "add_link"}]` and the pending item is applied twice
- **THEN** `ticket.SRE-40` SHALL be `{"link": "link.K", "links": ["link.K", "link.H"]}`

#### Scenario: Compaction item replayed

- **GIVEN** a committed `close` of `link.H` episode 42 carries one `compact` item and the host crashed after writing `memberc.H.42` and deleting part of the `member.H.42.*` keys
- **WHEN** the host or the sweep replays the pending item (`EFR-8`)
- **THEN** `memberc.H.42` SHALL keep its first value and no `member.H.42.*` key SHALL remain

### Requirement: EFR-5 — Process identity

Change: a keyed module instance takes its pid from `(module, key)` (`EFR-27`); a root process type MAY declare a record location (bucket and key template) instead of `aegis_proc` (`STR-7`).

The process id of a root process SHALL be the first 32 characters of the lowercase hexadecimal SHA-256 of `<type>\n<key>`. The process id of a process module instance SHALL be the first 32 characters of the lowercase hexadecimal SHA-256 of the invoking command's `cmd_id`, except for a keyed module (`EFR-27`), whose pid SHALL be the first 32 characters of the lowercase hexadecimal SHA-256 of `<module>\n<key>` with `key` passed by the caller. By default the process record SHALL be stored at `proc.<type>.<pid>` in KV bucket `aegis_proc`.

A root process type MAY instead declare a record location `record: {bucket, key}`, where `bucket` is the alias `data` (the bucket named by `nats.kv_bucket`, which has no TTL) and `key` is a template of a literal prefix followed by exactly one placeholder `{key}` (the process key) or `{key_hash}` (the first 40 hex characters of SHA-256 of the process key), for example `link.{key}` for the link type, whose process key is already the link hash. A declared location SHALL satisfy all of: the literal prefix is one of the prefixes `IF-14` allows for that bucket; no two loaded types declare the same prefix; the resulting key matches the bucket's key grammar. Otherwise the definition SHALL be rejected at load under `PRC-1`. The record at a declared location SHALL have no idle expiry unless the type declares one (`EFR-21`) and SHALL never be removed by a bucket TTL. It SHALL be written only by `Create` or revision-conditioned `Update` (`EFR-7`, `STR-6`) and SHALL be the same record object as in `aegis_proc`, except that every top-level member that the runtime does not own (the record members defined by the runtime requirements, for example `status`, `state`, `data`, `slots` and `timers`) SHALL be preserved unchanged on every write, and the definition MAY declare `record.mirror`, a list of top-level member names (not runtime members) that the runtime SHALL set from the same-named members of `data` on every commit, so that the stored value stays a superset readable by earlier readers of that key (`MIG-1`). For the `link` type the v1 location `link.<hash>` (`LNK-8`, `MIG-1`) is the intended use (`LNM-1`); because the runtime member `state` coincides with the v1 member `state`, that type's process states SHALL carry the v1 values (`STR-7`). A callable module SHALL NOT declare a record location.

#### Scenario: Duplicate start event

- **GIVEN** process `enrich` keyed by ticket and an existing record for ticket `SRE-12`
- **WHEN** a second `aegis.ticket` event for `SRE-12` with a different message id arrives
- **THEN** it SHALL address the existing record and SHALL NOT create a second process

#### Scenario: Link record in the data bucket

- **GIVEN** type `link` keyed by the link hash H declares `record: {bucket: data, key: "link.{key}", mirror: [ticket, episode]}`
- **WHEN** its first transition for H commits with `data.ticket` null and `data.episode` 1
- **THEN** the record SHALL be created at `link.<H>` in the data bucket with top-level `ticket` null and `episode` 1, and no key SHALL be written in `aegis_proc` for it

#### Scenario: Foreign member kept

- **GIVEN** a record at `link.<H>` carrying a top-level member `legacy_note` written by an earlier version
- **WHEN** a transition commits
- **THEN** `legacy_note` SHALL be unchanged in the new revision

#### Scenario: Location outside the allowed prefixes

- **WHEN** a definition declares `record: {bucket: data, key: "foo.{key}"}` and `IF-14` does not allow `foo.` in the data bucket
- **THEN** host startup SHALL fail naming the type and the key template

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

Every process record change SHALL be written with `Create` for a new record or a revision-conditioned `Update` (`STR-1`) against the revision read for the same delivery. On a revision conflict the runtime SHALL re-read and re-evaluate the event at most three times and then negatively acknowledge the delivery with a random delay between 100 ms and 500 ms. The runtime SHALL NOT acknowledge an event before its commit succeeded or the event was classified as dropped. A pending-publication failure after a successful commit is a post-commit failure under `EFR-8`; it SHALL NOT be handled as a conflict of the state commit, even if its cause is `ErrRevision`.

#### Scenario: Two results race for one process

- **GIVEN** two result events for different slots of one process are handled concurrently
- **WHEN** both read revision 5 and the first commits revision 6
- **THEN** the second commit SHALL fail on revision, re-read revision 6 and apply its result on top of it

#### Scenario: Six results fan in at once

- **GIVEN** six result events for slots `render.0`…`render.5` of one process arrive together at a consumer with `MaxAckPending` 8 and `MaxDeliver` 20
- **WHEN** they are handled concurrently and conflict on the record revision
- **THEN** each result SHALL be applied exactly once, no delivery SHALL reach `MaxDeliver` and no dead letter SHALL be published

### Requirement: EFR-8 — Atomic pending outbox

Commands, timer arm/cancel operations, child cancel signals and a module's result to its caller produced by a transition SHALL be stored in the record's `pending` list in the same write as the new state, each with a unique item id `<transition number>.<index>`. The runtime SHALL publish them only after that write succeeds, in list order, as defined by `OBX-2`, and SHALL then remove exactly the item ids it published by a revision-conditioned update, re-reading and retrying on `ErrRevision` against the fresh record. Before applying any event, the runtime SHALL flush a non-empty `pending` left by an earlier delivery. If flushing fails after commit, a later delivery SHALL resume pending publication without rerunning the committed transition.

#### Scenario: Concurrent flushes

- **GIVEN** delivery D1 published pending items `3.0` and `3.1` while delivery D2 committed item `4.0`
- **WHEN** D1's removal fails on revision and is retried on the fresh record
- **THEN** only `3.0` and `3.1` SHALL be removed and `4.0` SHALL remain pending

#### Scenario: Crash after commit, before publish

- **GIVEN** a transition committed state `rendering` with two pending commands
- **WHEN** the process crashes before publishing them and the next event for the process arrives
- **THEN** the runtime SHALL first publish both commands with their original message ids and then apply the new event

### Requirement: EFR-9 — Waiting slot lifecycle

Change: a slot gains the non-status field `waiting`, written only by a waiting signal (`EFR-25`); a waiting signal never changes `status`.

Each outstanding call SHALL occupy one named slot whose name matches `[a-z][a-z0-9_]{0,30}(\.[0-9]{1,4})?`. A slot SHALL have status `idle`, `armed`, `completed`, `failed`, `timed_out` or `cancelled`, an integer generation and an optional `waiting` object. Arming SHALL be allowed only from a non-armed status, SHALL increment the generation, SHALL clear `waiting` and SHALL record `cmd_id`, `corr`, `target`, `deadline` and `timer_id`. Arming an already armed slot SHALL be a transition error. A process SHALL have at most its declared `max_slots` (≤ 64) slots. Only a matching result (`EFR-12`), a synthetic result (`REG-9`), the deadline timer (`EFR-10`) or a cancellation (`EFR-18`) SHALL move a slot out of `armed`.

#### Scenario: Waiting does not end the slot

- **GIVEN** slot `render` is armed with generation 3
- **WHEN** a matching waiting signal is applied
- **THEN** `render` SHALL stay `armed` with generation 3 and carry `waiting`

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

A valid transition output that handles invalid domain input follows the normal output rules (`EFR-4`). For example, `LNK-12` defines a declined start or a state-preserving outcome for `bad_payload`.

#### Scenario: CEL error in result handler

- **GIVEN** a running process with a matching result event
- **WHEN** the transition fails with a CEL error
- **THEN** the process SHALL become `failed` and the event SHALL be acknowledged once

### Requirement: EFR-15 — Process module calls and the helper rule

Change: v2 supersedes the enrichment clause that tied targets to the single core binary's in-process effector configuration (`IF-18`), which presumed one core replica (see `EFR-24`): the loader no longer rejects a target by in-process configuration; a keyed module is started and reached under `EFR-27`; static targets are checked against the registry at load (`REG-8`) and every call at commit (`REG-9`); a call MAY set `on_unavailable`; dynamic targets are added by `EFR-26`.

A process definition SHALL declare `targets`, the static list of call targets its transitions may use. A target that is a single token SHALL address process module `<target>` on `aegis.cmd.proc.<target>`; a target `<target>.<op>` SHALL be published on `aegis.cmd.<target>.<op>`. The host SHALL resolve every static target at load under `REG-8` and every call at commit under `REG-9`. A call MAY carry `on_unavailable: "queue" | "fail"` (default `queue`). A call at run time to a target neither in `targets` nor matching `dynamic_targets` SHALL be a transition error. A callable process whose `targets` list is empty SHALL be rejected at load (`PRC-3`, `PRC-24`). When a module instance reaches a terminal state its result envelope (`EFC-3`) SHALL be emitted to the invoking command's `reply_to` with the invoking `cmd_id`, `corr` and `caller`. A module instance SHALL arm its lifetime timer at the earlier of creation plus `max_lifetime` and the invoking command's `not_after`; a keyed module instance (`EFR-27`) SHALL arm it at creation plus `max_lifetime` only. A duplicate start command for an existing child record SHALL republish the child's result when the child is terminal and SHALL otherwise be dropped with reason `already_started`.

#### Scenario: Target becomes unknown after an operator forgets it

- **GIVEN** a running process declares static target `legacy.op` and the operator removed `manifest.legacy` from the catalog
- **WHEN** a transition calls `legacy.op`
- **THEN** the slot SHALL receive a synthetic result with code `target_unknown` and the type SHALL keep running (`REG-8`)

### Requirement: EFR-16 — Process limits

Change: a call to a keyed module that declares `depth: transparent` (an aggregator) does not count as a depth level; its own calls are counted at its callers' depth + 1 (`EFR-27`).

Each process SHALL enforce `max_slots` (≤ 64), a call depth of at most 4, where depth is the caller's depth plus one and a root process's calls have depth 1, and, unless it is of open lifetime (`EFR-21`), `max_lifetime` (≤ 24 h, enforced by a lifetime timer armed at creation) and `max_transitions` (≤ 1000). A call to a keyed module that declares `depth: transparent` (`EFR-27`) SHALL carry the caller's own depth, not the caller's depth plus one, and SHALL therefore not count as a level; each call that such a module makes SHALL carry the largest depth among the callers whose items it carries, plus one, so that the sink call it makes is counted at the caller's depth + 1, as if the caller had called the sink directly. For a module command exceeding depth 4 the module worker SHALL `Create` a terminal record `{status: failed, class: invalid}` at the child pid and publish the result from that record, so that a duplicate command republishes identical content (for a keyed module the command SHALL instead be answered `failed`, class `invalid`, code `depth_exceeded` without touching the shared record); an effector receiving such a command SHALL finish it with class `invalid` under `EFC-13`.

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

#### Scenario: Aggregator is not a level

- **GIVEN** a module at depth 2 calls the transparent keyed module `aggregate`, which later calls `youtrack.comment` for the merged items
- **WHEN** the commands are published
- **THEN** the call to `aggregate` SHALL carry depth 2 and the `youtrack.comment` command SHALL carry depth 3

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

Change: `MaxAckPending` is the configured consumer-wide `max_in_flight` shared by all instances instead of a fixed 8; per-instance fetch is bounded separately (`HST-2`).

A process consumer SHALL be durable with explicit acknowledgement, `AckWait` 30 s, `MaxDeliver` 20, deliver-new on first creation (`MIG-6` excepted) and `MaxAckPending` equal to `host.types.<type>.max_in_flight` (default 32). Hosts SHALL create it idempotently, also for a blocked type (`REG-8`); a host whose computed settings differ from the existing consumer SHALL log WARN `consumer settings differ` and SHALL update it only when its own `def_rev` equals the `def_rev` stored in `module.<type>` (`REG-7`). A revision-conflict delay under `EFR-7` SHALL NOT count as a failure in logs. An exhausted process-consumer delivery SHALL be terminated, logged `message abandoned` under `IF-12` and published to `aegis.dlq.proc.<type>` as `{"event":<payload>,"subject":<subject>,"reason":"exhausted"}` with message id `dlq:seq:<stream sequence>`.

#### Scenario: Consumer-wide bound

- **GIVEN** `max_in_flight` 32 and four hosts with concurrency 16
- **WHEN** the backlog is large
- **THEN** at most 32 deliveries SHALL be unacknowledged in total

#### Scenario: Start event exhausted

- **GIVEN** an `aegis.ticket` start event for `proc-enrich` failed 19 times
- **WHEN** delivery 20 fails
- **THEN** it SHALL be terminated and one dead letter SHALL be published on `aegis.dlq.proc.enrich`

#### Scenario: Process consumer is created

- **GIVEN** process `enrich` is loaded
- **WHEN** a host creates consumer `proc-enrich`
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

Change: `idle_timeout: none` is allowed for a type with a declared record location (`EFR-5`, `STR-7`); such a type has no `sys:idle` backstop and is never removed by a bucket TTL; the restart rule also covers its `closed` records and keeps `data`.

A root process definition MAY declare `lifetime: open` with an OPTIONAL `close_on` (a subset of its signal subjects; it MAY be absent or empty) and `idle_timeout`: a duration from 1 h to 6 days, default 6 days, so that it stays at least one day below the TTL of the process record bucket, or `none`. `idle_timeout: none` SHALL be accepted only for a type that declares a record location (`EFR-5`) and SHALL otherwise reject the definition at load under `PRC-1`. Such a process SHALL NOT be bounded by `max_lifetime` or `max_transitions`; the record size cap (`EFR-23`) SHALL apply. Unless `idle_timeout` is `none`, the runtime SHALL re-arm the reserved domain timer named `sys:idle` due at the commit time plus `idle_timeout` with every committed start or signal transition, whether or not slots are armed; with `none` the runtime SHALL arm no `sys:idle` timer and the process SHALL end only by `close_on` or a transition reaching a `terminal` state. When `close_on` is declared, after applying the transition of a `close_on` signal the runtime SHALL commit the process as terminal with status `closed`. A process that declares no `close_on` SHALL end itself by a transition that reaches a state declared `terminal` (for example after an in-flight plan has finished or been abandoned on a closing signal); the `sys:idle` timer SHALL remain the backstop for every open-lifetime process whose `idle_timeout` is not `none`. When the `sys:idle` timer is applied, the runtime SHALL commit the process as terminal with status `expired` without evaluating a transition. In every case armed slots SHALL be cancelled under `EFR-18`. A transition that arms or cancels a timer named `sys:idle` (or any name beginning with `sys:`) SHALL be a transition error under `EFR-14`. A record in `aegis_proc` that vanished by bucket TTL SHALL be treated as `expired`: a later start event SHALL create a fresh record, and module children that were still armed and received no cancel signal SHALL end by their own `not_after`; a record at a declared location never vanishes by TTL. A start event that finds a terminal record of an open-lifetime type with status `expired` — or, for a type with a declared record location, with status `expired` or `closed` — and whose `event.id` is not retained under `EFR-13` SHALL replace the record by revision-conditioned `Update` with a new record in the initial state, keeping the retained event ids and the generation counters of every slot and timer name, and SHALL apply the start transition with `event.restarted` set to `true`; `event.restarted` SHALL be `false` on every other event. Any other start event that finds a terminal record SHALL be dropped with reason `terminal_process`. The new record SHALL NOT carry over `data`, except for a type with a declared record location, whose new record SHALL carry over `data` (and the preserved members of `EFR-5`) so that its transition decides what of the earlier life it keeps.

#### Scenario: Transition arms the reserved idle timer

- **GIVEN** open-lifetime process `enrich` in state `running`
- **WHEN** a transition arms a timer named `sys:idle`
- **THEN** the process SHALL commit as `failed` with class `transition_error` under `EFR-14` and no timer SHALL be armed

#### Scenario: Ticket closes

- **GIVEN** open-lifetime process `enrich` for ticket `SRE-12` declares `close_on: [aegis.ticket.closed]` and has slot `snap` armed
- **WHEN** an `aegis.ticket.closed` event for `SRE-12` is applied
- **THEN** the process SHALL become terminal with status `closed` and slot `snap` SHALL be cancelled

#### Scenario: Open ticketed link does not expire

- **GIVEN** type `link` declares a record location and `idle_timeout: none`, and link L has an open ticket and no event for 30 days
- **WHEN** the 30 days pass
- **THEN** the record of L SHALL still exist, unchanged, with no `sys:idle` timer armed

#### Scenario: idle_timeout none without a record location

- **WHEN** a definition declares `lifetime: open` and `idle_timeout: none` without `record`
- **THEN** host startup SHALL fail naming the type under `PRC-1`

#### Scenario: Closed link reopens

- **GIVEN** type `link` with a declared record location and a terminal record of status `closed` at `link.<H>` with `data.episode` 3
- **WHEN** a new start event for the same key arrives whose id is not retained
- **THEN** the record SHALL be replaced in the initial state with `data` carried over and the start transition SHALL see `event.restarted` true

### Requirement: EFR-22 — Process settings input

Change: settings are read by each host at its startup; registrations are handed over through the catalog (`EFC-15`); a type disabled for rejected settings is disabled on that host only and the rejection is visible in the registry.

When a process definition declares `settings`, each host SHALL read the settings file (YAML, at most 1 MiB) once at startup, validate it against the declared JSON Schema and expose it as the immutable `settings` with `settings_revision` (SHA-256 of canonical JSON). Settings SHALL NOT be reloaded while the host runs; a change takes effect when hosts are restarted one by one (`HST-4`). A settings file that is missing, unreadable, too large, invalid or rejected by a registration (`EFC-15`) SHALL disable that type on that host: the host SHALL log ERROR `process settings rejected`, SHALL create no consumer for it, SHALL block every type declaring it as a target with reason `target_disabled`, SHALL publish no `mod.<type>.<instance>` entry for it, and SHALL continue startup. An invalid definition SHALL still stop host startup under `PRC-1`.

#### Scenario: Invalid settings on one host

- **GIVEN** host A has invalid `enrichment.yaml` and host B valid
- **WHEN** both start
- **THEN** only B SHALL fetch from `proc-enrich` and `enrich` SHALL resolve `available` through B

### Requirement: EFR-23 — Process record size cap

The encoded process record, including `data`, `slots`, `timers`, retained event ids and `pending` with full command payloads, SHALL NOT exceed 768 KiB. The runtime SHALL check the size of the next record before its commit; a transition whose next record would exceed the cap SHALL be a transition error under `EFR-14`, and the failed record committed instead SHALL omit the transition's `data`, calls and pending items so that it fits.

#### Scenario: Record too large

- **GIVEN** a process whose record is 700 KiB
- **WHEN** a transition returns `data` that would make the next record 800 KiB
- **THEN** no command SHALL be published, the process SHALL become `failed` with class `transition_error` and the event SHALL be acknowledged once

### Requirement: EFR-24 — Replica independence

Change: v2 supersedes the enrichment single-replica clause («The supported deployment SHALL be one replica; per-target serialization that an effector operation performs in memory SHALL be stated by that operation as valid within one instance»): one replica is no longer the supported deployment; every component (ingress, hosts, effectors) runs multi-instance; in-memory per-target serialization is no longer a valid correctness argument and is replaced by lock keys in `aegis_locks`; the `ingest` stage and message-id deduplication of hooks are added to the list.

The correctness of processes, effectors, the `ingest` stage, the outbox relay, the scheduler and the advisory bridge SHALL NOT depend on the number of instances of any role: process records change only by revision CAS, outcomes are decided by create-only records, timers fire under a lease, and hook duplicates are removed by message id (`ING-4`). The supported production deployment SHALL be three ingress replicas, at least two hosts and at least one instance per effector target. An effector operation that needs serialization per external object SHALL obtain it across instances by a revision-conditioned lock key in `aegis_locks`, never by memory alone; for YouTrack the per-issue serialization SHALL be the `yt.<issue>` and `ytc.<h>` locks of `YTE-12`.

#### Scenario: Two effector instances write to one issue

- **GIVEN** two YouTrack effector instances receive comment commands for issue CBR-7 at once
- **WHEN** the operation requires per-issue serialization
- **THEN** at most one SHALL write at a time, coordinated through the `yt.CBR-7` lock in `aegis_locks` (`YTE-12`)

### Requirement: EFR-25 — Waiting signal delivery

A waiting signal (`EFC-17`) on `aegis.wait.<type>` SHALL be applied only when the record exists and is not terminal, the slot named by `caller.slot` is `armed`, and `caller.gen`, `corr` and `cmd_id` equal the slot's values, and its `seq` is greater than the stored `waiting.seq`; otherwise it SHALL be acknowledged and dropped with debug record `wait dropped` and a reason from `EFR-12` or `stale_seq`. Applying it SHALL set `slots[slot].waiting = {seq, at, reason, limiter_keys, expected_start, wait_ms, deferrals, queued_ahead, rate, not_after, effect_key, received_at}` (content members as in `RLM-9`; frame members are not repeated) by revision CAS and SHALL NOT change the slot status, generation, deadline, the command's `not_after`, the idle timer of `EFR-21` or the event-id window of `EFR-13`. When `expected_start` is later than the slot deadline the runtime SHALL add `beyond_deadline: true`. A wait beyond the slot deadline SHALL end through the command's own bound: since every command's `not_after` is no later than its slot deadline, the effector finishes it `expired` once `not_after` passes (`RLM-5`), and the slot ends by that result or by its deadline timer (`EFR-10`), whichever is applied first. If the definition declares `on_waiting`, the runtime SHALL then evaluate the transition with an event of kind `waiting` carrying the slot name and the `waiting` object; that transition MAY keep the slot (defer), cancel it (`EFR-18`), or cancel it and make a new call with other arguments (a new generation and `cmd_id`; external identities stay stable under `EFC-11`); it SHALL NOT extend the deadline of the armed slot, and it counts against `max_transitions`. Cancelling a slot whose call targets an effector SHALL NOT withdraw the queued command (`EFR-18` cancels only module children): the effector SHALL be left to finish it and its result SHALL be dropped as `stale_generation` or `not_armed` (`EFR-12`); a new call with different arguments SHALL therefore keep the same external identity (`EFC-11`) so that the target sees at most one effective write. Without `on_waiting` only the record is updated. A callable module whose own slot receives a waiting signal MAY forward it to its caller through the transition output member `wait: true` naming nothing else; the runtime SHALL publish a waiting signal for the module's invoking command on `aegis.wait.<invoking caller type>` with the frame of `EFC-17` taken from the invoking command (`cmd_id`, `corr`, `target`, `op`, `caller`), `seq` equal to the `seq` of the child's received signal, `at` the publication time, the content members copied from the child's signal, and message id `wait:<invoking cmd_id>:<child seq>`. A keyed module (`EFR-27`) SHALL forward to every caller whose item the waiting call carries.

#### Scenario: «мы ждём» before the deadline

- **GIVEN** slot `send` armed at 10:00 with deadline 10:10 and `on_waiting` declared
- **WHEN** a waiting signal with `expected_start` 10:03 arrives
- **THEN** the slot SHALL stay armed with deadline 10:10, `waiting.expected_start` SHALL be 10:03 and the `waiting` transition SHALL run

#### Scenario: «мы ждём» beyond the deadline

- **GIVEN** slot `send` with deadline 10:10 and its command's `not_after` 10:10
- **WHEN** a waiting signal with `expected_start` 10:25 arrives
- **THEN** `waiting.beyond_deadline` SHALL be true, the deadline and `not_after` SHALL stay 10:10, and if no transition cancels the slot it SHALL end by the effector's `expired` result or by the deadline timer at 10:10 under `EFR-10`

#### Scenario: Late waiting after the result

- **GIVEN** slot `send` completed by its result
- **WHEN** a waiting signal for the same `cmd_id` arrives
- **THEN** it SHALL be dropped with reason `not_armed`

### Requirement: EFR-26 — Dynamic call by name

A definition MAY declare `dynamic_targets`, a list of patterns each of the form `<target>.*` (any operation of one effector target), `<target>.<op>`, `<module>` or `proc.*` (any callable module). A call whose `target` is computed by CEL SHALL match `[a-z][a-z0-9_]{0,30}(\.[a-z][a-z0-9_]{0,30})?` and one pattern, otherwise it SHALL be a transition error. A dynamic target SHALL NOT be checked at load; it SHALL be resolved at commit under `REG-9`. A definition with `proc.*` or more than 8 patterns SHALL be accepted only with `dynamic_targets_ack: true`. The depth cap of `EFR-16` SHALL apply unchanged.

#### Scenario: Command module calls a module by name

- **GIVEN** process `commands` declares `dynamic_targets: [proc.*]` with `dynamic_targets_ack: true`
- **WHEN** a transition calls target `lost_check` computed from a parsed command
- **THEN** the command SHALL be published on `aegis.cmd.proc.lost_check` if `lost_check` resolves `available` or `unavailable` with queueing

#### Scenario: Name outside the patterns

- **GIVEN** `dynamic_targets: [youtrack.*]`
- **WHEN** a transition calls `grafana.render_panel`
- **THEN** it SHALL be a transition error

### Requirement: EFR-27 — Keyed module calls

A callable process definition MAY declare `keyed: true` and, only then, `depth: transparent` (`EFR-16`). A call to a keyed module SHALL carry `key` (a string matching `[A-Za-z0-9._:=-]{1,128}`) next to `target` and `args`; a call without `key` to a keyed module, or with `key` to a module that is not keyed, SHALL receive a synthetic result `failed`, class `invalid`, code `args_schema` (`REG-9`). The command on `aegis.cmd.proc.<module>` SHALL carry `key`, and the module worker SHALL address the pid of `EFR-5` derived from `(module, key)`:

1. When no record exists at that pid, the worker SHALL start the instance by `Create` (create-only) and apply the start transition with the command as the first call.
2. When `Create` reports that the record exists, or a record exists and is not terminal, the command SHALL be applied to it as a signal of kind `call` carrying the caller's slot identity (`cmd_id`, `corr`, `reply_to`, `caller` with type, pid, slot, gen and depth, `not_after`) and `args`; a create-only loser SHALL be handled this way and SHALL NOT fail.
3. When the record is terminal, the worker SHALL replace it by revision-conditioned `Update` with a new instance in the initial state, keeping only the `answered` list below, and apply the start transition with this command.

The record SHALL keep the list `callers` of caller `cmd_id`s not yet answered and a bounded list `answered` (`cmd_id` and result, at most 256 entries, oldest dropped first). The module SHALL answer each caller by an entry of the transition output member `replies`, a list of `{cmd_id, status, output | error}` with one entry per caller `cmd_id`; the runtime SHALL publish each entry as an `EFC-3` result envelope to that caller's `reply_to` with message id `res:<cmd_id>` through `pending` (`EFR-8`), move the `cmd_id` from `callers` to `answered`, and treat a reply for a `cmd_id` not in `callers` as a transition error (`EFR-14`). A duplicate command whose `cmd_id` is in `callers` SHALL be dropped with reason `already_started`; one whose `cmd_id` is in `answered` SHALL republish the stored result. A cancel signal from a caller (`EFR-18`) SHALL remove only that caller from `callers` and SHALL be offered to the transition as a signal of kind `call_cancelled`; it SHALL NOT end the instance. When the instance reaches a terminal state, the runtime SHALL answer every `cmd_id` still in `callers` with `failed`, class `expired`, code `keyed_closed`. Callers' own deadlines bound their waits; the runtime SHALL arm no per-caller timer.

#### Scenario: Two callers reach one aggregator

- **GIVEN** keyed module `aggregate` and no record for key `yt_repeat:ITI-42`
- **WHEN** callers C1 and C2 call it with that key at the same time on two hosts
- **THEN** exactly one `Create` SHALL succeed, the other command SHALL be applied as a `call` signal to the same record, and each caller SHALL receive exactly one result, for its own `cmd_id`, from the `replies` of the module's transitions

#### Scenario: Missing key

- **WHEN** a transition calls keyed module `aggregate` without `key`
- **THEN** no command SHALL be published and the slot SHALL receive a synthetic result with class `invalid` and code `args_schema`

#### Scenario: Reply for an unknown caller

- **WHEN** a transition of a keyed module returns a `replies` entry for a `cmd_id` that is not in `callers`
- **THEN** the event SHALL be handled as a transition error and no result SHALL be published

### Requirement: EFR-28 — All-or-nothing group operation

The runtime SHALL provide, as a primitive below the domain modules (owner Q-2943, Q-2944 revised: «скорее модуль примитивов (те на пару уровней глубже)»; placement confirmed for the runtime, not an effector, Q-2948), an all-or-nothing group operation over the links bound to one ticket. A transition SHALL start it by the transition output member `group {op, kind, ticket, steps, step_wait?, write?}` where `op` is the operation id (`grp:<pid>:<event.id>`), `kind` is `close` or `relink`, `steps` is the ordered link list of the operation (the order of `ticket.<T>` `links`, YT-5), each step `{key: H, signal}` naming the forward signal to `link` (`close` of LNM-8 or `relink` of LNM-14) with `op` added, and `write` (optional) is the operation's final write step: a list of call items in the `calls` shape of EFR-4, present exactly for the operations that write to YouTrack (the `close` and `relink` groups of `command`, CMD-16, CMD-17; the resolution-driven groups of `closure` declare none). The runtime SHALL keep the operation in the caller's record under `data.groups.<op>` (`{kind, steps, done, state}`, `state` in `running`, `writing`, `committed`, `skipped`, `compensated`, `compensation_failed`) and SHALL drive it without further transition code:

1. Steps SHALL run one at a time in list order: the runtime sends the forward signal of the step on `aegis.sig.link` keyed `H` (message id `grp:<op>:<n>:do`) and waits for its answer on the caller's signal subject (`close_result` or `relink_result` carrying `op`), with a per-step wait of the member `step_wait` when the caller sets it, otherwise `runtime.group.step_wait` (default 10 min, 1–60 min); the first expiry SHALL re-send the same signal once, the second SHALL count the step `failed` with reason `no_answer`.
2. An answer `closed` or `relinked` SHALL count the step `done`; an answer `rejected` with reason `stale` or `closed` (the link no longer carries the ticket) SHALL count it `skipped` and SHALL NOT fail the operation; any other rejection, a `no_process` drop or the step wait above SHALL count it `failed`.
3. When every step is `done` or `skipped` and no step is `done`, the outcome SHALL be `skipped` with the reason of the first step and the write step SHALL NOT be performed. When every step is `done` or `skipped` and at least one step is `done`, the runtime SHALL perform the write step (owner Q-2955, Q-2956: the YouTrack write is the last step of the group operation): it sets `state` `writing`, then performs the items of `write` one after another in list order — it arms the item's slot and publishes its command through the pending path (EFR-8) as it would a transition call, with message id `grp:<op>:w<n>` and the operation's step wait as the item's `timeout` — and waits for each item's final result (EFR-12; the effector owns its eventual outcome, EFC-18). When every item has ended `ok`, the runtime SHALL send `commit {op}` to every `done` link (message id `grp:<op>:<n>:commit`, LNM-17), set `state` `committed` and evaluate the caller's transition with an event of kind `group` `{op, outcome: committed, done, skipped}`. When an item ends finally not `ok` (`failed` or `expired`), no further item SHALL be published and the runtime SHALL compensate by rule 4 with `failed_step` `write` and the `reason` taken from the result's class and code: the final failure of the write thus undoes the link moves or reopens the closed links (Q-2955: «её окончательный отказ откатывает перенос линков», Q-2956: «её окончательный отказ заново открывает уже закрытые линки»).
4. On the first `failed` step, or on the final failure of the write step (rule 3), the runtime SHALL stop and compensate in reverse order: for every step already `done` in this operation, from the last to the first, it SHALL send `undo {op}` to that link (message id `grp:<op>:<n>:undo`, LNM-17) and wait for `undo_result` under the same step wait and single re-send. When every undo answered `undone` the outcome SHALL be `compensated`; when an undo is not answered after the re-send the runtime SHALL continue with the remaining undos and the outcome SHALL be `compensation_failed`, listing the links left with the unfinished `op` (they are found and repaired by reconciliation, RCN-4, RCN-9). When the write step failed after at least one of its items had ended `ok`, the outcome SHALL be `compensation_failed` even if every undo answered `undone`, and `not_undone` SHALL list each written item as `write:<n>` with its target and args: the runtime SHALL NOT undo a YouTrack write, the written item stays in YouTrack, and reconciliation reports it (RCN-4) without removing it (owner Q-2973: «Да»). The caller's transition SHALL then be evaluated with an event of kind `group` `{op, outcome, failed_step, reason, undone, not_undone}`.

The operation SHALL commit only when every step is `done` or `skipped` and its write step, when declared, has ended `ok` («либо все, либо никто», Q-2943). Compensation SHALL be these automatic compensating steps of the runtime, not a NATS transaction and not an operator action (Q-2944). The group operation SHALL live in the runtime and SHALL NOT be implemented by the `closure` or `command` module or by an effector (Q-2944 revised). Each operation SHALL log INFO `group committed` or WARN `group compensated` / ERROR `group compensation failed` (`op`, `kind`, `ticket`, `failed_step`, `reason`) and count `aegis_group_ops_total` (OBS-10); `compensated` and `compensation_failed` SHALL count as a failure under EFR-29.

#### Scenario: All links close
- **GIVEN** `ticket.SRE-40` lists `link.K` and `link.H`, both open with SRE-40
- **WHEN** `closure` SRE-40 starts a group operation of kind `close` with steps `[K, H]`
- **THEN** `close` SHALL be sent to `link.K`, then after `closed` to `link.H`, then `commit` to both, and the caller SHALL receive outcome `committed` with `done` `[K, H]`

#### Scenario: One link fails and compensation reopens
- **GIVEN** a group operation of kind `close` with steps `[K, H, M]` and `link.K` and `link.H` answered `closed`
- **WHEN** `link.M` gives no answer within two step waits
- **THEN** `undo` SHALL be sent to `link.H` and then to `link.K`, both links SHALL be `open` with SRE-40 again after `undone`, no `commit` SHALL be sent, and the caller SHALL receive outcome `compensated` with `failed_step` M and reason `no_answer`

#### Scenario: Stale link is skipped
- **GIVEN** steps `[K, H]` and `link.H` was relinked away
- **WHEN** `link.H` answers `rejected stale`
- **THEN** the step SHALL be `skipped`, `commit` SHALL be sent to `link.K` only and the outcome SHALL be `committed`

#### Scenario: Relink of two links
- **GIVEN** SRE-12 is bound to `link.A` and `link.B`, both open
- **WHEN** a group operation of kind `relink` to SRE-40 runs with steps `[A, B]` and `link.B` answers `rejected` with a reason other than `stale` or `closed`
- **THEN** `undo` SHALL be sent to `link.A`, `link.A` SHALL carry SRE-12 again after `undone`, and the outcome SHALL be `compensated`

#### Scenario: The close write fails finally
- **GIVEN** a group operation of kind `close` with steps `[K]` and `write` `[{target: youtrack.set_state, args: {issue: SRE-40, state: Done}}]`, and `link.K` answered `closed`
- **WHEN** the write ends finally `failed` `permanent`
- **THEN** `undo` SHALL be sent to `link.K`, `link.K` SHALL be open with SRE-40 again after `undone`, no `commit` SHALL be sent, no `aegis.ticket.closed` SHALL have been emitted and the caller SHALL receive outcome `compensated` with `failed_step` `write`

#### Scenario: The relink write fails finally
- **GIVEN** a group operation of kind `relink` with steps `[A, B]`, both answered `relinked`, and `write` `[{target: youtrack.link_issues, …}, {target: youtrack.set_state, …}]`
- **WHEN** the first item, `link_issues`, ends finally `failed` `permanent`, so nothing was written
- **THEN** no further item SHALL be published, `undo` SHALL be sent to `link.B` and then to `link.A`, both SHALL carry SRE-12 again after `undone`, no `commit` SHALL be sent and the outcome SHALL be `compensated` with `failed_step` `write`

#### Scenario: The relink write fails after a written item
- **GIVEN** a group operation of kind `relink` from SRE-12 to SRE-7 with steps `[A]`, `link.A` answered `relinked`, and `write` `[{target: youtrack.link_issues, args: {issue: SRE-12, other: SRE-7, link_type: duplicates}}, {target: youtrack.set_state, args: {issue: SRE-12, state: Duplicate}}]`
- **WHEN** the `link_issues` item ends `ok` and the `set_state` item ends finally `failed` `permanent`
- **THEN** `undo` SHALL be sent to `link.A`, `link.A` SHALL carry SRE-12 again after `undone`, no `commit` SHALL be sent, the `duplicates` link SHALL stay in YouTrack, and the outcome SHALL be `compensation_failed` with `failed_step` `write` and `not_undone` `[write:0 youtrack.link_issues SRE-12 duplicates SRE-7]`, counted as a failure under EFR-29

#### Scenario: Every step skipped, no write
- **GIVEN** a group operation of kind `close` with steps `[K]` and `link.K` answers `rejected closed`
- **WHEN** the operation declares a `write`
- **THEN** the write SHALL NOT be performed and the outcome SHALL be `skipped` with the reason `closed`

### Requirement: EFR-29 — Halt of a module after repeated group failures and reconciliation

The runtime SHALL count, per process type that starts group operations (EFR-28), consecutive failed group operations (outcome `compensated` or `compensation_failed`) in KV bucket `aegis_catalog` key `halt.<type>` (`{failures, halted, since, last_op, recent_ops}`, revision CAS, IF-14). The counter is kept per process type, not per operation kind: every kind of group operation the type owns counts in the same key — the `close` and `relink` operations of `command` (CMD-16, CMD-17) both count in `halt.command`, and the resolution-driven close operations of `closure` count in `halt.closure` (owner Q-2952: «2952 и счетики - тоже на тип процесса»); an outcome `committed` or `skipped` SHALL reset `failures` to 0. When `failures` reaches `runtime.group.halt_after` (default 3, 1–20) the runtime SHALL set `halted: true` («многократный отказ - повод упасть», Q-2943). Every host SHALL watch `halt.<type>` and, while it is halted, SHALL stop fetching the start and signal consumers of that type (messages stay in the durable consumers), SHALL log ERROR `module halted` (`type`, `failures`, `last_op`) and SHALL export `aegis_module_halted{type}` 1 (OBS-12). The halt SHALL NOT be fatal: the host SHALL stay ready and keep running every other type, so the alert path (ingress, ingestion, `link`, `ticket` creation, enrichment) continues and alerts are handled without ticket closure or relink until resume («будем мы какое-то время без тикетов только на алерта», Q-2943).

To suppress immediate replay, `recent_ops` SHALL retain the last 16 applied operation IDs. A repeated ID still in that window SHALL NOT change the counter. Resume SHALL retain that journal.

Resume SHALL be an operator action: the operator tool `aegis module resume <type>` SHALL reset `halt.<type>` to `{failures: 0, halted: false}` by CAS and SHALL publish an operator `aegis.reconcile.request {scope: "all", mode: "force", by: "resume:<type>", request_id}` (RCN-1, message id `rcnreq:op:<request_id>`); hosts SHALL then resume fetching, so that the messages held during the halt are processed. That `force` run is the reconciliation after a halt («надо придумать как потом реконсилировать», Q-2943): tickets resolved in YouTrack whose links were reopened by compensation, and links left with an unfinished group `op`, are reported and repaired as `state_mismatch` (RCN-4, RCN-9). The owner asked for this reconciliation to be designed; the resume trigger and its reuse of `state_mismatch` are this change's minimal design and MAY be refined.

#### Scenario: Repeated failure halts the module
- **GIVEN** `runtime.group.halt_after` is 3 and `halt.closure` has `failures` 2
- **WHEN** a third consecutive closure group operation ends `compensated`
- **THEN** `halt.closure` SHALL be `halted: true`, every host SHALL stop fetching the `closure` consumers, `aegis_module_halted{type="closure"}` SHALL be 1, and `link` and `ticket` SHALL keep handling alerts

#### Scenario: Success resets the counter
- **GIVEN** `halt.closure` has `failures` 2
- **WHEN** a closure group operation ends `committed`
- **THEN** `failures` SHALL be 0

#### Scenario: Resume reconciles
- **GIVEN** `closure` is halted and SRE-12 was resolved in YouTrack while its links were reopened by compensation
- **WHEN** the operator runs `aegis module resume closure`
- **THEN** the hosts SHALL fetch the `closure` consumers again, a `force` reconciliation of scope `all` SHALL run, and it SHALL report SRE-12 as `state_mismatch` and publish its synthetic resolution
