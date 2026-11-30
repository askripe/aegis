# effector-contract Specification

## Purpose

Define the uniform command and result contract between callers and callees (primitive effectors and process modules), and how effectors decide, retry, record and dead-letter each command.

## Requirements

### Requirement: EFC-1 — Command subjects

Change: a command is published only for a target resolved by the registry (`REG-9`), not by the core's effector configuration; the exhausted-delivery bridge may republish a sent write under its own message id (`SCH-6`).

A command SHALL be published on `aegis.cmd.<target>.<op>` in the stream named by `nats.stream`, where `<target>` and `<op>` match `[a-z][a-z0-9_]{0,30}`; target `proc` SHALL address process modules (`EFR-15`). The message id SHALL be `cmd:<cmd_id>`, except a republication of a sent write by the exhausted-delivery bridge, which SHALL carry `cmd:<cmd_id>:b<n>` (`SCH-6`). A command SHALL be published only for a call admitted by `REG-9`.

#### Scenario: Render command

- **GIVEN** `grafana.render_panel` resolves `available`
- **WHEN** a transition calls it
- **THEN** the command SHALL be published on `aegis.cmd.grafana.render_panel` with message id `cmd:<cmd_id>`

### Requirement: EFC-2 — Command envelope

Change: the envelope gains the optional member `opts` with one field, `wait_signal_after_ms`, the caller's threshold for the waiting signal of `EFC-17` (when: `RLM-8`); `opts` is not part of `cmd_id` (`EFR-11`) or `effect_key`.

A command SHALL be one JSON object of at most 256 KiB with exactly `v` (1), `kind` (`command`), `cmd_id`, `effect_key` (`EFR-11`), `corr`, `target`, `op`, `caller` (`{type, pid, slot, gen, depth}`, where `depth` is the depth of this call: the caller's own depth plus one, so that a root process's calls carry depth 1, except as `EFR-16` states for a transparent keyed module), `reply_to` (`aegis.res.<caller type>`), `args` (object, at most 64 KiB encoded), `issued_at`, `not_after` (RFC 3339 UTC with milliseconds) and `retry` (`{max_attempts, backoff, backoff_max}`), and MAY carry `opts`, an object whose only member is `wait_signal_after_ms` (integer 0…60000; 0 disables waiting signals for this command). The runtime SHALL set `opts.wait_signal_after_ms` from the call's optional `wait_signal_after_ms` member in the transition output and SHALL omit `opts` when the call does not set it. An effector SHALL use `opts.wait_signal_after_ms` as the `wait_signal_after` threshold of `RLM-8` for that command; when `opts` or the member is absent it SHALL use the default the operation declares under `limits.rate` in its manifest (`REG-3`), which is 2000 ms (2 s) when the operation declares none. An effector SHALL reject an `opts` member it does not know, or a value outside the range, with class `invalid`, code `args_schema`, under `EFC-13`. `opts` SHALL NOT enter `cmd_id` or `effect_key` (`EFR-11`). Callee-specific content SHALL appear only in `args`. Credentials and binary content SHALL NOT appear in `args`.

#### Scenario: Oversized arguments

- **GIVEN** a transition whose call `args` encode to more than 64 KiB
- **WHEN** the transition is applied
- **THEN** the call SHALL be a transition error and no command SHALL be published

#### Scenario: Caller lowers the waiting threshold

- **GIVEN** a call to `youtrack.comment` with `wait_signal_after_ms` 500 and a limiter wait of 1.2 s
- **WHEN** the effector defers the command
- **THEN** the command SHALL carry `opts: {wait_signal_after_ms: 500}` and the effector SHALL publish a waiting signal under `RLM-8`

#### Scenario: Default threshold

- **GIVEN** a command without `opts` for an operation whose manifest `limits.rate` declares no waiting threshold
- **WHEN** the effector holds it for 800 ms
- **THEN** it SHALL apply the 2 s default and publish no waiting signal

#### Scenario: opts does not change the command id

- **GIVEN** two calls identical except for `wait_signal_after_ms` 0 and 5000
- **WHEN** their commands are built
- **THEN** both SHALL carry the same `cmd_id` and `effect_key`

### Requirement: EFC-3 — Result envelope

A result SHALL be one JSON object of at most 256 KiB published on the command's `reply_to` with message id `res:<cmd_id>` and fields `v`, `kind` (`result`), `cmd_id`, `effect_key`, `corr`, `target`, `op`, `caller`, `status` (`ok`, `failed`, `expired`, `exhausted` or `cancelled`), `output` (object or null), `error` (null when `ok`, else `{class, code, message}`), `attempts` and `finished_at`. Callee-specific content SHALL appear only in `output`. When `status` is `ok`, `output` SHALL be an object carrying `outcome`, whose value set is defined by the callee: for primitive effector operations `ok`, `empty` or `not_found`; for process modules `complete`, `partial`, `skipped` or `failed`. A data outcome such as `empty` or `not_found` SHALL be reported with `status: ok` and SHALL NOT be an error. A callee whose encoded result would exceed 256 KiB SHALL truncate its own `output` under its documented caps or finish with class `limit` and code `too_large`.

#### Scenario: Failed result

- **GIVEN** command C fails on attempt 1 with HTTP 400
- **WHEN** the effector finishes C
- **THEN** the result SHALL have `status: failed`, non-null `error.class == "permanent"` and `output: null`

#### Scenario: Query without series

- **GIVEN** a `metrics.query` command whose query returns no series
- **WHEN** the effector finishes it
- **THEN** the result SHALL have `status: ok`, `error: null` and `output.outcome == "empty"`

#### Scenario: Module finished partly

- **GIVEN** module `context_alert` rendered two of three panels
- **WHEN** it reaches its terminal state
- **THEN** its result SHALL have `status: ok` and `output.outcome == "partial"`

### Requirement: EFC-4 — Error classes and codes

`error.class` SHALL be one of `transient`, `timeout`, `permanent`, `invalid`, `unauthorized`, `limit`, `precondition`, `uncertain`, `expired`, `exhausted` or `transition_error`; `error.code` SHALL be a snake_case value from the callee's documented list. Only `transient` and `timeout` SHALL be retried by the effector. `precondition` (a configuration or external state is not met) and `uncertain` (the outcome of a sent write is unknown) SHALL be terminal. HTTP 429 SHALL be class `transient` with code `rate_limited`, retried after `max(backoff delay, Retry-After)` capped at `backoff_max` (`EFC-8`). On HTTP 401 the effector SHALL re-read its credential once within the same attempt; if the credential changed it SHALL repeat the request once within that attempt, and otherwise, or if the repeat answers 401 again, it SHALL finish the attempt with terminal class `unauthorized` and code `http_401`; HTTP 403 SHALL be terminal `unauthorized` with code `http_403`. A result with status `expired` or `exhausted` SHALL mean that the external effect is unknown, not that it did not happen.

#### Scenario: Unauthorized is not retried

- **GIVEN** command C at attempt 1 of 5 and an unchanged credential
- **WHEN** the request answers 401
- **THEN** the effector SHALL finish C with status `failed`, class `unauthorized`, code `http_401` after that attempt

#### Scenario: Rotated credential

- **GIVEN** command C at attempt 1 and a credential that was replaced since it was last read
- **WHEN** the request answers 401
- **THEN** the effector SHALL repeat the request once with the new credential within attempt 1, without a new delivery

#### Scenario: Rate limited

- **GIVEN** command C at attempt 1 with backoff 2 s, backoff_max 60 s and `not_after` 5 min away
- **WHEN** the upstream answers 429 with `Retry-After: 7`
- **THEN** the effector SHALL negatively acknowledge C with a delay of 7 s and publish no result

#### Scenario: Precondition is terminal

- **GIVEN** command C at attempt 1 of 5
- **WHEN** the attempt fails with class `precondition` and code `renderer_unavailable`
- **THEN** the effector SHALL finish C with status `failed` after that attempt

### Requirement: EFC-5 — Effector consumer

Change: the consumer is created by the effector process from its manifest limits, not by the core from `effectors.<target>.<op>`; it is shared by all instances of the target; `MaxAckPending` is consumer-wide `max_in_flight`, per-instance fetch is `concurrency`; `MaxDeliver` gains the limiter and lock deferral allowances and the reconcile deliveries of every repeat of `PRIM-17`, and the attempt number excludes deferrals, lock waits and reconcile deliveries (`RLM-6`).

Each effector operation SHALL consume through durable `eff-<target>-<op>` filtering `aegis.cmd.<target>.<op>`, created idempotently by any instance of the target when absent, and updated only by an instance whose `version` is greater than or equal to that of `manifest.<target>` in the catalog (`REG-4`, or when the catalog entry is absent); an instance of a lower version SHALL NOT update it. Consumer settings SHALL derive only from the manifest limits (`REG-3`); per-instance configuration overrides (`IF-18`) SHALL apply only to that instance's `concurrency`. Settings: explicit acknowledgement, deliver-new on first creation, no server-side `BackOff`, `MaxAckPending` = `limits.max_in_flight` (1…256), `AckWait` = `limits.attempt_timeout` + 10 s, and `MaxDeliver` = `limits.max_attempts` + 3 × (1 + `limits.repeat_max`) + `limits.defer_max` + `limits.lock_max`, where each 3 are the reconcile deliveries of one send under `EFC-6` and `PRIM-17` (grace, reconciliation, and for `create_issue` the second search of `YTE-8`), `repeat_max` (0…10, default 3 for a write, 0 for a read) is the largest number of repeats after a reliable miss (`PRIM-17`), `defer_max` (0…5) is the largest number of limiter deferrals per command and `lock_max` (0…50) the largest number of lock deferrals per command, both declared by the operation as defined by the rate-limit capability (`RLM-6`) and 0 for an operation that declares neither. The attempt number of a delivery SHALL be `NumDelivered − count − lock_count − reconcile_count`, the three counters read from `defer.<cmd_id>` in `aegis_effects` (`RLM-6`; all 0 when the key is absent); wherever `EFC-6` and `EFC-8` compare a delivery count against the effective `max_attempts`, this attempt number SHALL be used. A command whose deliveries are all used up, for example by a crash loop, is finished by the `SCH-6` path. Each instance SHALL fetch only as many deliveries as it has free slots, at most `limits.concurrency` (1…32). The attempt timeout SHALL cover the whole work of one delivery; the effector SHALL send `InProgress` every `AckWait`/3 and cancel the attempt at the timeout, classing it `timeout`. An effector SHALL fetch only while its heartbeat is current (`REG-5`).

#### Scenario: Two instances, one consumer

- **GIVEN** two Grafana effector instances with `concurrency` 2 and `max_in_flight` 4
- **WHEN** eight render commands are pending
- **THEN** each instance SHALL hold at most 2 and the consumer at most 4 unacknowledged

#### Scenario: Deferrals do not use up attempts

- **GIVEN** `youtrack.comment` with `max_attempts` 5, `repeat_max` 3, `defer_max` 3 and `lock_max` 10, so `MaxDeliver` is 30
- **WHEN** a command was deferred 3 times by the limiter and 4 times by the issue lock, recorded as `count` 3 and `lock_count` 4 in `defer.<cmd_id>`, and its 12th delivery arrives
- **THEN** the delivery SHALL be attempt 5, a write MAY still be sent on it, and the reconcile and repeat deliveries of `EFC-6` and `PRIM-17` SHALL remain available

### Requirement: EFC-6 — Effect-done record and pre-write marker

Change: a delivery that finds `sent.<cmd_id>` no longer finishes `uncertain` `unreconciled` on a miss: the effector repeats the write with the same marker after a reliable miss under `PRIM-17` and `EFC-18`; `sent.<cmd_id>` carries `send_seq` and MAY be updated by revision for a repeat; the reconcile deliveries are counted under `RLM-6` and bounded by `EFC-5`.

The final outcome of a command SHALL be recorded by `Create` of `done.<cmd_id>` in KV bucket `aegis_effects` holding the complete result envelope. If `Create` reports `ErrExists`, the stored record SHALL be authoritative and the effector SHALL publish that stored result instead of its own. An effector operation that writes to an external system MAY, before sending a write, `Create` the marker `sent.<cmd_id>` in `aegis_effects`. A first write SHALL be sent only on a delivery whose attempt number does not exceed the effective `max_attempts` (`EFC-8`, `RLM-6`). A delivery that finds `sent.<cmd_id>` and no `done.<cmd_id>` SHALL NOT send the write except as a repeat of `PRIM-17`; whatever its delivery count, it SHALL first wait at least the operation's documented reconcile grace since the last send, by negatively acknowledging with a delay ending no earlier than the end of that grace, and it SHALL then decide by the operation's documented reconciliation: `ok` when the effect is found, a repeat of the write with the same marker after a reliable miss while repeats remain, and `failed` `permanent` `write_not_confirmed` when they do not. The grace SHALL always be honoured, also after `not_after`. Deliveries that find `sent.<cmd_id>` SHALL NOT count against `max_attempts` (`EFC-5`). `sent.<cmd_id>` SHALL otherwise be create-only: it MAY be updated by revision only to record a repeat (`send_seq`, send time), and deleted by revision-conditioned delete (`STR-2`) only by the delivery that sent the write and only after the upstream definitely rejected it (HTTP 429, 401, 403 or another definite 4xx); if that delete fails, the delivery SHALL be handled as one that finds `sent.<cmd_id>`.

#### Scenario: Bridge decided first

- **GIVEN** the advisory bridge created `done.C` with `exhausted`
- **WHEN** a late attempt of command C succeeds and tries to create `done.C`
- **THEN** the effector SHALL publish the stored `exhausted` result

#### Scenario: Redelivery after a sent write

- **GIVEN** `sent.C` exists with `send_seq` 1, `done.C` does not, and the operation's reconciliation reliably does not find the effect
- **WHEN** command C is delivered after the grace
- **THEN** the effector SHALL repeat the write once with the same marker, record `send_seq` 2, and SHALL NOT finish C `uncertain`

#### Scenario: Reconcile grace before listing

- **GIVEN** an operation with a documented reconcile grace of 30 s, `sent.C` created 2 s ago, no `done.C`, and delivery 2 of 5
- **WHEN** command C is delivered
- **THEN** the effector SHALL NOT list or send and SHALL negatively acknowledge C with a delay of at least 28 s

#### Scenario: Rate-limited write removes its marker

- **GIVEN** an attempt created `sent.C` and the upstream answered the write with HTTP 429
- **WHEN** the attempt handles the answer
- **THEN** it SHALL delete `sent.C` by its revision and defer under `RLM-5`, and no other delivery SHALL delete `sent.C`

### Requirement: EFC-7 — Duplicate command

Before executing, an effector SHALL read `done.<cmd_id>`; when it exists the effector SHALL republish the stored result with message id `res:<cmd_id>`, acknowledge and SHALL NOT execute the operation again.

#### Scenario: Command redelivered after completion

- **GIVEN** `done.C` exists with status `ok`
- **WHEN** command C is delivered again
- **THEN** no external request SHALL be made and the stored result SHALL be republished

### Requirement: EFC-8 — Retry with backoff

On a `transient` or `timeout` attempt failure with attempts remaining (delivery count below `max_attempts`), the effector SHALL negatively acknowledge with delay `min(max(backoff × 2^(n−1), Retry-After), backoff_max)` for attempt n, where n is the delivery's `NumDelivered` and `Retry-After` is 0 when absent; when that delay would end after `not_after`, the effector SHALL use a delay ending at `not_after`, so that the next delivery finishes under `EFC-10`. Redeliveries after a crash or an `AckWait` expiry SHALL consume attempts, and a negatively acknowledged delivery SHALL publish no result. The effective `max_attempts`, `backoff` and `backoff_max` SHALL be the smaller of the command's `retry` values and the effector's configured values. An operation MAY document a fixed delay for a specific code, which SHALL also be capped at `backoff_max`. The reconcile grace of `EFC-6` SHALL be exempt from both the `not_after` cap and the `backoff_max` cap and SHALL NOT be shortened by them; it SHALL be honoured on every delivery, including the last one. A write SHALL be sent only on a delivery whose `NumDelivered` does not exceed the effective `max_attempts`; the deliveries beyond it are reserved for the grace and the reconciliation of `EFC-6`.

#### Scenario: Second transient failure

- **GIVEN** backoff 2 s, backoff_max 60 s, max_attempts 5 and `not_after` 10 min away
- **WHEN** attempt 2 fails transiently
- **THEN** the effector SHALL request redelivery after 4 s

#### Scenario: Delay beyond the deadline

- **GIVEN** attempt 3 fails transiently with a computed delay of 8 s and `not_after` 5 s away
- **WHEN** the effector negatively acknowledges
- **THEN** the delay SHALL be at most 5 s and the next delivery SHALL finish `expired` without an external request

#### Scenario: Reconcile grace is not cut by the deadline

- **GIVEN** `sent.C` exists, `done.C` does not, the operation's reconcile grace is 30 s, `backoff_max` is 10 s and `not_after` is 5 s away
- **WHEN** a delivery of C negatively acknowledges for the grace
- **THEN** the delay SHALL be at least 30 s

### Requirement: EFC-9 — Final failure and dead letter

When a command finishes with any status other than `ok`, the effector SHALL record it under `EFC-6`, publish the result to `reply_to` and terminate the delivery. It SHALL additionally publish `{"command":<command>,"result":<result>}` to `aegis.dlq.<target>.<op>` with message id `dlq:<cmd_id>` only for status `failed` with class `transient`, `timeout`, `uncertain` or `invalid`, and for status `exhausted`; other outcomes (`expired`, `cancelled`, and `failed` with any other class, such as `precondition` `renderer_unavailable`) are expected results and SHALL NOT be dead-lettered. If any publication after `done.<cmd_id>` exists fails, the effector SHALL negatively acknowledge the delivery instead, so that the redelivery republishes under `EFC-7`; it SHALL acknowledge (`ok`) or terminate (other statuses) only after every required publication was acknowledged. Error messages in results, dead letters and logs SHALL NOT contain credentials, request or response bodies, or headers. Dead letters SHALL be kept for inspection only and SHALL NOT be replayed automatically.

#### Scenario: Result publish fails after done

- **GIVEN** `done.C` was created with status `ok`
- **WHEN** publishing the result to `reply_to` fails
- **THEN** the effector SHALL negatively acknowledge C and SHALL NOT acknowledge it

#### Scenario: Attempts exhausted by transient errors

- **GIVEN** command C with max_attempts 5 failed transiently four times
- **WHEN** attempt 5 fails transiently
- **THEN** the effector SHALL publish a `failed` result with class `transient`, one dead letter, and terminate the message

#### Scenario: Expected outcome is not dead-lettered

- **GIVEN** command C for `grafana.render_panel` while the renderer is absent
- **WHEN** C finishes `failed` with class `precondition` and code `renderer_unavailable`
- **THEN** the effector SHALL publish the result and terminate the message
- **AND** it SHALL NOT publish a dead letter

### Requirement: EFC-10 — Expired command

An effector SHALL NOT start a new attempt at or after the command's `not_after`. At that point a valid command with neither `done.<cmd_id>` nor `sent.<cmd_id>` SHALL finish with status and class `expired` under `EFC-9`. An existing `done.<cmd_id>` SHALL be reused under `EFC-6`. A delivery that finds `sent.<cmd_id>` and no final result SHALL honor the reconcile grace and reconcile even after `not_after` under `EFC-6` and `PRIM-17`. A repeat permitted by `PRIM-17` is part of settling the recorded write. It requires a reliable miss, the same external identity, and a remaining repeat budget. The final result SHALL follow `EFC-18`.

#### Scenario: Command waited in backlog

- **GIVEN** command C with `not_after` t
- **WHEN** C is first delivered after t
- **THEN** the effector SHALL make no external request and SHALL publish an `expired` result

#### Scenario: Recorded write found after the deadline

- **GIVEN** `sent.C` exists, `done.C` does not, and C is redelivered after its `not_after` and after the reconcile grace
- **WHEN** reconciliation finds the recorded effect
- **THEN** the effector SHALL finish `ok` with the found effect and SHALL NOT repeat the write

#### Scenario: Recorded write cannot be confirmed after the deadline

- **GIVEN** `sent.C` exists, `done.C` does not, the reconcile grace and `not_after` have passed, and the repeat budget is exhausted
- **WHEN** reconciliation returns a reliable miss
- **THEN** the effector SHALL publish one final `failed` result with class `permanent` and code `write_not_confirmed` under `EFC-18`

### Requirement: EFC-11 — Idempotent execution and external identities

An effector SHALL be safe to execute the same command, or a later command for the same external effect, again after a crash before `done.<cmd_id>` was created or after the caller timed out. When `args` carry an external identity of the effect (an object name such as an attachment file name, or a marker such as a comment marker line), the effector SHALL validate it against the operation's documented format and SHALL use it as the identity of the effect; it SHALL use `effect_key` to derive an identity only for operations whose `args` carry none. Callers SHALL supply such identities from semantic values that do not change when a slot above them is re-armed. `cmd_id` SHALL be used only for `done` and `sent` records, message ids and result matching. The detection mechanism (existence checks, author filters, marker rules) SHALL be specified by each effector operation.

#### Scenario: Re-armed attach after timeout

- **GIVEN** attach command C1 with file name `aegis-0123456789abcdef-latency.png` timed out at the caller after the upload succeeded, and the slot was re-armed as command C2 with the same arguments
- **WHEN** C2 is executed
- **THEN** the effector SHALL find the existing attachment and finish C2 `ok` without a second upload

#### Scenario: Re-arm two levels up does not duplicate the attachment

- **GIVEN** root `enrich` re-armed its slot calling module `context_alert` after a timeout, so the new `context_alert` child has a new pid and its attach command C3 has a different `effect_key` than the earlier command C1, and both carry file name `aegis-0123456789abcdef-latency.png` derived from the same ticket, sequence, item and window
- **WHEN** C3 is executed after C1 uploaded the file
- **THEN** the effector SHALL find the existing attachment by that name and finish C3 `ok` without a second upload

#### Scenario: Crash after external write

- **GIVEN** an attach effector uploaded the file and crashed before writing `done.C`
- **WHEN** command C is redelivered
- **THEN** the effector SHALL detect the existing effect by the caller-supplied identity and finish `ok` without a second upload

### Requirement: EFC-12 — Blob references

Binary outputs and inputs SHALL be passed by reference `{"blob":{"bucket":"aegis_blobs","name":<object name>,"size":<int>,"sha256":<hex>,"content_type":<text>}}` to Object Store `aegis_blobs`. The producing effector SHALL choose the object name inside `aegis_blobs`; content-addressed names that let a later command reuse an object are allowed. A consumer of a reference SHALL verify size and digest and SHALL fail with class `invalid` on mismatch or absence. An object SHALL NOT exceed 5 MiB.

#### Scenario: Blob was removed

- **GIVEN** blob `render/ab12….png` was removed from `aegis_blobs`
- **WHEN** an attach command references it
- **THEN** the effector SHALL finish `failed` with class `invalid`

### Requirement: EFC-13 — Argument validation

Change: validation uses the operation's `args_schema` from the manifest; the caller already validated at commit (`REG-9`) and the effector validates again against its own schema.

An effector SHALL validate `args` against the `args_schema` of its own manifest before any external request and, when `cmd_id` and `reply_to` are decodable, SHALL finish an invalid command with status `failed`, class `invalid`, code `args_schema`, without retry, under `EFC-6` and `EFC-9`. An envelope that cannot be decoded or lacks `cmd_id` or `reply_to` SHALL be terminated without a result, published to `aegis.dlq.<target>.<op>` with message id `dlq:seq:<stream sequence>` and logged ERROR `command rejected`. A command whose `caller.depth` exceeds 4 SHALL finish with class `invalid`, code `depth_exceeded`. An instance SHALL fetch only from the consumers of operations its own manifest lists, so that during a mixed-version rollout a new operation is executed only by instances that support it.

#### Scenario: Old instance and a new operation

- **GIVEN** instance v2.0.3 does not list `link_issues` while v2.1.0 does
- **WHEN** a `link_issues` command is pending
- **THEN** only the v2.1.0 instance SHALL fetch it from `eff-youtrack-link_issues`

#### Scenario: Not JSON

- **WHEN** a non-JSON payload arrives on `aegis.cmd.metrics.query`
- **THEN** it SHALL be terminated and dead-lettered without a result

### Requirement: EFC-14 — Effector outcome records

An effector SHALL log INFO `effect done` with `target`, `op`, `cmd_id`, `status`, `attempts` and `duration_ms`, WARN `effect retry` with `cmd_id`, `attempt`, `class`, `code` and `delay_ms`, and ERROR `effect dead-lettered` with `cmd_id`, `class` and `code`, only when `EFC-9` publishes a dead letter.

#### Scenario: Retry is logged

- **GIVEN** command C at attempt 1 of 5
- **WHEN** the attempt fails transiently and is delayed
- **THEN** one WARN `effect retry` record SHALL be emitted without arguments or credentials

### Requirement: EFC-15 — Startup registration of settings-derived tables

Change: hosts hand registrations to effectors through the catalog instead of an in-process call; a type starts only after a live instance of the target accepted the registration revision.

A process definition that declares `settings` MAY declare `registrations` (`{target, entries}`, `entries` a CEL expression over `settings` returning a map from local id `[a-z0-9_.-]{1,64}` to an entry). After validating settings, a host SHALL write `reg.<target>.<process type>` in `aegis_catalog` as `{"type","settings_revision","entries"}` with every id prefixed `<process type>.`, by revision-conditioned update when the content differs. Every effector instance of `<target>` SHALL load all `reg.<target>.*` keys at start and on every change, validate them under its documented grammar (`PRIM-24` for query templates), and report in its heartbeat `registrations: {<process type>: {"settings_revision", "status": "accepted"|"rejected", "path"}}`. The reports that decide are those of live instances whose `version` equals `manifest.<target>`: the host SHALL start fetching from the type's consumer only after at least one of them reports `accepted` for its `settings_revision`, and any `rejected` among them SHALL disable the type under `EFR-22`; reports of other versions SHALL be logged only. On acceptance the effector SHALL atomically replace the complete table for that revision, including when a record with the same revision is written again. A rejection SHALL remove the rejected revision from the served tables. Query template retention is defined in `PRIM-24`. Commands SHALL refer to entries by full id.

#### Scenario: Query templates registered across processes

- **GIVEN** a host with `enrich` settings revision s1 wrote `reg.metrics.enrich`
- **WHEN** a metrics effector instance reports `accepted` for s1
- **THEN** the host SHALL start `proc-enrich`

#### Scenario: Template rejected

- **WHEN** the metrics effector reports `rejected` for `reg.metrics.enrich` with path `entries.pilot.latency-p99.template`
- **THEN** the host SHALL disable `enrich` with ERROR `process settings rejected` naming that path

#### Scenario: Old instance disagrees during a rollout

- **GIVEN** `manifest.metrics` is 1.4.0, an instance of 1.4.0 reports `accepted` and an instance of 1.3.0 reports `rejected` for s1
- **WHEN** the host evaluates the reports
- **THEN** it SHALL start `enrich` and log the 1.3.0 rejection

### Requirement: EFC-16 — Effector process lifecycle

An effector SHALL be a separate process serving exactly one target, started by its own Deployment; adding a target or instances SHALL require no change to ingress or hosts. On start it SHALL load its own configuration and credentials, validate its manifest (`REG-3`), create or update its consumers (`EFC-5`), then update the catalog (`REG-4`), so that a target is never `unavailable` in the catalog without its consumers, load registrations (`EFC-15`), heartbeat (`REG-5`) and only then fetch. Startup SHALL fail if the first pull is not established within five seconds. On termination it SHALL stop fetching and allow in-flight attempts up to their attempt budget, then cancel remaining attempts. If the role stop context has expired, cancelled attempts and registry deletion SHALL each receive a separate settlement grace of up to ten seconds before NATS closes (`IF-21`). An effector MAY be written in any language if it follows `EFC-1`…`EFC-18` and `REG-1`…`REG-5`.

#### Scenario: New effector on the fly

- **GIVEN** no YouTrack effector exists and process `ticket` declares target `youtrack.create_issue`, so it is blocked
- **WHEN** a YouTrack effector Deployment starts
- **THEN** `ticket` SHALL start on every host within one heartbeat and nothing else SHALL be restarted

### Requirement: EFC-17 — Waiting signal envelope

An effector that decides to tell a caller that a command waits (when: `RLM-8`) SHALL publish on `aegis.wait.<caller type>` (the `caller.type` of the command) one JSON object of at most 4 KiB with message id `wait:<cmd_id>:<seq>`. The frame, owned by this requirement, SHALL be exactly `v` (1), `kind` (`"waiting"`), `cmd_id`, `corr`, `target`, `op` and `caller` (copied from the command, `EFC-2`), `seq` (a positive integer strictly increasing per `cmd_id` across deliveries and instances; its derivation and bound are the effector's, `RLM-9`) and `at` (RFC 3339 UTC with milliseconds, the emission time). The content fields are defined by the rate-limit capability (`RLM-9`): `reason`, `limiter_keys`, `expected_start`, `wait_ms`, `deferrals`, `queued_ahead`, `rate`, `not_after` and `effect_key`; a receiver SHALL ignore any other member. A waiting signal SHALL NOT be a result: it SHALL NOT create `done.<cmd_id>`, SHALL NOT be stored in `aegis_effects` (the effector's own `defer.<cmd_id>` bookkeeping of `RLM-6` excepted), SHALL NOT end the command, SHALL NOT close or change the status of the caller's slot and SHALL NOT move the slot deadline or the command's `not_after`. It SHALL NOT be published for a command whose `sent.<cmd_id>` or `done.<cmd_id>` exists.

#### Scenario: Waiting then result

- **GIVEN** an effector published a waiting signal for C with `seq` 2 on `aegis.wait.ticket`
- **WHEN** C later succeeds
- **THEN** the result SHALL be published on `aegis.res.ticket` and SHALL complete the slot regardless of the waiting signal

#### Scenario: No waiting signal after the write was sent

- **GIVEN** `sent.C` exists for write command C and the delivery waits for the reconcile grace of `EFC-6`
- **WHEN** the effector evaluates whether to signal
- **THEN** it SHALL NOT publish a waiting signal for C

#### Scenario: Frame and content

- **WHEN** the YouTrack effector defers command C for the issue limiter
- **THEN** the signal SHALL carry the frame members `v`, `kind`, `cmd_id`, `corr`, `target`, `op`, `caller`, `seq`, `at` and the content members of `RLM-9`, and SHALL carry no `retry_at` or `queue_depth`

### Requirement: EFC-18 — Effector-owned eventual outcome of a write

For every write command it accepts (class `write_idempotent` or `write_nonidempotent`), the effector SHALL own the eventual outcome: the caller SHALL publish the command and SHALL NOT reconcile, list, search or repeat the write itself; the effector SHALL check the external system after the operation's verified lag, SHALL repeat the write with the same marker or identity only on a reliable "not found" (`PRIM-17`, `YTE-22`), and SHALL publish exactly one final result on `reply_to`. The final result SHALL be `ok`, a definite rejection or validation failure, `expired` for a command not sent before `not_after` (`EFC-10`), or `failed` `permanent` `write_not_confirmed` after the repeat budget; an effector SHALL NOT publish class `uncertain`. If exhausted delivery prevents the effector from reaching its own outcome, the advisory bridge is a separate producer of the terminal `exhausted` result under `SCH-6` and `EFC-9`, subject to their authoritative `done` rule. Waiting signals (`EFC-17`) are not results. A caller that wants another attempt after a final failure SHALL issue a new command; a manual lever such as the `recreate` command of the ticketing module is a new command that re-arms creation with the same marker, searched first (owner Q-2941), never a release of an earlier one.

#### Scenario: Caller forgets the write

- **GIVEN** the ticket module published `youtrack.comment` C and the post answer was lost
- **WHEN** the effector reconciles, finds nothing, repeats and then finds the comment
- **THEN** the ticket module SHALL receive one result `ok` for C and SHALL have sent no list, search or second command

#### Scenario: No uncertain result

- **GIVEN** any write operation of this change
- **WHEN** its outcome cannot be confirmed after the repeat budget
- **THEN** the result SHALL be `failed` `permanent` `write_not_confirmed`, not class `uncertain`

### Requirement: EFC-19 — Recheck request

Every effector that owns write operations SHALL consume `aegis.effect.recheck.<target>` for its own target through one durable consumer `eff-<target>-recheck` shared by all instances of the target (settings of `EFC-5` with `MaxAckPending` 1…256 from the manifest and `MaxDeliver` of a read). The message SHALL be `{v: 1, kind: "recheck", target, cmd_id, by, at}` with message id `recheck:<cmd_id>` (IF-7), published by reconciliation in mode `force` for a `sent_no_done` finding (`RCN-14`). On delivery the effector SHALL read `done.<cmd_id>`; when present the recheck SHALL be acknowledged as a no-op. Otherwise it SHALL read `sent.<cmd_id>`; when absent (unknown cmd_id) the recheck SHALL be acknowledged as a no-op. Otherwise it SHALL run the marker reconciliation of `PRIM-17` for that command (the same lag, search and repeat-on-reliable-miss rules, under the same locks and limiter keys), and SHALL publish the single final result on the `reply_to` stored in `sent.<cmd_id>` only if `done.<cmd_id>` has not been written meanwhile, writing `done.<cmd_id>` first (`EFC-6`, `EFC-18`). A recheck SHALL never produce a second final result for a command.

#### Scenario: Recheck of a stuck comment write

- **GIVEN** `sent.c7` for `youtrack.comment` exists without `done.c7` and the comment with its marker exists in YouTrack
- **WHEN** `aegis.effect.recheck.youtrack {cmd_id: c7}` is delivered to `eff-youtrack-recheck`
- **THEN** the effector SHALL find the comment by its marker, write `done.c7` and publish one result `ok` on the stored `reply_to`, without a new comment

#### Scenario: Recheck of a finished or unknown command

- **GIVEN** `done.c8` exists, and no `sent.c9` or `done.c9` exists
- **WHEN** rechecks for `c8` and `c9` are delivered
- **THEN** both SHALL be acknowledged with no upstream call and no result published
