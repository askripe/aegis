# effector-contract Specification

## Purpose

Define the uniform command and result contract between callers and callees (primitive effectors and process modules), and how effectors decide, retry, record and dead-letter each command.

## ADDED Requirements

### Requirement: EFC-1 — Command subjects

A command SHALL be published on `aegis.cmd.<target>.<op>` in the event stream named by `nats.stream`, where `<target>` and `<op>` match `[a-z][a-z0-9_]{0,30}`; target `proc` SHALL address process modules (`EFR-15`). The message id SHALL be `cmd:<cmd_id>`.

#### Scenario: Render command

- **GIVEN** process `enrich` declares target `grafana.render_panel` and that operation is configured
- **WHEN** a transition calls `grafana.render_panel`
- **THEN** the command SHALL be published on `aegis.cmd.grafana.render_panel` with message id `cmd:<cmd_id>`

### Requirement: EFC-2 — Command envelope

A command SHALL be one JSON object of at most 256 KiB with exactly `v` (1), `kind` (`command`), `cmd_id`, `effect_key` (`EFR-11`), `corr`, `target`, `op`, `caller` (`{type, pid, slot, gen, depth}`, where `depth` is the depth of this call: the caller's own depth plus one, so that a root process's calls carry depth 1), `reply_to` (`aegis.res.<caller type>`), `args` (object, at most 64 KiB encoded), `issued_at`, `not_after` (RFC 3339 UTC with milliseconds) and `retry` (`{max_attempts, backoff, backoff_max}`). Callee-specific content SHALL appear only in `args`. Credentials and binary content SHALL NOT appear in `args`.

#### Scenario: Oversized arguments

- **GIVEN** a transition whose call `args` encode to more than 64 KiB
- **WHEN** the transition is applied
- **THEN** the call SHALL be a transition error and no command SHALL be published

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

Each effector operation SHALL consume through durable `eff-<target>-<op>` filtering `aegis.cmd.<target>.<op>`, with explicit acknowledgement, deliver-new on first creation, no server-side `BackOff` list, `MaxAckPending` equal to its configured concurrency (1…32), `AckWait` equal to its configured attempt timeout plus 10 s, and `MaxDeliver` equal to its configured `max_attempts` plus 2; the two extra deliveries carry, for a write whose `sent.<cmd_id>` exists, the reconcile-grace negative acknowledgement and the reconciliation of `EFC-6`, which do not count against `max_attempts`; a command whose deliveries are all used up, for example by a crash loop, is finished by the `SCH-6` path. The configured attempt timeout SHALL cover the whole work of one delivery of the operation, including paged reads and the result publication. An effector SHALL fetch only as many deliveries as it has free execution slots. During an attempt the effector SHALL send `InProgress` (`IF-13`) every `AckWait`/3 and SHALL cancel the attempt when the attempt timeout elapses, classing it `timeout`, so that no attempt outlives its delivery.

#### Scenario: Effector configured with concurrency 2

- **GIVEN** `effectors.grafana.render_panel` with concurrency 2 and attempt timeout 30 s
- **WHEN** the core creates consumer `eff-grafana-render_panel`
- **THEN** it SHALL use `MaxAckPending` 2, `AckWait` 40 s and no `BackOff` list

#### Scenario: All execution slots busy

- **GIVEN** an effector with concurrency 2 running two attempts
- **WHEN** further commands are pending
- **THEN** it SHALL NOT fetch them until a slot is free

### Requirement: EFC-6 — Effect-done record and pre-write marker

The final outcome of a command SHALL be recorded by `Create` of `done.<cmd_id>` in KV bucket `aegis_effects` holding the complete result envelope. If `Create` reports `ErrExists`, the stored record SHALL be authoritative and the effector SHALL publish that stored result instead of its own. An effector operation that writes to an external system MAY, before sending a write, `Create` the marker `sent.<cmd_id>` in `aegis_effects`. A write SHALL be sent only on a delivery whose count does not exceed the effective `max_attempts` (`EFC-8`). A delivery that finds `sent.<cmd_id>` and no `done.<cmd_id>` SHALL NOT send the write again; whatever its delivery count, it SHALL first wait at least the operation's documented reconcile grace since the marker was created, by negatively acknowledging with a delay ending no earlier than the end of that grace, and it SHALL then decide the outcome only by the operation's documented reconciliation (listing), finishing `ok` when the effect is found and with status `failed`, class `uncertain` and code `unreconciled` when it cannot be confirmed. The grace SHALL always be honoured, also on the last delivery and after `not_after`. Deliveries that find `sent.<cmd_id>` SHALL NOT count against `max_attempts`: they use the two deliveries that `MaxDeliver` allows beyond it (`EFC-5`); a reconciliation whose listing fails transiently SHALL negatively acknowledge while the delivery count is below `MaxDeliver` and SHALL finish `uncertain` `unreconciled` on the last delivery. `sent.<cmd_id>` SHALL otherwise be create-only: it MAY be deleted, by revision-conditioned delete (`STR-2`), only by the attempt that created it and only after the upstream definitely rejected the write (HTTP 429, 401, 403 or another definite 4xx); if that delete fails, the delivery SHALL be handled as one that finds `sent.<cmd_id>`.

#### Scenario: Bridge decided first

- **GIVEN** the advisory bridge created `done.C` with `exhausted`
- **WHEN** a late attempt of command C succeeds and tries to create `done.C`
- **THEN** the effector SHALL publish the stored `exhausted` result

#### Scenario: Redelivery after a sent write

- **GIVEN** `sent.C` exists and `done.C` does not
- **WHEN** command C is delivered again and reconciliation does not find the effect
- **THEN** the effector SHALL NOT send the write and SHALL finish C with class `uncertain`, code `unreconciled`

#### Scenario: Reconcile grace before listing

- **GIVEN** an operation with a documented reconcile grace of 30 s, `sent.C` created 2 s ago, no `done.C`, and delivery 2 of 5
- **WHEN** command C is delivered
- **THEN** the effector SHALL NOT list or send and SHALL negatively acknowledge C with a delay of at least 28 s

#### Scenario: Grace honoured on the last attempt

- **GIVEN** an operation with reconcile grace 30 s and effective `max_attempts` 5, delivery 5 sent the write, created `sent.C` and lost the answer
- **WHEN** delivery 6 of C finds `sent.C` 1 s after it was created
- **THEN** the effector SHALL negatively acknowledge with a delay of at least 29 s, and delivery 7 SHALL reconcile by listing without sending

#### Scenario: Rate-limited write removes its marker

- **GIVEN** an attempt created `sent.C` and the upstream answered the write with HTTP 429
- **WHEN** the attempt handles the answer
- **THEN** it SHALL delete `sent.C` by its revision and negatively acknowledge as `transient` `rate_limited`, and no other delivery SHALL delete `sent.C`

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

An effector SHALL NOT start an attempt after the command's `not_after`; it SHALL finish the command with status `expired` and class `expired` under `EFC-9`. A delivery that finds `sent.<cmd_id>` SHALL reconcile under `EFC-6`, including its reconcile grace, even after `not_after`, and SHALL NOT finish `expired` for that reason; a reconciliation that only lists and sends no write is not an attempt under this requirement.

#### Scenario: Command waited in backlog

- **GIVEN** command C with `not_after` t
- **WHEN** C is first delivered after t
- **THEN** the effector SHALL make no external request and SHALL publish an `expired` result

#### Scenario: Lost write answer reconciled after the deadline

- **GIVEN** `sent.C` exists, `done.C` does not, and C is redelivered after its `not_after` and after the reconcile grace
- **WHEN** the effector handles the delivery
- **THEN** it SHALL list, finish `ok` with the found effect or `uncertain` `unreconciled` if absent, and SHALL NOT finish `expired`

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

An effector SHALL validate the envelope and `args` against its operation schema before any external request. When `cmd_id` and `reply_to` are decodable it SHALL finish an invalid command with status `failed` and class `invalid` under `EFC-6` and `EFC-9`. An envelope that cannot be decoded or lacks `cmd_id` or `reply_to` SHALL be terminated without a result, published to `aegis.dlq.<target>.<op>` with message id `dlq:seq:<stream sequence>` and logged ERROR `command rejected`.

#### Scenario: Readable command with bad arguments

- **GIVEN** command C on `aegis.cmd.metrics.query` has `cmd_id` and `reply_to` but no `template_id` argument
- **WHEN** C is delivered
- **THEN** the effector SHALL publish a `failed` result with class `invalid` and one dead letter

#### Scenario: Not JSON

- **GIVEN** effector operation `metrics.query` is configured
- **WHEN** a non-JSON payload arrives on `aegis.cmd.metrics.query`
- **THEN** it SHALL be terminated and dead-lettered without a result

### Requirement: EFC-14 — Effector outcome records

An effector SHALL log INFO `effect done` with `target`, `op`, `cmd_id`, `status`, `attempts` and `duration_ms`, WARN `effect retry` with `cmd_id`, `attempt`, `class`, `code` and `delay_ms`, and ERROR `effect dead-lettered` with `cmd_id`, `class` and `code`, only when `EFC-9` publishes a dead letter.

#### Scenario: Retry is logged

- **GIVEN** command C at attempt 1 of 5
- **WHEN** the attempt fails transiently and is delayed
- **THEN** one WARN `effect retry` record SHALL be emitted without arguments or credentials

### Requirement: EFC-15 — Startup registration of settings-derived tables

A process definition that declares `settings` MAY declare `registrations`, a list of `{target, entries}` where `target` is a configured effector target (the first token of its operations) and `entries` is a CEL expression over `settings` returning a map from local id (`[a-z0-9_.-]{1,64}`) to an entry object. At startup, after the settings are validated under `EFR-22` and before any consumer starts, the core SHALL evaluate each `entries` expression, prefix every id with `<process type>.`, and hand the entries to the registration function of that effector target, which validates them under its own documented grammar; for query templates that grammar and the id format `<process type>.<profile>.<item id>` are those of `PRIM-24`. Settings-load expansions such as `${profile.*}` SHALL be resolved before registration, so that every registered template text contains only `PRIM-24` placeholders. A rejected entry SHALL make the settings of that process type invalid under `EFR-22`. Commands SHALL refer to registered entries by their full id; registrations SHALL NOT change while the core runs.

#### Scenario: Query templates registered

- **GIVEN** process `enrich` declares a registration for target `metrics` whose entries yield id `pilot.latency-p99`
- **WHEN** the core starts with valid settings
- **THEN** the `metrics` effector SHALL hold entry `enrich.pilot.latency-p99` before consumer `proc-enrich` starts

#### Scenario: Template rejected

- **GIVEN** a registration entry whose template uses placeholder `{{matchers}}`, which the `PRIM-24` grammar does not allow
- **WHEN** the core starts
- **THEN** process type `enrich` SHALL be disabled with `process settings rejected` and the core SHALL continue startup
