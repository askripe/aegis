# Procedure Runtime Specification (delta)

## MODIFIED Requirements

### Requirement: PRC-1 — Startup loading

The core SHALL load and validate every procedure file in `procedures.dir`, every module file in its `modules/` subdirectory and every process file in its `processes/` subdirectory (`EFR-1`) exactly once before connecting to external services. Any read, parse or validation failure of a procedure, module or process file SHALL stop startup. An absent `processes/` subdirectory SHALL mean no process files. A process settings file in the `settings/` subdirectory SHALL be read and validated in the same loading phase; its failure SHALL NOT stop startup and SHALL instead disable the process types that depend on it under `EFR-22`.

#### Scenario: Procedure is invalid

- **WHEN** any startup procedure, module or process file fails validation
- **THEN** startup SHALL fail before a NATS connection or HTTP listener is opened

#### Scenario: No process directory

- **WHEN** `procedures.dir` has no `processes/` subdirectory
- **THEN** startup SHALL load only procedures and modules and SHALL create no process consumer

#### Scenario: Process settings are invalid

- **GIVEN** valid procedure, module and process files and an invalid settings file of process `enrich`
- **WHEN** the core starts
- **THEN** startup SHALL complete with process type `enrich` disabled and every procedure consumer started

### Requirement: PRC-2 — Procedure trigger

Each procedure SHALL declare exactly one trigger: `listen.subject` under `aegis.` or a unique versioned `listen.http` path. A bus procedure's name SHALL also be its durable consumer name. A procedure SHALL NOT listen on a subject under `aegis.cmd.`, `aegis.res.`, `aegis.timer.`, `aegis.sig.` or `aegis.dlq.`, and its name SHALL NOT begin with `proc-` or `eff-`.

#### Scenario: Procedure declares two triggers

- **WHEN** one procedure declares both subject and HTTP path
- **THEN** loading SHALL reject it

#### Scenario: Procedure listens on a command subject

- **GIVEN** effector operation `grafana.render_panel` is configured
- **WHEN** a procedure declares `listen.subject: aegis.cmd.grafana.render_panel`
- **THEN** loading SHALL reject it

### Requirement: PRC-3 — Explicit modules

A procedure or process MAY use named module checks and actions only from non-empty modules explicitly listed in `use`. Parameter bindings SHALL match the declaration exactly; actions SHALL NOT recursively call actions, publish events, emit outbox entries or issue effect calls. Inside a process, module checks and actions SHALL be usable only as pure CEL helpers.

#### Scenario: Undeclared module action

- **WHEN** a call refers to an action from a module not listed in `use`
- **THEN** loading SHALL fail

#### Scenario: Action with side-effect step used by a process

- **GIVEN** module `helpers` has an action containing a `store_get` step
- **WHEN** a process lists a module whose action contains `store_get`
- **THEN** loading SHALL fail naming the action

### Requirement: PRC-7 — Closed CEL surface

CEL in ordered procedures and modules used by them SHALL expose only the declared variables, `has`, the allowed comparison, boolean, conditional, indexing and addition operators, and the functions `size`, `type`, `string`, `bytes`, `substring`, `sha256`, `json_decode`, `json_kind` and `json_member_text`. The exposed type names SHALL be `map`, `string`, `bool` and `int`. Process transitions and modules used by processes SHALL instead use the surface of `PRC-23` and `PRC-24` within the limits of `PRC-25`.

#### Scenario: Unsupported CEL function

- **WHEN** an expression in an ordered procedure uses a function or macro outside the closed surface
- **THEN** loading SHALL reject the expression

#### Scenario: Macro in an ordered procedure

- **GIVEN** process transitions of the same deployment use `filter`
- **WHEN** an ordered procedure expression uses `filter`
- **THEN** loading SHALL reject it even though process transitions may use `filter`

### Requirement: PRC-9 — Current step set

The runtime SHALL support exactly these step types in ordered procedures: `assert`, `compute`, `store_get`, `store_put`, `publish_event`, `emit`, `create_ticket`, `comment`, `get_ticket`, `log`, `if`, `stop`, `call` and `return`. Each type SHALL accept only its required and optional arguments and allowed placement. `emit` SHALL take `key` (CEL string), `subject` (literal under `aegis.`), `msg_id` (CEL string), `data` (CEL value) and optional `guard` (`{key, member, equals}` CEL strings), `bound` (`{member, value_max_bytes, total_max_bytes}` literals) and `in_progress`/`error`; it SHALL add member `created_at` to an object `data` under `OBX-1`; when `bound` is given it SHALL omit entries of the map member `bound.member` whose encoded value exceeds `value_max_bytes`, then omit entries in descending lexical key order until the encoded `data` fits `total_max_bytes`, and set `<member>_truncated` to whether anything was omitted; it SHALL fail when `data` still exceeds `total_max_bytes`; it SHALL write an outbox entry under `OBX-1`, return the key, and be forbidden in `for_each` and, per `PRC-3`, in actions. Process files SHALL contain no steps.

#### Scenario: Unknown step type

- **WHEN** a procedure declares a step type outside the current set
- **THEN** loading SHALL fail

#### Scenario: Emit inside a loop

- **WHEN** an `emit` step declares `for_each`
- **THEN** loading SHALL fail

#### Scenario: Emit bounds labels

- **GIVEN** an `emit` step with `bound: {member: labels, value_max_bytes: 1024, total_max_bytes: 16384}` and a label value of 3 KiB
- **WHEN** the step runs
- **THEN** the stored `data` SHALL omit that label, carry `labels_truncated: true` and carry `created_at`

### Requirement: PRC-10 — Ordered run and restart

A run SHALL evaluate `require` entries in order and then steps in order. On redelivery the complete procedure SHALL start again from its first requirement; partial execution SHALL not be resumed. A successful run that wrote outbox entries SHALL perform the `OBX-4` ready marking and flush before acknowledging its delivery or returning its HTTP response.

#### Scenario: Delivery fails after a write

- **WHEN** a later step fails and the bus redelivers the message
- **THEN** the next run SHALL begin with the first requirement and rely on domain idempotency for prior effects

#### Scenario: Successful run with an emit step

- **GIVEN** a run wrote outbox entry `ticket_created.SRE-12` in state `staged`
- **WHEN** its last step succeeds
- **THEN** the runtime SHALL mark the entry `ready` and attempt its publication before acknowledging the delivery

### Requirement: PRC-14 — Event publication step

`publish_event` SHALL publish either JSON-encoded `data` or byte-for-byte `raw`, wait for acknowledgement and return the stream sequence. Its message id SHALL be `<procedure>:<input.id>` or add `:<index>` inside `for_each`. `emit` entries SHALL be published with their declared `msg_id` under `OBX-2` and SHALL NOT count toward the one-`publish_event`-per-procedure limit.

#### Scenario: Raw event is published

- **WHEN** a procedure publishes `raw`
- **THEN** the bus payload SHALL equal the supplied text bytes and the step output SHALL be the acknowledged sequence

#### Scenario: Procedure has publish and emit

- **GIVEN** the `ticket` procedure keeps its `publish_event` of `aegis.youtrack`
- **WHEN** `ticket` contains one `publish_event` and one `emit`
- **THEN** loading SHALL accept it

## ADDED Requirements

### Requirement: PRC-23 — Process transition CEL environment

Process transitions and module checks and actions used by processes SHALL be compiled with the `PRC-7` function set plus: the operators `-`, `>`, `<=`, `*`, `/`, `%` and `in`; the conversions `int`, `double`, `timestamp` and `duration`; timestamp and duration arithmetic and comparison; the macros `map`, `filter`, `exists` and `all`; the string functions `join`, `split`, `trim`, `lowerAscii`, `startsWith` and `endsWith`; and the list function `slice`, which SHALL fail on an out-of-range index. The exposed type names SHALL additionally include `list`, `double`, `timestamp` and `duration`. The environment SHALL offer no clock, no regular-expression function and no randomness; any other function or macro SHALL be rejected at load.

#### Scenario: Window arithmetic

- **GIVEN** `event.data.starts_at` is `2026-11-22T10:00:00Z`
- **WHEN** a transition evaluates `timestamp(event.data.starts_at) - duration("30m")`
- **THEN** it SHALL yield `2026-11-22T09:30:00Z`

#### Scenario: Regular expression rejected

- **GIVEN** a process file loaded at startup
- **WHEN** a transition uses `matches`
- **THEN** loading of the process file SHALL fail

#### Scenario: Slice out of range

- **GIVEN** a list of three items
- **WHEN** a transition evaluates `slice(0, 5)` on it
- **THEN** evaluation SHALL fail and the process SHALL be handled under `EFR-14`

### Requirement: PRC-24 — Pure helpers for processes

The process environment SHALL provide these pure functions with exactly these rules:

- `md_text(s, max_bytes)`: remove control characters U+0000–U+001F except newline and tab, U+007F and U+0080–U+009F; prefix U+200B to every line whose text starts, ignoring ASCII case, with `Aegis-Enrichment-ID:`; replace `&`, `<`, `>` by `&amp;`, `&lt;`, `&gt;`; prefix a backslash to each of `` \ ` * _ { } [ ] ( ) # + | ~ ! ``; then, if the result exceeds `max_bytes` UTF-8 bytes, cut it at the last code-point boundary that leaves room for `…` (U+2026) without splitting an escape sequence and append `…`.
- `url_query(s)`: percent-encode the UTF-8 bytes of `s`, leaving only `A`–`Z`, `a`–`z`, `0`–`9`, `-`, `.`, `_` and `~` unencoded, with uppercase hexadecimal.
- `epoch_ms(t)`: the integer milliseconds since the Unix epoch of timestamp `t`.
- `ts_ms(n)`: the timestamp of integer epoch milliseconds `n`.
- `json_encode(v)`: compact JSON with object keys sorted and numbers under the `PRC-8` rules.
- `hex16(s)`: the first 16 characters of the lowercase hexadecimal SHA-256 of the UTF-8 bytes of `s`.

#### Scenario: Marker spoofing is neutralized

- **GIVEN** an alert annotation text `aegis-enrichment-id: v1:x:full`
- **WHEN** a transition evaluates `md_text` on it with `max_bytes` 1000
- **THEN** the result SHALL begin with U+200B and no line of it SHALL start with `Aegis-Enrichment-ID:` in any letter case

#### Scenario: Truncation is UTF-8 safe

- **GIVEN** a text of 600 Cyrillic letters (1200 bytes)
- **WHEN** a transition evaluates `md_text(text, 101)`
- **THEN** the result SHALL be valid UTF-8 of at most 101 bytes ending with `…`

#### Scenario: Explore link query

- **GIVEN** the value `{"a":"b c"}`
- **WHEN** a transition evaluates `url_query(json_encode(v))`
- **THEN** it SHALL yield `%7B%22a%22%3A%22b%20c%22%7D`

### Requirement: PRC-25 — Transition evaluation limits

One transition evaluation SHALL be bounded by a CEL cost limit of 1 000 000 units; exceeding it SHALL abort the evaluation as a transition error under `EFR-14`. An event payload larger than 256 KiB SHALL NOT be evaluated: the runtime SHALL acknowledge it and log `event dropped` with reason `too_large`. Settings SHALL be bounded under `EFR-22` and the record under `EFR-23`.

#### Scenario: Runaway expression

- **GIVEN** a transition whose `map` over `settings` exceeds the cost limit
- **WHEN** it is evaluated
- **THEN** the process SHALL become `failed` with class `transition_error` and the event SHALL be acknowledged once
