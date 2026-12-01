# Procedure Runtime Specification

## Purpose

Define the current procedure/module language, CEL surface and generic execution semantics used by the four active procedures.

## Requirements

### Requirement: PRC-1 — Startup loading

Change (enrichment version): loading happens in each host; HTTP-triggered procedure files are skipped (`PRC-18`); target resolution is no longer a load failure (`REG-8`).

Each host SHALL load and validate every procedure file in `procedures.dir`, every module file in `modules/` and every process file in `processes/` exactly once before connecting to NATS. Any read, parse or validation failure SHALL stop that host's startup. A file identified as a procedure with an HTTP trigger SHALL be skipped with WARN `procedure retired` naming the file (`PRC-18`). The host SHALL skip it before validating the procedure body. Unknown call targets SHALL be handled under `REG-8`, not as load failures. Loaded files SHALL NOT be re-read while the host runs; a changed file takes effect by a rolling restart (`HST-4`). In shadow mode the loaded subjects are rewritten by the host (`HST-9`), not by the files.

#### Scenario: HTTP-triggered procedure left in the directory

- **GIVEN** `procedures/now/youtrack.yaml` declares an HTTP trigger
- **WHEN** a host starts
- **THEN** the host SHALL log WARN `procedure retired` naming the file, SHALL NOT load it and SHALL continue startup

#### Scenario: Procedure is invalid

- **WHEN** any file within the host's supported procedure, module or process set fails validation
- **THEN** that host's startup SHALL fail before it connects to NATS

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

### Requirement: PRC-4 — Closed validated format

Procedure, module, check, action and step objects SHALL accept only their defined fields and values. Unknown fields, invalid identifiers, duplicate names/paths, empty mandatory lists and invalid step placement SHALL be load errors.

#### Scenario: Unknown step field

- **WHEN** a step contains a field not defined for its type
- **THEN** loading SHALL reject the file and identify the invalid step

### Requirement: PRC-5 — Lexical execution scopes

A procedure expression SHALL see `input` and earlier step outputs. An action or named check SHALL see only its declared `params` and its own allowed outputs. A loop SHALL additionally expose `item` and zero-based `index`; an error-text expression MAY expose `cause`. A skipped or non-executed branch output SHALL be `null` when referenced later.

#### Scenario: Action reads caller output

- **WHEN** an action expression attempts to read a caller procedure's step name
- **THEN** loading SHALL reject the undeclared name

### Requirement: PRC-6 — Input values

For a bus run, `input.id` SHALL be the decimal stream sequence; for an HTTP run it SHALL be a 26-character ULID. `input.raw` SHALL be the received bytes interpreted as text. `input.data` SHALL be the decoded JSON value using integer values where representable as integers and floating values otherwise; duplicate object keys SHALL keep the last value.

#### Scenario: Bus JSON is decoded

- **WHEN** a bus message with sequence 7 contains valid JSON
- **THEN** the procedure SHALL receive `input.id == "7"`, the decoded `input.data` and the original text in `input.raw`

### Requirement: PRC-7 — Closed CEL surface

CEL in ordered procedures and modules used by them SHALL expose only the declared variables, `has`, the allowed comparison, boolean, conditional, indexing and addition operators, and the functions `size`, `type`, `string`, `bytes`, `substring`, `sha256`, `json_decode`, `json_kind` and `json_member_text`. The exposed type names SHALL be `map`, `string`, `bool` and `int`. Process transitions and modules used by processes SHALL instead use the surface of `PRC-23` and `PRC-24` within the limits of `PRC-25`.

#### Scenario: Unsupported CEL function

- **WHEN** an expression in an ordered procedure uses a function or macro outside the closed surface
- **THEN** loading SHALL reject the expression

#### Scenario: Macro in an ordered procedure

- **GIVEN** process transitions of the same deployment use `filter`
- **WHEN** an ordered procedure expression uses `filter`
- **THEN** loading SHALL reject it even though process transitions may use `filter`

### Requirement: PRC-8 — CEL and JSON evaluation

CEL SHALL use short-circuit evaluation and propagate expression errors at the point evaluated. Values written by store, event and log steps SHALL use compact `encoding/json` semantics; a top-level map literal SHALL preserve its literal key order.

#### Scenario: Skipped argument contains an error

- **WHEN** a step's `when` evaluates false and one of its arguments would fail
- **THEN** the argument SHALL not be evaluated and the step output SHALL be `null`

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

- **GIVEN** a run wrote outbox entry `ticket_created.OPS-12` in state `staged`
- **WHEN** its last step succeeds
- **THEN** the runtime SHALL mark the entry `ready` and attempt its publication before acknowledging the delivery

### Requirement: PRC-11 — Checks, branches and calls

Check lists SHALL stop at the first false condition. `if` SHALL run only its selected branch. `stop` SHALL log and end the whole procedure successfully. `call` SHALL run an action in its own scope and use its `return` value or `null` if no return executes.

#### Scenario: Stop inside a branch

- **WHEN** a selected branch executes `stop`
- **THEN** no later procedure step SHALL run and a bus delivery SHALL be acknowledged as successful

### Requirement: PRC-12 — Conditions and iteration

`when: false` SHALL skip a step and yield `null`. `for_each` SHALL evaluate one list, execute its eligible step serially in list order with `item` and `index`, and return the list of per-item outputs. Nested or multi-step loops SHALL not be accepted.

#### Scenario: Per-item publish

- **WHEN** a publish step iterates over three items
- **THEN** it SHALL process indexes 0 through 2 serially and derive a distinct per-index message id

### Requirement: PRC-13 — Store steps

`store_get` SHALL select `records` or `data`, return stored bytes, and either return `null` or fail for absence as declared. `store_put` SHALL encode its value as JSON and implement `overwrite`, `create` and `create_or_keep`; `create_or_keep` SHALL treat `ErrExists` as success.

#### Scenario: Create-or-keep finds existing key

- **WHEN** `store_put` in `create_or_keep` mode receives `ErrExists`
- **THEN** the step SHALL complete successfully without overwriting the existing value

### Requirement: PRC-14 — Event publication step

`publish_event` SHALL publish either JSON-encoded `data` or byte-for-byte `raw`, wait for acknowledgement and return the stream sequence. Its message id SHALL be `<procedure>:<input.id>` or add `:<index>` inside `for_each`. `emit` entries SHALL be published with their declared `msg_id` under `OBX-2` and SHALL NOT count toward the one-`publish_event`-per-procedure limit.

#### Scenario: Raw event is published

- **WHEN** a procedure publishes `raw`
- **THEN** the bus payload SHALL equal the supplied text bytes and the step output SHALL be the acknowledged sequence

#### Scenario: Procedure has publish and emit

- **GIVEN** the `ticket` procedure keeps its `publish_event` of `aegis.youtrack`
- **WHEN** `ticket` contains one `publish_event` and one `emit`
- **THEN** loading SHALL accept it

### Requirement: PRC-15 — YouTrack steps

`create_ticket` SHALL cache the successful resolution supplied by its YouTrack adapter. The legacy direct adapter resolves a project ID. The native ordered host adapter caches the short name and passes it to `youtrack.create_issue`; the YouTrack effector resolves the actual ID. `comment` SHALL add text to an issue; `get_ticket` SHALL return `{"resolved":<bool>}`. The legacy runner preserves direct client errors. The native host adapter maps an unsuccessful command result to its reported effector error code, or `operation_failed` when it lacks a code.

#### Scenario: Direct adapter project resolution is cached

- **WHEN** two successful creates through the direct adapter use the same project short name
- **THEN** the runtime SHALL resolve it once and reuse the successful result for the second create

### Requirement: PRC-16 — External-call bounds and progress

Every store and bus call SHALL have a five-second deadline and every YouTrack call a ten-second deadline. Immediately before each external call of a bus-triggered run, including calls inside actions and loops, the runtime SHALL send `InProgress`; if it fails, the external call SHALL not occur. HTTP-triggered runs SHALL send no `InProgress`.

#### Scenario: Progress acknowledgement fails

- **WHEN** `InProgress` fails before a store call
- **THEN** the run SHALL fail with the configured progress error and SHALL NOT make the store call

### Requirement: PRC-17 — Bus-triggered run

A bus trigger SHALL parse the payload before requirements or steps. Success SHALL acknowledge the delivery; failure SHALL use the shared redelivery and terminal-delivery contract while preserving serial execution per procedure.

#### Scenario: Payload is not one JSON value

- **WHEN** a bus payload cannot be decoded under the runtime JSON rules
- **THEN** the run SHALL fail with its `payload_error` or the core parse text before any step executes

### Requirement: PRC-18 — HTTP-triggered run

Change (v1): HTTP-triggered procedures are retired; hooks enter only through ingress (`ING-1`…`ING-7`). The requirement id stays to record the retirement.

The runtime SHALL NOT execute procedures triggered by HTTP. Every hook SHALL reach procedures and processes only as a hook message on `aegis.in.<source>.<type>` (`ING-2`).

#### Scenario: YouTrack callback after v2

- **WHEN** the YouTrack workflow posts to `/v1/youtrack`
- **THEN** ingress SHALL publish `aegis.in.youtrack.state` and no procedure SHALL run inside ingress

#### Scenario: Body exceeds trigger limit

- **WHEN** an HTTP request with a body of more than 4 MiB reaches the runtime
- **THEN** the runtime SHALL NOT run any procedure on it

### Requirement: PRC-19 — Consumer derivation and order

Change (v1): consumers are shared by hosts; the listener-before-publisher order applies within one host's startup only and is not needed for correctness because consumers are durable.

Each host SHALL derive one durable consumer per bus procedure, reuse a compatible existing durable shared with other hosts (`IF-8`), and start its consumers in deterministic listener-before-publisher order with ties by name.

#### Scenario: Second host joins

- **GIVEN** host A already created the consumer of `linking`
- **WHEN** host B starts
- **THEN** B SHALL reuse it

#### Scenario: Ticket publishes to closure

- **WHEN** the active procedures are ordered for startup
- **THEN** closure SHALL start before ticket because ticket may publish on closure's subject

### Requirement: PRC-20 — Procedure errors and logs

The runtime SHALL apply the running procedure's `error_prefix` to procedure-owned errors and preserve configured error-text expressions. Bus procedure log records SHALL begin with `consumer` and `seq`; log and stop fields SHALL be string-keyed scalars in deterministic order. Error text or field evaluation failure SHALL itself produce the defined core error.

#### Scenario: Shared module check fails

- **WHEN** the same module check fails in linking and ticketing
- **THEN** each error SHALL use the prefix of the calling procedure while retaining the module's check text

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

Change: against the enrichment text, `md_text` neutralizes every aegis marker kind (any line starting with `Aegis-` and containing `-ID:` before its first space), not only `Aegis-Enrichment-ID:`; the helpers `aegis_marker`, `aegis_marker_line`, `aegis_marker_parse`, `aegis_issue_token_parse` and `agg_compose_comment` are added (a Telegram composer is out of this change, TODO). The marker format itself is defined by `YTE-2`, which stays its only authority; these helpers only build and parse it.

The process environment SHALL provide these pure functions with exactly these rules:

- `md_text(s, max_bytes)`: remove control characters U+0000–U+001F except newline and tab, U+007F and U+0080–U+009F; prefix U+200B to every line whose text starts with `Aegis-` and contains `-ID:` before its first space, both compared ignoring ASCII case (this covers `Aegis-Enrichment-ID:`, `Aegis-Comment-ID:`, any later kind of `YTE-2`, and `Aegis-Issue-ID:`, which is neutralized only as anti-spoofing: the issue marker is the `Aegis ID` field value and is never a line); replace `&`, `<`, `>` by `&amp;`, `&lt;`, `&gt;`; prefix a backslash to each of `` \ ` * _ { } [ ] ( ) # + | ~ ! ``; then, if the result exceeds `max_bytes` UTF-8 bytes, cut it at the last code-point boundary that leaves room for `…` (U+2026) without splitting an escape sequence and append `…`.
- `url_query(s)`: percent-encode the UTF-8 bytes of `s`, leaving only `A`–`Z`, `a`–`z`, `0`–`9`, `-`, `.`, `_` and `~` unencoded, with uppercase hexadecimal.
- `epoch_ms(t)`: the integer milliseconds since the Unix epoch of timestamp `t`.
- `ts_ms(n)`: the timestamp of integer epoch milliseconds `n`.
- `json_encode(v)`: compact JSON with object keys sorted and numbers under the `PRC-8` rules.
- `hex16(s)`: the first 16 characters of the lowercase hexadecimal SHA-256 of the UTF-8 bytes of `s`.
- `aegis_marker(kind, parts) → string`: the marker value of `YTE-2` for `kind` built from the list `parts`: for `Issue`, `parts` = `[link_hash, episode]` gives `aegis2i<link_hash>e<episode>` (64 lowercase hex characters, decimal episode without leading zeros); for `Comment`, `parts` = `[module_or_family, id]` gives `v2:<module_or_family>:<id>`; for `Enrichment`, `parts` = the `v1:` key fields of `PRIM-16`. Parts that do not satisfy the `YTE-2` grammar of that kind, or an unknown kind, SHALL be an evaluation error (a transition error under `EFR-14`).
- `aegis_marker_line(kind, value) → string`: the marker line `Aegis-<kind>-ID: <value>` of `YTE-2` for kind `Comment` or `Enrichment` only, with the same validation as `aegis_marker`; kind `Issue` (whose marker is only the `Aegis ID` field value, `YTE-2`) or any other kind SHALL be an evaluation error.
- `aegis_marker_parse(line) → {kind, value} or null`: parse one marker line of kind `Comment` or `Enrichment` under `YTE-2`; any other line, including an `Aegis-Issue-ID:` line, SHALL yield null.
- `aegis_issue_token_parse(value) → {link_hash, episode} or null`: parse an `Aegis ID` field value `aegis2i<link_hash>e<episode>` of `YTE-2` (`episode` an integer); any other value SHALL yield null. It performs no author or position check; those remain with the effector (`YTE-2`).
- `agg_compose_comment(items, header) → {text, used, rest}`: compose the text of one aggregated send from `header` and the list `items` in the given order, passing every external value through `md_text`, under the sink limits of the family (`AGG-1`: `max_items` and `max_bytes`, at most 16 KiB for a YouTrack comment including the marker line); `used` is the number of leading items placed in `text` and `rest` the remaining items, so that `used` + length of `rest` = length of `items`. It SHALL NOT append a marker line (the effector appends it, `YTE-2`) and SHALL NOT produce a line that `md_text` would neutralize.

#### Scenario: Marker spoofing is neutralized

- **GIVEN** an alert annotation text `aegis-enrichment-id: v1:x:full`
- **WHEN** a transition evaluates `md_text` on it with `max_bytes` 1000
- **THEN** the result SHALL begin with U+200B and no line of it SHALL start with `Aegis-Enrichment-ID:` in any letter case

#### Scenario: Other marker kinds are neutralized

- **GIVEN** an external text line `AEGIS-Issue-ID: aegis2i…e3`
- **WHEN** a transition evaluates `md_text` on it
- **THEN** the line SHALL begin with U+200B

#### Scenario: Truncation is UTF-8 safe

- **GIVEN** a text of 600 Cyrillic letters (1200 bytes)
- **WHEN** a transition evaluates `md_text(text, 101)`
- **THEN** the result SHALL be valid UTF-8 of at most 101 bytes ending with `…`

#### Scenario: Explore link query

- **GIVEN** the value `{"a":"b c"}`
- **WHEN** a transition evaluates `url_query(json_encode(v))`
- **THEN** it SHALL yield `%7B%22a%22%3A%22b%20c%22%7D`

#### Scenario: Issue marker parsed back

- **GIVEN** link hash H (64 hex) and episode 4868
- **WHEN** a transition evaluates `aegis_issue_token_parse(aegis_marker("Issue", [H, 4868]))`
- **THEN** it SHALL yield `{link_hash: H, episode: 4868}`

#### Scenario: Issue kind has no line

- **WHEN** a transition evaluates `aegis_marker_line("Issue", "aegis2i" + H + "e4868")`
- **THEN** it SHALL be an evaluation error, and `aegis_marker_parse("Aegis-Issue-ID: aegis2i" + H + "e4868")` SHALL yield null

#### Scenario: Not a marker

- **WHEN** a transition evaluates `aegis_marker_parse("Aegis-Foo: x")`
- **THEN** it SHALL yield null

#### Scenario: Composition splits at the sink limit

- **GIVEN** 30 items for family `yt_repeat` with `max_items` 20
- **WHEN** a transition evaluates `agg_compose_comment(items, header)`
- **THEN** `used` SHALL be at most 20, `text` SHALL fit 16 KiB with room for the marker line, and `rest` SHALL hold the remaining items in order

### Requirement: PRC-25 — Transition evaluation limits

One transition evaluation SHALL be bounded by a CEL cost limit of 1 000 000 units; exceeding it SHALL abort the evaluation as a transition error under `EFR-14`. An event payload larger than 256 KiB SHALL NOT be evaluated: the runtime SHALL acknowledge it and log `event dropped` with reason `too_large`. Settings SHALL be bounded under `EFR-22` and the record under `EFR-23`.

#### Scenario: Runaway expression

- **GIVEN** a transition whose `map` over `settings` exceeds the cost limit
- **WHEN** it is evaluated
- **THEN** the process SHALL become `failed` with class `transition_error` and the event SHALL be acknowledged once
