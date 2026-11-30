# Procedure Runtime Specification

## Purpose

Define the current procedure/module language, CEL surface and generic execution semantics used by the four active procedures.

## Requirements

### Requirement: PRC-1 — Startup loading

The core SHALL load and validate every procedure file in `procedures.dir` and every module file in its `modules/` subdirectory exactly once before connecting to external services. Any read, parse or validation failure SHALL stop startup.

#### Scenario: Procedure is invalid

- **WHEN** any startup procedure file fails validation
- **THEN** startup SHALL fail before a NATS connection or HTTP listener is opened

### Requirement: PRC-2 — Procedure trigger

Each procedure SHALL declare exactly one trigger: `listen.subject` under `aegis.` or a unique versioned `listen.http` path. A bus procedure's name SHALL also be its durable consumer name.

#### Scenario: Procedure declares two triggers

- **WHEN** one procedure declares both subject and HTTP path
- **THEN** loading SHALL reject it

### Requirement: PRC-3 — Explicit modules

A procedure MAY use named module checks and actions only from non-empty modules explicitly listed in `use`. Parameter bindings SHALL match the declaration exactly; actions SHALL NOT recursively call actions or publish events.

#### Scenario: Undeclared module action

- **WHEN** a call refers to an action from a module not listed in `use`
- **THEN** loading SHALL fail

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

CEL SHALL expose only the declared variables, `has`, the allowed comparison, boolean, conditional, indexing and addition operators, and the functions `size`, `type`, `string`, `bytes`, `substring`, `sha256`, `json_decode`, `json_kind` and `json_member_text`. The exposed type names SHALL be `map`, `string`, `bool` and `int`.

#### Scenario: Unsupported CEL function

- **WHEN** an expression uses a function or macro outside the closed surface
- **THEN** loading SHALL reject the expression

### Requirement: PRC-8 — CEL and JSON evaluation

CEL SHALL use short-circuit evaluation and propagate expression errors at the point evaluated. Values written by store, event and log steps SHALL use compact `encoding/json` semantics; a top-level map literal SHALL preserve its literal key order.

#### Scenario: Skipped argument contains an error

- **WHEN** a step's `when` evaluates false and one of its arguments would fail
- **THEN** the argument SHALL not be evaluated and the step output SHALL be `null`

### Requirement: PRC-9 — Current step set

The runtime SHALL support exactly these step types: `assert`, `compute`, `store_get`, `store_put`, `publish_event`, `create_ticket`, `comment`, `get_ticket`, `log`, `if`, `stop`, `call` and `return`. Each type SHALL accept only its required and optional arguments and allowed placement.

#### Scenario: Unknown step type

- **WHEN** a procedure declares a step type outside the current set
- **THEN** loading SHALL fail

### Requirement: PRC-10 — Ordered run and restart

A run SHALL evaluate `require` entries in order and then steps in order. On redelivery the complete procedure SHALL start again from its first requirement; partial execution SHALL not be resumed.

#### Scenario: Delivery fails after a write

- **WHEN** a later step fails and the bus redelivers the message
- **THEN** the next run SHALL begin with the first requirement and rely on domain idempotency for prior effects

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

`publish_event` SHALL publish either JSON-encoded `data` or byte-for-byte `raw`, wait for acknowledgement and return the stream sequence. Its message id SHALL be `<procedure>:<input.id>` or add `:<index>` inside `for_each`.

#### Scenario: Raw event is published

- **WHEN** a procedure publishes `raw`
- **THEN** the bus payload SHALL equal the supplied text bytes and the step output SHALL be the acknowledged sequence

### Requirement: PRC-15 — YouTrack steps

`create_ticket` SHALL resolve and cache a successful project id before creating an issue; `comment` SHALL add text to an issue; `get_ticket` SHALL return `{"resolved":<bool>}`. Client failures SHALL retain the YouTrack client's error text.

#### Scenario: Project resolution is cached

- **WHEN** two successful creates use the same project short name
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

An HTTP trigger SHALL accept only POST, limit the body to 4 MiB, require valid UTF-8 and JSON, create a ULID input id, detach after body read and run requests concurrently. It SHALL return `200` on success, `400` for body/JSON errors, `405` for method, `413` for body or publish size, and `500` for id or run failure, each refusal with plain status text and a structured refusal record.

#### Scenario: Body exceeds trigger limit

- **WHEN** an HTTP-triggered procedure receives more than 4 MiB
- **THEN** it SHALL return `413` before running the procedure

### Requirement: PRC-19 — Consumer derivation and order

The core SHALL derive one durable consumer per bus procedure and reuse a compatible existing durable. Consumers SHALL start in deterministic listener-before-publisher order; independent roots and unresolved ties SHALL be ordered by procedure name.

#### Scenario: Ticket publishes to closure

- **WHEN** the active procedures are ordered for startup
- **THEN** closure SHALL start before ticket because ticket may publish on closure's subject

### Requirement: PRC-20 — Procedure errors and logs

The runtime SHALL apply the running procedure's `error_prefix` to procedure-owned errors and preserve configured error-text expressions. Bus procedure log records SHALL begin with `consumer` and `seq`; log and stop fields SHALL be string-keyed scalars in deterministic order. Error text or field evaluation failure SHALL itself produce the defined core error.

#### Scenario: Shared module check fails

- **WHEN** the same module check fails in linking and ticketing
- **THEN** each error SHALL use the prefix of the calling procedure while retaining the module's check text
