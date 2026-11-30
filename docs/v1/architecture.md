# aegis v1 architecture

> This is the primary English version. Russian translation: [architecture.ru.md](architecture.ru.md).

## 1. Purpose

This document describes the actual composition of the current implementation: which components exist, where their boundaries lie, and how they interact. Normative contracts are in [`openspec/specs/`](../../openspec/specs/); capability-specific details are in the adjacent `design.md` files.

## 2. System context

```text
Alertmanager ──HTTP──> aegis ──HTTP──> YouTrack
                         │  ▲
                         │  └──HTTP── external YouTrack workflow
                         ▼
                  NATS JetStream + KV
```

`aegis` is one Go process. It has no embedded database and uses NATS for events and state. The ticket procedure calls YouTrack synchronously. An incoming YouTrack callback first becomes an event and only then changes state.

## 3. Process components

| Component | Implementation | Responsibility |
|---|---|---|
| Binary | [`cmd/aegis`](../../cmd/aegis/) | flags, configuration, signals, JSON logger, exit status |
| Core | [`internal/core`](../../internal/core/) | startup order, dependency composition, consumers, HTTP server, shutdown |
| Configuration | [`internal/config`](../../internal/config/) | YAML/environment reading and value-shape validation |
| Alertmanager ingestion | [`internal/amhandler`](../../internal/amhandler/) | exact HTTP route, record, per-alert events, and HTTP result |
| Store/Bus contracts | [`internal/store`](../../internal/store/), [`internal/bus`](../../internal/bus/) | minimal persistence and delivery interfaces |
| NATS adapter | [`internal/natsx`](../../internal/natsx/) | connection, stream/KV ensure, Store, Bus, and consumer loop |
| Procedure model | [`internal/procedure`](../../internal/procedure/) | YAML loader, closed schema, compiled model, and consumer order |
| CEL environment | [`internal/celenv`](../../internal/celenv/) | closed set of types, operators, and functions |
| Procedure runner | [`internal/runner`](../../internal/runner/) | HTTP/bus triggers, scopes, step execution, timeouts, and progress |
| YouTrack adapter | [`internal/ticket`](../../internal/ticket/) | project resolution, issue creation, comments, and polling via REST |
| Active domain workflows | [`procedures/now`](../../procedures/now/) | linking, ticketing, closure, and reverse listener |

The `internal/linker`, `internal/closure`, and `internal/youtrack` directories contain test harnesses and behavioural checks for the active procedures. Production composition uses the generic runner, not separate hard-coded handlers from those packages.

## 4. External interfaces

### 4.1 HTTP

One `http.Server` serves two exact-path routes:

| Route | Implementation | Result |
|---|---|---|
| `POST /v1/alertmanager` | `amhandler` | one record and zero or more `aegis.alert` events |
| `POST /v1/youtrack` | HTTP procedure `youtrack` | one raw `aegis.youtrack` event |

`core.dispatch` first checks paths of loaded HTTP procedures, then delegates all other requests to the Alertmanager router. Both mechanisms compare the exact escaped path without cleaning or redirects.

### 4.2 YouTrack REST API

`internal/ticket` exposes four operations to the runner:

- resolve a project short name to its internal id;
- create an issue and obtain its readable id;
- add a comment;
- read the `resolved` value.

The client appends API paths to `youtrack.base_url`, sends a Bearer token, and does not follow redirects. The runner caches the project id after successful resolution.

### 4.3 NATS

`internal/natsx` is the only production package that imports the NATS client for Store and Bus. It provides:

- a records Store on the KV bucket from `nats.records_bucket`;
- a data Store on the KV bucket from `nats.kv_bucket`;
- a Bus on the stream from `nats.stream`;
- a channel for the first terminal runtime failure.

## 5. Storage and events

### 5.1 Physical mapping

| Logical object | Physical location | Retention |
|---|---|---|
| Record | KV `aegis_records` | 7-day TTL |
| Link | KV `aegis` | no TTL |
| Membership | KV `aegis` | no TTL |
| Ticket index | KV `aegis` | no TTL |
| Events | stream `AEGIS`, subjects `aegis.>` | parameters of an existing stream are checked at startup |

Names come from configuration; the table shows accepted production values and their logical roles.

### 5.2 Store interface

`Store` has three operations:

- `Create` — create an absent key only;
- `Get` — obtain the latest value;
- `Put` — create or overwrite a mutable value.

There is no scan, compare-and-set, or delete. The NATS adapter translates failures into `ErrExists`, `ErrNotFound`, `ErrInvalidKey`, and `ErrTooLarge`.

### 5.3 Bus interface

`Bus.Publish` stores a payload with `Nats-Msg-Id` and returns the stream sequence after PubAck. `Bus.Consume` creates or updates a durable pull consumer and starts one sequential loop.

The consumer loop owns ACK/Term, redelivery, and terminal reporting. A domain handler returns only success or error and never acknowledges a message directly.

## 6. Procedure runtime

### 6.1 Load-time layer

`procedure.Load` runs before external connections:

1. read and declare modules;
2. compile named checks and actions;
3. read procedures in filename order;
4. validate triggers, fields, names, scopes, and CEL;
5. return a closed in-memory model.

The runtime does not reread YAML or recompile CEL.

### 6.2 Execution layer

`runner.Runner` receives dependencies through `runner.Deps`: two Stores, Bus, YouTrack adapter, logger, and entropy source. It creates:

- `BusHandler` for a procedure with `listen.subject`;
- `HTTPHandler` for a procedure with `listen.http`.

Both adapters construct `input` and then use the same step engine. Only steps perform external calls; CEL remains a pure computation layer.

### 6.3 Modules

`records.yaml` combines event-payload checks and reading the selected alert from a record. `links.yaml` combines link decoding and common checks. A module action has its own scope and receives only explicitly bound parameters.

### 6.4 Why CEL

CEL is the procedure expression language because it fits the boundary between declarative configuration and host-controlled effects:

- its familiar expression syntax keeps routing, validation, and payload transformation reviewable in YAML;
- it is non-Turing-complete, mutation-free, and limited to data and functions supplied by the host application;
- expressions are parsed and type-checked once while procedures load, so undeclared names, invalid function signatures, and statically detectable type mismatches stop startup instead of failing on first use;
- the host can expose a deliberately small, typed function set without exposing network, filesystem, database, or process access.

The current implementation therefore uses CEL for pure computation and explicit runner steps for state and external effects. Lisp and Forth were considered as embeddable alternatives, but either would require aegis to define and secure a larger custom execution environment, and their surface syntax would be less familiar in operational YAML. This is a project trade-off, not a claim that either language is inherently unsafe.

Host extensions are treated as pure functions: their output depends only on explicit arguments, and they do not read implicit time, randomness, mutable process state, or external systems. New functions require typed declarations, unit tests, and an OpenSpec change when they alter the procedure contract. CEL termination does not by itself bound memory or every host-function cost; production hardening should add explicit expression-cost and input-size limits before procedures become an untrusted authoring surface.

References: the [CEL overview](https://cel.dev/overview/cel-overview) describes parse/check/evaluate and compile-once/evaluate-many use, while the [CEL language specification](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md) defines termination, side-effect freedom, and gradual type checking.

## 7. Production data flow

```text
amhandler
  └─ publish aegis.alert
       └─ consumer linking / linking.yaml
            ├─ update link/member
            └─ publish aegis.link
                 └─ consumer ticket / ticket.yaml
                      ├─ create/index/attach
                      ├─ poll + comment
                      └─ publish aegis.youtrack
                           └─ consumer closure / closure.yaml
                                └─ close link

HTTP /v1/youtrack / youtrack.yaml
  └─ publish aegis.youtrack ────────────────┘
```

Consumer order is derived from triggers and publications. Independent roots are ordered by name; a listener is created before a procedure that can publish to its subject. Consequently, `closure` is ready before `ticket`.

## 8. Transition ownership

| State or effect | Responsible production component |
|---|---|
| Create record | `amhandler` |
| Open or reopen link | `linking.yaml` |
| Create membership | `linking.yaml` |
| Create issue and ticket index | `ticket.yaml` |
| Attach ticket id to an open link | `ticket.yaml` |
| Close an open link | `closure.yaml` |
| ACK/Term a bus delivery | `natsx.loop` |
| Create/check NATS resources | `natsx.ensure` |

Ownership does not imply a transaction. A component may leave an already confirmed partial effect when a later step fails.

## 9. Concurrency and failure boundaries

- HTTP requests execute concurrently.
- Each durable consumer handles one message at a time.
- Different consumers run in parallel.
- Store and bus calls have five-second limits.
- YouTrack calls have ten-second limits.
- A bus procedure sends `InProgress` immediately before an external call.
- Redelivery restarts a procedure from its first requirement with fresh reads.
- After the twentieth failed delivery, the loop applies Term.

YAML defines the sequence inside a procedure. The generic runner stops on the first error but does not roll back earlier calls.

## 10. Startup and shutdown composition

`core.Run` performs load → NATS open/ensure → runner construction → consumer creation → listen → serve. After readiness it waits for a signal, HTTP serving failure, or terminal NATS failure.

On a clean stop, the HTTP listener closes first, in-flight requests receive a bounded drain, then the consumer context is cancelled and the NATS connection closes. `core.Run` waits for consumer loops and HTTP handlers before returning to the binary.

## 11. Architecture specification map

- [ingestion design](../../openspec/specs/ingestion/design.md)
- [storage design](../../openspec/specs/storage/design.md)
- [event-bus design](../../openspec/specs/event-bus/design.md)
- [procedure-runtime design](../../openspec/specs/procedure-runtime/design.md)
- [linking design](../../openspec/specs/linking/design.md)
- [ticketing design](../../openspec/specs/ticketing/design.md)
- [reverse-channel design](../../openspec/specs/reverse-channel/design.md)
- [process-lifecycle design](../../openspec/specs/process-lifecycle/design.md)
