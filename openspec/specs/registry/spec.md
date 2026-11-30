# registry Specification

## Purpose

Define the registry of effectors and modules: what each running instance announces (an effector manifest with every operation, its argument and result schemas, limits, rate policies, identity, gates and one of three classes; a module registration), the built-in core targets served by hosts, how liveness is kept by heartbeat and TTL in KV only, the time base of liveness decisions, how the durable catalog remembers targets that existed, and how callers resolve a target name to known, available, unavailable or unknown.

## Requirements

### Requirement: REG-1 — Registry and catalog buckets

The registry SHALL use two KV buckets: `aegis_registry` (liveness; file, history 1, `max_age` 120 s, replicas per `STR-4`) holding one key per running host or effector instance (ingress writes no KV, `ING-1`), and `aegis_catalog` (durable; file, history 5, no TTL, replicas per `STR-4`) holding the latest manifest per effector target, the latest registration per module type and the settings-derived registrations of `EFC-15`. Keys: `eff.<target>.<instance>` and `mod.<type>.<instance>` in `aegis_registry`; `manifest.<target>`, `module.<type>` and `reg.<target>.<process type>` in `aegis_catalog`.

#### Scenario: Buckets ensured

- **GIVEN** a NATS server without `aegis_registry` and `aegis_catalog`
- **WHEN** any host or effector starts against an empty NATS
- **THEN** both buckets SHALL exist with the stated settings before it registers

### Requirement: REG-2 — Instance identity

Every ingress, host and effector instance SHALL have an instance id matching `[a-z0-9][a-z0-9-]{0,62}`, taken from `POD_NAME` when set and otherwise `<hostname>-<6 random lowercase hex>`. Ingress uses its id only in logs and metrics and SHALL NOT perform the check below (`ING-1`). Two live host or effector instances SHALL NOT share an id: a host or effector that finds a live entry with its id and a different `started_at` SHALL wait one `registry.ttl` and re-read the entry; it SHALL stop with `start failed` reason `instance_id_in_use` only if the entry's revision advanced during that wait, and SHALL otherwise overwrite it and continue.

#### Scenario: Pod name used

- **GIVEN** `POD_NAME=aegis-eff-youtrack-6d8c-4kq2`
- **WHEN** the effector registers
- **THEN** its key SHALL be `eff.youtrack.aegis-eff-youtrack-6d8c-4kq2`

#### Scenario: Container restart in the same pod

- **GIVEN** host container `aegis-host-0` crashed and restarted in the same pod 5 s later, so its previous entry is still live
- **WHEN** the new process starts and the old entry's revision does not advance during one `registry.ttl`
- **THEN** the host SHALL overwrite the entry and start, not stop with `instance_id_in_use`

### Requirement: REG-3 — Effector manifest

An effector instance SHALL register exactly one target and SHALL publish a manifest `{"v":1,"target","version","instance","started_at","replicas_max","identity","gates","ops":{<op>:{"class","args_schema","output_schema","outcomes","errors","limits","reconcile"}}}`, at most 256 KiB, where:

- `version` is a semantic version of the effector build;
- `replicas_max` is the largest number of instances the target supports (integer 1…64; 1 for a target whose upstream admits a single client);
- `identity` is the effector's own upstream identity used by loop guards (`{"kind","value"}`, for example the own YouTrack login), or null; it SHALL contain no secret;
- `gates` is an object mapping each preflight gate of the target to its state (`{<name>: <state>}`, `name` matching `[a-z][a-z0-9_]{0,30}`, `state` one of `open`, `closed`, `known`, `unknown`; for example `{"aegis_id_field":"open","own_user":"known"}`, `YTE-1`, `YTE-19`, `PRIM-20`), or `{}`;
- `class` is exactly one of `read`, `write_idempotent` or `write_nonidempotent`;
- `args_schema` and `output_schema` are JSON Schema documents restricted to the draft 2020-12 keywords `type`, `properties`, `required`, `additionalProperties`, `items`, `enum`, `const`, `minimum`, `maximum`, `minLength`, `maxLength`, `pattern`, `maxItems`, `oneOf`, `$defs`, `$ref` (local only);
- `outcomes` lists the `output.outcome` values and `errors` lists `{class, code}` pairs the operation may return;
- `limits` is `{concurrency, max_in_flight, attempt_timeout, max_attempts, backoff, backoff_max, defer_max, lock_max, repeat_max, hold_max, rate_keys, rate}` within the `IF-18` ranges and the ranges of `EFC-5` (`repeat_max` 0…10, `PRIM-17`, 0 for a `read`), where `hold_max` is the longest in-delivery limiter wait and `rate_keys` the list of limiter key templates the operation takes tokens from (both `RLM-1`; `rate_keys` empty and `hold_max` 0 for an operation without rate limit), and `rate` is null or `{"policies":[{"key_template","rate","burst","reserve_max"}],"pause_group"}`: `key_template` a limiter key template, `rate` tokens per second, `burst` and `reserve_max` integers, `pause_group` null or a list of limiter keys of the target sharing one upstream limit; the meaning and ranges of the rate fields are defined by the rate-limit capability (`RLM-1`);
- `reconcile` is `{grace}` for both write classes and absent for `read`.

A `write_idempotent` or `write_nonidempotent` operation SHALL implement the `sent`/`done` protocol of `EFC-6`; for `write_idempotent` the documented reconciliation MAY be a repetition of the request under the same external identity (`EFC-11`), for `write_nonidempotent` it SHALL be a listing or exact search that repeats the write with the same marker only after a reliable miss, at most `repeat_max` times (`PRIM-17`, `EFC-18`); no write operation SHALL report class `uncertain`. A `read` operation SHALL NOT create `sent.<cmd_id>`. Operation names SHALL match `[a-z][a-z0-9_]{0,30}`; targets `proc`, `store` and `objects` are reserved (`EFR-15`, `REG-14`) and SHALL be rejected. The manifest SHALL NOT carry an instance count: the number of live instances of a target SHALL be derived by each reader from the live `eff.<target>.*` entries of `REG-5`.

#### Scenario: YouTrack effector manifest

- **GIVEN** the YouTrack effector supports `comment` (non-idempotent write) and `get_issue` (read)
- **WHEN** it starts
- **THEN** its manifest SHALL list both with their schemas, `class: "write_nonidempotent"` with `reconcile.grace` for `comment`, `class: "read"` without `reconcile` for `get_issue`, its own login in `identity` and its rate policies under `limits.rate`

#### Scenario: Gates and rate keys published

- **GIVEN** the YouTrack effector resolved its login, the `Aegis ID` field check passed, and `comment` takes tokens from `youtrack.write`
- **WHEN** it registers
- **THEN** its manifest SHALL carry `gates: {"aegis_id_field": "open", "own_user": "known"}` and, for `comment`, `limits.rate_keys` listing `youtrack.write` with its `hold_max`

#### Scenario: Write without reconcile

- **GIVEN** an effector build whose manifest is validated at start
- **WHEN** a manifest declares a `write_idempotent` or `write_nonidempotent` operation without `reconcile.grace`
- **THEN** the effector SHALL refuse to start with `start failed` reason `manifest_invalid`

#### Scenario: Two-valued class rejected

- **GIVEN** an effector build whose manifest is validated at start
- **WHEN** a manifest declares `class: "write"`
- **THEN** the effector SHALL refuse to start with `start failed` reason `manifest_invalid`

#### Scenario: Instance count is not written

- **GIVEN** three live `eff.youtrack.*` entries and `replicas_max` 4 in `manifest.youtrack`
- **WHEN** a host reports the target in `/v1/registry`
- **THEN** it SHALL report 3 live instances counted from its own view, and no effector SHALL have written that number

### Requirement: REG-4 — Catalog update by version

On start, after validating its manifest, an effector SHALL write it to `manifest.<target>` in `aegis_catalog`: by `Create` when absent, otherwise by revision-conditioned `Update` (`STR-1`) only when its `version` is greater than or equal to the stored one; a lower version SHALL leave the catalog unchanged and SHALL log WARN `manifest older than catalog`. The catalog SHALL never be deleted by an effector; removing a target from the catalog is an operator action (`aegis registry forget <target>`).

#### Scenario: Old instance during a rolling update

- **GIVEN** `manifest.youtrack` holds version 2.1.0
- **WHEN** an instance of version 2.0.3 starts
- **THEN** the catalog SHALL keep 2.1.0 and the instance SHALL still heartbeat with its own manifest

### Requirement: REG-5 — Heartbeat and liveness

Every host and effector instance SHALL write its registry key (full manifest or registration, plus `heartbeat_seq` and `heartbeat`, its own `registry.heartbeat` in ms) at start and then every `registry.heartbeat` (default 10 s, range 2–30 s). Heartbeats SHALL be KV writes to `aegis_registry` only: no instance SHALL publish a heartbeat, registration or deregistration message on any subject under `aegis.>`, and every consumer of liveness (hosts, effectors, the scheduler, operator tools) SHALL obtain it by a KV watch, never by a stream consumer. An entry SHALL be live while the server timestamp of its latest revision is younger than max(the reader's `registry.ttl` (default 30 s, at least 3 × its own heartbeat), 3 × the entry's `heartbeat`), judged against the reader's estimate of server time (`REG-13`), never the writer's clock. The estimate SHALL be the latest server revision timestamp the reader has observed on any watched key plus the monotonic time elapsed since that observation. A stopping instance SHALL delete its key (`IF-21`). Readers SHALL keep their view by a KV watch of `aegis_registry` and `aegis_catalog` and SHALL re-evaluate liveness at least every second. A heartbeat failure SHALL be logged WARN `heartbeat failed` and retried; an instance that cannot heartbeat for `registry.ttl` SHALL stop fetching new deliveries until a heartbeat succeeds. Liveness changes SHALL NOT trigger processes (`REG-10`).

#### Scenario: Effector killed

- **GIVEN** the only YouTrack effector instance is killed with SIGKILL
- **WHEN** 30 s pass after its last heartbeat
- **THEN** every host SHALL consider target `youtrack` unavailable while `manifest.youtrack` keeps it known

#### Scenario: Quiet watch still expires entries

- **GIVEN** a reader whose watch received the last revision 40 s ago and an entry with `heartbeat` 10000 whose last revision is that one
- **WHEN** the reader re-evaluates liveness
- **THEN** the estimate SHALL be that timestamp plus 40 s and the entry SHALL be dead

#### Scenario: No heartbeat on the stream

- **GIVEN** two hosts and three effector instances heartbeating every 10 s for an hour
- **WHEN** the stream named by `nats.stream` is inspected
- **THEN** it SHALL hold no message published by a heartbeat and the `aegis_registry` keys SHALL carry the current revisions

### Requirement: REG-6 — Target resolution

A call target SHALL resolve to exactly one state, evaluated against the reader's current view:

| State | Effector or core operation `<target>.<op>` | Module `<type>` |
|---|---|---|
| `available` | ≥1 live `eff.<target>.*` entry lists `<op>` | ≥1 live `mod.<type>.*` entry with `callable: true` |
| `unavailable` | `manifest.<target>` lists `<op>` and no live entry lists it | `module.<type>` exists and no live entry |
| `unknown` | otherwise | otherwise |

Core targets (`REG-14`) SHALL be resolved by the same table from the entries hosts write for them. A resolution of an operation SHALL also report its `class` — exactly one of `read`, `write_idempotent` or `write_nonidempotent` (`REG-3`) — and the number of live instances counted from the reader's view; a resolution of a module SHALL report `keyed` (`REG-7`). The argument and output schemas used for a call SHALL be those of every live instance listing the operation; when live instances disagree, a call SHALL be accepted only if its `args` are valid under every live schema, and the resolution SHALL report `skew: true`. When live instances disagree on `class`, the resolution SHALL report the class that requires the most care, in the order `write_nonidempotent`, `write_idempotent`, `read`, and `skew: true`. When no live instance lists it, the catalog schema and class SHALL be used. Retry defaults for a live operation SHALL come from the reporting instance with the lexicographically lowest instance ID. Different live retry policies SHALL mark the resolution `skew: true`.

#### Scenario: Operation not yet shipped

- **GIVEN** live YouTrack instances list `comment` and `get_issue` only
- **WHEN** a target `youtrack.link_issues` is resolved
- **THEN** it SHALL resolve `unknown`

#### Scenario: Mixed versions

- **GIVEN** instance A's `create_issue` schema requires `project`, instance B's also allows optional `marker`
- **WHEN** a call without `project` is checked
- **THEN** it SHALL be rejected as invalid under A's schema

#### Scenario: Class reported

- **GIVEN** at least one live YouTrack effector instance
- **WHEN** `youtrack.comment` is resolved while its live instances declare `write_nonidempotent`
- **THEN** the resolution SHALL be `available` with class `write_nonidempotent`

#### Scenario: Keyed module target resolved

- **GIVEN** a live host heartbeats `mod.aggregate.<instance>` with `callable: true` and `keyed: true`
- **WHEN** a process type declaring target `aggregate` (`AGG-2`) is loaded
- **THEN** `aggregate` SHALL resolve `available` with `keyed: true` and the type SHALL NOT be blocked under `REG-8`

#### Scenario: Core target resolved

- **GIVEN** at least one live host
- **WHEN** `store.scan` is resolved
- **THEN** it SHALL resolve `available` with class `read`

### Requirement: REG-7 — Module registration

A host that enables a callable process type SHALL heartbeat `mod.<type>.<instance>` as `{"v":1,"type","instance","def_rev","settings_revision","callable","keyed","targets","dynamic_targets","args_schema","output_schema"}` and SHALL write `module.<type>` in the catalog as `{"v":1,"type","def_rev","callable","keyed","targets","dynamic_targets","args_schema","output_schema"}` (no `instance`, no `settings_revision`) only at its startup, by `Create` when absent and otherwise by revision-conditioned update only when the stored `def_rev` differs from its own; heartbeats SHALL NOT write the catalog. During a rolling update the last-started host's `def_rev` therefore holds `module.<type>`, and that `def_rev` is the authority for consumer settings (`EFR-19`) and recurring-timer keys (`SCH-9`). `def_rev` SHALL be the first 16 hex characters of SHA-256 of the canonical definition; `args_schema` and `output_schema` are OPTIONAL fields of the process definition (`EFR-1`) using the `REG-3` keyword subset, and `keyed` is the definition's `keyed` flag (`EFR-27`, false when absent). A root (non-callable) process type SHALL also heartbeat its entry and write `module.<type>` with `callable: false` so operators see where it runs and the settings authority exists; it SHALL NOT be a call target and SHALL resolve `unknown` when called. Registering a module SHALL require only deploying its definition to a host (`HST-4`); no other process restarts.

#### Scenario: New module on a dedicated host

- **GIVEN** running hosts that do not load `lost_check`
- **WHEN** a new host Deployment that loads `lost_check` starts
- **THEN** `lost_check` SHALL resolve `available` within one heartbeat and processes declaring it SHALL be able to call it without restart

#### Scenario: Two hosts heartbeat without catalog churn

- **GIVEN** hosts A and B enable `closure` with the same `def_rev` and `module.closure` holds it
- **WHEN** both heartbeat for an hour
- **THEN** `module.closure` SHALL keep its revision

### Requirement: REG-8 — Load-time target check

When a host enables a process type it SHALL resolve every static target of `EFR-15`. A type with any `unknown` target SHALL be `blocked`: its consumer SHALL be created idempotently with the `EFR-19` settings, so that messages published meanwhile are retained for it, but SHALL NOT be fetched from, the host SHALL log ERROR `process blocked` with the type and the unknown targets, and types declaring a blocked type as a target SHALL be blocked with reason `target_blocked`. The host SHALL re-check blocked types on every registry or catalog change and start fetching as soon as all targets are known. A running type whose static target becomes `unknown` (for example after `aegis registry forget`) SHALL keep running; its calls to that target SHALL receive `target_unknown` under `REG-9`. A target that is `unavailable` SHALL NOT block; the host SHALL log WARN `target unavailable` once per type and target. At startup the host SHALL wait up to `registry.load_grace` (default 60 s) for its watch to deliver the initial registry before evaluating; blocking SHALL NOT stop the host or other types.

#### Scenario: Typo in a target

- **GIVEN** process `ticket_open` declares target `youtrak.create_issue`
- **WHEN** the host loads it
- **THEN** `ticket_open` SHALL be blocked with ERROR `process blocked` naming `youtrak.create_issue`, consumer `proc-ticket_open` SHALL exist without being fetched from, and other types SHALL start

#### Scenario: Effector starts after the host

- **GIVEN** `enrich` is blocked because target `grafana.render_panel` is unknown on a fresh installation
- **WHEN** the Grafana effector registers its manifest
- **THEN** the host SHALL start fetching from `proc-enrich` without a restart, including the events published while it was blocked

### Requirement: REG-9 — Run-time target check

At every transition commit, before writing the record, the runtime SHALL resolve every call's target, validate its `args` against the resolved schema and apply this table without evaluating CEL again:

| Resolution | Behaviour |
|---|---|
| `available`, args valid | the command is placed in `pending` (`EFR-8`) |
| args invalid | no command; synthetic result `failed`, class `invalid`, code `args_schema` |
| `unknown` | no command; synthetic result `failed`, class `precondition`, code `target_unknown` |
| `unavailable`, call `on_unavailable: "fail"` | no command; synthetic result `failed`, class `precondition`, code `target_unavailable` |
| `unavailable`, `on_unavailable: "queue"` (default) | the command is placed in `pending`; it waits in the target's consumer until an instance starts or its deadline passes |

A synthetic result SHALL arm the slot like a real call (generation, `cmd_id`, deadline timer), SHALL be an `EFC-3` envelope with `attempts: 0`, SHALL be placed in `pending` as a publication on `aegis.res.<caller type>` with message id `res:<cmd_id>`, and SHALL be applied as an ordinary result in a later delivery (`EFR-12`). The runtime SHALL log WARN `call rejected` with type, pid, slot, target and code.

#### Scenario: CEL calls an operation that does not exist

- **GIVEN** process `commands` dynamically calls `youtrack.reopen`, which no manifest lists
- **WHEN** the transition commits
- **THEN** no command SHALL be published, the slot SHALL receive a result with class `precondition` and code `target_unknown`, and the process SHALL continue

#### Scenario: Effector restarting

- **GIVEN** target `youtrack.comment` is `unavailable` and the call does not set `on_unavailable`
- **WHEN** the transition commits
- **THEN** the command SHALL be published and SHALL be executed if a YouTrack effector instance starts before the slot deadline

### Requirement: REG-10 — Registry is not a trigger

A registry or catalog write SHALL NOT start, signal or resume any process. Its only effects SHALL be the reader-side resolution state of `REG-6` and the blocking of `REG-8`. A command that waits for an unavailable target SHALL be started by the effector's consumer delivery, and a slot waiting for it SHALL end only by a result, a deadline timer or a cancellation.

#### Scenario: Effector returns

- **GIVEN** a slot waits for a queued `youtrack.comment` command
- **WHEN** a YouTrack effector instance registers
- **THEN** the slot SHALL change only when the effector's result arrives on `aegis.res.<caller type>`

### Requirement: REG-11 — Registry inspection

Every host SHALL serve read-only `GET /v1/registry` on its admin listener returning its current view: per target and module the resolution state, live instances, versions, `skew` and blocked process types. The endpoint SHALL contain no secret, schema defaults excepted.

#### Scenario: Operator checks a target

- **GIVEN** a live YouTrack effector instance listing `create_issue`
- **WHEN** an operator requests `/v1/registry` from any host
- **THEN** `youtrack.create_issue` SHALL appear with its state and live instance ids

### Requirement: REG-12 — Registry outcome records

Hosts SHALL log INFO `target available` and WARN `target unavailable` on each state change of a target used by a loaded type, and effectors and hosts INFO `registered` and INFO `deregistered` with instance, target or type and version. Records SHALL contain no schema bodies.

#### Scenario: Effector lost

- **GIVEN** hosts loading types that call `youtrack.*` and one live `eff.youtrack.*` entry
- **WHEN** the last live `eff.youtrack.*` entry expires
- **THEN** each host that loads a type calling `youtrack.*` SHALL log one WARN `target unavailable` for target `youtrack`

### Requirement: REG-13 — Time base

Every duration, expiry and liveness decision that involves more than one instance SHALL be judged against server time: the server timestamps of KV revisions and stream messages (`STR-5`), estimated by a reader as in `REG-5`. This covers registry liveness (`REG-5`), timer due times and leases (`SCH-*`), lock expiry in `aegis_locks`, reconcile grace (`EFC-6`) and slot deadlines (`EFR-10`). The single exception SHALL be the rate limiter (`RLM-4`), whose records use writers' wall clocks corrected by the skew each instance measures on its own writes against `entry.Created`. No other component SHALL use a writer's wall clock for a decision another instance relies on; a local wall clock MAY be used for logs, metrics and values that only the same instance reads.

#### Scenario: Skewed host clock

- **GIVEN** host A's wall clock runs 90 s ahead of the NATS server and an effector entry was last written 20 s ago by server time
- **WHEN** host A evaluates the entry's liveness
- **THEN** it SHALL judge the entry live, as every other host does

#### Scenario: Limiter is the exception

- **GIVEN** an effector instance whose wall clock is skewed against the server
- **WHEN** an effector refills a token bucket in `aegis_rate`
- **THEN** it SHALL use its skew-corrected wall clock under `RLM-4`, and no other `aegis_*` record decision SHALL use a writer clock

### Requirement: REG-14 — Built-in core targets

Every host SHALL serve three core targets, executed by the host itself under the effector contract (`EFC-1`…`EFC-17`) through consumers `eff-store-get`, `eff-store-scan` and `eff-objects-put` shared by all hosts, registered like an effector manifest: each host SHALL write `manifest.store` and `manifest.objects` in `aegis_catalog` under `REG-4` with its own build version, heartbeat `eff.store.<instance>` and `eff.objects.<instance>` under `REG-5`, and the targets SHALL be resolved by `REG-6` and checked by `REG-8` and `REG-9` like any other target. No effector SHALL register targets `store` or `objects` (`REG-3`). The operations SHALL be:

| Operation | Class | Args | Output |
|---|---|---|---|
| `store.get` | `read` | `{bucket_alias, key}` | `{outcome: "found", value, revision}` or `{outcome: "absent"}` |
| `store.scan` | `read` | `{bucket_alias, prefix, cursor, limit}` | `{outcome: "page", items: [{key, value, revision}], next_cursor}` |
| `objects.put` | `write_idempotent` | `{name, content_ref \| content, ttl?}` | `{outcome: "stored", ref}` |

`bucket_alias` SHALL be one of the closed list `data` (the bucket named by `nats.kv_bucket`), `proc` (`aegis_proc`) and `effects` (`aegis_effects`); a raw bucket name or any other alias SHALL fail `invalid` `args_schema`. `key` and `prefix` SHALL match `[A-Za-z0-9._:=-]{1,256}` (`prefix` MAY be empty only with alias `proc` or `effects`). `store.scan` SHALL return keys in ascending byte order, at most `limit` items (1…500, default 100), `cursor` null or the opaque `next_cursor` of the previous page, and `next_cursor` null on the last page; a page is a consistent read of each item, not a snapshot of the prefix. The scan SHALL apply a 192 KiB JSON sizing threshold in addition to the item limit: once the page has an item, it SHALL stop before adding an item that would cross the threshold including the continuation cursor. The next page SHALL resume after the last returned key. A first item's own encoding larger than 192 KiB SHALL fail `limit` `too_large`. `value` SHALL be the stored JSON value, or `{"b64": <base64>}` for a value that is not JSON. `objects.put` SHALL store `content` (at most 192 KiB, inline) or copy an existing object named by `content_ref` into Object Store `aegis_blobs` under `<caller type>/<name>` (`name` matching `[a-z0-9][a-z0-9._/-]{0,127}`, not ending in `/` and with no empty, `.` or `..` path segment, so that `reconcile/<run>.json` is valid, `RCN-6`), with optional `ttl` from 1 h to the bucket TTL (`IF-14`, 7 d) recorded as metadata `expires_at`; an absent `ttl` SHALL mean the bucket TTL, so an object such as a reconciliation report lives 7 d in `aegis_blobs` (`RCN-7`); a second put of the same name and content SHALL return the same `ref` without a new write, a put of the same name with different content SHALL fail `precondition` `name_conflict`, and its reconciliation is the object's info by name and digest (`REG-3`). Core targets SHALL write nothing but `aegis_blobs` objects and their own `sent.`/`done.` keys. Every call target used by a process definition SHALL be one of: an operation of a registered effector manifest (`grafana.search`, `grafana.dashboard`, `grafana.render_panel`, `metrics.query`, `metrics.query_range`, `logs.query_range`, `alerts.snapshot` under `PRIM-1`; the `youtrack.*` operations of `YTE-1`), one of the three core operations above, or a callable module registered under `REG-7` (for example the keyed module `aggregate`, `AGG-2`); any other name SHALL resolve `unknown`.

#### Scenario: Reconciliation lists links

- **GIVEN** 1,200 small entries under `link.` in the data bucket whose pages of 500 fit the byte threshold
- **WHEN** a module calls `store.scan` with `{bucket_alias: "data", prefix: "link.", cursor: null, limit: 500}` and follows `next_cursor`
- **THEN** it SHALL receive three pages of 500, 500 and 200 items, the last with `next_cursor` null

#### Scenario: Raw bucket name refused

- **GIVEN** a live host serving the core targets
- **WHEN** a transition calls `store.get` with `bucket_alias: "aegis_registry"`
- **THEN** the call SHALL receive a synthetic result `failed`, class `invalid`, code `args_schema` (`REG-9`) and nothing SHALL be read

#### Scenario: Reconciliation report stored without ttl

- **GIVEN** a `reconcile` process calls `objects.put` with `{name: "reconcile/r-20261123.json", content}` and no `ttl`
- **WHEN** the host executes the command
- **THEN** the object SHALL be stored as `reconcile/reconcile/r-20261123.json` in `aegis_blobs` with `expires_at` 7 d after the write, and the result SHALL be `{outcome: "stored", ref}`

#### Scenario: Core targets are not blocked at load

- **GIVEN** a process type declaring static targets `store.get` and `objects.put`
- **WHEN** a host loads it after its own core targets registered
- **THEN** the type SHALL NOT be blocked under `REG-8`
