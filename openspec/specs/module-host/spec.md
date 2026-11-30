# module-host Specification

## Purpose

Define the module host: the process that runs CEL process types (modules and roots) as goroutines, the core `ingest` stage, the scheduler, the advisory bridge and the outbox relay; how several host instances share one durable consumer per type without conflicting; and how every hop in the system is triggered.

## Requirements

### Requirement: HST-1 — Host role

A host instance SHALL load process definitions and, during migration, ordered procedures from `procedures.dir`, run each enabled process type as a pool of goroutines fetching from that type's shared durable consumer, run the `ingest` stage (`ING-9`), and take part in the scheduler lease (`SCH-2`), the outbox sweep lease (`OBX-5`) and the advisory bridge (`SCH-6`). A host SHALL NOT serve hooks and SHALL NOT call external systems; all external effects SHALL go through effector commands (`EFC-1`).

#### Scenario: Host makes no external call

- **GIVEN** a host running `enrich` and the closure module
- **WHEN** they process events
- **THEN** the host's only network peer SHALL be NATS

### Requirement: HST-2 — Shared consumers

All host instances that enable a process type SHALL fetch from the same durable consumer `proc-<type>` (`EFR-2`), created idempotently by any of them with the `EFR-19` settings. Each instance SHALL fetch at most `host.types.<type>.concurrency` (1…32, default 4) messages at once; the consumer-wide `MaxAckPending` SHALL be `host.types.<type>.max_in_flight` (1…256, default 32). A host SHALL NOT assume that events of one pid reach the same instance or arrive in order; correctness SHALL rest on revision CAS (`EFR-7`), slot generations (`EFR-12`) and event deduplication (`EFR-13`).

#### Scenario: Two hosts, same pid

- **GIVEN** hosts A and B both receive an event for pid P at the same time
- **WHEN** both commit against revision 7
- **THEN** exactly one commit SHALL succeed, the other SHALL re-read revision 8 and re-evaluate its event under `EFR-7`

#### Scenario: Host dies holding a delivery

- **GIVEN** host A fetched event E and is killed before acknowledging
- **WHEN** `AckWait` passes
- **THEN** E SHALL be redelivered to host B and applied once

### Requirement: HST-3 — Type selection per host

A host SHALL enable the process types listed in `host.enable` (each entry a type name), or every loaded type when `host.enable` is `["*"]` (default); per-type tuning stays under the map `host.types.<type>` (`HST-2`). A listed type that is not loaded SHALL stop startup. A type that is enabled on no live host SHALL resolve `unavailable` as a module target (`REG-6`). Hosts with different type lists MAY run at the same time.

#### Scenario: Dedicated Grafana-library host

- **GIVEN** host Deployment `host-grafana` with `host.enable: [context_alert, panel_render_attach, panel_resolve]`
- **WHEN** it starts
- **THEN** it SHALL fetch only from those three consumers

### Requirement: HST-4 — Definition set and rollout skew

All host instances that enable a type SHOULD load the same `def_rev` (`REG-7`); a documented exception is a rolling update. A host that sees a live `mod.<type>.*` entry with a different `def_rev` SHALL log WARN `definition skew` with both revisions and SHALL keep processing. The process record SHALL store the `def_rev` of the host that created it and of the host that last committed it; definitions SHALL be written so that a record created under the previous revision is valid input for the new one. Settings and definitions remain loaded at startup only (`EFR-22`); the default way to change them SHALL be a rolling restart of hosts one by one under this skew rule, which with at least two hosts causes no processing gap. This is a deliberate non-change of the goal item «настройки только через рестарт»: the owner confirmed rolling restart (Q-2909): hot reload of settings or definitions and registering modules at runtime are not provided, while effectors are added at runtime by starting them (`REG-3`); any later hot reload SHALL keep this skew rule.

#### Scenario: Rolling update of a module

- **GIVEN** hosts A (rev r1) and B (rev r2) both enable `closure`
- **WHEN** both process events during the rollout
- **THEN** both SHALL log `definition skew` once and the records SHALL record the committing `def_rev`

#### Scenario: Settings change without restart

- **GIVEN** a running host whose settings file is changed on disk
- **WHEN** no restart happens
- **THEN** the host SHALL keep the settings it loaded at startup

### Requirement: HST-5 — Trigger rule

Every transition of every process and every stage execution SHALL be started by exactly one of: a stream message delivered by a durable consumer (hook message, alert event, domain event, command, result, waiting signal, process signal), or a timer event published by the scheduler (`SCH-3`). A KV write, a registry change or an Object Store write SHALL NOT start, resume or signal any processing. Forced reconciliation SHALL enter only as a message on the declared subject `aegis.reconcile.request`, published by a command module or an operator and consumed by the reconciliation gate (`RCN-1`); recurring reconciliation SHALL enter only as the `SCH-9` timer `aegis.timer.reconcile_gate`, and start-time reconciliation only as `aegis.host.started` (`HST-6`). Every message that must cause processing SHALL be published either directly after an acknowledged commit with a fixed message id or through a `pending` list (`EFR-8`) or an outbox entry (`OBX-1`).

#### Scenario: Open state written, nothing published

- **GIVEN** a module writes a link value to KV and its transition publishes no event
- **WHEN** the write commits
- **THEN** no other module SHALL run because of that write

### Requirement: HST-6 — Readiness and graceful stop

A host SHALL report ready only after its registry watch delivered the initial view, its non-blocked consumers are fetching and its heartbeats succeed. A required process consumer whose first pull is not held by NATS within five seconds SHALL fail host startup. If a previously blocked type becomes eligible while the host is already ready, the same first-pull timeout SHALL defer the type until the next registry update while the host stays ready. Once ready, the host SHALL publish once per start the event `aegis.host.started` `{"v":1,"instance":<instance id, REG-2>,"at":<RFC 3339 UTC ms>}` with message id `host-started:<instance>`, retried under `IF-11` until acknowledged; a host that fails to publish it SHALL stay ready and log WARN `host start event failed`. The event is a trigger for processes that declare it (the reconciliation gate, `RCN-1`), which SHALL rate-limit it themselves (the gate's `min_interval`, `RCN-2`); the host attaches no other meaning to it. On termination it SHALL stop fetching, drain in-flight deliveries within `host.drain` (default 25 s). After drain, unfinished work SHALL be cancelled and unsettled deliveries SHALL remain eligible for redelivery (`IF-24`). The host SHALL then use a separate five-second budget to flush its pending items, stop components and release leases (`SCH-2`, `OBX-5`), and delete its registry keys before process exit (`IF-21`).

#### Scenario: Leader host stops

- **GIVEN** host A holds the scheduler lease
- **WHEN** A is terminated
- **THEN** A SHALL release the lease before exit and another host SHALL acquire it without waiting for the lease end

#### Scenario: Three hosts start together

- **GIVEN** hosts A, B and C start within one minute
- **WHEN** each becomes ready
- **THEN** three messages `host-started:<A>`, `host-started:<B>`, `host-started:<C>` SHALL be stored and at most one reconciliation run SHALL follow within the gate's `min_interval`

### Requirement: HST-7 — Scaling signal

Every host SHALL expose per type the consumer's pending and ack-pending counts and the local in-flight count on its metrics endpoint, so that the number of host replicas can be scaled by consumer backlog. Scaling host replicas up or down SHALL require no configuration change and SHALL lose no delivery. The supported production deployment SHALL run at least two host instances enabling every type (`EFR-24`), so that a rolling restart (`HST-4`) or the loss of one host leaves every type served.

#### Scenario: Scale from 2 to 4 hosts

- **GIVEN** two hosts enabling every type and a growing consumer backlog
- **WHEN** two more host replicas start under backlog
- **THEN** they SHALL fetch from the same consumers and the backlog SHALL be shared without duplicate commits

### Requirement: HST-8 — Combined role for development

A single binary SHALL be able to run `--roles ingress,host` or all roles including built-in effectors in one process for development and tests; each role SHALL then keep its own contract (ingress still writes no KV, effectors still consume their own consumers). Production SHALL run each role as a separate Deployment.

#### Scenario: Local run

- **GIVEN** a development machine with one test NATS server
- **WHEN** `aegis --roles ingress,host,effector:youtrack` starts against a test NATS
- **THEN** a hook SHALL travel ingress → stream → host → command → effector exactly as across separate processes

### Requirement: HST-9 — Shadow subject rewriting

A host with `host.mode: shadow` (`IF-18`) SHALL rewrite every subject a loaded definition declares or uses — start, signal and timer subjects, published event subjects, command subjects `aegis.cmd.<target>.<op>`, result and waiting-signal subjects, and the core subjects of `ING-9` and `HST-6` — by replacing the leading `aegis.` with `aegis.shadow.` (for example `aegis.alert` → `aegis.shadow.alert`), and SHALL derive consumer names and filters from the rewritten subjects. Rewriting SHALL be done once by the host when it loads definitions; definitions SHALL NOT carry the prefix, and a definition that declares a subject beginning with `aegis.shadow.` SHALL stop startup naming the file. Message ids SHALL NOT be rewritten. In shadow mode KV and Object Store access SHALL go to the buckets of `host.shadow.buckets`. A host in `normal` mode SHALL NOT subscribe to or publish on `aegis.shadow.>`. Shadow ingress uses `ingress.subject_prefix` for the same purpose (`IF-18`). `MIG-4` relies on this requirement.

#### Scenario: Same definition in both modes

- **GIVEN** the closure definition declares start subject `aegis.in.youtrack.state` and target `youtrack.set_state`
- **WHEN** it is loaded by a host in `shadow` mode
- **THEN** the host SHALL consume `aegis.shadow.in.youtrack.state` and publish commands on `aegis.shadow.cmd.youtrack.set_state`, while a `normal` host loading the same file uses the unprefixed subjects

#### Scenario: Prefix in a definition

- **GIVEN** a host in any mode loading definitions
- **WHEN** a definition declares the signal subject `aegis.shadow.sig.closure`
- **THEN** host startup SHALL fail naming the file
