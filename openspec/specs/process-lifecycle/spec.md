# Process Lifecycle Specification

## Purpose

Define configuration, safe startup and readiness, shared HTTP service behaviour, structured process logging and clean or failed termination.

## Requirements

### Requirement: IF-15 — Startup order

Change (against the enrichment version): startup order is defined per role; cross-role order is replaced by registry resolution (`REG-8`) because roles start independently.

Each role SHALL start in this order and report ready only at the end. Ingress: load configuration and secrets, connect to NATS, check the stream and the existence of `stage-ingest` (`IF-14`, `ING-9`; startup SHALL fail naming `stage-ingest` when it is absent), open the HTTP listener; ingress writes no registry key (`ING-1`). Host: load definitions and procedures, connect, ensure storage, start the registry watch and wait for `registry.load_grace` or the initial view, register modules (`REG-7`), write registrations (`EFC-15`), start the advisory bridge, contend for the scheduler and sweep leases, start the `ingest` stage, create every enabled type's process consumer and fetch from those whose targets are known and whose registrations are accepted, start procedure consumers, open the admin listener, report ready and then publish `aegis.host.started` (`HST-6`). Effector: `EFC-16`. No role SHALL wait for another role to be running before becoming ready, except as `REG-8` and `EFC-15` gate individual process types.

On a fresh installation `aegis provision` SHALL run before the first ingress starts. It checks stores without changing their settings (`IF-14`) and ensures `stage-ingest` and the process consumers it provisions, including `proc-closure` when the `closure` definition is installed. It skips process definitions whose subjects are reserved for takeover on migration installations (`MIG-3` step 5). On a fresh installation the native host SHALL ensure the required skipped consumers in normal mode. The normal host starts fetching for `proc-closure` when enabled and ready under this requirement. Operators SHALL connect hook sources only after verifying the required durables and that the hosts are fetching for the required registered types.

#### Scenario: Fresh hook admission

- **GIVEN** an empty v2 installation where provision created `stage-ingest` and skipped `proc-link` and `proc-ticket`
- **WHEN** the operator prepares to connect the hook sources
- **THEN** the sources SHALL stay disconnected until normal hosts have ensured the skipped consumers and all required types are fetching

#### Scenario: Host before effectors

- **GIVEN** a fresh installation where hosts start before any effector
- **WHEN** a host starts
- **THEN** it SHALL become ready with types calling effectors blocked, and SHALL start them when the effectors register

#### Scenario: Successful startup

- **GIVEN** valid configuration, procedures and reachable dependencies
- **WHEN** an instance of any role starts
- **THEN** its startup steps SHALL complete before it reports ready and before any HTTP request is accepted

### Requirement: IF-16 — Unreachable NATS at startup

If NATS cannot be reached within the bounded startup connection period, startup SHALL fail with exit status 1 and SHALL NOT open the HTTP listener.

#### Scenario: NATS remains unreachable

- **WHEN** the process cannot establish its startup NATS connection
- **THEN** its last process record SHALL be `start failed` and its exit status SHALL be 1

### Requirement: IF-17 — NATS loss while running

While NATS is temporarily unavailable, store and bus calls SHALL fail within their bounds or succeed after client reconnection. A terminal NATS connection closure SHALL stop the running process as an error.

#### Scenario: Connection closes terminally

- **GIVEN** the process has reached the listening state
- **WHEN** the NATS client reports a terminal connection failure
- **THEN** the process SHALL stop with the runtime-failure outcome

### Requirement: IF-18 — Configuration contract

Change (against the enrichment version): v2 supersedes the enrichment single-replica clause (the one-replica deployment of `EFR-24` in the enrichment text), since every role runs multi-instance (`EFR-24`: three ingress replicas, at least two hosts, at least one instance per effector target); one YAML schema with a role section; `effectors.<target>.<op>` blocks move from the core to each effector's own configuration and no longer enable anything in hosts; new keys for ingress, hosts and registry.

The enrichment clause that the supported deployment is one replica SHALL NOT apply: every role MAY run with several instances (`EFR-24`), and no configuration key selects a single-replica mode. Every role SHALL read `nats.url`, `nats.user`, `nats.stream`, `nats.replicas` (`STR-4`), `nats.duplicate_window` (`IF-7`), `NATS_PASSWORD` and the telemetry keys `telemetry.traces.exporter`, `telemetry.traces.endpoint`, `telemetry.traces.protocol`, `telemetry.traces.sample_ratio` and `telemetry.service_name` (`OBS-1`); the role is selected by `--roles` (`HST-8`). Ingress SHALL additionally read `http.listen`, `ingress.dedup_window` (`ING-5`), `ingress.drain` (`ING-8`), `admin.listen` (`IF-19`, `OBS-8`), `ingress.subject_prefix` (default `aegis.`; `aegis.shadow.` only for the shadow ingress of `MIG-4`) and `ingress.sources.<source>` blocks with `auth.kind`, `auth.header` (for `header`), `auth.secret_files` (map of principal name to absolute file path), `max_body`. Telegram ingress sources (`bots.<bot>`) are out of this change (TODO) and SHALL NOT be read. Hosts SHALL additionally read `nats.kv_bucket`, `nats.records_bucket`, `procedures.dir`, `host.enable` (`HST-3`), `host.types.<type>.concurrency`, `host.types.<type>.max_in_flight`, `host.drain`, `host.mode` (`normal` or `shadow`; subject rewriting in `HST-9`) and `host.shadow.buckets`, `nats.max_bytes.<store>` (`IF-14`), `admin.listen`, `outbox.orphan_after`. Hosts and effectors SHALL read `registry.heartbeat`, `registry.ttl` and hosts `registry.load_grace` (`REG-5`, `REG-8`). An effector SHALL read `admin.listen` (`IF-19`), its own `effector.target`, a per-instance `concurrency` per operation (overriding the manifest default within the ranges of the enrichment `IF-18`; other limits come only from the manifest, `EFC-5`), its upstream base URL and credential sources (for YouTrack `youtrack.base_url`, `youtrack.token_file` or `YOUTRACK_TOKEN`; for Grafana the `grafana.*` keys of the enrichment `IF-18`). A host SHALL NOT read external credentials and SHALL start without any. Missing, empty, duplicate or malformed required values SHALL stop startup naming keys, never values. Unknown keys SHALL be ignored. Configuration SHALL be read at startup only for every role; a change takes effect by a rolling restart (`HST-4`, `ING-8`, `EFC-16`). This is the owner's decision (Q-2909): definitions and settings change by a rolling restart of hosts one by one, and an effector is added at runtime by starting it (it registers its manifest, `REG-3`); no hot reload is provided.

#### Scenario: Host without YouTrack token

- **GIVEN** a host configuration without `YOUTRACK_TOKEN` or `youtrack.token_file`
- **WHEN** the host starts
- **THEN** startup SHALL succeed

#### Scenario: Two hosts with one configuration

- **GIVEN** two host instances started from the same configuration
- **WHEN** both start
- **THEN** both SHALL become ready and no startup check SHALL reject the second instance as a second replica

#### Scenario: Ingress source without secret

- **GIVEN** `ingress.sources.youtrack.auth.kind: header` and no `auth.secret_files`
- **WHEN** ingress starts
- **THEN** startup SHALL fail naming `ingress.sources.youtrack.auth.secret_files`

#### Scenario: Required secret is missing

- **WHEN** `NATS_PASSWORD` is empty, or for the YouTrack effector `YOUTRACK_TOKEN` is empty and `youtrack.token_file` is unset
- **THEN** startup SHALL fail naming the variable and SHALL NOT expose any configured value

#### Scenario: URLs and listener are valid

- **WHEN** `nats.url` uses `nats` or `tls` with a host, `youtrack.base_url` uses `http` or `https` with a host, and `http.listen` is a valid host and decimal port
- **THEN** form validation SHALL accept those values

### Requirement: IF-19 — Shared HTTP service

Change (v1): the hook router belongs to ingress only and serves the `ING-2` routes; hosts and effectors serve only admin endpoints.

Ingress SHALL route by exact escaped path without path cleaning, serve the routes of `ING-2` and `GET /readyz`, `GET /livez`, return `405` with `Allow: POST` for another method on a hook route and `404` for an unserved path, with a ten-second header-read timeout and concurrent requests. Ingress SHALL also open `admin.listen` serving only `GET /readyz`, `GET /livez` and `GET /metrics` (`OBS-8`); the hook listener `http.listen` SHALL NOT serve `/metrics`. Hosts and effectors SHALL serve on `admin.listen` only `GET /readyz`, `GET /livez`, `GET /metrics` and, on hosts, `GET /v1/registry`.

#### Scenario: Ingress metrics on the admin listener

- **WHEN** `GET /metrics` is sent to ingress's `admin.listen` and to its `http.listen`
- **THEN** the admin listener SHALL return the metrics and the hook listener SHALL return `404`

#### Scenario: Hook sent to a host

- **WHEN** a request for `/v1/alertmanager` reaches a host's admin listener
- **THEN** it SHALL return `404`

#### Scenario: Unclean path

- **WHEN** a request path is not exactly a registered escaped path
- **THEN** the router SHALL NOT normalize it into a registered endpoint and SHALL return `404`

### Requirement: IF-20 — Structured and secret-safe logs

Every process log record SHALL be one JSON object on one line with its required level, message and fields. Logs and error texts SHALL NOT contain request bodies, credentials, tokens or other configured secret values. The same prohibition SHALL apply to effector commands, results, dead letters and effect records (`done.<cmd_id>`, `sent.<cmd_id>`) and to tokens read from files; effector log records, error texts and `sent.<cmd_id>` records SHALL also omit response bodies, comment text, image bytes and query label values (PRIM-18).

#### Scenario: Configuration fails with a secret present

- **WHEN** startup reports an invalid configuration
- **THEN** the JSON error record SHALL name the affected key without including secret values

#### Scenario: Token file reload fails

- **GIVEN** `grafana.token_file` is configured
- **WHEN** a re-read finds invalid content
- **THEN** the warning record SHALL name the key and SHALL NOT include any file content

#### Scenario: Effector write record

- **GIVEN** a `youtrack.comment` command is about to post
- **WHEN** the effector creates `sent.<cmd_id>`
- **THEN** the record SHALL hold the issue and the marker and SHALL NOT hold the comment text or the token

#### Scenario: Datasource kind key is not part of the contract

- **GIVEN** `grafana.datasources.vm.uid` is set and `grafana.datasources.vm.type: metrics` and `effectors.preflight.logs_selector` are also present
- **WHEN** the process starts
- **THEN** both keys SHALL be ignored as unknown keys and the kind of alias `vm` SHALL be derived from the templates and operations registered for it

#### Scenario: Process calls an unconfigured operation

- **GIVEN** a loaded process calls `metrics.query` and no `effectors.metrics.query` block is configured
- **WHEN** the core starts
- **THEN** startup SHALL fail naming the process and the operation

### Requirement: IF-21 — Process exit and graceful stop

Change (against the enrichment version): the single ten-second drain of the one core process is replaced by the role-specific drain (`ING-8`, `HST-6`, `EFC-16`); the instance's registry keys are deleted and every held lease (not only `scheduler`) is released before NATS closes.

Startup failure SHALL exit 1 with final record `start failed`. A SIGTERM or SIGINT after startup SHALL run the role's drain (`ING-8`, `HST-6`, `EFC-16`), release every held lease (`scheduler`, `outbox-sweep`, `yt.<issue>`, `ytc.<h>`) by a revision-conditioned delete (`STR-2`), delete the instance's registry keys, close NATS and exit 0 with final record `stopped`. A signal during startup SHALL exit 0 with `stopped before start completed`. The process SHALL await the host's post-drain steps (`HST-6`) and the effector's bounded settlement and deregistration (`EFC-16`) before closing their NATS connections, including when the initial drain budget was exhausted.

#### Scenario: Effector SIGTERM

- **WHEN** an effector with one attempt in flight receives SIGTERM
- **THEN** it SHALL finish or negatively acknowledge the attempt, delete `eff.<target>.<instance>` and exit 0

#### Scenario: SIGTERM while listening

- **WHEN** a running ingress instance receives SIGTERM
- **THEN** it SHALL perform its drain (`ING-8`) and exit 0 after logging `stopped`

### Requirement: IF-22 — Terminal runtime failure

A terminal failure of a running component after readiness SHALL stop the process with exit status 1 and final record `stopped on error`. Running components include the HTTP server, every consumer loop, the outbox relay, the scheduler and the advisory bridge.

#### Scenario: HTTP serve loop ends unexpectedly

- **WHEN** the HTTP server terminates independently after startup
- **THEN** the process SHALL report a runtime error and exit 1

#### Scenario: Relay ends unexpectedly

- **GIVEN** the process is ready
- **WHEN** the outbox relay, scheduler or advisory bridge loop ends without a stop request
- **THEN** the process SHALL exit 1 with `stopped on error`
