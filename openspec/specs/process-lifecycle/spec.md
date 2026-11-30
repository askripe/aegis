# Process Lifecycle Specification

## Purpose

Define configuration, safe startup and readiness, shared HTTP service behaviour, structured process logging and clean or failed termination.

## Requirements

### Requirement: IF-15 — Startup order

The core SHALL load procedures, modules and processes, connect to NATS, ensure storage and then start, in this order: the outbox relay, the scheduler and advisory bridge, all effector consumers, all process consumers, and all procedure consumers, before opening the HTTP listener. Settings-derived registrations (`EFC-15`) SHALL be handed to their effectors before any effector consumer starts. Components that are not configured and process types disabled under `EFR-22` SHALL be skipped.

#### Scenario: Successful startup

- **GIVEN** valid configuration, procedures and reachable dependencies
- **WHEN** the process starts
- **THEN** consumers SHALL be ready before the `listening` record and before any HTTP request is accepted

#### Scenario: Effectors before callers

- **GIVEN** process `enrich` calls effector operation `grafana.render_panel`
- **WHEN** the core starts
- **THEN** consumer `eff-grafana-render_panel` SHALL be ready before consumer `proc-enrich`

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

The process SHALL read `nats.url`, `nats.user`, `nats.stream`, `nats.kv_bucket`, `nats.records_bucket`, `http.listen`, `youtrack.base_url` and `procedures.dir` from the configured YAML file and `NATS_PASSWORD` from the environment. The YouTrack token SHALL come from the file named by `youtrack.token_file` when that key is set, otherwise from the `YOUTRACK_TOKEN` environment variable (`YT-18`, `PRIM-19`). The process SHALL additionally read these optional keys:

- `effectors.<target>.<op>.concurrency` (1…32, default 1), `.attempt_timeout` (1 s…10 min, default 10 s), `.max_attempts` (1…20, default 5), `.backoff` (default 2 s) and `.backoff_max` (≥ `backoff`, default 60 s); `<target>` and `<op>` SHALL match `[a-z][a-z0-9_]{0,30}` and `<target>` SHALL NOT be `proc`. A configured `effectors.<target>.<op>` block SHALL enable that effector operation; an operation without a block SHALL NOT be consumed, and there SHALL be no other enabling key;
- `outbox.orphan_after` (default 900 s, minimum 600 s, `OBX-3`);
- `grafana.base_url` (`http` or `https` with a host), `grafana.org_id` (positive integer), `grafana.token_file` (absolute path readable at startup) or the variable `GRAFANA_TOKEN`, `grafana.render_scale` (integer 1…3, default 1), `grafana.datasources.<alias>.uid` (`[A-Za-z0-9_-]{1,40}`) with `<alias>` matching `[a-z][a-z0-9_]{0,30}`;
- `youtrack.token_file` (absolute path readable at startup);
- `effectors.preflight_interval` (1 min…1 h, default 5 min), `effectors.preflight.dashboard_uid`, `effectors.preflight.panel_id` (positive integer), `effectors.preflight.youtrack_issue` (a readable issue id).

`grafana.base_url`, `grafana.org_id`, one Grafana token source and at least one datasource alias with `uid` SHALL be required when any operation of target `grafana`, `metrics`, `logs` or `alerts` is configured; which Grafana token source is used when both are set SHALL follow `PRIM-19`. An absent `effectors.preflight.*` key SHALL NOT stop startup. Query templates SHALL NOT be configuration keys; they are registered from process settings (`EFC-15`). There SHALL be no datasource kind key and no logs-probe selector key: the kind of a datasource alias SHALL be derived from the registered templates and operations that reference it (`PRIM-24`), and the logs check of the preflight SHALL use a query that may return an empty result (`PRIM-20`). A loaded process that calls an effector operation that is not configured SHALL fail startup (`EFR-15`). Missing, empty, duplicate or malformed required values SHALL stop startup while naming keys or variables, never secret values or file contents. Unknown keys SHALL be ignored.

#### Scenario: Required secret is missing

- **WHEN** `NATS_PASSWORD` is empty, or `YOUTRACK_TOKEN` is empty and `youtrack.token_file` is unset
- **THEN** startup SHALL fail naming the variable and SHALL NOT expose any configured value

#### Scenario: URLs and listener are valid

- **WHEN** `nats.url` uses `nats` or `tls` with a host, `youtrack.base_url` uses `http` or `https` with a host, and `http.listen` is a valid host and decimal port
- **THEN** form validation SHALL accept those values

#### Scenario: Malformed effector setting

- **WHEN** `effectors.grafana.render_panel.max_attempts` is `0`
- **THEN** startup SHALL fail naming that key

#### Scenario: Orphan grace too short

- **WHEN** `outbox.orphan_after` is `300s`
- **THEN** startup SHALL fail naming that key

#### Scenario: No effector configured

- **GIVEN** no `effectors.*`, `grafana.*` or `GRAFANA_TOKEN` is configured
- **WHEN** the process starts
- **THEN** startup SHALL succeed exactly as in v1 and no effector consumer SHALL be created

#### Scenario: Grafana operation without token

- **GIVEN** `effectors.grafana.render_panel` is configured
- **WHEN** neither `GRAFANA_TOKEN` nor `grafana.token_file` is set
- **THEN** startup SHALL fail naming both and SHALL NOT expose any value

#### Scenario: Former enabling list is ignored

- **GIVEN** a configuration with `effectors.enabled: [grafana]` and no `effectors.<target>.<op>` block
- **WHEN** the process starts
- **THEN** `effectors.enabled` SHALL be ignored as an unknown key and no effector operation SHALL be enabled

#### Scenario: Preflight keys absent

- **GIVEN** `effectors.grafana.render_panel` is configured and no `effectors.preflight.*` key is set
- **WHEN** the process starts
- **THEN** startup SHALL succeed

### Requirement: IF-19 — Shared HTTP service

The core SHALL route by exact escaped path without path cleaning. It SHALL serve the two current POST endpoints, return `405` with `Allow: POST` for another method on a served path, and return `404` for an unserved path. The server SHALL have a ten-second header-read timeout and no body-read, write or idle timeout. Independent requests SHALL be allowed to run concurrently.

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

Startup failure SHALL exit 1 with final record `start failed`. A SIGTERM or SIGINT after startup SHALL stop accepting new connections, drain in-flight requests for at most ten seconds, then stop procedure, process and effector consumers after their in-flight handler calls end or the same ten-second bound passes, then stop the outbox relay, the advisory bridge and the scheduler (a scheduler holding the lease SHALL release it by a revision-conditioned delete under `STR-2`), close NATS and exit 0 with final record `stopped`. A signal during startup after signal handling is installed SHALL exit 0 with `stopped before start completed`.

#### Scenario: SIGTERM while listening

- **WHEN** the running process receives SIGTERM
- **THEN** it SHALL refuse new connections, perform the bounded drain and exit 0 after logging `stopped`

#### Scenario: SIGTERM while holding the scheduler lease

- **GIVEN** this instance holds key `scheduler` in `aegis_locks` at revision R
- **WHEN** it receives SIGTERM
- **THEN** it SHALL stop firing timers, delete `scheduler` conditioned on R and only then close NATS

### Requirement: IF-22 — Terminal runtime failure

A terminal failure of a running component after readiness SHALL stop the process with exit status 1 and final record `stopped on error`. Running components include the HTTP server, every consumer loop, the outbox relay, the scheduler and the advisory bridge.

#### Scenario: HTTP serve loop ends unexpectedly

- **WHEN** the HTTP server terminates independently after startup
- **THEN** the process SHALL report a runtime error and exit 1

#### Scenario: Relay ends unexpectedly

- **GIVEN** the process is ready
- **WHEN** the outbox relay, scheduler or advisory bridge loop ends without a stop request
- **THEN** the process SHALL exit 1 with `stopped on error`

### Requirement: LNK-15 — Linking consumer lifecycle

The linking consumer SHALL start and stop under the shared consumer lifecycle, and terminal consumer or connection failure SHALL propagate to process termination.

#### Scenario: Linking loop fails terminally

- **WHEN** the linking consumer cannot continue after startup
- **THEN** the core SHALL surface the terminal failure rather than silently lose the consumer

### Requirement: YT-15 — Ticket consumer lifecycle

The ticket consumer SHALL start and stop under the shared consumer lifecycle, and terminal consumer or connection failure SHALL propagate to process termination.

#### Scenario: Ticket loop stops on core shutdown

- **WHEN** the core begins a clean stop
- **THEN** the ticket consumer SHALL stop before the NATS connection is closed

### Requirement: RV-6 — Reverse listener lifecycle

The `/v1/youtrack` route SHALL become available with the shared listener and SHALL participate in the same stop, refusal and in-flight drain behaviour.

#### Scenario: Stop during reverse request

- **WHEN** shutdown begins while a reverse request is in flight
- **THEN** the listener SHALL refuse new requests and allow the existing request only the shared drain interval

### Requirement: RV-7 — Closure-before-ticket readiness

The closure consumer SHALL be ready before the ticket consumer can publish a synthetic `aegis.youtrack` event.

#### Scenario: First ticket event resolves immediately

- **WHEN** ticketing publishes a closure event immediately after startup
- **THEN** the already-created closure consumer SHALL be eligible to receive it

### Requirement: RV-14 — Closure consumer lifecycle

The closure consumer SHALL use the same stop, redelivery and terminal-failure lifecycle as the other durable procedure consumers.

#### Scenario: Closure processing is interrupted by stop

- **WHEN** core shutdown cancels closure processing
- **THEN** the delivery SHALL remain available for later redelivery and SHALL not be reported as an application failure caused by the stop

### Requirement: RV-25 — No reverse-specific configuration

The reverse channel SHALL require no configuration values beyond the current procedure directory and YouTrack settings.

#### Scenario: Reverse procedures are loaded

- **WHEN** the current procedures and existing YouTrack configuration are valid
- **THEN** no additional reverse-channel key or environment variable SHALL be required

### Requirement: RV-27 — Closure consumer composition

The process SHALL compose the closure consumer beside linking and ticket consumers in the consumer-start stage before listening.

#### Scenario: Core reaches readiness

- **WHEN** the current procedure set starts successfully
- **THEN** linking, closure and ticket consumers SHALL all be running before the HTTP listener opens
