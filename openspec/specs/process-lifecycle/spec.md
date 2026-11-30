# Process Lifecycle Specification

## Purpose

Define configuration, safe startup and readiness, shared HTTP service behaviour, structured process logging and clean or failed termination.

## Requirements

### Requirement: IF-15 — Startup order

The core SHALL load procedures, connect to NATS, ensure storage and start all configured consumers before opening the HTTP listener.

#### Scenario: Successful startup

- **GIVEN** valid configuration, procedures and reachable dependencies
- **WHEN** the process starts
- **THEN** consumers SHALL be ready before the `listening` record and before any HTTP request is accepted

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

The process SHALL read `nats.url`, `nats.user`, `nats.stream`, `nats.kv_bucket`, `nats.records_bucket`, `http.listen`, `youtrack.base_url` and `procedures.dir` from the configured YAML file and `NATS_PASSWORD` and `YOUTRACK_TOKEN` from the environment. Missing, empty, duplicate or malformed required values SHALL stop startup while naming keys or variables, never secret values. Unknown keys SHALL be ignored.

#### Scenario: Required secret is missing

- **WHEN** `NATS_PASSWORD` or `YOUTRACK_TOKEN` is empty
- **THEN** startup SHALL fail naming the variable and SHALL NOT expose any configured value

#### Scenario: URLs and listener are valid

- **WHEN** `nats.url` uses `nats` or `tls` with a host, `youtrack.base_url` uses `http` or `https` with a host, and `http.listen` is a valid host and decimal port
- **THEN** form validation SHALL accept those values

### Requirement: IF-19 — Shared HTTP service

The core SHALL route by exact escaped path without path cleaning. It SHALL serve the two current POST endpoints, return `405` with `Allow: POST` for another method on a served path, and return `404` for an unserved path. The server SHALL have a ten-second header-read timeout and no body-read, write or idle timeout. Independent requests SHALL be allowed to run concurrently.

#### Scenario: Unclean path

- **WHEN** a request path is not exactly a registered escaped path
- **THEN** the router SHALL NOT normalize it into a registered endpoint and SHALL return `404`

### Requirement: IF-20 — Structured and secret-safe logs

Every process log record SHALL be one JSON object on one line with its required level, message and fields. Logs and error texts SHALL NOT contain request bodies, credentials, tokens or other configured secret values.

#### Scenario: Configuration fails with a secret present

- **WHEN** startup reports an invalid configuration
- **THEN** the JSON error record SHALL name the affected key without including secret values

### Requirement: IF-21 — Process exit and graceful stop

Startup failure SHALL exit 1 with final record `start failed`. A SIGTERM or SIGINT after startup SHALL stop accepting new connections, drain in-flight requests for at most ten seconds, close NATS after the drain and exit 0 with final record `stopped`. A signal during startup after signal handling is installed SHALL exit 0 with `stopped before start completed`.

#### Scenario: SIGTERM while listening

- **WHEN** the running process receives SIGTERM
- **THEN** it SHALL refuse new connections, perform the bounded drain and exit 0 after logging `stopped`

### Requirement: IF-22 — Terminal runtime failure

A terminal failure of a running component after readiness SHALL stop the process with exit status 1 and final record `stopped on error`.

#### Scenario: HTTP serve loop ends unexpectedly

- **WHEN** the HTTP server terminates independently after startup
- **THEN** the process SHALL report a runtime error and exit 1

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
