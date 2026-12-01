# ingress Specification

## Purpose

Define the ingress role: stateless replicas that accept hooks from Alertmanager, YouTrack (state and comments), authenticate them per source, normalise each into one hook message on a per-source subject with a source-specific deduplication key, and publish it to the bus with W3C trace context in the message headers. Telegram hooks are out of this change (TODO: Telegram rights, ticket binding, exposure and delivery). Ingress keeps no durable state of its own. JetStream acknowledges accepted hooks and suppresses retries within its configured duplicate window.

## Requirements

### Requirement: ING-1 — Ingress role boundary

An ingress instance SHALL accept HTTP hooks, publish hook messages to the stream named by `nats.stream` and answer the HTTP request. It SHALL NOT read or write any KV bucket or Object Store, SHALL NOT run procedures, processes, effectors, the scheduler, the outbox relay or the advisory bridge, and SHALL use NATS for hook publication and dependency checks. Outbound calls SHALL be limited to NATS and the optional OTLP collector. If OTLP is enabled, it MAY also send traces to the configured collector under `OBS-1` and `OBS-2`. Its only persistent application state changes SHALL be acknowledged stream publications. Any number of ingress instances MAY run behind one Kubernetes Service and Ingress; the supported production deployment SHALL be three ingress replicas, together with at least two host instances (`HST-7`) and at least one instance per effector target (`EFR-24`). Per-issue serialisation of YouTrack writes across effector instances is not provided by ingress or hosts; it is owned by the effector locks of `YTE-12`.

#### Scenario: Ingress has no outbound path

- **GIVEN** an ingress instance with OTLP export disabled and with YouTrack and Grafana unreachable
- **WHEN** it receives valid hooks of every source
- **THEN** every hook SHALL be published and answered `200`, and the instance SHALL have opened no connection other than NATS

#### Scenario: Ingress instance killed

- **GIVEN** three ingress replicas and an Alertmanager notification in flight to replica A
- **WHEN** replica A is killed before answering
- **THEN** Alertmanager SHALL retry, the retry MAY reach replica B, and the bus SHALL hold exactly one hook message for that notification within the deduplication window (`ING-5`)

### Requirement: ING-2 — Hook routes and subjects

Ingress SHALL serve exactly these routes, each `POST` only (other methods `405` with `Allow: POST`, other paths `404`), and SHALL publish each accepted hook on exactly one subject:

| Route | Source / type | Subject |
|---|---|---|
| `/v1/alertmanager` | Alertmanager notification | `aegis.in.alertmanager.notification` |
| `/v1/youtrack` | YouTrack state callback (v1 closure workflow, kept path) | `aegis.in.youtrack.state` |
| `/v1/youtrack/comment` | YouTrack comment added | `aegis.in.youtrack.comment` |

A disabled source SHALL answer `404`. No Telegram route SHALL exist in this change: Telegram is out of scope (TODO), and any path under `/v1/telegram/` SHALL answer `404`. A source is enabled only by its `ingress.sources.<source>` block (`IF-18`). The subjects SHALL be in the stream configured for `aegis.>`.

#### Scenario: Comment hook

- **GIVEN** source `youtrack` is enabled
- **WHEN** a valid comment hook arrives on `/v1/youtrack/comment`
- **THEN** one message SHALL be published on `aegis.in.youtrack.comment`

#### Scenario: No Telegram route

- **GIVEN** any ingress configuration
- **WHEN** a request arrives on `/v1/telegram/aegis_bot`
- **THEN** ingress SHALL answer `404` and publish nothing

### Requirement: ING-3 — Hook message envelope

Every hook message SHALL be one JSON object `{"v":1,"kind":"hook","source","type","dedup_key","received_at","ingress","principal","body"}` where `source` is `alertmanager` or `youtrack`, `type` is `notification`, `state` or `comment`, `dedup_key` is the key of `ING-4`, `received_at` is the RFC 3339 UTC receive time with milliseconds taken by the instance, `ingress` is the instance id (`REG-2`), `principal` is the configured name of the credential that authenticated the request (or `none`), and `body` is the request body as the same JSON value (`MOD-8` preservation rules). The message id SHALL be `in:<dedup_key>`. Ingress SHALL NOT copy headers, credentials, client address or the secret into the message body; besides the message id and the trace context headers of `ING-13`, it SHALL set `Aegis-Hook-At` to the receive time in epoch milliseconds and `Aegis-Hook-Source` to the source name (`OBS-9`). A body whose message would exceed the server's maximum payload SHALL be answered `413` and SHALL NOT be published.

#### Scenario: Envelope of an Alertmanager hook

- **GIVEN** a valid Alertmanager body B received at 10:00:00.123Z by instance `aegis-ingress-7f9c-x2`
- **WHEN** ingress publishes it
- **THEN** the message SHALL carry `source: "alertmanager"`, `type: "notification"`, `received_at: "…T10:00:00.123Z"`, `ingress: "aegis-ingress-7f9c-x2"`, `body` equal to B, message id `in:<dedup_key>`, `Aegis-Hook-At` with the receive time in epoch milliseconds, and `Aegis-Hook-Source: alertmanager`

### Requirement: ING-4 — Hook deduplication keys

The `dedup_key` SHALL be computed by every instance identically from the request alone:

| Source / type | `dedup_key` | Basis |
|---|---|---|
| Alertmanager notification | `am:<h40>` with `h40` the first 40 lowercase hex characters of SHA-256 of the canonical JSON (`EFR-11` canonical rules) of the body | Alertmanager retries resend the same notification content; no idempotency header exists; window rule in `ING-12` |
| YouTrack state, payload with non-empty string `issue`, boolean `resolved` and integer `changed_at` (epoch ms of the issue change) | `yts:<h40>` of `<issue>\n<resolved>\n<changed_at>` | the change, not the request |
| YouTrack comment, payload with string `issue` and string `comment_id` | `ytc:<h40>` of `<comment_id>` | one comment, one hook |

An authenticated state or comment hook whose body is not a JSON object or whose key fields are missing or invalid SHALL receive HTTP `400` and SHALL NOT be published. For a state callback, `changed_at` SHALL be a JSON integer literal in signed 64-bit range representing the epoch millisecond time of the issue change. Decimal and exponent notation SHALL be rejected. An absent field, a non-integer value or an alternative field such as `updated_ms` SHALL NOT qualify. Every producer of `aegis.in.youtrack.state`, including synthetic resolutions under `ING-10`, SHALL carry `changed_at`. The ingress deduplication keys SHALL NOT depend on the instance, receive time or request id. `ING-2` and this table own the ingress subjects and keys.

#### Scenario: Same comment through two replicas

- **GIVEN** the YouTrack workflow sent comment `4-1187` to replica A, timed out and resent it to replica B
- **WHEN** both publish
- **THEN** both messages SHALL have message id `in:ytc:<h40 of "4-1187">` and the stream SHALL hold one message

#### Scenario: Alertmanager repeat after the window

- **GIVEN** an identical Alertmanager body is sent again by `repeat_interval` 4 h later
- **WHEN** ingress publishes it
- **THEN** it SHALL have the same message id, the duplicate window SHALL have passed, and a second message SHALL be stored (`MOD-2`)

#### Scenario: State hook with missing or invalid change time

- **GIVEN** an authenticated state callback with a string `issue` and boolean `resolved`, and `changed_at` either absent, `null`, a string, a non-integer number, or supplied only as `updated_ms`
- **WHEN** it arrives on `/v1/youtrack`
- **THEN** ingress SHALL return HTTP `400` and SHALL NOT publish a hook message

#### Scenario: State hook with an empty issue

- **GIVEN** an authenticated state callback with `issue: ""`, a boolean `resolved` and a valid `changed_at`
- **WHEN** it arrives on `/v1/youtrack`
- **THEN** ingress SHALL return HTTP `400` and SHALL NOT publish a hook message

#### Scenario: The same state change through two replicas

- **GIVEN** two authenticated callbacks with equal `issue`, `resolved` and `changed_at` arrive within the duplicate window
- **WHEN** both replicas publish the callbacks
- **THEN** both publications SHALL use the same `in:yts:<h40>` message id and JetStream SHALL store one message

### Requirement: ING-5 — Publication, deduplication window and answer

Ingress SHALL answer `200` with JSON `{"accepted":"in:<dedup_key>","duplicate":<bool>}` only after JetStream acknowledged the publication (`IF-6`), where `duplicate` is the acknowledgement's duplicate flag. Hook deduplication SHALL use the actual JetStream duplicate window (`IF-7`). `ingress.dedup_window` (default 10 min, range 2–60 min, subject to `ING-12`) SHALL equal that window. Ingress SHALL refuse startup on a mismatch under `IF-14`. A publication failure or timeout SHALL be answered `503` with the status text only; the hook MAY have been stored and a retry SHALL be deduplicated within the window. The stream named by `nats.stream` uses discard policy `new` with `max_age` 30 d and a default `max_bytes` of 6 GiB (`IF-14`): a full stream SHALL reject the publication, ingress SHALL answer `503` and the sender retries, so no hook is dropped silently; the alert at 70 % of `max_bytes` is owned by `IF-14`. After the body is read, publication SHALL continue independently of client cancellation with a five-second publication deadline (`IF-23`).

#### Scenario: Retry of a published hook

- **GIVEN** a hook was published and its answer was lost
- **WHEN** the sender retries within 10 min to any replica
- **THEN** the replica SHALL answer `200` with `duplicate: true` and the stream SHALL hold one message

#### Scenario: NATS unavailable

- **GIVEN** the NATS server does not answer
- **WHEN** the publication times out
- **THEN** ingress SHALL answer `503` and the sender's retry SHALL be deduplicated if the first publication was stored

#### Scenario: Stream full

- **GIVEN** the stream has reached its `max_bytes` with discard policy `new`
- **WHEN** an Alertmanager hook arrives
- **THEN** the publication SHALL be rejected, ingress SHALL answer `503`, no stored message SHALL be discarded, and Alertmanager's retry SHALL be published once space is available

### Requirement: ING-6 — Per-source authentication

Each enabled source SHALL declare `auth.kind`, one of `bearer` (header `Authorization: Bearer <secret>`), `header` (a named header equal to the secret), `basic` or `none`, and for every kind except `none` one or more named secrets read from absolute file paths at startup. A secret file SHALL contain a nonempty single UTF-8 line, with one optional terminal LF removed. If multiple names match the same bearer or header value, the lexicographically first name SHALL be used as the principal. A request failing authentication SHALL be answered `401` with the status text only, SHALL NOT be published and SHALL be logged WARN `webhook refused` with route and reason, never the presented value. `auth.kind: none` SHALL be accepted only when written explicitly and SHALL be logged WARN `source unauthenticated` at startup. Comparison SHALL be constant-time.

#### Scenario: Wrong secret

- **GIVEN** source `youtrack` with `auth.kind: header`, header `X-Aegis-Token`
- **WHEN** a request carries a different value
- **THEN** ingress SHALL answer `401` and publish nothing

### Requirement: ING-7 — Body limits and validation

Ingress SHALL read at most `ingress.sources.<source>.max_body` (default 4 MiB, never more than the server maximum payload minus 16 KiB); the effective limit SHALL be the smaller of the two, read from the server's `max_payload` at connect time, and ingress SHALL log INFO `body limit` with the effective value at startup. Consequence: with the NATS default `max_payload` of 1 MB the effective limit falls from v1's 4 MiB to about 1 MB and bodies between about 1 MB and 4 MiB SHALL be answered `413`, unless the server's `max_payload` is raised to at least 4 MiB + 16 KiB in the values of the NATS platform component (`MIG-3` step 2; the platform instance `platform-nats` starts at 1 MiB); the production value is a read-only probe of the server configuration (`probes.md`). A body that cannot be read, is not valid UTF-8 or is not valid JSON SHALL be answered `400` (`MOD-10` rules); a body over the limit `413`. Ingress SHALL validate only what `ING-4` needs; domain validation belongs to the consuming module.

#### Scenario: Server at the NATS default payload

- **GIVEN** the server's `max_payload` is 1 MB and `max_body` is left at 4 MiB
- **WHEN** a 2 MiB Alertmanager body arrives
- **THEN** ingress SHALL answer `413` and publish nothing

#### Scenario: Server raised in the rollout

- **GIVEN** the server's `max_payload` is 8 MiB
- **WHEN** a 2 MiB Alertmanager body arrives
- **THEN** ingress SHALL publish it and answer `200`

#### Scenario: Alertmanager body without alerts

- **GIVEN** source `alertmanager` is enabled and authenticated
- **WHEN** a valid JSON object without `alerts` arrives on `/v1/alertmanager`
- **THEN** ingress SHALL publish it and answer `200`; zero-alert handling SHALL follow `MOD-19` in the fan-out stage

### Requirement: ING-8 — Readiness and graceful stop

An ingress instance SHALL report ready on `GET /readyz` only while its NATS connection is established and the stream is reachable. The stream check SHALL use a one-second timeout. `GET /livez` SHALL report process liveness. On termination it SHALL first report not ready, keep serving for `ingress.drain` (default 5 s) so the Service stops routing to it, then stop accepting connections, finish in-flight publications within their deadlines and exit (`IF-21`). A request accepted after readiness turned false SHALL still be handled.

#### Scenario: Rolling restart

- **GIVEN** three replicas under steady hook traffic
- **WHEN** one replica is terminated
- **THEN** no request SHALL receive a connection reset from it during the drain and no hook SHALL be lost

### Requirement: ING-9 — Alertmanager fan-out stage

The hook message on `aegis.in.alertmanager.notification` SHALL be consumed by the core stage `ingest`, which runs in module hosts (`HST-1`) on the shared durable consumer `stage-ingest` (`IF-8`, `MaxAckPending` 32). `stage-ingest` SHALL exist before the first ingress instance accepts a hook. `aegis provision` SHALL create it on the platform-provided stream (`IF-14`, `IF-15`), and hosts SHALL ensure it idempotently. Hook traffic for a fresh installation SHALL follow the consumer readiness checks in IF-15. For each message the stage SHALL create or verify the record of `MOD-3`, then publish one `aegis.alert` event per alert in index order under `MOD-13`, `MOD-14`, `MOD-16`, `MOD-18` and [MOD-24](../ingestion/spec.md#requirement-mod-24--v2-alert-event-payload). The stage SHALL acknowledge the hook only after all events have durable confirmation under `MOD-20`. A record or publish failure SHALL negatively acknowledge with delay under `IF-11`. Redelivery SHALL reuse the same record key and event message ids and SHALL create no second alert event, including outside `IF-7`'s duplicate window. A separate ingress message stored with a new stream sequence SHALL have its own record and events. The stage SHALL NOT call outside NATS.

#### Scenario: Host crashes after the record write

- **GIVEN** host A created `record.<id>` and published alert event 0 of 2, then crashed
- **WHEN** host B receives the redelivery after the duplicate window
- **THEN** host B SHALL use the same record key, verify the existing record if retained, confirm event 0 from its journal or the stream, publish event 1 and then acknowledge the hook

### Requirement: ING-10 — YouTrack hook consumers

Hook messages on `aegis.in.youtrack.state` and `aegis.in.youtrack.comment` SHALL be consumed only by the module processes that declare them as start or signal subjects (closure and commands modules, owned outside this capability). `closure` SHALL take resolution notifications only on `aegis.in.youtrack.state`. Command groups change links through `aegis.sig.link` under `CMD-16` and `CMD-17`. A synthetic resolution produced by polling or reconciliation SHALL use the state subject and the same envelope as the workflow, with `source: "youtrack"`, `type: "state"`, `principal: "aegis"`, `ingress: "<publishing instance>"` and `dedup_key: "yts:<h40>"` computed as in `ING-4`. Its `changed_at` SHALL be the issue's resolution time as read from YouTrack. This lets the synthetic resolution and the workflow's hook for the same change share a key. A command-source resolution, when emitted under `CMD-18`, SHALL use the same subject. Closure ordering is defined by `CLM-12`.

#### Scenario: Two closure inputs, one path

- **GIVEN** a YouTrack resolution hook and a synthetic poll or reconciliation resolution for the same issue and `changed_at`
- **WHEN** both are published
- **THEN** both SHALL carry message id `in:yts:<h40>` and at most one SHALL be stored within the window

#### Scenario: Synthetic resolution polled late

- **GIVEN** issue DEMO-1 was resolved in YouTrack at 10:00:00.000Z and the workflow hook carried `changed_at` of that instant
- **WHEN** a poll at 10:04 finds it resolved and a synthetic resolution is published
- **THEN** its `changed_at` SHALL be the epoch ms of 10:00:00.000Z, not of 10:04, and the stream SHALL hold one message for the resolution

### Requirement: ING-11 — Ingress outcome records

Ingress SHALL log INFO `hook published` with source, type, dedup key, duplicate flag and stream sequence, WARN `webhook refused` for 400/401/404/405/413 with route and status, and ERROR `hook publish failed` with route and error class. Records SHALL contain no body, header value or secret.

#### Scenario: Duplicate logged

- **GIVEN** a hook was published and its answer was lost
- **WHEN** a retried hook is acknowledged as duplicate
- **THEN** one INFO `hook published` record SHALL carry `duplicate: true`

### Requirement: ING-12 — Alertmanager deduplication window gate

Identical Alertmanager bodies received within `ingress.dedup_window` SHALL be one notification (`MOD-2`). The default window of 10 min SHALL be fixed only after the route configuration of the deployed Alertmanager has been checked by the operator: if every receiver's `group_interval` and `repeat_interval` are at least the window, the window stays; if any receiver has `group_interval` or `repeat_interval` below it, `ingress.dedup_window` SHALL be set below the smallest such interval and SHALL NOT be below 2 min. The operator SHALL check these intervals before connecting the Alertmanager source in either a clean installation (`IF-15`) or migration (`MIG-3`). Ingress validates the configured window and its match with the stream (`ING-5`). An interval at or below 2 min that is below the proposed window blocks enablement because no shorter supported window exists.

#### Scenario: All intervals at least 10 min

- **GIVEN** every receiver's `group_interval` and `repeat_interval` are at least 15 min
- **WHEN** the window is fixed
- **THEN** `ingress.dedup_window` SHALL be 10 min

#### Scenario: Receiver with a short group interval

- **GIVEN** one receiver has `group_interval` 5 min
- **WHEN** the window is fixed
- **THEN** `ingress.dedup_window` SHALL be set below 5 min and at least 2 min, for example 4 min, and the actual stream duplicate window and `nats.duplicate_window` SHALL equal that selected value (`IF-7`, `IF-14`)

### Requirement: ING-13 — Trace context on hook messages

Ingress SHALL start one trace per accepted hook request: if the request carries a valid W3C `traceparent` header, the ingress span SHALL be its child; otherwise ingress SHALL start a new trace. Every published hook message SHALL carry the NATS headers `traceparent` and, when present, `tracestate` from the transport's `bus.publish` child span (`IF-25`, `OBS-4`, `OBS-6`). The child SHALL share the ingress span's trace id. These headers SHALL NOT take part in the deduplication key (`ING-4`) or the message id. An invalid incoming `traceparent` SHALL be ignored (new trace), SHALL NOT fail the request and SHALL NOT be logged with its value. Span export is optional per process configuration (observability capability); with export disabled the headers SHALL still be set.

#### Scenario: Hook without incoming trace

- **GIVEN** an Alertmanager request without a `traceparent` header
- **WHEN** ingress publishes the hook message
- **THEN** the message SHALL carry a `traceparent` with a new trace id shared by the ingress and producer spans, and the producer span id

#### Scenario: Retried hook keeps one message

- **GIVEN** a hook published with trace id A whose answer was lost
- **WHEN** the retry arrives on another replica and starts trace B
- **THEN** the stream SHALL hold one message, carrying trace A, and the retry SHALL be answered `duplicate: true`

#### Scenario: Malformed incoming traceparent

- **GIVEN** a YouTrack comment hook with header `traceparent: garbage`
- **WHEN** ingress handles it
- **THEN** it SHALL be published with a new valid `traceparent` and answered `200`
