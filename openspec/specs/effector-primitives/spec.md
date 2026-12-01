# effector-primitives Specification

## Purpose

Define the closed set of effector primitives that the alert-enrichment layers ultimately call: read operations on Grafana, its metrics and logs datasources and YouTrack lists, and the two deduplicated YouTrack writes (attach and comment). This capability owns each operation's arguments, outputs, HTTP calls, read and output caps, error classes and codes, write deduplication and uncertain-write reconciliation, the query template grammar and its registration, escaping, credentials and the runtime preflight. The command and result envelopes, subjects, consumers, retry, dead letters, `done.<cmd_id>` and `sent.<cmd_id>` records, blob references, buckets and the configuration contract are owned by the effector contract, effect runtime, storage and process-lifecycle capabilities and are referenced here by requirement id (EFC-1…EFC-15, EFR-15, EFR-22, STR-1, IF-14, IF-18). Text composition helpers such as `md_text` are pure helpers of the process surface (PRC-24), not primitives.

Requirement ids PRIM-21 and PRIM-23 are withdrawn and SHALL NOT be reused.

## Requirements

### Requirement: PRIM-1 — Closed operation set

Change: the operation set is no longer fixed in this capability and enabled by core configuration (IF-18); it is the union of the operations declared by the registered effector manifests (REG-3), each of which is closed. Grafana, metrics, logs and alerts operations are unchanged; YouTrack gains the verbs of YTE-1, including the two-way comment verbs `count_comments`, `delete_comments` and `append_comment`. Telegram is not part of this change.

Each effector SHALL execute only the operations its manifest declares, each addressed as `<target>.<op>` on subject `aegis.cmd.<target>.<op>` (EFC-1) and consumed through durable `eff-<target>-<op>` (EFC-5). The operations of this change are `grafana.search`, `grafana.dashboard`, `grafana.render_panel`, `metrics.query`, `metrics.query_range`, `logs.query_range`, `alerts.snapshot` (PRIM-5…PRIM-11), and the YouTrack operations of YTE-1. A manifest SHALL declare for each operation its class (`read`, `write_idempotent`, `write_nonidempotent`; REG-3), its argument and output schema, the limiter key templates it takes tokens from and its `hold_max`, `defer_max` and `lock_max` (RLM-1, RLM-6), its `concurrency` (per instance) and `max_in_flight` (consumer-wide, EFC-5), attempt timeout and retry bounds; per target it SHALL declare `limits.rate` (`policies`, `pause_group`, RLM-1) and at top level `replicas_max`, `identity` and `gates` (PRIM-20). Only `write_nonidempotent` operations use `sent.<cmd_id>` (PRIM-17); `write_idempotent` operations repeat safely and use only `done.<cmd_id>`. A command whose `target` and `op` do not name an operation of the receiving effector's manifest SHALL finish with status `failed`, class `invalid` and code `unknown_operation` without an upstream call.

#### Scenario: Unknown operation

- **GIVEN** the Grafana effector is running
- **WHEN** a command arrives with `target` `grafana` and `op` `delete_dashboard`
- **THEN** the result SHALL have status `failed`, class `invalid`, code `unknown_operation`, and no HTTP request SHALL be sent

#### Scenario: Manifest declares the verb

- **GIVEN** a YouTrack effector instance whose manifest lists `create_issue` as `write_nonidempotent` with limiter key `youtrack.write`
- **WHEN** the registry receives the manifest
- **THEN** `youtrack.create_issue` SHALL be a callable target for processes, with the class and limits from the manifest

### Requirement: PRIM-2 — Use of the command and result envelopes

An effector SHALL read commands in the envelope of EFC-2 and write results in the envelope of EFC-3. Of a command it SHALL use only `cmd_id`, `effect_key`, `corr`, `target`, `op`, `caller`, `reply_to`, `args`, `not_after` and `retry`; every operation-specific value SHALL be in `args`. Of a result it SHALL set `status`, `output`, `error`, `attempts` and `finished_at` as EFC-3 defines. Every result with status `ok` SHALL carry `output.outcome` with one of the values `ok`, `empty` or `not_found`, plus the operation's output fields. A command whose `args` fail type, range or pattern validation SHALL finish under EFC-13 with class `invalid` and a code naming the failed check, without an upstream call. A command taken after its `not_after` SHALL finish `expired` under EFC-10 without an upstream call, except a write command that finds `sent.<cmd_id>`, which SHALL be reconciled under PRIM-17.

#### Scenario: Invalid argument

- **GIVEN** a `grafana.dashboard` command
- **WHEN** `args.uid` is `../admin`
- **THEN** the result SHALL have status `failed`, class `invalid`, code `bad_uid`, and no request SHALL be sent

#### Scenario: Not after passed

- **GIVEN** a `metrics.query` command whose `not_after` is in the past
- **WHEN** the effector takes it
- **THEN** the result SHALL have status `expired` and no request SHALL be sent

#### Scenario: Data outcome in output

- **GIVEN** a valid `metrics.query` command with `cmd_id` `c1` and `corr` `k1`
- **WHEN** the query succeeds with no series
- **THEN** the result SHALL carry `cmd_id` `c1`, `corr` `k1`, status `ok`, `error` null and `output.outcome` `empty`

### Requirement: PRIM-3 — Error classification and codes

Change: `rate_limited` now distinguishes a local refusal from the shared limiter (held or deferred under RLM-5 without an attempt) from an upstream 429; an upstream pause is shared across instances (RLM-7); codes of YTE-14 are added; class `uncertain` is no longer produced by any effector of this change (the effector owns the eventual outcome, EFC-18) and code `write_not_confirmed` is added; the expired code `wait_exceeds_deadline` of RLM-5 is added; the enrichment `invalid` codes are restated in full.

Effectors SHALL use only the error classes of EFC-4 and SHALL classify upstream answers and local checks as follows; the code is the value of `error.code`:
- `transient`: upstream 5xx (`http_5xx`), connection failure (`connect`), a malformed or unexpected answer (`bad_answer`), an upstream rate limit or a local limiter refusal that cannot be held or deferred (`rate_limited`), an unknown own user (`own_user_unknown`), a lock deferral that could not be recorded (`lock_busy`), and query errors named transient by PRIM-10;
- `timeout`: an upstream call that exceeded its bound of PRIM-13 or the attempt timeout (`timeout`);
- `unauthorized`: per PRIM-22 (`http_401`, `http_403`, `redirect`);
- `limit`: an upstream answer over its read cap (`too_large`);
- `precondition`: `renderer_unavailable`, `unknown_datasource`, `unsupported_api`, `unsupported_datasource`, `unsupported_schema`, `issue_not_found`, `list_truncated`, `cap_reached`, `state_mismatch`, `concurrent_change`, `not_own_comment`, `comment_full` (YTE-14), `create_gate_closed` (YTE-6, YTE-19, PRIM-20);
- `invalid`: `unknown_operation` (PRIM-1), `bad_uid`, `bad_limit`, `bad_window`, `bad_panel_id`, `bad_vars`, `bad_args` (PRIM-2, PRIM-7…PRIM-11; `bad_args` for any other type, range or pattern failure of `args`), `bad_step` (PRIM-10), `missing_matcher` (PRIM-11), `bad_matcher`, `placeholder_mismatch`, `unknown_template` (PRIM-6), `template_kind_mismatch`, `datasource_mismatch` (PRIM-24), `bad_name`, `bad_marker`, `bad_text`, `marker_in_text` (PRIM-15, PRIM-16), `bad_blob` for a blob reference that is absent, of the wrong content type, or whose size or digest does not match the stored object (EFC-12, PRIM-15), plus `bad_project`, `bad_summary`, `bad_field`, `bad_state`, `bad_link_type`, `bad_tag`, `bad_part` (YTE-14);
- `permanent`: upstream 400 or 422 and query errors named permanent by PRIM-10 (`http_4xx`, `bad_query`), and a write that was repeated `repeat_max` times after reliable misses without being found (`write_not_confirmed`, PRIM-17, EFC-18);
- `uncertain`: SHALL NOT be used by any effector of this change; a sent write whose outcome is open is reconciled and repeated under PRIM-17 until a final result.
- `expired` (status `expired`, EFC-10): a command not started before `not_after` (`expired`), one whose limiter wait would end after `not_after` (`wait_exceeds_deadline`, RLM-5), or one whose call was cancelled before `sent.<cmd_id>` (`cancelled`, PRIM-17).

Only `transient` and `timeout` SHALL be retried, by negative acknowledgement with the delay of EFC-8; for a write operation once `sent.<cmd_id>` exists, PRIM-17 SHALL govern instead. A refusal by the shared limiter before any upstream call SHALL be handled under RLM-5 (hold, deferral not counted as an attempt, or `rate_limited`). For an upstream 429 the effector SHALL first raise the shared pause (RLM-7); the delay SHALL be `max(backoff delay, Retry-After)` capped at the effective `backoff_max`, and when that delay would end after `not_after`, a delay ending at `not_after`, so that the next delivery finishes `expired` (EFC-10) unless PRIM-17 governs it. Final failures and dead letters SHALL follow EFC-9.

#### Scenario: Rate limited with hint

- **GIVEN** an upstream answers 429 with `Retry-After: 7`, the backoff delay is 2 s, `backoff_max` is 60 s and `not_after` is 60 s away
- **WHEN** the command is handled
- **THEN** the shared pause of every limiter key of the request SHALL end no earlier than 7 s from now and the delivery SHALL be negatively acknowledged with a delay of 7 s, class `transient`, code `rate_limited`

#### Scenario: Local refusal is not an attempt

- **GIVEN** a render command whose shared bucket refuses with wait 9 s, `hold_max` 2 s and no deferral recorded
- **WHEN** the command is handled
- **THEN** it SHALL be deferred under RLM-5 and the next delivery SHALL still count as attempt 1

### Requirement: PRIM-4 — Data outcomes are not errors

A query with no series or streams SHALL finish with status `ok` and `output.outcome` `empty`. `grafana.dashboard` for an absent uid and a YouTrack list for an absent issue SHALL finish with status `ok` and `output.outcome` `not_found`. A 404 from `/api/search` or from a datasource proxy route SHALL be class `precondition` with code `unsupported_datasource` for a proxy route and `unsupported_api` for `/api/search`, never `output.outcome` `not_found`.

#### Scenario: No series

- **GIVEN** a metrics query whose result list is empty
- **WHEN** the answer has status `success`
- **THEN** the result SHALL have status `ok`, `output.outcome` `empty`, and SHALL NOT be retried

#### Scenario: Absent dashboard

- **GIVEN** Grafana answers 404 for uid `example-v2-gone`
- **WHEN** `grafana.dashboard` is handled
- **THEN** the result SHALL have status `ok` and `output.outcome` `not_found`

### Requirement: PRIM-5 — Grafana GET-only route allowlist

The Grafana client SHALL send only GET requests and only to `/api/health`, `/api/search`, `/api/dashboards/uid/{uid}`, `/render/d-solo/{uid}/_` and `/api/datasources/proxy/uid/{ds}/` followed by `api/v1/query`, `api/v1/query_range` or `loki/api/v1/query_range`, where `{uid}` matches `^[A-Za-z0-9_-]{1,40}$` and `{ds}` is the uid of a datasource alias configured under `grafana.datasources.<alias>.uid` (IF-18). `metrics.query`, `metrics.query_range` and `alerts.snapshot` SHALL use only the `api/v1/…` routes and `logs.query_range` only the `loki/api/v1/query_range` route. The client SHALL build query strings by parameter encoding, SHALL NOT follow redirects, SHALL reject a final URL whose scheme or host differs from `grafana.base_url`, and SHALL reject path segments containing `..`, empty segments or encoded `.` or `/`.

#### Scenario: Redirect

- **GIVEN** Grafana answers 302 to `/login`
- **WHEN** any Grafana operation is handled
- **THEN** the client SHALL NOT follow it and the result SHALL have class `unauthorized` and code `redirect`

#### Scenario: Datasource not allowlisted

- **GIVEN** no configured alias is named `billing`
- **WHEN** a query command names datasource `billing`
- **THEN** the result SHALL have class `precondition`, code `unknown_datasource`, and no request SHALL be sent

### Requirement: PRIM-6 — Typed query commands and escaping

`metrics.query`, `metrics.query_range` and `logs.query_range` SHALL accept a query only as `args` `{template_id, matchers{label: value}, params{name: number}, datasource, window}` and never as query text; `alerts.snapshot` SHALL accept only the arguments of PRIM-11. `template_id` SHALL name a template registered under PRIM-24; an unregistered id SHALL finish `invalid` `unknown_template`. `datasource` SHALL be a configured alias. Label names in `matchers` SHALL match `^[a-zA-Z_][a-zA-Z0-9_]*$` (`invalid` `bad_matcher` otherwise, also for an invalid value); label values SHALL be at most 256 bytes of valid UTF-8 and SHALL be inserted only as double-quoted string literals with `\`, `"`, newline, carriage return and tab escaped as `\\`, `\"`, `\n`, `\r` and `\t`. `params` values SHALL be finite numbers inserted in canonical decimal form. A matcher or parameter that the template requires and the command lacks, or one the command carries and the template does not declare, SHALL finish `invalid` with code `placeholder_mismatch`. Substituted text SHALL NOT be scanned for placeholders again. Template variables for render (`vars`) SHALL have names matching `^[A-Za-z0-9_]{1,64}$` and values of at most 256 bytes (`invalid` `bad_vars` otherwise), sent as sorted `var-<name>` parameters.

#### Scenario: Injection attempt

- **GIVEN** matcher `client_id` has value `a"} or vector(1) or {x="`
- **WHEN** the query is built
- **THEN** the value SHALL appear only inside one escaped string literal and the selector structure of the template SHALL be unchanged

#### Scenario: Value looks like a placeholder

- **GIVEN** matcher `namespace` has value `{{num:offset}}`
- **WHEN** the query is built
- **THEN** the text `{{num:offset}}` SHALL appear only inside the escaped string literal and SHALL NOT be substituted

#### Scenario: Unknown template

- **GIVEN** no template `enrich.lp.orders-rate` is registered
- **WHEN** a command names template `enrich.lp.orders-rate`
- **THEN** the result SHALL have class `invalid`, code `unknown_template`, and no request SHALL be sent

#### Scenario: Extra matcher

- **GIVEN** a registered template that declares only `{{value:namespace}}`
- **WHEN** a command carries matchers `namespace` and `pod`
- **THEN** the result SHALL have class `invalid` and code `placeholder_mismatch`

### Requirement: PRIM-7 — Grafana search

`grafana.search` SHALL call `/api/search` with `type=dash-db`, optional `query`, `tag`, `dashboardUIDs`, `folderUIDs` and `limit` of at most 100, and SHALL return in `output.items` `uid`, `title`, `folder_uid` and `tags` per dashboard. A `limit` above 100 SHALL finish `invalid` `bad_limit`. An empty list SHALL be `output.outcome` `empty`.

#### Scenario: Search by uid

- **GIVEN** dashboard `example-v2-orders` exists
- **WHEN** search is called with that uid
- **THEN** `output.items` SHALL contain one item with that uid and `output.outcome` SHALL be `ok`

#### Scenario: Limit too high

- **GIVEN** a search command with `limit` 101
- **WHEN** it is validated
- **THEN** the result SHALL have class `invalid`, code `bad_limit`, and no request SHALL be sent

### Requirement: PRIM-8 — Projected dashboard read

`grafana.dashboard` SHALL read `/api/dashboards/uid/{uid}` and return in `output` only `uid`, `version`, `title`, `panels` (id, title, type, enclosing row title, including panels nested in collapsed rows; at most 200) and `variables` (name, current value, at most 50 options with `truncated: true` when more exist). Raw dashboard JSON SHALL NOT be returned. A 404 SHALL be `output.outcome` `not_found`. An answer that is not the legacy dashboard model (no `dashboard.panels` array, or a schema v2 `spec` shape) SHALL finish `precondition` `unsupported_schema`.

#### Scenario: Nested panel

- **GIVEN** a panel lies inside a collapsed row
- **WHEN** the dashboard is read
- **THEN** the panel SHALL appear with its row title

#### Scenario: Options truncated

- **GIVEN** a template variable has 120 options
- **WHEN** the dashboard is read
- **THEN** the variable SHALL carry the first 50 options and `truncated: true`

#### Scenario: Schema v2 dashboard

- **GIVEN** the answer carries a schema v2 `spec` instead of `dashboard.panels`
- **WHEN** the dashboard is read
- **THEN** the result SHALL have class `precondition` and code `unsupported_schema`

### Requirement: PRIM-9 — Panel render through an external renderer

`grafana.render_panel` SHALL take `uid`, `panel_id` as a positive integer (`invalid` `bad_panel_id` otherwise) sent as `panelId=<n>`, `from_ms`, `to_ms` (window at most 31 days, `invalid` `bad_window` otherwise), `vars`, `size` ∈ {`s` 800×400, `m` 1000×500, `l` 1600×800} and `theme` ∈ {`light`, `dark`}, and SHALL request `/render/d-solo/{uid}/_` with `orgId`, `panelId`, `from`, `to`, `width`, `height`, `tz=UTC`, `theme` and `timeout=20`. Success SHALL require status 200, content type `image/png`, the PNG signature, at most 5 MiB and decoded dimensions equal to the preset each multiplied by `grafana.render_scale`. An answer that the renderer check of PRIM-20 identifies as renderer-unavailable, or a render while that check currently reports renderer-unavailable, SHALL finish `precondition` `renderer_unavailable`; any other non-PNG 200 or a PNG with wrong dimensions SHALL be `transient` `bad_answer`. The image SHALL be stored in Object Store `aegis_blobs` under `render/<sha256 of the canonical args>.png`, and `output` SHALL carry the blob reference of EFC-12 plus `width` and `height`. An existing object of that name whose stored digest matches SHALL be reused without a new render.

#### Scenario: No renderer

- **GIVEN** Grafana answers a render request with an answer the renderer check identifies as renderer-unavailable
- **WHEN** a render is requested
- **THEN** the result SHALL have status `failed`, class `precondition` and code `renderer_unavailable`

#### Scenario: Not a PNG

- **GIVEN** Grafana answers 200 with `text/html` and attempts remain
- **WHEN** a render is requested
- **THEN** nothing SHALL be stored and the delivery SHALL be negatively acknowledged as `transient` `bad_answer`

#### Scenario: Scale factor

- **GIVEN** `grafana.render_scale` is 2 and preset `m` is requested
- **WHEN** Grafana answers a 2000×1000 PNG
- **THEN** the render SHALL succeed and `output` SHALL carry width 2000 and height 1000

#### Scenario: Render reused

- **GIVEN** `render/<h>.png` exists in `aegis_blobs` with a matching digest for the canonical args
- **WHEN** the same render is requested by a new command
- **THEN** no Grafana request SHALL be sent and `output` SHALL reference the existing object

#### Scenario: Non-integer panel id

- **GIVEN** a render command with `panel_id` `panel-4`
- **WHEN** it is validated
- **THEN** the result SHALL have class `invalid`, code `bad_panel_id`, and no request SHALL be sent

### Requirement: PRIM-10 — Metrics and logs queries

`metrics.query` (window `{time_ms}`) and `metrics.query_range` (window `{start_ms, end_ms, step_s}`) SHALL call the Prometheus HTTP API routes of a configured datasource through the Grafana datasource proxy, requiring `end_ms > start_ms` and a window of at most 31 days (`invalid` `bad_window` otherwise) and `step_s` such that points per series do not exceed 11 000 (`invalid` `bad_step` otherwise). `logs.query_range` (window `{start_ms, end_ms}`, `limit` at most 200, `direction` `backward` or `forward`) SHALL call the Loki `query_range` route. A datasource alias whose datasource check (PRIM-20) currently reports that the uid is unknown to Grafana or its proxy route is not served SHALL finish `precondition` `unsupported_datasource` without an upstream call. The effector SHALL send `*_ms` values as Unix seconds with a fraction on Prometheus routes and as Unix nanoseconds on Loki routes. An answer with `status: error` SHALL map `errorType` `bad_data` and `execution` to `permanent` `bad_query`, `timeout`, `unavailable`, `canceled` and `internal` to `transient` `bad_answer`, and any other `errorType` to `permanent` `bad_query`. A Loki 400 with a non-JSON body SHALL be `permanent` `bad_query`.

#### Scenario: Too fine step

- **GIVEN** a 7-day window with `step_s` 1
- **WHEN** the command is validated
- **THEN** the result SHALL have class `invalid`, code `bad_step`, and no request SHALL be sent

#### Scenario: Time conversion

- **GIVEN** a `metrics.query` with `time_ms` 1700000000123
- **WHEN** the request is built
- **THEN** it SHALL send `time=1700000000.123`

#### Scenario: Canceled query

- **GIVEN** the datasource answers `status: error` with `errorType: canceled`
- **WHEN** the answer is classified
- **THEN** the class SHALL be `transient`

#### Scenario: Proxy route not served for the datasource

- **GIVEN** the datasource check reports that the proxy route of alias `metrics` is not served
- **WHEN** a `metrics.query` for alias `metrics` is handled
- **THEN** the result SHALL have class `precondition`, code `unsupported_datasource`, and no request SHALL be sent

### Requirement: PRIM-11 — Active-alerts snapshot

`alerts.snapshot` SHALL run an instant query of `ALERTS{alertstate="firing"}` combined with the command's `matchers`, escaped as in PRIM-6, which SHALL include `team` and `kubernetes_cluster_name` (`invalid` `missing_matcher` otherwise). Its `args` SHALL be exactly `{matchers{label: value}, datasource, window{time_ms}}`, where `time_ms` is the evaluation time; a command carrying `template_id` or `params` SHALL finish `invalid` `bad_args` without an upstream call. `output.alerts` SHALL carry per alert `alertname`, labels and, only when the datasource holds a matching `ALERTS_FOR_STATE` series, `active_since_ms`; the absence of `active_since_ms` SHALL NOT be an error. The snapshot SHALL be capped at 200 alerts with `truncated: true`. No firing alert SHALL be `output.outcome` `empty`.

#### Scenario: Missing team

- **GIVEN** matchers lack `team`
- **WHEN** the command is validated
- **THEN** the result SHALL have class `invalid` and code `missing_matcher`

#### Scenario: Missing cluster matcher

- **GIVEN** matchers are `team="example"` and `category="router"` without `kubernetes_cluster_name`
- **WHEN** the command is validated
- **THEN** the result SHALL have class `invalid`, code `missing_matcher`, and no request SHALL be sent, so that demo and uat copies of the same rules are never mixed into the snapshot

#### Scenario: No for-state series

- **GIVEN** the datasource holds no `ALERTS_FOR_STATE` series for the firing alerts
- **WHEN** the snapshot is taken
- **THEN** `output.outcome` SHALL be `ok` and the alerts SHALL carry no `active_since_ms`

#### Scenario: Too many alerts

- **GIVEN** 250 alerts are firing for the matchers
- **WHEN** the snapshot is taken
- **THEN** `output.alerts` SHALL carry 200 alerts and `truncated: true`

### Requirement: PRIM-12 — Read and output caps

Every effector SHALL read upstream answers through bounded readers: Grafana JSON 4 MiB, query answers 2 MiB, PNG 5 MiB, YouTrack pages 1 MiB. An upstream answer over its read cap SHALL finish `limit` `too_large` and SHALL NOT be retried. The encoded `output` of every operation SHALL be at most 192 KiB so that the result envelope stays within 256 KiB (EFC-3): series (at most 200 for instant and 50 for range queries), points, streams, log lines (each at most 2 KiB) and list items SHALL be truncated, dropping whole trailing series or items first, with `truncated: true` and `output.outcome` `ok`.

#### Scenario: Huge answer

- **GIVEN** a query answer is 3 MiB
- **WHEN** it is read
- **THEN** reading SHALL stop at the cap and the result SHALL have class `limit` and code `too_large`

#### Scenario: Series truncated

- **GIVEN** a range query returns 80 series
- **WHEN** the output is built
- **THEN** it SHALL carry at most 50 series, `truncated: true` and `output.outcome` `ok`

#### Scenario: Output over the byte cap

- **GIVEN** a range query returns 40 series of 11 000 points each
- **WHEN** the output is built
- **THEN** trailing series SHALL be dropped until the encoded output is at most 192 KiB, and `truncated` SHALL be `true`

### Requirement: PRIM-13 — Call bounds and in-instance concurrency

Change: the local per-upstream rate limit (default 5 requests per second, 1 s token wait) is replaced by the shared limiter of RLM-*; the in-instance per-issue serialisation of YouTrack writes is replaced by the cross-instance lock of YTE-12; the in-instance duplicate-execution rule is kept and complemented by the `sent`/`done` records, which work across instances; concurrency follows EFC-5: `max_in_flight` is the consumer-wide `MaxAckPending` and `concurrency` the per-instance fetch cap; lock-holding YouTrack calls are bounded at 20 s (YTE-12). This requirement supersedes the single-replica clause of the enrichment text (in-instance per-issue serialisation and a local rate limit that were sufficient only with one replica): every effector target runs as several instances (EFR-24), so serialisation and rate limits are cross-instance. The heading is unchanged.

Each upstream call SHALL be bounded inside the attempt: Grafana reads and instant queries 10 s, range queries 15 s, render 25 s, YouTrack reads 10 s per page, YouTrack create and field writes 10 s, attachment upload 20 s, comment, comment edit and comment delete 10 s, and no call made while holding a YouTrack lock (YTE-12) SHALL have a bound above 20 s; a call that exceeds its bound or the attempt timeout (EFC-5) SHALL be cancelled and classed `timeout`. The operation's `max_in_flight` SHALL be the consumer's `MaxAckPending` in total across instances and its `concurrency` each instance's local cap (EFC-5); an effector instance SHALL fetch from its consumer only as many deliveries as it has free local execution slots and SHALL keep no backlog of fetched, unstarted deliveries; a delivery held under RLM-5 occupies its slot. A delivery whose `cmd_id` is already executing in the same instance SHALL NOT start a second execution; it SHALL be negatively acknowledged with a delay of at least the operation's call budget and SHALL publish no result. YouTrack writes to one issue SHALL be serialised across all instances by the `yt.<issue>` lock, and creates for one marker by the `ytc.<…>` lock, under YTE-12 (EFR-24). Every upstream request SHALL be preceded by tokens of all its limiter keys (RLM-1, RLM-3; defaults `grafana.read` 10/s burst 20, `grafana.render_panel` 0.5/s burst 2, `metrics.query` 10/s burst 20, `logs.query_range` 5/s burst 10, YTE-12); for every write operation all tokens SHALL be obtained before `sent.<cmd_id>` is created (PRIM-17).

#### Scenario: Render timeout

- **GIVEN** the renderer does not answer within 25 s
- **WHEN** a render is requested
- **THEN** the call SHALL be cancelled and the attempt SHALL be classed `timeout`

#### Scenario: Renders across instances

- **GIVEN** two render effector instances and `grafana.render_panel` at rate 0.5/s burst 2
- **WHEN** 10 render commands arrive at once
- **THEN** at most 2 renders SHALL start at once across both instances and the others SHALL start no faster than one per 2 s

#### Scenario: Redelivered while executing

- **GIVEN** command `c1` is executing in the YouTrack effector
- **WHEN** a redelivery of `c1` arrives in the same instance
- **THEN** no second execution of `c1` SHALL start, the redelivery SHALL be negatively acknowledged with a delay and no result SHALL be published for it

### Requirement: PRIM-14 — YouTrack list operations

`youtrack.list_attachments` SHALL read `/api/issues/{issue}/attachments` with fields `id,name,size,mimeType,removed,author(login)` and `youtrack.list_comments` SHALL read `/api/issues/{issue}/comments` with fields `id,text,created,deleted,author(login)`, both paging with `$top=100` and `$skip` increasing by 100, up to 10 pages; a page shorter than 100 ends the list. When 10 full pages are read the list SHALL be returned with `truncated: true`. Every item SHALL carry its author login and `own: true` exactly when that login equals the login of the effector's own YouTrack user. `list_comments` SHALL return a marker only when the last line of the comment text is a valid marker line (PRIM-16) and SHALL NOT return the comment text. A 404 SHALL be `output.outcome` `not_found`. The effector SHALL obtain its own login with `GET /api/users/me?fields=login`; while it is unknown, write operations SHALL be `transient` `own_user_unknown`. `{issue}` SHALL match `^[A-Z][A-Z0-9_]*-[0-9]{1,9}$`.

#### Scenario: Paging

- **GIVEN** an issue has 150 attachments
- **WHEN** they are listed
- **THEN** pages `$skip=0` and `$skip=100` SHALL be read and 150 items returned

#### Scenario: List truncated

- **GIVEN** an issue has 1200 comments
- **WHEN** they are listed
- **THEN** 1000 items SHALL be returned with `truncated: true`

#### Scenario: Marker not on the last line

- **GIVEN** a comment quotes `Aegis-Enrichment-ID: v1:abc:full` in its second line and has further lines after it
- **WHEN** comments are listed
- **THEN** the item SHALL carry no marker

### Requirement: PRIM-15 — Deduplicated attach

`youtrack.attach` SHALL take `issue`, `name` and `blob` (a reference of EFC-12 to an object in `aegis_blobs` with content type `image/png`). `name` is supplied by the caller and SHALL match `^aegis-[a-z0-9-]{1,100}\.png$` (`invalid` `bad_name` otherwise); the effector SHALL NOT derive the name from `effect_key` (EFC-11). Every attempt SHALL first list attachments (PRIM-14, all pages within the page cap) and, if a non-removed attachment with that name and `own: true` exists, finish `ok` with that attachment and `reused: true`; an attachment with that name by another author SHALL NOT count. A 404 from the list SHALL be `precondition` `issue_not_found`; a truncated list SHALL be `precondition` `list_truncated` without upload. Otherwise the effector SHALL verify presence, content type, size and digest of the blob (EFC-12; `invalid` `bad_blob` on any failure), check the per-issue cap of 30 non-removed own attachments whose names match the aegis pattern (`precondition` `cap_reached` when reached), and upload one multipart part `upload1` with type `image/png` under PRIM-17. `output` SHALL carry `attachment_id`, `name`, `size` and `reused`.

#### Scenario: Already attached

- **GIVEN** the issue has a non-removed own `aegis-3f2a9c01d4e5b6a7-latency.png`
- **WHEN** an attach command for that name is handled
- **THEN** no upload SHALL happen and `output` SHALL carry the existing id with `reused: true`

#### Scenario: Same name by another user

- **GIVEN** a human user attached a file named `aegis-3f2a9c01d4e5b6a7-latency.png`
- **WHEN** attach is handled for that name
- **THEN** that file SHALL NOT be reused and the image SHALL be uploaded

#### Scenario: Digest mismatch

- **GIVEN** the stored object digest differs from the reference in `args.blob`
- **WHEN** attach is handled
- **THEN** the result SHALL have class `invalid`, code `bad_blob`, and nothing SHALL be uploaded

#### Scenario: Attachment cap reached

- **GIVEN** the issue already has 30 own aegis attachments, none with the requested name
- **WHEN** attach is handled
- **THEN** the result SHALL have class `precondition`, code `cap_reached`, and nothing SHALL be uploaded

### Requirement: PRIM-16 — Deduplicated comment

Change: the marker line kind is taken from YTE-2: `Aegis-Enrichment-ID` (unchanged default, `v1:` keys) or `Aegis-Comment-ID` (`v2:` keys, for command replies, closure notes and aggregated comments), selected by `args.marker_kind`; the forbidden-line check covers every marker kind of YTE-2; the per-issue cap is kept per marker kind; a comment counts as own only under YTE-21 (own author and marker as last line); a reliable miss after a lost answer leads to a repeat of the post under PRIM-17, never to `uncertain`.

`youtrack.comment` SHALL take `issue`, `text`, `marker` and optional `marker_kind` (`Enrichment` default, or `Comment`). `marker` SHALL match `^[A-Za-z0-9._:-]{1,128}$`, start with `v1:` for `Enrichment` and match YTE-2 for `Comment` (`invalid` `bad_marker` otherwise); the marker line is exactly `Aegis-<marker_kind>-ID: <marker>` and the effector SHALL append it as the last line of the posted text. `text` SHALL be at most 16 KiB of valid UTF-8 without control characters other than newline and tab (`invalid` `bad_text`), and SHALL contain no line that starts with `Aegis-` and contains `-ID:` before its first space, compared case-insensitively (`invalid` `marker_in_text`). Every attempt SHALL first list comments (PRIM-14) and, if a non-deleted comment with `own: true` has exactly that marker line as its last line, finish `ok` with its id and `reused: true`; a comment by another author SHALL NOT count. A 404 from the list SHALL be `precondition` `issue_not_found`; a truncated list SHALL be `precondition` `list_truncated` without posting. Otherwise the effector SHALL check the per-issue cap of the marker kind of this command: the number of non-deleted own comments carrying a marker line of that kind SHALL be below `youtrack.comment_cap.<kind>` (default 20, configurable 20…200, counted per kind; `precondition` `cap_reached`) and post under PRIM-17, requesting the new comment id. `output` SHALL carry `comment_id` and `reused`.

#### Scenario: Marker present

- **GIVEN** an own comment ends with the line `Aegis-Comment-ID: v2:cmd:yt-4-17`
- **WHEN** a comment command with `marker_kind` `Comment` and that marker is handled
- **THEN** no comment SHALL be posted and the existing id SHALL be returned with `reused: true`

#### Scenario: Forged issue marker in comment text

- **GIVEN** `text` contains a line `aegis-issue-id: aegis2i…`
- **WHEN** the command is validated
- **THEN** the result SHALL have class `invalid` and code `marker_in_text`

### Requirement: PRIM-17 — Pre-write marker, reconciliation and repeat on a reliable miss

Change: applies to every `write_nonidempotent` operation (attach, comment, create_issue), with the reconciliation each defines (PRIM-15, PRIM-16 list; YTE-8 field search); the YTE-12 lock and then tokens of all limiter keys are obtained, and `cancel.<cmd_id>` is checked, before `sent.<cmd_id>`; a 429 also raises the shared pause (RLM-7); no waiting signal is published once `sent.<cmd_id>` exists (RLM-8, EFC-17); the attempt number and the delivery bound follow RLM-6 and EFC-5. A miss no longer finishes `uncertain` `unreconciled`: after a reliable miss the effector repeats the write with the same marker, up to `repeat_max` times, and publishes one final result (EFC-18).

Before sending a non-idempotent write, after obtaining, for YouTrack, first the lock (YTE-12) and then every limiter token (RLM-3), and after checking that no cancel record `cancel.<cmd_id>` exists in `aegis_effects` (RLM-12, IF-14; a found record finishes the command `failed` `expired` `cancelled` without a request), the effector SHALL `Create` `sent.<cmd_id>` in `aegis_effects` (EFC-6) holding `target`, `op`, the issue key, the name or marker, `send_seq` (1) and the send time, and no text, image or credential. The lookup of `done.<cmd_id>` (EFC-7) and `sent.<cmd_id>` SHALL precede the `not_after` check of EFC-10. If that `Create` reports that the record exists, or a delivery finds `sent.<cmd_id>` and no `done.<cmd_id>`, the effector SHALL NOT send the write except as a repeat below, also after `not_after`; instead:
- while less than the operation's reconcile grace (default 30 s; for `create_issue` the index lag value `youtrack.create_grace`, default 60 s, YTE-19) has passed since the send time, it SHALL negatively acknowledge with a delay ending at the end of the grace and publish no result and no waiting signal; the grace SHALL always be honoured and SHALL be exempt from the `not_after` and `backoff_max` caps;
- once the grace has passed it SHALL run the operation's reconciliation (list for attach and comment, `youtrack.search_issues` by `Aegis ID` for `create_issue`, YTE-5), even after `not_after`: a match SHALL finish `ok` with `reused: true`; a reconciliation whose read fails transiently or is truncated SHALL negatively acknowledge and SHALL NOT count as a miss.

A miss SHALL be reliable when the operation's reconciliation is a direct read (attach, comment), or after the second miss of YTE-8 for `create_issue`. On a reliable miss, while `send_seq` is at most `repeat_max` (operation `limits`, default 3, 0…10), the effector SHALL repeat the write with the same name or marker on that delivery: take the lock and tokens again (a refusal defers under RLM-5 without changing `sent.<cmd_id>`), update `sent.<cmd_id>` by revision to the next `send_seq` and the new send time (a failed update means another delivery repeated; the delivery SHALL then negatively acknowledge for the grace), and send; the repeat SHALL NOT be an attempt and SHALL be allowed after `not_after`. When `send_seq` exceeds `repeat_max`, a reliable miss SHALL finish `failed` `permanent` `write_not_confirmed`. No effector SHALL finish a write `uncertain`.

A first write SHALL be sent only on a delivery whose attempt number (RLM-6, EFC-5: `NumDelivered` minus `count`, `lock_count` and `reconcile_count` of `defer.<cmd_id>`) does not exceed the effective `max_attempts` and that is taken before `not_after`. Reconcile, repeat and deferred deliveries are not attempts; reconcile and repeat deliveries are counted in `reconcile_count`. A write whose request was sent and whose answer was lost, timed out or was a 5xx SHALL be handled like a delivery that finds `sent.<cmd_id>`. A 401 or 403 is a definite rejection; the single in-attempt retry of PRIM-22 is the only second request allowed. A 429 is a definite non-execution: the effector SHALL raise the shared pause (RLM-7); on a first send, the attempt that created `sent.<cmd_id>` SHALL `Delete` it by revision (STR-2) and then handle the delivery under RLM-5 and PRIM-3; on a repeat it SHALL restore `send_seq` by revision and defer under RLM-5; if that `Delete` or update fails, the delivery SHALL be handled like one that finds `sent.<cmd_id>`. Other definite 4xx answers SHALL finish under PRIM-3, and the sending delivery MAY delete `sent.<cmd_id>` by revision. No other delivery SHALL delete or overwrite `sent.<cmd_id>`.

#### Scenario: Truncated reconciliation result

- **GIVEN** a write has a `sent` record and no final result
- **WHEN** reconciliation returns a truncated list without a match
- **THEN** the delivery SHALL be negatively acknowledged without counting a miss or repeating the write

#### Scenario: Lost answer, item stored

- **GIVEN** an upload timed out after the body was sent and the file was in fact stored
- **WHEN** the command is redelivered after the grace
- **THEN** the list SHALL find the name, the result SHALL be `ok` with `reused: true`, and no second upload SHALL be sent

#### Scenario: Lost answer, item not stored

- **GIVEN** a comment post timed out and the list after the grace finds no own comment with the marker
- **WHEN** the reconcile delivery handles the miss with `send_seq` 1 and `repeat_max` 3
- **THEN** it SHALL update `sent.<cmd_id>` to `send_seq` 2, post the comment once more with the same marker, and publish no result until a later list finds it

#### Scenario: 429 on comment post shared

- **GIVEN** `sent.c2` was created on instance A and the post answers 429 with `Retry-After: 5`
- **WHEN** A handles the answer
- **THEN** A SHALL raise the pause of `youtrack.write` to now + 5 s, delete `sent.c2` by its revision and defer or negatively acknowledge `c2`; instance B SHALL send no YouTrack write until the pause ends

#### Scenario: Token refused before the marker

- **GIVEN** the shared `youtrack.write` bucket refuses a comment with wait 4 s
- **WHEN** the delivery is handled
- **THEN** `sent.<cmd_id>` SHALL NOT be created and the delivery SHALL be deferred under RLM-5

### Requirement: PRIM-18 — No secrets or payloads on the bus or in logs

Change: extended to the waiting signal (RLM-9), limiter records (RLM-2) and the `mark.*`, `defer.*`, `pre.*` and `cancel.*` records (RLM-12).

Commands, results, waiting signals, dead letters, `sent`, `done`, `defer`, `mark`, `pre` and `cancel` records, limiter records, log records and error messages of effectors SHALL NOT contain tokens, Authorization headers or image bytes. Log records, error messages, waiting signals and records other than `done` SHALL NOT contain request or response bodies, comment or description text or query label values. Commands MAY carry matcher values, comment and description text in `args`, and results MAY carry upstream label sets and data returned by a read operation. Log records MAY contain method, route template, status, error class and code, limiter key, sizes, counts and durations.

#### Scenario: YouTrack error log

- **GIVEN** an `append_comment` request answers 403
- **WHEN** the effector logs it
- **THEN** the record SHALL name the route template, the issue and `http_403`, and SHALL NOT contain the comment text, the Authorization header or the token

### Requirement: PRIM-19 — Token sources

Change: each effector process reads only the credentials of its own target.

Each upstream credential SHALL be obtained through a token source, and an effector process SHALL hold only the credentials of the targets it serves. The `env` source SHALL read its variable (`GRAFANA_TOKEN`, `YOUTRACK_TOKEN`) once at start. The `file` source (`grafana.token_file`, `youtrack.token_file`) SHALL read a file from a whole-Secret directory mount, re-read it when its modification time or inode changes and at most every 30 s, trim one trailing newline, and reject empty, multi-line or over-4-KiB content while keeping the last valid token and logging a secret-safe warning naming the key. A token source SHALL also offer an immediate re-read on request, returning whether the token changed. When both sources of one upstream are set, the file source SHALL be used.

#### Scenario: Rotation

- **GIVEN** the Secret file of the YouTrack token is replaced
- **WHEN** the next call is made after the change
- **THEN** the new token SHALL be used without a restart

### Requirement: PRIM-20 — External preconditions and preflight

Change: preflight runs per effector process for its own target only; YouTrack adds the `Aegis ID` field check of YTE-19 (it replaces a full-text marker search check); gates are published in the manifest's top-level `gates` (REG-3) so callers see an unavailable operation without sending; the field check gates `create_issue`. The configuration keys move from `effectors.preflight.*` to the effector's own settings `preflight.*`.

Each effector process SHALL run a read-only preflight of its own target at startup and again every `preflight_interval` (default 5 min). The preflight SHALL NOT fail startup. Each check SHALL report `passed`, `failed` with a reason, or `not configured` when a key it needs is absent (`preflight.dashboard_uid`, `preflight.panel_id`, `preflight.youtrack_issue` of the effector's settings), in which case the check is skipped. The checks and the operations they gate are:

| Effector | Check | Call | Gates |
|---|---|---|---|
| grafana | Grafana health | `/api/health` | nothing |
| grafana | Grafana token | any authenticated Grafana call of the preflight | nothing |
| grafana | Dashboard | `grafana.dashboard` of `preflight.dashboard_uid` | nothing |
| grafana | Renderer | render of `preflight.panel_id` on `preflight.dashboard_uid` | `grafana.render_panel`, only while the answer is identified as renderer-unavailable |
| grafana | Datasource per alias | an alias used by a registered `metrics` template or by `alerts.snapshot`: instant query `vector(1)`; an alias used by a registered `logs` template: `query_range` of the fixed selector `{aegis_probe="none"}` with `limit=1` over the last minute, which is expected to return an empty result | the operations on that alias, only while the uid is unknown to Grafana or the proxy route is not served |
| youtrack | Own user and read | `GET /api/users/me?fields=login` and the attachment list of `preflight.youtrack_issue` | nothing |
| youtrack | `Aegis ID` field | the project custom-field list of every project in `youtrack.projects` (YTE-19) | `youtrack.create_issue`, while a project lacks the field |

Only a check that identifies a configuration state SHALL gate operations, and it SHALL gate them with class `precondition`: the renderer gate with code `renderer_unavailable`; the field gate `gates.aegis_id_field` (YTE-19) with code `create_gate_closed`, because the duplicate-free create of YTE-7 and YTE-8 depends on finding the `Aegis ID` value after a lost answer (a gated `create_issue` sends nothing and never creates `sent.<cmd_id>`; the index lag is not gated, it only sets `youtrack.create_grace`); and the datasource gate with code `unsupported_datasource` both when the uid is unknown to Grafana and when the proxy route is not served. Code `unknown_datasource` SHALL be used only for a datasource alias that is not configured (PRIM-5) and is not produced by the preflight. A check that fails by unreachability, timeout, an authentication answer or a 5xx SHALL NOT gate any operation; the operation's own call then classifies the failure. An empty answer of the datasource check SHALL count as passed. The kind of a datasource alias (metrics or logs) SHALL be derived only from the templates registered for it under PRIM-24 and from the operations that use it; there SHALL be no configuration key for a datasource kind and none for a logs probe selector. An alias used by no registered template and not by `alerts.snapshot` SHALL NOT be probed. Every gate SHALL be published in the manifest's top-level `gates` as `{<op>: {state: open|closed, code}}` (REG-3), and SHALL clear when its check passes again, without a restart.

#### Scenario: Renderer missing at startup

- **GIVEN** the preflight render answer is identified as renderer-unavailable
- **WHEN** the Grafana effector starts
- **THEN** startup SHALL continue, `gates.render_panel` SHALL be published with `renderer_unavailable`, and render commands SHALL finish `precondition` `renderer_unavailable`

#### Scenario: Field missing

- **GIVEN** the custom-field list of a configured project answers without `Aegis ID`
- **WHEN** the preflight completes
- **THEN** `gates.aegis_id_field` SHALL be published `closed` with `create_gate_closed`, `create_issue` commands SHALL finish `precondition` `create_gate_closed` without a request, and other YouTrack operations SHALL stay open

#### Scenario: YouTrack unreachable does not gate

- **GIVEN** the `Aegis ID` field check times out
- **WHEN** the preflight completes
- **THEN** the state of `gates.aegis_id_field` SHALL stay as it was

### Requirement: PRIM-22 — Authentication failures in effectors

On HTTP 401 an effector SHALL request an immediate re-read from its token source (PRIM-19). If the token changed, the call SHALL be retried once within the same attempt; otherwise, or if the retry answers 401 again, the attempt SHALL finish `failed` with class `unauthorized` and code `http_401`, without negative acknowledgement. An HTTP 403 SHALL finish `unauthorized` `http_403` and a redirect `unauthorized` `redirect`. These rules SHALL apply only to effector operations.

#### Scenario: Persistent 401

- **GIVEN** an upstream answers 401 and the re-read returns the same token
- **WHEN** the command is handled
- **THEN** no further request SHALL be sent and the result SHALL have status `failed`, class `unauthorized` and code `http_401`

#### Scenario: Rotated token

- **GIVEN** an upstream answers 401 and the re-read returns a new token
- **WHEN** the call is retried with the new token in the same attempt and succeeds
- **THEN** the result SHALL be the operation's normal outcome and `attempts` SHALL count one attempt

#### Scenario: Forbidden

- **GIVEN** an upstream answers 403
- **WHEN** the command is handled
- **THEN** the result SHALL have class `unauthorized` and code `http_403`

### Requirement: PRIM-24 — Query template grammar and registration

A query template is text with placeholders of exactly three forms: `{{selector}}` (all command matchers as `name="value"` pairs joined by `,`, sorted by name), `{{value:<label>}}` (the escaped string literal of one matcher) and `{{num:<name>}}` (one numeric parameter), where `<label>` matches `^[a-zA-Z_][a-zA-Z0-9_]*$` and `<name>` matches `^[a-z][a-z0-9_]{0,30}$`. Any other occurrence of `{{` or `}}` SHALL make the template invalid. Substitution SHALL be a single pass over the registered text: substituted text SHALL NOT be scanned for placeholders again. Settings-level references `${profile.*}` are not part of this grammar: they SHALL be expanded when the process settings are loaded (EFR-22), before registration, so that each profile registers its own fully expanded template under `<process type>.<profile>.<item id>` and no `${…}` text ever reaches the runtime scanner; a registered text that still contains `${` SHALL make the template invalid. At startup, after the settings are validated under EFR-22 and before any consumer starts, the query effector SHALL accept templates handed over through the registration function of EFC-15 for each process settings file, each with an id `<process type>.<profile>.<item id>` matching `^[a-z][a-z0-9_]{0,30}\.[a-z0-9_-]{1,64}\.[a-z0-9-]{1,40}$`, a kind `metrics` or `logs`, a datasource alias and the text, and SHALL validate every placeholder, every label name and that the alias is configured. A validation failure SHALL be reported to the loader as a rejected entry under EFC-15, making the settings file invalid under EFR-22, naming the template id and the failed check, never the template text. A template declaring `{{selector}}` SHALL accept any matcher set; otherwise the matcher set SHALL equal the declared `{{value:…}}` labels. A `metrics` template SHALL be usable only by `metrics.query` and `metrics.query_range`, a `logs` template only by `logs.query_range`, and only with its registered alias (`invalid` `template_kind_mismatch` or `datasource_mismatch` otherwise). The parameter set of a command SHALL equal the declared `{{num:…}}` names. Templates SHALL NOT be read from the aegis configuration file. A successful registration SHALL replace its whole revision as in `EFC-15`. A template registry SHALL retain the five most recently accepted settings revisions of each process type and SHALL remove all of that type's revisions when its registration key is deleted.

#### Scenario: Valid template registered

- **GIVEN** settings declare item `latency` of profile `rt-order-exec` with text `histogram_quantile(0.99, sum by (le) (rate(order_exec_seconds_bucket{namespace={{value:namespace}}}[5m])))` and kind `metrics`
- **WHEN** the process loader hands it over at startup
- **THEN** it SHALL be registered as `enrich.rt-order-exec.latency` with required matcher `namespace`

#### Scenario: Nested placeholder rejected

- **GIVEN** a template text contains `{{value:{{num:x}}}}`
- **WHEN** it is handed over
- **THEN** registration SHALL fail and the loader SHALL treat the settings file as invalid, naming the template id

#### Scenario: Profile reference expanded before registration

- **GIVEN** settings declare item `latency` with text `rate(x_total{namespace={{value:namespace}}}[${profile.window}])` for profiles `lp` (window `5m`) and `rt` (window `1m`)
- **WHEN** the settings are loaded and the templates are registered
- **THEN** `enrich.lp.latency` SHALL be registered with `[5m]` and `enrich.rt.latency` with `[1m]`, and neither registered text SHALL contain `${`

#### Scenario: Kind mismatch

- **GIVEN** `enrich.lp.errors` is registered with kind `logs`
- **WHEN** a `metrics.query_range` command names `enrich.lp.errors`
- **THEN** the result SHALL have class `invalid` and code `template_kind_mismatch`
