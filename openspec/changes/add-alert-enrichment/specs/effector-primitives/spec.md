# effector-primitives Specification

## Purpose

Define the closed set of effector primitives that the alert-enrichment layers ultimately call: read operations on Grafana, its metrics and logs datasources and YouTrack lists, and the two deduplicated YouTrack writes (attach and comment). This capability owns each operation's arguments, outputs, HTTP calls, read and output caps, error classes and codes, write deduplication and uncertain-write reconciliation, the query template grammar and its registration, escaping, credentials and the runtime preflight. The command and result envelopes, subjects, consumers, retry, dead letters, `done.<cmd_id>` and `sent.<cmd_id>` records, blob references, buckets and the configuration contract are owned by the effector contract, effect runtime, storage and process-lifecycle capabilities and are referenced here by requirement id (EFC-1…EFC-15, EFR-15, EFR-22, STR-1, IF-14, IF-18). Text composition helpers such as `md_text` are pure helpers of the process surface (PRC-24), not primitives.

Requirement ids PRIM-21 and PRIM-23 are withdrawn and SHALL NOT be reused.

## ADDED Requirements

### Requirement: PRIM-1 — Closed operation set

Effectors SHALL execute only the operations `grafana.search`, `grafana.dashboard`, `grafana.render_panel`, `metrics.query`, `metrics.query_range`, `logs.query_range`, `alerts.snapshot`, `youtrack.list_attachments`, `youtrack.attach`, `youtrack.list_comments` and `youtrack.comment`, each addressed as `<target>.<op>` on subject `aegis.cmd.<target>.<op>` (EFC-1) and consumed through durable `eff-<target>-<op>` (EFC-5). An operation is enabled only when it is configured under `effectors.<target>.<op>` (IF-18); a process that calls an operation that is not configured SHALL be rejected at load time as an unknown target (EFR-15). A command whose `target` and `op` do not name an operation of this set SHALL finish with status `failed`, class `invalid` and code `unknown_operation` without an upstream call.

#### Scenario: Unknown operation

- **GIVEN** the Grafana effector is running
- **WHEN** a command arrives with `target` `grafana` and `op` `delete_dashboard`
- **THEN** the result SHALL have status `failed`, class `invalid`, code `unknown_operation`, and no HTTP request SHALL be sent

#### Scenario: Caller of an unconfigured operation

- **GIVEN** `effectors.grafana.render_panel` is not configured
- **WHEN** a loaded process definition calls `grafana.render_panel`
- **THEN** startup SHALL fail as for an unknown call target, naming the process and the target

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

Effectors SHALL use only the error classes of EFC-4 and SHALL classify upstream answers and local checks as follows; the code is the value of `error.code`:
- `transient`: upstream 5xx (`http_5xx`), connection failure (`connect`), a malformed or unexpected answer (`bad_answer`), an upstream or local rate limit (`rate_limited`), an unknown own YouTrack user (`own_user_unknown`), and query errors named transient by PRIM-10;
- `timeout`: an upstream call that exceeded its bound of PRIM-13 or the attempt timeout (`timeout`);
- `unauthorized`: per PRIM-22 (`http_401`, `http_403`, `redirect`);
- `limit`: an upstream answer over its read cap (`too_large`);
- `precondition`: `renderer_unavailable`, `unknown_datasource`, `unsupported_api`, `unsupported_datasource`, `unsupported_schema`, `issue_not_found`, `list_truncated`, `cap_reached`;
- `invalid`: `unknown_operation` (PRIM-1), `bad_uid`, `bad_limit`, `bad_window`, `bad_panel_id`, `bad_vars`, `bad_args` (PRIM-2, PRIM-7…PRIM-11; `bad_args` for any other type, range or pattern failure of `args`), `bad_step` (PRIM-10), `missing_matcher` (PRIM-11), `bad_matcher`, `placeholder_mismatch`, `unknown_template` (PRIM-6), `template_kind_mismatch`, `datasource_mismatch` (PRIM-24), `bad_name`, `bad_marker`, `bad_text`, `marker_in_text` (PRIM-15, PRIM-16) and `bad_blob` for a blob reference that is absent, of the wrong content type, or whose size or digest does not match the stored object (EFC-12, PRIM-15);
- `permanent`: upstream 400 or 422 and query errors named permanent by PRIM-10 (`http_4xx`, `bad_query`);
- `uncertain`: a write whose outcome could not be reconciled (`unreconciled`, PRIM-17).

Only `transient` and `timeout` SHALL be retried, by negative acknowledgement with the delay of EFC-8; for a write operation once `sent.<cmd_id>` exists, PRIM-17 SHALL govern instead of this retry rule. For `rate_limited` the delay SHALL be `max(backoff delay, Retry-After)` capped at the effective `backoff_max`; when that delay would end after the command's `not_after`, the effector SHALL use a delay that ends at `not_after`, so that the next delivery finishes `expired` (EFC-10) unless PRIM-17 governs it. Final failures and dead letters SHALL follow EFC-9.

#### Scenario: Upstream unavailable

- **GIVEN** Grafana answers 503 and attempts remain
- **WHEN** a `grafana.dashboard` command is handled
- **THEN** the delivery SHALL be negatively acknowledged with the backoff delay and no result SHALL be published

#### Scenario: Rate limited with hint

- **GIVEN** an upstream answers 429 with `Retry-After: 7`, the backoff delay is 2 s, `backoff_max` is 60 s and `not_after` is 60 s away
- **WHEN** the command is handled
- **THEN** the delivery SHALL be negatively acknowledged with a delay of 7 s, class `transient`, code `rate_limited`

#### Scenario: Retry-After beyond not_after

- **GIVEN** an upstream answers 429 with `Retry-After: 600`, `backoff_max` is 300 s and `not_after` is 40 s away
- **WHEN** the command is handled
- **THEN** the delivery SHALL be negatively acknowledged with a delay of at most 40 s, and the next delivery SHALL finish `expired` without an upstream call

### Requirement: PRIM-4 — Data outcomes are not errors

A query with no series or streams SHALL finish with status `ok` and `output.outcome` `empty`. `grafana.dashboard` for an absent uid and a YouTrack list for an absent issue SHALL finish with status `ok` and `output.outcome` `not_found`. A 404 from `/api/search` or from a datasource proxy route SHALL be class `precondition` with code `unsupported_datasource` for a proxy route and `unsupported_api` for `/api/search`, never `output.outcome` `not_found`.

#### Scenario: No series

- **GIVEN** a metrics query whose result list is empty
- **WHEN** the answer has status `success`
- **THEN** the result SHALL have status `ok`, `output.outcome` `empty`, and SHALL NOT be retried

#### Scenario: Absent dashboard

- **GIVEN** Grafana answers 404 for uid `cbridge-v2-gone`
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

- **GIVEN** dashboard `cbridge-v2-orders` exists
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

- **GIVEN** matchers are `team="cbridge"` and `category="router"` without `kubernetes_cluster_name`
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

Each upstream call SHALL be bounded inside the attempt: Grafana reads and instant queries 10 s, range queries 15 s, render 25 s, YouTrack reads 10 s per page, attachment upload 20 s, comment 10 s; a call that exceeds its bound or the attempt timeout (EFC-5) SHALL be cancelled and classed `timeout`. An effector SHALL fetch from its consumer only as many deliveries as it has free execution slots of the operation's configured concurrency and SHALL keep no backlog of fetched, unstarted deliveries. A delivery whose `cmd_id` is already executing in the same instance SHALL NOT start a second execution; it SHALL be negatively acknowledged with a delay of at least the operation's call budget and SHALL publish no result. Within one instance at most one YouTrack write per issue SHALL run at a time. A local rate limit per upstream SHALL apply (default 5 requests per second); a delivery that cannot obtain a token within 1 s SHALL be `transient` `rate_limited`. For `youtrack.attach` and `youtrack.comment` the token for the write SHALL be obtained before `sent.<cmd_id>` is created (PRIM-17), so that a missing token never follows that record.

#### Scenario: Render timeout

- **GIVEN** the renderer does not answer within 25 s
- **WHEN** a render is requested
- **THEN** the call SHALL be cancelled and the attempt SHALL be classed `timeout`

#### Scenario: All slots busy

- **GIVEN** `grafana.render_panel` has concurrency 2 and is running 2 renders
- **WHEN** further render commands are pending in the stream
- **THEN** the effector SHALL NOT fetch them until a slot is free

#### Scenario: Redelivered while executing

- **GIVEN** command `c1` is executing in the YouTrack effector
- **WHEN** a redelivery of `c1` arrives in the same instance
- **THEN** no second execution of `c1` SHALL start, the redelivery SHALL be negatively acknowledged with a delay and no result SHALL be published for it

#### Scenario: Same-issue writes

- **GIVEN** two `youtrack.comment` commands for issue `ITI-1` arrive together
- **WHEN** both are handled in one instance
- **THEN** the second SHALL start its list-before-write only after the first has finished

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

`youtrack.comment` SHALL take `issue`, `text` and `marker`. `marker` is supplied by the caller as a key matching `^[A-Za-z0-9._:-]{1,128}$` that starts with `v1:` (`invalid` `bad_marker` otherwise); the marker line is exactly `Aegis-Enrichment-ID: <marker>` and the effector SHALL append it as the last line of the posted text. `text` SHALL be at most 16 KiB of valid UTF-8 without control characters other than newline and tab (`invalid` `bad_text` otherwise), and SHALL contain no line that starts with `Aegis-Enrichment-ID:` compared case-insensitively (`invalid` `marker_in_text`). Every attempt SHALL first list comments (PRIM-14) and, if a non-deleted comment with `own: true` has exactly that marker line as its last line, finish `ok` with its id and `reused: true`; a comment by another author SHALL NOT count whatever its text. A 404 from the list SHALL be `precondition` `issue_not_found`; a truncated list SHALL be `precondition` `list_truncated` without posting. Otherwise the effector SHALL check the per-issue cap of 20 non-deleted own comments carrying a marker (`precondition` `cap_reached`) and post under PRIM-17, requesting the new comment id. `output` SHALL carry `comment_id` and `reused`.

#### Scenario: Marker present

- **GIVEN** an own comment ends with the line `Aegis-Enrichment-ID: v1:3f2a9c01d4e5b6a7:full`
- **WHEN** a comment command with that marker is handled
- **THEN** no comment SHALL be posted and the existing id SHALL be returned with `reused: true`

#### Scenario: Marker in another user's comment

- **GIVEN** a human user pasted the exact marker line as the last line of a comment
- **WHEN** the comment command is handled
- **THEN** that comment SHALL NOT be reused and the enrichment comment SHALL be posted

#### Scenario: Marker-like line in the text

- **GIVEN** `text` contains a line `aegis-enrichment-id: v1:x:full` without the U+200B prefix
- **WHEN** the command is validated
- **THEN** the result SHALL have class `invalid` and code `marker_in_text`

#### Scenario: Bad UTF-8

- **GIVEN** the text contains the byte sequence `0xC3 0x28`
- **WHEN** the command is validated
- **THEN** the result SHALL have class `invalid`, code `bad_text`, and no request SHALL be sent

#### Scenario: Truncated comment list

- **GIVEN** the issue has more than 1000 comments
- **WHEN** the comment is handled
- **THEN** the result SHALL have class `precondition`, code `list_truncated`, and nothing SHALL be posted

### Requirement: PRIM-17 — Pre-write marker and reconciliation without re-send

Before sending an upload or a comment post, and after obtaining the local rate-limit token for it (PRIM-13), the effector SHALL `Create` the record `sent.<cmd_id>` in KV bucket `aegis_effects` (EFC-6) holding `target`, `op`, `issue`, the name or marker and the send time, and no text, image or credential. The lookup of `done.<cmd_id>` (EFC-7) and `sent.<cmd_id>` SHALL precede the `not_after` check of EFC-10. If that `Create` reports that the record exists, or a delivery finds `sent.<cmd_id>` and no `done.<cmd_id>`, the effector SHALL NOT send the write, also when the delivery is taken after `not_after`; instead:
- while less than the reconcile grace (default 30 s) has passed since the send time, it SHALL negatively acknowledge with a delay ending at the end of the grace and publish no result; the grace SHALL always be honoured, whatever the delivery count, and SHALL be exempt from the `not_after` and `backoff_max` caps (EFC-6, EFC-8);
- once the grace has passed it SHALL only list (PRIM-14), even after `not_after`: a match under PRIM-15 or PRIM-16 SHALL finish `ok` with `reused: true`; a miss SHALL finish `failed` with class `uncertain` and code `unreconciled`.

A write SHALL be sent only on a delivery whose count does not exceed the effective `max_attempts` (EFC-8) and that is taken before `not_after`. Deliveries that find `sent.<cmd_id>` (the grace negative acknowledgement and the list-only reconciliation) are not attempts and SHALL NOT count against `max_attempts`: they use the two spare deliveries that the consumer allows beyond `max_attempts` (EFC-5, EFC-6, EFC-8), and a reconciliation SHALL list whatever its delivery count. A reconciliation whose list fails transiently SHALL negatively acknowledge while the delivery count is below the consumer's `MaxDeliver`, and on that last delivery SHALL finish `uncertain` `unreconciled`; a command whose deliveries are used up by crashes finishes under SCH-6 with its effect unknown.

A write whose request was sent and whose answer was lost, timed out or was a 5xx SHALL be handled like a delivery that finds `sent.<cmd_id>`, never by the retry rule of PRIM-3. A 401 or 403 answer to the write is a definite rejection: nothing was stored, and the single in-attempt retry of PRIM-22 after a changed token SHALL be allowed as the only second request for that command. A 429 answer to the write is a definite non-execution: the attempt that created `sent.<cmd_id>` SHALL `Delete` it by its revision (STR-2, as EFC-6 allows only to that attempt after a definite rejection) and then negatively acknowledge as `transient` `rate_limited` under PRIM-3; if that `Delete` fails, the delivery SHALL be handled like one that finds `sent.<cmd_id>`. Any other definite 4xx answer to the write SHALL finish under PRIM-3; after a definite rejection (401 or 403 without a successful retry, or another 4xx) the creating attempt MAY likewise delete `sent.<cmd_id>` by its revision before recording the outcome. No other attempt SHALL delete or overwrite `sent.<cmd_id>`. Apart from these cases the effector SHALL never send a second write for a command whose `sent.<cmd_id>` exists. The final outcome SHALL be recorded and published under EFC-6 and EFC-9. A write command taken after `not_after` that finds no `sent.<cmd_id>` SHALL finish `expired` (EFC-10) without a write; one that finds `sent.<cmd_id>` SHALL be reconciled as above and SHALL NOT finish `expired`.

#### Scenario: Lost answer, item stored

- **GIVEN** an upload timed out after the body was sent and the file was in fact stored
- **WHEN** the command is redelivered after the grace
- **THEN** the list SHALL find the name, the result SHALL be `ok` with `reused: true`, and no second upload SHALL be sent

#### Scenario: Lost answer, item not visible

- **GIVEN** a comment post timed out after the body was sent
- **WHEN** the command is redelivered after the grace and the list does not show the marker
- **THEN** no comment SHALL be posted and the result SHALL have status `failed`, class `uncertain` and code `unreconciled`

#### Scenario: Redelivery inside the grace

- **GIVEN** `sent.c1` was created 10 s ago and `done.c1` does not exist
- **WHEN** command `c1` is delivered again, whatever its delivery count
- **THEN** no YouTrack request SHALL be sent and the delivery SHALL be negatively acknowledged with a delay of about 20 s

#### Scenario: Foreign marker during reconciliation

- **GIVEN** a comment post lost its answer and, on redelivery, the only comment ending with the marker line was written by another user
- **WHEN** the command is reconciled
- **THEN** the result SHALL have class `uncertain` and code `unreconciled`

#### Scenario: Lost answer on the last write attempt

- **GIVEN** `max_attempts` is 5 and an upload sent on delivery 5 loses its answer
- **WHEN** the effector handles the loss and the command is delivered again
- **THEN** delivery 5 SHALL be negatively acknowledged with the rest of the grace, delivery 6 after the grace SHALL only list, and no second upload SHALL be sent

#### Scenario: Redelivery after not_after reconciles

- **GIVEN** a comment post of command `c4` lost its answer, `sent.c4` exists, `done.c4` does not, the grace has passed and `not_after` of `c4` has passed
- **WHEN** command `c4` is delivered again
- **THEN** no comment SHALL be posted, the effector SHALL list comments, and the result SHALL be `ok` with `reused: true` when the own marker line is found or `failed` `uncertain` `unreconciled` otherwise, never `expired`

#### Scenario: Write not started before not_after

- **GIVEN** a `youtrack.attach` command whose `not_after` has passed and no `sent.<cmd_id>` exists
- **WHEN** it is delivered
- **THEN** no list and no upload SHALL be sent and the result SHALL have status `expired`

#### Scenario: 429 on comment post

- **GIVEN** `sent.c2` was created and the comment post of command `c2` answers 429 with `Retry-After: 5`
- **WHEN** the effector handles the answer
- **THEN** the attempt that created `sent.c2` SHALL delete it by its revision, negatively acknowledge as `transient` `rate_limited` with a delay of at least 5 s, and the next delivery SHALL list and post normally

#### Scenario: Local rate-limit token not obtained

- **GIVEN** the local YouTrack limiter yields no token within 1 s for a comment post
- **WHEN** the effector handles the delivery
- **THEN** `sent.<cmd_id>` SHALL NOT be created and the delivery SHALL be negatively acknowledged as `transient` `rate_limited`

#### Scenario: 401 on upload with rotated token

- **GIVEN** `sent.c3` was created and the upload answers 401, and the token re-read returns a new token
- **WHEN** the effector handles the answer
- **THEN** it SHALL send the upload once more with the new token in the same attempt, and a second 401 SHALL finish `unauthorized` `http_401` without a further request

### Requirement: PRIM-18 — No secrets or payloads on the bus or in logs

Commands, results, dead letters, `sent.<cmd_id>` and `done.<cmd_id>` records, log records and error messages of effectors SHALL NOT contain tokens, Authorization headers or image bytes. Log records, error messages and `sent.<cmd_id>` records SHALL NOT contain request or response bodies, comment text or query label values. Commands MAY carry matcher values and comment text in `args`, and results MAY carry upstream label sets and data returned by a read operation. Log records MAY contain method, route template, status, error class and code, sizes, counts and durations.

#### Scenario: Auth failure log

- **GIVEN** Grafana answers 401
- **WHEN** the effector logs it
- **THEN** the record SHALL name the route template and status and SHALL NOT contain the token or the query string

### Requirement: PRIM-19 — Token sources

Each upstream credential SHALL be obtained through a token source. The `env` source SHALL read its variable (`GRAFANA_TOKEN`, `YOUTRACK_TOKEN`) once at start. The `file` source (`grafana.token_file`, `youtrack.token_file`) SHALL read a file from a whole-Secret directory mount, re-read it when its modification time or inode changes and at most every 30 s, trim one trailing newline, and reject empty, multi-line or over-4-KiB content while keeping the last valid token and logging a secret-safe warning naming the key. A token source SHALL also offer an immediate re-read on request, returning whether the token changed. When both sources of one upstream are set, the file source SHALL be used.

#### Scenario: Rotation

- **GIVEN** the Secret file is replaced with a new token
- **WHEN** the next call is made after the change
- **THEN** the new token SHALL be used without a restart

#### Scenario: Bad file

- **GIVEN** the file becomes empty
- **WHEN** it is re-read
- **THEN** the last valid token SHALL stay in use and a warning SHALL name the key without any file content

### Requirement: PRIM-20 — External preconditions and preflight

When at least one effector operation is configured the process SHALL run a read-only preflight at startup and again every `effectors.preflight_interval` (default 5 min). The preflight SHALL NOT fail startup. Each check SHALL report `passed`, `failed` with a reason, or `not configured` when a key it needs is absent (`effectors.preflight.dashboard_uid`, `effectors.preflight.panel_id`, `effectors.preflight.youtrack_issue`, IF-18), in which case the check is skipped. The checks and the operations they gate are:

| Check | Call | Gates |
|---|---|---|
| Grafana health | `/api/health` | nothing |
| Grafana token | any authenticated Grafana call of the preflight | nothing |
| Dashboard | `grafana.dashboard` of `effectors.preflight.dashboard_uid` | nothing |
| Renderer | render of `effectors.preflight.panel_id` on `effectors.preflight.dashboard_uid` | `grafana.render_panel`, only while the answer is identified as renderer-unavailable |
| Datasource per alias | an alias used by a registered `metrics` template or by `alerts.snapshot`: instant query `vector(1)`; an alias used by a registered `logs` template: `query_range` of the fixed selector `{aegis_probe="none"}` with `limit=1` over the last minute, which is expected to return an empty result | the operations on that alias, only while the uid is unknown to Grafana or the proxy route is not served |
| YouTrack own user and read | `GET /api/users/me?fields=login` and the attachment list of `effectors.preflight.youtrack_issue` | nothing |

Only a check that identifies a configuration state SHALL gate operations, and it SHALL gate them with class `precondition`: the renderer gate with code `renderer_unavailable`, and the datasource gate with code `unsupported_datasource` both when the uid is unknown to Grafana and when the proxy route is not served. Code `unknown_datasource` SHALL be used only for a datasource alias that is not configured (PRIM-5) and is not produced by the preflight. A check that fails by unreachability, timeout, an authentication answer or a 5xx SHALL NOT gate any operation; the operation's own call then classifies the failure. A gate SHALL clear when its check passes again, without a restart. An empty answer of the datasource check SHALL count as passed. The kind of a datasource alias (metrics or logs) SHALL be derived only from the templates registered for it under PRIM-24 and from the operations that use it; there SHALL be no configuration key for a datasource kind (no `grafana.datasources.<alias>.type`) and none for a logs probe selector (no `effectors.preflight.logs_selector`). An alias used by no registered template and not by `alerts.snapshot` SHALL NOT be probed.

#### Scenario: Renderer missing at startup

- **GIVEN** the preflight render answer is identified as renderer-unavailable
- **WHEN** the process starts
- **THEN** startup SHALL continue, a warning SHALL name the check and render commands SHALL finish `precondition` `renderer_unavailable`

#### Scenario: Renderer deployed later

- **GIVEN** the renderer check failed at startup
- **WHEN** a later periodic preflight finds the renderer available
- **THEN** the gate SHALL clear and the next render command SHALL call Grafana without a restart

#### Scenario: Grafana unreachable at preflight, reachable at command time

- **GIVEN** the preflight could not reach Grafana and reported its checks `failed` with reason `unreachable`
- **WHEN** a render or query command is handled after Grafana became reachable and before the next preflight
- **THEN** the command SHALL call Grafana and SHALL succeed

#### Scenario: Logs alias probed with an empty query

- **GIVEN** alias `logs` is used only by a registered `logs` template and its Loki answers `{aegis_probe="none"}` with status `success` and no streams
- **WHEN** the preflight runs
- **THEN** the datasource check of `logs` SHALL be `passed` and no `vector(1)` query SHALL be sent to it

#### Scenario: Preflight key absent

- **GIVEN** `effectors.preflight.youtrack_issue` is not configured
- **WHEN** the preflight runs
- **THEN** the YouTrack attachment-list check SHALL be reported `not configured` and no operation SHALL be gated by it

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

A query template is text with placeholders of exactly three forms: `{{selector}}` (all command matchers as `name="value"` pairs joined by `,`, sorted by name), `{{value:<label>}}` (the escaped string literal of one matcher) and `{{num:<name>}}` (one numeric parameter), where `<label>` matches `^[a-zA-Z_][a-zA-Z0-9_]*$` and `<name>` matches `^[a-z][a-z0-9_]{0,30}$`. Any other occurrence of `{{` or `}}` SHALL make the template invalid. Substitution SHALL be a single pass over the registered text: substituted text SHALL NOT be scanned for placeholders again. Settings-level references `${profile.*}` are not part of this grammar: they SHALL be expanded when the process settings are loaded (EFR-22), before registration, so that each profile registers its own fully expanded template under `<process type>.<profile>.<item id>` and no `${…}` text ever reaches the runtime scanner; a registered text that still contains `${` SHALL make the template invalid. At startup, after the settings are validated under EFR-22 and before any consumer starts, the query effector SHALL accept templates handed over through the registration function of EFC-15 for each process settings file, each with an id `<process type>.<profile>.<item id>` matching `^[a-z][a-z0-9_]{0,30}\.[a-z0-9_-]{1,64}\.[a-z0-9-]{1,40}$`, a kind `metrics` or `logs`, a datasource alias and the text, and SHALL validate every placeholder, every label name and that the alias is configured. A validation failure SHALL be reported to the loader as a rejected entry under EFC-15, making the settings file invalid under EFR-22, naming the template id and the failed check, never the template text. A template declaring `{{selector}}` SHALL accept any matcher set; otherwise the matcher set SHALL equal the declared `{{value:…}}` labels. A `metrics` template SHALL be usable only by `metrics.query` and `metrics.query_range`, a `logs` template only by `logs.query_range`, and only with its registered alias (`invalid` `template_kind_mismatch` or `datasource_mismatch` otherwise). The parameter set of a command SHALL equal the declared `{{num:…}}` names. Templates SHALL NOT be read from the aegis configuration file.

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
