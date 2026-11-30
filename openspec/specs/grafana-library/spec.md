# grafana-library Specification

## Purpose

Provide reusable process modules that put Grafana-derived evidence into a ticket: panel images, query summaries, the active-alerts snapshot, past-period comparison, and one idempotent comment per plan. The enrichment process calls only high-level modules; high-level modules compose low-level single-task modules; only low-level modules call primitives (effector operations). Every call travels over the bus as a runtime command and result. The capability also defines the enrichment settings model (profiles, items, query templates) and the runbook coverage ledger.

## Requirements

### Requirement: GRL-1 — Layers and allowed calls

Change (against add-alert-enrichment GRL-1): the render edge of `panel_render_attach` and the comment edge of `ticket_comment_once` go through `aggregate` (families `render_coalesce`, `yt_slices`), which is not a depth level; a low-level module may call `aggregate` and no other module.

The library SHALL consist of these process modules (callable processes, EFR-2), each named by one token:
- high-level: `context_alert`, `compare_past_period`, `snapshot_active_alerts`, `ticket_note`;
- low-level single-task: `panel_resolve`, `panel_render_attach`, `query_run_summarize`, `alerts_query`, `ticket_comment_once`.

The allowed edges SHALL be:
- the enrichment process → `context_alert`, `compare_past_period`, `snapshot_active_alerts`, `ticket_note` (high-level modules only; there is no level skip);
- `context_alert` → `panel_resolve`, `panel_render_attach`, `query_run_summarize`;
- `compare_past_period` → `panel_resolve`, `panel_render_attach`, `query_run_summarize`;
- `snapshot_active_alerts` → `alerts_query`;
- `ticket_note` → `ticket_comment_once`;
- `panel_resolve` → `grafana.dashboard`; `panel_render_attach` → `aggregate` (family `render_coalesce`, GRL-9), `youtrack.attach`; `query_run_summarize` → `metrics.query`, `metrics.query_range`, `logs.query_range`; `alerts_query` → `alerts.snapshot`; `ticket_comment_once` → `aggregate` (family `yt_slices`, GRL-14).

A high-level module SHALL NOT call another high-level module or a primitive; a low-level module SHALL NOT call a
module other than `aggregate`. Link building, panel selection and comment text composition SHALL be pure helpers, not
modules. Each module SHALL declare its `layer` and its `calls` list in its definition; a CI check of this change SHALL
fail with `layer violation: <module> -> <target>` on any edge not listed above (target existence stays with the
runtime loader, EFR-15). A call to `aggregate` SHALL NOT count as a depth level: the sink call it makes is counted at
the depth the direct primitive call would have (EFR-27). The enrichment process's calls are at depth 1; no path SHALL
exceed depth 3, one below the runtime depth cap of 4 (EFR-16):

| Path | Depths |
|---|---|
| enrich → `context_alert` → `panel_resolve` → `grafana.dashboard` | 1, 2, 3 |
| enrich → `context_alert` → `panel_render_attach` → `aggregate` (`grafana.render_panel`) / `youtrack.attach` | 1, 2, 3 |
| enrich → `compare_past_period` → `panel_resolve` / `panel_render_attach` / `query_run_summarize` → primitive or `aggregate` | 1, 2, 3 |
| enrich → `snapshot_active_alerts` → `alerts_query` → `alerts.snapshot` | 1, 2, 3 |
| enrich → `ticket_note` → `ticket_comment_once` → `aggregate` (`youtrack.comment`) | 1, 2, 3 |

#### Scenario: layer skip rejected
- **GIVEN** the definition of `context_alert` lists `grafana.render_panel` in `calls`
- **WHEN** the layer check runs
- **THEN** it SHALL fail with `layer violation: context_alert -> grafana.render_panel`

#### Scenario: deepest path
- **GIVEN** the enrichment process calls `context_alert` for a panel item
- **WHEN** `context_alert` calls `panel_render_attach`, which calls `youtrack.attach`
- **THEN** the call depths SHALL be 1, 2 and 3

#### Scenario: root may not render
- **GIVEN** the definition of `enrich` lists `panel_render_attach` in `calls`
- **WHEN** the layer check runs
- **THEN** it SHALL fail with `layer violation: enrich -> panel_render_attach`

#### Scenario: root may not call ticket_comment_once
- **GIVEN** the definition of `enrich` lists `ticket_comment_once` in `calls`
- **WHEN** the layer check runs
- **THEN** it SHALL fail with `layer violation: enrich -> ticket_comment_once`

#### Scenario: comment path depths with aggregation
- **GIVEN** the enrichment process calls `ticket_note` for the summary comment of plan `full`
- **WHEN** `ticket_note` calls `ticket_comment_once`, which calls `aggregate`, which flushes to `youtrack.comment`
- **THEN** the counted call depths SHALL be 1, 2 and 3, and the cap of 4 SHALL leave one spare level

#### Scenario: high-level module may not call aggregate
- **GIVEN** the definition of `ticket_note` lists `aggregate` in `calls`
- **WHEN** the layer check runs
- **THEN** it SHALL fail with `layer violation: ticket_note -> aggregate`

### Requirement: GRL-2 — Calls go through the bus
Every call from one unit to another SHALL be a call in a transition output (`calls`, EFR-4) carried in the runtime command and result envelopes (EFC-2, EFC-3), and every module SHALL wait for it in a named slot (EFR-9). No unit SHALL call another synchronously within a delivery.

#### Scenario: render call
- **GIVEN** `panel_render_attach` received a resolved panel
- **WHEN** it needs an image
- **THEN** it SHALL arm slot `render` with target `grafana.render_panel` and wait for its result

### Requirement: GRL-3 — Pure module logic
Module logic SHALL be process transitions over the runtime inputs (EFR-3) using only the process CEL environment and pure helpers (PRC-23, PRC-24, within the limits of PRC-25). No `min`, `max`, sort or reduce function is assumed. Time values SHALL come only from `args` and event fields.

#### Scenario: replayed result
- **GIVEN** a stored module record and a result event
- **WHEN** the transition is evaluated twice from the same revision
- **THEN** both evaluations SHALL produce the same next state and calls

### Requirement: GRL-4 — Library args and output
A library module call SHALL carry in `args`:
- `params` (module-specific, GRL-8…GRL-14);
- `plan_key` (non-empty string, the caller's plan identity);
- `window` = `{from_ms, to_ms}` with `from_ms < to_ms`;
- `budget` = `{max_renders}` (integer ≥ 0).

A library module result SHALL carry in `output`:
- `outcome`: `complete`, `partial`, `skipped` or `failed`;
- `items`: list of `{key, kind, outcome, error?, attachment?, text?, note?}`, where `error` = `{class, code}`;
- `cost` = `{renders, calls}`.

Envelope fields (`cmd_id`, `corr`, `caller`, `reply_to`, `not_after`, `status`, `error`) SHALL NOT be repeated in `args` or `output`. A child call's deadline SHALL be capped by the parent's inherited absolute deadline under `EFR-16`, even when the parent transition commits late. This cap SHALL affect the remaining execution time and SHALL leave the data window of `GRL-19` unchanged. A call with a missing or ill-typed `args` field SHALL end with envelope `status` `failed`, error class `invalid`, and SHALL issue no call.

#### Scenario: missing budget
- **GIVEN** a caller that omits `args.budget`
- **WHEN** `context_alert` receives the call
- **THEN** it SHALL finish with error class `invalid` and issue no call

### Requirement: GRL-5 — Error classes and item codes
Errors received from primitives and modules SHALL use the runtime's single class list (EFC-4): `transient`, `timeout`, `permanent`, `invalid`, `unauthorized`, `limit`, `precondition`, `uncertain`, `expired`, `exhausted`, `transition_error`, with the callee's `code`. A module SHALL copy class and code of a failed primitive call into the item's `error` and SHALL NOT re-issue a primitive call; retries belong to the effector. The library SHALL add only two item codes of its own, never as envelope classes: `budget_exceeded` (GRL-7, ENR-15) and `conflict` (reserved; no module of this change produces it). Data conditions such as `panel_not_found`, `no data` or `missing_label` SHALL be item notes, not codes.

#### Scenario: unauthorized dashboard
- **GIVEN** `grafana.dashboard` ends with class `unauthorized` code `http_403`
- **WHEN** `panel_resolve` handles the result
- **THEN** its item SHALL carry `error {class: unauthorized, code: http_403}` and it SHALL NOT call `grafana.dashboard` again

### Requirement: GRL-6 — Names and markers come from the caller
Attachment names and comment markers SHALL be supplied by the caller in `params` and passed unchanged to the write primitive; a module SHALL NOT derive them from `cmd_id`, `effect_key` or its process id. A module SHALL issue each write call once per item and SHALL NOT list attachments or comments.

#### Scenario: name passed through
- **GIVEN** `params.attachment` = `aegis-0123456789abcdef-p-flow.png`
- **WHEN** `panel_render_attach` calls `youtrack.attach`
- **THEN** the call's `args.name` SHALL be `aegis-0123456789abcdef-p-flow.png`

### Requirement: GRL-7 — Render budget
A module SHALL pass each child a `budget.max_renders` no larger than its own remaining budget and SHALL subtract the `cost.renders` each child reports. An item that would exceed the budget SHALL NOT be rendered and SHALL get item code `budget_exceeded`.

#### Scenario: render cap
- **GIVEN** `compare_past_period` receives `budget.max_renders: 1` and two panel items
- **WHEN** it plans its calls
- **THEN** exactly one render call SHALL be issued, for the first item in declared order, and the second item SHALL carry code `budget_exceeded`

### Requirement: GRL-8 — panel_resolve
`panel_resolve` SHALL take `{dashboard, panel_id | title}` and call `grafana.dashboard`. It SHALL find the panel by `panel_id`, or by exact `title` among all panels including those in collapsed rows. A missing panel SHALL return an item with outcome `failed`, no `error` and note `panel_not_found`. It SHALL NOT use `grafana.search`.

#### Scenario: panel renamed
- **GIVEN** a dashboard whose panels do not include the configured title
- **WHEN** `panel_resolve` handles the dashboard result
- **THEN** the item SHALL be `failed` with note `panel_not_found`

### Requirement: GRL-9 — panel_render_attach

Change (against add-alert-enrichment GRL-9): the render goes through `aggregate` family `render_coalesce` instead of a direct `grafana.render_panel` call; the attach stays direct.

`panel_render_attach` SHALL take `{ticket, uid, panel_id, vars, size, attachment}` and the call `window`, and SHALL
request the render by calling `aggregate` (AGG-2) with `{family: "render_coalesce", key: sha256(canonical
sink_args)[0:32], item_key: <ticket>:<sha256(plan_key|attachment)[0:32]>, payload: {}, sink_args: {uid, panel_id,
vars (sorted), window, size}}`, so that identical renders share one `grafana.render_panel` call (AGG-8, AGG-1). On
success it SHALL call `youtrack.attach` directly (not merged) with the blob reference of the result and the
`attachment` name. A render that fails SHALL produce an item with that error and SHALL issue no attach call. An
attach result reporting an existing attachment SHALL be outcome `complete`; any other final failure SHALL be outcome
`failed` with that error. The YouTrack effector owns the eventual outcome of the attach and reports no `uncertain`
(effector contract), so the module SHALL NOT search for the attachment itself.

#### Scenario: renderer unavailable
- **GIVEN** the `render_coalesce` item ends with class `precondition` code `renderer_unavailable`
- **WHEN** `panel_render_attach` handles the result
- **THEN** it SHALL issue no `youtrack.attach` call and its item SHALL carry that class and code

#### Scenario: Two plans render the same panel
- **GIVEN** two tickets request the same dashboard, panel, window, variables and size within 10 s
- **WHEN** both items reach `render_coalesce`
- **THEN** one `grafana.render_panel` command SHALL be sent and each `panel_render_attach` SHALL attach the shared blob
  to its own ticket

### Requirement: GRL-10 — Variables
Dashboard variables SHALL be filled only from the profile's `vars` mapping, whose values are either a constant or `label:<name>`. Variables SHALL NOT include a cluster. When a variable's source label is absent (or dropped, `labels_truncated`) and no `default` is declared, the item SHALL NOT be added to the plan; the comment SHALL note the omitted item with `missing_label`, and when no item remains the plan's decision SHALL carry reason `missing_label`. A render SHALL NOT use `All` or an empty value for a variable listed in `required_vars`.

#### Scenario: missing client_id
- **GIVEN** a profile with `vars: {client_id: label:client_id}` and `required_vars: [client_id]`
- **WHEN** the alert has no `client_id` label
- **THEN** the panel items SHALL NOT be in the plan and the comment SHALL note them with `missing_label`

### Requirement: GRL-11 — query_run_summarize
`query_run_summarize` SHALL take `{template_id, datasource, kind, matchers, params, step_s?, limit?}` and call the operation selected by `kind` (`metrics.query_range` for `metrics_range`, `metrics.query` for `metrics_instant`, `logs.query_range` for `logs_range`) with `template_id`, `datasource`, `matchers`, `params`, the call window and, where PRIM-10 defines them, `step_s` and `limit`; `kind` is not sent. `template_id` SHALL be the id registered under GRL-18 (`enrich.<profile>.<item id>`); `matchers` SHALL be exactly the label → value map of the item's `matchers` list taken from the triggering event, and `params` exactly the item's numeric `params`, so that they satisfy the placeholder sets of PRIM-24 (`{{selector}}`, `{{value:<label>}}`, `{{num:<name>}}`). It SHALL NOT receive or send query text. It SHALL return a text summary of at most `limits.max_series` series with first value, last value and point count each, or at most `limits.max_log_lines` lines, every value passed through `md_text`. A result with outcome `empty` SHALL produce item outcome `complete` with note `no data`.

#### Scenario: placeholder sets passed through
- **GIVEN** registered template `enrich.p1.q-rate` with text `rate(x{ {{selector}} }[{{num:range_s}}s])` and an item with `matchers: [pod]`, `params: {range_s: 300}`
- **WHEN** `query_run_summarize` builds its call for an event with `pod=a-1`
- **THEN** the call SHALL carry `template_id` `enrich.p1.q-rate`, `matchers {pod: a-1}` and `params {range_s: 300}` and no query text

#### Scenario: no data
- **GIVEN** a query item whose primitive answers `status: ok` with `output.outcome` `empty`
- **WHEN** `query_run_summarize` handles it
- **THEN** the item outcome SHALL be `complete` and its text SHALL contain `no data`

### Requirement: GRL-12 — snapshot_active_alerts and alerts_query
The caller SHALL pass `params.matchers` (label → value) built from its triggering event's values of the item's `filter_labels` (default `kubernetes_cluster_name`, `team`, `category`; always including `team` and `kubernetes_cluster_name`, PRIM-11, checked by ENR-29). `snapshot_active_alerts` SHALL pass them with the instant `window.to_ms` to `alerts_query`, which SHALL call `alerts.snapshot`. The snapshot item SHALL list at most `limits.max_alerts` entries grouped by severity in the fixed order critical, warning, other (one `filter` per level), in primitive order within a group.

#### Scenario: related alerts
- **GIVEN** three cbridge alerts firing on the event's cluster
- **WHEN** the snapshot item runs
- **THEN** its text SHALL list all three with severity and key labels

### Requirement: GRL-13 — compare_past_period
`compare_past_period` SHALL take `{ticket, offset_ms, vars, size, items: [{id, panel | query, attachment?}]}`. For a panel item it SHALL call `panel_resolve` (option chosen: the edge `compare_past_period → panel_resolve`, depth 2) and then `panel_render_attach` with the caller's `attachment`; for a query item it SHALL call `query_run_summarize`; every call SHALL carry the call window shifted back by `offset_ms`. Item titles SHALL carry the offset. It SHALL NOT call `context_alert`.

#### Scenario: day-ago comparison
- **GIVEN** a window `[F, T]` and `offset_ms` of 24h
- **WHEN** `compare_past_period` builds its calls
- **THEN** each call SHALL carry the window `[F − 24h, T − 24h]`

### Requirement: GRL-14 — ticket_comment_once

Change (against add-alert-enrichment GRL-14): the slice note goes through `aggregate` family `yt_slices` instead of one direct `youtrack.comment` call; the once guarantee rests on the aggregator's `item_key` dedup and batch identity.

`ticket_comment_once` SHALL take `{ticket, text, marker}` and submit the slice note by one call to `aggregate` (AGG-2,
AGG-1) with `{family: "yt_slices", key: <ticket>, item_key: "slice:<ticket>:<sha256(marker)[0:32]>", payload: {text,
marker}, sink_args: {issue: <ticket>}}`; the family's reply mode SHALL be `delivered` so that the item answer reflects
the posted comment (AGG-7). It is a low-level single-task module; its only caller in this change is `ticket_note`
(GRL-28), which supplies the composed `text`. Its `args.window` is the caller's window and its `budget` is
`{max_renders: 0}`. It SHALL NOT change `text` or `marker`. Slice notes are merged only with other slice notes of
the same ticket, never with repeat comments (`yt_repeat`) or command replies (AGG-1). The "once" guarantee SHALL rest
on the aggregator's `item_key` dedup (AGG-2) and the batch identity (AGG-5); the merged comment carries one
`Comment` marker of the batch (YTE-2, AGG-5); the part's own `marker` is used only to derive `item_key` and SHALL NOT
appear as a line of the text (YTE-2 rejects marker lines in text, `marker_in_text`). An item answer `ok` (`external_id`, `reused` any) SHALL be outcome `complete`; any failed answer
(including `expired` `unconfirmed`, AGG-7) SHALL be outcome `failed` with that error and SHALL NOT be resubmitted.

#### Scenario: Redelivered slice
- **GIVEN** item `slice:SRE-12:<h>` was posted in batch 2
- **WHEN** a re-armed `ticket_comment_once` submits the same item
- **THEN** its item outcome SHALL be `complete` with the answer of batch 2 and no second comment SHALL be posted

#### Scenario: Two slices within the window
- **GIVEN** two slice notes for SRE-12 within the `yt_slices` window
- **WHEN** the window flushes
- **THEN** one YouTrack comment SHALL carry both and each `ticket_comment_once` SHALL be outcome `complete`

### Requirement: GRL-15 — Security boundary
No module SHALL hold credentials, open network connections or build request URLs to external systems. Modules SHALL pass structured fields (`uid`, `panel_id`, `vars`, `window`, `template_id`, `matchers`, `datasource` alias); effectors build the request against their own allowlist. A dashboard uid SHALL match `^[A-Za-z0-9_-]{1,40}$`, checked at load after the substitution of GRL-26 and again before a call is issued.

#### Scenario: injected uid
- **GIVEN** settings or labels producing the uid `../admin`
- **WHEN** the call is built
- **THEN** the item SHALL fail with class `invalid` and no command SHALL be issued

### Requirement: GRL-16 — Links never carry secrets
Dashboard and Explore links in comments SHALL be built with the pure helpers `link_dashboard` and `link_explore` from `links.grafana_base`, the frozen window and variables, using `url_query` and, for Explore state, `json_encode`. They SHALL NOT contain tokens or a host taken from labels or annotations.

#### Scenario: label carrying a URL
- **GIVEN** a label value `https://evil.example/x`
- **WHEN** a dashboard link is built
- **THEN** the link host SHALL be the host of `links.grafana_base` and the value SHALL appear only URL-encoded in the query string

### Requirement: GRL-17 — Settings model
The settings file SHALL have exactly these top-level fields: `enabled`, `links`, `render`, `defaults`, `families`, `profiles`, `runbooks`, `pilot`.

| Field | Type |
|---|---|
| `enabled` | bool |
| `links` | `{grafana_base: url, runbook_prefixes: [url]}` |
| `render` | `{mode: enabled\|disabled, size: preset}` |
| `defaults` | `{window, repeat: {min_interval, max_slices, on_closed: finish\|abandon, first_firing_max_age}, limits}` (ranges in GRL-29) |
| `families.<name>` | `{vars, required_vars, items, repeat: {items, min_interval?, max_slices?}, window?, limits?}` |
| `profiles[]` | `{name, extends, enabled?, match: [{alertnames: [string], labels?: map}], scope: {clusters, namespaces, nonprod: skip\|queries_only}, params?: map, vars?, required_vars?, items?, repeat?, limits?}` |
| `runbooks[]` | `{runbook: <installation runbook ID>, catalog_id, alertnames: [string], profile \| disabled: reason}` |
| `pilot` | `{profiles: [name]}` (optional) |

Items are defined in GRL-27. `render.mode: disabled` SHALL make panel items text items with links (ENR-5). An absent or empty `pilot` section SHALL mean all enabled profiles produce plans. The effective profile SHALL be defaults ← family ← profile, merged field by field: maps merge and lists in the profile replace lists in the family. There SHALL be no global budget or storm guard field.

#### Scenario: Major/Critical pair
- **GIVEN** one profile with `match: [{alertnames: [cBridgeRouterOrderExecutionLatencyMajor, cBridgeRouterOrderExecutionLatencyCritical]}]`
- **WHEN** either alert creates a ticket
- **THEN** both SHALL use the same items

### Requirement: GRL-18 — Query templates and placeholder use
A query item's `template` SHALL be a PromQL or LogQL text whose only run-time placeholders are those of PRIM-24: `{{selector}}` (all call matchers as sorted `name="value"` pairs), `{{value:<label>}}` (one escaped matcher value) and `{{num:<name>}}` (one numeric parameter); any other `{{` or `}}` is invalid, so a selector is written `metric{ {{selector}} }`. Label values SHALL come only from `matchers` (label names whose values are taken from the triggering event) and numbers only from `params`; a template without `{{selector}}` SHALL declare a `{{value:<label>}}` for exactly the labels in `matchers`, and every template SHALL declare `{{num:<name>}}` for exactly the names in `params`. At startup, after the `${profile.*}` expansion of GRL-26, every effective query item SHALL be handed to the query effector through the registration hook of EFC-15 under the id `enrich.<profile>.<item id>`, with kind `metrics` for `metrics_range` and `metrics_instant` items and `logs` for `logs_range` items (the kind is derived from the item, not from a configuration key), and its datasource alias; a registration failure SHALL make the settings invalid (EFR-22). Calls SHALL carry the registered `template_id`, never template text.

#### Scenario: quote in label value
- **GIVEN** a query item with `matchers: [client_id]`
- **WHEN** the alert's `client_id` contains `"`
- **THEN** the call SHALL carry the raw value in `matchers.client_id` and the escaping SHALL be done by the effector

#### Scenario: nested load-time reference rejected
- **GIVEN** a profile `params.key` = `${label.lp_id}`
- **WHEN** the settings are loaded
- **THEN** they SHALL be invalid, naming `params.key` (GRL-26)

#### Scenario: non-grammar placeholder rejected
- **GIVEN** a query item whose template is `up{{{matchers}}}`
- **WHEN** the settings are loaded
- **THEN** registration SHALL fail and the settings SHALL be invalid, naming the template id `enrich.<profile>.<item id>`

### Requirement: GRL-19 — Window kinds
An item SHALL declare its `window`:
- `alert` (default): the window of ENR-14;
- `lookback:<dur>`: `from = starts_at − dur`, `to` as in ENR-14;
- `since_previous`: `from` = the anchor of the previous plan of the ticket, `to` = the anchor of the current plan.

Every window SHALL be clamped to `window.max` by moving `from` later: `from = to - from > max ? to - max : from`, using only the conditional operator. Once selected for a plan, the data window SHALL remain fixed across child calls and SHALL NOT move with their execution deadlines (`GRL-4`).

#### Scenario: 1h counter family
- **GIVEN** an item with `window: lookback:1h`
- **WHEN** an F3 disconnect alert with `starts_at` 10:00 is enriched
- **THEN** the item's `from` SHALL be at or before 09:00

### Requirement: GRL-20 — Missing panels and metrics tolerated
A missing panel, an absent metric or an empty result SHALL produce an item note and SHALL NOT fail the caller, unless every item failed (ENR-17).

#### Scenario: metric with no series
- **GIVEN** `cbridge:gw_order_error_res:rate1m` has no series in the window
- **WHEN** its query item runs
- **THEN** the comment SHALL note `no data` for that item

### Requirement: GRL-21 — Runbook coverage and pilot
Each installation SHALL configure its own `runbooks[]` list, which MAY be empty. At load, each entry SHALL have a unique `runbook` matching `^[A-Za-z0-9][A-Za-z0-9._-]*$`, a non-empty installation `catalog_id`, at least one non-empty alert name and exactly one of an existing profile or a non-empty disabled reason. `catalog_id` identifies an alert in the installation catalog. When `pilot.profiles` is non-empty, only the profiles it lists SHALL produce plans. Another matched profile SHALL be skipped with reason `not_in_pilot`.

The internal reference profile SHALL cover families F1…F7 and the 47 reviewed runbooks. Its offline CI check SHALL compare the complete ledger to the frozen internal inventory and report missing, extra, duplicate or changed entries. This check is specific to that profile.

#### Scenario: Independent installation catalog
- **GIVEN** a fresh installation supplies a local runbook ID and a mapping to a profile it defines
- **WHEN** the host loads the settings
- **THEN** it SHALL accept the valid mapping and SHALL reject duplicate runbook IDs or references to unknown profiles

#### Scenario: pilot only
- **GIVEN** `pilot.profiles: [cb-rt-order-exec-latency]`
- **WHEN** a Warehouse latency alert creates a ticket
- **THEN** it SHALL be skipped with reason `not_in_pilot`

### Requirement: GRL-22 — Comment header
The first line of every enrichment comment SHALL name the profile, the `seq` and the first 12 characters of `settings_revision`, and SHALL link the event's `runbook_url` when it starts with one of `links.runbook_prefixes`. When `runbook_url` is empty or not allowed, the header SHALL carry no runbook link.

#### Scenario: comment header
- **GIVEN** `runbook_prefixes: [https://yt.ctrader.com/articles/]`
- **WHEN** plan `full` is posted for an alert with `runbook_url` `https://yt.ctrader.com/articles/ITI-A-449`
- **THEN** its first line SHALL name the profile and link that URL

#### Scenario: absent runbook_url
- **GIVEN** a Demo copy of a Critical rule whose event has `runbook_url` `""`
- **WHEN** it is enriched
- **THEN** the header SHALL name the profile and carry no runbook link

### Requirement: GRL-23 — Callers other than enrichment

Change (against add-alert-enrichment GRL-23): `command` shall not call library modules (refresh goes through `aegis.enrich.refresh`), and callers other than enrichment call high-level modules at depth 1 only.

High-level modules SHALL accept calls from any loaded process that sends the GRL-4 `args`. The `command` module SHALL
NOT call library modules directly; a `refresh` SHALL go through `aegis.enrich.refresh` so that ENR-8 and ENR-9 bound
it. Other callers SHALL supply their own `plan_key`, frozen `window`, `budget` and attachment names. A caller other
than the enrichment process SHALL call high-level modules at depth 1 only, so that the spare level below the cap of
EFR-16 is kept (GRL-1, EFR-27).

#### Scenario: Command refresh
- **WHEN** `/aegis refresh` is accepted on SRE-12
- **THEN** no call to `context_alert` SHALL come from `command`

#### Scenario: another process calls snapshot_active_alerts
- **GIVEN** a non-enrichment process with a valid GRL-4 `args`
- **WHEN** it calls `snapshot_active_alerts` at depth 1
- **THEN** it SHALL receive one result in its own slot

### Requirement: GRL-24 — Acceptance probes before enabling a profile
A profile SHALL be added to `pilot.profiles`, or enabled after the pilot (empty or absent `pilot`, GRL-21), only after the acceptance probes listed in `probes.md` for it have passed: every configured panel title or id exists on its dashboard, every `required_vars` entry exists as a dashboard variable, and every query template returns series for a recent firing. These probes SHALL NOT gate primitives at run time.

#### Scenario: missing variable blocks enablement
- **GIVEN** the probe shows that `var-lp_id` does not exist on `cbridge-v2-pricing`
- **WHEN** enabling `cb-gw-lp-disconnects` is reviewed
- **THEN** the profile SHALL stay out of `pilot.profiles`

### Requirement: GRL-25 — context_alert
`context_alert` SHALL take `{ticket, item: panel | query, vars, attachment?, size?}`. For a panel item it SHALL call `panel_resolve` and, on success, `panel_render_attach` with the resolved `uid` and `panel_id`, `vars`, `size`, the caller's `attachment` and the call window, passing its whole `budget.max_renders` to that call; a resolve failure SHALL end the item without a render. For a query item it SHALL call only `query_run_summarize`. Its `output.items` SHALL hold one item.

#### Scenario: panel item
- **GIVEN** a panel item `{dashboard: cbridge-v2-orders, title: T}` and `budget.max_renders: 1`
- **WHEN** `context_alert` runs
- **THEN** it SHALL call `panel_resolve`, then `panel_render_attach` with the resolved uid and panel id
- **AND** it SHALL report `cost.renders` 1

### Requirement: GRL-26 — Profile substitution at load
At settings load, before template registration (GRL-18, EFC-15, PRIM-24) and before the GRL-15 uid check, the loader SHALL expand `${profile.<name>}` with the effective profile's `params` value in `query.template`, `panel.dashboard`, `panel.title` and `link.dashboard` only. The value SHALL be literal text matching `^[A-Za-z0-9_:-]{1,128}$`. A `${…}` in any other field, an unknown name, a `${…}` inside a value or any other `${…}` form SHALL make the settings invalid (no nesting). The expansion is per profile: a family item used by several profiles SHALL yield one expanded template per profile, registered under `enrich.<profile>.<item id>`. The expanded text SHALL contain no `${`, so the query effector never meets a load-time reference; the run-time placeholders of PRIM-24 are not touched by the expansion and the expanded text is not scanned for `${…}` again.

#### Scenario: dashboard uid from a profile param
- **GIVEN** `panel.dashboard: "cbridge-v2-svc-${profile.svc}"` and `params.svc: router`
- **WHEN** the settings are loaded
- **THEN** the panel's dashboard SHALL be `cbridge-v2-svc-router` and SHALL pass the uid check

#### Scenario: one family template, two profiles
- **GIVEN** family item `q-latency` with template `cbridge:${profile.c}_lat:mean5m{ {{selector}} }` and profiles `p-rt` (`params.c: rt`) and `p-gw` (`params.c: gw`)
- **WHEN** the settings are loaded
- **THEN** `enrich.p-rt.q-latency` SHALL be registered with `cbridge:rt_lat:mean5m{ {{selector}} }` and `enrich.p-gw.q-latency` with `cbridge:gw_lat:mean5m{ {{selector}} }`

### Requirement: GRL-27 — Item model
An item SHALL be a map with `id` (`[a-z0-9-]{1,40}`, unique within its list), optional `window` (GRL-19) and exactly one of:
- `panel: {dashboard, panel_id | title}`;
- `query: {datasource, kind: metrics_range | metrics_instant | logs_range, template, matchers: [label], params?: {name: number}, title}`, where `datasource` is an alias configured as `grafana.datasources.<alias>.uid` (IF-18; there is no datasource type key, the template kind follows from `kind`, GRL-18);
- `active_alerts: {filter_labels?}`;
- `explore: {from: <item id>}` or `link: {dashboard}`;
- `compare: {offset, items: [<item id>]}`.

#### Scenario: two kinds in one item
- **GIVEN** an item with both `panel` and `query`
- **WHEN** the settings are loaded
- **THEN** they SHALL be invalid, naming the item id

### Requirement: GRL-28 — ticket_note
`ticket_note` SHALL be a thin high-level module through which the enrichment process posts its summary and cap comments; the process SHALL NOT call `ticket_comment_once` directly (GRL-1). It SHALL take in `params` `{ticket, marker, header: {profile, seq, settings_revision, runbook_url, runbook_prefixes, links_base}, items: [{id, title, text?, attachment?, note?, error?}], suppressed_before?, cap?: {slices, suppressed_total, link}, max_comment_bytes}`, with the GRL-4 `window` and `budget {max_renders: 0}`. The caller SHALL keep `args` within the command `args` cap (EFC-2) by passing item texts already bounded under ENR-28 and passing at most 48 KiB of item text in total. `ticket_note` SHALL compose `text` in one transition with the pure helpers of PRC-24, in this order: the header (GRL-22); the item results in the order given, images referenced by attachment name, text items with their title, link and error class and code; for a plan with `suppressed_before` N > 0, the line `N firings suppressed since previous slice`; for `cap`, only the number of slices posted, `suppressed_total` and `cap.link` (ENR-9). Every external value SHALL pass through `md_text` (ENR-16). The text SHALL be at most `max_comment_bytes` and at most 16 KiB including the marker, truncated in text items first with `…(truncated)`. It SHALL then call `ticket_comment_once` once, in slot `comment`, with `{ticket, text, marker}` and its own `window` and `budget`, and SHALL return that call's item as its single output item with outcome `complete` or `failed`; a slot that ends with a status other than `ok` SHALL give outcome `failed` with the slot's error class and code. It SHALL issue no other call and SHALL never re-issue the comment call.

#### Scenario: summary comment composed and posted once
- **GIVEN** the enrichment process calls `ticket_note` for plan `full` with four items and marker `Aegis-Enrichment-ID: v1:0123456789abcdef:full`
- **WHEN** `ticket_note` runs
- **THEN** it SHALL call `ticket_comment_once` exactly once, at depth 2, with a text whose first line is the header and whose last line is the marker

#### Scenario: long log excerpt
- **GIVEN** item text that would exceed `max_comment_bytes`
- **WHEN** `ticket_note` composes the comment text
- **THEN** the text items SHALL be truncated with `…(truncated)` and the marker SHALL still be the last line

#### Scenario: uncertain comment write
- **GIVEN** `ticket_comment_once` reports an item with class `uncertain` code `unreconciled`
- **WHEN** `ticket_note` handles the result
- **THEN** its output item SHALL be `failed` with that class and code and no second comment call SHALL be issued

### Requirement: GRL-29 — Settings ranges
The loader SHALL reject (ENR-23, ENR-29) any of these fields outside its range; an absent field SHALL take the default.

| Field | Type | Min | Max | Default |
|---|---|---|---|---|
| `window.before` | duration | 5m | 6h | 1h |
| `window.after`, `window.after_cap` | duration | 0 | 1h | 15m |
| `window.max` | duration | 1h | 7d | 24h |
| `repeat.min_interval` | duration | 5m | 24h | 30m |
| `repeat.max_slices` | int | 0 | 18 (`2 + max_slices` ≤ the per-issue comment cap 20 of PRIM-16) | 5 |
| `repeat.on_closed` | `finish` or `abandon` | — | — | `finish` |
| `repeat.first_firing_max_age` | duration | 5m | 24h | 1h |
| `limits.run_timeout` | duration | 30s | 15m | 4m |
| `limits.comment_timeout` | duration | 30s | 10m | 3m |
| `limits.max_renders` (per plan) | int | 0 | 12 | 6 |
| `limits.max_renders_total` (per instance) | int | 0 | 30 (per-issue attachment cap of PRIM-15) | 30 |
| `limits.max_items` | int | 1 | 30 | 12 |
| `limits.max_comment_bytes` | int | 1 KiB | 16 KiB | 16 KiB |
| `limits.max_series` | int | 1 | 50 | 10 |
| `limits.max_log_lines` | int | 0 | 200 | 50 |
| `limits.max_alerts` | int | 1 | 100 | 30 |
| `render.size` | preset | — | — | `wide` (PRIM-9 preset) |
| `compare.offset` | duration | 1h | 7d | 24h |

#### Scenario: too many slices
- **GIVEN** `defaults.repeat.max_slices: 19`
- **WHEN** the core starts
- **THEN** the settings SHALL be invalid, naming `defaults.repeat.max_slices`, and the `enrich` process type SHALL be disabled

#### Scenario: unknown on_closed value
- **GIVEN** `defaults.repeat.on_closed: drop`
- **WHEN** the core starts
- **THEN** the settings SHALL be invalid, naming `defaults.repeat.on_closed`
