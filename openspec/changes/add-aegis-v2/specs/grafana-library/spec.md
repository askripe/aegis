# Grafana Library Specification (delta against add-alert-enrichment)

## Purpose

State which library requests go through the `aggregate` module (AGG-1, AGG-2), keep the depth margin (EFR-27, EFR-16), and admit
the commands module as a caller.

## MODIFIED Requirements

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
