# Enrichment Specification (delta against add-alert-enrichment)

## Purpose

Connect the `enrich` process to the v2 domain modules: its trigger events now come from the `link` and `ticket`
modules, commands can ask for a refresh, snoozed repeats are not enriched, a long «мы ждём» on a render degrades
the item to text, and slice comments and renders go through the aggregation families of AGG-1 (GRL-1, GRL-9, GRL-14).

## MODIFIED Requirements

### Requirement: ENR-1 — Separate enrichment process

Change (against add-alert-enrichment ENR-1): `enrich` is loaded by a module host (HST-1) and is independent of the `link`, `ticket` and `closure` modules instead of the YT-*/RV-* ordered procedures; the durable consumer is the shared consumer of EFR-2.

Enrichment SHALL run as its own root type `enrich` with its own consumer, loaded by a module host (HST-1). The
`link`, `ticket` and `closure` modules (LNM, TKM, CLM) SHALL NOT depend on whether `enrich` is loaded, enabled, healthy
or able to reach Grafana or YouTrack.

#### Scenario: Grafana down does not block tickets
- **GIVEN** every Grafana call fails
- **WHEN** alerts open links
- **THEN** tickets SHALL be created, attached and closed as without `enrich`

#### Scenario: invalid settings leave ticketing running
- **GIVEN** `settings/enrichment.yaml` fails validation at startup
- **WHEN** a module host starts
- **THEN** the `enrich` process type SHALL be disabled and no `proc-enrich` consumer SHALL exist
- **AND** tickets SHALL still be created, commented and closed

### Requirement: ENR-2 — Trigger events and their fields

Change (against add-alert-enrichment ENR-2): adds the `aegis.enrich.refresh` signal and the optional `snoozed` member of repeat events; names the emitters of the three events (`link`, `ticket`).

The `enrich` process SHALL use exactly three ticket events, each identified by its message id (`event.id`), with
unchanged subjects and message ids:
- `aegis.ticket` (ticket created, message id `ticket-created:<T>`, now emitted by `link`, TEV-1);
- `aegis.ticket.repeat` (an unresolved-ticket repeat, message id `ticket-repeat:<T>:<input seq>`, now emitted by
  `ticket`, TEV-5);
- `aegis.ticket.closed` (link closed, message id `ticket-closed:<T>:<episode>`, now emitted by `link`, TEV-6);

and one added signal `aegis.enrich.refresh {ticket, by}` keyed by `ticket`, sent only by `command` (CMD-9).

The process SHALL be keyed by the event field `ticket`. It SHALL start on `aegis.ticket` or on `aegis.ticket.repeat`,
and SHALL declare `aegis.ticket`, `aegis.ticket.repeat`, `aegis.ticket.closed` and `aegis.enrich.refresh` as signals
keyed by `ticket`. It SHALL require from created and repeat events `schema_version`, `ticket`, `link`, `episode`,
`alertname`, `labels`, `starts_at`, `runbook_url` and `created_at`, and from repeat events also `status`; from the
closed event it SHALL require `schema_version`, `ticket` and `created_at`. It SHALL read `labels_truncated` and, on
repeat events, `snoozed` as optional, both defaulting to `false`; a label dropped for size is treated as absent
(GRL-10). An event with a missing or ill-typed required field, or `schema_version` other than `1`, SHALL be handled
without any call, SHALL leave the plans, counters and anchor unchanged and SHALL record decision `rejected` with
reason `bad_event`.

#### Scenario: valid created event
- **GIVEN** no `enrich` record exists for ticket `SRE-1`
- **WHEN** `aegis.ticket` with message id `ticket-created:SRE-1` and all fields arrives
- **THEN** a root record for `SRE-1` SHALL be created with `data.instance` = `hex16("enr:v1:ticket-created:SRE-1")`

#### Scenario: malformed event
- **GIVEN** no `enrich` record exists for ticket `SRE-2`
- **WHEN** an `aegis.ticket` event for `SRE-2` lacks `starts_at`
- **THEN** the transition SHALL issue no call and SHALL record decision `rejected` with reason `bad_event`

#### Scenario: no labels_truncated field
- **GIVEN** no `enrich` record exists for ticket `SRE-8`
- **WHEN** a complete `aegis.ticket` event without the field `labels_truncated` arrives
- **THEN** it SHALL be handled as `labels_truncated: false` and SHALL NOT be rejected

#### Scenario: Refresh by command
- **GIVEN** an open `enrich` root for SRE-12 with 2 slices
- **WHEN** `aegis.enrich.refresh {SRE-12, by:"ivanov"}` arrives
- **THEN** it SHALL be handled as a repeat candidate under ENR-7 and ENR-8 with anchor `event.at`

#### Scenario: Refresh without root
- **WHEN** a refresh arrives for a ticket without an `enrich` root (the command's own check, CMD-8, raced the end of the root)
- **THEN** it SHALL be dropped `no_process` by the runtime and nothing SHALL be posted

#### Scenario: Repeat without the snoozed member
- **WHEN** a v1-shaped `aegis.ticket.repeat` without `snoozed` arrives
- **THEN** it SHALL be handled as `snoozed: false`

### Requirement: ENR-3 — Repeat candidates

Change (against add-alert-enrichment ENR-3): adds the `snoozed` rule; the rest is unchanged.

A repeat event with `status` `firing` and `snoozed` not `true` SHALL be a repeat candidate. A repeat event with
`snoozed` `true` SHALL NOT be a repeat candidate: it SHALL record decision `skipped` with reason `snoozed` and SHALL NOT
change `slices`, `last_anchor_ms` or `suppressed`. A repeat event with any other `status` SHALL NOT be a repeat
candidate: it SHALL record decision `skipped` with reason `resolved_notification` and SHALL NOT change `slices`,
`last_anchor_ms` or `suppressed`. While no plan `full` exists, a created event or a repeat candidate SHALL be handled
by the first-firing policy (ENR-6); once plan `full` exists, a created event SHALL make no call. A non-candidate repeat
that starts the root SHALL create the root with no plan. A repeat candidate that starts the root, other than one that
starts a new root after the previous root of the ticket ended `expired` (ENR-25), recognised by `event.restarted`
`true` (EFR-21), SHALL be handled by the first-firing policy only when the event's `created_at − starts_at` is at most
`repeat.first_firing_max_age` (default 1 h, range in GRL-29), which covers a repeat that overtakes its created event.
Otherwise the ticket existed before enrichment ran for it: the transition SHALL create the root with no plan, SHALL
issue no call, SHALL post no comment and SHALL record decision `skipped` with reason `legacy` and set `data.legacy` to
`true`. On a root with `data.legacy` `true` every later created event and repeat candidate SHALL be skipped with
reason `legacy` without a call and without changing `slices` or `last_anchor_ms`.

#### Scenario: Snoozed repeat
- **WHEN** `aegis.ticket.repeat` with `status: firing` and `snoozed: true` arrives
- **THEN** no plan SHALL be written and decision `skipped` `snoozed` SHALL be recorded

#### Scenario: Repeat overtakes the created event
- **GIVEN** no `enrich` record exists for ticket `SRE-3`
- **WHEN** a firing, unsnoozed `aegis.ticket.repeat` for `SRE-3` arrives and then `aegis.ticket` for `SRE-3`
- **THEN** the repeat SHALL start the root and run plan `full` and the created event SHALL issue no call

#### Scenario: resolved notification on an open link
- **GIVEN** an `enrich` record for `SRE-4` in state `open` with `suppressed` = 2
- **WHEN** a repeat event with `status` `resolved` arrives
- **THEN** no plan SHALL be written and `suppressed` SHALL remain 2

#### Scenario: resolved repeat first, then created
- **GIVEN** no `enrich` record exists for ticket `SRE-9`
- **WHEN** a repeat with `status` `resolved` arrives and then `aegis.ticket` for `SRE-9`
- **THEN** the repeat SHALL create the root without a plan
- **AND** the created event SHALL write plan `full`

#### Scenario: firing repeat for a ticket that existed before enrichment
- **GIVEN** no `enrich` record exists for ticket `SRE-11` and `repeat.first_firing_max_age` is 1h
- **WHEN** a firing `aegis.ticket.repeat` for `SRE-11` arrives whose `created_at` is 3 h after its `starts_at`
- **THEN** the repeat SHALL create the root without a plan, issue no call and record decision `skipped` with reason `legacy`
- **AND** a later firing repeat for `SRE-11` SHALL be skipped with reason `legacy` and SHALL write no slice

#### Scenario: firing repeat restarts an expired root
- **GIVEN** the `enrich` root for ticket `SRE-13` ended `expired` and `repeat.first_firing_max_age` is 1h
- **WHEN** a firing `aegis.ticket.repeat` for `SRE-13` arrives with `event.restarted` `true` whose `created_at` is 6 d after its `starts_at`
- **THEN** the repeat SHALL start a new root handled by the first-firing policy and SHALL NOT record reason `legacy`

### Requirement: ENR-17 — Degrade to text

Change (against add-alert-enrichment ENR-17): adds the waiting-signal reactions (skip beyond `render_wait_max` on render slots, defer otherwise).

An item SHALL become a text item — the item title, a dashboard or Explore link with the frozen window and variables,
and the error class and code — when its library result has `outcome` `failed`, its slot result has a status other than
`ok`, its panel was not rendered or not attached, or its render slot received a waiting signal (`aegis.wait.enrich`, EFC-17, RLM-9, forwarded by the library
modules and `aggregate` under EFR-25 and AGG-4) with `expected_start − event.at` greater than
`enrichment.render_wait_max` (default 5 min, range 0–30 min); in the last case the reaction SHALL be **skip**: the
slot SHALL be cancelled (EFR-18) and the error SHALL be class `rate_limited` code `render_wait`. The reaction of
`enrich` to every other waiting signal (render slots within `render_wait_max`, query, snapshot and `ticket_note`
slots) SHALL be **defer**: keep the slot, change nothing (EFR-25). A waiting signal never moves a slot deadline; a call
whose wait goes beyond its deadline ends `expired` (`not_after` ≤ deadline, EFR-25) and its item becomes a text item by
the slot-status condition above. A comment SHALL be
posted if at least one item, text or image, produced content. If every item failed, the plan's outcome SHALL be
`failed`, no comment SHALL be posted, and decision `failed` SHALL be recorded.

#### Scenario: Renderer unavailable
- **GIVEN** the panel render answers `precondition` `renderer_unavailable`
- **WHEN** the plan `full` fans in
- **THEN** the comment SHALL contain links and query summaries and no image

#### Scenario: Renderer saturated
- **GIVEN** item `p1` waits on `grafana.render_panel`
- **WHEN** a waiting signal announces `expected_start` 9 min ahead
- **THEN** `p1` SHALL be cancelled and posted as a text item with a dashboard link

#### Scenario: Short wait on a slice comment
- **GIVEN** the `ticket_note` slot of plan `full` is armed
- **WHEN** a waiting signal with `expected_start` 40 s ahead arrives
- **THEN** the slot SHALL stay armed and nothing else SHALL change
