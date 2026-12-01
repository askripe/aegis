# enrichment Specification

## Purpose

Enrich a YouTrack ticket created from an alert with evidence from Grafana, the metrics and logs stores and the active-alerts snapshot. A separate long-lived enrichment process, one per ticket, decides from its settings what to add and when: full context on the first firing, a bounded fresh slice on repeat firings, nothing after closure. It runs on the process runtime (pure transitions, slots, compare-and-set record) and calls the high-level modules of the `grafana-library` capability; it never calls an external system itself and never delays or fails ticket creation.

Requirement id ENR-10 is withdrawn and SHALL NOT be reused.

## Requirements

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
closed event it SHALL require `schema_version`, `ticket` and `created_at`. On created and repeat events, `starts_at` and `created_at` SHALL be strings accepted by the process CEL `timestamp` conversion (`PRC-24`); a string that fails conversion SHALL be handled as `bad_event`. It SHALL read `labels_truncated` and, on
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

#### Scenario: Refresh on a root without a plan
- **GIVEN** a non-legacy `enrich` root exists with no stored plan
- **WHEN** a valid refresh arrives
- **THEN** the transition SHALL issue no call, keep the plan set empty and record `skipped` with reason `no_plan` (`ENR-22`)

#### Scenario: Repeat without the snoozed member
- **WHEN** a v1-shaped `aegis.ticket.repeat` without `snoozed` arrives
- **THEN** it SHALL be handled as `snoozed: false`

### Requirement: ENR-3 — Repeat candidates

Change (against add-alert-enrichment ENR-3): adds the `snoozed` rule; the rest is unchanged.

A repeat event with `status` `firing` and `snoozed` not `true` SHALL be a repeat candidate. A repeat event with
`snoozed` `true` SHALL NOT be a repeat candidate: it SHALL record decision `skipped` with reason `snoozed` and SHALL NOT
change `slices`, `last_anchor_ms` or `suppressed`. An unsnoozed repeat event with `status` other than `firing` SHALL NOT be a repeat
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

### Requirement: ENR-4 — Profile selection
On the first admitted event of a root (the first created event or firing repeat, not a resolved repeat, a repeat skipped with reason `legacy` (ENR-3) or a rejected event) the transition SHALL select at most one profile by evaluating the `match` entries of the profiles in `settings` in declared order against that event: an entry matches when `alertname` is in its `alertnames` list and every label of its `labels` map equals the event label. The first match SHALL win and SHALL be stored as `data.profile`. Later events of the same root SHALL use the stored profile and SHALL NOT re-run matching; if the stored profile no longer exists in the current settings or is disabled, a later event SHALL be skipped with reason `disabled`. No match SHALL record decision `skipped` with reason `no_profile`, SHALL issue no call and SHALL post no comment.

#### Scenario: unmapped alert is silent
- **GIVEN** settings whose profiles do not list alertname `DiskFull`
- **WHEN** a ticket is created for `DiskFull`
- **THEN** no ticket comment and no attachment SHALL be produced

### Requirement: ENR-5 — Environment scope per event
A profile SHALL declare `scope.clusters`, `scope.namespaces` and `scope.nonprod` (`skip` or `queries_only`). Scope SHALL be evaluated for every admitted event (first firing and each repeat) against that event's `kubernetes_cluster_name` and `namespace` labels, and the result SHALL be stored as the plan's `variant`:
- in scope (`full`): the profile's `items` (first firing) or `repeat.items` (repeat) SHALL be used;
- out of scope with `nonprod: queries_only` (`queries_only`): only `query`, `active_alerts`, `explore` and `link` items SHALL be used, with no panel render and no comparison render;
- out of scope with `nonprod: skip`: the event SHALL be skipped with reason `out_of_scope`.

With `render.mode: disabled`, panel items and the panel parts of compare items SHALL be built by pure helpers as text items with a dashboard link for the frozen window and variables, and SHALL issue no render call.

Dashboard variables SHALL NOT include a cluster, because the dashboards filter by `namespace` only; a panel image of an in-scope event MAY show series of every cluster that shares the namespace.

#### Scenario: demo alert
- **GIVEN** a profile scoped to `gk8seu52`/`prod` with `nonprod: queries_only`
- **WHEN** an alert from `gk8seu51`/`demo` creates a ticket
- **THEN** only query, active-alerts and link items SHALL be produced, with no panel image

#### Scenario: demo first firing, then prod repeat on the same ticket
- **GIVEN** a ticket whose plan `full` has variant `queries_only` because its first firing came from `gk8seu51`/`demo`
- **WHEN** an admitted firing repeat for the same ticket comes from `gk8seu52`/`prod`
- **THEN** the slice SHALL use the stored profile with variant `full` and its `repeat.items`, including panel renders

#### Scenario: pilot 1 text-and-links mode
- **GIVEN** `render.mode: disabled` and the pilot profile with one panel item
- **WHEN** a ticket is created for that profile
- **THEN** the panel item SHALL appear in the comment as its title and a dashboard link
- **AND** no call SHALL reach `grafana.render_panel` or `youtrack.attach`

### Requirement: ENR-6 — First firing gets full context
For the first event of a root that passes ENR-4 and ENR-5 and the pilot gate (GRL-21), the transition SHALL write plan `full` and, in the same transition, SHALL call for each plan item that needs a call the high-level module named by the item kind (GRL-1), one slot per item. Items that need no call (`explore`, `link`) SHALL be computed by pure helpers. When every item slot has left `armed`, the transition SHALL call the high-level module `ticket_note` (GRL-28) once, in slot `note`, with the plan's item results and marker sequence `full`, unless ENR-17 forbids a comment. The root SHALL NOT call `ticket_comment_once` or any other low-level module directly.

#### Scenario: pilot first firing
- **GIVEN** `render.mode: enabled` and the pilot profile `cb-rt-order-exec-latency` with one panel item, two query items, one active-alerts item and one compare item (plus explore and link items)
- **WHEN** `cBridgeRouterOrderExecutionLatencyMajor` creates ticket SRE-1
- **THEN** one transition SHALL write plan `full` and arm five item slots calling `context_alert` (three), `snapshot_active_alerts` (one) and `compare_past_period` (one)
- **AND** after the five results the root SHALL call `ticket_note` once, and one comment whose last line is `Aegis-Enrichment-ID: v1:<instance>:full` SHALL result

### Requirement: ENR-7 — Repeat gets a fresh slice appended
For an admitted repeat (ENR-8, ENR-9) the transition SHALL write plan `slice-<n>`, where n is `data.slices + 1`, and run it as in ENR-6 with the profile's `repeat.items`. The same `seq` spelling SHALL be used in `data.plans`, attachment names (ENR-15) and the marker (ENR-16). A slice SHALL produce a separate comment and SHALL NOT edit or remove an earlier comment or attachment. A firing repeat that arrives while another plan of the root has no `outcome` SHALL be skipped with reason `in_flight` and SHALL increase `suppressed` by 1. When a plan `slice-<n>` or `cap` is written, the current `suppressed` value SHALL be copied into that plan as `suppressed_before` and `suppressed` SHALL be reset to 0; `data.suppressed_total` SHALL count every suppressed firing of the root and SHALL never be reset.

#### Scenario: second admitted repeat
- **GIVEN** `data.slices` = 1 and `plans["slice-1"].outcome` is set
- **WHEN** the next repeat is admitted
- **THEN** plan `slice-2` SHALL be written and its comment SHALL end with `Aegis-Enrichment-ID: v1:<instance>:slice-2`

#### Scenario: repeat while a slice runs
- **GIVEN** plan `slice-2` has no `outcome`
- **WHEN** a firing repeat arrives 40 minutes after the slice-2 anchor
- **THEN** it SHALL be skipped with reason `in_flight` and `suppressed` SHALL increase by 1

#### Scenario: suppressed count resets per slice
- **GIVEN** `suppressed` = 3 and a repeat is admitted
- **WHEN** plan `slice-1` is written
- **THEN** `plans["slice-1"].suppressed_before` SHALL be 3 and `suppressed` SHALL be 0

### Requirement: ENR-8 — Minimum interval between slices
The anchor of a plan SHALL be the `created_at` of the event that triggered it, converted with `epoch_ms`; `data.last_anchor_ms` SHALL hold the anchor of the last written plan (`full` or `slice-<n>`). A firing repeat SHALL be admitted only if `epoch_ms(created_at) − last_anchor_ms ≥ repeat.min_interval`. Time SHALL come only from event fields.

#### Scenario: repeat too soon
- **GIVEN** `min_interval: 30m` and plan `full` anchored at 10:00
- **WHEN** a firing repeat with `created_at` 10:20 arrives
- **THEN** it SHALL be skipped with reason `min_interval` and `suppressed` SHALL increase by 1

### Requirement: ENR-9 — Maximum appends per ticket and the cap comment
A ticket SHALL receive at most `repeat.max_slices` slices. The first firing repeat that would be admitted under ENR-8 while `slices == max_slices` and `cap_posted` is false SHALL instead write plan `cap` and call the high-level module `ticket_note` (GRL-28) once with marker sequence `cap`. The cap comment SHALL be text only: the header (GRL-22), the number of slices posted, `suppressed_total` (all suppressed firings of the root), and a dashboard link for the current window; it SHALL contain no image, no query result and no snapshot, and the root SHALL issue no call for it other than the one `ticket_note` call. After the cap plan is written `cap_posted` SHALL be true and every later firing repeat SHALL be skipped with reason `max_slices`, which takes precedence over `in_flight` while the cap comment runs.

#### Scenario: cap reached
- **GIVEN** `max_slices: 3` and `plans["slice-3"].outcome` set
- **WHEN** five further firing repeats arrive, each at least `min_interval` apart and the first arriving after `slice-3` has its outcome
- **THEN** exactly one comment ending with `Aegis-Enrichment-ID: v1:<instance>:cap` SHALL be posted
- **AND** the other four SHALL be skipped with reason `max_slices`
- **AND** the cap comment SHALL be issued through exactly one `ticket_note` call and no other call

### Requirement: ENR-11 — Flapping
An alert resolve SHALL NOT end the root. The root SHALL end only on `aegis.ticket.closed` (ENR-12) or on the idle-timer backstop (ENR-25). A firing after a resolve on the same open link is a repeat candidate like any other (ENR-3). Flapping SHALL NOT reset `slices` or `last_anchor_ms`.

#### Scenario: flapping alert
- **GIVEN** `min_interval: 30m` and plan `full` anchored at 10:00
- **WHEN** firing repeats with `created_at` 10:02, 10:04, 10:06, 10:08 and 10:10 arrive, each after a resolved notification
- **THEN** none SHALL be admitted and `suppressed` SHALL equal 5
- **AND** a firing repeat with `created_at` 10:31 SHALL be admitted as `slice-1`

### Requirement: ENR-12 — Closed tickets
The `enrich` definition SHALL declare no `close_on` (EFR-21); the root SHALL end itself. `aegis.ticket.closed` is an ordinary signal: on it the root SHALL admit no new plan. If no plan is in flight, that transition SHALL reach the state `closed`, declared `terminal`. If a plan is in flight, the transition SHALL move to `closing`; the root SHALL finish its outstanding item slots and its `ticket_note` call, and the transition that sets the plan's `outcome` SHALL reach `closed`. With `repeat.on_closed: abandon` the closing transition SHALL instead cancel the armed slots (EFR-18), set plan outcome `abandoned_closed` and reach `closed` at once. This applies to the cap plan as to any other plan. A lost result cannot keep a plan open, because every slot has a mandatory deadline (EFR-10) and the plan then ends `partial_timeout` (ENR-19). The idle timer of EFR-21 SHALL end the root as the backstop for a root that never receives another event (ENR-25). Events for the ticket after the terminal state are dropped by the runtime (EFR-6, EFR-21).

#### Scenario: repeat after closure
- **GIVEN** the root for `SRE-5` reached its terminal state after `aegis.ticket.closed`
- **WHEN** a stale repeat event for `SRE-5` arrives
- **THEN** it SHALL make no call and SHALL be dropped by the runtime with reason `terminal_process`

#### Scenario: closure while a slice runs
- **GIVEN** `on_closed: finish` and plan `slice-1` with two armed item slots
- **WHEN** `aegis.ticket.closed` arrives
- **THEN** the closed transition SHALL move the root to `closing` and cancel no slot
- **AND** the slice comment SHALL still be posted, and the transition that sets `plans["slice-1"].outcome` SHALL reach the terminal state `closed`

#### Scenario: closure while a slice runs, abandon
- **GIVEN** `on_closed: abandon` and plan `slice-1` with two armed item slots
- **WHEN** `aegis.ticket.closed` arrives
- **THEN** the transition SHALL cancel both slots, set `plans["slice-1"].outcome` to `abandoned_closed`, post no comment and reach `closed`

### Requirement: ENR-13 — Immutable plan in the root record
All enrichment state SHALL be kept in the `data` of the root record and nowhere else. The fields are `instance`, `profile`, `settings_revision`, `slices`, `last_anchor_ms`, `suppressed`, `cap_posted`, `status`, `plans`, extended by `suppressed_total` (ENR-7), `legacy` (ENR-3), `renders` (ENR-15), the transient `pending` (ENR-28) and the observability field `decision` (ENR-22). `data.instance` SHALL be `hex16("enr:v1:" + event.id)` of the event that created the root and SHALL never change. `plans[seq]`, with `seq` ∈ `full`, `slice-<n>`, `cap`, SHALL hold `variant`, `items` (`id`, `kind`, `slot`, `title`, panel `attachment`), `from_ms`, `to_ms`, `anchor_ms`, `suppressed_before` and `outcome`. A plan SHALL be written by the first transition of its sequence, in the same commit as its calls (EFR-8), and no later transition SHALL change any field of it except setting `outcome` once. A plan's sequence is done when its `outcome` is set. Transitions that handle results of a sequence SHALL read the plan, not `settings`. The record SHALL stay below the runtime record cap (EFR-23).

#### Scenario: settings changed mid-run
- **GIVEN** plan `full` was written under settings revision R4 and two item results are outstanding
- **WHEN** the core restarts with settings revision R5 and the results arrive
- **THEN** the comment SHALL be composed from the R4 plan items and titles

#### Scenario: plan is never rewritten
- **GIVEN** `plans["slice-1"]` with `from_ms` F and `to_ms` T
- **WHEN** any later transition of the root commits
- **THEN** `plans["slice-1"]` SHALL still hold `from_ms` F and `to_ms` T and only its `outcome` MAY have changed from unset to set

### Requirement: ENR-14 — Frozen window
The window SHALL be computed once, when the plan is written, from the triggering event: `from = starts_at − window.before` and `to = a < b ? a : b` with `a = created_at + window.after_cap` and `b = created_at > starts_at + window.after ? created_at : starts_at + window.after`, in epoch milliseconds, using only PRC-23 comparison and the conditional operator (no `min`/`max` function). A window longer than `window.max` SHALL be clamped by moving `from` later. The comparison window SHALL be the same interval shifted by the item's `offset`.

#### Scenario: redelivered call uses the same window
- **GIVEN** plan `full` with `from_ms` F and `to_ms` T
- **WHEN** the item calls of that plan are re-published after a crash (EFR-8)
- **THEN** their `args.window` SHALL be `{from_ms: F, to_ms: T}`

### Requirement: ENR-15 — Attachment names
The transition SHALL give every panel item of a plan the attachment name `aegis-<h16>-<item id>.png`, where `h16` = `hex16(instance + ":" + seq + ":" + item id + ":" + from_ms + ":" + to_ms)` with the item's own window, and SHALL pass it as `args.params.attachment` (for compare items, per referenced panel in `args.params.items`). For a compare render the `item id` SHALL be the referenced panel item's id and the window SHALL be the shifted window. `data.renders` SHALL count render calls issued for the root; a panel item that would make it exceed `limits.max_renders_total` (ENR-29; there is no global render budget) SHALL become a text item with code `budget_exceeded`. Item ids SHALL match `[a-z0-9-]{1,40}`. An attachment of that name that the write primitive reports as already present SHALL count as success. The library SHALL NOT list attachments itself.

#### Scenario: same name across a re-armed call
- **GIVEN** item `p-flow` of plan `full` with name N
- **WHEN** the item call is re-published after a crash (EFR-8)
- **THEN** the call SHALL carry the same name N

#### Scenario: same panel in two comparisons
- **GIVEN** panel item `p-quotes` referenced by `cmp-1h` (offset 1h) and `cmp-24h` (offset 24h) of plan `full`
- **WHEN** the compare calls are built
- **THEN** the two renders SHALL carry two distinct names, both ending `-p-quotes.png`

### Requirement: ENR-16 — Comment marker and escaping
Every enrichment comment SHALL end with exactly the line `Aegis-Enrichment-ID: v1:<instance>:<seq>`, supplied by the transition as `args.params.marker`. A comment that the write primitive reports as already present SHALL count as success; the library SHALL NOT list comments itself. Every external text placed in a comment (label values, `runbook_url`, query output, log lines, alert names from the snapshot) SHALL pass through `md_text`, which prefixes U+200B to every line that starts with `Aegis-Enrichment-ID:` (case-insensitive), so that no external line can equal a marker line.

#### Scenario: forged marker in a log line
- **GIVEN** a log line `aegis-enrichment-id: v1:abc:full` returned by a query item
- **WHEN** the comment is composed
- **THEN** that line SHALL appear prefixed with U+200B and the comment's only marker SHALL be its last line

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

### Requirement: ENR-18 — Uncertain writes become text
If an input result carries error class `uncertain`, the process and library SHALL handle it defensively as final for that write. This is a receiver rule. Native effectors publish their final outcomes under `EFC-18`, and bridge exhaustion follows `SCH-6`. For a received `uncertain` result, for an attachment the item SHALL become a text item with the note `upload outcome unknown`; for the comment the plan's outcome SHALL be `uncertain`. Neither the process nor the library SHALL issue that write again.

#### Scenario: Caller receives an uncertain result
- **GIVEN** the `ticket_note` result has an item with class `uncertain` code `unreconciled`
- **WHEN** the root handles it
- **THEN** the plan's outcome SHALL be `uncertain` and no second comment call SHALL be issued

### Requirement: ENR-19 — Per-plan deadline
All item calls of a sequence SHALL be armed in the plan-writing transition with `timeout` = `limits.run_timeout`, so they share one deadline (EFR-10); item slots SHALL NOT be re-armed within a sequence. The `ticket_note` call SHALL carry `limits.comment_timeout`. An item slot that ends `timed_out` SHALL become a text item; the plan SHALL then proceed to the comment with outcome `partial_timeout` when at least one item timed out and another produced content.

#### Scenario: slow renderer
- **GIVEN** a plan with six item slots and `run_timeout: 4m`
- **WHEN** two slots are still armed after 4m
- **THEN** they SHALL end `timed_out` and the comment SHALL include four results and two text items

### Requirement: ENR-20 — Stale and duplicate results
The process SHALL rely on the runtime's result matching (EFR-12): a result that does not match an armed slot with the same generation is dropped by the runtime and never reaches a transition. Waiting SHALL be expressed by slot names and generations; enrichment texts SHALL NOT match on correlation ids.

#### Scenario: duplicate result
- **GIVEN** item slot `item.0` completed with command C
- **WHEN** a second result for C arrives
- **THEN** the runtime SHALL drop it with reason `not_armed` and the item SHALL be counted once

### Requirement: ENR-21 — Root status
`data.status` SHALL be one of `open`, `running`, `capped`, `closing` or the terminal `closed`: `running` while a plan has no `outcome`, `closing` after `aegis.ticket.closed` while a plan finishes, `capped` after the cap plan's outcome is set, `closed` (terminal, reached by the root's own transition, ENR-12) after closure, `open` otherwise. Idle expiry is not a root state: the runtime ends the record with terminal status `expired` without a transition (EFR-21, ENR-25). The root's state machine SHALL use the same names. Concurrent events for one root are serialised by the record's compare-and-set (EFR-7).

#### Scenario: concurrent repeat events
- **GIVEN** `last_anchor_ms` is 10:00, `min_interval: 30m` and no plan in flight
- **WHEN** two firing repeats with `created_at` 10:31 and 10:32 are handled concurrently for one ticket
- **THEN** exactly one SHALL write plan `slice-1` and the other, re-evaluated on the new revision, SHALL be skipped with reason `in_flight`
- **AND** `suppressed` SHALL be 1

### Requirement: ENR-22 — Observability
Enrichment transitions SHALL write `data.decision = {seq, decision, reason, outcome}` (`ENR-13`). The decision SHALL be one of `started`, `skipped`, `rejected`, `done`, `failed`. The reason SHALL be one of `no_profile`, `out_of_scope`, `disabled`, `not_in_pilot`, `min_interval`, `max_slices`, `in_flight`, `resolved_notification`, `legacy`, `bad_event`, `missing_label`, `no_plan`, `snoozed`, or the empty string. The transition output `note` (`EFR-4`) SHALL be the non-empty reason when present, or the decision otherwise. The runtime logs that note as `reason` of `process transition` (`EFR-20`). A waiting transition with the **defer** reaction (`ENR-17`) SHALL retain `data.decision` and return `note: "done"`.

Plan outcomes SHALL be one of `complete`, `partial`, `partial_timeout`, `failed`, `uncertain`, `abandoned_closed`. The record SHALL NOT contain tokens, image bytes or raw annotation text.

#### Scenario: Refresh without a plan is observable
- **WHEN** an existing non-legacy root with no plan handles a valid refresh under `ENR-2`
- **THEN** its decision SHALL be `skipped` with reason `no_plan`, also logged as the transition reason

#### Scenario: Snoozed repeat is observable
- **WHEN** a repeat with `snoozed: true` under `TEV-5` is handled under `ENR-3`
- **THEN** its decision SHALL be `skipped` with reason `snoozed`, also logged as the transition reason

#### Scenario: Ordinary plan is observable
- **WHEN** a normal `full` plan starts and then completes successfully
- **THEN** its decisions SHALL be `started` and `done` with an empty reason, and the respective log reasons SHALL be `started` and `done`

#### Scenario: skipped repeat is visible
- **GIVEN** `cap_posted` is true
- **WHEN** a firing repeat arrives
- **THEN** `data.decision` SHALL be `{decision: skipped, reason: max_slices}` after the transition
- **AND** the transition output SHALL carry `note` `max_slices`, logged as `reason` of the `process transition` record

#### Scenario: suppressed repeat is visible in the logs
- **GIVEN** plan `full` anchored at 10:00 and `min_interval: 30m`
- **WHEN** a firing repeat with `created_at` 10:20 is handled
- **THEN** the `process transition` record SHALL carry `reason` `min_interval`

### Requirement: ENR-23 — Settings validation
The settings file `settings/enrichment.yaml` SHALL be loaded and validated once at startup against the schema of GRL-17 and the checks of ENR-29, under the settings input of EFR-22 and the template registration of EFC-15. Any failing check SHALL make the settings invalid, which disables the `enrich` process type without stopping the core. The active revision SHALL be the `settings_revision` provided to transitions. Changing settings SHALL require a restart.

#### Scenario: typo in settings
- **GIVEN** a profile containing the field `panles:`
- **WHEN** the core starts
- **THEN** the `enrich` process type SHALL be disabled and the rejection SHALL name the field path

### Requirement: ENR-24 — Disable switch
`enabled: false` at the top of the settings or on a profile SHALL make new plans skip with reason `disabled`. Plans already written SHALL complete. `render.mode: disabled` is a separate text-only mode under `ENR-5`. It SHALL allow eligible plans and their non-render items to continue while omitting image rendering. Disabling enrichment SHALL require only an edit of `settings/enrichment.yaml` and a restart; process and module definitions stay unchanged, and no v1 procedure definition SHALL change.

#### Scenario: emergency off
- **GIVEN** a running root with plan `full` in flight
- **WHEN** the core restarts with `enabled: false`
- **THEN** plan `full` SHALL complete and later repeats SHALL be skipped with reason `disabled`

### Requirement: ENR-25 — Long-lived root and idle timeout
The `enrich` process type SHALL be an open-lifetime root (EFR-21) with `idle_timeout` 6 d (the EFR-21 default) and no `close_on`. It SHALL end by its own terminal transition after `aegis.ticket.closed` (ENR-12), or, as the backstop, when the runtime's idle timer fires: the timer is re-armed by every committed start or signal transition, whether or not slots are armed, and its firing ends the root with terminal status `expired` without a transition (EFR-21). A repeat after the root expired SHALL start a new root for the ticket with a new `instance`; its `slices`, anchor and `cap_posted` start from zero and it SHALL be handled by the first-firing policy. A record that vanished by the bucket TTL is recreated with `event.restarted` `false` (EFR-21); for enrichment it SHALL count as never started, so ENR-3 applies: a repeat for a re-fired alert (whose `starts_at` is fresh) gets the first-firing policy, and only an alert firing continuously for longer than `repeat.first_firing_max_age` is `legacy`.

#### Scenario: repeat after expiry
- **GIVEN** the root for `SRE-6` expired after 6 d without a start or signal event, with `slices` = 5
- **WHEN** a firing repeat for `SRE-6` arrives
- **THEN** a new root SHALL start, write plan `full` and post a comment with the new instance in its marker

#### Scenario: idle timer re-armed by repeats
- **GIVEN** the root for `SRE-10` received its created event on day 0 and a firing repeat on day 5
- **WHEN** day 7 passes with no further event
- **THEN** the root SHALL still exist on day 10 and SHALL expire on day 11 if no event arrives

### Requirement: ENR-26 — Call layering of the process
The process SHALL call only the high-level library modules `context_alert`, `compare_past_period`, `snapshot_active_alerts` and `ticket_note` (GRL-1); it SHALL NOT call a low-level module or a primitive. Each call SHALL carry the library `args` of GRL-4 with a `plan_key` of `<instance>:<seq>`, the plan window and the remaining render budget; the `ticket_note` call SHALL carry the plan window (for `cap`, the window of the cap event per ENR-14) and `budget {max_renders: 0}`. The call depths SHALL be: root's calls 1, low-level modules 2, primitives 3 (the summary and cap comments: `ticket_note` 1, `ticket_comment_once` 2, `youtrack.comment` 3), within the runtime depth cap of 4 (EFR-16).

#### Scenario: process does not render
- **GIVEN** a plan with a panel item
- **WHEN** the plan's calls are built
- **THEN** the panel call SHALL target `context_alert`, not `grafana.render_panel`

#### Scenario: summary comment goes through ticket_note
- **GIVEN** every item slot of plan `full` has left `armed`
- **WHEN** the comment call is built
- **THEN** it SHALL target `ticket_note` at depth 1, and SHALL NOT target `ticket_comment_once` or `youtrack.comment`

### Requirement: ENR-27 — Several series on one ticket
Because one ticket collects firings of every series of its alertname, each plan SHALL take its label values (variables, matchers, snapshot filters) from its own triggering event, while `slices`, `suppressed`, the anchor and the cap SHALL be per ticket, not per series.

#### Scenario: two clients repeat on one ticket
- **GIVEN** plan `full` of ticket `SRE-7` came from a firing with `client_id=a`, anchored at 10:00, `min_interval: 30m`
- **WHEN** a firing repeat with `client_id=b` arrives at 10:10 and one with `client_id=b` at 10:40
- **THEN** the first SHALL be skipped with reason `min_interval`
- **AND** the second SHALL write plan `slice-1` whose items use `client_id=b`, with `suppressed_before` = 1 reported in its comment

### Requirement: ENR-28 — Transient item results
Item results of the sequence in flight SHALL be kept in `data.pending`, a map from item id to `{outcome, class?, code?, text}` with `text` at most 4 KiB and already passed through `md_text`, set once when the item's slot completes. `data.pending` SHALL hold entries of one sequence only, SHALL be bounded by `limits.max_items` × 4 KiB, and SHALL be cleared in the transition that sets the plan's `outcome`. Plan items SHALL NOT hold results.

#### Scenario: completed sequence leaves no item text
- **GIVEN** plan `full` with four completed items in `data.pending`
- **WHEN** the comment result sets `plans.full.outcome`
- **THEN** `data.pending` SHALL be empty and no item text SHALL remain in the record

### Requirement: ENR-29 — Settings load checks
Any of the following SHALL make the settings invalid (ENR-23):
- an unknown field, a wrong type or a value outside its range (GRL-17, ranges in GRL-29);
- a duplicate profile name or item id, an item id not matching `[a-z0-9-]{1,40}`, or an unmatched `extends`, `explore.from` or `compare.items` reference;
- a `vars` or `matchers` entry with an invalid label name, or a panel without `dashboard` and one of `panel_id` or `title`;
- a query template that fails registration after the `${profile.*}` expansion of GRL-26 (GRL-18, EFC-15, PRIM-24), or a `query.datasource` alias not configured under `grafana.datasources.<alias>.uid` (IF-18);
- an `active_alerts.filter_labels` list without `team` and `kubernetes_cluster_name` (PRIM-11);
- `2 + repeat.max_slices` above the per-issue comment cap of 20 (PRIM-16), or `limits.max_renders_total` above the per-issue attachment cap of 30 (PRIM-15);
- a `links.grafana_base` whose scheme and host differ from `grafana.base_url`, or a runbook prefix not starting with `https://`.

#### Scenario: snapshot filter without team
- **GIVEN** a profile whose `active_alerts.filter_labels` is `[kubernetes_cluster_name]`
- **WHEN** the core starts
- **THEN** the settings SHALL be invalid, naming that field

#### Scenario: unknown datasource alias
- **GIVEN** a query item with `datasource: vm2` and no `grafana.datasources.vm2`
- **WHEN** the core starts
- **THEN** the `enrich` process type SHALL be disabled
