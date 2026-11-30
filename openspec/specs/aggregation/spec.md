# aggregation Specification

## Purpose

Define how several events or requests are merged into one external send — several enrichment slices into one YouTrack comment, repeated repeat comments of one ticket into one comment or appended to one running comment, repeated renders of one panel into one render — and how that merging keeps duplicate protection: one `cmd_id` leads to at most one external write, every merged send gets its own `cmd_id` and its own marker, and every contributing item ends up in exactly one send or is reported as not sent.

Aggregation is module logic and is configurable; it is not a function of any effector. Merging lives in one place: the aggregator, a keyed process module `aggregate` (`keyed: true`, `depth: transparent`, EFR-27, EFR-16) that runs in the module hosts (HST) as pure CEL transitions over a revision-CAS record (EFR-3, EFR-7). Effectors never merge commands; callers never buffer. The YouTrack effector only offers the two-way operations the aggregator uses (count and list comments of an issue, delete comments by id, append to a given comment); the decision to merge, to trim and to keep appending, and the durable "append, do not write a new comment" property, belong to the aggregator (AGG-11, AGG-12). Guaranteed delivery of each send and 429 handling belong to the effector. This capability owns the family table (AGG-1); which module requests use which family is decided by the domain modules (TKM-7). YouTrack command replies are not merged. Telegram sinks are not part of this change (TODO).

Triggers used here: an item arrives as a keyed module call on `aegis.cmd.proc.aggregate` (EFR-27); a window or gap expires as a domain timer event (SCH-5); a sink answers as a result message on `aegis.res.aggregate` (EFC-3); a sink is held back as a waiting-signal message on `aegis.wait.aggregate` (EFC-17 frame, RLM-8, RLM-9, EFR-25); the ticket closes as `aegis.ticket.closed` (TEV-6, AGG-11). Nothing is triggered by a KV write.

## Requirements

### Requirement: AGG-1 — Families

Aggregation SHALL be configured per family in `settings/aggregate.yaml` (validated at load; changes take effect by rolling restart of hosts under the definition-skew rule, HST-4, EFR-22), each family `{sink: {target, op}, mode, window, min_gap, max_items, max_bytes, max_wait, compose, reply, append}` with: `sink` an operation from {`youtrack.comment`, `grafana.render_panel`} present in the registry; `mode` `window`, `leading` or `coalesce`; `window` 1 s…10 min (default 10 s); `min_gap` 0…10 min, the least time between two flushes of one key (default 0); `max_items` 1…50 (default 20); `max_bytes` the sink's text limit or less (YouTrack comment 16 KiB); `max_wait` 0 or 10 s…1 h, the longest an item may wait for its batch to be sent (default 10 min; 0 disables dropping, AGG-4); `compose` a CEL helper name of PRC-24 (`agg_compose_comment`); `reply` `accepted` or `delivered`; `rearms` 0…5 (default 2, AGG-7); `append` the optional append behaviour of AGG-11 (only for sink `youtrack.comment`; absent means every batch is a new comment). A family whose sink is not registered SHALL be rejected at load like an unknown target. A family naming a Telegram sink SHALL fail the load.

The default family table SHALL be:

| Family | Sink | Mode | Window | min_gap | max_items | append | Identity of a send |
|---|---|---|---|---|---|---|---|
| `yt_repeat` | `youtrack.comment` | `window` | 30 s | 0 | 20 | `{max_own_comments: 3, keep: 1}` | marker `Aegis-Comment-ID: v2:agg:yt_repeat.<hash16>.<inc>.<b>` (AGG-5) |
| `yt_slices` | `youtrack.comment` | `window` | 10 s | 0 | 20 | none | marker `Aegis-Comment-ID: v2:agg:yt_slices.<hash16>.<inc>.<b>` (AGG-5) |
| `render_coalesce` | `grafana.render_panel` | `coalesce` | 10 s | 0 | 50 | none | none; a read (AGG-8) |

No family SHALL have a sink that carries a YouTrack command reply; command replies are written directly by their caller with `youtrack.comment`. The YouTrack families are sized against the measured v1 load of about one comment per webhook (3,547 comments for 3,550 webhooks per day, about 150 per hour, 2.5 per minute on average): at that rate a 30 s `yt_repeat` window holds about one item per key on average and merges only during floods, and the merged comments of both YouTrack families stay well below the YouTrack write limit of RLM-1 (YTE-12). Windows, append limits and merged families are configuration, not code.

#### Scenario: Repeat comments merged in a flood

- **GIVEN** family `yt_repeat` with window 30 s and five repeats for issue `ITI-42` within 20 s
- **WHEN** the `flush` timer fires
- **THEN** one `youtrack.comment` SHALL be sent holding the five repeats

#### Scenario: Unknown sink

- **GIVEN** family `render_coalesce` names sink `grafana.render_panel` and no Grafana effector manifest is registered
- **WHEN** the aggregate settings are loaded
- **THEN** the family SHALL be rejected as an unknown target and items for it SHALL finish `failed` `precondition` `unknown_family`

#### Scenario: Telegram family

- **WHEN** `settings/aggregate.yaml` defines a family with sink `telegram.send_message`
- **THEN** settings load SHALL fail

### Requirement: AGG-2 — Item call and aggregation key

A contributor SHALL submit an item by calling `aggregate` with `args` `{family, key, item_key, payload, sink_args}`: `key` the module-call key of EFR-27, which the caller SHALL form as `<family>:<aggregation key>` (for example `yt_slices:ITI-42` or `yt_repeat:ITI-42`), so that two families never share an aggregator for one aggregation key; the aggregation key SHALL match `^[A-Za-z0-9._:-]+$` and be at most 128 − len(family) − 1 characters long, so that the whole `key` stays within the EFR-27 limit of 128 (`invalid` `bad_args` otherwise), and the `family` member of `args` SHALL equal the prefix of `key` (`invalid` `bad_args` otherwise), `item_key` unique per contributing event (`^[A-Za-z0-9._:-]{1,128}$`), `payload` the item's composable content (at most 16 KiB of JSON-encoded payload, with a separate composed-size limit per family under AGG-6), and `sink_args` the fixed sink arguments (the issue) that SHALL be equal for all items of one key. The aggregator instance SHALL be the keyed module instance whose pid EFR-5 derives from (`aggregate`, `key`); this capability defines no pid format of its own. The first item SHALL start it by create-only and later items SHALL reach it as signals to the same pid carrying the caller's slot identity, each answered by one `replies` entry per caller `cmd_id` (EFR-27, EFR-16). An `aggregate` call SHALL NOT count as a depth level: the sink call it makes is counted at the depth of the contributing caller plus one (EFR-27, EFR-16). An item whose `item_key` the record already holds SHALL be answered with the earlier answer and SHALL NOT be added again. An item whose `sink_args` differ from the key's SHALL finish `failed` `invalid` `sink_args_mismatch`.

#### Scenario: Two slices for one ticket

- **GIVEN** enrichment submits items `slice:ITI-42:3` and `slice:ITI-42:4` to family `yt_slices` with `key` `yt_slices:ITI-42`
- **WHEN** both arrive within the window
- **THEN** both SHALL be held by the one `aggregate` instance whose pid EFR-5 derives from (`aggregate`, `yt_slices:ITI-42`), and a `yt_repeat` item for `ITI-42` (`key` `yt_repeat:ITI-42`) SHALL reach a different instance

#### Scenario: Redelivered item

- **GIVEN** item `slice:ITI-42:3` was added to batch 2
- **WHEN** the same item is submitted again by a re-armed contributor
- **THEN** it SHALL NOT be added again and SHALL receive the answer of batch 2

#### Scenario: Item payload size boundary

- **GIVEN** otherwise valid new items whose composed text fits the family limit
- **WHEN** one item's JSON-encoded payload is exactly 16384 bytes and another's is 16385 bytes
- **THEN** the first SHALL be admitted and the second SHALL finish `failed` `invalid` `bad_args`

### Requirement: AGG-3 — When a batch is flushed

A key's open batch SHALL be frozen and sent (flushed) in the transition triggered by:
- in mode `leading`, the item message that finds no flush of the key in flight and `min_gap` since the last flush passed;
- the domain timer `flush` (armed by the first item of an open batch at `window` in mode `window` and `coalesce`, or at the end of the gap in mode `leading` when the gap has not passed), only if no flush of the key is in flight and `min_gap` since the last flush has passed (else the timer is re-armed at the end of the gap);
- an item message that brings the open batch to `max_items` or its composed size to `max_bytes`, under the same in-flight and gap conditions;
- the result message of the in-flight flush, when the open batch is not empty and `min_gap` has passed (else the `flush` timer is armed at the end of the gap).

At most one flush per key SHALL be in flight. While a flush is in flight, new items SHALL go to the open batch, so that a slow or rate-limited sink merges everything that arrives meanwhile into the next send.

#### Scenario: Leading mode when calm

- **GIVEN** a family in mode `leading` and no flush in flight
- **WHEN** one item arrives
- **THEN** the transition triggered by that item message SHALL freeze and send it as a batch of one item, without a timer

#### Scenario: Merge while the sink waits

- **GIVEN** a flush of batch 5 to `youtrack.comment` is in flight and held by the rate limiter
- **WHEN** four repeat items arrive before its result
- **THEN** they SHALL form batch 6, sent as one comment (or one append, AGG-11) after batch 5's result and `min_gap`

### Requirement: AGG-4 — Reaction to the waiting signal

When the aggregator receives a waiting signal on `aegis.wait.aggregate` (frame EFC-17, content RLM-9, message id `wait:<cmd_id>:<seq>`) for its in-flight flush, it SHALL keep the slot armed (the signal is not a result), SHALL record `expected_start`, and SHALL NOT start any additional send for the key. When `max_wait` is not 0 and the signal's `expected_start` is later than the earliest `max_wait` deadline of the open items, the transition SHALL re-arm the domain timer `flush` at that earliest deadline. The transition triggered by that timer SHALL answer every open item whose deadline has passed `failed` `expired` `wait_exceeded` (reply `delivered`) or record it as dropped (reply `accepted`), SHALL log the count, and SHALL re-arm `flush` at the next open item's deadline when one remains. Items are never dropped while `max_wait` is 0. It SHALL NOT cancel the in-flight flush because of a waiting signal, and SHALL NOT move the slot deadline or `not_after` because of it (a wait beyond the slot deadline ends as `expired`, handled by AGG-7). A signal whose `seq` is not greater than the last applied `seq` for that `cmd_id` SHALL be ignored.

#### Scenario: Long pause

- **GIVEN** batch 7 is in flight and a waiting signal says `expected_start` is 20 min ahead, and open items have `max_wait` 10 min
- **WHEN** the signal is applied
- **THEN** batch 7 SHALL stay in flight and the open items SHALL be answered `wait_exceeded` when their deadline passes, triggered by the `flush` timer re-armed at the oldest item's deadline

### Requirement: AGG-5 — Identity of a merged send

Each aggregator process SHALL hold an incarnation `inc`, the decimal KV revision returned by the create-only write that created its record, stored in the record. Revisions in a bucket never repeat, so two incarnations of one key never share `inc`. Each batch SHALL get a decimal sequence `b`, incremented by one per frozen batch of the key and never reused within the record; the batch identity is `(inc, b)`. The batch's items, composed text and sink args SHALL be frozen in the record in the same CAS commit that puts the sink call into `pending` (EFR-8). The flush call SHALL use slot `flush` whose generation the runtime increments (EFR-9), so its `cmd_id` follows EFR-11 and is unique per arming; the external identity SHALL be derived from `(family, key, inc, b)` only: for `youtrack.comment` and for an append (AGG-11) the marker line `Aegis-Comment-ID: v2:agg:<family>.<hash16>.<inc>.<b>` with `<hash16>` = the first 16 lowercase hex characters of SHA-256 of the aggregation key (YTE-2, the one marker format), placed as the last line of the comment. A re-armed flush of batch b SHALL carry the same frozen text and the same marker, so that the effector's own reconciliation of the write (PRIM-16, PRIM-17) finds the earlier send and answers it with `reused: true`. Each batch SHALL therefore lead to at most one external effect.

#### Scenario: Flush re-armed after a slot timeout

- **GIVEN** the flush of batch 3 to `youtrack.comment` timed out and the comment with marker line `Aegis-Comment-ID: v2:agg:yt_slices.9a1b2c3d4e5f6a7b.48213.3` was in fact posted
- **WHEN** the aggregator re-arms slot `flush` for batch 3
- **THEN** the new command SHALL have a new `cmd_id` and the same marker, and the effector SHALL return the existing comment with `reused: true`

### Requirement: AGG-6 — Items belong to one batch

An item SHALL be assigned to exactly one batch, at freeze time, and SHALL never be moved to another batch or resent in a later batch. Items that do not fit `max_items` or `max_bytes` after composition SHALL stay in the open batch for the next flush. A single item larger than `max_bytes` SHALL finish `failed` `limit` `item_too_large`.

#### Scenario: Overflow

- **GIVEN** 30 open items and `max_items` 20
- **WHEN** the batch is frozen
- **THEN** batch b SHALL hold the 20 oldest items and the other 10 SHALL form the open batch b+1

### Requirement: AGG-7 — Outcome per item

The aggregator SHALL answer each item call: in reply `accepted`, with `ok` `outcome: complete` and `{batch: null, queued: true}` in the transition that adds the item; in reply `delivered`, when its batch finishes, with: `ok` `complete` and `{batch: b, external_id, reused, appended}` on a sink `ok`; `failed` with the sink's class and code on a definite failure. The sink effector owns the eventual outcome of every accepted write and reports no `uncertain` (effector contract); on a sink `expired` or a slot timeout the aggregator SHALL re-arm the same batch with the same marker (AGG-5) at most `rearms` times (default 2) and then answer `failed` `expired` `unconfirmed`. No item of a batch SHALL be sent again in a later batch. When the current caller for an item is cancelled and another caller is already waiting for the same item, the aggregator SHALL detach only the cancelled caller and promote a waiter. This applies to queued and frozen items and SHALL NOT initiate an extra sink send.

#### Scenario: Batch never confirmed

- **GIVEN** batch 4 of three items timed out three times
- **WHEN** the last timeout is applied
- **THEN** all three items SHALL be answered `failed` `expired` `unconfirmed` and none SHALL appear in batch 5

### Requirement: AGG-8 — Coalescing identical reads

In mode `coalesce` (sink `grafana.render_panel`), items whose `sink_args` are equal (canonical JSON, EFR-11) within one window SHALL share one call, and every item SHALL be answered with the same result (the same blob reference, EFC-12). An item arriving while an identical call is in flight SHALL join it. No marker is used; the read has no external write.

#### Scenario: Repeated render of one panel

- **GIVEN** three enrichment roots request a render of the same dashboard, panel, window and variables within 10 s
- **WHEN** the window expires
- **THEN** one `grafana.render_panel` command SHALL be sent and all three items SHALL receive its blob reference

### Requirement: AGG-9 — Lifetime and limits of an aggregator

An aggregator process SHALL be of the open lifetime of a keyed module (EFR-27, EFR-21) and SHALL end when it has no open items and no flush in flight for 1 h (idle timer), except an aggregator holding an append target (AGG-11), which SHALL end only on `aegis.ticket.closed` for its issue. It SHALL hold at most 200 open items and 256 retained `item_key`s with their answers; an item beyond 200 SHALL finish `failed` `limit` `aggregate_full`. Every transition SHALL set `note` to its decision (`added`, `flush_leading`, `flush_window`, `flush_size`, `flush_after_result`, `gap_wait`, `coalesce_join`, `batch_done`, `rearm`, `waiting_signal`, `wait_exceeded`, `dup_item`, `count_comments`, `trim_comments`, `append_target_set`, `append_target_lost`, `idle_end`, `ticket_closed`).

#### Scenario: Full

- **GIVEN** 200 open items for key `yt_repeat:ITI-42`
- **WHEN** a 201st item arrives
- **THEN** it SHALL finish `failed` `limit` `aggregate_full` and the note SHALL be logged

### Requirement: AGG-10 — Error codes of the aggregator

The `aggregate` module SHALL answer item calls only with these error codes besides the sink's codes passed through by AGG-7 (EFC-4): `unknown_family` (class `precondition`; the family is absent or was rejected at load, AGG-1), `sink_args_mismatch` (class `invalid`, AGG-2), `wait_exceeded` and `unconfirmed` (class `expired`, AGG-4, AGG-7), and `item_too_large` and `aggregate_full` (class `limit`, AGG-6, AGG-9). No code of class `uncertain` SHALL be answered. Any other argument failure of an item call SHALL be `invalid` `bad_args`.

#### Scenario: Item for an unknown family

- **GIVEN** `settings/aggregate.yaml` has no family `yt_misc`
- **WHEN** an item for family `yt_misc` is submitted
- **THEN** it SHALL finish `failed` `precondition` `unknown_family`

### Requirement: AGG-11 — Durable append property

A family with `append` `{max_own_comments, keep}` (`max_own_comments` 1…20, `keep` 1…`max_own_comments`) SHALL let the aggregator of a key keep appending batches to one existing own comment instead of writing a new comment. The property `append_to {comment_id, set_at}` SHALL be stored in the aggregator's own revision-CAS record in KV and SHALL survive host restarts, redeliveries and idle periods: an aggregator holding `append_to` SHALL have no idle end (AGG-9) and SHALL end on `aegis.ticket.closed` for its issue (signal keyed by the family prefix and the issue), dropping the property with it. While `append_to` is set, a frozen batch SHALL be sent as `youtrack.append_comment {issue, comment_id, text, marker}` (YouTrack effector two-way operation) instead of `youtrack.comment`, the effector placing the batch marker (AGG-5) as the last line. A result saying the target comment no longer exists or is not own SHALL clear `append_to` (note `append_target_lost`) and re-send the same batch as a new `youtrack.comment` with the same marker.

#### Scenario: Append survives a restart

- **GIVEN** the `yt_repeat:ITI-42` aggregator holds `append_to {comment_id: "4-17"}`
- **WHEN** all hosts are restarted and a new repeat item for ITI-42 is flushed
- **THEN** the batch SHALL be appended to comment 4-17 and no new comment SHALL be written

#### Scenario: Target comment deleted by a human

- **GIVEN** `append_to` names comment 4-17 and a human deleted it
- **WHEN** the append of batch 9 is answered `not_found`
- **THEN** `append_to` SHALL be cleared and batch 9 SHALL be sent as a new comment with the same marker

### Requirement: AGG-12 — Count and trim through two-way operations

Before the first flush of a key of a family with `append`, and again whenever `append_to` is not set, the aggregator SHALL ask the YouTrack effector how many own comments of this family the issue has, by `youtrack.count_comments {issue, marker_kind: "Comment", marker_prefix: "v2:<family>:<hash16>"}` (YTE-16; a read; own comments recognised by author and the marker line, YTE-2, YTE-21): the count SHALL be the number of returned `items` (the own comments of this family and key, oldest first), and `own` SHALL be recorded for the outcome record. When the count reaches `max_own_comments`, the aggregator SHALL keep the newest `keep` of them, call `youtrack.delete_comments {issue, comment_ids}` (YTE-17) for the others, taking the ids from `items`, store the newest as `append_to` (AGG-11) and send the batch as an append; otherwise it SHALL send the batch as a new comment. The count, the trim and the property update SHALL each be decided in a CEL transition triggered by the result message of the previous call; the aggregator SHALL never delete a comment that is not own or that does not carry the family's marker. A failed read SHALL send the batch as a new comment and retry the count at the next flush.

#### Scenario: Third repeat comment turns into append

- **GIVEN** family `yt_repeat` with `max_own_comments` 3, `keep` 1, and ITI-42 carries three own `yt_repeat` comments 4-10, 4-12, 4-17
- **WHEN** the next batch for ITI-42 is frozen
- **THEN** `delete_comments {issue: ITI-42, ids: [4-10, 4-12]}` SHALL be called, `append_to` SHALL be 4-17 and the batch SHALL be appended to 4-17

#### Scenario: Foreign comments are never deleted

- **GIVEN** ITI-42 carries five comments by humans and one own `yt_repeat` comment
- **WHEN** the aggregator counts comments
- **THEN** the count SHALL be 1 and no comment SHALL be deleted
