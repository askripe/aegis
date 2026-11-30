# Flows (non-normative)

These diagrams show the alert-enrichment change end to end across the owner's levels:

1. **Alert / ticket:** ticketing creates the ticket and publishes events through the outbox (TEV-1..TEV-6, OBX-1..OBX-8).
2. **Enrichment process:** the open-lifetime root `enrich`, one per ticket (ENR-1, ENR-25, EFR-21).
3. **High-level library modules:** `context_alert`, `snapshot_active_alerts`, `compare_past_period` and `ticket_note` (GRL-1, GRL-25, GRL-12, GRL-13, GRL-28).
4. **Low-level single-task modules:** `panel_resolve`, `panel_render_attach`, `query_run_summarize`, `alerts_query` and `ticket_comment_once` (GRL-8, GRL-9, GRL-11, GRL-12, GRL-14).
5. **Primitives (effectors):** the `grafana.*`, `metrics.*`, `logs.*`, `alerts.snapshot` and `youtrack.*` operations (PRIM-1).
6. **External systems:** Grafana and YouTrack.

No call skips a level (GRL-1, ENR-26). The root calls `ticket_note`, never `ticket_comment_once` directly. Call depths are: root 0, high-level 1, low-level 2, primitive 3 (cap 4, EFR-16).

Every arrow between levels is a command on `aegis.cmd.proc.<module>` or `aegis.cmd.<target>.<op>`, answered on `aegis.res.<caller type>` (GRL-2, EFC-1..EFC-3). The caller waits in a named slot with a generation and a deadline (EFR-9, EFR-10, EFR-12). Each process step is one pure transition committed by revision compare-and-set (EFR-3, EFR-7), and its commands leave through the atomic pending outbox (EFR-8). The requirement text is normative. Where a diagram and a requirement differ, the requirement wins.

## 1. First firing

```mermaid
sequenceDiagram
  autonumber
  participant AL as alert / ticketing
  participant OB as outbox relay
  participant EN as enrich (root, depth 0)
  participant CA as context_alert (high, d1)
  participant SA as snapshot_active_alerts (high, d1)
  participant TN as ticket_note (high, d1)
  participant LO as low-level modules (d2)
  participant TC as ticket_comment_once (low, d2)
  participant EF as effectors (d3)
  participant GF as Grafana
  participant YT as YouTrack
  AL->>YT: create ticket T (YT-6)
  AL->>OB: outbox entry ticket_created.T, guarded (TEV-2, OBX-3)
  OB->>EN: aegis.ticket (ticket-created:T) start (TEV-1, EFR-2, EFR-6)
  EN->>EN: profile, pilot, scope, plan full, frozen window, names (ENR-4, ENR-5, ENR-6, ENR-13, ENR-14, ENR-15)
  Note over EN: one commit arms all item slots, timer sys:idle re-armed (EFR-7, EFR-8, EFR-21)
  par panel item
    EN->>CA: item.0 {attachment name, window}
    CA->>LO: panel_resolve (GRL-8)
    LO->>EF: grafana.dashboard (PRIM-8)
    EF->>GF: GET dashboard (PRIM-5)
    GF-->>EF: JSON
    EF-->>LO: projected panels
    LO-->>CA: uid, panel_id
    CA->>LO: panel_render_attach (GRL-9)
    LO->>EF: grafana.render_panel (PRIM-9)
    EF->>GF: GET render
    GF-->>EF: PNG (blob ref, EFC-12)
    LO->>EF: youtrack.attach {name from args} (PRIM-15)
    EF->>YT: list, then upload
    YT-->>EF: ok
    EF-->>LO: ok or reused
    LO-->>CA: item complete
    CA-->>EN: output
  and query item
    EN->>CA: item.1 {template_id, matchers, params}
    CA->>LO: query_run_summarize (GRL-11)
    LO->>EF: metrics.query_range (PRIM-6, PRIM-10, PRIM-24)
    EF->>GF: GET datasource proxy
    GF-->>EF: series or empty (PRIM-4)
    EF-->>LO: capped data (PRIM-12)
    LO-->>CA: summary text
    CA-->>EN: output
  and active alerts item
    EN->>SA: item.2
    SA->>LO: alerts_query (GRL-12)
    LO->>EF: alerts.snapshot (PRIM-11)
    EF->>GF: GET alerts
    GF-->>EF: alerts
    EF-->>LO: rows
    LO-->>SA: rows
    SA-->>EN: output
  end
  EN->>EN: fan-in, all item slots terminal
  EN->>TN: ticket_note {items, marker full} (GRL-28, ENR-6, ENR-16, GRL-22)
  TN->>TN: compose text with helpers incl. md_text (PRC-24)
  TN->>TC: ticket_comment_once {text, marker} (GRL-14)
  TC->>EF: youtrack.comment (PRIM-16)
  EF->>YT: list comments, then post
  YT-->>EF: ok
  EF-->>TC: ok or reused
  TC-->>TN: complete
  TN-->>EN: complete
  EN->>EN: plans.full.outcome set, status open, note "done" (ENR-21, ENR-22)
```

Ticket creation finishes before the created event is published, so enrichment can never delay it (TEV-4).

## 2. Repeat admitted or suppressed (with note reason)

```mermaid
sequenceDiagram
  autonumber
  participant AL as alert / ticketing (poll branch)
  participant OB as outbox relay
  participant EN as enrich (root)
  participant HI as high-level modules
  participant TN as ticket_note
  Note over EN: plan full anchored 10:00, min_interval 30m, max_slices 2
  AL->>OB: ticket_repeat.T.S (TEV-5, RV-18)
  OB->>EN: aegis.ticket.repeat firing 10:20 (signal, EFR-6)
  EN->>EN: skipped, suppressed+1, note "min_interval" (ENR-8, ENR-22)
  Note over EN: runtime logs process transition reason=min_interval (EFR-4, EFR-20)
  OB->>EN: aegis.ticket.repeat resolved 10:30
  EN->>EN: skipped, note "resolved_notification" (ENR-3)
  OB->>EN: aegis.ticket.repeat firing 10:45
  EN->>EN: plan slice-1, window 10:00..10:45, anchor 10:45 (ENR-7, ENR-14)
  EN->>HI: item calls (same chain as flow 1)
  OB->>EN: aegis.ticket.repeat firing 11:20 while slice-1 runs
  EN->>EN: skipped, note "in_flight" (ENR-21)
  HI-->>EN: item outputs
  EN->>TN: ticket_note {marker slice-1}
  TN-->>EN: complete
  EN->>EN: outcome set, status open
```

Every committed start or signal transition, including a suppressed one, re-arms the idle timer (EFR-21, ENR-25). Two concurrent repeats are serialized by compare-and-set: one writes the plan and the other is re-evaluated and skipped `in_flight` (EFR-7, ENR-21).

## 3. Cap

```mermaid
sequenceDiagram
  autonumber
  participant OB as outbox relay
  participant EN as enrich (root)
  participant TN as ticket_note (d1)
  participant TC as ticket_comment_once (d2)
  participant EF as youtrack.comment (d3)
  participant YT as YouTrack
  Note over EN: slices == max_slices, cap_posted false
  OB->>EN: aegis.ticket.repeat firing (after min_interval)
  EN->>EN: plan cap, text only, status running (ENR-9)
  EN->>TN: ticket_note {cap text, marker cap}
  TN->>TC: ticket_comment_once
  TC->>EF: youtrack.comment
  EF->>YT: list, post
  YT-->>EF: ok
  EF-->>TC: ok
  TC-->>TN: complete
  TN-->>EN: complete
  EN->>EN: cap_posted true, status capped
  OB->>EN: later firing repeat
  EN->>EN: skipped, note "max_slices" (ENR-22)
```

## 4. Closure while a plan runs

```mermaid
sequenceDiagram
  autonumber
  participant YT as YouTrack
  participant CL as closure (ordered)
  participant OB as outbox relay
  participant EN as enrich (root)
  participant HI as high-level modules
  YT->>CL: resolution webhook
  CL->>OB: entry ticket_closed.T.E {staged, guard link.state==closed} (TEV-6, OBX-3)
  CL->>CL: close-link write (RV-10, RV-11)
  CL->>OB: mark ready, flush (OBX-4)
  OB->>EN: aegis.ticket.closed (ordinary signal#59; enrich has no close_on)
  alt no plan running
    EN->>EN: terminal closed (ENR-12, ENR-21)
  else plan running, on_closed finish
    EN->>EN: status closing
    HI-->>EN: remaining item outputs, then ticket_note result
    EN->>EN: outcome set, terminal closed
  else plan running, on_closed abandon
    EN->>HI: cancel armed slots (EFR-18)
    EN->>EN: terminal closed
  end
  OB->>EN: late repeat
  Note over EN: dropped by the runtime after the terminal state (EFR-6, EFR-21)
```

If the process crashes between the closed entry and the link write, the guard is false and nothing is published until the redelivered closure writes the link (TEV-6, RV-10).

## 5. Renderer absent

```mermaid
sequenceDiagram
  autonumber
  participant EN as enrich (root)
  participant CA as context_alert (d1)
  participant PR as panel_render_attach (d2)
  participant RP as grafana.render_panel (d3)
  participant GF as Grafana / renderer
  alt render.mode disabled
    EN->>EN: panel items become text items with dashboard links, no render call (ENR-17, GRL-17)
  else render.mode enabled, renderer missing
    Note over RP: preflight found no renderer, gate set (PRIM-20)
    EN->>CA: item.0 panel
    CA->>PR: panel_render_attach
    PR->>RP: grafana.render_panel
    RP-->>PR: failed precondition renderer_unavailable (PRIM-9, EFC-4)
    PR-->>CA: text item: title, link, class/code (GRL-9)
    CA-->>EN: output with text item
  end
  EN->>EN: comment via ticket_note as in flow 1
```

A `precondition` result is final at the first attempt and is not retried (EFC-4, EFC-9).

## 6. Grafana down

```mermaid
sequenceDiagram
  autonumber
  participant QS as query_run_summarize (d2)
  participant EF as metrics.query_range (d3)
  participant ST as stream
  participant GF as Grafana
  participant EN as enrich (root)
  QS->>EF: command, delivery 1
  EF->>GF: GET
  GF-->>EF: 503 / connection refused
  EF-->>ST: nak with backoff (EFC-8)
  ST->>EF: delivery 2..max_attempts
  EF->>GF: GET
  GF-->>EF: still failing
  EF->>EF: done.cmd_id failed transient (EFC-6, EFC-9)
  EF-->>QS: result failed transient, plus DLQ copy
  QS-->>EN: item becomes text with class/code (ENR-17, ENR-28, GRL-5)
  EN->>EN: other items continue, outcome partial, comment via ticket_note
  Note over EN: if every item failed: outcome failed, no comment
```

The periodic preflight only reports an unreachable Grafana as a warning. It does not gate operations, and startup continues (PRIM-20, IF-15).

## 7. Effector timeout and stale result

```mermaid
sequenceDiagram
  autonumber
  participant EN as enrich (root)
  participant CA as context_alert (d1)
  participant TM as scheduler
  participant EF as effector (slow)
  EN->>CA: item.0 gen 1, deadline (EFR-10)
  Note over EN: per-plan deadline (ENR-19)
  CA->>EF: call (not_after = child deadline)
  TM->>EN: aegis.timer slot deadline (SCH-1, SCH-3, SCH-4)
  EN->>EN: item.0 timed_out, cancel child (EFR-9, EFR-18)
  EN->>EN: outcome partial_timeout, comment via ticket_note
  EF-->>CA: late result
  CA-->>EN: late result for item.0 gen 1
  Note over EN: runtime drops it not_armed, it never reaches a transition (EFR-12, ENR-20)
  Note over EF: a delivery after not_after is not attempted, finished expired (EFC-10)
```

## 8. Lost YouTrack answer and reconciliation

```mermaid
sequenceDiagram
  autonumber
  participant TC as ticket_comment_once (d2)
  participant ST as stream (MaxDeliver = max_attempts + 2)
  participant EF as youtrack.comment (d3)
  participant KV as aegis_effects
  participant YT as YouTrack
  TC->>ST: command C
  ST->>EF: delivery n, n <= max_attempts, before not_after
  EF->>KV: get done.C, sent.C: absent
  EF->>YT: list comments, no marker (PRIM-14, PRIM-16)
  EF->>KV: create sent.C (create-only, EFC-6)
  EF->>YT: POST comment
  YT--xEF: answer lost / timeout
  EF-->>ST: nak for the reconcile grace
  ST->>EF: redelivery inside grace (any count, also last one or after not_after)
  EF->>KV: sent.C found, done.C absent
  EF-->>ST: nak for the rest of the grace, not an attempt (EFC-6, EFC-8)
  ST->>EF: redelivery after grace (may be a spare delivery, may be after not_after)
  EF->>YT: list only, never re-send (PRIM-17, EFC-10)
  alt marker found
    EF->>KV: create done.C ok reused
  else miss
    EF->>KV: create done.C failed uncertain unreconciled
  else list fails transiently
    EF-->>ST: nak below MaxDeliver, last delivery finishes uncertain unreconciled
  end
  EF-->>TC: result
  Note over TC: uncertain is not re-issued, becomes text (ENR-18, GRL-14)
```

Only the attempt that created `sent.C` may delete it by revision, and only after a definite rejection such as 429, 401/403 or another 4xx (EFC-6, STR-2). A 429 deletes the marker and naks as `rate_limited`. If the delete fails, the delivery takes the grace path. When every delivery is used up without an outcome (a crash loop, for example), the exhausted-delivery bridge finishes the command as `exhausted` (SCH-6).

## 9. Token rotation and 401

```mermaid
sequenceDiagram
  autonumber
  participant LO as low-level module (d2)
  participant EF as effector (d3)
  participant TF as token file
  participant UP as Grafana / YouTrack
  LO->>EF: command
  EF->>UP: request with cached token
  UP-->>EF: 401
  EF->>TF: immediate re-read (PRIM-19, PRIM-22)
  alt token changed
    EF->>UP: retry once in the same attempt
    alt 2xx
      UP-->>EF: ok
      EF-->>LO: ok
    else 401 again
      EF-->>LO: failed unauthorized http_401
    end
  else unchanged
    EF-->>LO: failed unauthorized http_401, no nak
  end
  Note over EF: for a write, the retried POST is the only allowed second write under sent.C (PRIM-17)
  Note over LO: the item becomes text or the comment outcome is set (ENR-17)
```

Tokens and payloads never reach the bus or the logs (PRIM-18, IF-20). The ticketing path uses the same token source and keeps its own failure behaviour (YT-18).

## 10. Root idle expiry and restart

```mermaid
sequenceDiagram
  autonumber
  participant OB as outbox relay
  participant EN as enrich root (instance 1)
  participant TM as scheduler
  participant EN2 as enrich root (instance 2)
  OB->>EN: start or signal (any committed transition)
  EN->>TM: re-arm sys:idle at commit + 6 d, also while slots are armed (EFR-21, ENR-25)
  Note over EN: 6 d without start or signal
  TM->>EN: sys:idle fires
  EN->>EN: runtime ends record with terminal status expired, no transition (EFR-21)
  OB->>EN2: later aegis.ticket.repeat firing
  EN2->>EN2: new root: record replaced, data empty, generations kept, new instance
  EN2->>EN2: plan full, comment marker carries the new instance (ENR-6, ENR-25)
```

The idle timer is the backstop for every open-lifetime root. A closed ticket normally ends the root earlier through its own terminal transition (ENR-12).

## 11. Startup

```mermaid
sequenceDiagram
  autonumber
  participant CO as core
  participant ST as settings loader
  participant EF as effectors
  participant N as NATS / KV
  CO->>CO: load procedures, modules and process definitions (EFR-1, PRC-1)
  CO->>ST: load and validate settings/enrichment.yaml, expand ${profile.*} (EFR-22, ENR-23, ENR-29, GRL-26, GRL-29)
  alt settings invalid
    ST-->>CO: process settings rejected, type enrich disabled (EFR-22)
    Note over CO: types that target enrich are disabled too#59; core and ticketing still start
  else settings valid
    CO->>EF: hand registrations, e.g. query templates <type>.<profile>.<item id> (EFC-15, PRIM-24)
    EF-->>CO: entries accepted (a rejected entry makes the settings invalid, EFR-22)
  end
  CO->>N: connect, ensure storage (IF-15)
  CO->>N: start outbox relay (OBX-3, OBX-5), scheduler and advisory bridge (SCH-2, SCH-6)
  CO->>N: start effector consumers eff-<target>-<op> (EFC-5)
  CO->>N: start process consumers proc-<type>, skipping disabled types (EFR-19)
  CO->>N: start procedure consumers (IF-8)
  CO->>CO: open HTTP listener, log listening (IF-15)
  Note over EF: periodic preflight gates operations by precondition, never startup (PRIM-20)
```

A loaded process that calls an effector operation that is not configured fails startup (EFR-15, IF-18).

## 12. Slot deadline timer and exhausted-delivery bridge

```mermaid
sequenceDiagram
  participant P as process worker
  participant TM as KV aegis_timers
  participant SC as scheduler (leader)
  participant L as KV aegis_locks
  participant S as stream
  P->>TM: create-or-keep t.<timer_id> {due = commit time + timeout} (from pending, EFR-8, SCH-1)
  SC->>L: renew scheduler lease @rev (SCH-2)
  SC->>TM: watch → heap
  Note over SC: due reached
  SC->>S: publish aegis.timer.enrich (msg id timer:<timer_id>, SCH-3, SCH-4)
  SC->>TM: delete t.<timer_id> @rev
  S->>P: timer event
  P->>P: slot still armed with same gen? → timed_out, cancel signal to module child, transition with expired result (EFR-9, EFR-10, EFR-18)
```

```mermaid
sequenceDiagram
  participant EF as effector consumer eff-<target>-<op>
  participant S as stream
  participant BR as advisory bridge (every instance)
  participant KV as KV aegis_effects
  participant C as caller (reply_to)
  Note over EF: crash loop: every delivery dies before an outcome
  S-->>BR: $JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.* (consumer eff-*)
  BR->>S: load message by stream_seq, decode command
  BR->>BR: wait one AckWait of that consumer
  BR->>KV: re-read done.<cmd_id>
  alt done exists
    Note over BR: nothing to do, the effector finished it
  else done absent
    BR->>KV: read sent.<cmd_id>
    BR->>KV: create done.<cmd_id> exhausted, code write_sent if sent exists, else no_outcome (create-only dedups instances)
    BR->>C: result exhausted
    BR->>S: dead letter aegis.dlq.<target>.<op> (EFC-9)
  end
```

The bridge follows SCH-6 and never writes process state. A missed advisory is covered by the slot deadline timer above (SCH-7). Domain timers carry a per-name generation; a refire of an already fired generation is dropped `stale_timer` (EFR-13). On the caller side `exhausted` is an unknown outcome (EFC-4): a write becomes text under ENR-18.

## 13. Crash recovery points

| # | Crash after | Recovery | Dedup mechanism |
|---|---|---|---|
| 1 | transition evaluated, before CAS | redelivery re-evaluates the same revision (EFR-7) | deterministic `cmd_id` (EFR-11) |
| 2 | CAS committed, before publish | next event flushes `pending` in order; relay sweep after 60 s (EFR-8, OBX-5) | `cmd:<cmd_id>` msg id |
| 3 | publish, before pending items removed | flush republishes; removal by item id (EFR-8, OBX-2) | stream window; `done.<cmd_id>` |
| 4 | effector external write, before `done` | redelivery reconciles (writes) or re-executes (reads) | caller-supplied identity or `effect_key` (EFC-6, EFC-11, PRIM-17) |
| 5 | `done` created, before result publish (or publish failed) | effector naks; redelivery finds `done`, republishes (EFC-7, EFC-9) | `res:<cmd_id>`; slot match (EFR-12) |
| 6 | result published, before ack | duplicate result | `not_armed` drop (EFR-12) |
| 7 | timer published, before delete | refire | `timer:<timer_id>`; slot gen / `timers[name]` gen and status (EFR-13, SCH-3) |
| 8 | scheduler leader lost | lease expires, new leader (SCH-2) | timers durable in KV |
| 9 | outbox entry written (`staged`), before its guard holds | relay waits, orphans the entry after `orphan_after` (900 s) (OBX-3) | guard on `staged` only |
| 10 | procedure run succeeded, before `staged` → `ready` marking or flush | relay re-evaluates the guard and publishes (OBX-3, OBX-4) | fixed `msg_id` (OBX-2) |
| 11 | outbox entry published, before its removal | relay republishes, then deletes by revision (OBX-2) | fixed `msg_id` within the stream window |
| 12 | process worker down long | consumer backlog; old slot deadlines fire on restart; new calls get deadlines from commit time (EFR-10) | `not_after` → `expired` at the effector (EFC-10); gen match |
| 13 | process start event fails 20 times | terminated, dead letter `aegis.dlq.proc.<type>` (EFR-19) | `dlq:seq:<seq>` |
| 14 | write sent, answer lost | redelivery finds `sent.<cmd_id>`, reconciles by listing; never re-sends (EFC-6, PRIM-17) | `sent.<cmd_id>`, caller-supplied identity |
| 15 | effector crash loop until `MaxDeliver` | advisory bridge finishes `exhausted` `write_sent` / `no_outcome` (SCH-6, flow 12) | create-only `done.<cmd_id>` |
| 16 | invalid settings at startup | type disabled, core and ticketing run (EFR-22, flow 11) | `process settings rejected` |
