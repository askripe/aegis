# Flows: add-aegis-v2

Non-normative. Requirement text wins over every diagram. Each arrow is a stream message (hook, start, command, result,
waiting signal, timer event, signal), an HTTP call, or a KV operation. KV operations are synchronous calls of the
participant that performs them and trigger nothing (REG-10, HST-5). A waiting signal («мы ждём») is a message on
`aegis.wait.<caller type>` with the EFC-17 frame and RLM-9 content; it never closes a slot or moves its deadline
(EFR-25). Every bus message carries `traceparent`/`tracestate` NATS headers (OBS-4, IF-25); diagrams show them only in
flow 11. Placeholders: `H` = link key (LNK-4), `P` = process id (EFR-5), `E` = episode.

Telegram is out of this change (TODO): there is no Telegram ingress route, effector, command path or aggregation
family, and no flow below uses Telegram.

The flows:

1. Hook to different replicas
2. Open, repeat, close
3. Ticket creation with a failure in the middle
4. Effector registration and disappearance
5. Call of an operation that does not exist
6. `check` and `check --force` (reconciliation, «проверь нет ли потеряшек»)
7. Command from a YouTrack comment, including a repeated hook, an edited comment and aegis's own comment
8. Hitting the Grafana or YouTrack limit: «мы ждём», deferred sending
9. Effector write guarantee: publish and forget, one final event
10. Aggregation «append»: count, delete, append to a comment, durable property
11. `close` and `relink`
12. Tracing of one hook end to end
13. All-or-nothing group operation: compensation, halt and resume

## 1. Hook to different replicas (ING-2, ING-4, ING-5, ING-9, HST-2, MOD-3)

Any ingress replica accepts any hook. The deduplication key (ING-4) gives the same message id on every replica, so a
retry that lands on another replica is stored once. The fan-out stage runs in module hosts on the shared consumer
`stage-ingest`.

```mermaid
sequenceDiagram
    participant AM as Alertmanager
    participant SVC as Kubernetes Service
    participant A as ingress A
    participant B as ingress B
    participant C as ingress C
    participant JS as stream aegis.>
    participant H as host, stage ingest
    AM->>SVC: POST /v1/alertmanager (body X)
    SVC->>A: route
    A->>A: authenticate (ING-6), validate (ING-7), dedup key (ING-4)
    A->>JS: publish aegis.in.alertmanager.notification, msg id in:dedup_key
    JS-->>A: ack, duplicate false
    A--xAM: answer lost (A killed)
    AM->>SVC: retry, same body
    SVC->>C: route
    C->>JS: publish, same msg id
    JS-->>C: ack, duplicate true
    C-->>AM: 200 accepted, duplicate true
    Note over B: B serves other traffic under the same rule
    alt stream full (max_bytes, discard new)
        JS-->>C: publish rejected
        C-->>AM: 503, Alertmanager retries later (ING-5)
    end
    JS->>H: deliver once on consumer stage-ingest (ING-9)
    H->>JS: KV create record, publish aegis.alert per alert, ack
    Note over H: any of the host replicas may take the delivery (HST-2)
```

## 2. Open, repeat, close (LNM-2, LNM-6, LNM-7, LNM-8, LNM-17, TKM-2, TKM-4, TKM-7, CLM-1…CLM-4, EFR-28, TEV-1, TEV-5, TEV-6)

```mermaid
sequenceDiagram
    participant I as ingress and stage
    participant L as link (H)
    participant T as ticket
    participant Y as youtrack effector
    participant AG as aggregate yt_repeat
    participant C as closure
    participant E as enrich
    I->>L: aegis.alert firing, seq 4868 (start)
    Note over L: open, episode 4868, membership side write (LNM-5), pending aegis.link opened true
    L->>T: aegis.link opened true (start, TKM-16)
    T->>Y: command youtrack.create_issue with marker (TKM-2, YTE-3)
    Y-->>T: result ok, issue SRE-12
    T->>L: signal attach SRE-12 (TKM-4, LNM-7)
    Note over L: CAS ticket SRE-12, pending TEV-1
    L-->>T: signal attached
    L->>C: aegis.ticket (start closure, state known)
    L->>E: aegis.ticket (start enrich)
    I->>L: aegis.alert firing, seq 4901 (signal)
    L->>T: aegis.link opened false, ticket SRE-12
    T->>Y: command youtrack.get_issue (TKM-6)
    Y-->>T: result, not resolved
    T->>AG: keyed call, key yt_repeat:SRE-12 (TKM-7, AGG-2)
    AG->>Y: youtrack.comment after window 30 s (AGG-3)
    AG-->>T: item answer ok (AGG-7)
    T->>E: aegis.ticket.repeat (TEV-5)
    I->>C: aegis.in.youtrack.state SRE-12 resolved true, changed_at
    C->>L: group operation close (EFR-28): signal close with op to each link bound to SRE-12 in turn (CLM-3, LNM-8)
    Note over L: CAS closed, data.group_op held, TEV-6 held
    L-->>C: signal close_result closed
    C->>L: signal commit with op after every link closed (LNM-17)
    Note over L: pending TEV-6
    L->>T: aegis.ticket.closed (TEV-6)
    L->>C: aegis.ticket.closed
    L->>E: aegis.ticket.closed
```

Closure resolutions arrive only on `aegis.in.youtrack.state`: from the YouTrack hook, from the ticket poll (RV-19,
TKM-19), from a reconciliation repair (RCN-9) and from `close`/`relink` (CMD-18); equal resolutions share one message id (ING-4).

```mermaid
stateDiagram-v2
    [*] --> known: aegis.ticket (start)
    [*] --> pending: state resolved true before the link has a ticket (CLM-2)
    [*] --> ignored: state resolved false (start declined)
    pending --> closing: aegis.ticket or store.get found the link / group operation close (EFR-28)
    pending --> skipped: timer pending_expiry / outcome unknown_ticket
    known --> closing: state resolved true / store.get ticket.T, group operation close (CLM-3, EFR-28)
    known --> known: state resolved false, newer changed_at (CLM-5)
    closing --> closed: group committed (closed) or skipped (rejected reason) (CLM-4)
    closing --> closing: step wait close_wait first / runtime re-sends close (CLM-11)
    closing --> closed: step failed / runtime undoes closed links, outcome failed (CLM-4, CLM-11)
    closed --> [*]
    skipped --> [*]
    ignored --> [*]
```

## 3. Ticket creation with a failure in the middle (TKM-2, TKM-3, TKM-15, YTE-7, YTE-8, YTE-19, YTE-22, PRIM-17, SCH-6)

The YouTrack effector creates the issue, then crashes before answering. The redelivery waits the verified index lag
(`youtrack.create_grace`, YTE-19) and searches by the exact `Aegis ID` field query instead of creating again. The
ticket never searches by itself (TKM-3).

```mermaid
sequenceDiagram
    participant TK as ticket
    participant JS as consumer eff-youtrack-create_issue
    participant A as youtrack effector A
    participant B as youtrack effector B
    participant KV as aegis_effects, aegis_locks, aegis_rate
    participant YT as YouTrack
    TK->>JS: command c1, Aegis ID marker of H and episode 4868
    JS->>A: delivery 1
    A->>KV: done.c1 and sent.c1 absent
    A->>KV: lock ytc, acquire rl youtrack write (YTE-12, RLM-3)
    A->>KV: create sent.c1, send_seq 1
    A->>YT: POST issue, customFields Aegis ID = marker (YTE-6)
    Note over A: A crashes, issue ITI-77 created, answer lost
    JS->>B: delivery 2 after AckWait
    B->>KV: sent.c1 present, younger than create_grace
    B-->>JS: negative ack with delay (grace, not an attempt)
    JS->>B: delivery 3
    B->>YT: search "Aegis ID: marker" (YTE-5, YTE-8)
    YT-->>B: ITI-77, own reporter
    B->>KV: create done.c1
    B->>TK: result ok, issue ITI-77, reused true
```

Ticket states. A create that expires or times out is re-armed with the same marker, which is safe because the effector
reconciles by marker (TKM-2). The result is never `uncertain`.

```mermaid
stateDiagram-v2
    [*] --> creating: aegis.link, no ticket / arm create_issue with marker
    creating --> attaching: result ok, new or reused / signal attach
    creating --> creating: result expired or slot timeout, re-arms left / timer create_retry, same marker (TKM-2)
    creating --> failed: definite rejection (terminal) or re-arms used up (overdue) (YT-12)
    attaching --> open: signal attached, or rejected other_ticket (adopt that ticket)
    attaching --> closed: signal rejected stale or closed
    failed --> creating: signal retry_create from command recreate, operator or check --force (TKM-15, RCN-15)
    open --> open: timer state_poll, also while snoozed (TKM-19)
    open --> closed: aegis.ticket.closed
    closed --> [*]
```

`recreate` is the only manual lever for a new ticket; it re-arms the create with the same marker, so the effector first
searches by that marker, also after `write_not_confirmed` (TKM-15, YT-12, YTE-22, EFC-18; owner Q-2941). There is no release of an
unreconciled create.

## 4. Effector registration and disappearance (REG-3, REG-4, REG-5, REG-6, REG-9, EFC-5, EFC-16, MIG-10)

New effector targets are added at runtime by starting them (MIG-10).

```mermaid
sequenceDiagram
    participant E as grafana effector, new pod
    participant CAT as aegis_catalog
    participant REG as aegis_registry
    participant H as hosts (watch)
    participant JS as stream
    E->>JS: create consumers eff-grafana-op (EFC-5)
    E->>CAT: manifest.grafana, create or CAS when version is not older (REG-4)
    loop every registry.heartbeat, default 10 s
        E->>REG: eff.grafana.instance with heartbeat (REG-5)
    end
    REG-->>H: watch update, grafana.render_panel available (REG-6)
    H->>H: unblock process types that call grafana.render_panel (REG-8)
    Note over E: pod killed
    H->>H: 30 s after the last heartbeat: unavailable, catalog keeps it known
    H->>H: WARN target unavailable (REG-12)
    H->>JS: new calls with on_unavailable queue wait in the consumer (REG-9)
    H->>JS: calls with on_unavailable fail get synthetic result target_unavailable
    Note over E,H: a new instance registers again and the queued commands are delivered
```

## 5. Call of an operation that does not exist (REG-6, REG-9, EFR-26)

```mermaid
sequenceDiagram
    participant M as process commands (host)
    participant R as registry view
    participant KV as aegis_proc
    participant JS as stream
    participant Y as youtrack effector
    M->>M: transition calls youtrack.reopen by name (EFR-26)
    M->>R: resolve youtrack.reopen
    R-->>M: unknown, no manifest lists it
    M->>KV: CAS record, slot armed, pending synthetic result
    M->>JS: aegis.res.commands, msg id res:cmd_id, failed, precondition, target_unknown
    Note over M: WARN call rejected (REG-9), nothing reaches Y
    JS->>M: synthetic result applied in a later delivery
    M->>M: transition handles the failed slot and continues
    alt args invalid against the live schema
        M->>JS: synthetic result failed, invalid, args_schema
    else target known, no live instance, on_unavailable fail
        M->>JS: synthetic result failed, precondition, target_unavailable
    end
```

## 6. `check` and `check --force` (CMD-19, RCN-1, RCN-2, RCN-4, RCN-6…RCN-9, RCN-14…RCN-17, SCH-9, HST-6)

`check` reports all five categories and repairs nothing. `check --force` repairs all five with their per-category
actions. There is no global repair switch. Both forms need the `check` allowlist (CMD-6). Cron and host start (by
setting) run in report mode. Note: CMD-19 names the forced mode `force`, RCN-1/RCN-8 name it `force`. The two
specs must agree on one value.

```mermaid
sequenceDiagram
    participant U as YouTrack author
    participant K as command
    participant S as scheduler or host
    participant G as reconcile_gate
    participant R as reconcile run
    participant ST as core targets
    participant Y as youtrack effector
    participant EF as owning effector
    participant T as ticket
    participant CL as closure
    U->>K: comment "/aegis check --force"
    Note over K: rights per verb (CMD-6), denied or unknown verb = silence, log and metric only
    K->>G: aegis.reconcile.request scope all, mode force, reply_to, msg id rcnreq:cmd:root
    S->>G: aegis.timer.reconcile_gate (cron) or aegis.host.started, mode report
    alt running, or within min_interval (RCN-2)
        G->>Y: youtrack.comment declined reply, only with reply_to
    else accepted
        G->>R: aegis.reconcile.run (start)
        R->>ST: store.scan link., ticket., sent., done. (RCN-3)
        R->>Y: youtrack.search_issues own, youtrack.get_issue for open links
        Y-->>R: results, items carry Aegis ID (RCN-5)
        Note over R: five categories: sent_no_done, link_no_ticket, marked_no_link, state_mismatch, ticket_unbound
        R->>ST: objects.put reconcile/run.json (RCN-6)
        opt mode force
            R->>EF: sent_no_done: aegis.effect.recheck.target, msg id recheck:cmd_id (RCN-14, EFC-19)
            R->>T: link_no_ticket: retry_create from reconcile, same marker (RCN-15)
            R->>T: marked_no_link, link open without ticket: retry_create, create reused (RCN-16)
            R->>Y: marked_no_link, link has another ticket: link_issues duplicates, set_state Duplicate
            R->>CL: state_mismatch: synthetic aegis.in.youtrack.state, source reconcile (RCN-9)
            R->>Y: ticket_unbound: set_state Duplicate or Done (RCN-17)
        end
        R->>S: aegis.reconcile.report with repairs (RCN-12)
        R->>Y: youtrack.comment report as reply
        R->>G: signal finished
    end
```

## 7. Command from a YouTrack comment (CMD-1…CMD-11, CMD-20, ING-10, TKM-9, TKM-11)

```mermaid
sequenceDiagram
    participant YT as YouTrack
    participant I1 as ingress r1
    participant I2 as ingress r2
    participant K as command (source id 8-123)
    participant ST as core targets
    participant T as ticket
    participant Y as youtrack effector
    YT->>I1: comment hook 8-123 "/aegis snooze 2h"
    I1->>K: aegis.in.youtrack.comment (start)
    Note over K: strict grammar (CMD-4), rights per verb (CMD-6), not own output (CMD-3)
    K->>ST: store.get data ticket.SRE-12, then link (CMD-7, CMD-8)
    ST-->>K: link H, episode 4868
    K->>T: aegis.ticket.snooze, keyed by link and episode (TKM-11)
    K->>Y: youtrack.comment reply with Comment marker line (CMD-10, YTE-2)
    YT->>I2: same hook retried
    I2->>K: same start, dropped as duplicate (ING-4, CMD-2)
    YT->>I1: hook for edited comment 8-123 "/aegis snooze 4h"
    I1->>K: same comment id, dropped already_started (CMD-20)
    YT->>I1: hook for the aegis reply 8-124
    I1->>K: start declined self, own author and marker last line (CMD-3, YTE-21)
    YT->>I1: comment 8-125 "/aegis rate_reset" or author not allowed
    I1->>K: start
    Note over K: silence: no YouTrack comment, log record and metric only (CMD-5, CMD-6)
```

```mermaid
stateDiagram-v2
    [*] --> declined: not a command, own output, edited or stale
    [*] --> silent: unknown verb, bad argument or author not allowed (CMD-5, CMD-6)
    [*] --> dispatched: valid command / signal or message per verb, reply (CMD-9, CMD-10)
    dispatched --> calling: verb status, close or relink / arm call
    calling --> replying: final event / reply
    dispatched --> done: reply final event
    replying --> done: final event
    replying --> replying: aegis.wait.command / defer, deadline unchanged (CMD-11)
    replying --> done: expired or timeout / reply skipped
    silent --> [*]
    declined --> [*]
    done --> [*]
```

## 8. Grafana or YouTrack limit: «мы ждём», deferred sending (RLM-3…RLM-10, EFR-25, EFC-2, EFC-17)

Shared limiter across Grafana effector instances; the waiting signal is sent only when the expected wait exceeds
`wait_signal_after_ms` (EFC-2, RLM-8, default 2 s).

```mermaid
sequenceDiagram
    participant C as enrich (caller)
    participant G1 as grafana effector 1
    participant G2 as grafana effector 2
    participant KV as rl grafana.render_panel
    participant GR as Grafana renderer
    C->>G1: render r1
    C->>G2: render r2
    G1->>KV: CAS acquire ok (RLM-3)
    G2->>KV: CAS acquire ok
    G1->>GR: render r1
    G2->>GR: render r2
    C->>G2: render r3 to r8
    G2->>KV: refused, wait 6 s, reserve (RLM-5)
    G2->>C: aegis.wait.enrich, msg id wait:r6:1, local_limit, expected_start +6 s (RLM-9)
    G2-->>G2: negative ack with delay, deferral not attempt (RLM-6)
    Note over C: slot stays armed, deadline unchanged (EFR-25), module defers or skips
```

A YouTrack 429 seen by one instance is honoured by all. It is handled inside the effector and never returned to the
caller while the effector can still wait (RLM-7). When the limiter KV is down each instance runs at rate/N (RLM-10).

```mermaid
sequenceDiagram
    participant M as caller
    participant A as youtrack effector A
    participant B as youtrack effector B
    participant KV as rl youtrack.write
    participant YT as YouTrack
    M->>A: command m1
    A->>KV: acquire youtrack.write
    A->>YT: POST comment
    YT-->>A: 429 Retry-After 30
    A->>KV: pause youtrack.write 30 s
    A->>KV: delete sent.m1 by revision
    A->>M: waiting wait:m1:1, upstream_pause, wait_ms 30000
    A-->>A: negative ack with delay 30 s
    M->>B: command m2
    B->>KV: paused, refuse 28 s
    B->>M: waiting wait:m2:1, upstream_pause
    Note over A,B: after the pause both redeliveries acquire in turn
    alt limiter KV unavailable
        Note over A,B: each instance limits locally to rate/N, waiting signals continue
    end
```

## 9. Effector write guarantee (EFC-6, EFC-18, YTE-8, YTE-22, PRIM-17, SCH-6)

The caller publishes a write and forgets it: it does no reconciliation and gets exactly one final event. The effector
checks YouTrack after the verified lag, repeats the write with the same marker only on a reliable "not found", and
never finishes `uncertain`. A reliable miss is a direct read for comments, attachments and issue reads, or two exact
`Aegis ID` searches for `create_issue`. A truncated or failed read is not a miss.

```mermaid
sequenceDiagram
    participant C as caller module
    participant JS as consumer eff-youtrack-op
    participant Y as youtrack effector
    participant KV as aegis_effects
    participant YT as YouTrack
    C->>JS: command c7 (write), slot armed
    Note over C: publish and forget, no reconciliation in the caller (EFC-18)
    JS->>Y: delivery
    Y->>KV: create sent.c7, send_seq 1
    Y->>YT: write with marker
    YT--xY: answer lost or 5xx
    Y-->>JS: negative ack, wait the verified lag
    JS->>Y: redelivery after grace
    Y->>YT: search by marker (or direct read)
    alt found
        YT-->>Y: own item
        Y->>KV: create done.c7
        Y->>C: one final result ok, reused true
    else first miss (create_issue only)
        YT-->>Y: no match
        Y-->>JS: negative ack, second grace
        JS->>Y: redelivery
        Y->>YT: search by marker again
        YT-->>Y: no match = reliable miss
        Y->>KV: update sent.c7 by revision, send_seq 2 (PRIM-17)
        Y->>YT: repeat the write with the same marker, lock and tokens again
        Note over Y: search cycle restarts after this send
    else repeat_max repeats each followed by a reliable miss
        Y->>C: one final result failed permanent write_not_confirmed
    else definite rejection (PRIM-3)
        Y->>C: one final result failed
    end
    alt deliveries exhausted while sent.c7 exists (crash loop)
        JS->>Y: bridge republishes, msg id cmd:c7:b1, at most 2 (SCH-6)
    end
```

## 10. Aggregation «append» (AGG-1, AGG-5, AGG-9, AGG-11, AGG-12, YTE-16…YTE-18, YTE-21)

Aggregation is module logic configured per family. The YouTrack effector offers only two-way operations. The property
"append, do not write a new comment" lives in the aggregator's own KV record and survives restarts. Example family
`yt_repeat` with `append {max_own_comments: 3, keep: 1}`.

```mermaid
sequenceDiagram
    participant T as ticket
    participant AG as aggregate yt_repeat:ITI-42
    participant KV as aggregator record (KV)
    participant Y as youtrack effector
    participant YT as YouTrack
    T->>AG: item i1 (keyed call)
    Note over AG: append_to not set, count first (AGG-12)
    AG->>Y: youtrack.count_comments issue ITI-42, Comment, v2:family:hash16
    Y->>YT: GET comments
    Y-->>AG: own comments: author is aegis and last line is a marker (YTE-21), ids 4-11, 4-14, 4-17
    Note over AG: count 3 reaches max_own_comments, keep newest 1
    AG->>Y: youtrack.delete_comments ids 4-11, 4-14
    Y-->>AG: ok (absent counts as deleted, foreign never deleted)
    AG->>KV: CAS append_to comment_id 4-17
    AG->>Y: youtrack.append_comment comment 4-17, text, part P1
    Y->>YT: read 4-17, check pre.cmd_id updated, POST text + Aegis-Part-ID P1 + marker line
    Y-->>AG: ok
    AG->>T: reply i1 delivered
    Note over AG,KV: hosts restart, property kept in KV, no idle end (AGG-9)
    T->>AG: item i2
    AG->>KV: read append_to 4-17
    AG->>Y: youtrack.append_comment comment 4-17, part P2
    alt comment_full (16 KiB), deleted or not own
        Y-->>AG: failed precondition
        AG->>KV: clear append_to (append_target_lost)
        AG->>Y: youtrack.comment same batch, same marker
    else appended
        Y-->>AG: ok
    end
    T->>AG: aegis.ticket.closed for ITI-42
    Note over AG: aggregator ends, property dropped
```

## 11. `close` and `relink` (CMD-16, CMD-17, CMD-18, LNM-8, LNM-14, LNM-17, EFR-28, TKM-10, TKM-18, CLM-6, CLM-15, CLM-16, YTE-20)

Both verbs are closure conditions. Each verb runs one all-or-nothing group operation of the runtime over every current
link of the ticket, with the YouTrack write as the operation's last step (Q-2955, Q-2956): the link steps first (each
holds its closed event until `commit`, LNM-17), then the write(s), then `commit`. A final write failure undoes the link
steps (Q-2955, Q-2956) and counts on the per-type failure counter `halt.command` (EFR-29, Q-2952). After the operation
commits, `command` publishes a synthetic resolution `source: command` with message id `cmdclose:<root key>` on
`aegis.in.youtrack.state` (CMD-18). The workflow hook for the same change is absorbed by closure dedup, and the
resolution's own close steps find the links already closed or moved and end `rejected:<reason>` (CLM-15, CLM-16). Only
states and link types in settings are written (YTE-20).

```mermaid
sequenceDiagram
    participant YT as YouTrack
    participant K as command
    participant L as link (H)
    participant Y as youtrack effector
    participant CL as closure
    participant T as ticket
    YT->>K: "/aegis close" on SRE-12 (rights: verbs.close.allow)
    K->>L: group operation close: signal close with op (CMD-16, LNM-8, EFR-28)
    Note over L: CAS closed, TEV-6 held (LNM-17)
    L-->>K: close_result closed
    K->>Y: youtrack.set_state SRE-12 Done (close.state) - last step of the operation (Q-2956)
    alt write ok
        Y-->>K: final ok
        K->>L: signal commit (LNM-17)
        Note over L: pending TEV-6
        L->>T: aegis.ticket.closed (TKM-10, state_poll cancelled)
        K->>CL: aegis.in.youtrack.state SRE-12 resolved, source command, msg id cmdclose:root
        CL->>L: signal close for SRE-12
        L-->>CL: rejected closed (already closed by the operation)
        Note over CL: closure ends rejected closed, expected for a command resolution (CLM-15, CLM-16)
        K->>Y: youtrack.comment reply "closed as Done"
        YT->>CL: workflow hook for the same resolution
        Note over CL: closure terminal, dropped or deduplicated
    else write fails finally
        Y-->>K: final failed permanent
        K->>L: signal undo with op - the runtime reopens link H (Q-2956)
        Note over L: link H open again, no aegis.ticket.closed emitted, halt.command failure counter plus 1 (EFR-29)
        K->>Y: youtrack.comment reply "close failed"
    end
```

```mermaid
sequenceDiagram
    participant YT as YouTrack
    participant K as command
    participant L as links A and B
    participant Y as youtrack effector
    participant CL as closure
    participant T as ticket
    YT->>K: "/aegis relink SRE-40" on SRE-12 (rights: verbs.relink.allow)
    Note over K,L: SRE-12 is bound to links A and B. One group operation relink moves all of them (CMD-17, EFR-28, Q-2942, Q-2945)
    K->>L: signal relink with op to link A, then to link B: from command, ticket SRE-12, to SRE-40 (LNM-14)
    alt every link closed, on another ticket or episode
        L-->>K: relink_result rejected stale from each link (group skipped)
        K->>Y: youtrack.comment reply with the reason, no other write
    else a link fails
        Note over K,L: runtime sends undo to the links already moved, in reverse order (LNM-17)
        K->>Y: youtrack.comment reply "relink failed", no other write
    else every link relinked
        Note over L: per link one commit comes later: first the writes, the last step of the operation (Q-2955)
        L-->>K: relink_result relinked from link A and link B
        K->>Y: youtrack.link_issues SRE-12 duplicates SRE-40 (relink.link_type)
        Y-->>K: final ok
        K->>Y: youtrack.set_state SRE-12 Duplicate (relink.state)
        alt write ok
            Y-->>K: final ok
            K->>L: signal commit to link A and link B (LNM-17)
            Note over L: ticket SRE-40, add the link to index ticket.SRE-40 (other links may already be listed)
            L->>T: aegis.link with ticket SRE-40 (TKM-18)
            K->>CL: aegis.in.youtrack.state SRE-12 resolved, source command
            CL->>L: signal close for SRE-12
            L-->>CL: rejected stale from link A and link B, links stay open with SRE-40
            Note over CL,L: a later resolution of SRE-40 closes links A and B and every other link listed in ticket.SRE-40 (CLM-3)
            K->>Y: youtrack.comment reply "relinked to SRE-40"
        else write fails finally
            Y-->>K: final failed permanent
            K->>L: signal undo with op to link B, then to link A - the runtime moves both back (Q-2955)
            Note over L: both links carry SRE-12 again, no commit, no closure trigger, halt.command failure counter plus 1 (EFR-29)
            Note over K,Y: link_issues was already written, it stays in YouTrack - outcome compensation_failed, not_undone lists write 0, /aegis check reports partial_write (EFR-28, RCN-4, Q-2973)
            K->>Y: youtrack.comment reply "relink failed"
        end
    end
```

## 12. Tracing of one hook end to end (OBS-1…OBS-7, ING-13, IF-25, OBX-9, MOD-23)

One trace covers a hook from ingress through stage, modules and effectors and back. W3C `traceparent`/`tracestate`
travel in NATS headers of every message and are never part of the message id, so deduplication is unchanged. A
missing or malformed header starts a new root trace. Each process exports spans by OTLP. A failing exporter drops
spans and does not block work (OBS-2).

```mermaid
sequenceDiagram
    participant AM as Alertmanager
    participant I as ingress
    participant JS as stream aegis.>
    participant S as host, stage ingest
    participant M as host, modules link and ticket
    participant OB as outbox (KV)
    participant Y as youtrack effector
    participant OT as OTLP collector
    AM->>I: POST /v1/alertmanager, optional traceparent
    Note over I: span ingress.receive, continue valid traceparent or start root (ING-13)
    I->>JS: publish hook, headers traceparent=00-T-a1, msg id in:dedup_key
    JS->>S: deliver with headers
    Note over S: span stage.ingest, child of a1 (MOD-23)
    S->>JS: aegis.alert, headers traceparent=00-T-b2
    JS->>M: deliver, span proc.transition child of b2
    M->>OB: stage pending item with trace context (OBX-9)
    OB->>JS: flush command youtrack.create_issue, headers traceparent=00-T-c3
    JS->>Y: deliver, span effector.execute child of c3
    Y->>Y: spans limiter.acquire, upstream
    Y->>JS: result, headers traceparent=00-T-d4
    JS->>M: deliver result, span proc.transition child of d4
    I-->>OT: export spans of trace T
    S-->>OT: export spans of trace T
    M-->>OT: export spans of trace T
    Y-->>OT: export spans of trace T
    Note over I,Y: cron, host.started, poll and check runs start their own root trace (OBS-3)
```

## 13. All-or-nothing group operation: compensation, halt and resume (EFR-28, EFR-29, LNM-17, CLM-3, CLM-4, CMD-16, CMD-17, RCN-4, RCN-9)

Closing or relinking a ticket with several links is all-or-nothing («либо все, либо никто», owner Q-2943, Q-2945). The
operation and its compensation live in the runtime, below the `closure` and `command` modules (owner Q-2944 revised:
«скорее модуль примитивов», placement confirmed Q-2948), not in an effector. Repeated failure halts the owning process
type without stopping the alert path; resume starts a `force` reconciliation. The `command` type drives the same
operations for `/aegis close` and `/aegis relink`, with the YouTrack write as the operation's last step (flow 11,
Q-2955, Q-2956); its failures count in `halt.command`, the closure failures in `halt.closure` — one counter per
process type for every kind the type owns (Q-2952: «и счетики - тоже на тип процесса»).

```mermaid
sequenceDiagram
    participant CL as closure SRE-40
    participant RT as runtime group operation
    participant K as link K
    participant H as link H
    participant C as aegis_catalog halt.closure
    participant OP as operator
    participant R as reconcile
    CL->>RT: output group, kind close, steps K then H, step_wait close_wait (CLM-3)
    RT->>K: signal close with op
    K-->>RT: close_result closed, TEV-6 held
    RT->>H: signal close with op
    alt H answers closed
        H-->>RT: close_result closed
        RT->>K: signal commit
        RT->>H: signal commit
        Note over K,H: each emits aegis.ticket.closed (LNM-17)
        RT->>CL: group event committed, outcome closed (CLM-4)
        RT->>C: CAS failures 0
    else no answer after two step waits
        RT->>K: signal undo with op (reverse order)
        K-->>RT: undo_result undone, link K open again
        RT->>CL: group event compensated, outcome failed no_answer (CLM-4)
        RT->>C: CAS failures plus 1
        opt failures reach runtime.group.halt_after
            Note over C: halted true. Hosts stop fetching closure consumers, aegis_module_halted 1. link and ticket keep running (EFR-29)
            OP->>C: aegis module resume closure, failures 0, halted false
            OP->>R: aegis.reconcile.request scope all, mode force, by resume
            R->>R: state_mismatch for SRE-40 resolved with open links (RCN-4)
            R->>CL: synthetic resolution SRE-40 on aegis.in.youtrack.state (RCN-9)
        end
    end
```
