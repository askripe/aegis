# rate-limiting Specification

## Purpose

Define the rate limiter that every effector instance of v2 uses before an upstream call: one token bucket per limiter key (an effector and operation, or a narrower upstream scope), shared by all instances through a revision compare-and-set record in NATS KV; how upstream 429 answers and `Retry-After` hints are handled inside the effector and folded into that shared state, so that a caller never handles a 429 itself; how a delivery that cannot get a token waits or is deferred; the degraded behaviour (`rate / N` per instance) while the shared state cannot be read or written; and the «мы ждём» waiting signal that an effector publishes to the caller of a command that is held back, with its emission conditions and content.

This capability owns the limiter keys, the bucket record format, the acquire and penalty algorithms, the content of the manifest's rate fields (REG-3) and the waiting-signal content and emission conditions. The waiting-signal frame and subject are EFC-17; how the signal reaches the caller's slot without closing it, and how it relates to the slot deadline, is EFR-25; how modules react to it is owned by the domain modules (TKM-8, RCN-11, CMD-11). The bucket store and every key prefix this capability uses are listed in RLM-12 and created at startup under IF-14.

Time base: every component judges durations and liveness against server time (KV and stream server timestamps, STR-5, REG-5). The limiter is the one place where a writer clock is used for a cross-instance decision: writers' wall clocks corrected by the skew each instance measures on its own writes against `entry.Created` (RLM-4, REG-13). Both anchor on server timestamps. Error classes and retry delays stay those of EFC-4, EFC-8 and PRIM-3; this capability only adds when a delivery is held, deferred or classed `rate_limited`.

Trigger rule for this capability: a bucket record is consulted only by an effector that is already handling a delivery (trigger: the command message or its redelivery). Writing a bucket record starts nothing; no component watches the bucket.

## Requirements

### Requirement: RLM-1 — Limiter keys and policy source

Every effector operation whose manifest declares a rate limit SHALL be governed by one or more limiter keys. A limiter key SHALL match `^[a-z][a-z0-9_]{0,30}\.[a-z][a-z0-9_]{0,30}(\.[a-z0-9_-]{1,64})?$` and SHALL name `<target>.<scope>` or `<target>.<scope>.<sub>`, where `<scope>` is an operation name or a scope shared by several operations of one target (for example `youtrack.write` or `grafana.render_panel`). The shared policy of a key SHALL be `{key_template, rate, burst, reserve_max}`: `key_template` the limiter key with at most one placeholder `<sub>` for the third part (for example `youtrack.issue.<sub>`), `rate` in tokens per second (0.001…1000), `burst` an integer 1…1000, `reserve_max` the largest number of tokens that may be reserved ahead (0…1000, default equal to `burst`, RLM-3). Two per-operation values complete it: `hold_max`, the longest in-delivery wait (0…30 s, default 2 s), and `defer_max`, the largest number of limiter deferrals per command (0…5, default 3). A target MAY also declare a `pause_group`, a set of key templates that share one upstream limit (for YouTrack `{youtrack.read, youtrack.write}`), used by RLM-7.

Policies SHALL come from the effector's own configuration and SHALL be published in its manifest (REG-3) as follows: per target `limits.rate = {policies: [{key_template, rate, burst, reserve_max}…], pause_group: [<key template>…]}`; per operation the list of key templates it takes tokens from, `hold_max`, and `defer_max` and `lock_max` (RLM-6) among the operation's `limits`, because the consumer's delivery bound is derived from them (EFC-5); at top level `replicas_max` (RLM-10, default 3), `identity` (the effector's own upstream identity, for example the YouTrack login, used by loop guards) and `gates` (PRIM-20). The live instance count SHALL NOT be written by an effector; a reader derives it from the live registry entries of the target (REG-5). Two instances of one effector that declare different policies for the same key SHALL use the stricter value of each field and SHALL log `rate_policy_conflict` once per key. The default keys are those of YTE-12 and PRIM-13.

**Sizing against measured load.** v1 writes about one YouTrack comment per webhook: about 3,547 comments for 3,550 webhooks per day, about 150 per hour on average. The default `youtrack.write` policy (rate 2/s, burst 4, YTE-12) admits 7,200 tokens per hour; at up to 2 tokens per comment (pre-read search or list and post) that is 3,600 comments per hour, 24 times the measured average, plus a burst of 4 tokens at once. Load above the average is first merged by the configurable aggregation logic of the modules (AGG-*), which can append to one comment per issue (YTE-18) instead of writing new ones; with the edition-1 default windows (repeat comments of one issue, 30 s, at most 2 comments per issue per minute; enrichment slices, 10 s, at most 6) the bound below holds. A storm on 20 issues at once therefore needs at most 160 comments per minute, about 2.7 per second, which is above the write rate: the excess is deferred under RLM-5 with a waiting signal (RLM-8), and items arriving while a flush waits join the next batch (AGG-4), so the number of comments falls instead of being lost before `max_wait`. The storm peak per minute is a probe; the default SHALL be revised when it shows a sustained demand above 1 comment per second after merging.

#### Scenario: Operation governed by two keys

- **GIVEN** `grafana.render_panel` declares keys `grafana.read` (rate 10, burst 20) and `grafana.render_panel` (rate 0.5, burst 2)
- **WHEN** a render is handled
- **THEN** a token SHALL be obtained from both `grafana.read` and `grafana.render_panel` before the request is sent

#### Scenario: Conflicting policies

- **GIVEN** instance A declares `grafana.render_panel` rate 0.5 and instance B declares rate 1
- **WHEN** both handle render commands
- **THEN** both SHALL use rate 0.5 and each SHALL log `rate_policy_conflict` once

#### Scenario: Manifest rate fields

- **GIVEN** a YouTrack effector configured with the YTE-12 defaults and `replicas_max` 3
- **WHEN** it publishes its manifest
- **THEN** `limits.rate.policies` SHALL list `youtrack.read` and `youtrack.write` with `rate`, `burst` and `reserve_max`, `limits.rate.pause_group` SHALL be `[youtrack.read, youtrack.write]`, `comment` SHALL name the template `youtrack.write`, the top level SHALL carry `replicas_max` 3, `identity` with the YouTrack login and `gates`, and no field SHALL carry a live instance count

#### Scenario: Measured YouTrack load fits the write policy

- **GIVEN** the `youtrack.write` default rate 2/s burst 4 and a load of 150 comments per hour spread evenly
- **WHEN** the comments are posted
- **THEN** no acquire SHALL be refused with reason `local_limit` except within a burst of more than 4 writes in the same 2 s

### Requirement: RLM-2 — Shared bucket record

The state of a limiter key SHALL be one record at key `rl.<limiter key>` in KV bucket `aegis_rate` (IF-14), holding exactly `{"v":1,"tokens_milli":<int>,"ts_ms":<int>,"block_until_ms":<int>,"block_reason":<text|null>,"rate_milli":<int>,"burst":<int>,"writer":<instance id>}`: `tokens_milli` the token count in thousandths after the last change, negative down to `−reserve_max×1000` while tokens are reserved (RLM-3), `ts_ms` the Unix time in milliseconds up to which tokens were refilled, `block_until_ms` the end of an upstream-imposed pause (0 when none), `block_reason` one of `retry_after`, `http_429` or null, and the policy in force when the record was written. An absent key SHALL mean a full bucket with no block. The record SHALL hold no command content, issue text, token or credential. Every change SHALL be a revision-conditioned update (STR-1) or a create-only write for an absent key; no instance SHALL write the record unconditionally.

#### Scenario: First use of a key

- **GIVEN** `rl.grafana.render_panel` does not exist
- **WHEN** an instance takes the first token with policy rate 0.5, burst 2
- **THEN** it SHALL create the record with `tokens_milli` 1000 and its `ts_ms`, and a concurrent create by another instance SHALL fail and that instance SHALL re-read and retry under RLM-3

### Requirement: RLM-3 — Acquire by compare-and-set

To take n tokens (n = 1 unless an operation documents otherwise) for key K, an instance SHALL: read `rl.K` with its revision (STR-3); compute `now` with the clock of RLM-4; refill `tokens = min(burst×1000, tokens_milli + (now − ts_ms) × rate_milli / 1000)`; if `block_until_ms > now` the acquire is refused with wait `block_until_ms − now` and reason `upstream_pause`; else if `tokens ≥ n×1000` it SHALL write `{tokens_milli: tokens − n×1000, ts_ms: now, …}` conditioned on the read revision and, when the write succeeds, hold the tokens; else the acquire is refused with reason `local_limit` and wait `ceil((n×1000 − tokens) × 1000 / rate_milli)` ms. A conflicting write (wrong last sequence) SHALL be retried by re-reading: at most 8 tries per acquire (1 + 7 retries) with random jitter of 0…(5 × try) ms between tries; after the 8th conflict the acquire is refused with wait 50 ms and reason `contention`.

**Reservation.** When a `local_limit` refusal will lead to a deferral (RLM-5) and `tokens − n×1000 ≥ −reserve_max×1000`, the instance SHALL reserve instead of leaving the record unchanged: write `{tokens_milli: tokens − n×1000, ts_ms: now}` by the same revision-conditioned update, take the wait as `ceil(−(tokens − n×1000) × 1000 / rate_milli)` ms, and record the reservation `{key, n, ready_at_ms}` in `defer.<cmd_id>` (RLM-6). A delivery of that command at or after `ready_at_ms` that finds its reservation SHALL treat the tokens as held without another acquire, after checking only `block_until_ms`; a reservation is used once and then removed from `defer.<cmd_id>`. A reservation that is never used (the command expired, was cancelled or finished otherwise) SHALL NOT be returned; it only under-grants. Every other refusal (hold, contention, upstream pause, a reservation beyond `reserve_max`) SHALL change nothing in the record. Tokens SHALL NOT be returned after the upstream call; a token taken for a request that was then not sent (a later key refused, the delivery found `done`, a validation failure) SHALL be returned by a revision-conditioned increase capped at `burst`, best effort.

#### Scenario: Two instances race for the last token

- **GIVEN** `rl.grafana.render_panel` holds 1000 milli-tokens at revision 41
- **WHEN** instances A and B both read revision 41 and write
- **THEN** exactly one write SHALL succeed; the other SHALL re-read revision 42, find fewer than 1000 milli-tokens and be refused with the computed wait

#### Scenario: Deferred command keeps its place

- **GIVEN** `rl.grafana.render_panel` holds 0 milli-tokens, rate 0.5/s, `reserve_max` 2, and render `r6` is refused and will be deferred
- **WHEN** the instance handles the refusal
- **THEN** it SHALL write `tokens_milli` −1000, defer `r6` for about 2 s with the reservation in `defer.r6`, and the redelivery of `r6` after 2 s SHALL proceed without competing with newer commands

#### Scenario: Second key refused

- **GIVEN** a render obtained a token from `grafana.read` and `grafana.render_panel` refuses with wait 300 ms
- **WHEN** the instance handles the refusal
- **THEN** it SHALL return the `grafana.read` token and wait or defer under RLM-5 without sending

### Requirement: RLM-4 — Clock handling

The limiter SHALL be the one component that uses a writer clock for a cross-instance decision (REG-13); like registry liveness (REG-5), it anchors on server timestamps, here by correcting each writer's clock with the skew measured against `entry.Created` of its own writes. The record time base SHALL be the writers' corrected wall clocks, and refill SHALL never be computed from a time earlier than `ts_ms`: an instance whose clock is behind `ts_ms` SHALL refill nothing and SHALL NOT write a `ts_ms` lower than the stored one. Skew SHALL be measured only on the instance's own successful writes: after an `Update` it SHALL read the entry at the returned revision and take `local wall time at the write − entry.Created`, and SHALL never use the timestamp of a record written by another instance or earlier. The skew estimate SHALL be smoothed (exponentially weighted, weight 0.2 per sample) and exposed as a metric. The instance SHALL use its wall clock minus the smoothed skew as `now` (the corrected clock) and SHALL NOT write a `ts_ms` greater than the corrected clock plus 500 ms; while the smoothed skew exceeds 2 s in absolute value it SHALL log `rate_clock_skew` at most once a minute. Until the first own write has been measured the skew SHALL be taken as 0. `block_until_ms` SHALL be compared with the same clock. No acquire SHALL depend on the order of instance start or on a leader.

#### Scenario: Instance with a slow clock

- **GIVEN** the record has `ts_ms` 10:00:05.000 and instance C's clock reads 10:00:03.000
- **WHEN** C acquires
- **THEN** C SHALL compute refill with `now` = 10:00:05.000, grant only tokens present in the record and write `ts_ms` 10:00:05.000

#### Scenario: Instance with a fast clock

- **GIVEN** instance D's clock runs 5 s ahead of the KV server timestamps
- **WHEN** D acquires
- **THEN** D SHALL log `rate_clock_skew`, use its clock minus the measured skew, and SHALL NOT write a `ts_ms` more than 500 ms ahead of the corrected clock

#### Scenario: Idle key does not look like skew

- **GIVEN** `rl.youtrack.write` was last written 10 min ago and instance E's clock is correct
- **WHEN** E reads it and acquires
- **THEN** E SHALL measure skew only from its own write's server timestamp, find about 0, and refill the full 10 min (capped at `burst`)

### Requirement: RLM-5 — Hold, defer or refuse

When an acquire is refused with wait w for a command whose upstream call has not been sent:
- if w ≤ the key's `hold_max` and the delivery's attempt timeout leaves room for w plus the operation's call bound, the instance SHALL hold the delivery, keep sending `InProgress` (EFC-5), and acquire again after w;
- otherwise, if now + w is after the command's `not_after`, the instance SHALL finish the command at once with status `expired`, class `expired` and code `wait_exceeds_deadline`, without a hold or a negative acknowledgement, after publishing the waiting signal of RLM-8 whose `expected_start` is later than its `not_after`;
- otherwise, if fewer than `defer_max` limiter deferrals of this command are recorded, the instance SHALL defer: reserve under RLM-3 when the refusal is `local_limit`, negatively acknowledge with delay `w + jitter` (jitter 0…10 % of w, at most 2 s), publish no result, and count the deferral as defined in RLM-6;
- otherwise it SHALL finish the command under PRIM-3 and EFC-8: when attempts remain, a `transient` `rate_limited` negative acknowledgement with the EFC-8 delay capped so that it ends no later than `not_after`.

A held or deferred delivery SHALL NOT create `sent.<cmd_id>`; every token of every key SHALL be obtained before `sent.<cmd_id>` is created (PRIM-17). The waiting signal of RLM-8 SHALL be published under its own conditions in all three cases.

#### Scenario: Short wait is held

- **GIVEN** `hold_max` 2 s and an acquire refused with wait 700 ms
- **WHEN** the effector handles the refusal
- **THEN** it SHALL keep the delivery, send no negative acknowledgement and acquire again after about 700 ms

#### Scenario: Long wait is deferred

- **GIVEN** `rl.youtrack.write` has `block_until_ms` 40 s ahead after a 429 answer, `not_after` is 10 min ahead and no deferral is recorded
- **WHEN** a `youtrack.comment` is delivered
- **THEN** the delivery SHALL be negatively acknowledged with a delay of 40…42 s, no request SHALL be sent and no `sent.<cmd_id>` SHALL exist

#### Scenario: Wait beyond the deadline

- **GIVEN** a wait of 600 s and `not_after` 40 s ahead
- **WHEN** the effector handles the refusal
- **THEN** it SHALL finish at once with status `expired` and code `wait_exceeds_deadline`, and the waiting signal SHALL carry an `expected_start` later than its `not_after`

### Requirement: RLM-6 — Deferrals are not attempts

A deferral under RLM-5 and a lock deferral (YTE-12) SHALL NOT count against the effective `max_attempts` (EFC-8). The record `defer.<cmd_id>` in KV bucket `aegis_effects` SHALL hold `{"v":1,"count":<int>,"lock_count":<int>,"reconcile_count":<int>,"signals":<int>,"last_expected_start":<RFC 3339|null>,"reservations":[{key,n,ready_at_ms}]}`: `count` the limiter deferrals, `lock_count` the lock deferrals, `reconcile_count` the deliveries that found `sent.<cmd_id>` (grace, reconciliation and repeat deliveries of PRIM-17), `signals` and `last_expected_start` the waiting-signal state of RLM-8, and the reservations of RLM-3. It SHALL be created or updated by revision-conditioned write before the negative acknowledgement it accounts for. The attempt number of a delivery SHALL be `NumDelivered − count − lock_count − reconcile_count`. When that write fails the delivery SHALL be negatively acknowledged as `transient` `rate_limited` (or `lock_busy` for a lock deferral) and counted as an attempt. Limiter deferrals SHALL be bounded by `defer_max`; lock deferrals SHALL be bounded only by `not_after`. The consumer SHALL allow `MaxDeliver = max_attempts + 3 × (1 + repeat_max) + defer_max + lock_max` deliveries (EFC-5), where each 3 are the reconcile deliveries of one send under EFC-6 and PRIM-17 and `repeat_max` the repeat budget of PRIM-17, and `lock_max` is `ceil(not_after window of the operation / 2 s)` capped at 50, published in the operation's `limits` (RLM-1); for an operation that takes no lock `lock_max` SHALL be 0. A delivery past `MaxDeliver` is finished by the SCH-6 path. `defer.<cmd_id>` SHALL be deleted by revision after `done.<cmd_id>` is created, best effort; its 7-day bucket TTL bounds it otherwise.

#### Scenario: Three deferrals and five attempts

- **GIVEN** `max_attempts` 5, `defer_max` 3, and a command deferred 3 times
- **WHEN** the 4th delivery arrives
- **THEN** it SHALL be treated as attempt 1 and a write MAY be sent on it

#### Scenario: Delivery bound of a YouTrack comment

- **GIVEN** `youtrack.comment` with `max_attempts` 5, `repeat_max` 3, `defer_max` 3 and `lock_max` 30
- **WHEN** its consumer is created
- **THEN** `MaxDeliver` SHALL be 50, and a delivery that is the 9th after 2 limiter deferrals, 1 lock deferral and 1 reconcile delivery SHALL be attempt 5

### Requirement: RLM-7 — Upstream pauses are shared

When an upstream answers 429, or 503 with a `Retry-After` header, the instance SHALL raise `block_until_ms` of the paused keys to `max(stored, now + hint)`, where hint is the `Retry-After` value (seconds, integer or HTTP date) or, when absent, the EFC-8 backoff delay of the attempt, capped at 1 h, and SHALL set `tokens_milli` to 0, by revision-conditioned update retried under RLM-3. The paused keys SHALL be every key the request used, together with every key in the same `pause_group` (RLM-1) as a paused key. It SHALL set `block_reason` `retry_after` or `http_429`. It SHALL then handle the delivery under PRIM-3 and PRIM-17 (a definite 429 removes `sent.<cmd_id>` by its creating attempt). Every instance's next acquire for those keys SHALL be refused until `block_until_ms`. A pause SHALL never be shortened by an effector write; it ends by time. This change defines no operator verb or ticket command that clears a pause; a 429 is never returned to the caller as a result while the command can still wait within `not_after` and its deferral bounds.

#### Scenario: 429 seen by one instance

- **GIVEN** three instances of the YouTrack effector and instance A receives 429 with `Retry-After: 35` for a comment post
- **WHEN** A handles the answer
- **THEN** `rl.youtrack.write` SHALL get `block_until_ms` = now + 35 s and instances B and C SHALL send no YouTrack write until then

#### Scenario: YouTrack 429 pauses reads too

- **GIVEN** the YouTrack manifest declares `pause_group` `{youtrack.read, youtrack.write}`
- **WHEN** a comment post answers 429 with `Retry-After: 5`
- **THEN** both `rl.youtrack.write` and `rl.youtrack.read` SHALL be paused until now + 5 s

#### Scenario: Retry-After as HTTP date

- **GIVEN** Grafana answers 429 with `Retry-After: Wed, 25 Nov 2026 10:00:30 GMT` at 10:00:00
- **WHEN** the render effector handles it
- **THEN** `block_until_ms` of `grafana.render_panel` SHALL be 10:00:30

### Requirement: RLM-8 — The «мы ждём» waiting signal: when

An effector SHALL publish a waiting signal for a command when, before its upstream call is sent, the expected time until the call can start exceeds the threshold `wait_signal_after`: the command option `opts.wait_signal_after_ms` (EFC-2) when present, otherwise the operation's configured value (effector configuration per operation, 0…60 s, default 2 s; 0 disables): on a deferral (RLM-5), on a hold longer than that threshold, on a `rate_limited` negative acknowledgement whose delay exceeds it, on a `wait_exceeds_deadline` finish (RLM-5), when an upstream pause (RLM-7) is raised for a key the command uses, and when the delivery has waited longer than that threshold for a free local execution slot (PRIM-13). It SHALL publish at most one signal per delivery, at most 4 per command, and after the first only when the expected start is 5 s or more later than `last_expected_start`. `seq` and `last_expected_start` SHALL be taken from `defer.<cmd_id>` (RLM-6): before publishing, the instance SHALL increase `signals` and set `last_expected_start` by a revision-conditioned update, use the new `signals` as `seq`, and publish nothing when that update fails; the effector SHALL check `sent.<cmd_id>` and `done.<cmd_id>` immediately before publishing, and it SHALL NOT publish a signal once `sent.<cmd_id>` exists (even after it was deleted again by a 429 within the same delivery), after `done.<cmd_id>` exists, for a command taken after `not_after`, or for the reconcile grace of PRIM-17. A signal that cannot be published SHALL be logged and SHALL NOT change the handling of the command. Local suppression of a second signal within one delivery SHALL clear when that delivery ends, only if the cache still names that delivery's `NumDelivered`. This cleanup SHALL leave a newer delivery's entry intact and SHALL NOT reset the durable sequence of `RLM-9`.

#### Scenario: Deferral produces one signal

- **GIVEN** a render command whose acquire is refused with wait 9 s and `wait_signal_after` 2 s
- **WHEN** the delivery is deferred
- **THEN** one waiting signal with `seq` 1 SHALL be published before the negative acknowledgement

#### Scenario: No signal for a short hold

- **GIVEN** a hold of 800 ms and `wait_signal_after` 2 s
- **WHEN** the command is sent after the hold
- **THEN** no waiting signal SHALL be published

#### Scenario: Not during reconciliation

- **GIVEN** a write that found `sent.c1` and waits for the reconcile grace
- **WHEN** the delivery is negatively acknowledged with the rest of the grace
- **THEN** no waiting signal SHALL be published

### Requirement: RLM-9 — The «мы ждём» waiting signal: content

A waiting signal SHALL be published on subject `aegis.wait.<caller type>` with message id `wait:<cmd_id>:<seq>` as one JSON object of at most 4 KiB whose frame (`v`, `kind`, `cmd_id`, `corr`, `target`, `op`, `caller`, `seq`, `at`) is owned and defined by EFC-17. This requirement defines only the content members, exactly `reason`, `limiter_keys`, `expected_start`, `wait_ms`, `deferrals`, `queued_ahead`, `rate`, `not_after` and `effect_key`; no content member SHALL repeat or redefine a frame member, and no other member SHALL be added. For the frame, this capability fixes only the effector's derivation of `seq`: 1…4 per command, taken from `defer.<cmd_id>` (RLM-8), so that it strictly increases across deliveries and instances as EFC-17 requires. `effect_key` and `not_after` SHALL be copied from the command (EFC-2). `reason` SHALL be one of `local_limit` (bucket empty), `upstream_pause` (RLM-7 block), `contention` (RLM-3) or `concurrency` (the delivery waited longer than `wait_signal_after` for a free local execution slot of the instance, PRIM-13). `limiter_keys` SHALL list the refusing keys, with any issue part replaced by its key form (never issue text). `expected_start` SHALL be the RFC 3339 UTC millisecond time at which the instance expects to start the upstream call, `wait_ms` that time minus `at`. `deferrals` SHALL be `count` of `defer.<cmd_id>` (RLM-6) after this delivery's deferral. `queued_ahead` SHALL be the number of commands of the same operation pending ahead of this one in the consumer as last observed by the instance (at most 5 s old), or null when unknown. `rate` SHALL be `{"per_second":<number>,"burst":<int>}` of the strictest refusing key. An `expected_start` later than `not_after` tells the caller that the command will end `expired` (RLM-5); a wait beyond the caller's slot deadline ends as `expired` through `not_after ≤ deadline` (EFR-25).

A waiting signal SHALL NOT be a result: it SHALL NOT be recorded in `done.<cmd_id>`, SHALL NOT finish or close the caller's slot, SHALL NOT move the slot deadline or the command's `not_after`, and a result for the same command SHALL still follow. It SHALL NOT be published once `sent.<cmd_id>` exists (RLM-8).

#### Scenario: Content of a deferral signal

- **GIVEN** a `youtrack.comment` command `c7` deferred because `rl.youtrack.write` is paused for 35 s, with 4 commands of the operation pending ahead
- **WHEN** the signal is published
- **THEN** it SHALL be published on `aegis.wait.<caller type>` with message id `wait:c7:1` and carry `kind` `waiting`, `cmd_id` `c7`, `reason` `upstream_pause`, `limiter_keys` `["youtrack.write"]`, `wait_ms` about 35000, `queued_ahead` 4, `deferrals` 1 and `seq` 1, and no field named `retry_at` or `queue_depth`

#### Scenario: Signal does not touch the deadline

- **GIVEN** a caller slot with deadline 10:05:00 and a command with `not_after` 10:05:00
- **WHEN** a waiting signal with `expected_start` 10:06:00 is published
- **THEN** the signal SHALL carry `not_after` 10:05:00 unchanged, no effector SHALL extend `not_after`, and the command SHALL finish `expired` with code `wait_exceeds_deadline`

### Requirement: RLM-10 — Degraded mode without the shared store

When an acquire or penalty write cannot reach `aegis_rate` (timeout 500 ms, connection or JetStream unavailable), the instance SHALL use a local bucket per key with rate `rate / N` and burst `max(1, floor(burst / N))`, and for a key with `burst < N` burst 1, where N is the number of live registry entries of the effector's target as derived by this instance from its registry view (REG-5; no effector writes an instance count) if that view was refreshed at most 60 s ago, and otherwise the manifest's top-level `replicas_max` (RLM-1, default 3). The local bucket SHALL start from the tokens of the last shared record this instance read for the key, refilled to now and scaled by 1/N, or empty when it has read none; it SHALL keep every upstream pause it learned locally, SHALL set the metric `aegis_rate_degraded{key}` to 1 and log `rate_degraded` once per key and minute. It SHALL return to the shared record only after 3 consecutive successful reads of `aegis_rate`, without merging local state into it, and a later fall-back to degraded mode SHALL start from the last shared record again, never from a full bucket. In degraded mode commands SHALL be handled under RLM-5 and RLM-7 as usual; the waiting signal SHALL still be emitted.

#### Scenario: KV unavailable

- **GIVEN** three live YouTrack effector instances and `aegis_rate` times out
- **WHEN** instance A handles writes
- **THEN** A SHALL limit `youtrack.write` to rate 2/3 per second and burst 1 locally, `youtrack.read` to rate 5/3 and burst 3, report `aegis_rate_degraded` 1, and still publish waiting signals

### Requirement: RLM-11 — Limiter observability

Each instance SHALL expose per limiter key the counters of granted tokens (`aegis_limiter_tokens_granted_total`), refusals by reason (`aegis_limiter_refusals_total`), holds (`aegis_limiter_holds_total`), deferrals (`aegis_limiter_deferrals_total`), CAS conflicts (`aegis_limiter_cas_conflicts_total`), upstream pauses raised (`aegis_limiter_pauses_total`) and waiting signals published (`aegis_limiter_waiting_signals_total`), and the gauges `aegis_limiter_block_until_seconds{key}` and `aegis_limiter_clock_skew_seconds`, with the types and labels of OBS-10, OBS-11 and OBS-12. Log records SHALL carry the limiter key and SHALL NOT carry comment text, issue text or tokens. The golden-signal view (limiter wait and bucket fill as saturation) are owned by the observability capability (OBS-*).

#### Scenario: Pause visible

- **GIVEN** an upstream pause of 35 s was raised for `youtrack.write`
- **WHEN** metrics are scraped
- **THEN** `aegis_limiter_pauses_total{key="youtrack.write"}` SHALL have increased by one and `aegis_limiter_block_until_seconds{key="youtrack.write"}` SHALL show the end of the pause

### Requirement: RLM-12 — Store inventory of the limiter and effector records

The limiter and the effectors of this change SHALL use only the following buckets and key prefixes, which SHALL be listed in IF-14 with these TTLs; no other key SHALL be written by an effector:

| Bucket | Prefix | Writer | Content | TTL |
|---|---|---|---|---|
| `aegis_rate` (new; history 1, replicas per STR-4) | `rl.<limiter key>` | effectors (RLM-2, RLM-7) | bucket record | bucket TTL 24 h, which IF-14 SHALL carry for `aegis_rate` (an absent key is a full bucket with no block; a block is at most 1 h, RLM-7, so expiry never ends a pause early) |
| `aegis_effects` | `done.<cmd_id>`, `sent.<cmd_id>` | effectors (EFC-6, PRIM-17) | as EFC-6; `sent` carries `send_seq` | bucket TTL 7 d |
| `aegis_effects` | `defer.<cmd_id>` | effectors (RLM-6) | deferral counts, signal state, reservations | bucket TTL 7 d; deleted after `done.<cmd_id>` |
| `aegis_effects` | `mark.<…>` | YouTrack effector (YTE-7) | create intent of a marker | bucket TTL 7 d |
| `aegis_effects` | `pre.<cmd_id>` | YouTrack effector (YTE-9, YTE-18) | pre-read field values | bucket TTL 7 d; deleted after `done.<cmd_id>` |
| `aegis_effects` | `bridge.<cmd_id>.<n>` | module hosts, exhausted-delivery bridge (SCH-6) | republication mark of a sent write | bucket TTL 7 d |
| `aegis_effects` | `cancel.<cmd_id>` | effect runtime on slot cancel (EFR-18), read by effectors (PRIM-17) | cancel mark | bucket TTL 7 d |
| `aegis_locks` | `yt.<issue>`, `ytc.<sha256(marker)[0:40]>` | YouTrack effector (YTE-12) | lock holder, `cmd_id`, renewal time | bucket TTL 60 s; renewed every 10 s |

Each new bucket SHALL have a `max_bytes` bound set in IF-14. The `aegis_rate` key count is bounded by the configured keys: one per fixed key and one per configured issue scope in use within 24 h.

#### Scenario: Unlisted prefix

- **GIVEN** an effector build that writes `aegis_effects` key `tmp.c1`
- **WHEN** its change is reviewed against this requirement
- **THEN** the write SHALL be rejected as outside the inventory until the prefix is added here and in IF-14
