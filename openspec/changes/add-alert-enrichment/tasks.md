# Tasks

## 1. Runtime: storage, outbox, ticket events
- [ ] 1.1 `store.Store`: `Update(key, value, rev)`, `Delete(key, rev)`, revision on read, `ErrRevision` (STR-1…STR-3).
- [ ] 1.2 Ensure runtime buckets and Object Store at startup (IF-14).
- [ ] 1.3 `emit` step with `created_at` and label bounding (PRC-9, PRC-14, OBX-1).
- [ ] 1.4 `ticket.yaml` creation-branch emit (YT-6, TEV-1…TEV-4) and poll-branch emit (RV-18, RV-21, TEV-5); `closure.yaml` guarded emit before the link write (RV-10, RV-11, TEV-6); ready marking and flush (PRC-10, OBX-4).
- [ ] 1.5 Outbox relay: watch, guard, orphan, post-commit flush, sweep, retention, records (OBX-1…OBX-8).
- [ ] 1.6 Merged configuration keys and validation; startup and stop order; terminal failure of relay/scheduler/bridge (IF-15, IF-18, IF-21, IF-22); consumer changes (IF-8, IF-9, IF-11…IF-13).

## 2. Runtime: processes and scheduler
- [ ] 2.1 Process file kind, entry points, targets, helper rule (EFR-1, EFR-2, EFR-15; PRC-1…PRC-3).
- [ ] 2.2 Process CEL environment, helpers, limits (PRC-7, PRC-23…PRC-25).
- [ ] 2.3 Settings load, validation, disable-not-stop (EFR-22).
- [ ] 2.4 Record, CAS, pending, slots, ids, matching, dedup, cancellation, limits, record cap (EFR-3…EFR-20, EFR-23, EFR-24), incl. transition `note` (EFR-4, EFR-20).
- [ ] 2.5 Open-lifetime root: optional `close_on`, idle timer 1 h…6 d default 6 d re-armed on every start/signal transition (EFR-21).
- [ ] 2.6 Timers, leader lease, advisory bridge (SCH-1…SCH-8).
- [ ] 2.7 Loopback effector `test.echo`; end-to-end tests incl. fan-in and re-arm above the caller.

## 3. Runtime: effector framework
- [ ] 3.1 Envelope codec, error classes and codes, 401/429 rules (EFC-1…EFC-4, EFC-13).
- [ ] 3.2 Effector consumer with `MaxDeliver = max_attempts + 2`, `done`/`sent` records, grace always honoured, creator-only `sent` delete after definite rejection, reconciliation after `not_after` (EFC-5…EFC-8, EFC-10).
- [ ] 3.3 Dead letters, duplicate commands, blobs, outcome records (EFC-7, EFC-9, EFC-11, EFC-12, EFC-14).
- [ ] 3.4 Startup registration hook for settings-derived tables (EFC-15).

## 4. Effector primitives
- [ ] 4.1 Bounded HTTP reader, read/output caps, call bounds and concurrency (PRIM-12, PRIM-13).
- [ ] 4.2 Token sources and 401 handling; YouTrack shared token source (PRIM-19, PRIM-22, YT-18).
- [ ] 4.3 Grafana GET allowlist, `grafana.search`, `grafana.dashboard`, `grafana.render_panel` (PRIM-5, PRIM-7…PRIM-9).
- [ ] 4.4 Template grammar and registration; `metrics.query`, `metrics.query_range`, `logs.query_range`, `alerts.snapshot` (PRIM-6, PRIM-10, PRIM-11, PRIM-24).
- [ ] 4.5 YouTrack list operations, deduplicated attach and comment, `sent` marker and reconciliation (PRIM-14…PRIM-17).
- [ ] 4.6 Operation set, envelopes, codes, data outcomes (PRIM-1…PRIM-4); secret-safe records (PRIM-18, IF-20).
- [ ] 4.7 Preflight with derived datasource kind and empty-result logs probe (PRIM-20).

## 5. Grafana library
- [ ] 5.1 Settings model, item model, ranges, window kinds, profile expansion before registration, template registration (GRL-17…GRL-19, GRL-26, GRL-27, GRL-29).
- [ ] 5.2 Module `layer`/`calls` check in CI and the settings validator (GRL-1, GRL-2).
- [ ] 5.3 Low-level modules `panel_resolve`, `panel_render_attach`, `query_run_summarize`, `alerts_query`, `ticket_comment_once` (GRL-8…GRL-12, GRL-14, GRL-22).
- [ ] 5.4 High-level modules `context_alert`, `compare_past_period`, `snapshot_active_alerts`, `ticket_note` (GRL-3…GRL-7, GRL-12, GRL-13, GRL-25, GRL-28).
- [ ] 5.5 Security, links, tolerance, other callers (GRL-15, GRL-16, GRL-20, GRL-23).
- [ ] 5.6 Shipped settings with the 47-row ledger; CI check that the ledger equals the ITI-A-448 child list (GRL-21).

## 6. Enrichment process
- [ ] 6.1 Settings validation, load checks, disable switch (ENR-23, ENR-24, ENR-29).
- [ ] 6.2 Root `enrich`: triggers, profiles, scope, first firing, repeats, interval, cap (ENR-1…ENR-9, ENR-11).
- [ ] 6.3 Closure without `close_on` (`on_closed: finish | abandon`), 6 d idle backstop, root status (ENR-12, ENR-21, ENR-25).
- [ ] 6.4 Plans, windows, names, markers, degrade, deadlines, stale results, layering, several series, transient items (ENR-13…ENR-20, ENR-26…ENR-28).
- [ ] 6.5 Decision `note` on every transition (ENR-22).
- [ ] 6.6 Tests: redelivery, duplicate results, uncertain attach/comment, cap, renderer unavailable, repeat before created, closure while running, idle expiry, forged markers, invalid settings disable only `enrich`.

## 7. Pilot
- [ ] 7.1 Deploy dark with `enabled: false`.
- [ ] 7.2 Pilot 1 `cb-rt-order-exec-latency` text-only (`render.mode: disabled`), then with images once the renderer is confirmed.
- [ ] 7.3 Observe two weeks: suppressed counts, failures, comment noise; then pilot 2 `cb-gw-lp-disconnects`; then the remaining families.

## 8. Probes and archive
- [ ] 8.1 Read-only probes before the pilot and acceptance probes before enabling each profile (GRL-24).
- [ ] 8.2 Owner items answered or defaults accepted (renderer, YouTrack write rights, non-cluster-scoped images, repeat numbers, v1 identity).
- [ ] 8.3 On archive update `openspec/project.md` with the new families and capabilities (withdrawn `ENR-10`, `PRIM-21`, `PRIM-23` not reused) and add traceability rows in `docs/v1/traceability.md`.
