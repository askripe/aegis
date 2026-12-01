# aegis v2 runbook

## 1. Process roles and readiness

For a supported v2.0.0 deployment, follow the [clean installation profile](clean-install.md) on isolated, empty JetStream resources. Run `provision`, then start effectors, normal hosts and ingress. Verify the durables and that the required registered types are fetching before connecting hook sources. The retained v1 inventory, takeover, replay and rollback procedures describe the historical migration path and are outside the v2.0.0 installation contract.

aegis runs one binary in the separate `ingress`, `host`, and `effector:<target>` roles. A development instance may combine roles with `--roles`; production uses separate Deployments. Ingress accepts hooks but reads or writes no KV bucket and makes no external call. Hosts run the ingest stage and process modules, make no domain upstream calls, and use NATS for domain traffic. Optional OTLP export is telemetry-only and is disabled in the shipped configuration. Only effectors call YouTrack or Grafana.

Before the first ingress starts, run `aegis provision` with the host configuration. It checks the stores and creates the stage and applicable process consumers. On a clean installation, normal hosts create the required consumers skipped by `provision`, including `proc-link` and `proc-ticket` when enabled. The platform NATS component owns all store settings. Ingress is ready only after its stream and `stage-ingest` checks and after its listener opens. A host is ready only after its registry watch has delivered the initial view (also when that happens after `registry.load_grace`), its registrations, its non-blocked consumers fetching and its heartbeats; it then publishes `aegis.host.started` once. Until the view arrives the host starts and blocks its types as usual but `/readyz` answers 503. A consumer is fetching when the server holds its first pull within 5 s; at startup a miss fails the start (exit 1). For a type that becomes startable while the host runs, a miss is logged WARN `process start deferred` with `type`, `consumer` and `error`; the host stays ready and retries at the next registry update (about once a second). Repeated records of that kind usually mean the host's registry heartbeat is stale (REG-5). A process type that declares registrations (EFC-15) publishes its `mod.<type>.<instance>` entry and creates its consumer only after a live effector of the current version reports them accepted; a rejection, at load or in such a report, disables the type on that host like rejected settings (EFR-22): ERROR `process settings rejected`, `settings_rejected` in `/v1/registry`, dependents blocked `target_disabled`, until the host restarts. An effector creates its consumers before publishing its manifest and heartbeat.

```sh
aegis --config /etc/aegis/aegis.yaml provision
```

A type blocked by an unknown or unavailable target does not block the host or other types. Start and register the effector first, then roll hosts that call it. Change process definitions and settings by a one-instance-at-a-time rolling host restart; there is no hot reload.

### Alert fan-out recovery

`stage-ingest` retains one journal key per alert index in the data bucket. Budget data-bucket capacity for `ingest.` entries, which have no automatic expiry. Both the event stream and data bucket require limits retention and `DiscardNew`. For the event stream, also use leader reads and leave per-subject eviction, per-message TTL, rollup and subject transforms disabled. Host NATS credentials need permission to read an event-stream message by sequence and to read and update `ingest.` keys. An expired hook record can be reconstructed under the same key from a still-retained hook. The journal then suppresses repeat alert publications.

An `alert publish failed` log with `fan-out position ... unavailable` or `fan-out journal and stream disagree` means the hook is still awaiting acknowledgement. Check the stage, record and index in the log against `ingest.<consumer>.<record-key>.<alert-index>` and the stream position. Preserve both stores. For stream purge, deletion, recreation or backup recovery, quiesce stage writers and reconcile the stream and journal together before resuming. Keep the journal entries for as long as a hook can be replayed or a publisher can still hold an outstanding attempt. A stream populated by an older stage can have published alerts without journal entries. Before using this protocol on such a stream, drain or verify those deliveries under a separate upgrade procedure.

The query templates of `enrich` are registered from its settings by the `registrations` member of `procedures/processes/enrich.yaml` (EFC-15, owner answer E-50): one entry per target, each a CEL expression over the validated settings and the imported `grafana` variables module, so adding, removing or changing a query item in `settings/enrichment.yaml` needs no edit of the definition and takes effect at the next rolling host restart. The definition is generated by `internal/modules/enrich/gen_definition.py`; it always declares the targets `metrics` and `logs` (owner answer E-66 to F-1031), and a target whose entries are empty (today `logs`, while the settings have no `logs_range` item) writes no `reg.<target>.enrich` record and does not hold the start, so a settings change that introduces a query kind needs no regeneration. A registration entries expression that fails at load disables `enrich` on that host with ERROR `process settings rejected` and a `registrations:` reason, like rejected settings. `procedures/processes/enrich.yaml` is generated by `internal/modules/enrich/gen_definition.py` and equals its output byte for byte: the Go test `internal/modules/enrich.TestEnrichDefinitionMatchesGenerator` checks it wherever `python3` is on PATH and is skipped without it; make a change in `gen_definition.py` and regenerate the definition with it, never edit `enrich.yaml` by hand (owner answer E-80 to blocker F-1219, option (a) of D-243, P-163).

Check `GET /readyz` and `GET /livez` on `admin.listen`. Metrics are available only at `GET /metrics` on that listener. The ingress hook listener does not expose metrics.

On SIGTERM a host stops fetching at once and lets the handlers of already fetched deliveries finish within `host.drain` (25 s); only then it flushes pending work, releases its leases and deletes its registry key, all three within 5 s after the drain (owner answer E-73 to blocker F-1127, P-156), and the process closes its NATS connections only after they are done; the worst case, 30 s (35 s with the trace flush of up to 5 s that follows), is within the `terminationGracePeriodSeconds` (45 s) of the host Deployment. A handler still running when `host.drain` ends is cancelled; its delivery is redelivered after the consumer's AckWait (30 s for process consumers) and is not logged as a handler failure. An ingress keeps serving for `ingress.drain` after it reports unready and then waits up to the publication deadline (5 s) for in-flight publications before it closes NATS.

On SIGTERM an effector process stops fetching at once and gives in-flight attempts up to the largest `limits.attempt_timeout` of its operations, within the stop drain (25 s for an effector-only process). If the drain ends first, the attempts are cancelled and still get up to 10 s (the processor settlement grace) to negatively acknowledge their deliveries, and the deregistration (deleting the registry key) gets up to another 10 s, before the process closes its NATS connection; the trace flush of up to 5 s follows. The worst case, 25 + 10 + 10 + 5 = 50 s, is within the `terminationGracePeriodSeconds` (55 s) of the YouTrack and Grafana-family effector Deployments (owner answer E-73 to blocker F-1125, P-155).

The dry-run effector (`deploy/shadow/`, role `effector:dryrun`) has no settlement grace and no registry key: on SIGTERM it stops consuming at once; the stop drain (25 s) bounds its admin HTTP shutdown and the trace flush of up to 5 s follows, within its `terminationGracePeriodSeconds` (30 s).

When the stop drain of a process ends while one of its roles is still finishing its post-drain work (an effector settling cancelled attempts and deleting its registry key, a host flushing, releasing leases and deleting its registry key), the process logs INFO `roles settling after the drain` (no attributes) once and waits for those roles before it closes its NATS connections and logs `stopped` (owner answer E-73 to blocker F-1133, P-157). The record does not appear when every role returned within the drain.

## 2. Inventory

This section covers historical v1 migration procedures. A clean v2.0.0 install uses the bootstrap in section 1.

Run the read-only inventory before cutover and rollback:

```sh
aegis --config /etc/aegis/aegis.yaml migrate inventory
```

The JSON report contains links by state, open links without tickets, missing or inconsistent ticket indexes, multi-link indexes, v2 processes with armed slots, and consumer ack floors and pending counts. `index_without_link`, `index_ticket_mismatch`, and the other inconsistency lists are a baseline for reconciliation; they do not by themselves block cutover. Inventory writes nothing to NATS.

### Cutover takeover consumers (MIG-6, tasks 16.2)

At cutover, stop v1 first, then create the takeover consumers with the host configuration, then start the hosts in production mode, and only then let the three-replica ingress take the Service:

```sh
aegis --config /etc/aegis/aegis.yaml migrate takeover
```

The command reads the ack floor F of the stopped v1 durables `linking` and `ticket` and creates `proc-link` and `proc-ticket` with delivery starting at F + 1. This sets the delivery position. The test verifies redelivery safety with a native v2 alert. Check historical v1 payload compatibility separately before using this path. Its JSON report names, per consumer, the v1 durable, the F it read and the start sequence. It fails, naming the consumer, when a v1 durable is missing or a takeover consumer already exists, and then creates nothing. A host never changes the deliver policy or start sequence of an existing process consumer. For a v1 takeover, start the normal host after this command. Starting it sooner creates `proc-link` with deliver-new and misses messages after F.

v2 closure has no consumer on the v1 subject `aegis.youtrack`. With v1 stopped, first verify that the unconsumed messages carry the original issue-change time as an integer `changed_at`. Closure rejects a message without that field. Review older input separately under [MIG-6](../../openspec/specs/migration/spec.md#requirement-mig-6--consumer-cutover) before replaying it. With validated input, use the host configuration:

```sh
aegis --config /etc/aegis/aegis.yaml migrate replay-closure
```

The command republishes every `aegis.youtrack` message above the ack floor of the v1 durable `closure` as a state hook on `aegis.in.youtrack.state` with message id `yts-req:v1seq:<v1 stream sequence>`, so a repeated run is deduplicated within the stream duplicate window, and prints one JSON summary on stdout. It is a cutover tool only; rollback (section 8) does not use it, because v1 does not read `aegis.in.youtrack.state`.

## 3. Reconciliation and repair

Use `/aegis check` (or `/aegis check <scope>`) for a report covering all five categories: `sent_no_done`, `link_no_ticket`, `marked_no_link`, `state_mismatch`, and `ticket_unbound`. A successfully stored report lives in `aegis_blobs` for seven days.

The requested object names are `reconcile/<h>.json` and `reconcile/<h>.repairs.json`, where `<h>` is the full lowercase hexadecimal SHA-256 of the original run ID. When looking up a report in `aegis_blobs`, prefix the name from the summary with `reconcile/`, the caller namespace used by `objects.put`. The report payload and `rcn:<run>` audit identity keep the original run ID. [RCN-6](../../openspec/specs/reconciliation/spec.md) · [REG-14](../../openspec/specs/registry/spec.md)

Use the explicit repair form:

```text
/aegis check --force
```

The caller must be in the `check` allowlist. Forced reconciliation repairs every category through the owning module or effector. It does not repeat an external write itself: `sent_no_done` sends a recheck to the effector; create repairs reuse the original marker; state mismatches use the synthetic-resolution path; and `ticket_unbound` uses the first suitable listed link in index order. An unfinished group step is a `state_mismatch`. A `partial_write` is reported but YouTrack writes are not undone. There is no `repair_enabled` setting.

A `force` run waits for confirmed storage of the initial report and publication of `aegis.reconcile.report` before repairing anything. If the put fails definitively or the retry budget expires, the run queues the audit event, skips repairs, and states that the report was not stored in any configured summary or requested reply. The audit event alone gives no confirmation that the object is available. If only the repairs report fails, the summary and reply retain the repair counts and state that the repairs object was not stored.

A sink failure makes the result `partial: true`. Check `sink_failure` (`slot`, `class`, `code`) in `reconcile finished`, the result and the gate-finished signal. When both comments are outstanding, the run waits for both and retains the first failure. After `max_run`, a configured summary or requested reply gets its initial send with the effector's own retries. A run's calls after `max_run` end within 25 min, so its finished signal reaches the gate before `run_watch`. A run that fails to finish frees its scope `max_run` + 30 min after it was accepted.

Fact collection stops early at 512 KiB of collected facts, after 400 page and record reads, or at `max_run`. Such a report is `partial: true` and names where collection stopped: the report, the result and the summary carry `stopped` with `at` (the collection step, for example `scan_done`) and `reason`, and the summary ends with `collection stopped at <step> (<reason>)`. The reason is `collection_budget` or `max_run` for the budgets (an expired page whose one retry the work budget or `max_run` no longer allows included), `read_failed` after a read that failed or expired twice, and `yt_limit` when `max_yt_calls` ends the collection; every one of these reports is `partial: true`. `stopped` is null only on a complete collection. Categories read after that step show 0 because they were not read, not because they are clean; a stop or a read failure before the end of the `done.` scan lists no `sent_no_done` findings. A declined request is logged as `reconcile declined` with the request's scope, or `__bad_scope__` when the scope itself was malformed.

An operator request uses the `aegis.reconcile.request` message with `scope`, `mode`, `by`, and `request_id`. Cron and host-start checks are report-only.

## 4. Clear a rate-limit pause

A 429 pause is shared through `aegis_rate` and normally ends by time. No command verb resets it. After confirming that the upstream has recovered, inspect and delete the relevant `rl.<key>`:

```sh
nats kv get aegis_rate rl.youtrack.write
nats kv del aegis_rate rl.youtrack.write -f
```

If the pause has a `pause_group`, delete every paused key of that group, for example `rl.youtrack.read` as well as `rl.youtrack.write`. An absent key is a full bucket. Deleting a KV key triggers no work by itself; the next delivery observes it. A still-failing upstream raises the pause again. While the limiter store is unavailable, effectors use their degraded local `rate / N` share and continue waiting signals.

## 5. Recreate after creation failure

Use `/aegis recreate` only when the caller is in its allowlist. The verb is the manual `retry_create` path for a ticket in `failed`, or in `creating` without an armed create slot. It always re-arms `create_issue` with the **same marker**. The YouTrack effector therefore searches the exact `Aegis ID: <token>` query first and reuses an issue already created.

Use the same lever after `failed permanent write_not_confirmed`. Do not issue an independent create with a new marker. The effector owns reconciliation and the single final outcome; callers do not search or repeat YouTrack writes themselves. A create gate refusal `create_gate_closed` means that the `Aegis ID` field is not attached in every configured project; correct that precondition before retrying.

## 6. Resume a halted process type

Three consecutive group-operation failures by default halt the owning process type in `aegis_catalog` under `halt.<type>`. The threshold is the host configuration key `runtime.group.halt_after` (integer, default 3, range 1-20, EFR-29) and the per-step wait of a group operation is `runtime.group.step_wait` (Go duration, default `10m`, range `1m`-`60m`, EFR-28); a value outside its range fails host startup naming the key, and the shipped `deploy/` manifests do not set them, so the defaults apply. This is not a host failure: ingress, linking, ticketing, and other process types continue. Inspect `aegis_module_halted{type}` and the group compensation logs.

After fixing the cause, run:

```sh
aegis --config /etc/aegis/aegis.yaml module resume <type>
```

For example, use `aegis module resume closure` or `aegis module resume command`. Resume clears the type's halt and requests a `force` reconciliation of scope `all`. Reconciliation reports unresolved leftover steps and repairs resolved-ticket/link mismatches. Compensation that could not undo every item ends `compensation_failed`; written YouTrack items listed in `not_undone` remain for inspection.

## 7. Close and relink

`/aegis close` closes every current link of the ticket as one all-or-nothing runtime group operation, performs the `Done` write as the final step before commit, and emits the command resolution. `/aegis relink <ticket>` moves every current link, then writes the `duplicates` link and `Duplicate` state before commit. A failure compensates completed link steps in reverse order. Closed events stay held until commit.

Unknown verbs, malformed arguments, and denied authors deliberately produce no YouTrack reply. Inspect the command log and `aegis_operator_commands_total`. An edited comment never executes again; submit a new comment.

## 8. Rollback inside the seven-day window

Rollback is available for seven days after the controlled run ends. Cleanup and membership compaction must not have begun. Once cleanup starts, rollback is not offered. Do not start cleanup or membership compaction before seven days have passed since the controlled run ended (rollout task 18.1); the refusal is an operator rule of the rollout procedure, not a code gate.

1. Run `aegis migrate inventory` and save its JSON report. Review armed v2 slots (abandoned work): `armed_slots` lists process records with an armed slot both in `aegis_proc` (`proc.<type>.<pid>`) and at the record locations of the data bucket (`tkr.<H>.<E>` for tickets, `link.<H>` for links), so started ticket creations, polls and comments appear there. Review also multi-link indexes, unticketed links, inconsistencies, and consumer ack floors.
2. Switch the Service back to the v1 Deployment, then stop v2 hosts and ingress. Stop v2 effectors after their accepted work is accounted for.
3. Restart v1 with its consumers starting after the v2 consumers' ack floor on shared subjects. Because v2 preserves the v1 key names and value fields, v1 reads link, membership, and ticket-index data in place.
4. Replay the work v2 leaves unconsumed. Run each command with the host configuration, the global flags before the subcommand and the command-local flag after it:

   ```sh
   aegis --config /etc/aegis/aegis.yaml migrate replay-hooks --v1-url http://aegis-v1.aegis.svc:8080
   aegis --config /etc/aegis/aegis.yaml migrate replay-links
   ```

   `replay-hooks` reads every `aegis.in.>` message above the ack floor of its v2 consumer and POSTs the hook body to the v1 HTTP route of its source (`/v1/alertmanager`, `/v1/youtrack`, `/v1/youtrack/comment`) under the `--v1-url` base URL; it acknowledges nothing, and each command prints one JSON summary on stdout. `replay-links` publishes one `aegis.link` event for every open link without a ticket, so the v1 ticket procedure creates its ticket. The fixed message ids (`replay-link:<H>:<episode>`) make repeated `replay-links` runs safe within the stream duplicate window.
5. Reconcile remaining differences. For an index containing several links, v1 uses only its legacy first `link` member during reverse closure; close the other links by hand or let their own ticket resolution close them. A group operation left mid-step is not resumed by v1.

Do not copy or rewrite the data buckets during rollback. NATS backup and restore belong to the platform component SRE-1258, not to this runbook or an aegis command.

## 9. Signals, storage, and observability

A KV, registry, or Object Store write never starts a transition. Processing starts only from a stream message, a declared signal, or a scheduler timer. Do not rely on a registry heartbeat or a direct KV edit to trigger repair; publish the declared request or use the documented command.

The `AEGIS` stream uses discard-new. A full stream makes ingress answer 503 so the sender retries. Above 70% utilization, inspect `aegis_store_bytes`, `aegis_store_max_bytes`, `aegis_consumer_pending`, and the stage/process backlogs. Change stream or bucket settings only in the platform values. A role-created data bucket has a 1 min subject delete-marker TTL; the per-key TTL of `member.*` keys relies on it. The membership TTL itself is read from the `nats.member_ttl` configuration key (a Go duration string, default `2880h` = 120 d, range `720h`-`8760h` = 30-365 d; a value outside the range fails startup, STR-8) and applied to every `member.*` and `memberc.*` write (STR-8); the shipped `deploy/` manifests do not set it, the platform values own it. Set `nats.duplicate_window` in the platform values to the `ingress.dedup_window` fixed by the Alertmanager route-interval gate (`ING-12`); an ingress start fails naming both values while the two differ.

The storm objective is five minutes. `AegisQueueWaitP99AboveObjective` and `AegisHookFinalP99AboveObjective` fire as soon as their rolling five-minute p99 recording is strictly above 300 seconds; there is no additional five-minute `for` delay. The Grafana dashboard `Aegis v2 storm backlog and hook latency` (`deploy/dashboard.json`, UID `aegis-v2-storm`) has repeatable per-consumer pending, queue-wait, and hook-age panels, including the built-in `eff-store-get`, `eff-store-scan`, and `eff-objects-put` consumers, plus hook-final, logical stream-capacity, and dead-letter panels. During backlog, compare `aegis:consumer_pending:max`, `aegis:consumer_ack_pending:max`, and the p99 panels by consumer; do not sum gauges from several hosts. All hook-path messages carry W3C `traceparent` and optional `tracestate`; a failing trace exporter drops spans without blocking work. aegis does not expose NATS server metrics; those also belong to SRE-1258.

For `AegisStreamCapacityAbove70Percent`, compare `aegis_store_bytes{store="stream"}` with `aegis_store_max_bytes{store="stream"}` and inspect ingest and process backlogs. These are aegis-observed logical stream values, not physical NATS disk metrics. Change stream or bucket settings only in the platform values; do not edit a Deployment or ConfigMap to set store limits, TTLs, replication, history, discard policy, or duplicate windows. For `AegisDeadLettersObserved`, inspect the named family and unit, the `aegis.dlq.>` subject, and effect records. Dead letters have no consumer in this change; preserve their payload confidentiality during inspection.

Dead letters on `aegis.dlq.>` require operator inspection. They have no consumer in this change. Logs, commands, results, spans, and effect records must never contain tokens, request bodies, comment text, image bytes, or secret file contents.

During a NATS outage each core-target consumer of a host (`eff-store-get`, `eff-store-scan`, `eff-objects-put`) logs WARN `core consumer pull failed` on the first failure, then only when the error text changes or once per 60 s, and retries every 100 ms; deletion of such a consumer or its stream ends the host with exit 1. An unknown target of a process type is logged once as ERROR `process blocked` with `reason`; a target that becomes unavailable is logged once per state change as WARN `target unavailable`.

## 10. Deployment inventory and configuration rollout

The `deploy/` kustomization installs these role resources, all using image `aegis:v2`, admin port `8081`, and Secret-backed `NATS_PASSWORD`:

| Deployment | Replicas | Role argument | ConfigMap | Hook/auth files |
|---|---:|---|---|---|
| `aegis-ingress` | 3 | `--roles=ingress` | `aegis-ingress-config` | `/etc/aegis/auth/alertmanager`, `/etc/aegis/auth/youtrack-hook` |
| `aegis-host` | 2 | `--roles=host` | `aegis-host-config` | none |
| `aegis-effector-youtrack` | 1 | `--roles=effector:youtrack` | `aegis-effector-youtrack-config` | `/etc/aegis/auth/youtrack-token` |
| `aegis-effector-grafana` | 1 | `--roles=effector:grafana` | `aegis-effector-grafana-config` | `/etc/aegis/auth/grafana-token` |
| `aegis-effector-metrics` | 1 | `--roles=effector:metrics` | `aegis-effector-metrics-config` | `/etc/aegis/auth/grafana-token` |
| `aegis-effector-logs` | 1 | `--roles=effector:logs` | `aegis-effector-logs-config` | `/etc/aegis/auth/grafana-token` |
| `aegis-effector-alerts` | 1 | `--roles=effector:alerts` | `aegis-effector-alerts-config` | `/etc/aegis/auth/grafana-token` |

The `grafana`, `metrics`, `logs`, and `alerts` roles are separate single-target Deployments even though they share one Grafana upstream. The `metrics` role serves `query` and `query_range`, `logs` serves `query_range`, and `alerts` serves `snapshot`; the host's wildcard type list needs all of them, not only the `grafana` role. Their `grafana.base_url` is the placeholder `https://grafana.example`, matching `links.grafana_base` in `procedures/settings/enrichment.yaml`. The real Grafana host and the datasource uids are installation values (owner decision E-35, F-325; host copy E-41) set in three places that must stay equal: `grafana.base_url` and `grafana.datasources.<alias>.uid` of the four effector ConfigMaps; the same keys in `aegis-host-config`, the host copy against which the host checks the enrich settings (a host whose copy differs rejects them with `links.grafana_base: scheme and host differ from grafana.base_url` and skips the `enrich` type while it stays ready); and `links.grafana_base` in `procedures/settings/enrichment.yaml` of the procedures tree the host image carries at `/etc/aegis/procedures` (the shipped Deployment mounts no procedures tree: rebuild the image, or mount the file under `procedures.dir`). Then roll the hosts (step 2 below). Every one configures the `vm` and `loki` datasource aliases used by the registered enrichment operations.

`youtrack.allowed_states` and `youtrack.allowed_link_types` of `aegis-host-config` are the host copy of the lists of the YouTrack effector configuration (`aegis-effector-youtrack-config`, E-35). Change them together with the effector lists and with `close.state`, `relink.state` and `relink.link_type` of `procedures/settings/commands.yaml`, then roll the hosts. A mismatch blocks the command type at host load (ERROR `process settings rejected`, the host stays ready) and makes `aegis module resume` fail.

The live check of a variables module (`procedures/variables/`, E-40) is the one-shot subcommand `aegis variables check <procedures dir>`, run with the Grafana effector configuration (its `grafana.base_url`, token file and datasource aliases). It loads the modules with the load-time validation, asks Grafana read-only (GET only, redirects refused) about every dashboard (uid, title and path), every panel (a render) and every Explore query, prints one JSON object on stdout with one result per entry and the `failed` and `not_checked` counts, and exits 1 when any entry failed or was not checked. Each Grafana request has the effector's call bound (PRIM-13) of the operation it mirrors (owner answer E-71 to F-1153): 10 s for a dashboard read, 25 s for a panel render, 10 s for a Prometheus Explore query and 15 s for a Loki Explore query; the whole command shares the 60 s limit of every subcommand, and an entry not reached within it is printed with `"checked": false` and the error `not checked: deadline` (owner answer E-71 to blocker F-1057, option (a) of D-211, P-144) — it is not a Grafana failure: rerun the check, or run it on a procedures directory that holds fewer modules, to reach it. The load fails when two variables modules give one additional datasource alias different uids (`variables modules <a> and <b> give datasource <alias> different uids`, owner answer E-71 to blocker F-1063, option (a) of D-214, P-148); aegis then does not start until one of the modules is corrected. It writes nothing and restarts nothing. Run it after editing a module and before the host rolling update, where the `aegis-effector-grafana-config` configuration and its token file are available, for example in an `aegis-effector-grafana` pod of the image that carries the edited module:

```sh
aegis --config /etc/aegis/aegis.yaml variables check /etc/aegis/procedures
```

Changing the uid of an additional datasource of a variables module (a `datasource_uid` that an imported module gives an alias the effector configuration does not configure, E-41) is an ordinary host rolling update with the new module revision; no effector restart is needed (owner answer E-71 to F-1061 and F-1117). The `aegis-effector-metrics` and `aegis-effector-logs` effectors keep the uids of such aliases per process type and settings revision: a host of the new revision writes its registration, the running effectors accept it with the new uid, and queries of the type use the uid of its current settings revision, the one whose registration was accepted last, or, when that revision does not declare the alias, the uid of the newest retained revision that does. Within one settings revision an alias has one uid: a registration that gives it two different uids is refused (the check `additional datasource uid differs`); the refusal reaches the host only as the path of the rejected entry, and a host of that revision logs ERROR `process settings rejected` with `path` `entries.<entry id>.template` and ERROR `process blocked` with `reason` `registration_rejected`, and runs with the `enrich` type disabled for the rest of its run while it stays ready. A registration written again under the same settings revision (for example by hosts of two binary versions with equal settings during a rollout) replaces that revision's query templates and uids once it is accepted, so the effectors serve the record written last; the check `additional datasource uid differs` and the check `duplicate id` apply within one registration (owner answer E-79 to blocker F-1221, option (a) of D-245, P-161). Each effector keeps the uids of the last 5 settings revisions it accepted for a process type (the history depth of the `aegis_catalog` bucket) and removes the uids of an older revision, of a rejected registration and of a deleted registration key; a restarted effector knows only the revision whose registration is in the catalog. An older uid is kept among the retained revisions only as that fallback: queries go to the uid of the current revision, and hosts of the old revision do not get the old uid. Until the host rolling update is complete, queries of the hosts of the old revision also use the uid of the current revision, and a host of the old revision that restarts during the update writes its registration again and makes the old uid current until the next host of the new revision starts (owner answer E-79 to blocker F-1155, option (a) of D-238, P-158, P-159). The preflight probe of the `aegis-effector-metrics` and `aegis-effector-logs` effectors checks an additional alias with the uid of the first process type in name order that declares it; `alerts.snapshot` (the `aegis-effector-alerts` effector) does not resolve an additional alias and answers `precondition` `unknown_datasource` for it. A settings change that edits a query template (its text, kind or datasource alias under the same id `enrich.<profile>.<item id>`) is an ordinary host rolling update as well, with no effector restart: the effectors keep the template entries per process type and settings revision with the uids, accept the new revision under the same id, and a query runs the entry of the type's current settings revision, or, when that revision does not hold the id, of the newest retained revision that does; until the host rolling update is complete, hosts of the old revision also run the new text, and when the edit changes the entry's datasource alias, kind or placeholders, their queries fail `invalid` (`datasource_mismatch`, `template_kind_mismatch` or `placeholder_mismatch`) until they are replaced; an old-revision host that restarts during the update makes the old text current again until the next host of the new revision starts (owner answer E-79 to blocker F-1157, option (a) of D-240, P-160).

The ingress Service is named `aegis-ingress` and routes only port `8080` to pods labelled `role: ingress`; admin and metrics traffic does not pass through that Service. `PodMonitor/aegis` scrapes `/metrics` directly from every aegis pod's `admin` port every 15 seconds. `PrometheusRule/aegis-rules` carries the recording and alert rules. `ConfigMap/aegis-dashboard-config` carries the complete dashboard JSON and is labelled `grafana_dashboard: "1"` for a dashboard sidecar.

The pre-provisioned Secret `aegis-core-core-env` is referenced, never defined, by these manifests. It must contain `NATS_PASSWORD`, `ALERTMANAGER_HOOK_TOKEN`, `YOUTRACK_HOOK_TOKEN`, `YOUTRACK_TOKEN`, and `GRAFANA_TOKEN`. Each pod receives only its required keys: hosts and dry-run effectors receive no upstream token files or upstream environment variables, and each external effector receives only its own token. Secret rotation of mounted token files follows the effector token-source contract; webhook secrets are loaded at ingress startup and therefore require an ingress rolling restart.

The NATS URL, user, stream name, and host bucket names in the role YAML are connection or data-location inputs, not declarations of store policy. Platform values own stream and bucket replication, limits, retention, history, duplicate windows, discard policy, and per-message TTL support. Do not add those settings to these ConfigMaps. Backup, restore, and NATS server metrics remain in SRE-1258.

Apply configuration and definition changes by rolling restart, not by expecting a file watcher:

1. Start or update every required effector and wait until its manifest and heartbeat resolve `available`.
2. Update `aegis-host-config` or the image's procedure/definition tree, then perform the host rolling update. The Deployment uses `maxSurge: 1` and `maxUnavailable: 0`; wait for the replacement pod to become ready before terminating the next old pod. Both hosts enable every type, and old/new definition revisions may coexist during the rollout.
3. Roll ingress separately for listener, source, deduplication, or webhook-secret changes. Its three replicas and zero-unavailable strategy keep hook capacity available.
4. Verify `/readyz`, consumer backlog, definition-skew warnings, and the storm dashboard after each stage. A blocked type does not make the whole host unready.

The dry-run Deployment is for the migration shadow path only. It ships separately under `deploy/shadow/` with its own kustomization and is not part of the base `deploy/` apply. It has no external upstream configuration or credential mount. Shadow ingress and shadow host variants must use `ingress.subject_prefix: aegis.shadow.` and `host.mode: shadow` respectively, with the migration-specified shadow buckets; the normal ingress and host configurations intentionally use `aegis.` and `normal`. Remove shadow resources only during the cleanup stage after the rollback window.
