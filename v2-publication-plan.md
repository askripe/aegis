# Aegis v2 implementation and GitHub publication plan

## 1. Objective and status

Prepare Aegis v2.0 for a clean installation. Retain the imported implementation and consolidated OpenSpec. Verify the native v2 path and correct concrete release blockers. Defer removal of v1 compatibility paths to v2.1.

Prepare a separate GitHub history with exactly two commits: an audited v1 snapshot for historical reference, followed by the audited v2 snapshot. Keep the detailed working history locally.

**Status: Phase 1 in progress. The v2.0 clean installation profile is drafted. Targeted contract review and Gate V2-1 are pending.**

The local [v1 production plan](production-update-plan.md) is the model for checkpoints, explicit gates, and evidence. Its deployment procedures and production permissions do not carry over to this plan.

## 2. Inputs, decisions, and scope

| Item | Decision or value |
|---|---|
| Target repository | `/Users/akulikov/aegis` |
| Target working branch | `v2`, starting from local tag `v1.0.0` at `7200f3d` |
| Input repository | `/Users/akulikov/cbridge.alerts/aegis/aegis.new`, immutable input |
| Import range | `5617672..886bd6c`, as recorded during the earlier read-only review. `886bd6c` includes `772d56b` and `54556fd`. Reconfirm at import time. |
| v2.0 installation model | [Clean installation profile](docs/v2/clean-install.md) with fresh v2 streams, buckets and consumers. No imported v1 data, shared state, consumer takeover or mandatory v1 replay. |
| v2.1 legacy removal | Remove compatibility paths only after identifying v2 callers and reviewing public contracts. Candidates include the v1 launch path, migration-only commands and legacy KV readers. Ordered DSL and shared recovery are evaluated separately. |
| Integrations | Alertmanager, YouTrack, and Grafana remain in scope for v2. Confirm their public contract and test settings during Phases 1–2. |
| Verification | Go and Python run in Docker. Test external services with local doubles or separately approved isolated test systems. Use a clean, disposable JetStream and an isolated Kubernetes target if needed. |
| Documentation | English primary, with Russian companion material where useful. The v2 specification and public installation guide stand on their own. |
| Publication | Two reviewed commits, public-safe v1 then v2. Destination, branch, and author metadata pending. The owner performs push as a separate action. |

### Execution controls

- Perform all writes in the target repository or approved disposable test resources. The source repository is read-only: no checkout, update, generated files, tests that can write to it, or commits. Read Git objects directly during import.
- Preserve local `main`, `v1.0.0`, and `backup/v1.0.0-pre-squash`. The owner explicitly approves each gate and names the next execution scope. Read-only preparation may continue while a gate is pending.
- Make one checkpoint commit per checked substep. Include the checklist and progress-log update in that commit. Record commands, actual outcomes, and the evidence location before committing. At phase gates, rerun the broader checks listed below.
- Stop on a contract decision, an unexplained import mismatch, or a failed required check. Record the failure and report it. A passing targeted test does not waive an integration gate.
- Production reads, changes, deploys, image publication, and GitHub push are outside this plan's execution scope. Use synthetic fixtures. Keep raw evidence and credentials outside the publication trees.
- Withhold public history construction until both trees are checked. Sanitizing a later commit would leave earlier content accessible in Git history.

## 3. Phase 0 — branch, import, and baseline

- [x] **Y-0-1420 — Create the working branch and checkpoint the plan.** Confirmed that the plan was the only untracked file and that `v2` was available. Created local `v2` from `v1.0.0` at `7200f3da92cd3155a7818b3d0b34ab2cd5ab4724` and checkpointed this plan. Local `main` remains on that same base, and `backup/v1.0.0-pre-squash` remains at `28a570a9124d21d86550fcd91e70a47a117a3197`.
- [x] **Y-0-1421 — Import a single checked change set.** Confirmed that `886bd6c` contains both donor branches and that `5617672..886bd6c` contains five commits. Imported all 840 changed files. The staged binary patch matched the donor patch by SHA-256 `8515cf57c90f5ff478871f35ffc1e1213996e48db26f1c27216c0403dc4c3233` before the plan update. Both v1 production documents were unchanged. The patch retains nine inherited whitespace findings (one trailing-space line and eight extra blank lines at EOF) to preserve the import exactly.
- [x] **Y-0-1437 — Reproduce the imported baseline.** Tested target commit `bcec9f3b0fb3678d8ea5a6e26d1f10f9b45c8fff`. Both Go modules passed a fresh Docker run and both Kustomize entry points rendered locally.

#### Y-0-1437 baseline evidence

| Check | Result |
|---|---|
| Docker toolchain | Go `1.26.10` on `linux/arm64`, image `golang:1.26.10` (`sha256:cfa27959837144bf4649802ba38e59daffd0dd2a7994aa83daaf113285b0f551`). Embedded test NATS Server `2.11.4` and Go NATS client `1.55.0`. The target checkout was mounted read-only. |
| Go suite | `go test -count=1 ./...` passed in the root module (42 packages passed, three packages had no test files). `go -C tools/celcheck test -count=1 ./...` passed (one package). Both exit codes were 0. |
| Base render | `kubectl kustomize deploy` produced 18 unique objects: eight ConfigMaps, seven Deployments, a Service, a PodMonitor and a PrometheusRule. Deployment replica counts include three ingress replicas and two hosts. |
| Shadow render | `kubectl kustomize deploy/shadow` produced two unique objects: the dry-run effector Deployment and its ConfigMap. |
| Render scope | `kubectl` client `1.31.2`, Kustomize `5.4.2`. YAML parsed successfully and object identity tuples were unique. This was a local render. API admission and role startup are covered by later installation checks. |

Local evidence directory: `/tmp/aegis-v2-baseline.AFaIzF`.

| Artifact | SHA-256 |
|---|---|
| `go-tests.log` | `76b8d080a46833d3750bb930a9356d2ac8274b26f41057a8c216269f1eb18dfb` |
| `base.yaml` | `ccec6849d6b5cadd8870b4e406798d300cbcd6c06d8e5d0f389dcec2badc1390` |
| `shadow.yaml` | `bcc194a86cf8320adf2c49b8a61fff5bdfb32714eca194632af10d776634f181` |

### Gate V2-0 — import accepted

**Accepted by the owner on 2026-11-30.** The import checksum matches the donor delta, both Go modules passed in Docker, and the local base and shadow renders passed. The target's v1 records are preserved. Phase 1 awaits an explicit execution command.

## 4. Phase 1 — normative specification for clean v2

Use the existing OpenSpec and runbook as the basis for the clean profile. Preserve stable IDs and reserve retired IDs. Reconcile only disputes that affect the v2.0 install or supported behavior. The completed import and ID ledger remain the baseline. The remaining broad reconciliation rows document earlier scope and are deferred unless the v2.0 release depends on them.

| Substep | Deliverable | Check before the checkpoint commit |
|---|---|---|
| Y-1-1422 · Inventory — complete | [Requirement ID ledger](docs/v2/spec-id-ledger.md) records 128 v1 IDs, 88 touched and 40 untouched. | Parsed both deltas in order. Reconciled 274 active IDs after enrichment and 471 after architecture. No duplicate or absent-ID operation was found. |
| Y-1-1423 · Enrichment — complete | Applied `add-alert-enrichment` to the normative tree first. | Checked all 172 operations against the imported baseline. Verified 274 unique IDs and 466 scenarios across 15 capabilities. |
| Y-1-1424 · Architecture — complete | Applied `add-aegis-v2` over enrichment. The [ID ledger](docs/v2/spec-id-ledger.md) records overlap with the original baseline and enrichment-only additions. | Verified all 336 operations and the resulting 471 unique IDs and 894 scenarios across 25 capabilities. Clean-install reconciliation and reference checks follow in the next checkpoints. |
| Y-1-1438 · Ingress and bus — decision pending | Reconcile webhook, response, envelope, deduplication and delivery rules. `ING-4`, `RV-22`, `CLM-12` and the current parser deliberately accept YouTrack state callbacks without `changed_at`. The recommended clean-v2 contract requires a valid integer `changed_at` and returns HTTP 400 without publication if it is absent or invalid. This requires configuring the external workflow before connecting it to v2. | After the owner decision, trace HTTP acceptance, publication and closure state ordering. Match every changed outcome with a scenario, including duplicate and rejected input. |
| Y-1-1439 · Runtime and roles — legacy review deferred to v2.1 | Reconcile ordered procedures, CEL, role startup and shutdown, process transitions, effects, scheduler and outbox. Decide which ordered primitives remain in actual v2 use. Review `PRC-15` and related rules. | Verify requirement references against real v2 entry points. List callers and tests for any proposed retirement. |
| Y-1-1440 · Linking and ticketing — review release blockers only | Reconcile v2 link, episode, membership, index, ticket and closure contracts. Resolve `YT-9` against `TKM-7` and identify any fields retained solely for v1. | Walk first firing, repeat, attach, relink, closure and stale callback against the revised contracts. Give each intentional format change a test expectation. |
| Y-1-1441 · Storage and lifecycle — review release blockers only | Reconcile remaining inherited storage, retry, readiness, configuration and operational rules. Distinguish v2 data retention from one-time v1 cleanup. | Validate key ownership, TTL, replicas, failure handling and role prerequisites against the normative resource inventory. All 40 unchanged-by-delta IDs now have an approved or pending disposition. |
| Y-1-1504 · Clean-install profile — complete | Added [the v2.0 clean installation profile](docs/v2/clean-install.md). Its bootstrap starts with empty stores, makes consumer and target readiness explicit, and scopes `MIG-*` to installations that choose migration. | Checked the documented sequence against the existing runbook, `IF-14`/`STR-8`, the provision skip behavior and the host's durable-creation path. Live runtime evidence belongs to Y-2-1506. |
| Y-1-1505 · Targeted specification review | Complete the owner-approved strict state callback contract. Review the duplicate-window discrepancy and `EFC-10`/`EFC-18` outcome conflict separately. | Verify each changed requirement against a concrete expected outcome and test. Track other audit findings without rewriting unrelated capabilities. |
| Y-1-1427 · Publication boundaries | Clarify the maintained v2 OpenSpec, the applicability of the clean profile and the historical role of the proposals. Record the v2.0 blockers and tests. | Check current links, applicable requirements and remaining gaps. Broad legacy disposition is deferred to v2.1. |

### Gate V2-1 — clean v2 contract accepted

**Pending.** The owner accepts the v2.0 clean profile and the targeted contract decisions. Phase 2 begins after acceptance and an explicit execution command. A legacy-removal list is not required for this gate.

## 5. Phase 2 — implementation and operation of clean v2

Each row is a separate checkpoint. Verify the fresh-start path before changing bootstrap code. Keep the migration helpers, ordered runtime and legacy readers in place for v2.0.

| Substep | Deliverable | Check before the checkpoint commit |
|---|---|---|
| Y-2-1506 · Fresh bootstrap rehearsal | Start the shipped v2 definitions on empty JetStream and inspect stores, durables and registry before the first webhook. Change bootstrap only if the native path is insufficient. | Verify `stage-ingest`, `proc-link`, `proc-ticket`, `proc-closure` and the enabled profile's targets. Document repeat provision and compatible reuse after restart. |
| Y-2-1507 · Targeted v2.0 fixes and acceptance | Implement only approved changes needed by the clean profile and external contract. Run the v2 acceptance flow. | Focused tests after each fix. The full workflow and replica failure checks remain required at Gate V2-2. |
| Y-2-1445 · Hook integrations | Implement the approved Alertmanager and YouTrack contracts. Fix or remove any transitional hook parser as agreed. Validate credentials via safe fixtures. | Run HTTP and security-boundary tests for auth, method and route handling, deduplication, callback ordering and invalid input. |
| Y-2-1430 · Install and enrichment | Provide portable deployment manifests, non-secret examples and install instructions. Make enrichment activation explicit. Document role startup, Grafana datasources and required external-service settings. | Render the complete install bundle. Check config validity and start all applicable roles against empty local resources with test services. |
| Y-2-1446 · Native v2 acceptance suite | Replace the required v1/v2 replay comparator with assertions over a v2-only corpus. Keep replay or diagnostics only where the approved v2 contract needs them. | Assert exact outcomes for duplicates, failures, final states and recorded effects. Show that the suite starts from empty NATS and does not require a v1 binary. |
| Y-2-1431 · Full local acceptance | Run the gates below on the final candidate. Commit the evidence summary and update the plan. | Full Go suite in Docker, manifest render, clean installation, integrated workflow and replica-failure exercise. |

### Gate V2-2 — implementation accepted

**Pending.** Run the full Go suite in Docker after the last code change. Render the production-shaped and local test manifests. In an isolated installation, verify ingress, hosts and effectors reach readiness. Run first alert → issue → enrichment → repeat → closure → stale callback → new episode. Resend a hook to another ingress and interrupt one replica during processing. Verify terminal state and effect counts from JetStream and the test YouTrack, with logs as supporting evidence. Exercise an uncertain external write without creating unintended duplicates. Record any coverage limitation for the owner to decide.

## 6. Phase 3 — prepare two audited GitHub commits

Prepare the publication snapshots from the tagged v1 and the accepted v2 candidate. Keep the working branch and internal plans available locally. Use public fixtures and verify every file reachable from the two publication commits.

### v1 historical snapshot

- [ ] **Y-3-1447 — Inventory disclosure risks.** Review tracked production plans, records and `verification/deployment/`, plus `procedures/later/`, test fixtures and the Docker verification README. Record paths, disclosure category and proposed disposition without copying sensitive values. Audit the remaining tree for internal domains, namespaces, registry and storage names, identities, credentials and raw evidence.
- [ ] **Y-3-1448 — Remove internal operations material from the public tree.** Exclude the production plans, detailed records and environment-bound deployment scripts. Keep the reusable verification harness and a neutral historical summary. Verify the exact file list, links and any remaining references.
- [ ] **Y-3-1449 — Sanitize examples and test fixtures.** Replace internal values with neutral fixtures. Review prototypes individually for inclusion. Verify the diff stays within sanitization scope and rerun affected checks, then the full suite.
- [ ] **Y-3-1432 — Seal public v1.** Add a historical README and verify licensing, ownership metadata, test results and the complete clean tree. Assemble the audited v1 root commit locally.

### v2 release snapshot and history

- [ ] **Y-3-1450 — Audit v2 additions.** Review YAML, scripts, tests, docs and normative specifications for internal production names, paths, ticket and owner-dialogue references, internal queries and endpoints, secrets and locally collected artifacts. Classify examples as neutralizable or local-only. Review the plan and progress log for exclusion from the public tree.
- [ ] **Y-3-1451 — Prepare the public-facing v2 tree.** Clean the approved items. Include the README, fresh-install guide, reproducible test entry points, normative specs and licensing. Recheck links, render the deploy bundle and rerun tests after sanitizing config or fixtures.
- [ ] **Y-3-1433 — Assemble the two-commit history.** Create the public v2 commit with only the audited public v1 commit as parent. Verify both commit trees, author metadata and public diff. Check that the history has exactly two commits and contains no path to the private working history.
- [ ] **Y-3-1434 — Hand off for publication review.** Show the exact candidate hashes, `v1 → v2` diff, exclusions by category, checks and remaining limits. Confirm destination and branch with the owner at this point. If the destination has an existing history, resolve how it should be published before preparing any push command.

### Gate V2-3 — publication candidate accepted

**Pending.** The owner reviews and accepts both audited trees, the public diff and the two-commit history. Completion of this plan means the local publication candidate is ready. The owner authorizes publication separately.

## 7. Deferred v2.1 legacy work

The earlier legacy-removal work (`Y-2-1442`, `Y-2-1428`, `Y-2-1443`, `Y-2-1429`, `Y-2-1444`) is tracked for v2.1. Inventory callers and compatibility-only contracts first. Then scope separate changes for the legacy CLI, migration and takeover, and legacy KV reads or fields. Retain native v2 durable delivery, installation, storage and recovery throughout. If a candidate removal breaks a supported v2.0 interface, review the release version before implementation.

## 8. Checkpoint and recovery rules

- Record the working commit and the last passed gate before each stage. Use local checkpoints to isolate failures and compare the precise before/after change set. Keep backups and the existing v1 tag intact.
- Reproduce a failing check before amending its acceptance criteria. Separate harness fixes from implementation changes. Rerun the affected tests after the fix and broad checks at the next gate.
- Stop publication preparation on an unresolved disclosure. Fix the earliest public tree that contains the material, regenerate both public commit IDs as needed, and repeat the audit.

## 9. Execution evidence

For each completed substep, retain the substep ID, source and target refs where relevant, command or test name, environment and toolchain, result, evidence path, known limits, and owner decision where applicable. Record the checkpoint commit in the next progress entry or gate summary. This avoids embedding a commit's own hash in the contents used to compute it.

Use Git-tracked summaries for decisions and reproducible checks. Raw logs, renders and external responses stay in the approved local evidence location. The public snapshots carry only reviewed artifacts.

## 10. Progress log

| Date | Step | Result | Next action |
|---|---|---|---|
| 2026-11-30 | Planning | Drafted the four phases and per-substep checks. First-pass v1 disclosure inventory identified production operations files and internal strings in fixtures, prototypes and a verification README. The earlier donor Docker Go suite passed and will be repeated after import. No execution gate has been passed. | Await the Phase 0 execution command. |
| 2026-11-30 | Y-0-1420 | Created local `v2` from `v1.0.0` and recorded the unchanged target refs. The checkpoint contains this plan only. | Await the explicit command for Y-0-1421, the import substep. |
| 2026-11-30 | Y-0-1421 | Imported the complete `5617672..886bd6c` delta by reading the donor Git objects. Verified the patch checksum and preserved the target's v1 production records. Recorded inherited whitespace findings. | Await the explicit command for Y-0-1437, the Docker suite and local manifest render. |
| 2026-11-30 | Y-0-1437 | Both Go modules passed in Docker. The base and shadow renders parsed and had 18 and two unique objects, respectively. Recorded versions, checksums and coverage limits above. | Await owner acceptance of Gate V2-0. |
| 2026-11-30 | Gate V2-0 | Owner accepted the import baseline. Phase 0 is complete. | Phase 1 is ready to start. Phase 2 requires owner acceptance of the clean v2 contract at Gate V2-1. |
| 2026-11-30 | Y-1-1422 | Reconciled 128 baseline IDs and both sequential deltas in the ID ledger. The normative tree is unchanged at this checkpoint. | Apply the enrichment delta under Y-1-1423. |
| 2026-11-30 | Y-1-1423 | Applied 146 additions and 26 modifications. Verified requirement and scenario text against the input and confirmed that reserved IDs were not reused. | Apply the architecture delta under Y-1-1424. |
| 2026-11-30 | Y-1-1424 | Applied 214 additions, 105 modifications, and 17 removals over enrichment. Verified all active requirement and scenario blocks against the sequential inputs. | Reconcile ingress and event bus rules under Y-1-1438. |
| 2026-11-30 | Y-1-1438 | Found explicit legacy state-hook compatibility in the merged requirements and corresponding Go tests. Changing it affects external producers independently of KV migration. | Await owner decision on mandatory `changed_at` before revising the normative contract. |
| 2026-11-30 | Y-1-1504 | Owner scoped v2.0 to clean installation and deferred legacy removal to v2.1. Added the clean profile and checked the bootstrap sequence against the runbook and code. | Finish the targeted specification review (Y-1-1505). Rehearse from empty stores later under Y-2-1506. |
