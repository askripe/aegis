# Aegis v2 implementation and GitHub publication plan

## 1. Objective and status

Prepare Aegis v2.0 for a clean installation. Retain the imported implementation and consolidated OpenSpec. Verify the native v2 path and correct concrete release blockers. Defer removal of v1 compatibility paths to v2.1.

Prepare a separate GitHub history with exactly two commits: an audited v1 snapshot for historical reference, followed by the audited v2 snapshot. Keep the detailed working history locally.

**Status: Phase 3 in progress. The historical v1 snapshot is final by owner decision. Y-3-1450 is complete. The first unchecked step is Y-3-1451.**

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
- Read the v2.0 checklists from top to bottom. A checked item has verification and a checkpoint commit. A partial draft stays unchecked. The separate v2.1 list is outside the v2.0 execution order.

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

- [x] **Owner accepted Gate V2-0 on 2026-11-30.** The import checksum matches the donor delta, both Go modules passed in Docker, and the local base and shadow renders passed. The target's v1 records are preserved.

## 4. Phase 1 — normative specification for clean v2

Use the existing OpenSpec and runbook as the basis for the clean profile. Preserve stable IDs and reserve retired IDs. Reconcile only disputes that affect the v2.0 install or supported behavior. The completed import and ID ledger remain the baseline.

- [x] **Y-1-1422 — Inventory requirement IDs.** The [ID ledger](docs/v2/spec-id-ledger.md) records 128 v1 IDs, 88 touched and 40 untouched. Sequential parsing found no duplicate or absent-ID operation. Checkpoint `469a8fe`.
- [x] **Y-1-1423 — Apply the enrichment delta.** Verified 172 operations against the imported baseline and 274 unique IDs with 466 scenarios across 15 capabilities. Checkpoint `ec7bc6c`.
- [x] **Y-1-1424 — Apply the architecture delta.** Verified 336 operations over enrichment and 471 unique IDs with 894 scenarios across 25 capabilities. Checkpoint `3bbf050`.
- [x] **Y-1-1504 — Define the clean-install profile.** The [profile](docs/v2/clean-install.md) starts with empty stores, makes consumer and target readiness explicit, and scopes `MIG-*` to installations that choose migration. The runbook and code were checked. Runtime verification is Y-2-1506. This replaces the earlier broad clean-install rewrite Y-1-1426. Checkpoint `b1a1071`.
- [x] **Y-1-1438 — Finish the ingress and bus contract.** Aligned `ING-4`, `ING-10`, `RV-3`, `RV-8`, `RV-12`, `RV-22` and `CLM-12` with mandatory `changed_at`. Reviewed valid publication, HTTP 400 with no publication for invalid input, rejection of malformed state messages that bypass ingress, duplicate identity and stale-event ordering. `MIG-6` records the legacy replay limitation. Implementation and executable tests follow in Y-2-1445.
- [x] **Y-1-1505 — Reconcile the remaining targeted contract conflicts.** Aligned the specification with the behavior already implemented and tested. The callback contract remains in Y-1-1438.
  - **Duplicate window (`IF-7`, `IF-14`, `ING-5`, `ING-12`).** The actual JetStream window equals `ingress.dedup_window`. A narrower or wider stream window prevents ingress startup. Docker checks passed: `TestV2IngressDedupWindowMustEqualStreamDuplicateWindow` and `TestIF7MessageIDDeduplication`.
  - **Write outcomes (`EFC-10`, `EFC-18`).** An unstarted command without a recorded outcome expires at its deadline. A recorded write is reconciled after the grace period even beyond the deadline. Finding the effect returns `ok`. A reliable miss after the repeat budget is exhausted returns one `failed/permanent/write_not_confirmed` result. Docker checks passed: `TestEFC_10_ExpiredCommand` and `TestYTE_8_LostCreateAnswerFieldSearchAndRepeat`.
- [x] **Y-1-1440 — Review linking and ticketing release blockers.** `YT-9` defines the text of one repeat contribution. `TKM-7` uses `yt_repeat:<ticket>` as the aggregation key, and `RV-18` emits the repeat event only after the item succeeds. Kept `YT-5` index fields and readers for v2.0.
  - Docker tests passed for first firing and reopening (`TestLNM2_DecisionTable`, `TestLNM3_EpisodeAndRestart`), repeat and its outcome (`TestTKM_7_AggregatedRepeatComment`, `TestTEV_5_TicketRepeatEvent`), and closure and reopen callback handling (`TestRV_19_SyntheticClosureEvent`, `TestRV9_IndexedClosureDecision`, `TestRV12_ClosureRedeliverySafety`, `TestCLM5_ReopenDoesNotReopen`).
  - Y-2-1446 verifies the complete flow from empty stores, including issue creation and reuse, actual aggregated writes and stale callback isolation across two episodes. The strict timestamp contract remains in Y-2-1445.
- [x] **Y-1-1441 — Review storage and lifecycle release blockers.** `IF-15` and `ING-9` separate provisioning from native host consumer creation and require the durables and active fetchers before connecting sources. `STR-8` specifies TTL support when the platform creates the fresh data bucket. The clean profile retains the shipped compaction default (`false`). Comprehensive reconciliation of inherited requirements remains deferred.
  - Docker tests passed for provision on existing empty stores, compatible store checks, replication and compaction (`TestV2ProvisionFromStoresWithoutConsumers`, `TestIF14StoreCompatibilityAtStartup`, `TestSTR4ReplicationProfile`, `TestSTR9MembershipCompactionOfClosedEpisodes`). The provision test uses `proc-writer`. Y-2-1506 must exercise the shipped types and record their durable creation and active fetch state before the first hook. Y-2-1446 checks retention with compaction disabled.
- [x] **Y-1-1427 — Set v2 specification and publication boundaries.** The [OpenSpec index](openspec/project.md) identifies the maintained specifications, the clean profile, both already-applied proposals and the historical `v1.0.0` checkout. Checked 134 relative link targets across the handoff documents and verified 25 capabilities, 471 unchanged requirement IDs and 899 scenarios.
  - Phase 2 release checks: rehearse the shipped durables on empty stores (Y-2-1506), implement and verify `changed_at` (Y-2-1445), align `AGG-2` with the verified 16 KiB JSON-encoded item limit and its separate family limits (Y-2-1507), and verify actual readiness, integrations and the full lifecycle (Y-2-1430, Y-2-1446, Y-2-1431). The [traceability record](docs/v2/traceability.md#clean-release-contract-checks) records the checks. The imported evidence still omits 40 inherited IDs from the delta-based traceability table.
  - Phase 3 audits the two standalone snapshots. Historical proposals and local plans can contain working context and must be covered by the disclosure review. No publication history has been assembled.

### Gate V2-1 — clean v2 contract accepted

- [x] **Owner acceptance.** On 2026-11-30 the owner accepted the v2.0 clean profile and targeted contract decisions and authorized Phase 2 through Gate V2-2. Legacy removal belongs to v2.1.

## 5. Phase 2 — implementation and operation of clean v2

Each item is a separate checkpoint. Verify the fresh-start path before changing bootstrap code. Keep the migration helpers, ordered runtime and legacy readers in place for v2.0.

- [x] **Y-2-1506 — Rehearse fresh bootstrap.** `TestV2CleanInstallBootstrap` passed in Docker (58 s, embedded NATS 2.11.4, local YouTrack HTTP double). The test starts with empty stores and no consumers, loads the entire shipped definition tree and enables the native base workflow. Provision creates `stage-ingest`, `proc-aggregate` and `proc-closure` without changing store settings. Normal host startup supplies `proc-link` and `proc-ticket`. The test checks active pulls and live YouTrack targets before starting ingress, repeats provision, and verifies original durables survive host restart. The shipped variables require host Grafana aliases at load even when enabling only the base workflow. First-hook and lifecycle acceptance follow in Y-2-1446.
- [x] **Y-2-1445 — Implement the approved hook contracts.** Native ingress now rejects a non-object state body or absent, non-integer or out-of-range `changed_at` before publishing. JSON `null` no longer passes required string or boolean key validation. Closure rejects invalid timestamps on starts and signals and compares stored integers without rounding. State dedup identity is shared by replicas. The ordered v1 runtime and migration replay command retain their entry points. Replay needs original timestamps to reach native closure. Docker suites passed for ingress, closure, ticket, command, reconciliation and migration; ingress passed again with distinct replica identities and clocks in the dedup test.
- [x] **Y-2-1507 — Fix other confirmed v2.0 blockers.** Aligned `AGG-2` and its size-boundary scenario with the shipped check. The JSON-encoded item limit is 16 KiB; composed output independently observes the family limit (`AGG-6`). No runtime change was needed. `TestAGG2_PayloadLimitIs16KiB` and `TestF1049AggregatorMeasuresWithTheComposeHelper` passed in Docker. The bootstrap rehearsal identified configuration prerequisites for Y-2-1430 and did not require a code fix.
- [x] **Y-2-1430 — Prepare portable installation and enrichment.** The [clean profile](docs/v2/clean-install.md#configure-the-roles) now documents role-specific configuration and startup, portable inputs, the base module selection, required host datasource aliases, credentials and the optional enrichment readiness check. Local Kustomize rendered 18 base and two shadow objects with unique identities. Docker checks passed for the shipped role configurations, Grafana alias coherence, and live YouTrack, host, ingress, Grafana and metrics role paths against local doubles. The alerts request test also passed. Installation-specific probes and Kubernetes API admission remain environment checks.
- [x] **Y-2-1446 — Prepare native v2 acceptance scenarios.** `TestV2CleanInstallWorkflow` passed in Docker (91 s) from empty JetStream with shipped process definitions, a neutral catalog and HTTPS Grafana and YouTrack doubles. Two episodes produced two issues, two enrichment comments, one repeat comment and three records and alert events. The test checks lost-create recovery by marker, duplicate delivery on another ingress, continued processing after stopping the first replica, HTTP 400 with no state publication, stale callback isolation, both ticket indices and per-message membership TTL with compaction disabled.
  - The base workflow passed in Docker in 67 s. It recovered the first external create after an ambiguous response, deduplicated a resend through a second ingress, continued after stopping the first, and verified the repeat, closure, stale callback and new episode. It observed two issues, one repeat comment and three records.
  - **Contract decision accepted.** Under `GRL-21` the exact 47-row comparison belongs to the offline CI check of the internal profile. Runtime validates each installation's catalog structure, unique runbook IDs and profile references.
- [x] **Y-2-1431 — Run full local acceptance.** Both Go modules passed in Docker. The root rerun tested 42 packages, with three packages containing no tests. It included the shipped bootstrap and the native workflow from empty JetStream. Both bundles rendered locally and matched the baseline checksums. The separate resilience and Python generator checks passed.

#### Y-2-1431 acceptance evidence

The runtime candidate was `cb96b99f54856a3f9fb5420c28bb9c24d30da994`. The final root rerun includes the two test-only adjustments in this checkpoint. The first run found an obsolete runtime expectation for GRL-21 and one CAS retry exhaustion in the test harness. The loader regression now checks local catalog acceptance and duplicate rejection. The CAS harness now waits the delay returned by the engine. The isolated CAS scenario passed 100 times before and after the harness adjustment, and the full rerun passed. Production CAS behavior was unchanged.

| Check | Result |
|---|---|
| Docker | Go `1.26.10` (`linux/arm64`), Python `3.13.5`, embedded JetStream `2.11.4`. Both Go modules returned exit code 0. |
| Clean workflow | Bootstrap, durable reuse, confirmed first create after an ambiguous response, cross-replica duplicate delivery, ingress interruption, Grafana query and enrichment comment, repeat, closure, stale callback, new episode, ticket indices, and membership TTL passed with local doubles. |
| Replica resilience | `TestTask91ThreeNodeJetStream`, `TestHST7ScaleFromTwoToFourHosts`, and `TestING8RoleProcessWaitsForInFlightPublication` passed. `TestEnrichDefinitionMatchesGenerator` ran in Docker and passed. |
| Manifest render | Base: 18 distinct objects, SHA-256 `ccec6849d6b5cadd8870b4e406798d300cbcd6c06d8e5d0f389dcec2badc1390`. Shadow: two distinct objects, SHA-256 `bcc194a86cf8320adf2c49b8a61fff5bdfb32714eca194632af10d776634f181`. |
| Documentation | Checked 52 local link targets in the gate, handoff, and installation documents and the structure of 25 capabilities, 471 unique requirement IDs, and 901 scenarios. |

Local evidence directory: `/tmp/aegis-v2-acceptance.834EXb`. The initial root log is `go-root.log`. The passing root log is `go-root-rerun.log` (SHA-256 `e9e964d97410ea3b8ca92acd05fee6fb11337fbd1b99fdfe17084cd96facc149`). Separate logs are `celcheck.log` and `resilience.log`. Kubernetes admission and live external integration probes are installation-specific checks beyond this local evidence.

### Gate V2-2 — implementation accepted

- [x] **Owner acceptance.** On 2026-11-30 the owner accepted the local Phase 2 evidence and authorized Y-3-1447. The evidence covers Docker, local doubles and local rendering. Kubernetes admission and live upstream probes remain installation-specific.

## 6. Phase 3 — prepare two audited GitHub commits

Use the owner-approved historical v1 snapshot and prepare a separate public snapshot from the accepted v2 candidate. Keep the working branch and internal plans available locally. Verify every file reachable from the two publication commits.

### v1 historical snapshot

- [x] **Y-3-1447 — Inventory disclosure risks.** Reviewed all 170 tracked files at `v1.0.0` and recorded private operations material, prototype dispositions, coupled fixtures, metadata and publication checks in [Appendix A](#appendix-a-v1-disclosure-inventory). No publication snapshot was assembled at this step.
- [x] **Y-3-1448 — Remove internal operations material from the public tree.** Exported `v1.0.0` into an isolated Git index under `/Users/akulikov/aegis/verification/deployment/work/publication-v1.thQmjC`. Omitted the production plan, report and all 10 tracked files under `verification/deployment/`. Retained the Docker verification harness, replaced its reference to the private execution record, and added a neutral historical summary to `docs/README.md`.
  - The recorded tree `2f86650ff4c181a0b207efafa890a1c1bffc8df8` had 158 files. Compared paths, blob IDs and modes against the tag. Exactly 12 files were excluded and only those two Markdown files changed. Verified 307 local Markdown link paths and found no retained textual reference to the excluded operations paths.
- [x] **Y-3-1449 — Closed by owner decision.** The historical snapshot is final. Further v1 fixture and prototype changes proposed in Appendix A are out of scope. Inherited material can be reviewed for the v2 tip under Y-3-1450 and Y-3-1451.
- [x] **Y-3-1432 — Historical content accepted by the owner.** Preserve the approved snapshot. Verification of the root commit object and both commits' public metadata belongs to Y-3-1433. The v2 audit did not inspect or modify the historical snapshot.

### v2 release snapshot and history

- [x] **Y-3-1450 — Audit v2 additions.** Read all 978 tracked blobs of the v2 audit baseline. [Appendix B](#appendix-b-v2-disclosure-inventory) identifies environment bindings, evidence and historical material to keep local, and fixtures and specifications to neutralize together. The source and test changes are scoped to Y-3-1451.
- [ ] **Y-3-1451 — Prepare the public-facing v2 tree.** Clean the approved items. Include the README, fresh-install guide, reproducible test entry points, normative specs and licensing. Recheck links, render the deploy bundle and rerun tests after sanitizing config or fixtures.
- [ ] **Y-3-1433 — Assemble the two-commit history.** Use the approved historical tree for the public root commit and the audited public v2 tree for its child. Verify the root has no parent and the v2 commit has only that root as parent. Check both tree identities, author metadata, the public diff and the absence of any ancestry from the private working history.
- [ ] **Y-3-1434 — Hand off for publication review.** Show the exact candidate hashes, `v1 → v2` diff, exclusions by category, checks and remaining limits. Confirm destination and branch with the owner at this point. If the destination has an existing history, resolve how it should be published before preparing any push command.

### Gate V2-3 — publication candidate accepted

- [ ] **Owner acceptance.** Review both audited trees, the public diff and the two-commit history. Acceptance makes the local candidate ready for publication. Push requires separate authorization.

## 7. Deferred v2.1 legacy work

This checklist is deferred and follows the v2.0 publication gates. The IDs retain their original references. If a proposed removal breaks a supported interface, review the release version before implementation.

- [ ] **Y-1-1439 — Inventory legacy runtime and role contracts.** Classify ordered DSL, CEL, outbox and scheduler behavior with actual v2 callers and tests before retiring any contract.
- [ ] **Y-2-1442 — Pin the retained CLI surface.** Cover native v2 roles, provision, recovery and diagnostics in command tests before removing old entry points.
- [ ] **Y-2-1428 — Retire approved legacy launch paths and commands.** Remove only the old core, takeover, migration and cleanup paths cleared by the inventory. Build and test the retained commands.
- [ ] **Y-2-1443 — Remove compatibility-only durable setup.** Prove that native provisioning and restart preserve consumer state without v1 seeding or ack-floor dependencies.
- [ ] **Y-2-1429 — Retire legacy ticket-index reads and fields.** Confirm attach, relink, stale callbacks and reconciliation still work against the supported schema.
- [ ] **Y-2-1444 — Retire legacy link and membership readers.** Confirm TTL, compaction, reopen, CAS and redelivery retain their v2 guarantees.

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
| 2026-11-30 | Y-1-1438 | Owner required valid `changed_at` and HTTP 400 without publication on invalid input. Drafted changes to ingress and reverse-channel. The step remains open pending consistency checks. | Finish Y-1-1438 before reviewing the remaining conflicts. |
| 2026-11-30 | Y-1-1504 | Owner scoped v2.0 to clean installation and deferred legacy removal to v2.1. Added the clean profile and checked bootstrap against the runbook and code. | Rehearse from empty stores later under Y-2-1506. |
| 2026-11-30 | Checklist order | Converted active steps and gates to checkboxes. Set the first unchecked step to Y-1-1438 and moved legacy retirement to the deferred v2.1 checklist. | Resume at Y-1-1438 after an explicit execution command. |
| 2026-11-30 | Y-1-1438 | Completed the spec and scenario consistency check for mandatory `changed_at`, including `RV-3` and messages that bypass ingress. Recorded the legacy replay limit and left implementation for Y-2-1445. | Stop before Y-1-1505. |
| 2026-11-30 | Y-1-1505 | Aligned the stream and ingress duplicate-window rules and the expired-command scenarios. Checked five requirement blocks, ran four focused Go tests in Docker with exit code 0, and left application code unchanged. | Stop before Y-1-1440. |
| 2026-11-30 | Y-1-1440 | Scoped YT-9 to repeat item text, aligned the TKM-7 key with AGG-2 and the shipped process, and reviewed the first firing, repeat, closure and reopen acceptance criteria. Eight focused Docker tests passed. | Review clean storage and lifecycle under Y-1-1441. |
| 2026-11-30 | Y-1-1441 | Aligned IF-15, ING-9 and STR-8 with the clean profile. Documented the durable readiness boundary, platform-owned settings and membership retention with compaction disabled. Four focused Docker tests passed. | Define specification and publication boundaries under Y-1-1427. |
| 2026-11-30 | Y-1-1427 | Indexed the maintained v2 contract, marked the already-applied proposals historical, and identified the v1 checkout and the open clean-release checks. Validated 134 relative link targets and the structure of 25 capabilities, 471 requirement IDs and 899 scenarios. | Await explicit owner acceptance of Gate V2-1. Phase 2 has not started. |
| 2026-11-30 | Gate V2-1 | Owner accepted the clean v2.0 contract and authorized Phase 2 through the next gate. | Rehearse the shipped bootstrap under Y-2-1506. |
| 2026-11-30 | Y-2-1506 | Ran `TestV2CleanInstallBootstrap` in Docker with shipped definitions and a disposable JetStream. Provision, live fetchers, registry targets and reuse after restart passed. No bootstrap code change was needed. | Implement the approved state-hook contract under Y-2-1445. |
| 2026-11-30 | Y-2-1445 | Implemented strict `changed_at` at native ingress and closure. Six Docker package suites passed, including invalid input, ordering, auth, dedup and existing synthetic producers. Documented the external workflow and migration replay prerequisites. | Reconcile the AGG-2 boundary under Y-2-1507. |
| 2026-11-30 | Y-2-1507 | Aligned AGG-2 with its existing encoded-item limit and added an exact boundary scenario. Two focused aggregate tests passed in Docker. | Prepare portable installation and enrichment under Y-2-1430. |
| 2026-11-30 | Y-2-1430 | Documented base and enrichment role setup. Rendered and parsed base and shadow locally (`/tmp/aegis-v2-phase2-render.J51Ml8`). Focused deploy and runtime tests passed in Docker. | Add native v2 acceptance scenarios under Y-2-1446. |
| 2026-11-30 | Y-2-1446 | Base lifecycle passed against empty JetStream and a local YouTrack double. The portable enrichment variant reproduced `settings_rejected` due to the hard-coded catalog comparison in `LoadSettings`. The step remains open. | Await the owner's decision on GRL-21 before proceeding with native enrichment acceptance. |
| 2026-11-30 | Y-2-1446 | Owner approved keeping the exact internal ledger comparison in CI and validating the installation's own catalog at runtime. | Verify the loader and the full portable enrichment workflow. |
| 2026-11-30 | Y-2-1446 | Implemented the approved GRL-21 scope. Grafana library and deploy suites passed. The native integrated scenario passed in Docker with a local catalog, two episodes and exact issue, comment, record and stream counts. | Run full local acceptance under Y-2-1431. |
| 2026-11-30 | Y-2-1431 | Corrected two test expectations found by the initial full run. The uncached full root rerun, celcheck, resilience tests, and both local renders passed. Recorded evidence and scope above. | Await explicit owner acceptance of Gate V2-2. Phase 3 has not started. |
| 2026-11-30 | Gate V2-2 | Owner accepted the Phase 2 evidence and authorized the v1 audit under Y-3-1447. | Read the immutable v1.0.0 tree and classify disclosure findings. |
| 2026-11-30 | Y-3-1447 | Audited all 170 files at the v1 tag and recorded dispositions in Appendix A. Confirmed that the v1 tag resolves to a single root commit. | Await the command for Y-3-1448. |
| 2026-11-30 | Y-3-1448 | Staged the separate v1 draft tree with 12 production operations files omitted. Verified retained path links, two documentation edits and the exact file delta. The v1 tag, working branch history and donor repository were preserved during export. | Confirm the active project example and prototype dispositions before Y-3-1449. |
| 2026-11-30 | Historical v1 | Owner confirmed the historical snapshot is final. Closed the proposed further v1 content changes. | Continue with the v2 audit only. |
| 2026-11-30 | Y-3-1450 | Audited the tracked v2 baseline and recorded the proposed public dispositions and test coupling in Appendix B. The historical snapshot was outside this audit. | Prepare the public-facing v2 tree under Y-3-1451 after the cleanup scope is confirmed. |

## Appendix A. v1 disclosure inventory

This is the historical audit record. The owner subsequently confirmed the v1 snapshot is final. Outstanding proposals in this appendix do not authorize changes to it.

Audited commit `7200f3da92cd3155a7818b3d0b34ab2cd5ab4724`, tree `c6bc5a9576b2e6777e307d0d26758ee8b793a8fc`. Read the tracked blobs directly from Git. The tree has 170 regular files, including nine executable scripts, and no tracked binary or archive, symlink, submodule, evidence directory, dotenv file or private-key file. Searched file contents for infrastructure and business identifiers, endpoints, local paths, issue and identity patterns, credential literals, notification destinations, private operations references and evidence names. Reviewed candidates in their file context and compared the retained Markdown link paths with the tagged tree. The scan found fixture credentials and environment-variable references. It found no signatures for the scanned provider tokens, private-key blocks or credential-bearing URLs. This inventory applies to the tagged tree. The assembled public tree and its Git metadata still require a separate review.

| Tagged material | Disclosure category | Proposed disposition and reason |
|---|---|---|
| `production-update-plan.md` and `production-update-record.md` | Release workflow, production topology, registry and cluster targets, operator paths, issue and episode references, timings, image and evidence details | Exclude both. Use a short historical release summary in the public README drawn from reviewed outcomes. |
| `verification/deployment/` (10 tracked files, including `.gitignore`) | Production preflight, publish, rollout, rollback, health and equivalence scripts bind to a private environment. They name local evidence paths and secret or auth sources. | Exclude the entire directory from the historical snapshot. Retain the generic procedures in the public operations guide where they can be expressed using operator-provided parameters. |
| `verification/docker/README.md` | Personal filesystem paths, local provenance and project-specific issue examples | Keep after replacing home paths with repository-relative instructions and using neutral fixture examples. |
| Remaining six `verification/docker/` files | Local Compose topology, disposable fixture values, injected credentials and a YouTrack double with project-specific example IDs. | Keep the harness and ignore rules. Align the double and its tests with the neutral project default. Preserve secret injection, a clearly fake example env file and local-only service endpoints. |
| `procedures/now/ticket.yaml`, `internal/procedure/{dump,load}_test.go`, `internal/ticket/{fakes,pollwiring,procedure_helpers}_test.go`, `cmd/aegis/main_test.go`, `internal/core/{closure,ticket}_test.go`, `internal/runner/{difference,helpers,steps,texts,youtrack}_test.go` | The active ticket procedure hard-codes a project key. Test ticket IDs, snapshots and expected payloads use project-like identifiers. | Neutralize the sample default, mocks, assertions and corresponding documentation together in Y-3-1449. Preserve field grammar, transition behavior, event subjects, and the ticket and episode assertions. |
| `internal/config/config_test.go`, `internal/core/reverse_log_test.go`, `internal/testnats/testnats.go` and the HTTP fixtures under `cmd/aegis/`, `internal/core/`, `internal/runner/` and `internal/ticket/` | Synthetic endpoints, auth inputs and negative tests. Some fixtures use non-reserved hostnames or secret-shaped values. | Keep the checks. Replace arbitrary hostnames where necessary with reserved or local names, and keep unmistakably synthetic credentials. Preserve the tests for missing, incorrect and redacted values. |
| `docs/v1/` and `openspec/` | Remaining operational runbook prose, fixture names, references to archived procedures, and local development or verification context | Keep generic install, configuration, runbook and normative content. Review links and descriptive references in the English and Russian backlog and roadmap, `docs/v1/operations/{configuration,deployment,install,verification}.md`, `openspec/AGENTS.md` and `openspec/project.md` when exclusions are applied. Keep normatively defined NATS subjects, key shapes and public configuration defaults. |
| `go.mod`, dependent Go imports and Git commit headers | Project ownership and repository identity. The existing tag carries an author and committer name and email. | Confirm the public module path and commit author metadata before sealing public v1. If the chosen module path differs, update imports as one change and rerun the tests. Preserve the Apache 2.0 license text. |
| `procedures/templates/{bus-procedure,http-procedure}.yaml` and `procedures/templates/modules/module.yaml` | Reusable DSL examples | Keep after example review. The future runbook template has a separate disposition below. |

### Prototype disposition

The v1 Docker verification harness mounts `procedures/now/`. The binary loads the directory specified by `procedures.dir`. No Go source or test references a specific file in `procedures/later/`. Keep the conceptual roadmap public using neutral descriptions. If a later publication step retains any prototype, it needs a portable fixture and a clear experimental label.

| Tagged prototype | Disclosure category | Proposed disposition and reason |
|---|---|---|
| `procedures/later/client-context-cmdb.yaml` | CMDB and client-routing sketch | Exclude. Describing the future integration in the roadmap preserves the design intent. |
| `procedures/later/escalation-timer.yaml` | Escalation model and project-like issue example | Exclude the environment-shaped example. Retain escalation as a neutral roadmap item. |
| `procedures/later/modules/checks.yaml` | Prototype checks | Exclude with the prototype workflows that use it. |
| `procedures/later/modules/episode.yaml` | Prototype episode helpers | Exclude. The shipped linking procedure and its specification cover the v1 lifecycle. |
| `procedures/later/modules/global-checks.yaml` | Shared prototype check rules | Exclude with the prototype workflow set. |
| `procedures/later/modules/grafana.yaml` | Query and Grafana payload shapes | Exclude with the unfinished integration. Keep the feature on the roadmap. |
| `procedures/later/modules/runbook.yaml` | Notification and runbook routing shapes | Exclude with the unfinished runbook flows. |
| `procedures/later/modules/youtrack-attach.yaml` | Prototype attachment helper | Exclude with the enrichment examples that use it. |
| `procedures/later/recurring-problem-ticket.yaml` | Prototype recurrent-ticket policy | Exclude. Keep a neutral roadmap description if needed. |
| `procedures/later/runbook-infra-redis-02.yaml` | Workload and metric names, Grafana endpoint and runbook or notification details | Exclude the whole example. A public example would need an independent synthetic workload and query. |
| `procedures/later/ticket-from-annotations.yaml` | Experimental ticket routing from alert annotations | Exclude with the later procedures. The current ticket contract remains in OpenSpec. |
| `procedures/later/ticket-grafana-enrich.yaml` | Grafana endpoint and environment-specific query and dashboard inputs | Exclude the whole example. Keep Grafana enrichment as a roadmap item. |
| `procedures/templates/runbook-procedure.later.yaml` | Deferred runbook example with environment-shaped names and metric inputs | Exclude with the prototypes. A future generic template needs synthetic inputs. |

For the public root commit review, verify the file allowlist and all relative references after applying exclusions. Re-scan the exact tree for sensitive strings and fixture values, inspect author and committer metadata, and check the tag and parent boundary. Run the v1 Go and Compose verification against the sanitized settings in Docker. Keep this working plan and internal audit out of the public trees.

## Appendix B. v2 disclosure inventory

Audited working commit `c7b26bfb83a15be569049ce948ed9705dc6e26fc`, tree `e5b6b56021b1bcf4aa4a98408caa3e3def5cf1e7`. Read all 978 tracked blobs, including 17 deployment files, 33 files under `openspec/specs/` and 52 files under the two historical proposal directories. The tree contains 969 regular files and nine executable files. It contains no tracked binary, archive, dotenv file, private-key file or raw run-log file of the scanned kinds. No links in the 458 relative Markdown path checks for the proposed retained set pointed to missing paths in the audit baseline. Removing local-only material requires replacing references from the project index, the ID consolidation ledger and the Docker verification README. This audit reads tracked Git content. Local auth directories, ignored evidence and the approved historical snapshot are outside its input.

### Proposed dispositions for the public v2 tip

| Current material | Disclosure category | Proposed disposition and reason |
|---|---|---|
| `production-update-{plan,record}.md`, `v2-publication-plan.md`, `verification/deployment/`, local `docs/v2/openspec-review.ru.md`, and ignored evidence directories | Private registry and cluster topology, rollout history, paths, issue and episode references, user approvals, audit notes and evidence references | Keep local. Exclude these paths from the public v2 tree, including any unpublished copy of this appendix and the progress log. Use a portable verification entry point and a short public release summary. |
| `openspec/changes/{add-aegis-v2,add-alert-enrichment}/` | Historical proposals and delta specs contain owner dialogue, pilot queries, deployment assumptions and evidence. Their requirements already appear in the consolidated tree. | Keep the two historical directories local. Remove their links from `openspec/project.md`, move `docs/v2/spec-id-ledger.md` out of the public tip with its consolidation links, and preserve the stable and retired IDs in the public spec index. Replace comments that cite a historical delta with the current requirement ID where applicable. |
| `docs/v2/traceability.md`, `docs/v2/runbook.md`, `openspec/project.md`, `openspec/AGENTS.md`, `docs/README.md` and `docs/v1/README{,.ru}.md` in the v2 tree | Internal implementation and owner references, deployment examples, old execution evidence and navigation between releases | Keep public navigation, requirements-to-test evidence and operational procedures. Replace the imported traceability commentary with verified requirement, code and test references. Rewrite rollout examples using configured values. Keep the historical v1 navigation consistent with the public Git refs and review links after exclusions. |
| `deploy/{ingress,host,effectors,query-effectors}.yaml`, `deploy/shadow/effectors.yaml` and their tests | Service addresses, namespace assumptions, Secret resource names, projected keys and upstream defaults coupled to the current environment | Keep the base and shadow bundles with neutral examples or documented operator inputs. Preserve per-role secret scoping, file mounts, selectors, readiness, replica policies and storage ownership. Update `deploy/{config,deployments,assets,runbook}_test.go` where the tests pin environment values, preserving the behavioral assertions. The audit found Secret references rather than a tracked Secret payload in these manifests. |
| `deploy/{monitoring.yaml,dashboard.json,dashboard-configmap.yaml}` and `deploy/monitoring_test.go` | Public observability contract and deployment-specific attachment points | Keep the public metrics and dashboards. Review operator CRD prerequisites, runbook links and selectors. Verify the JSON and embedded ConfigMap stay equivalent and monitoring tests continue to assert metric semantics. |
| `procedures/settings/enrichment.yaml`, `procedures/variables/grafana.yaml`, `docs/v2/examples/variables.example.yaml` and the example in the historical enrichment proposal | Pilot alert names, metric expressions and selectors, dashboard and panel identities, catalogue mappings, target labels and service details | Keep a neutral, runnable profile using synthetic inputs on the public tip. Keep the internal pilot and its exact 47-row comparison local. Replace the variables example in place because `internal/effectrt/variables_test.go` reads it from that path. Exercise the replacement through registration, query and generated comment tests. |
| `internal/grafanalib/{ledger,settings,verification,helpers}_test.go`, `internal/effectrt/zz_wf_enrich_loader_test.go` and enrichment, primitive and CLI fixtures | Tests directly embed the internal ledger, pilot profiles, query text or expected substitutions. Some expect the current shipped settings file verbatim. | Preserve structural, equality, parser, coverage, registration, enrichment and pilot-gating tests with public fixture data. The fixed internal inventory and exact internal CI comparison remain in local history, consistent with GRL-21. Verify the public package still checks missing, extra, duplicate or changed rows using synthetic reference data where applicable. |
| `openspec/specs/{migration,storage,process-lifecycle,ingress,grafana-library,enrichment,effector-primitives,commands,ticketing}/spec.md` and the remaining capability documents | Platform and environment assumptions, production URLs or queries, real-looking users and issue IDs, owner or pilot case references | Preserve all active requirement IDs and observable behavior. Use operator parameters, neutral examples and stable cross-references. Remove internal rollout evidence and profile-specific examples. Keep the v2.0 migration boundary and v2.1 legacy decision. Preserve the storage, deduplication, access control, command and runtime contracts when changing public examples. |
| `procedures/settings/{ticket,commands}.yaml`, inherited `procedures/now/ticket.yaml`, `verification/docker/` and project, identity and HTTP fixtures across `cmd/`, `internal/`, `deploy/` and `tools/` | Project defaults, issue fixtures, user lists, test credentials, and non-reserved hostnames. The active v2 ticket settings, effector project allowlist and clean workload test must agree. | Make approved fixture values consistent across settings, examples, test doubles and expectations in the public v2 tip. Preserve the principal model, allowlist checks, API grammar, event IDs and write counts. Keep literal secret-shaped fixtures only where a test requires them and make them unmistakably synthetic. Patch the inherited Docker README to stand on its own. |
| `internal/effectrt/zz_wf_enrich_loader_test.go`, `internal/grafanalib/verification_test.go`, `internal/modules/enrich/zz_a3s1_links_windows_engine_test.go`, `internal/natsx/natsx_test.go`, `internal/telemetry/obs12_test.go` | Credential-bearing URL scanner hits from rejection or redaction tests | Keep these negative checks with synthetic literals. The checked provider-token and private-key signatures returned no matches. Audit any newly introduced examples and the assembled tree before publication. |
| `procedures/later/` and `procedures/templates/runbook-procedure.later.yaml` inherited by the working v2 tree | Unfinished v1 prototypes with mixed reusable examples and private environment bindings | Keep environment-bound examples local for v2. Retain generic concepts in a neutral roadmap if approved. Their disposition changes only the v2 tip. The approved historical v1 snapshot is already fixed. |
| `go.mod`, corresponding imports, Git metadata and the future publication remote | Organization identity, repository ownership and release destination | Confirm the public module path and author metadata before assembly. A module path change needs coordinated import and test updates. Preserve Apache 2.0 licensing. Confirm the destination separately under Y-3-1434. |

### Checks for Y-3-1451 and the publication history

1. Approve the list of local-only paths and the public profile and fixture replacements before editing the publication tree. Recheck code and test readers of files being moved, including the variables example, runbook command parser and configuration assertions. Keep the working `v2` and internal audit intact.
2. Verify relative paths and anchors in the final retained docs. Check all 471 active requirement IDs, reserved IDs and by-ID code references after removing historical commentary. Re-scan manifests, examples, code, comments and docs in the exact public tree without exposing matching values in the output.
3. Render and parse both Kustomize bundles. Run targeted deployment, generator, loader and fixture tests, both Go modules in Docker, and the clean bootstrap and workflow with the neutral enrichment profile. Confirm the public README and install guide lead to the same test entry points.
4. Verify the two public commits using their actual tree IDs and author metadata. Content kept in the historical root remains reachable from v2 even after its paths are removed from the tip. If review identifies a disclosure in the approved root, record it as a publication decision and leave the historical snapshot intact pending owner direction.
