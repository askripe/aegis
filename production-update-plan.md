# Aegis production update and verification plan

## 1. Objective and status

This plan prepares a controlled update of the current aegis checkout in the production Kubernetes installation and proves that the rebuilt version preserves the accepted v1 behaviour. It is an execution checklist, not authorization to change the cluster.

Plan status: **Phases 1–8 complete. Gate P9 accepted with documented evidence limitations.**

The production baseline below comes from `/Users/akulikov/cbridge.alerts/aegis/flow_fact.md` and the completed S6.8/S6.9 records. It is historical evidence and must be confirmed read-only before deployment:

| Property | Recorded baseline |
|---|---|
| Kubernetes context | `ak8seu51` |
| Namespace | `aegis` |
| Application release | `aegis-core`, revision 6 |
| NATS release | `aegis-nats`, revision 1 |
| Application image | `registry/base/aegis:v0.5.0` |
| Image digest | `sha256:06ec3ee9a9704ec9ca91ca6fa145a8bccf43005a62007eb11a07c5e7efddb303` |
| Deployed source baseline | `742cd94` for the v0.5.0 build; later test-document corrections through `30e0507` |
| Procedures path | `/etc/aegis/procedures` |
| Core replicas | 1 |
| NATS topology | one StatefulSet Pod in the POC installation |
| Last full evidence | S6.9: EQ-1 through EQ-7 passed, with the documented final-newline deviation |

The current checkout descends from `742cd94`. Since that deployment, `procedures/now/`, `go.mod`, and `go.sum` have not changed. Go production files and the Dockerfile were touched by the documentation migration to replace comments and source references; the plan nevertheless treats the resulting image as a new candidate and proves equivalence instead of assuming a comment-only change cannot affect the artifact.

## 2. Safety rules

1. Keep application rollout, NATS changes, helm-unified upgrade, procedure changes, configuration changes, secret rotation, and ingress changes as separate operations. This rollout changes only the aegis image and the Deployment strategy from implicit `RollingUpdate` to explicit `Recreate`.
2. Use an immutable candidate tag and record its registry digest. Never deploy `latest` or an unverified mutable tag.
3. Do not delete, rename, purge, or recreate the `AEGIS` stream, `aegis` KV bucket, `aegis_records` KV bucket, or durable consumers during an application update.
4. Do not print Secret values, Authorization headers, production webhook bodies, unrestricted environment output, or unrelated KV data into evidence.
5. Every phase has an explicit gate. A failed criterion stops the rollout; it is not waived by a green build or successful Helm command.
6. Commit, image push, production deployment, synthetic production traffic, YouTrack state changes, and rollback are separate operator actions.
7. Preserve the v0.5.0 image by digest and Helm revision 6 until the observation window and final acceptance are complete.
8. Do not run Go or Python on the host. Go compilation, tests, validation, and helper commands run in Docker with the repository toolchain. Python is not currently required; if a later check needs it, stop and approve a version-pinned container image before running it. A host-language run is diagnostic only and is not gate evidence.

## 3. Variables decided before execution

Record these values in the execution record before any image push:

| Variable | Required value |
|---|---|
| Candidate Git commit | clean, committed revision selected by the owner |
| Candidate image tag | new immutable release tag selected by the owner |
| Candidate image digest | result of the verified registry push |
| Deployment values file | exact local file reconciled with live revision 6 |
| Helm chart source/version | the same source and version used by the live release unless separately approved |
| Observation window | owner-approved duration covering at least one normal Alertmanager traffic interval |
| Synthetic test permission | whether a unique production alert and YouTrack issue may be created |
| Rollback authority | named operator and the exact rollback command reviewed before rollout |

### Approved execution controls for Phases 2–5

| Area | Approved control |
|---|---|
| Phase 2 local authority | complete the remaining checks inside Compose project `aegis-v1-verification`, including disposable containers, network, NATS volume, local webhooks, restarts, and final cleanup |
| Corrections during verification | harness-only corrections and reruns may proceed; documentation changes require owner discussion; any production-code/specification mismatch stops execution for a detailed report |
| Phase 3 local cluster | context `orbstack`, namespace `aegis-v1-verification`; candidate/baseline image loading, local rollout, rollback, and deletion are confined to that namespace |
| Deployment sources | read-only `/Users/akulikov/cbridge.alerts/aegis/values/aegis-core.yaml` and helm-unified 4.4.0 under `/Users/akulikov/cbridge.alerts/aegis/tasks/s14/chart/helm-unified/` |
| Working evidence | ignored `verification/deployment/work/`; Git contains only reviewed safe scripts, manifests, and summaries |
| Production reads | operator-run blocks against context `ak8seu51`, namespace `aegis`, releases `aegis-core` and `aegis-nats` |
| Recovery evidence | obtain a fresh NATS backup/restore point for Gate P4 |
| Registry target | `registry.nexus.dev.pl.spotwa.re/registry/base/aegis:v0.5.1`; do not update `latest`; reuse the existing local Docker auth source |
| Rollout mechanics | one-replica `Recreate`; `--wait --timeout 10m`; no NATS, chart, configuration, procedure, Secret, or ingress change |
| Primary rollback | operator runs `helm rollback aegis-core 6 --wait --timeout 10m` on `ak8seu51`, then verifies the Pod, image digest, NATS resources, and consumers |

### Gate P0 — scope approval

Pass only when the owner approves the candidate commit, image tag, unchanged-input scope, synthetic-test policy, observation window, and rollback authority.

Status: **passed**. Candidate `fb7e198`, tag `v0.5.1`, 30-minute observation window, production synthetic test permission, and owner-operated rollback were approved before candidate verification. During Phase 3 preflight, the owner expanded the change scope from image-only to image plus explicit `Recreate` strategy to satisfy the accepted v1 no-overlap deployment contract.

## 4. Phase 1 — candidate and change-set verification

- [x] Confirm the checkout is clean and record `git rev-parse HEAD`.
- [x] Review `git diff --stat 742cd94..<candidate>` and the complete production-file diff.
- [x] Confirm no unintended changes under `procedures/now/`, `go.mod`, or `go.sum`.
- [x] Confirm the Dockerfile still builds `cmd/aegis` with `CGO_ENABLED=0`, `-trimpath`, and the expected Go toolchain, runtime base image, UID, entrypoint, and CA data.
- [x] Run `go test ./...` inside `golang:1.26.10-alpine`, with the repository mounted read-only and Docker-backed caches, and retain the package summary.
- [x] Run the procedure loader/CEL validation inside the same Go container and confirm the active inventory remains four procedures and two modules.
- [x] Build the Linux/amd64 candidate image from the recorded commit using Docker, without uncommitted files.
- [x] Record image configuration, architecture, entrypoint, runtime UID, local digest, and a startup-failure smoke test with a deliberately absent config.
- [x] Compare the candidate build recipe with v0.5.0 and explain every difference before continuing.

### Gate P1 — candidate accepted

Pass criteria: the full test suite succeeds; the active procedure and dependency inputs are unchanged; the image has the expected contract; and every executable-source or build-recipe difference has a reviewed explanation.

Status: **passed**. The owner accepted the evidence and the non-regression amd64-emulation deviation recorded in [`production-update-record.md`](production-update-record.md).

## 5. Phase 2 — isolated local equivalence

Run the candidate outside production using local Docker or local Kubernetes, a disposable file-backed JetStream instance, and a controlled YouTrack double or dedicated test project. Do not reuse the production context or production NATS credentials. Any Go or Python command referenced by the linked verification guide runs in a container under rule 8 rather than on the host.

Status: **complete**. The Docker-only run used candidate commit `fb7e19897ae5248f892f39be901cea7cb96c61b3` and local image digest `sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126`. Repository, black-box, restart, delivery, and controlled-fault checks passed. Two harness-only defects were corrected in commit `f22f671`: the nats-box entrypoint and expected disconnected-client handling in the YouTrack double. The regression checks passed, and the disposable Compose containers, network, and NATS volume were removed. No Kubernetes context, registry, or external system was accessed.

- [x] Execute [`docs/v1/operations/verification.md`](docs/v1/operations/verification.md) from repository tests through restart persistence.
- [x] Verify startup order: configuration/procedure load, NATS connection, stream and buckets, consumers `linking`, `closure`, `ticket`, then listener readiness.
- [x] Verify one firing alert creates a record, event, link, membership, issue, ticket index, and attached ticket id.
- [x] Verify repeated firing reuses the open episode and adds the expected comment.
- [x] Verify resolved callback closes the matching open link and the next firing opens a new episode.
- [x] Verify malformed JSON, wrong method, wrong path, trailing slash, oversized body, missing record, missing link, and stale/duplicate callback behaviour.
- [x] Verify NATS redelivery, `InProgress`, maximum delivery termination, restart persistence, and compatible reuse of existing resources.
- [x] Verify controlled YouTrack timeouts, non-success responses, redirects, and recovery without leaking tokens or bodies.
- [x] Stop and restart the candidate against the same local NATS volume; confirm state, consumer configuration, and processing continue correctly.

### Gate P2 — local equivalence accepted

Pass criteria: all repository and black-box checks pass; no undocumented output or state difference exists; and the local evidence identifies the exact candidate commit and image digest.

Status: **passed**. The owner explicitly accepted Gate P2 on 2026-11-20. The complete evidence and deviations are recorded in [`production-update-record.md`](production-update-record.md).

## 6. Phase 3 — render and rollback rehearsal

Status: **complete**. Preflight found that the historical and live revision-6 values omit `strategy`, which makes Kubernetes use `RollingUpdate` and permits temporary Pod overlap. This conflicts with the accepted v1 deployment contract. The owner approved explicit `strategy.type: Recreate` and the corresponding scope expansion before render or cluster mutation. Live values and the redacted live manifest matched the historical helm-unified 4.4.0 render. The production candidate render and local baseline-to-candidate-to-baseline rollback passed, and the disposable namespace was deleted.

- [x] Obtain the live revision-6 values read-only and compare their parsed structure with the local deployment values without displaying secrets.
- [x] Stop if live values, chart version, image, replica count, procedure mounts, ConfigMaps, Secrets, ingress, or rollout strategy differ from the recorded baseline.
- [x] Change only the image tag or digest and Deployment strategy to `Recreate` in a working copy of the reconciled values.
- [x] Render with the same helm-unified chart version as production.
- [x] Review the full manifest diff. Expected changes are the image reference, Deployment strategy, and chart-generated rollout checksum or metadata caused by those values; application configuration, procedures, Service, Ingress, Secrets, RBAC, security context, probes, and NATS resources must remain unchanged.
- [x] Confirm v0.5.0 is still retrievable by its recorded digest.
- [x] Rehearse the candidate-to-v0.5.0 rollback in local Kubernetes with the same one-replica strategy and persistent local NATS volume.
- [x] Confirm rollback restores the old image and keeps stream, KV, consumers, and accepted state readable.

### Gate P3 — manifest and rollback accepted

Pass criteria: rendered changes are limited to the approved image update, the old image is retrievable, and local rollback succeeds without data migration.

Status: **passed**. The owner explicitly accepted Gate P3 on 2026-11-20 after reviewing the live reconciliation, render diff, and rollback evidence.

## 7. Phase 4 — production read-only preflight

The operator runs one evidence script against the explicit context and namespace. It must start by printing and validating the selected context, server, namespace, timestamp, candidate commit, candidate digest, and expected live baseline.

Status: **complete**. The read-only operator script is [`verification/deployment/production-preflight.sh`](verification/deployment/production-preflight.sh). The successful run at `2026-11-20T10:50:34Z` collected healthy runtime, traffic, NATS metadata, and fresh backups without production mutation. It also proved that the Helm release manifest specifies NATS storage class `vsphere-sc`, while the actual StatefulSet template and Bound PVC use `dell-sre-ld5`. The owner confirmed this was an intentional infrastructure migration and accepted the live storage class as the current production baseline. Helm-state reconciliation remains a separate future NATS operation and is not part of the application rollout.

Read-only evidence must include:

- [x] `helm -n aegis list` and release history for `aegis-core` and `aegis-nats`;
- [x] `kubectl -n aegis get deploy,sts,pods,pvc,svc,ingress` with readiness, restarts, images, and age;
- [x] the live aegis image ID and rendered values structure;
- [x] deployment strategy, desired/available replicas, readiness probe, termination grace, ConfigMap and Secret names, and volume mounts;
- [x] stream and KV metadata, storage type, TTL, replica count, and resource names;
- [x] durable consumer filters, creation times, pending, ack-pending, redelivered, AckWait, MaxDeliver, and MaxAckPending;
- [x] recent structured application logs and warning/error counts without webhook bodies;
- [x] a current NATS backup/restore point or an explicit deployment-owner decision that the existing recovery evidence is sufficient;
- [x] ingress reachability and non-mutating wrong-method/wrong-path checks;
- [x] confirmation that normal Alertmanager traffic is processing before the rollout.

### Gate P4 — production baseline accepted

Pass criteria: Helm releases are deployed; Deployment and StatefulSet are ready; Pods are Ready with no unexpected restarts; PVCs are Bound; consumers are not accumulating work; logs show no unexplained failures; and the live state matches the reconciled values. Any drift creates a new decision point and stops this plan.

Status: **passed with an accepted deviation**. The owner explicitly accepted Gate P4 on 2026-11-20 after confirming that the NATS migration to `dell-sre-ld5` was intentional. The application rollout must not modify NATS or attempt Helm-state reconciliation.

## 8. Phase 5 — image publication and production rollout

Image publication is one operator block. Deployment is a later, separate operator block after the registry digest and final render have been reviewed.

Status: **complete**. The operator script [`verification/deployment/publish-candidate.sh`](verification/deployment/publish-candidate.sh) published only `v0.5.1` and verified registry read-back as the tested digest `sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126` with a Linux/amd64 payload. It did not update `latest`. The final production values pin both tag and digest and render only the approved image, `Recreate`, and generated checksum changes. The separate rollout completed as Helm revision 7 and passed the corrected verify-only checks; Gate P6 remains subject to explicit owner acceptance.

### Image publication block

- [x] Tag the already tested local image with the approved immutable tag.
- [x] Push it to the existing registry.
- [x] Read it back by manifest digest and prove the registry digest matches the approved candidate.
- [x] Update the reconciled values with that immutable reference and render once more.

### Gate P5 — published artifact accepted

Pass criteria: registry read-back matches the tested candidate and the final render contains only the approved image, `Recreate`, and generated checksum changes.

Status: **passed**. The owner explicitly accepted Gate P5 on 2026-11-20 after reviewing publication evidence and the final immutable render.

### Rollout block

Status: **executed and verified; Gate P6 awaits owner acceptance**. [`verification/deployment/rollout-candidate.sh`](verification/deployment/rollout-candidate.sh) upgraded only `aegis-core` from revision 6 to revision 7 during `2026-11-20T14:24:17Z`–`14:24:35Z`. Kubernetes events prove `Recreate` ordering: the old Pod was removed before the replacement was created. The corrected verify-only run then confirmed one Ready candidate Pod on the approved index digest, zero restarts, matching values and manifest hashes, unchanged healthy NATS/PVC state, resource reuse, ordered consumer startup, listener readiness, and continued normal traffic. [`verification/deployment/rollback-candidate.sh`](verification/deployment/rollback-candidate.sh) remains prepared but was not invoked.

- [x] Run the reviewed Helm upgrade against explicit context `ak8seu51` and namespace `aegis` with a bounded timeout and wait for readiness.
- [x] Record the new Helm revision and rollout timestamps.
- [x] Do not change `aegis-nats` or any NATS resource.

The current one-replica Deployment previously used implicit `RollingUpdate`. Phase 3 preflight found that its temporary Pod overlap is outside the accepted v1 deployment model. This rollout therefore adds explicit `Recreate` semantics so the old process terminates before the replacement starts.

### Gate P6 — rollout mechanics complete

A zero Helm exit code is necessary but insufficient. Continue only after the cluster verification in Phase 6.

Status: **passed**. Helm revision 7 is deployed, the application and NATS workloads are Ready with zero restarts, the immutable candidate digest is running, the `Recreate` ordering is proven, NATS identity is unchanged, and the final verify-only evidence passed checksum validation. The owner explicitly accepted Gate P6 on 2026-11-20.

## 9. Phase 6 — immediate production verification

Status: **complete**. The operator-run read-only script [`verification/deployment/verify-production-health.sh`](verification/deployment/verify-production-health.sh) completed at `2026-11-20T17:02:45Z`. All live ConfigMap data matched the approved manifest, NATS stream and consumer configuration matched P4 with zero backlog or redelivery, ingress contract probes returned `405/404`, and 403 normal webhooks completed without WARN or ERROR. No synthetic alert was sent.

- [x] Confirm `helm -n aegis list` shows both releases deployed and the expected new `aegis-core` revision.
- [x] Confirm `kubectl -n aegis get pods,sts,pvc` shows every expected object Ready or Bound, with nothing Pending, Init-blocked, Error, or CrashLoopBackOff.
- [x] Confirm the sole aegis Pod uses the approved registry digest, is Ready, and has zero unexpected restarts.
- [x] Confirm the old Pod has terminated cleanly and the Deployment has converged to one available replica.
- [x] Confirm startup logs show NATS connected, the existing stream and buckets reused, consumers started in dependency order, and listener readiness, with no `start failed` or consumer-loop termination.
- [x] Compare mounted configuration and all six active procedure/module files with the approved inputs, treating the known final-newline rendering difference consistently.
- [x] Confirm stream, bucket, and consumer configuration is unchanged from P4.
- [x] Compare pending, ack-pending, redelivered, and abandoned-message evidence with P4; investigate any increase before synthetic testing.
- [x] Repeat non-mutating ingress method/path checks.
- [x] Confirm normal production alerts continue to be stored and processed without a new error pattern.

### Gate P7 — application healthy

Pass criteria: all Kubernetes objects are healthy, the approved digest is running, startup and mounts match the candidate, NATS state is compatible and stable, and normal traffic continues. Otherwise execute the reviewed rollback block.

Status: **passed**. Every Phase 6 criterion passed, all retained evidence checksums verified, and the owner explicitly accepted Gate P7 on 2026-11-20. Phase 7 has not started.

## 10. Phase 7 — controlled production equivalence

This phase mutates production state and may create a real YouTrack issue and comments. Run it only with the explicit synthetic-test approval recorded at P0. Use a globally unique alert name and retain its record, sequence, link, episode, and issue identifiers.

Status: **complete**. For `AegisV1ProductionVerify-20261120T181006Z`, the installed workflow closed `SRE-1248`, the duplicate callback left the closed link intact, and a new firing opened episode `90883` on `SRE-1249`. After the NATS move, the operator sent the stale callback for `SRE-1248` separately. It returned HTTP 200 and a read-only KV check confirmed that episode `90883` remained open on `SRE-1249`. See [execution record](production-update-record.md).

- [x] Submit one firing test alert through the same authenticated ingress path used by Alertmanager.
- [x] Confirm record persistence, `aegis.alert`, new link/episode, membership, issue creation, ticket index, and ticket attachment.
- [x] Submit a repeated firing alert and confirm the same episode receives one expected comment rather than a second issue.
- [x] Resolve through the installed YouTrack workflow and confirm that the open link closes.
- [x] Check duplicate and stale callbacks against the test ticket.
- [x] Submit a new firing alert and confirm a new episode and expected ticket behaviour.
- [ ] Independently audit unrelated production state. The submitted requests and targeted evidence were scoped to the test identity. A system-wide audit was not performed.
- [x] Record the retained test artifacts without deleting production NATS evidence.

If production mutation is not approved, replace this phase with observation of naturally occurring traffic and explicitly record that end-to-end synthetic equivalence was not rerun.

### Gate P8 — behavioural equivalence accepted

Pass criteria: the approved S6.9 flow remains equivalent, no duplicate external effect or stale-state transition is observed, and every test artifact is traceable to the unique test identity.

Status: **accepted by the owner on 2026-11-25**.

## 11. Phase 8 — observation and completion

Status: **complete (read-only)**. The execution record distinguishes the revision 7 rollout evidence from the revision 8 observation on the new NATS deployment.

The 2026-11-25 snapshot confirmed readiness, the candidate digest, healthy JetStream replicas, zero consumer backlog and redelivery, and continued normal traffic. Ingress-controller status rates and the exact historical T+15-minute snapshot remain unverified. See [execution record](production-update-record.md#phase-8--read-only-observation).

At rollout completion, after 15 minutes, after the approved observation window, and after at least one normal Alertmanager traffic interval, capture:

- Deployment readiness, Pod restarts, image digest, and Helm status;
- application warning/error counts and startup/termination anomalies;
- consumer pending, ack-pending, redelivered, and abandoned-message evidence;
- NATS stream and bucket health;
- ingress success/error rate for aegis paths;
- created issue/comment rate and any suspected duplicates;
- current processing evidence for normal production alerts.

### Gate P9 — rollout accepted

Pass criteria: no rollback trigger fired, no backlog or redelivery trend appeared, no duplicate or missing external effect was found, and the owner explicitly accepts the evidence. Only then may the previous image and rollback material leave the immediate rollback window.

Status: **accepted by the owner on 2026-11-25**. The decision explicitly accepts the missing independent ingress-controller success/error rate and the missing exact historical T+15-minute snapshot. The consumer observations remain a point-in-time sample.

## 12. Rollback plan

Rollback triggers include:

- Pod not Ready, repeated restart, startup failure, or failure to reuse existing NATS resources;
- ingress regression or sustained webhook non-success responses;
- consumer backlog, redelivery, or abandonment above the P4 baseline without an understood traffic explanation;
- missing, duplicate, or corrupt link/ticket/closure transition;
- unexpected change to stream, KV, consumer, configuration, procedures, Secret wiring, Service, or Ingress;
- inability to complete P7 within the bounded verification window.

The reviewed rollback block restores the v0.5.0 image by digest using the reconciled values or rolls `aegis-core` back to the confirmed prior Helm revision. It does not roll back `aegis-nats`, delete state, or undo external YouTrack effects.

After rollback, repeat P6 and compare NATS and traffic evidence with P4. If rollback cannot restore readiness without changing persistent state, stop and preserve evidence for incident handling; do not delete or recreate JetStream resources.

## 13. Execution record

Create one adjacent execution record when the plan is run. It must contain:

- approvals and gate decisions P0 through P9;
- old and new Git commits, image tags, image digests, and Helm revisions;
- chart source/version and hashes of the reconciled values, configuration, and six active procedure files;
- timestamps and links or paths to local tests, render diff, registry proof, preflight, rollout, cluster health, NATS metadata, logs, synthetic test, observation, and rollback evidence;
- every deviation, its disposition, and the owner decision;
- final result: accepted, rolled back, or stopped before deployment.

The record must remain sufficient to explain the rollout without consulting the Claude session history.
