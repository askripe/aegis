# Aegis production update execution record

## Status

The production update is accepted with documented evidence limitations. Phases 1–8 are complete and Gate P9 is accepted. The candidate image remains deployed under `aegis-core` revision 8 after a subsequent NATS topology change.

## Approved scope

| Item | Decision |
|---|---|
| Candidate commit | `fb7e19897ae5248f892f39be901cea7cb96c61b3` |
| Candidate tag | `v0.5.1` |
| Change scope | application image plus explicit `Recreate` Deployment strategy |
| Procedures, dependencies, configuration, Secrets, ingress, chart, NATS | unchanged |
| Observation window | 30 minutes and at least one normal Alertmanager interval |
| Synthetic production test | allowed for future Phase 7 only |
| Rollback authority | owner runs the reviewed rollback block |
| Language tooling | Go and Python only in Docker; Python ran only in the approved immutable container for the controlled double |
| Phase 2 authority | complete disposable Docker verification and cleanup without intermediate approval |
| Verification corrections | harness-only fixes may proceed; documentation changes require discussion; production-code/specification mismatch stops execution for a detailed report |
| Phase 3 cluster | local `orbstack`, namespace `aegis-v1-verification` only |
| Deployment sources | old workspace values and helm-unified 4.4.0 are read-only inputs copied into the current ignored work area |
| Raw deployment work | ignored `verification/deployment/work/`; only safe reviewed artifacts are committed |
| Production reads | owner runs prepared blocks against `ak8seu51/aegis`, releases `aegis-core` and `aegis-nats` |
| Gate P4 recovery evidence | fresh NATS backup/restore point required |
| Registry target | `registry.nexus.dev.pl.spotwa.re/registry/base/aegis:v0.5.1`; no `latest`; reuse existing local auth |
| Rollout mechanics | one-replica `Recreate` with `--wait --timeout 10m`; image-and-strategy change |
| Primary rollback | owner runs `helm rollback aegis-core 6 --wait --timeout 10m`, then verifies Pod, digest, NATS resources, and consumers |

## Phase 1 — candidate and change-set verification

### Source state

- Candidate was built from a clean checkout at `fb7e19897ae5248f892f39be901cea7cb96c61b3` on branch `main`.
- Deployed source baseline `742cd94` is an ancestor of the candidate.
- `procedures/now/`, `go.mod`, and `go.sum` are byte-unchanged from `742cd94`.
- The nine commits touching Dockerfile or Go files after `742cd94` are documentation-migration commits.
- Dockerfile instructions are unchanged; only its explanatory comments and specification reference changed.
- A Docker-only lexical comparison of every non-test Go package found identical token multisets after excluding comments, whitespace, source positions, and filenames. Production executable logic is unchanged.
- Non-comment test changes were reviewed separately. They rename test/helper identifiers, subtest labels, and failure text while retaining assertions, inputs, branches, expected calls, and timeouts.

### Toolchain and base images

| Artifact | Recorded identity |
|---|---|
| Docker client/server | `28.0.1` / `29.8.2` |
| Go build image | `golang@sha256:87c65a688975c0b1d4585d204874c45ca78354670e3a5f11368c5a492303d696` |
| Go toolchain | `go1.26.10` |
| Runtime base | `alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc` |

### Docker-only tests

The repository was mounted read-only and Go caches were inside the disposable container.

The complete suite passed on the native Docker architecture:

```text
go version go1.26.10 linux/arm64
go test ./...: PASS
```

All packages passed, including `cmd/aegis`, `internal/core`, `internal/natsx`, `internal/procedure`, `internal/runner`, `internal/ticket`, and `internal/youtrack`.

An additional full run under `linux/amd64` emulation passed every package except two invocations of the same `fifo_signal_before_config` scenario. The emulation layer did not deliver `SIGTERM` to an amd64 child blocked while opening a FIFO before the test's ten-second deadline. The isolated candidate scenario failed after approximately 11.03 seconds. The same isolated scenario from deployed baseline `742cd94` failed under the identical container and emulation path after approximately 11.04 seconds. This is an environment limitation reproduced on the deployed baseline, not a candidate regression. The native Docker suite exercises and passes this scenario.

### CEL and active inventory

`tools/celcheck` ran in the pinned Go container and returned success:

```text
CHECKED modules/links.yaml expressions 11
CHECKED modules/records.yaml expressions 40
CHECKED closure.yaml expressions 43
CHECKED linking.yaml expressions 46
CHECKED ticket.yaml expressions 59
CHECKED youtrack.yaml expressions 3
```

Inventory: two modules and four procedures.

### Candidate image

The image was built from the clean candidate with:

```text
docker buildx build --platform linux/amd64 --load -t aegis-local:v0.5.1 .
```

| Property | Evidence |
|---|---|
| Local tag | `aegis-local:v0.5.1` |
| Local manifest-list digest | `sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126` |
| Image config digest | `sha256:b0018463886f758cb205df733abdb13b3f289f72ca74ea691e9c85c50a30f509` |
| OS / architecture | `linux/amd64` |
| Runtime user | `10001` |
| Entrypoint | `["aegis"]` |
| Exposed port | `8080/tcp` |
| Time zone | `UTC` |

The deliberate absent-config smoke test exited `1` and produced one structured `start failed` record naming `/nonexistent.yaml`.

### Baseline comparison

Baseline `742cd94` was exported to a temporary directory and built with the same Docker instructions and pinned images as `aegis-local:v0.5.0-baseline`.

The baseline and candidate image contracts are identical. Their binary hashes differ:

| Build | `/usr/local/bin/aegis` SHA-256 |
|---|---|
| baseline | `e9fed819bd7193fe2bb35ed7843877bd73195e91d88ce831f60fe50c254658f3` |
| candidate | `be93752a375944ff7eb5f1ea6fea366754f7fe134d7206931dc48690d2f295ae` |

The difference is consistent with changed source positions retained for Go runtime file/line reporting. The Docker-only token comparison proves that production Go tokens are identical, while the image recipe, module graph, active procedures, and runtime contract are unchanged.

## Gate P1 assessment

| Criterion | Result |
|---|---|
| Clean, recorded candidate | PASS |
| Complete production diff reviewed | PASS |
| Procedures and Go dependencies unchanged | PASS |
| Docker recipe and image contract preserved | PASS |
| Full Docker-only native test suite | PASS |
| CEL validation and active inventory | PASS |
| Linux/amd64 candidate build and smoke | PASS |
| Target-emulation deviation compared with baseline | NON-REGRESSION |

Gate P1 was explicitly accepted by the owner on 2026-11-20. Phase 1 is complete.

## Phase 2 — isolated local equivalence

### Runtime inventory

The read-only inventory recorded:

| Item | Result |
|---|---|
| Docker context | `orbstack` |
| Docker client/server | `28.0.1` / `29.8.2` |
| Docker server platform | Linux/arm64 |
| Candidate image | `aegis-local:v0.5.1`, locally available |
| Baseline images | `aegis-local:v0.5.0` and `aegis-local:v0.5.0-baseline`, locally available |
| NATS image | `nats:2.15.2-alpine`, locally available |
| NATS CLI image | `natsio/nats-box:latest` and `natsio/nats-box:0.18.0`, locally available |
| Current Kubernetes context | `gk8seu52`; configuration inspected only, no cluster request |
| Local Kubernetes context | `orbstack`, available but not selected |
| Standalone YouTrack double or compose harness | absent from the repository at inventory time |

No container, network, volume, configuration, credential, or test state was created by this inventory step.

### Docker-only harness

The owner selected an isolated Docker-only environment. The repository now contains [`verification/docker/`](verification/docker/README.md) with:

- a Compose model for the candidate, file-backed NATS, the controlled YouTrack double, and optional nats-box;
- an isolated eight-key aegis configuration and NATS configuration;
- a standard-library Python double implementing project resolution, issue creation, comments, resolved-state polling, redacted request/state inspection, issue resolution, and queued delay/status/redirect faults;
- ignored local secrets and evidence paths plus a placeholder-only secrets template;
- lifecycle documentation that binds application and control endpoints only to loopback.

The Compose model passed `docker compose config --no-interpolate --quiet`. Its three dependency image references are required variables and cannot silently fall back to mutable tags. At creation time no process, container, network, volume, or local verification state had been created; the subsequent isolated double check is recorded below.

### Approved harness images

| Service | Immutable local reference | Platform |
|---|---|---|
| NATS | `nats@sha256:afae2fdbe2e326c65e1246cb83b9d05d319188734f3bd577ac8072daae78a10f` | Linux/arm64 |
| nats-box | `natsio/nats-box@sha256:abdc9f9f0120bb8adfbf674eb037d1551db55356eb198b7bd4ffed377f6950a6` | Linux/arm64 |
| Python | `python@sha256:5e2bdb1b0d542d5039cffb8181c65930093949194a65c365dfb1b0fe13a4fa5b` | Linux/arm64 |

### Controlled YouTrack double verification

The Python source passed `py_compile` in the approved read-only Python container with no network. Only the double was then started in Compose project `aegis-v1-verification`; neither NATS nor aegis was started.

The isolated loopback test passed:

| Check | Result |
|---|---|
| Health endpoint | PASS |
| Project `SRE` resolution | PASS, internal id `0-0` |
| Issue creation | PASS, readable id `SRE-1` |
| Comment creation | PASS |
| Unresolved poll | PASS, `null` |
| Controlled resolution and resolved poll | PASS, valid epoch milliseconds |
| Queued status fault | PASS, one HTTP 503 response |
| Observable-state redaction | PASS, six API requests with no token or Authorization header |

The one-shot container and Compose network were removed after the check. The ignored `secrets.env` contains disposable local-only values, has mode `0600`, and remains untracked.

### End-to-end Docker run

The complete run used candidate commit `fb7e19897ae5248f892f39be901cea7cb96c61b3` and image digest `sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126`. The isolated Compose project was `aegis-v1-verification`; it used only its private network, controlled YouTrack double, and file-backed NATS volume.

Startup passed in the required order: configuration and procedures loaded, NATS connected, stream and both KV buckets became ready, consumers started as `linking`, `closure`, then `ticket`, and listener readiness followed. The created resources matched the documented stream, bucket, subject, TTL, storage, durable-consumer, filter, acknowledgement, `AckWait`, `MaxDeliver`, and `MaxAckPending` contracts.

The primary black-box flow passed:

- the first firing alert created its record, event, open link, membership, issue, ticket index, and attached ticket id;
- repeated firing reused the open episode and added one comment without creating another issue;
- the resolved Alertmanager event added its expected comment while retaining the open correlated link;
- controlled issue resolution produced the correlated reverse closure;
- a new firing alert opened a new episode and created `SRE-2`;
- a stale closure for the earlier episode and duplicate deliveries were ignored without corrupting current state;
- polling observed issue resolution before the closure comment path and still produced the documented result.

HTTP and missing-state checks passed for malformed JSON, wrong method, wrong path, trailing slash, oversized body, missing record, missing link, and stale or duplicate callbacks. Targeted Go tests in the pinned Go container also passed the oversized and missing-state branches, redelivery, `InProgress`, maximum-delivery termination, redirect, non-success, timeout, and secret-safe logging contracts.

### Delivery, restart, and fault evidence

The candidate stopped cleanly and restarted against the same NATS volume. Existing stream, buckets, and consumers were reused rather than recreated. Consumer delivery floors and KV state were retained, and processing continued after restart.

Controlled YouTrack faults passed for one HTTP 503 response, one HTTP 302 redirect, and one 12-second response delay exceeding the client timeout. Each message recovered through JetStream redelivery and created exactly one eventual issue. Application and double logs contained neither the disposable token nor request authorization data. The final observed test state contained five controlled issues and fifteen recorded YouTrack requests, with no queued fault, fatal consumer termination, or abandoned message. The stream contained 20 messages; all three consumers reported zero pending, zero acknowledgement-pending, and zero redelivered messages at the final barrier.

Two harness-only defects were corrected and committed as `f22f671`:

- the nats-box service now invokes the image's `nats` binary instead of replacing it with an unavailable `sleep` command;
- the controlled double treats `BrokenPipeError` and `ConnectionResetError` after an intentional client timeout as expected disconnects.

The final regression recreated the corrected double, forced a delayed response past the client timeout, and produced no traceback. The corrected nats-box entrypoint started successfully and reported `v0.2.3`.

### Local cleanup

The candidate, NATS, and YouTrack containers were stopped and removed. Compose then removed the project network and named NATS volume. A final `docker compose ps -a` returned no resources, and no volume with the project prefix remained.

## Gate P2 assessment

| Criterion | Result |
|---|---|
| Exact candidate commit and image digest recorded | PASS |
| Repository and targeted container tests | PASS |
| Startup and resource contracts | PASS |
| Primary and repeated firing flow | PASS |
| Reverse closure, new episode, stale and duplicate handling | PASS |
| HTTP and missing-state contracts | PASS |
| Redelivery, `InProgress`, maximum delivery, and restart persistence | PASS |
| Controlled status, redirect, timeout, recovery, and log safety | PASS |
| Harness regressions | PASS |
| Disposable resource cleanup | PASS |

Gate P2 was explicitly accepted by the owner on 2026-11-20. Phase 2 is complete.

## Phase 3 — render and rollback rehearsal

### Accepted scope correction

Preflight found that the historical production values omit `strategy`. The helm-unified 4.4.0 template emits no Deployment strategy in that case, so Kubernetes applies its default `RollingUpdate` behaviour and may temporarily run old and new Pods together. The accepted v1 deployment contract permits one replica and requires replacement without overlap.

Execution stopped before render or Kubernetes mutation. The owner then explicitly approved adding `strategy.type: Recreate` to the candidate values and expanding the rollout scope from image-only to image plus strategy. NATS, chart, application configuration, procedures, Secrets, Service, Ingress, and all other workload settings remain outside the change scope.

### Production render

The historical production values were copied byte-for-byte into the ignored work area; source and copy both had SHA-256 `3602220a6df9c4036a515fde04fcbf5ad6133f672fec57ed1da2eec0fb5c8055`. The copied chart identifies itself as helm-unified `4.4.0`, and its `Chart.yaml` SHA-256 is `9ff3bb749794549b7d079029704997fb533b8061365594cd52e54b3fc2ef9d65`.

Baseline and candidate rendered successfully with Helm 3.16.4. The complete zero-context manifest diff contained only:

- Deployment `strategy.type: Recreate`;
- image tag `v0.5.0` to `v0.5.1`;
- the chart-generated `checksum/values` change caused by those two values.

No Service, Ingress, Secret, RBAC, probe, mount, configuration, procedure, or NATS object changed. Extracted rendered procedure data exactly matched all four files and both modules under `procedures/now/`.

The recorded production baseline image remained readable from the registry by immutable index digest `sha256:06ec3ee9a9704ec9ca91ca6fa145a8bccf43005a62007eb11a07c5e7efddb303`; the index included an amd64 image manifest.

### Local Kubernetes rollback rehearsal

The rehearsal used context `orbstack` and only namespace `aegis-v1-verification`. A single file-backed NATS 2.15.2 StatefulSet used a 256 MiB Bound PVC. Local values replaced environment-specific endpoints and credentials with disposable test values, disabled ingress, and retained the production chart, configuration shape, procedures, one-replica count, probes, mounts, and `Recreate` strategy.

The candidate first created the `AEGIS` stream, `aegis` and `aegis_records` buckets, and durable consumers. A controlled KV key was written before rollback. The Helm history was then built as baseline revision 1 and candidate revision 2. Both revisions became Ready with zero restarts and reused all NATS resources with `created:false`.

`helm rollback aegis-core 1` produced deployed revision 3 and restored `aegis-local:v0.5.0-baseline`. Kubernetes events showed the old ReplicaSet scale to zero before the replacement ReplicaSet scaled to one. After rollback:

- Deployment, NATS StatefulSet, and Pods were Ready, and the PVC remained Bound;
- the baseline Pod had zero restarts and reused stream, buckets, and consumers;
- the controlled KV value remained `candidate-state`;
- consumer creation timestamps were unchanged;
- `linking`, `closure`, and `ticket` had zero pending and zero acknowledgement-pending messages;
- the stream remained file-backed on subject `aegis.>` with one replica and three consumers.

The temporary nats-box Pods were removed. The namespace was then deleted with its application, NATS, network objects, PVC, and test state. A final namespace lookup returned no object.

### Live revision-6 reconciliation

The owner obtained the live release values, computed values, manifest, Helm list, and application history read-only into mode-`0600` files in the ignored work area. No Secret value was printed during reconciliation.

The live user values and historical values produced the same normalized SHA-256 after replacing Secret values: `d5da8efee075cf39f201041d0d6ae4a4ad5c0cb22e7a74de734ae87b346e828e`. Both specify image `v0.5.0`, one Deployment replica, the same three configuration items and mount paths, ingress enabled, the same Secret key names, and no explicit strategy.

The live release inventory showed:

| Release | Revision | Status | Chart |
|---|---:|---|---|
| `aegis-core` | 6 | deployed | helm-unified 4.4.0 |
| `aegis-nats` | 1 | deployed | helm-unified 4.4.0 |

After removing Secret data, the complete live manifest and a fresh historical render had the same normalized SHA-256: `ad290527797247e31a228a142d2f4589b27280f87ca9bc7475122080cc4b44fe`. The live Deployment has image `registry.nexus.dev.pl.spotwa.re/registry/base/aegis:v0.5.0`, one replica, implicit strategy, disabled service-account token mounting, the documented TCP probes, the expected three ConfigMap mounts, and two environment Secret references. Service, Ingress, ConfigMaps, and Secret key names matched the render. All four live procedures and both modules matched `procedures/now/` byte-for-byte.

The only deployment-contract deviation is the already identified implicit `RollingUpdate`. It is resolved in the approved candidate render by adding `strategy.type: Recreate`; no unplanned live drift was found.

## Gate P3 assessment

| Criterion | Result |
|---|---|
| Live revision-6 values and chart reconciled without displaying secrets | PASS |
| Historical and live redacted manifests match | PASS |
| Candidate diff limited to image, `Recreate`, and generated checksum | PASS |
| v0.5.0 immutable registry digest retrievable | PASS |
| Local baseline-to-candidate rollout | PASS |
| Local Helm rollback to baseline | PASS |
| No Pod overlap under `Recreate` | PASS |
| NATS stream, KV, consumers, and PVC state preserved | PASS |
| Disposable namespace cleanup | PASS |

Gate P3 was explicitly accepted by the owner on 2026-11-20. Phase 3 is complete; Phase 4 preparation then started.

## Phase 4 — production read-only preflight

The repository contains [`verification/deployment/production-preflight.sh`](verification/deployment/production-preflight.sh), an operator-run read-only evidence script for context `ak8seu51` and namespace `aegis`. It captures Helm and Kubernetes health, manifests and values into ignored files, structured application logs and flow counts, authenticated non-mutating ingress checks, NATS stream/KV/consumer metadata through a local port-forward, and fresh snapshots of the application stream and both KV streams. It creates no Kubernetes object and does not print Secret values.

Two initial script runs stopped before backup because the pinned NATS CLI image required an explicit `nats` entrypoint and did not support JSON output for `kv info`. These were local harness defects. The corrected final run completed at `2026-11-20T10:50:34Z`; the partial evidence directories are excluded from gate evidence.

### Healthy runtime evidence

- `aegis-core` revision 6 and `aegis-nats` revision 1 are deployed with helm-unified 4.4.0.
- The core Deployment and NATS StatefulSet are each Ready `1/1`; both Pods are Running and Ready with zero restarts; the 5 GiB NATS PVC is Bound.
- The core Pod runs the recorded v0.5.0 registry digest `sha256:06ec3ee9a9704ec9ca91ca6fa145a8bccf43005a62007eb11a07c5e7efddb303`; NATS runs 2.11.4.
- Authenticated non-mutating ingress probes returned `405` for the wrong method and `404` for the trailing-slash path.
- The 24-hour core sample contained 10,655 structured records: 10,650 INFO and five WARN, with no ERROR, startup failure, stopped consumer, abandoned message, or store-property mismatch.
- Normal traffic remained active through the evidence timestamp: 3,550 webhooks stored and linked, 3,547 comments, and three tickets. One ticket delivery hit a transient YouTrack timeout and recovered; current consumer state has zero pending, acknowledgement-pending, and redelivered messages. Four refusal warnings are the expected ingress probes from the evidence attempts.

### NATS and recovery evidence

The `AEGIS` stream is file-backed on `aegis.>`, has one replica, three consumers, and 87,835 messages at the snapshot. `KV_aegis` is file-backed with no TTL; `KV_aegis_records` is file-backed with a seven-day TTL. All three active consumers retain the expected filter, new-delivery policy, explicit acknowledgement, 30-second acknowledgement wait, maximum 20 deliveries, and maximum acknowledgement pending 1. Each has zero pending, acknowledgement-pending, and redelivered messages and one waiting pull.

Fresh checked backups completed for `AEGIS`, `KV_aegis`, and `KV_aegis_records`. The ignored backup directory contains six files, occupies approximately 16 MiB compressed, and has a SHA-256 manifest. The CLI reported approximately 16 MiB, 20 MiB, and 99 MiB uncompressed respectively.

### Redacted reconciliation and drift

Core live values and the historical source have the same redacted normalized SHA-256 `d5da8efee075cf39f201041d0d6ae4a4ad5c0cb22e7a74de734ae87b346e828e`; their redacted manifests both hash to `ad290527797247e31a228a142d2f4589b27280f87ca9bc7475122080cc4b44fe`.

NATS live values and the historical source have the same redacted normalized SHA-256 `7f2ee87289d66b7bf9e727682d978a9422cdbd5e66c969c3770de879b42e91de`; their redacted Helm manifests both hash to `1a1800358be14028e6b168b8145612961875f010eff8a77bd147fb413294d6c1` and specify storage class `vsphere-sc`.

The actual NATS StatefulSet volume-claim template and Bound PVC instead use `dell-sre-ld5`. The StatefulSet and PVC were created on 2026-11-11, while Helm revision 1 dates to 2026-10-28. The StatefulSet's `kubectl.kubernetes.io/last-applied-configuration` annotation also contains `dell-sre-ld5`, proving that this is a separate apply outside the stored Helm release manifest rather than API defaulting.

The owner confirmed that the 2026-11-11 migration to `dell-sre-ld5` was intentional. The actual storage class is accepted as the current production baseline. Reconciliation of the stored Helm release manifest with that baseline is deferred to a separate NATS operation; the application rollout must not apply, upgrade, restart, or otherwise modify `aegis-nats`.

## Gate P4 assessment

| Criterion | Result |
|---|---|
| Helm releases deployed | PASS |
| Deployment, StatefulSet, and Pods Ready with zero restarts | PASS |
| PVC Bound and NATS healthy | PASS |
| Core values and manifest reconciled | PASS |
| NATS values and manifest reconciled | ACCEPTED DEVIATION: intentional out-of-Helm storage migration |
| Consumer configuration and backlog | PASS |
| Recent logs and normal traffic | PASS |
| Non-mutating ingress checks | PASS |
| Fresh NATS backup and checksums | PASS |

Gate P4 was explicitly accepted by the owner on 2026-11-20 with the documented NATS storage-class deviation. Phase 4 is complete.

## Phase 5 — image publication

The operator-run [`verification/deployment/publish-candidate.sh`](verification/deployment/publish-candidate.sh) uses the existing scoped Docker authentication, verifies `aegis-local:v0.5.1` as Linux/amd64 with entrypoint `aegis`, UID `10001`, and tested digest `sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126`. It refuses a pre-existing `v0.5.1` tag with any other digest, never updates `latest`, and verifies registry read-back before producing ignored evidence.

The first operator run pushed `registry.nexus.dev.pl.spotwa.re/registry/base/aegis:v0.5.1` successfully, and Nexus reported digest `sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126`. Its post-push read-back stopped because the scoped Docker configuration did not expose the `buildx` plugin. A standard Docker read-back then required an explicit `linux/amd64` platform on the local arm64 host. Both were harness-only corrections committed before the final run; neither retry republished the existing matching tag.

The successful evidence directory passed all checksum verification. Registry read-back returned the exact tested top-level digest. The OCI index contains one Linux/amd64 image manifest and one platform-unknown provenance manifest. The tested local image remained Linux/amd64 with entrypoint `aegis` and UID `10001`. `latest` was not updated.

Final production values use:

```text
registry.nexus.dev.pl.spotwa.re/registry/base/aegis:v0.5.1@sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126
```

The final values SHA-256 is `0125045570449d5f69753c6db3c1734f33a1d5f2d1f5b7a37a3c75ecef38b37a`. Helm lint passed. The full manifest diff against the live baseline render contains only the immutable image reference, `strategy.type: Recreate`, and the chart-generated `checksum/values` update. No configuration, procedure, Secret, Service, Ingress, RBAC, probe, mount, or NATS object changed.

## Gate P5 assessment

| Criterion | Result |
|---|---|
| Tested local image contract | PASS |
| Immutable `v0.5.1` publication | PASS |
| Registry digest equals tested digest | PASS |
| Linux/amd64 payload present | PASS |
| `latest` unchanged | PASS |
| Final tag-and-digest values | PASS |
| Final render limited to approved changes | PASS |

Gate P5 was explicitly accepted by the owner on 2026-11-20. Image publication is complete.

## Phase 5 — production rollout

[`verification/deployment/rollout-candidate.sh`](verification/deployment/rollout-candidate.sh) is the separate operator-run mutation block. Before Helm it verifies the exact final values and render hashes, release revisions, baseline image digest, one Ready application replica, healthy NATS StatefulSet, zero Pod restarts, and Bound PVCs. It then upgrades only `aegis-core` with the approved values, `--wait`, and a ten-minute timeout. A successful Helm exit is followed in the same script by revision, strategy, image reference, platform digest, Pod count, readiness, restart, NATS identity, PVC, startup-log, values, and manifest checks.

[`verification/deployment/rollback-candidate.sh`](verification/deployment/rollback-candidate.sh) is prepared separately. It rolls `aegis-core` back to revision 6, accepts either a failed or healthy post-upgrade current revision, verifies the resulting new Helm revision and v0.5.0 image digest, and confirms NATS identity and restart count are unchanged. It is not called automatically.

The owner ran the reviewed rollout block against context `ak8seu51` and namespace `aegis`. Helm upgraded only `aegis-core` from revision 6 to revision 7 with chart `helm-unified-4.4.0`; `aegis-nats` remained deployed at revision 1. The bounded rollout ran from `2026-11-20T14:24:17Z` through `14:24:35Z`.

Kubernetes events prove the required `Recreate` ordering. The old Pod `aegis-core-core-7dd49c545-rpzcg` was scaled down, stopped, and deleted before replacement Pod `aegis-core-core-8765b4c99-8wxbt` was scheduled and created. The Deployment converged to one desired, Ready, and available replica.

The replacement Pod is Running and Ready with zero restarts. Its image ID is the approved OCI index digest `sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126`. NATS Pod `aegis-nats-server-0` retained UID `234e9983-67e3-44f1-909e-866b282fd8c0`, remained Ready with zero restarts, and its PVC remained Bound. No NATS release or resource was changed.

The initial post-Helm check exposed two verification-harness assumptions, not production failures. Kubernetes reported the pinned top-level OCI index digest rather than its Linux/amd64 child digest, and a tail-limited log query omitted the older startup records after two hours of normal traffic. The harness was corrected to accept the approved index or platform digest and to inspect the complete current-Pod log. No second Helm upgrade was performed.

The final verify-only run at `2026-11-20T16:26:17Z` passed. It found one `NATS connected`, three `store ready` records with `created:false`, three ordered `consumer started` records, one `listening`, and no startup or consumer-loop failure. All 1,052 collected application log records were INFO; the post-startup records show continuing normal webhook, linking, and comment traffic. The redacted normalized live values hash matched `43dc227435c7aa4ae17d302453795eefbb0663a829a9d53444c9784bf821ecc4`, and the redacted live manifest hash matched `359c07ffa33c63d69d8aad5bd5286d84528ac20ba194357884316c4eca882d73`. Every retained evidence checksum verified successfully.

The rollback block was not invoked.

## Gate P6 assessment

| Criterion | Result |
|---|---|
| `aegis-core` revision 7 deployed | PASS |
| Approved immutable digest running | PASS |
| One Ready and available core Pod, zero restarts | PASS |
| `Recreate` ordering without Pod overlap | PASS |
| `aegis-nats` revision, Pod identity, health, and restart count unchanged | PASS |
| PVC remains Bound | PASS |
| Live values and manifest match approved hashes | PASS |
| Existing stores reused and consumers started in order | PASS |
| Normal traffic continues without an error pattern | PASS |
| Evidence checksums valid | PASS |

Gate P6 was explicitly accepted by the owner on 2026-11-20. Phase 6 preparation then started.

## Phase 6 — immediate production verification

The owner ran [`verification/deployment/verify-production-health.sh`](verification/deployment/verify-production-health.sh) at `2026-11-20T17:02:45Z`. The read-only run completed every step and retained checksum-protected evidence. It created no Kubernetes object, performed no NATS backup, sent no valid webhook, and caused no external YouTrack mutation.

Both `aegis-core` revision 7 and `aegis-nats` revision 1 remained deployed with helm-unified 4.4.0. The core and NATS Pods were Running and Ready with zero restarts. The sole core Pod remained `aegis-core-core-8765b4c99-8wxbt` on the approved digest `sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126`; the old Pod was absent. The NATS PVC remained Bound on the accepted `dell-sre-ld5` baseline.

The live `aegis.yaml` ConfigMap, the four-procedure ConfigMap, and the two-module ConfigMap matched the approved rendered data exactly. This compares all six active procedure/module files using the same chart rendering and final-newline treatment used for the rollout.

The `AEGIS`, `KV_aegis`, and `KV_aegis_records` stream configurations matched P4 exactly. All remained file-backed with one replica; `AEGIS` retained three consumers. The `linking`, `closure`, and `ticket` consumer configurations also matched P4 exactly. Each consumer had zero pending, zero acknowledgement-pending, zero redelivered messages, and one waiting pull. No abandoned-message record was present.

The authenticated non-mutating ingress probes returned the expected `405` for the wrong method and `404` for the trailing-slash path. Since rollout, normal traffic produced 403 stored webhooks, 403 linked alerts, and 403 comments. All 1,217 current-Pod log records were INFO, with no WARN, ERROR, startup failure, consumer-loop termination, or abandoned message.

## Gate P7 assessment

| Criterion | Result |
|---|---|
| Helm releases and Kubernetes resources healthy | PASS |
| Approved candidate digest running with zero restarts | PASS |
| Old Pod absent and one application replica available | PASS |
| Existing NATS stores reused and startup order correct | PASS |
| Live configuration and all six procedure/module files match | PASS |
| Stream, bucket, and consumer configuration unchanged from P4 | PASS |
| Pending, acknowledgement-pending, redelivered, and abandoned counts | PASS: all zero |
| Non-mutating ingress contract | PASS: `405/404` |
| Normal production traffic without a new error pattern | PASS |
| Evidence checksums valid | PASS |

Gate P7 was explicitly accepted by the owner on 2026-11-20. Phase 7 preparation then started.

## Phase 7 — controlled production equivalence

The owner explicitly started Phase 7 on 2026-11-20 and ran the first operator block. It created one uniquely named production alert and one YouTrack issue, then sent one repeated firing alert and proved that it added exactly one comment without creating a second issue. It stopped before issue resolution so the installed YouTrack workflow can be exercised explicitly.

### First firing and repeated firing

The first operator block completed at `2026-11-20T18:10:06Z` for alert `AegisV1ProductionVerify-20261120T181006Z` and link `link.cd18010093ad61f36e45dd63e8725c295c47de9b140bf699400975ba6a765505`. All retained evidence checksums verified.

The first webhook created record `record.01M7X2DJ9A4ZKQYEM5D7TFQ3GY` and sequence/episode `89971`. The membership, source record, link, and ticket index matched exactly. YouTrack created only `SRE-1248`, with summary `test AEGIS-00089971 AegisV1ProductionVerify-20261120T181006Z`, the exact expected description, and no initial comment.

The repeated firing webhook created record `record.01M7X2DQ8AD760RBT68SP7YWCN` and sequence `89973`. The link remained open on episode `89971` and ticket `SRE-1248`; its second membership matched the new record. The application logged `opened:false` and one `comment added`. Direct read-only YouTrack evidence showed exactly one expected comment and a summary search returned exactly one issue, excluding a duplicate issue for this unique identity.

All three consumers ended with zero pending, zero acknowledgement-pending, and zero redelivered messages. The owner then moved `SRE-1248` to Done through the installed YouTrack workflow.

The first resume attempt stopped before sending a duplicate callback or new alert. It confirmed that YouTrack reports `SRE-1248` resolved and that the link is exactly `{"state":"closed","ticket":"SRE-1248","episode":"89971"}` with its ticket index intact. Its final log assertion could not find the earlier `link closed` record because the kubelet had already rotated that part of the long-running container stdout; the available window began at `2026-11-20T20:38:11Z`. The harness now records the available log window diagnostically and uses the consistent YouTrack, link, and ticket-index state as the closure gate.

The corrected resume run verified the workflow closure, then sent the approved duplicate callback for closed `SRE-1248`. The endpoint published event `90882`; closure skipped it with `state=closed`, and the closed link remained unchanged. A new firing alert then created record `record.01M7XB2393XED27PBEBVA0PJMZ`, episode `90883`, and exactly one new issue `SRE-1249`. The new membership, record, ticket index, link, summary, description, and zero-comment state all matched. The run stopped before the stale-old-ticket callback because a second harness assertion incorrectly required both historical `ticket created` records to remain simultaneously available in the rotated stdout. Only the current `SRE-1249` record was available. No stale callback was sent.

### Final stale callback and Gate P8

Before the final check, `aegis-core` moved to Helm revision 8 with the same image digest and began using `nats.nats-aegis.svc:4222`. On 2026-11-25 the original finalize script stopped before its callback because its old NATS Secret and Service no longer existed in `aegis`. Read-only KV checks in the new JetStream confirmed that episode `90883` was open on `SRE-1249` and that both ticket indexes still pointed to the test link.

The owner sent a separate callback for `SRE-1248`. The local evidence file `verification/deployment/work/stale-callback-SRE-1248-20261125T204809Z.log` records HTTP 200. A subsequent read-only KV read returned `{"state":"open","episode":"90883","ticket":"SRE-1249"}`. The consumer outcome was correlated during Phase 8. The verification was scoped to the test identity and did not independently audit unrelated production state.

The owner accepted Gate P8 on 2026-11-25 and authorized Phase 8 read-only checks.

## Phase 8 — read-only observation

The 2026-11-25 20:54 UTC snapshot showed `aegis-core` revision 8 deployed, the application Ready at 1/1, zero Pod restarts, and the same approved image digest. The NATS StatefulSet in `nats-aegis` was Ready at 3/3 with zero container restarts and three Bound PVCs. `AEGIS`, `KV_aegis`, and `KV_aegis_records` were file-backed with three replicas each, an elected leader, and both peers current. All three consumers had zero pending, acknowledgement-pending, and redelivered messages.

The approximately 30-minute current-Pod log sample contained 215 INFO records and no WARN, ERROR, or abandoned-message records. Aegis recorded 71 successful Alertmanager webhooks, 71 linked alerts, 71 comments, and zero issue creations. No comment event sequence occurred twice in that sample. The YouTrack webhook at 20:48:09 UTC published sequence `126106`, closure logged `other ticket` for that same sequence, and the consumer acknowledgement floor covered it. This correlates the Phase 7 callback with its final consumer outcome.

The 71 HTTP 200 statuses are application-side observations. The scoped VictoriaMetrics queries returned no ingress-controller series, and the VictoriaLogs query returned no matching access logs for this window. An independent ingress success/error rate is therefore unverified. The exact T+15-minute historical snapshot was not recovered. Earlier rollout and Phase 6 evidence cover readiness at rollout and normal traffic after the original observation window. The current consumer snapshot covers a single point in time.

### Gate P9 — final decision

On 2026-11-25 the owner explicitly accepted Gate P9 with both evidence limitations: the independent ingress-controller success/error rate and the exact historical T+15-minute snapshot remain unverified. Phase 8 is complete. Final result: rollout accepted with documented evidence limitations. No production rollback was performed.
