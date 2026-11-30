# Deploying aegis v1

## 1. Scope

This document defines platform-neutral deployment assumptions for the current aegis implementation. Environment-specific Helm values, image registries, namespaces, hostnames, certificate issuers, storage classes, credentials, and generated object names belong to the deployment repository, not this application repository.

Build and installation are covered by [install.md](install.md); configuration and secret handling by [configuration.md](configuration.md). Runtime behaviour remains normative in [`openspec/specs/`](../../../openspec/specs/).

## 2. Deployment boundary

The deployed system consists of three independently owned parts:

| Part | Ownership | Persistent state |
|---|---|---|
| aegis process | this repository and its image | none on the application filesystem |
| NATS with JetStream | deployment platform | stream, KV buckets, durable consumers |
| YouTrack and its workflow | external service | issues, comments, workflow state |

The aegis container is disposable. Replacing it must preserve the configured NATS stream and KV buckets. Deleting or renaming NATS resources is a state migration and is never an ordinary application rollout.

## 3. Replica and rollout model

Deploy one aegis replica in v1.

The process has no leader election, replica identity, procedure partitioning, or documented multi-replica readiness contract. Durable consumers have fixed names derived from procedures, and external effects use at-least-once delivery. Horizontal scaling and duplicate-effect protection remain future work in [roadmap.md](../roadmap.md).

Use a `Recreate`-equivalent rollout when the platform cannot guarantee that the old process has stopped before the replacement begins. A rolling strategy that temporarily runs two replicas is outside the verified v1 deployment model.

A replacement sequence is:

1. stop routing new webhook traffic to the old instance;
2. send `SIGTERM` and allow graceful drain;
3. wait for the old process to exit;
4. start the replacement with the same NATS resource names;
5. wait for its readiness probe before routing traffic.

This sequence intentionally accepts a short HTTP interruption. Alertmanager and the YouTrack workflow must retry delivery according to their own configuration.

## 4. Container contract

| Property | Required deployment value |
|---|---|
| Entrypoint | `aegis` |
| Argument | optional `-config`; omit when mounting `/etc/aegis/aegis.yaml` |
| Runtime user | non-root UID `10001` in the repository image |
| Application port | TCP `8080` when `http.listen` is `0.0.0.0:8080` |
| Config mount | read-only file, normally `/etc/aegis/aegis.yaml` |
| Procedure mount | read-only tree, normally `/etc/aegis/procedures` |
| Secret environment | `NATS_PASSWORD`, `YOUTRACK_TOKEN` |
| Logs | one JSON object per line on stderr |
| Writable application volume | none |

The process does not use the Kubernetes API or require a service-account token. A Kubernetes Pod should disable automatic token mounting unless the surrounding platform requires it for another explicitly documented component.

The current image is compatible with a read-only root filesystem: configuration and procedures are read-only inputs and runtime state is external. Platform testing must still confirm any injected agents or certificate mechanisms before enforcing that setting.

## 5. Kubernetes objects

A minimal Kubernetes installation needs:

| Object | Purpose |
|---|---|
| Deployment or equivalent single-Pod controller | run one aegis container with replacement semantics |
| Service | expose the configured HTTP port inside the cluster |
| ConfigMap or equivalent | provide `aegis.yaml` |
| ConfigMap, projected volume, or immutable artifact | provide the exact active procedure tree |
| Secret or external-secret projection | provide the two required environment keys |
| Ingress/Gateway or other webhook entry point | terminate TLS, authenticate callers, and route exact paths |

No PersistentVolumeClaim belongs to the aegis Pod. NATS requires independently managed persistent file storage suitable for JetStream.

Rendered manifests must be reviewed before deployment. The review should show images, command/arguments, ports, probes, volume paths, ConfigMap/Secret names and keys, security context, rollout strategy, and termination grace without decoding secret values.

## 6. Probes and readiness

The application has no health URL. Do not point an HTTP probe at `/`, `/v1/alertmanager`, or `/v1/youtrack`: those are not health endpoints and may return method errors or trigger work.

Use a TCP readiness probe on the configured listener port. The listener binds only after:

1. configuration and procedures have loaded;
2. NATS has connected;
3. stream and KV resources have passed compatibility checks;
4. all durable consumers have started their first pull.

Therefore a successful TCP connection is suitable readiness evidence for the current process. The matching application evidence is the JSON `listening` record.

A TCP liveness probe can detect a stopped HTTP server but cannot prove NATS or YouTrack health. Avoid aggressive liveness thresholds: transient external dependency problems should be diagnosed from structured logs and consumer state, not converted into restart loops.

If the platform provides a startup probe, use the same TCP check with enough time for the NATS startup connection window and resource/consumer creation. NATS connection attempts may take up to 30 seconds before startup fails.

## 7. Graceful termination

On `SIGTERM` or `SIGINT`, aegis stops accepting HTTP connections, drains in-flight requests for at most ten seconds, stops consumers, closes NATS, and exits.

Set the platform termination grace period longer than ten seconds to cover the full drain plus runtime and platform overhead. Do not send `SIGKILL` as the normal stop path. The traffic layer should remove the terminating Pod from new routing before the grace period ends.

After a clean stop, the final application record is `stopped` and the process exits 0. A signal received after configuration load but before readiness exits 0 with `stopped before start completed`.

## 8. Network contract

The aegis Pod requires outbound connectivity to:

- the configured NATS host and port;
- the configured YouTrack origin and its API paths;
- DNS and certificate-validation services required by the platform.

It requires inbound connectivity only from the internal Service or webhook gateway to its configured HTTP port.

`nats://` provides a plain NATS connection. `tls://` enables TLS using the runtime trust store; the current configuration has no fields for a custom CA bundle, client certificate, or TLS-server-name override. YouTrack HTTPS likewise uses the image's system CA store.

Network policy should grant only these flows. YouTrack is not contacted at startup, so readiness alone does not prove its route, certificate, or token.

## 9. Webhook ingress contract

The application routes exact escaped paths:

| Method and path | Caller | Application authentication |
|---|---|---|
| `POST /v1/alertmanager` | Alertmanager | none |
| `POST /v1/youtrack` | external YouTrack workflow | none |

Terminate TLS and authenticate both callers before traffic reaches the application. Keep authorization credentials in the gateway or platform secret mechanism, separate from the two application secrets.

Prefer exact-path routing. A gateway may use a prefix match to forward the documented path, but the application will not normalize a trailing slash, duplicate slash, escaped variant, or other path into a valid route. Do not rewrite either body: the Alertmanager handler stores it and the YouTrack HTTP procedure publishes its raw bytes.

Limit request bodies consistently with the application maximum of 4 MiB. Preserve the original HTTP method and content bytes. Configure caller retries for temporary connection failures and non-success responses.

## 10. Configuration and procedure delivery

Deliver `aegis.yaml` and procedures as separate read-only artifacts:

- configuration changes should restart the Pod;
- secret changes should restart the Pod;
- procedure changes should restart the Pod;
- the deployment checksum or revision must cover all three inputs;
- all four procedures and both modules must come from one reviewed repository revision.

The runtime does not reload files. Updating a mounted ConfigMap in place without replacing the process leaves the old in-memory model active and makes the filesystem disagree with behaviour.

Do not mix files from different revisions or include `procedures/later/`. Validate and deploy the active tree atomically.

## 11. NATS deployment assumptions

NATS must provide:

- JetStream enabled with persistent file storage;
- durable storage across NATS Pod replacement;
- enough permission for the aegis user to inspect or create the configured stream and buckets;
- enough permission to create/update the three durable consumers and publish/consume `aegis.>`;
- a backup, retention, replication, and capacity policy chosen by the deployment owner.

The application creates absent resources with its v1 shapes but never repairs incompatible resources. Storage type, stream subjects, and bucket TTL mismatches stop startup. Other selected property differences are warnings. Operators must resolve a mismatch explicitly instead of deleting state to make startup pass.

The v1 application does not define NATS replication, capacity limits, backup, restore, or disaster-recovery settings. Those are deployment decisions and must be tested without changing the logical stream/bucket contract.

## 12. YouTrack deployment assumptions

The configured token must be accepted for the API operations listed in [configuration.md](configuration.md). The project short name used by the active procedure is resolved lazily and then cached in memory.

The external workflow that calls `/v1/youtrack` is deployed and owned outside this repository. It must send the documented JSON contract through the authenticated gateway. A successful application rollout does not prove workflow installation; reverse-channel verification is a separate Phase 5 procedure.

## 13. Logging and observability

Collect stderr as structured JSON without wrapping multiple application records into one event. Retain the `level`, `msg`, and operation-specific fields used by [runbook.md](runbook.md) and [verification.md](verification.md).

Do not enrich logs with environment values, Secret data, Authorization headers, or request bodies. Access logs at the ingress layer must also redact authentication material and should not record webhook bodies.

The current application exports no Prometheus metrics. NATS metrics export is tracked separately in [backlog B-1](../backlog.md). Deployment health must therefore combine Pod state, TCP readiness, structured logs, NATS consumer/resource inspection, and end-to-end verification.

## 14. Local Docker and local Kubernetes

For local Docker, place aegis and NATS on one user-defined network and use the NATS container name in `nats.url`. Mount configuration and the active procedure tree read-only; pass secrets through an untracked environment file. A real or controlled test YouTrack endpoint must be reachable before ticket-flow verification.

For a local Kubernetes cluster:

- load the locally built image using the cluster runtime's supported mechanism;
- use a local-only image tag and an image pull policy that does not contact a remote registry;
- deploy persistent NATS storage appropriate to the local cluster;
- keep all test credentials local to that cluster;
- expose webhooks only on loopback or a local test hostname;
- do not reference or contact a shared test or production cluster.

The exact image-load and ingress commands depend on the local Kubernetes distribution and are intentionally not guessed here. [verification.md](verification.md) begins after the local runtime has been selected and inspected.

## 15. Deployment review checklist

Before applying a deployment, confirm:

- one replica and no temporary overlap during replacement;
- reviewed image identity;
- unchanged NATS stream and bucket names unless a migration is approved;
- exact active procedure set from one revision;
- read-only configuration/procedure mounts;
- only `NATS_PASSWORD` and `YOUTRACK_TOKEN` injected into the application;
- TCP startup/readiness checks and no fake health URL;
- termination grace longer than ten seconds;
- non-root execution and no unnecessary service-account token;
- TLS and caller authentication outside aegis;
- exact routing for both webhook paths;
- network access only to required dependencies;
- no private values or decoded secrets in render output, logs, or review artifacts.
