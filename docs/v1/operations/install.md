# Installing aegis v1

## 1. Scope and authority

This document describes how to build and start the current aegis application from this repository. It defines the application-side installation contract; it does not prescribe a particular Helm chart, cluster, DNS name, certificate issuer, or private environment.

Normative startup and resource contracts are in the [process-lifecycle](../../../openspec/specs/process-lifecycle/spec.md), [storage](../../../openspec/specs/storage/spec.md), and [event-bus](../../../openspec/specs/event-bus/spec.md) specifications. Platform-neutral deployment assumptions are in [deployment.md](deployment.md), current diagnostics are in [runbook.md](runbook.md), and behavioural checks are in [verification.md](verification.md).

## 2. Runtime topology

One aegis process requires:

- a NATS 2.11-compatible server with JetStream and file storage;
- a NATS user that may connect, publish and consume `aegis.>`, create or inspect the configured stream and KV buckets, and create durable consumers;
- a reachable YouTrack HTTP(S) endpoint;
- a YouTrack permanent token allowed to resolve the project referenced by the active ticket procedure, create issues, add comments, and read issue resolution state;
- the active procedure tree from [`procedures/now/`](../../../procedures/now/);
- one non-secret YAML configuration file and two secret environment variables.

The application does not provide TLS termination, webhook authentication, or an HTTP health endpoint. A deployment must implement ingress authentication and TLS outside the process. The HTTP listener exposes the exact application routes `/v1/alertmanager` and `/v1/youtrack`.

## 3. Build artifacts

### 3.1 Native binary

The module declares Go 1.26. Build from the repository root:

```sh
go build -trimpath -o ./aegis ./cmd/aegis
```

The resulting binary has one option:

```text
-config <path>
```

The default path is `/etc/aegis/aegis.yaml`.

### 3.2 Container image

The repository Dockerfile builds a statically linked binary and runs it as UID `10001` on Alpine. Build it from the repository root:

```sh
docker build -t aegis:local .
```

The image exposes TCP port `8080`, uses UTC, and contains neither configuration nor procedures. Both must be mounted at runtime.

## 4. Procedure tree

Install the active files without flattening their directory structure:

```text
/etc/aegis/procedures/
├── closure.yaml
├── linking.yaml
├── ticket.yaml
├── youtrack.yaml
└── modules/
    ├── links.yaml
    └── records.yaml
```

Set `procedures.dir` to the parent directory in this tree. At startup aegis reads every `*.yaml` directly in that directory and every `*.yaml` in its optional `modules/` child, validates the closed schema, and compiles CEL before connecting to NATS. Files under `procedures/later/` and `procedures/templates/` are not production input.

## 5. Configuration

The complete field, validation, injection, and rotation contract is in [configuration.md](configuration.md).

Create `aegis.yaml` outside the image:

```yaml
nats:
  url: nats://nats:4222
  user: core
  stream: AEGIS
  kv_bucket: aegis
  records_bucket: aegis_records
http:
  listen: 0.0.0.0:8080
youtrack:
  base_url: https://youtrack.example
procedures:
  dir: /etc/aegis/procedures
```

All eight scalar keys are required and non-empty. `nats.url` accepts only `nats` or `tls` with a host; `youtrack.base_url` accepts only `http` or `https` with a host; `http.listen` must be `host:port`. Unknown keys are ignored, but duplicate keys, non-scalar values, and malformed required values stop startup.

The example names match the logical v1 layout but are not hard-coded: the stream and bucket names come from configuration. Do not put either secret in this YAML file.

Create a local secret file that is excluded from version control:

```text
NATS_PASSWORD=replace-with-local-value
YOUTRACK_TOKEN=replace-with-local-value
```

Restrict its permissions:

```sh
chmod 600 ./aegis.secrets.env
```

Both variables are mandatory. The application does not log their values, webhook request bodies, or YouTrack request and response bodies. Non-secret operational configuration such as NATS URL, store name, and listen address may appear in logs.

## 6. NATS resources

On startup aegis looks up and, when absent, creates:

| Resource | Required shape |
|---|---|
| configured stream | file storage, subject `aegis.>` |
| configured data KV bucket | file storage, no TTL |
| configured records KV bucket | file storage, seven-day TTL |

An existing resource with incompatible storage, subjects, or bucket TTL stops startup. Differences in selected limits, duplicate window, history, or maximum value size produce warnings and are not changed automatically. The application never deletes or recreates an existing resource.

The active procedures create durable consumers named `linking`, `closure`, and `ticket`. Each consumer processes one delivery at a time with explicit acknowledgement, a 30-second acknowledgement window, and at most 20 deliveries.

## 7. Start a native installation

Load the local secrets and start the binary:

```sh
set -a
. ./aegis.secrets.env
set +a
./aegis -config ./aegis.yaml
```

For a checkout-based run, change `procedures.dir` in that local configuration to the absolute path of `procedures/now/`, or to `./procedures/now` when the process starts from the repository root. The NATS and YouTrack addresses must likewise be reachable from the host.

Startup succeeds only after procedure validation, NATS connection and resource checks, durable-consumer creation, and HTTP bind. Readiness evidence is the JSON log record whose message is `listening`; `consumer started` records for all three consumers precede it.

Stop with `SIGTERM` or `SIGINT`. The process stops accepting HTTP traffic, drains in-flight requests for up to ten seconds, stops consumers, closes NATS, and exits with status 0 after the final `stopped` record.

## 8. Start a container installation

The configuration must use addresses resolvable from the selected container network. With `aegis.yaml`, `aegis.secrets.env`, and the repository checkout in the current directory:

```sh
docker run --rm --name aegis \
  --env-file ./aegis.secrets.env \
  --mount type=bind,src="$(pwd)/aegis.yaml",dst=/etc/aegis/aegis.yaml,readonly \
  --mount type=bind,src="$(pwd)/procedures/now",dst=/etc/aegis/procedures,readonly \
  --publish 8080:8080 \
  aegis:local
```

Add the container to the same Docker network as NATS, or set `nats.url` to another address reachable from the container. YouTrack must likewise be reachable from the container.

## 9. Kubernetes installation contract

The complete replica, rollout, probe, ingress, network and state-ownership contract is in [deployment.md](deployment.md).

A Kubernetes deployment should provide:

- one aegis replica for v1;
- the image built from this checkout;
- `aegis.yaml` from a ConfigMap mounted at `/etc/aegis/aegis.yaml`;
- exactly the active procedure tree from a ConfigMap or equivalent read-only volume at `/etc/aegis/procedures`;
- `NATS_PASSWORD` and `YOUTRACK_TOKEN` from Secret keys exposed as environment variables;
- TCP port `8080` on the Pod and Service;
- a TCP readiness probe, or log-based external readiness, because no health URL exists;
- termination grace longer than the ten-second application drain window after traffic is removed;
- network access to NATS and YouTrack;
- external TLS and authentication for both webhook routes.

Do not use `procedures/later/`, embed secret values in ConfigMaps or manifests, or infer readiness from a successful image start alone. The Pod is ready only after the application emits `listening` and the deployment probe succeeds.

## 10. Reinstallation and upgrade constraints

Before replacing a running instance:

1. render and review configuration, mounts, environment key names, ports, and probes without exposing secret values;
2. preserve the NATS data volume and the configured stream/KV names;
3. validate the complete active procedure tree as one unit;
4. keep a single running replica until a scaling contract is specified;
5. wait for the replacement to emit `listening` before sending webhook traffic;
6. verify clean termination of the previous instance.

Changing stream or bucket names creates a separate logical state set. Deleting NATS data can remove records, links, memberships, ticket indexes, pending events, and durable-consumer progress, so it is not an application rollback procedure.

## 11. What this document intentionally excludes

Environment-specific deployment values belong in the deployment repository and require a separate reviewed procedure.
