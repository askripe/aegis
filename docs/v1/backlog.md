# Current aegis backlog

> This is the primary English version. Russian translation: [backlog.ru.md](backlog.ru.md).

The backlog contains self-contained unfinished tasks that remain relevant after v1. Their order is not a priority. Core or procedure behaviour changes require an OpenSpec change; deployment-only and documentation-only work does not change normative behaviour.

## B-1 — Add a Prometheus-compatible NATS metrics exporter

### Outcome

The NATS deployment exposes Prometheus-format metrics through a dedicated exporter, and monitoring scrapes the exporter rather than the NATS JSON monitoring endpoint.

### Scope

- add an exporter beside NATS;
- read the local NATS monitoring endpoint on port `8222`;
- expose a separate metrics port;
- point scrape configuration to that port;
- do not add credentials or monitoring payloads to the aegis repository.

### Completion evidence

- rendered deployment contains the exporter and its ports;
- the metrics endpoint returns Prometheus text format;
- monitoring successfully scrapes the target;
- NATS readiness and aegis connectivity remain unchanged.

### Dependency

Deployment definitions are outside this application repository; their current checkout and release ownership must be identified before execution.

## B-3 — Upgrade helm-unified for aegis deployment

### Outcome

The `aegis-nats` and `aegis-core` releases use one agreed supported helm-unified version instead of the historical `4.4.0` pin.

### Scope

- select the target chart version;
- update both releases together;
- render deployment manifests again;
- review image, ConfigMap, Secret, port, probe, storage, and rollout changes;
- do not deploy before a separate rendered-diff review.

### Completion evidence

- both releases use the approved version;
- rendering succeeds;
- the diff contains no unexplained changes;
- a local or separate test installation becomes Ready and passes v1 verification.

### Dependency

This task needs a current deployment-repository checkout and an explicitly selected helm-unified version; it does not define "latest" as the target.

## B-4 — Define the final-newline rule for procedure files

### Problem

Some deployment templates write `configFiles` as YAML blocks without a final newline. Procedure content remains valid, but byte comparison with [`procedures/now/`](../../procedures/now/) differs at the last newline only.

### Outcome

Verification explicitly defines whether the final newline belongs to the compared artifact and does not report a false content mismatch.

### Allowed resolutions

- normalize exactly one final newline during comparison; or
- document its absence in the rendered ConfigMap and compare expected bytes in that form.

One option must be selected; normalization must not hide any other difference.

### Completion evidence

- identical procedure content with only the newline difference passes verification;
- every other byte difference remains visible;
- the rule is documented in `docs/v1/operations/verification.md` after the operations documentation is created.

## B-5 — Support a multi-replica aegis deployment

### Problem

The current production deployment runs one aegis replica. The v1 consumers, state updates, external YouTrack effects, readiness, and shutdown behaviour have not been accepted for simultaneous execution by multiple application replicas.

### Outcome

An explicitly selected multi-replica topology provides application availability during a Pod failure or rollout without corrupting NATS state or creating unintended duplicate YouTrack issues and comments.

### Scope

- select and document active-active, active-standby, or another supported replica model;
- verify concurrent startup and compatible reuse of the same stream, KV buckets, and durable consumers;
- define whether the existing consumer settings serialize work globally or whether safe partitioning is required for throughput;
- test Pod loss before and after acknowledgement, JetStream redelivery, graceful termination, and rolling replacement;
- define the idempotency or deduplication boundary for external side effects before allowing concurrent execution that can repeat them;
- add deployment-level replica, disruption-budget, scheduling, readiness, and termination settings without coupling application availability to NATS topology changes.

Any change to processing, acknowledgement, state-transition, or side-effect semantics requires a separate OpenSpec change before implementation.

### Completion evidence

- at least two replicas become Ready against the same persistent NATS state;
- a controlled Pod loss and rolling replacement preserve ingestion and procedure processing;
- stream, buckets, links, memberships, ticket indexes, and consumer configuration remain compatible;
- the accepted concurrency and redelivery scenarios create no unexplained duplicate external effects;
- local or isolated-cluster verification and a reviewed rollback complete before production scaling.

### Dependency

This task depends on an approved replica/concurrency model and a deployment environment where worker failure, redelivery, and external-effect responses can be controlled.

## Excluded records

Fixing links in historical installation documents is not a current backlog item because those documents become v0 history rather than v1 operations guidance. The backlog also excludes `procedures/later/` prototypes, unapproved integrations, and already completed development stages.
