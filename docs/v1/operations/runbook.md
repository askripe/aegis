# aegis v1 operational runbook

## 1. Purpose and safety boundary

This runbook covers current startup, readiness, clean shutdown, NATS resources, durable consumers, KV state, YouTrack dependency checks, and common failures. It is platform-neutral and uses placeholders or shell variables instead of private deployment values.

Begin with read-only evidence. Do not delete or recreate a stream, bucket, durable consumer, KV key, issue, or persistent volume as a diagnostic step. Do not print Secret values, Authorization headers, webhook bodies, record values, or complete rendered manifests.

Installation and deployment contracts are in [install.md](install.md), [configuration.md](configuration.md), and [deployment.md](deployment.md). End-to-end behavioural checks are in [verification.md](verification.md).

## 2. Identify the target

For Kubernetes, set the namespace and the application label used by the deployment, then resolve exactly one Pod:

```sh
export AEGIS_NAMESPACE='replace-with-namespace'
export AEGIS_LABEL='app.kubernetes.io/name=aegis'
kubectl -n "$AEGIS_NAMESPACE" get pods -l "$AEGIS_LABEL" -o wide
```

After confirming the list contains the intended single replica:

```sh
export AEGIS_POD='replace-with-pod-name'
kubectl -n "$AEGIS_NAMESPACE" get pod "$AEGIS_POD" -o wide
```

For local Docker:

```sh
docker ps --filter name=aegis
docker logs aegis
```

Stop if selection returns zero or more than one aegis process. Resolve rollout or targeting first; do not diagnose an arbitrary replica.

## 3. Startup evidence

Read the application log from process start:

```sh
kubectl -n "$AEGIS_NAMESPACE" logs "$AEGIS_POD"
```

For a successful start, the significant JSON messages appear in this order:

1. `NATS connected`;
2. three `store ready` records for one stream and two buckets;
3. `consumer started` for `linking` on `aegis.alert`;
4. `consumer started` for `closure` on `aegis.youtrack`;
5. `consumer started` for `ticket` on `aegis.link`;
6. `listening` with the bound address.

`created: true` on a `store ready` record means aegis created an absent resource. `created: false` means it accepted an existing resource. Creation during an ordinary application restart is unexpected and should be reconciled with the configured resource names and NATS persistence.

The process is not ready before `listening`. A `start failed` record is terminal and the process exits 1. The error text determines the failed startup stage.

## 4. Readiness check

Check controller, Pod, and endpoint state without assuming that a successful deployment command means health:

```sh
kubectl -n "$AEGIS_NAMESPACE" get deploy,pod,svc,endpoints -l "$AEGIS_LABEL" -o wide
kubectl -n "$AEGIS_NAMESPACE" get pod "$AEGIS_POD" -o jsonpath='{.status.phase} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}'
```

Expected evidence:

- exactly one desired and Ready application replica;
- Pod phase `Running`;
- container readiness `true`;
- the Service has a ready endpoint;
- one `listening` record after all three `consumer started` records;
- no later `stopped on error` or `consumer loop stopped` record.

The readiness probe is TCP. Do not use either webhook route as a health check.

## 5. Clean shutdown

Use the deployment controller's normal replacement or scale operation so the process receives `SIGTERM`. For a local Docker process:

```sh
docker stop --time 15 aegis
```

Expected application records are:

1. `stopping` with `signal: SIGTERM` or `SIGINT`;
2. optional warnings only if HTTP drain or an in-flight operation fails;
3. final `stopped`;
4. exit status 0.

The process stops accepting new HTTP connections, drains in-flight requests for at most ten seconds, then stops consumers and closes NATS. A platform grace period shorter than the drain window can produce an unclean stop and redelivery.

If the signal arrives during startup after signal handling is installed, the expected final record is `stopped before start completed` with exit status 0. This is not readiness and should not be reported as a successful rollout.

`HTTP server error` is a structured WARN converted from a net/http diagnostic. Correlate its `error` field with client, proxy, and listener behaviour without treating it alone as process termination. `HTTP serve` is terminal and leads to `stopped on error`. `HTTP shutdown` means the ten-second graceful drain failed and the server forcibly closed remaining requests; inspect in-flight work and expect redelivery where acknowledgement did not complete.

## 6. NATS connection diagnostics

Application log meanings:

| Message | Meaning | Operator action |
|---|---|---|
| `NATS connect attempt failed` | startup connection attempt failed | check DNS, route, port, TLS mode, username/password, and NATS availability; startup retries for up to 30 seconds |
| `NATS connected` | startup connection established | continue to resource and consumer evidence |
| `NATS connection lost` | a running connection disconnected | inspect NATS and network; process keeps retrying |
| `NATS connection restored` | reconnect succeeded | verify consumers and pending counts; do not restart solely because of the recovered warning |
| `NATS async error` | server/client asynchronous error | use its subject and error fields to inspect authorization, limits, or connection state |
| `stopped on error` naming a closed NATS connection | connection ended terminally | restore NATS access, then replace the application process |

When the NATS CLI is already configured with a read-only operational context, set resource names from the reviewed aegis configuration:

```sh
export AEGIS_NATS_CONTEXT='replace-with-context'
export AEGIS_STREAM='replace-with-stream'
export AEGIS_DATA_BUCKET='replace-with-data-bucket'
export AEGIS_RECORDS_BUCKET='replace-with-records-bucket'
nats --context "$AEGIS_NATS_CONTEXT" server check connection
```

Do not place a password or token directly in the command line. If no safe NATS CLI context exists, use the deployment platform's approved credential mechanism instead of inventing one during an incident.

## 7. Stream diagnostics

Inspect the configured stream:

```sh
nats --context "$AEGIS_NATS_CONTEXT" stream info "$AEGIS_STREAM"
```

Required v1 properties:

- file storage;
- subject set exactly to `aegis.>`;
- the configured name matches the application configuration.

Message count, byte count, first/last sequence, and consumer count are operational evidence. A growing message count is not by itself a failure because stream retention is a deployment policy; correlate it with consumer pending and acknowledgement state.

`start failed` with `store <name> exists with property storage` or `subjects` means the existing stream is incompatible. Do not delete it. Compare the deployment's intended resource with the existing resource and decide whether configuration is wrong or a separately planned data migration is required.

`store property differs` is a warning for a non-blocking property such as duplicate window or a limit. Record the difference and reconcile it through deployment review; aegis does not modify it.

## 8. Durable-consumer diagnostics

The active durable consumers are:

| Consumer | Filter subject | Upstream effect |
|---|---|---|
| `linking` | `aegis.alert` | link and membership update, then `aegis.link` |
| `closure` | `aegis.youtrack` | open-link transition to closed |
| `ticket` | `aegis.link` | issue creation, poll/comment, or synthetic closure |

Inspect each consumer:

```sh
nats --context "$AEGIS_NATS_CONTEXT" consumer info "$AEGIS_STREAM" linking
nats --context "$AEGIS_NATS_CONTEXT" consumer info "$AEGIS_STREAM" closure
nats --context "$AEGIS_NATS_CONTEXT" consumer info "$AEGIS_STREAM" ticket
```

Expected configuration is explicit acknowledgement, maximum acknowledgement pending `1`, acknowledgement wait `30s`, maximum deliveries `20`, and deliver policy `new`.

Interpret runtime counters together:

| Observation | Interpretation |
|---|---|
| pending rises while delivered sequence is unchanged | consumer is not pulling or its loop stopped |
| acknowledgement pending remains `1` | one handler is running, blocked, or waiting for redelivery |
| redelivery count rises | handler repeatedly fails; correlate `consumer`, `seq`, `delivery`, and `error` logs |
| waiting pull request is present with zero pending | healthy idle consumer |
| consumer absent | startup did not finish, resource was externally deleted, or configuration points elsewhere |

`consumer pull error` is logged immediately and then at most once per 60 seconds for the same repeated error until the error changes or a message is received. `consumer loop stopped` is terminal and causes the process to stop on error. External deletion of a durable consumer is not self-healed by the running process; replace the process after the underlying cause is resolved.

## 9. Delivery failure and abandonment

`handler failed, message will be redelivered` means the delivery was not acknowledged. Use the logged `consumer`, stream `seq`, `delivery`, and sanitized `error` to identify the failing procedure and step. The procedure restarts from its beginning on redelivery and rereads state; earlier external effects are not rolled back.

On the twentieth failed delivery, aegis applies Term and logs `message abandoned`. The message will not be retried automatically by that consumer. v1 has no dead-letter queue or replay runbook. Preserve the log evidence and stream/consumer metadata, correct the cause, and obtain an explicit recovery decision before any manual republish.

`consumer ack failed` or `consumer term failed` means settlement itself was not confirmed. Reinspect consumer delivery state before assuming success or retrying an external effect.

`consumer message without metadata` means a delivery could not expose the JetStream sequence and delivery count required by the runner. The consumer terminates that unusable delivery. Inspect stream and client/server compatibility and preserve the ERROR record with its consumer and subject fields.

## 10. KV bucket diagnostics

Inspect bucket metadata only:

```sh
nats --context "$AEGIS_NATS_CONTEXT" kv info "$AEGIS_DATA_BUCKET"
nats --context "$AEGIS_NATS_CONTEXT" kv info "$AEGIS_RECORDS_BUCKET"
```

Required v1 properties:

| Bucket | Storage | TTL | Contents |
|---|---|---|---|
| data bucket | file | none | links, memberships, ticket indexes |
| records bucket | file | seven days | original Alertmanager records |

An incompatible storage or TTL stops startup. Do not remove a bucket to clear the error.

Data keys use these forms:

```text
link.<sha256-alertname>
member.<hash>.<episode>.<record-key>.<alert-index>
ticket.<readable-issue-id>
record.<ulid>
```

Key names and values may contain operational identifiers and alert data. List or read them only in an approved diagnostic environment. Never paste a record value into a ticket or chat by default because it contains the original webhook body.

For a known controlled-test key, a read-only lookup is:

```sh
nats --context "$AEGIS_NATS_CONTEXT" kv get "$AEGIS_DATA_BUCKET" 'replace-with-controlled-test-key'
```

Do not use `kv put`, `kv del`, `kv purge`, bucket deletion, or backing-stream mutation as incident diagnostics. State repair requires a separate reviewed procedure because link, membership, index, record, event, and YouTrack effects are not transactional.

## 11. YouTrack diagnostics

YouTrack is not contacted during startup. A Ready Pod can still have an unreachable origin, invalid token, missing project permission, or incompatible API response.

The application uses these paths:

```text
GET  /api/admin/projects/<short-name>?fields=id
POST /api/issues?fields=idReadable
POST /api/issues/<readable-id>/comments
GET  /api/issues/<readable-id>?fields=resolved
```

Failures appear inside `handler failed, message will be redelivered` for consumer `ticket`. The error names method, API path, and status or transport failure but omits token and bodies.

| Evidence | Likely class |
|---|---|
| HTTP `401` or `403` | token invalid or permission missing |
| HTTP `404` while resolving project | project short name or base URL wrong |
| redirect status | base URL is not the final API origin; the client does not follow redirects |
| timeout or connection error | DNS, route, TLS trust, service availability, or network policy |
| answer carries no project/readable id | API response does not satisfy the v1 contract |
| malformed/missing/out-of-range `resolved` | poll response violates the v1 contract |

Do not test by printing or manually copying the Bearer token into shell history. Use an approved secret-aware client or the controlled end-to-end verification procedure. Remember that issue creation may have succeeded before a later store write failed; search for the logged readable issue id before retrying manually.

## 12. Webhook diagnostics

Successful Alertmanager ingestion logs `webhook stored` with status, record key, alert count, and event sequences. Successful reverse ingress logs `youtrack webhook published` with status and event sequence.

`webhook refused` includes the HTTP status and a sanitized error. Interpret common statuses as follows:

| Status | Meaning |
|---:|---|
| `400` | body read, UTF-8, or JSON decoding failure |
| `405` | method is not POST; response includes `Allow: POST` |
| `413` | body exceeds 4 MiB or cannot be published within store/message limits |
| `500` | store, publish, id generation, or procedure execution failed |

An unserved or non-exact path returns `404`. A trailing slash is not normalized. Check gateway routing without logging request bodies or credentials.

## 13. Domain outcome records

Use domain logs to follow one controlled event by sequence, link, episode, and ticket:

| Message | Meaning |
|---|---|
| `alert linked` | membership and `aegis.link` publication completed |
| `alert not linked` | input was intentionally skipped for the reported state |
| `ticket created` | YouTrack returned a readable id; index/link persistence may still follow |
| `comment added` | unresolved existing ticket received the alert comment |
| `ticket skipped` | current link was not open |
| `closure published` | poll found the issue resolved and published `aegis.youtrack` |
| `closure skipped` | closure input or current state did not permit closing |
| `link closed` | matching open link was overwritten as closed |

`ticket created` is logged before ticket-index persistence. Its presence does not prove the complete commit chain. Confirm the ticket index and attached link before declaring the event reconciled.

## 14. Common failure modes

| Symptom | Read-only evidence | Correct response |
|---|---|---|
| `CrashLoopBackOff` with `start failed` | previous container logs, config/secret key names, mounted paths | fix the named startup cause; do not increase restart rate |
| configuration key missing or malformed | `start failed` error names the key | correct YAML shape or environment injection without printing values |
| procedure load/compile failure | error names procedure/module file and rule | restore one coherent active procedure revision and replace the Pod |
| NATS unreachable for 30 seconds | connect-attempt logs, DNS/network/NATS Pod state | restore route, server, TLS, or credentials; then replace process |
| stream/bucket mismatch | startup error names resource and property | reconcile intended vs existing resource; never delete state ad hoc |
| consumer creation/first pull fails | startup error names consumer | inspect authorization, stream, consumer configuration, and NATS health |
| HTTP bind fails | startup error names listen address | correct port/address or conflicting process |
| TCP Ready but ticket flow fails | ticket consumer logs and YouTrack path/status | diagnose lazy YouTrack dependency and allow redelivery after correction |
| repeated handler failures | consumer/seq/delivery/error plus consumer info | fix root cause before delivery 20; assess partial external effects |
| `message abandoned` | final error and stream/consumer metadata | preserve evidence; obtain explicit replay/reconciliation decision |
| growing pending messages | all three consumer infos and application logs | locate stopped/blocked consumer or external dependency failure |
| clean stop exceeds grace | shutdown warning, platform termination reason | increase grace and inspect long in-flight operations |

## 15. Incident evidence package

Collect only the minimum safe evidence:

- application image identity and configuration revision;
- Pod phase, readiness, restart count, and termination reason;
- structured logs around the first failure with secret/body fields excluded;
- configured resource names without credentials;
- stream and bucket metadata;
- consumer configuration and counters;
- affected procedure name, stream sequence, link/episode/ticket identifiers when permitted;
- YouTrack method, API path, and status without headers or bodies;
- the exact time window and whether a rollout, secret rotation, NATS event, or network change occurred.

Do not attach decoded Secrets, environment dumps, webhook bodies, record values, bearer tokens, passwords, or unrestricted cluster dumps.

## 16. Recovery boundary

This runbook authorizes observation and normal process replacement after the cause is corrected. It does not define manual NATS replay, KV editing, issue deletion, link reopening, bucket restoration, or duplicate-ticket cleanup. Those operations can change durable product state and require a separately reviewed recovery decision with before/after evidence.
