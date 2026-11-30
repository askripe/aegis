# Verifying aegis v1

## 1. Verification boundary

This guide verifies the current application from configuration loading through restart persistence. It combines repository tests with a black-box run against an isolated local deployment.

Do not run this procedure against a shared test or production installation. It creates YouTrack issues/comments and persistent NATS state. Use a disposable local NATS volume and either a controlled YouTrack double or a dedicated test project whose data may be retained.

The guide does not install tools or create a local cluster. Select and prepare the local Docker or Kubernetes runtime separately according to [deployment.md](deployment.md). No step uses an external Kubernetes context.

## 2. Required tools and evidence

The operator environment needs:

- the Go toolchain declared by `go.mod`;
- `curl`;
- `jq`;
- `shasum` or an equivalent SHA-256 tool;
- a configured NATS CLI context for the isolated NATS server;
- Docker or `kubectl`, depending on the selected local runtime;
- access to the controlled YouTrack endpoint's request/state evidence without printing its token.

Record:

- repository commit and image identity;
- configuration and active-procedure revision;
- start and stop timestamps in UTC;
- application JSON logs;
- HTTP status and response JSON for each request;
- stream sequence, link key, episode, ticket id, and relevant KV values;
- controlled YouTrack requests and resulting issue/comment state;
- consumer metadata before restart and after restart.

Never record credential values, Authorization headers, unrestricted environment output, non-test webhook bodies, or decoded Kubernetes Secrets.

## 3. Local environment contract

The verification target must provide:

| Dependency | Required test behaviour |
|---|---|
| NATS | JetStream with persistent file storage; disposable test credentials; stream/buckets absent initially or already compatible |
| YouTrack | accepts the four API operations used by aegis; project short name `SRE`; observable issues/comments; controllable unresolved/resolved state |
| aegis | one replica built from the recorded commit; exact `procedures/now/`; isolated configuration and secrets |

The controlled YouTrack endpoint must support:

```text
GET  /api/admin/projects/SRE?fields=id
POST /api/issues?fields=idReadable
POST /api/issues/<id>/comments
GET  /api/issues/<id>?fields=resolved
```

It returns one stable internal project id, a new readable id for each creation, `null` for an unresolved issue, and an epoch-millisecond timestamp in the range 2000-01-01 through 2099-12-31 for a resolved issue. It must expose captured method/path/request JSON and resulting issue/comment state to the operator without exposing the Bearer token.

The active procedure currently fixes the project short name to `SRE` and prefixes summaries with `test`. This is implementation evidence, not a configurable verification choice.

## 4. Repository verification

From the repository root:

```sh
go test ./...
```

Pass criterion: every package passes. These tests cover configuration validation, procedure loading and CEL compilation, NATS resource compatibility, durable delivery, redelivery/Term, HTTP contracts, linking, ticketing, reverse closure, startup/shutdown, and log safety.

Also confirm the active procedure inventory:

```sh
find procedures/now -type f -name '*.yaml' -print | sort
```

Expected files:

```text
procedures/now/closure.yaml
procedures/now/linking.yaml
procedures/now/modules/links.yaml
procedures/now/modules/records.yaml
procedures/now/ticket.yaml
procedures/now/youtrack.yaml
```

## 5. Configuration verification

Inspect names and paths without printing secret values:

```sh
go test ./internal/config
```

Pass criterion: the configuration package passes all missing, empty, duplicate, malformed, URL, listener, merge, unknown-key, and secret-redaction cases.

For the deployed target, confirm only:

- all eight YAML key names are present;
- `procedures.dir` points to the mounted active tree;
- both environment variable names exist;
- no secret value is present in YAML, rendered ConfigMaps, image layers, or command arguments.

Do not use an environment dump to prove presence. In Kubernetes inspect Secret key names; in Docker inspect the prepared environment-file names without printing the file content during evidence capture.

## 6. Start and readiness verification

Start the isolated NATS and controlled YouTrack endpoint, then start one aegis instance. Follow [runbook.md](runbook.md) for the selected runtime.

Pass criteria:

1. `NATS connected` appears once for the successful startup connection;
2. `store ready` identifies the configured stream and two buckets;
3. consumer-start records appear in order `linking`, `closure`, `ticket`;
4. `listening` appears after all three consumers;
5. the TCP readiness check passes only after `listening`;
6. there is no `start failed`, `consumer loop stopped`, or `stopped on error`.

Inspect NATS metadata:

```sh
export AEGIS_NATS_CONTEXT='replace-with-local-context'
export AEGIS_STREAM='AEGIS'
export AEGIS_DATA_BUCKET='aegis'
export AEGIS_RECORDS_BUCKET='aegis_records'
nats --context "$AEGIS_NATS_CONTEXT" stream info "$AEGIS_STREAM"
nats --context "$AEGIS_NATS_CONTEXT" kv info "$AEGIS_DATA_BUCKET"
nats --context "$AEGIS_NATS_CONTEXT" kv info "$AEGIS_RECORDS_BUCKET"
```

Pass criteria: stream storage is file and subjects are exactly `aegis.>`; data bucket has no TTL; records bucket TTL is seven days.

Inspect the three consumers using the commands in [runbook.md](runbook.md). Pass criterion: each has its documented filter, explicit acknowledgement, maximum acknowledgement pending `1`, acknowledgement wait `30s`, maximum deliveries `20`, and deliver policy `new`.

## 7. Prepare a unique verification identity

Set the local application URL and a unique alert name. Keep these values for the entire run:

```sh
export AEGIS_BASE_URL='http://127.0.0.1:8080'
export AEGIS_ALERTNAME="AegisV1Verify-$(date -u +%Y%m%dT%H%M%SZ)"
export AEGIS_START_1='2026-11-19T08:00:00Z'
export AEGIS_START_2='2026-11-19T08:05:00Z'
export AEGIS_START_3='2026-11-19T08:10:00Z'
export AEGIS_START_4='2026-11-19T08:15:00Z'
export AEGIS_START_5='2026-11-19T08:20:00Z'
export AEGIS_LINK_HASH="$(printf '%s' "$AEGIS_ALERTNAME" | shasum -a 256 | awk '{print $1}')"
export AEGIS_LINK_KEY="link.$AEGIS_LINK_HASH"
printf '%s\n' "$AEGIS_ALERTNAME" "$AEGIS_LINK_KEY"
```

Use fixed valid timestamps so expected issue/comment text is deterministic. Uniqueness comes from `AEGIS_ALERTNAME`, not the timestamps.

## 8. First firing alert: ingestion, linking, and ticket creation

Build and send one Alertmanager webhook:

```sh
export AEGIS_PAYLOAD_1="$(jq -cn \
  --arg name "$AEGIS_ALERTNAME" \
  --arg started "$AEGIS_START_1" \
  '{externalURL:"https://alertmanager.local",alerts:[{status:"firing",labels:{alertname:$name,instance:"verify-01"},startsAt:$started}]}')"
export AEGIS_RESPONSE_1="$(curl --silent --show-error --fail-with-body \
  --header 'Content-Type: application/json' \
  --data-binary "$AEGIS_PAYLOAD_1" \
  "$AEGIS_BASE_URL/v1/alertmanager")"
printf '%s\n' "$AEGIS_RESPONSE_1" | jq .
export AEGIS_RECORD_1="$(printf '%s' "$AEGIS_RESPONSE_1" | jq -er '.record')"
export AEGIS_SEQ_1="$(printf '%s' "$AEGIS_RESPONSE_1" | jq -er '.events[0]')"
```

HTTP pass criteria:

- status is `200`;
- `record` has form `record.<ULID>`;
- `events` contains exactly one positive stream sequence.

Wait for `alert linked` and `ticket created` carrying this link and episode, then poll the controlled-test KV until the link contains the created ticket id and its ticket-index key exists. `ticket created` is emitted before those two persistence steps, so that log alone is not the final-state barrier. Read only the controlled-test state:

```sh
nats --context "$AEGIS_NATS_CONTEXT" kv get "$AEGIS_DATA_BUCKET" "$AEGIS_LINK_KEY" --raw
nats --context "$AEGIS_NATS_CONTEXT" kv get "$AEGIS_RECORDS_BUCKET" "$AEGIS_RECORD_1" --raw | jq .
export AEGIS_MEMBER_1="member.$AEGIS_LINK_HASH.$AEGIS_SEQ_1.$AEGIS_RECORD_1.0"
nats --context "$AEGIS_NATS_CONTEXT" kv get "$AEGIS_DATA_BUCKET" "$AEGIS_MEMBER_1" --raw | jq .
```

Linking pass criteria:

- episode equals `AEGIS_SEQ_1` as a JSON string;
- membership points to the link, episode, record, and alert index `0`;
- record contains the original webhook data and matching `received_at`/path metadata;
- `alert linked` reports `opened: true`.

Obtain `AEGIS_TICKET_1` from the `ticket created` record or the final link value, then inspect the link and index:

```sh
export AEGIS_TICKET_1='replace-with-created-readable-id'
nats --context "$AEGIS_NATS_CONTEXT" kv get "$AEGIS_DATA_BUCKET" "$AEGIS_LINK_KEY" --raw | jq .
nats --context "$AEGIS_NATS_CONTEXT" kv get "$AEGIS_DATA_BUCKET" "ticket.$AEGIS_TICKET_1" --raw | jq .
```

Ticket pass criteria:

- link is `{"state":"open","ticket":"<id>","episode":"<AEGIS_SEQ_1>"}` by JSON equality;
- ticket index is `{"link":"<AEGIS_LINK_KEY>"}` by JSON equality;
- controlled YouTrack shows one project-resolution request and one issue creation;
- summary is `test AEGIS-<episode padded to at least 8 characters> <AEGIS_ALERTNAME>`;
- description is `https://alertmanager.local`, two newlines, then `firing  <AEGIS_ALERTNAME>  since <AEGIS_START_1>`;
- no comment was added on the creation branch.

## 9. Repeated firing alert: same episode and comment

Keep the controlled issue unresolved and send another firing alert:

```sh
export AEGIS_PAYLOAD_2="$(jq -cn \
  --arg name "$AEGIS_ALERTNAME" \
  --arg started "$AEGIS_START_2" \
  '{externalURL:"https://alertmanager.local",alerts:[{status:"firing",labels:{alertname:$name,instance:"verify-01"},startsAt:$started}]}')"
export AEGIS_RESPONSE_2="$(curl --silent --show-error --fail-with-body \
  --header 'Content-Type: application/json' \
  --data-binary "$AEGIS_PAYLOAD_2" \
  "$AEGIS_BASE_URL/v1/alertmanager")"
export AEGIS_RECORD_2="$(printf '%s' "$AEGIS_RESPONSE_2" | jq -er '.record')"
export AEGIS_SEQ_2="$(printf '%s' "$AEGIS_RESPONSE_2" | jq -er '.events[0]')"
printf '%s\n' "$AEGIS_RESPONSE_2" | jq .
```

Pass criteria:

- a new record and sequence are returned;
- link remains open with ticket `AEGIS_TICKET_1` and episode `AEGIS_SEQ_1`;
- membership exists under `member.<hash>.<AEGIS_SEQ_1>.<AEGIS_RECORD_2>.0`;
- `alert linked` reports `opened: false`;
- YouTrack poll reads `AEGIS_TICKET_1` as unresolved;
- exactly one new comment is `Alertmanager: firing  <AEGIS_ALERTNAME>  since <AEGIS_START_2>`;
- `comment added` identifies the same link, episode, and ticket;
- no second issue is created.

## 10. Resolved Alertmanager status on an open link

Keep the YouTrack issue unresolved and send a resolved Alertmanager alert:

```sh
export AEGIS_PAYLOAD_3="$(jq -cn \
  --arg name "$AEGIS_ALERTNAME" \
  --arg started "$AEGIS_START_3" \
  '{externalURL:"https://alertmanager.local",alerts:[{status:"resolved",labels:{alertname:$name,instance:"verify-01"},startsAt:$started}]}')"
export AEGIS_RESPONSE_3="$(curl --silent --show-error --fail-with-body \
  --header 'Content-Type: application/json' \
  --data-binary "$AEGIS_PAYLOAD_3" \
  "$AEGIS_BASE_URL/v1/alertmanager")"
printf '%s\n' "$AEGIS_RESPONSE_3" | jq .
```

Pass criteria:

- linking keeps the same open episode;
- Alertmanager `resolved` does not close the link;
- YouTrack is polled and receives exactly one new comment `Alertmanager: resolved  <AEGIS_ALERTNAME>  since <AEGIS_START_3>`;
- link and ticket index remain unchanged.

## 11. Reverse closure webhook

Send the external workflow event for the current issue:

```sh
export AEGIS_CLOSURE_RESPONSE="$(curl --silent --show-error --fail-with-body \
  --request POST \
  --header 'Content-Type: application/json' \
  --data-binary "{\"issue\":\"$AEGIS_TICKET_1\",\"resolved\":true}" \
  "$AEGIS_BASE_URL/v1/youtrack")"
test -z "$AEGIS_CLOSURE_RESPONSE"
```

Pass criteria:

- HTTP status is `200` with an empty body;
- `youtrack webhook published` appears with its event sequence;
- `link closed` identifies `AEGIS_TICKET_1`, `AEGIS_LINK_KEY`, and episode `AEGIS_SEQ_1`;
- link becomes `{"state":"closed","ticket":"<AEGIS_TICKET_1>","episode":"<AEGIS_SEQ_1>"}`;
- ticket index remains unchanged.

Repeat the same closure request once. Pass criterion: `closure skipped` reports state `closed`, the link value does not change, and the request still returns `200`.

## 12. New episode after closure

Send a new firing alert:

```sh
export AEGIS_PAYLOAD_4="$(jq -cn \
  --arg name "$AEGIS_ALERTNAME" \
  --arg started "$AEGIS_START_4" \
  '{externalURL:"https://alertmanager.local",alerts:[{status:"firing",labels:{alertname:$name,instance:"verify-01"},startsAt:$started}]}')"
export AEGIS_RESPONSE_4="$(curl --silent --show-error --fail-with-body \
  --header 'Content-Type: application/json' \
  --data-binary "$AEGIS_PAYLOAD_4" \
  "$AEGIS_BASE_URL/v1/alertmanager")"
export AEGIS_RECORD_4="$(printf '%s' "$AEGIS_RESPONSE_4" | jq -er '.record')"
export AEGIS_SEQ_4="$(printf '%s' "$AEGIS_RESPONSE_4" | jq -er '.events[0]')"
printf '%s\n' "$AEGIS_RESPONSE_4" | jq .
```

Wait for the second `ticket created` record, set its readable id, then poll until the link contains that id and its ticket-index key exists:

```sh
export AEGIS_TICKET_2='replace-with-second-readable-id'
nats --context "$AEGIS_NATS_CONTEXT" kv get "$AEGIS_DATA_BUCKET" "$AEGIS_LINK_KEY" --raw | jq .
nats --context "$AEGIS_NATS_CONTEXT" kv get "$AEGIS_DATA_BUCKET" "ticket.$AEGIS_TICKET_2" --raw | jq .
```

Pass criteria:

- `AEGIS_SEQ_4` differs from `AEGIS_SEQ_1` and becomes the new episode;
- `alert linked` reports `opened: true`;
- a second issue is created with the new padded episode;
- link is open with `AEGIS_TICKET_2` and episode `AEGIS_SEQ_4`;
- new membership uses episode `AEGIS_SEQ_4`;
- old membership and `ticket.AEGIS_TICKET_1` remain present.

Send another closure event for the old ticket. Pass criterion: `closure skipped` reports `other ticket`, and the link remains open with `AEGIS_TICKET_2`.

## 13. Poll-before-comment closure

Use the controlled YouTrack endpoint to change `AEGIS_TICKET_2` from unresolved to a valid resolved timestamp. Send one more firing alert with the same identity.

```sh
export AEGIS_PAYLOAD_5="$(jq -cn \
  --arg name "$AEGIS_ALERTNAME" \
  --arg started "$AEGIS_START_5" \
  '{externalURL:"https://alertmanager.local",alerts:[{status:"firing",labels:{alertname:$name,instance:"verify-01"},startsAt:$started}]}')"
curl --silent --show-error --fail-with-body \
  --header 'Content-Type: application/json' \
  --data-binary "$AEGIS_PAYLOAD_5" \
  "$AEGIS_BASE_URL/v1/alertmanager" | jq .
```

Pass criteria:

- ticket procedure polls `AEGIS_TICKET_2`;
- it does not add a comment;
- `closure published` is logged;
- closure consumes the synthetic `aegis.youtrack` event;
- `link closed` is logged;
- link becomes closed with `AEGIS_TICKET_2` and the current episode.

This check proves that workflow ingress and poll-before-comment converge on the same closure procedure.

## 14. Persistence and restart

Before restart, record:

```sh
nats --context "$AEGIS_NATS_CONTEXT" consumer info "$AEGIS_STREAM" linking
nats --context "$AEGIS_NATS_CONTEXT" consumer info "$AEGIS_STREAM" closure
nats --context "$AEGIS_NATS_CONTEXT" consumer info "$AEGIS_STREAM" ticket
nats --context "$AEGIS_NATS_CONTEXT" kv get "$AEGIS_DATA_BUCKET" "$AEGIS_LINK_KEY" --raw | jq .
```

Perform a normal clean replacement of the single aegis process without replacing NATS or its volume. Wait for readiness and repeat the commands.

Pass criteria:

- all three durable consumers retain their acknowledgement floors and creation identity;
- no already-acknowledged event is replayed;
- link, memberships, and both ticket indexes remain;
- startup logs show `created: false` for all three NATS resources;
- consumer-start order and readiness remain correct;
- no duplicate issue or comment appears solely because of restart.

## 15. Clean stop and restart

Stop the replacement normally with a grace period longer than ten seconds.

Pass criteria:

- `stopping` identifies the signal;
- final record is `stopped`;
- exit status is `0`;
- there is no forced-kill termination reason;
- after another start, the process becomes Ready against the same persistent state.

## 16. HTTP negative checks

Use only non-secret controlled payloads:

```sh
curl --silent --show-error --dump-header - --output /dev/null --write-out '%{http_code}\n' \
  --request GET "$AEGIS_BASE_URL/v1/youtrack"
curl --silent --show-error --output /dev/null --write-out '%{http_code}\n' \
  --request POST --header 'Content-Type: application/json' --data-binary '{}' \
  "$AEGIS_BASE_URL/v1/youtrack/"
curl --silent --show-error --output /dev/null --write-out '%{http_code}\n' \
  --request POST --header 'Content-Type: application/json' --data-binary '{' \
  "$AEGIS_BASE_URL/v1/youtrack"
```

Expected statuses are `405`, `404`, and `400` respectively. The `405` response carries `Allow: POST`; every refusal body contains only the standard HTTP status text; logs contain `webhook refused` without request content.

The repository test suite covers the 4 MiB boundary and publish/store size mapping without requiring a large manual payload in operational evidence.

## 17. Retry and duplicate evidence

Do not inject partial failures into a shared or persistent external system. The repository tests are the required evidence for:

- repeated `Nats-Msg-Id` deduplication inside the stream duplicate window;
- redelivery after handler failure;
- Term and `message abandoned` on maximum delivery;
- membership create-or-keep;
- duplicate closure sources;
- ticket-index and link-write partial failures;
- possible duplicate issue when issue creation succeeds but its commit chain is lost;
- no rollback of completed external effects.

For an isolated failure-injection environment, any additional manual test needs its own reviewed fault point, expected partial state, and cleanup plan before execution.

## 18. Result record

Record one result for each row:

| Check | Result | Evidence reference |
|---|---|---|
| repository `go test ./...` | PASS/FAIL | command output |
| active procedure inventory | PASS/FAIL | sorted file list and commit |
| configuration contract | PASS/FAIL | config test output and key-name inspection |
| startup order and readiness | PASS/FAIL | log/event timestamps and probe state |
| NATS stream/buckets | PASS/FAIL | metadata output |
| durable consumers | PASS/FAIL | configuration/counters before run |
| first ingestion and record | PASS/FAIL | HTTP response and record key |
| linking and membership | PASS/FAIL | link/member JSON and log sequence |
| first ticket creation | PASS/FAIL | issue request/state, index, attached link |
| repeated firing and comment | PASS/FAIL | second event, unchanged episode, comment |
| resolved Alertmanager status | PASS/FAIL | comment and still-open link |
| reverse closure | PASS/FAIL | empty HTTP response, closure logs, closed link |
| duplicate closure | PASS/FAIL | skipped log and unchanged link |
| new episode and ticket | PASS/FAIL | new sequence, membership, issue, link |
| stale old-ticket closure | PASS/FAIL | `other ticket` and unchanged current link |
| poll-before-comment closure | PASS/FAIL | poll, synthetic event, no comment, closed link |
| persistent restart | PASS/FAIL | consumer floors and KV before/after |
| clean stop and restart | PASS/FAIL | final log, exit status, subsequent readiness |
| HTTP negative cases | PASS/FAIL | statuses, headers, sanitized logs |

A failed row blocks the Phase 5 operational checkpoint unless the mismatch is recorded as a `GAP-*` with an explicit disposition.

## 19. Cleanup

Do not delete individual KV keys or stream messages to clean the run. Their relationships are part of what the procedure verifies.

After evidence is saved and no process uses the environment:

1. stop aegis cleanly;
2. stop the controlled YouTrack endpoint;
3. remove only the explicitly identified disposable local deployment;
4. remove its dedicated NATS volume as one isolated unit if no other test uses it;
5. remove local secret files through the approved local-secret workflow;
6. retain only sanitized verification evidence.

If the procedure was accidentally pointed at a shared system, stop immediately and report the exact created identity and time range. Do not attempt ad hoc issue, KV, stream, consumer, or volume deletion.
