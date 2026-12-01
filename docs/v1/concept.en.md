# aegis v1: product concept

> This is the primary English version. Russian translation: [concept.ru.md](concept.ru.md).

## 1. Purpose

aegis is an event-driven core connecting Alertmanager and YouTrack. It receives an Alertmanager webhook, stores the original notification, extracts individual alerts, groups repetitions of one problem into an episode, and maintains a YouTrack ticket for that episode. While the ticket remains open, subsequent alerts add comments. When the ticket is resolved, aegis closes the link; the next firing event of the same identity opens a new episode and creates a new ticket.

The current version is a proof of concept. Its complete product cycle includes:

- receiving and storing an Alertmanager webhook;
- grouping alerts into links and episodes;
- creating a ticket for a new episode;
- adding comments to an existing ticket;
- detecting an already-resolved ticket;
- closing a link through the reverse channel;
- starting a new episode after closure.

Normative behaviour is defined in [`openspec/specs/`](../../openspec/specs/). This document explains it as one system and introduces no additional requirements.

## 2. System boundary

The aegis v1 boundary includes one `aegis` process, two HTTP endpoints, NATS JetStream and KV behind core interfaces, the YAML procedure and module loader, the CEL environment, the step runner, and the YouTrack HTTP client.

The external dependencies are:

- Alertmanager, which sends the webhook;
- NATS with JetStream;
- the YouTrack REST API;
- an external YouTrack workflow that reports ticket state;
- an ingress that exposes the endpoint and performs authentication.

aegis does not implement Alertmanager itself, the YouTrack workflow, ingress, NATS administration, or a user interface. The current POC also excludes dynamic procedure reload, horizontal scaling of one consumer, a dead-letter stream, deletion of accumulated data, a universal alert identity rule, and production hardening of NATS.

## 3. Architectural shape

One process contains:

- an HTTP server with exact routes `POST /v1/alertmanager` and `POST /v1/youtrack`;
- two logical KV stores;
- an event bus on the configured JetStream stream;
- durable consumers `linking`, `ticket`, and `closure`;
- a loader and runner for four active YAML procedures;
- a YouTrack client;
- structured JSON logging and startup/shutdown control.

The Alertmanager endpoint remains a specialized Go handler. `linking`, `ticket`, `closure`, and the YouTrack endpoint are described by the active files under [`procedures/now/`](../../procedures/now/). The runner knows neither their names nor their domain logic: it loads the validated model and executes the declared steps.

NATS has two distinct roles:

- the stream named by `nats.stream` stores events on subject `aegis.>` and provides acknowledged publication and redelivery;
- KV buckets store records and current domain state.

The separation is represented by the `Bus` and `Store` interfaces, although both current implementations use NATS.

## 4. Data model

### 4.1 Record

A record is the immutable representation of one accepted Alertmanager webhook. Every successful request creates a new record even when its body equals an earlier one.

Its key has the form:

```text
record.<ULID>
```

The value contains the ULID, UTC receive time, request path, and original JSON body. Records reside in the file-backed KV bucket named by `nats.records_bucket`, with a seven-day TTL. The core neither updates nor deletes a record after creation.

### 4.2 Alert and alert event

An alert is an element of the stored record's `body.alerts` array. It is not stored as a separate object: the record key and zero-based array index address it.

After writing the record, the core publishes one `aegis.alert` event for each array element, in order:

```json
{"record":"record.<ULID>","alert":0}
```

Publication of the next event begins only after acknowledgement of the previous one. The identity of a persisted event is its sequence in the configured stream.

### 4.3 Link

A link is the current state of a problem of one identity. In v1 the identity is only the string value of `labels.alertname`; other labels do not affect grouping. The link key contains the lowercase hexadecimal SHA-256 of that string:

```text
link.<64-character-hash>
```

An open link without a ticket has the value:

```json
{"state":"open","episode":"42"}
```

After ticket creation it has the form:

```json
{"state":"open","ticket":"AEGIS-123","episode":"42"}
```

A closed link retains the ticket and episode:

```json
{"state":"closed","ticket":"AEGIS-123","episode":"42"}
```

### 4.4 Episode

An episode is one lifetime interval of a link from opening to closure. Its identifier is the decimal sequence of the `aegis.alert` event that opened an absent or closed link. Every later alert on the open link retains this identifier.

After closure, the old link value remains in KV. A new firing event overwrites it with an open value carrying a new episode. Historical membership objects and ticket index entries are not deleted.

### 4.5 Membership

Membership records that a particular record alert belongs to a particular episode:

```text
member.<hash>.<episode>.<record-key>.<alert-index>
```

The value contains exactly `link`, `episode`, `record`, and `alert`. It is written in create-or-keep mode: redelivery accepts an existing value and does not overwrite it. Active procedures do not read membership; it remains an observable trace of episode composition.

### 4.6 Ticket index

The index locates a link by the ticket's readable id:

```text
ticket.AEGIS-123
```

```json
{"link":"link.<hash>"}
```

The index is created after successful ticket creation and before writing the ticket id into the link. It is neither overwritten nor deleted. Old index entries may therefore remain after a partial failure or a new episode; the closure handler additionally compares the link's current ticket id.

## 5. Forward flow: Alertmanager → YouTrack

### 5.1 Webhook ingestion

`POST /v1/alertmanager` accepts JSON no larger than 4 MiB. After validating the body, processing is detached from client request cancellation. The core creates a record and then publishes alert events. The success response contains the record key and the sequences of published events.

If record creation or an event publication fails, already acknowledged effects remain. A record may exist without all events, and some events may have been published before failure. There is no transaction between KV and the stream.

### 5.2 Linking

Consumer `linking` reads `aegis.alert`, loads the record and selected alert, derives the identity, and reads the current link.

Behaviour depends on state:

| Alert | Current link | Result |
|---|---|---|
| `firing` | absent | open a link with a new episode |
| `firing` | `closed` | open a new episode |
| any state | `open` | retain the link and episode |
| not `firing` | absent or `closed` | skip successfully |
| any state | unknown state value | skip successfully |

For an alert accepted into an open link, the procedure creates membership and publishes `aegis.link`:

```json
{"link":"link.<hash>","record":"record.<ULID>","alert":0}
```

### 5.3 Ticket creation

Consumer `ticket` re-reads the current link, record, and alert. If the link is open and has no ticket id, the procedure:

1. builds the summary and description;
2. resolves the internal id of project `OPS`, caching only a successful result;
3. creates an issue in YouTrack;
4. writes `ticket.<readable-id>`;
5. updates the link with the ticket id.

The summary has the form `test AEGIS-<episode padded to at least 8 bytes> <alertname>`. The description contains `externalURL`, followed by the selected alert's status, alertname, and `startsAt`.

The order is part of the partial-effect model: a created issue may remain without an index, and an index may remain without a ticket id in the link if the next step fails.

### 5.4 Repeated alert

If the open link already contains a ticket id, the procedure first requests that issue's `resolved` field.

- For an unresolved issue it adds `Alertmanager: <status>  <alertname>  since <startsAt>` as a comment.
- For a resolved issue it adds no comment and publishes a synthetic `aegis.youtrack` event instead.

Polling before a comment closes the gap where the external YouTrack webhook did not arrive or has not yet been processed.

## 6. Reverse flow: YouTrack → closed link

The external YouTrack workflow sends its own compact body to `POST /v1/youtrack`:

```json
{"issue":"AEGIS-123","resolved":true}
```

Ingress is responsible for access and authentication. The core checks only the common HTTP constraints and publishes the accepted JSON body byte-for-byte on `aegis.youtrack`. The endpoint neither accesses KV nor interprets fields.

The `ticket` procedure publishes the same payload when polling finds a resolved issue. Both sources converge on consumer `closure`.

`closure` acts only on a JSON object with boolean `resolved: true`. It then:

1. requires string `issue`;
2. reads `ticket.<issue>`;
3. reads the link named by the index;
4. verifies that the link is open and its ticket id equals the issue;
5. uses one `Put` to replace it with the closed value while preserving ticket and episode.

A missing index or link, an already-closed link, a link without a ticket id, and an event for an old ticket are successful skip states. Malformed data or a store failure causes redelivery.

## 7. Link lifecycle

```text
absent --firing--> open without ticket
open without ticket --issue created--> open with ticket
open with ticket --resolution event--> closed
closed --firing--> open new episode without ticket
```

A resolved Alertmanager alert does not close a link by itself. If the link is open, the alert joins the same episode and triggers the ticket procedure: it polls YouTrack and then comments or publishes a closure event. If no open link exists, the resolved alert is skipped.

Writers are separated by transition:

- `linking` creates or reopens a link and never overwrites an open one;
- `ticket` adds a ticket id only to an open link without a ticket;
- `closure` is the sole writer of the `open → closed` transition.

This separation and serial processing by each durable consumer reduce race opportunities but do not create a transaction across procedures.

## 8. YAML procedures and CEL

At startup the core loads all `*.yaml` files from `procedures.dir` and modules from `procedures.dir/modules`. Files are sorted and fully validated, and CEL expressions are compiled before connecting to NATS. A read, schema, module-reference, or CEL error stops startup.

The active set contains:

| File | Trigger | Responsibility |
|---|---|---|
| `linking.yaml` | `aegis.alert` | link, episode, membership, and `aegis.link` |
| `ticket.yaml` | `aegis.link` | create, index, attach, poll, comment, and synthetic closure |
| `closure.yaml` | `aegis.youtrack` | indexed transition of a link to `closed` |
| `youtrack.yaml` | `/v1/youtrack` | reverse-event publication |
| `modules/records.yaml` | module | payload/record/alert checks and record reading |
| `modules/links.yaml` | module | link decoding and checks |

A procedure declares one HTTP or bus trigger, optional modules, checks, and ordered steps. The current runtime supports `assert`, `compute`, `store_get`, `store_put`, `publish_event`, `create_ticket`, `comment`, `get_ticket`, `log`, `if`, `stop`, `call`, and `return`.

CEL is used only for pure computations and conditions. Go steps perform side effects. An expression sees `input`, outputs of earlier steps, and a closed function set; an action or named check receives only declared parameters. Procedures and CEL are not reloaded while the process runs.

## 9. Delivery, retries, and partial effects

Each bus procedure has its own durable consumer. It processes at most one message at a time, uses explicit acknowledgement, a 30-second `AckWait`, and at most 20 deliveries.

A successful run acknowledges the message. An error leaves it unacknowledged, and NATS redelivers after `AckWait`. The twentieth failed delivery ends with terminal acknowledgement and a `message abandoned` record; there is no separate dead-letter subject.

Before each external call a bus procedure sends `InProgress`. Store and bus calls are bounded by five seconds, and YouTrack calls by ten seconds. An `InProgress` error prevents the associated call.

A retry always starts the procedure from the beginning and reads state again. There is no common transaction and no continuation from the middle. Retry safety combines several mechanisms:

- links are re-read before decisions;
- immutable objects use create or create-or-keep mode;
- publications use deterministic `Nats-Msg-Id` values;
- a closed link is not closed again;
- external effects are ordered so that a later run can recognize persisted state.

Execution remains at-least-once. A lost YouTrack response may cause a duplicate issue or comment; a publish timeout may mean the event was already persisted; an old ticket index can remain forever. These consequences are known properties of the POC.

## 10. Startup, readiness, and shutdown

Startup order is:

1. read configuration;
2. load and validate procedures;
3. connect to NATS;
4. create or check the stream and KV buckets;
5. create consumers in deterministic order, including `closure` before `ticket`;
6. open the HTTP listener and emit `listening`.

An open HTTP port means stores and consumers are ready. Unreachable NATS, incompatible existing storage, an invalid procedure, or consumer-creation failure prevents the process from reaching listening state.

On SIGTERM or SIGINT after startup, the process stops accepting new connections, gives current HTTP requests up to ten seconds, then stops consumers and closes NATS. A clean stop exits with status 0. A terminal HTTP or NATS failure after readiness stops the process with status 1.

## 11. Configuration and data safety

YAML configuration supplies the NATS URL/user, stream and two bucket names, HTTP listen address, YouTrack base URL, and procedure directory. `NATS_PASSWORD` and `YOUTRACK_TOKEN` come from the environment.

The core does not log webhook bodies, tokens, or credentials. Logs contain one JSON object per line; outcome records carry the record/link/episode/ticket identifiers and sequence needed for tracing.

The core does not implement HTTP authentication or TLS. The endpoint must be exposed through an external ingress. Operational values, secrets, and deployment commands belong in `docs/v1/operations/` and are outside the concept.

## 12. Known limitations

- Alert identity uses only `alertname`; different instances with one name enter one link.
- One consumer processes its procedure's messages serially; there is no horizontal parallelism inside a consumer.
- There is no distributed transaction across KV, stream, and YouTrack.
- Repeated external operations can duplicate issues and comments in the documented lost-result cases.
- After 20 errors a message stops delivery without a dead-letter stream.
- The data bucket has no TTL, and the Store API has no delete; links, membership, and ticket indexes remain.
- The record bucket has a seven-day TTL, so membership may outlive the record it names.
- Procedures load only at startup and have no hot reload.
- The external YouTrack workflow and ingress require separate setup.
- The POC does not define NATS replication, capacity limits, or disaster recovery.

Future directions are recorded separately in `roadmap.md`, and current tasks in `backlog.md`. Neither document extends v1 behaviour without a separate OpenSpec change.
