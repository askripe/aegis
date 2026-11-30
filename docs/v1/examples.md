# aegis v1 behaviour examples

> This is the primary English version. Russian translation: [examples.ru.md](examples.ru.md).

The examples use illustrative ULIDs, sequences, hashes, readable issue ids, and the accepted production resource names `AEGIS`, `aegis`, and `aegis_records`. Resource names remain configurable. They show current endpoint, event, key, and value shapes but do not replace OpenSpec requirements.

## 1. Initial webhook

One firing alert:

```http
POST /v1/alertmanager HTTP/1.1
Content-Type: application/json

{
  "externalURL": "https://alertmanager.example",
  "alerts": [
    {
      "status": "firing",
      "labels": {
        "alertname": "DiskFull",
        "instance": "db-01"
      },
      "startsAt": "2026-11-19T08:00:00Z"
    }
  ]
}
```

Illustrative successful response:

```http
HTTP/1.1 200 OK
Content-Type: application/json

{"record":"record.01KAEGIS000000000000000001","events":[42]}
```

Record created in `aegis_records`:

```text
key: record.01KAEGIS000000000000000001
```

```json
{"id":"01KAEGIS000000000000000001","received_at":"2026-11-19T08:00:01Z","path":"/v1/alertmanager","body":{"externalURL":"https://alertmanager.example","alerts":[{"status":"firing","labels":{"alertname":"DiskFull","instance":"db-01"},"startsAt":"2026-11-19T08:00:00Z"}]}}
```

Event in stream `AEGIS`:

```text
subject: aegis.alert
Nats-Msg-Id: alertmanager:01KAEGIS000000000000000001:0
sequence: 42
```

```json
{"record":"record.01KAEGIS000000000000000001","alert":0}
```

## 2. First firing alert

Let `H` be the lowercase hexadecimal SHA-256 of `DiskFull`. The `linking` procedure reads `link.H`, finds it absent, and creates:

```text
key: link.H
value: {"state":"open","episode":"42"}
```

It then creates membership:

```text
key: member.H.42.record.01KAEGIS000000000000000001.0
value: {"link":"link.H","episode":"42","record":"record.01KAEGIS000000000000000001","alert":0}
```

and publishes:

```text
subject: aegis.link
Nats-Msg-Id: linking:42
```

```json
{"link":"link.H","record":"record.01KAEGIS000000000000000001","alert":0}
```

The `ticket` procedure creates an issue:

```text
project: SRE
summary: test AEGIS-00000042 DiskFull
description:
https://alertmanager.example

firing  DiskFull  since 2026-11-19T08:00:00Z
```

If YouTrack returns `AEGIS-123`, the ticket index is created first:

```text
key: ticket.AEGIS-123
value: {"link":"link.H"}
```

The link is then overwritten:

```text
key: link.H
value: {"state":"open","ticket":"AEGIS-123","episode":"42"}
```

## 3. Repeated firing alert

A second webhook receives another record ULID and, for example, sequence `43`. Ingestion does not merge records even when `alertname` is unchanged.

`linking` finds the open link, keeps it and episode `42`, creates `member.H.42.record.01KAEGIS000000000000000002.0`, and publishes `aegis.link` with `Nats-Msg-Id: linking:43`.

`ticket` sees `AEGIS-123` and requests:

```http
GET /api/issues/AEGIS-123?fields=resolved
Authorization: Bearer <token>
```

For an unresolved issue YouTrack returns `{"resolved":null}` and the procedure adds:

```text
Alertmanager: firing  DiskFull  since 2026-11-19T08:05:00Z
```

The link and ticket index do not change.

## 4. Resolved alert on an open link

An Alertmanager alert with `status: resolved` receives, for example, sequence `44`. Because `link.H` is open, `linking` adds it to episode `42`, creates membership, and publishes `aegis.link`.

Alertmanager status does not close the link directly. `ticket` polls YouTrack again. If `resolved` is `null`, it adds a comment containing `resolved`. If it is a valid epoch-millisecond timestamp, the procedure publishes:

```text
subject: aegis.youtrack
Nats-Msg-Id: ticket:44
```

```json
{"issue":"AEGIS-123","resolved":true}
```

## 5. Ticket closure through workflow

The external workflow sends:

```http
POST /v1/youtrack HTTP/1.1
Content-Type: application/json

{"issue":"AEGIS-123","resolved":true}
```

The HTTP procedure publishes the body without re-encoding on subject `aegis.youtrack` with an id such as `youtrack:01KAEGIS000000000000000099`.

`closure` reads:

```text
ticket.AEGIS-123 -> {"link":"link.H"}
link.H           -> {"state":"open","ticket":"AEGIS-123","episode":"42"}
```

and writes:

```text
link.H -> {"state":"closed","ticket":"AEGIS-123","episode":"42"}
```

Repeating the workflow event finds `closed` and completes successfully without a write.

## 6. New episode after closure

The next firing `DiskFull` alert receives, for example, sequence `50`. `linking` finds the closed link and reopens it as `{"state":"open","episode":"50"}`. After membership creation, `ticket` creates another issue and replaces the link with `{"state":"open","ticket":"AEGIS-124","episode":"50"}`.

Historical `ticket.AEGIS-123` and `member.H.42...` records remain. A later closure event for `AEGIS-123` reads the current link with `AEGIS-124` and skips it as `other ticket`.

## 7. Linking redelivery

Suppose the first delivery for sequence `42` opened `link.H`, created membership, and sent a publication whose response was lost. On redelivery:

- the open link is not overwritten;
- create-or-keep accepts the existing membership;
- repeated `Nats-Msg-Id: linking:42` within the duplicate window does not create a second stream message;
- the delivery is acknowledged after PubAck.

Outside the duplicate window another stream message is possible, but downstream `ticket` rereads the current link and does not repeat issue creation after successful attachment.

## 8. Partial ticket-creation failure

### 8.1 Issue created, index not written

YouTrack may create `AEGIS-125` and then writing `ticket.AEGIS-125` may fail. The link still has no ticket id, so redelivery re-enters the creation branch and may create another issue. This is an allowed duplicate from a lost commit chain.

### 8.2 Index written, link not updated

If the index was created but `Put link.H` was not confirmed, redelivery rereads the link. If Put actually persisted, the ticket id prevents another issue. If it did not persist, another issue may be created and the old index remains.

## 9. Duplicate closure sources

The workflow webhook and poll-before-comment may report closure of `AEGIS-123` almost simultaneously. The `closure` consumer handles them sequentially: the first event closes the link; the second sees `closed` and skips without writing.

If a new firing event already opened the next episode between them, the old closure does not close it: the current link either has no ticket id or contains another ticket id.

## 10. Invalid forms

| Input | Result |
|---|---|
| invalid JSON on an HTTP endpoint | `400 Bad Request` |
| body larger than 4 MiB | `413 Request Entity Too Large` |
| `GET /v1/youtrack` | `405 Method Not Allowed`, `Allow: POST` |
| `POST /v1/youtrack/` | `404 Not Found` |
| `{ "resolved": false }` on `aegis.youtrack` | successful `closure skipped`, no store reads |
| `{ "resolved": true }` without string `issue` | handler error and redelivery |

## 11. Related procedures and specifications

- [`procedures/now/linking.yaml`](../../procedures/now/linking.yaml) — sections 2–4 and 6–7.
- [`procedures/now/ticket.yaml`](../../procedures/now/ticket.yaml) — sections 2–4 and 6–9.
- [`procedures/now/youtrack.yaml`](../../procedures/now/youtrack.yaml) — section 5.
- [`procedures/now/closure.yaml`](../../procedures/now/closure.yaml) — sections 5, 6, and 9.
- [ingestion spec](../../openspec/specs/ingestion/spec.md), [linking spec](../../openspec/specs/linking/spec.md), [ticketing spec](../../openspec/specs/ticketing/spec.md), [reverse-channel spec](../../openspec/specs/reverse-channel/spec.md).
