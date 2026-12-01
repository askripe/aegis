# Примеры поведения aegis v1

> Это русский перевод. Основная английская версия: [examples.md](examples.md).

Примеры используют условные ULID, sequence, hash, readable issue id и принятые production-имена ресурсов `AEGIS`, `aegis` и `aegis_records`. Имена ресурсов остаются настраиваемыми. Они показывают текущие формы endpoint, events, keys и values, но не заменяют требования OpenSpec.

## 1. Исходный webhook

Один firing alert:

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

Условный успешный ответ:

```http
HTTP/1.1 200 OK
Content-Type: application/json

{"record":"record.01KAEGIS000000000000000001","events":[42]}
```

Созданная запись в `aegis_records`:

```text
key: record.01KAEGIS000000000000000001
```

```json
{"id":"01KAEGIS000000000000000001","received_at":"2026-11-19T08:00:01Z","path":"/v1/alertmanager","body":{"externalURL":"https://alertmanager.example","alerts":[{"status":"firing","labels":{"alertname":"DiskFull","instance":"db-01"},"startsAt":"2026-11-19T08:00:00Z"}]}}
```

Событие stream `AEGIS`:

```text
subject: aegis.alert
Nats-Msg-Id: alertmanager:01KAEGIS000000000000000001:0
sequence: 42
```

```json
{"record":"record.01KAEGIS000000000000000001","alert":0}
```

## 2. Первый firing alert

Пусть `H` — lowercase hexadecimal SHA-256 строки `DiskFull`. Procedure `linking` читает `link.H`, не находит его и создаёт:

```text
key: link.H
value: {"state":"open","episode":"42"}
```

Затем создаётся membership:

```text
key: member.H.42.record.01KAEGIS000000000000000001.0
value: {"link":"link.H","episode":"42","record":"record.01KAEGIS000000000000000001","alert":0}
```

И публикуется:

```text
subject: aegis.link
Nats-Msg-Id: linking:42
```

```json
{"link":"link.H","record":"record.01KAEGIS000000000000000001","alert":0}
```

Procedure `ticket` создаёт issue:

```text
project: OPS
summary: test AEGIS-00000042 DiskFull
description:
https://alertmanager.example

firing  DiskFull  since 2026-11-19T08:00:00Z
```

Если YouTrack возвращает `AEGIS-123`, сначала создаётся индекс:

```text
key: ticket.AEGIS-123
value: {"link":"link.H"}
```

После этого link перезаписывается:

```text
key: link.H
value: {"state":"open","ticket":"AEGIS-123","episode":"42"}
```

## 3. Повторный firing alert

Второй webhook получает другой record ULID и, например, sequence `43`. Даже при том же `alertname` ingestion не объединяет записи.

`linking` находит open link, не перезаписывает его и сохраняет episode `42`. Он создаёт новый membership:

```text
member.H.42.record.01KAEGIS000000000000000002.0
```

Событие `aegis.link` использует новый id:

```text
Nats-Msg-Id: linking:43
```

`ticket` видит `AEGIS-123`, выполняет:

```http
GET /api/issues/AEGIS-123?fields=resolved
Authorization: Bearer <token>
```

Ответ незакрытого issue:

```json
{"resolved":null}
```

Тогда добавляется comment:

```text
Alertmanager: firing  DiskFull  since 2026-11-19T08:05:00Z
```

Link и ticket index не изменяются.

## 4. Resolved alert при open link

Alertmanager присылает alert с `status: resolved`, который получает sequence `44`. Поскольку `link.H` открыт, `linking` добавляет alert в тот же episode `42`, создаёт membership и публикует `aegis.link`.

Resolved status Alertmanager не закрывает link непосредственно. `ticket` снова опрашивает YouTrack:

- если `resolved` равен `null`, добавляется comment со словом `resolved`;
- если `resolved` является допустимым epoch-millisecond timestamp, публикуется closure event.

Пример synthetic closure:

```text
subject: aegis.youtrack
Nats-Msg-Id: ticket:44
```

```json
{"issue":"AEGIS-123","resolved":true}
```

## 5. Закрытие тикета через workflow

Внешний workflow отправляет:

```http
POST /v1/youtrack HTTP/1.1
Content-Type: application/json

{"issue":"AEGIS-123","resolved":true}
```

HTTP procedure публикует тело без перекодирования:

```text
subject: aegis.youtrack
Nats-Msg-Id: youtrack:01KAEGIS000000000000000099
```

`closure` читает:

```text
ticket.AEGIS-123 -> {"link":"link.H"}
link.H           -> {"state":"open","ticket":"AEGIS-123","episode":"42"}
```

И записывает:

```text
link.H -> {"state":"closed","ticket":"AEGIS-123","episode":"42"}
```

Повтор того же workflow event находит `closed` и успешно завершается без записи.

## 6. Новый episode после closure

Следующий firing alert `DiskFull` получает, например, sequence `50`. `linking` находит closed link и открывает его заново:

```text
link.H -> {"state":"open","episode":"50"}
```

Создаётся membership с episode `50`, затем `ticket` создаёт новый issue и заменяет link:

```text
link.H -> {"state":"open","ticket":"AEGIS-124","episode":"50"}
```

Старые объекты остаются:

```text
ticket.AEGIS-123 -> {"link":"link.H"}
member.H.42....
```

Позднее closure event для `AEGIS-123` читает текущий link с `AEGIS-124` и пропускается как `other ticket`.

## 7. Повторная доставка linking

Предположим, первая доставка sequence `42` успела:

1. открыть `link.H`;
2. создать membership;
3. отправить publish, ответ которого потерян.

При redelivery procedure начинается сначала:

- link уже open и не перезаписывается;
- create-or-keep принимает существующий membership;
- повторный `Nats-Msg-Id: linking:42` внутри duplicate window не создаёт второе stream message;
- после PubAck delivery подтверждается.

За пределами duplicate window второй stream message возможен, но downstream `ticket` перечитывает текущий link и не повторяет ветку создания issue после успешного attachment.

## 8. Частичный сбой ticket creation

### 8.1 Issue создан, index не записан

YouTrack мог создать `AEGIS-125`, после чего запись `ticket.AEGIS-125` завершилась ошибкой. Link всё ещё не содержит ticket id. Redelivery снова попадает в create branch и может создать ещё один issue. Это допустимый duplicate при потерянном commit chain.

### 8.2 Index записан, link не обновлён

Если index создан, а `Put link.H` не подтвердился, redelivery перечитывает link:

- если Put фактически сохранился, процедура увидит ticket id и не создаст новый issue;
- если Put не сохранился, процедура может создать новый issue, а старый index останется.

## 9. Duplicate closure sources

Workflow webhook и poll-before-comment могут почти одновременно сообщить о закрытии `AEGIS-123`. Consumer `closure` обрабатывает их последовательно:

1. первое событие закрывает link;
2. второе видит `closed` и завершает skip без записи.

Если между событиями новый firing уже открыл следующий episode, старое событие не закрывает его: текущий link либо не имеет ticket id, либо содержит другой ticket id.

## 10. Ошибочные формы

Примеры результатов без побочных эффектов:

| Input | Результат |
|---|---|
| invalid JSON на HTTP endpoint | `400 Bad Request` |
| body больше 4 MiB | `413 Request Entity Too Large` |
| `GET /v1/youtrack` | `405 Method Not Allowed`, `Allow: POST` |
| `POST /v1/youtrack/` | `404 Not Found` |
| `{ "resolved": false }` на `aegis.youtrack` | успешный `closure skipped`, без store reads |
| `{ "resolved": true }` без string `issue` | handler error и redelivery |

## 11. Связанные процедуры и спецификации

- [`procedures/now/linking.yaml`](../../procedures/now/linking.yaml) — разделы 2–4, 6–7.
- [`procedures/now/ticket.yaml`](../../procedures/now/ticket.yaml) — разделы 2–4, 6–9.
- [`procedures/now/youtrack.yaml`](../../procedures/now/youtrack.yaml) — раздел 5.
- [`procedures/now/closure.yaml`](../../procedures/now/closure.yaml) — разделы 5, 6 и 9.
- [ingestion spec](../../openspec/specs/ingestion/spec.md), [linking spec](../../openspec/specs/linking/spec.md), [ticketing spec](../../openspec/specs/ticketing/spec.md), [reverse-channel spec](../../openspec/specs/reverse-channel/spec.md).
