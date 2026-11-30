# Диаграммы aegis v1

> Это русский перевод. Основная английская версия: [diagrams.md](diagrams.md).

Диаграммы объясняют текущую реализацию. Нормативные детали находятся в [`openspec/specs/`](../../openspec/specs/).

## 1. Компоненты

```mermaid
flowchart LR
    AM[Alertmanager] -->|POST /v1/alertmanager| HTTP[shared HTTP server]
    YWF[YouTrack workflow] -->|POST /v1/youtrack| HTTP

    subgraph AEGIS[aegis process]
        HTTP --> AMH[Alertmanager Go handler]
        HTTP --> HTR[HTTP procedure trigger]
        LOAD[procedure loader + CEL] --> RUN[generic runner]
        HTR --> RUN
        BUSRUN[bus procedure triggers] --> RUN
        CORE[core lifecycle] --> HTTP
        CORE --> LOAD
        CORE --> BUSRUN
        RUN --> YTC[YouTrack client]
    end

    AMH --> RECORDS[(records KV)]
    AMH --> STREAM[(AEGIS stream)]
    RUN --> DATA[(data KV)]
    RUN --> STREAM
    STREAM --> BUSRUN
    YTC -->|REST API| YT[YouTrack]
```

## 2. Alertmanager → YouTrack

```mermaid
sequenceDiagram
    participant AM as Alertmanager
    participant H as /v1/alertmanager
    participant R as records KV
    participant B as AEGIS stream
    participant L as linking
    participant D as data KV
    participant T as ticket
    participant Y as YouTrack

    AM->>H: POST webhook JSON
    H->>R: Create record.ULID
    loop each body.alerts element
        H->>B: Publish aegis.alert
        B-->>H: PubAck + sequence
    end
    H-->>AM: 200 {record, events}
    B->>L: aegis.alert delivery
    L->>R: Get record
    L->>D: Get link.hash
    alt absent/closed + firing
        L->>D: Create/Put open link
    end
    L->>D: Create-or-keep membership
    L->>B: Publish aegis.link
    B->>T: aegis.link delivery
    T->>D: Get link
    T->>R: Get record
    alt open without ticket
        T->>Y: Resolve project + create issue
        Y-->>T: readable issue id
        T->>D: Create-or-keep ticket index
        T->>D: Put open link with ticket
    else open with ticket
        T->>Y: Poll resolved
        alt unresolved
            T->>Y: Add comment
        else resolved
            T->>B: Publish aegis.youtrack
        end
    else non-open
        T-->>T: successful skip
    end
```

## 3. YouTrack → closure

```mermaid
sequenceDiagram
    participant W as YouTrack workflow
    participant H as /v1/youtrack
    participant B as AEGIS stream
    participant C as closure
    participant D as data KV

    W->>H: POST {issue, resolved}
    H->>B: Publish raw aegis.youtrack
    B-->>H: PubAck + sequence
    H-->>W: 200 empty body
    B->>C: aegis.youtrack delivery
    alt resolved is not true
        C-->>C: skip not resolved
    else resolved is true
        C->>D: Get ticket.issue
        alt no index
            C-->>C: skip no index
        else index exists
            C->>D: Get indexed link
            alt open link with matching ticket
                C->>D: Put closed link
            else absent/non-open/no ticket/other ticket
                C-->>C: successful skip
            end
        end
    end
```

Синтетическое событие из `ticket` входит в тот же поток непосредственно перед delivery в `closure`.

## 4. Жизненный цикл link

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> OpenNoTicket: firing / linking opens episode
    Absent --> Absent: non-firing / skip
    OpenNoTicket --> OpenTicket: issue created / ticket attaches id
    OpenNoTicket --> OpenNoTicket: later alert / retain episode
    OpenTicket --> OpenTicket: unresolved poll / comment
    OpenTicket --> Closed: matching resolution / closure Put
    Closed --> OpenNoTicket: firing / linking opens new episode
    Closed --> Closed: non-firing / skip
```

`linking` не выполняет переход из `open`; `ticket` только добавляет ticket id; `closure` выполняет единственный переход в `closed`.

## 5. Startup

```mermaid
flowchart TD
    A[parse flags + load config] --> B[load YAML procedures and modules]
    B --> C[compile CEL and validate model]
    C --> D[connect NATS]
    D --> E[ensure stream and KV buckets]
    E --> F[construct runner and YouTrack client]
    F --> G[derive consumer order]
    G --> H[start linking, closure, ticket consumers]
    H --> I[bind HTTP listener]
    I --> J[log listening: ready]

    A -. failure .-> X[start failed / exit 1]
    B -. failure .-> X
    C -. failure .-> X
    D -. failure .-> X
    E -. failure .-> X
    H -. failure .-> X
    I -. failure .-> X
```

`closure` создаётся до `ticket`, потому что `ticket` может опубликовать событие на subject `closure` сразу после старта.

## 6. Shutdown

```mermaid
sequenceDiagram
    participant S as SIGTERM/SIGINT
    participant C as core
    participant H as HTTP server
    participant R as in-flight handlers
    participant N as consumers + NATS
    participant M as main

    S->>C: cancel with signal cause
    C->>H: Shutdown, stop accepting
    H->>R: drain up to 10 seconds
    alt drain timeout
        C->>H: Close remaining connections
    end
    C->>N: cancel consumers, close NATS
    N-->>C: loops ended
    R-->>C: detached handlers ended
    C-->>M: clean return
    M-->>M: log stopped, exit 0
```

Terminal HTTP или NATS failure после readiness использует тот же cleanup, но заканчивается `stopped on error` и exit status 1.

## 7. Выполнение procedure

```mermaid
flowchart TD
    A[trigger input] --> B[decode input.data and build input]
    B --> C{all require checks pass?}
    C -- no --> F[return error]
    C -- yes --> D[next step]
    D --> E{when true or absent?}
    E -- no --> K[output null]
    E -- yes --> G{external call?}
    G -- bus input --> H[send InProgress]
    H --> I[bounded Store/Bus/YouTrack call]
    G -- HTTP or pure step --> I
    I --> J{success?}
    J -- no --> F
    J -- yes --> L[store named output]
    K --> M{more steps?}
    L --> M
    M -- yes --> D
    M -- no --> N[success]
    N --> O[ACK bus delivery or HTTP 200]
    F --> P[leave bus delivery for retry or HTTP error]
```

`stop` завершает всю procedure успешно, `if` выполняет одну ветку, а `call` выполняет module action в отдельном scope. Redelivery начинает диаграмму заново с новым чтением состояния.
