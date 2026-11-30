# Aegis v2 requirement ID ledger

This is a reconciliation record. The imported v1 text is available at `bcec9f3:openspec/specs`. The two proposal links identify the source text and scenarios for each changed ID. Read the changes in order: [enrichment](../../openspec/changes/add-alert-enrichment/proposal.md), then [architecture](../../openspec/changes/add-aegis-v2/proposal.md).

| Input or result | IDs | Accounting |
|---|---:|---|
| Imported v1 | 128 | Eight capabilities |
| Enrichment | 274 active | 146 added, 26 modified |
| Architecture over enrichment | 471 active | 214 added, 105 modified, 17 removed |
| Original v1 IDs | 128 | 60 architecture-modified, 17 architecture-removed, 11 enrichment-only modifications, 40 untouched by either delta |
| Enrichment-only additions changed by architecture | 45 | Included in the 105 architecture modifications |

No duplicate headings, operations on absent IDs, or cross-capability moves were found in the sequential input scan. A replacement under a different ID, such as LNK-11 to LNM-2, is a removal plus an addition. Reserved v1 IDs LNK-17, YT-17, RV-24, PRC-21 and PRC-22 were not reused.

The last column records a preliminary disposition. Later reconciliation checkpoints decide the clean-install fate and compatibility impact for applicable IDs.

## event-bus

| ID | v1 requirement | Enrichment | Architecture | Preliminary disposition |
|---|---|---|---|---|
| `MOD-17` | Event sequence identifier | — | — | Inherited v1 text; reconciliation pending |
| `IF-6` | Acknowledged publish | — | — | Inherited v1 text; reconciliation pending |
| `IF-7` | Message-id deduplication | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/event-bus/spec.md) | Architecture text; clean-install review pending |
| `IF-8` | Durable consumer settings | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/event-bus/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/event-bus/spec.md) | Architecture text; clean-install review pending |
| `IF-9` | Serial ordered handling | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/event-bus/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/event-bus/spec.md) | Architecture text; clean-install review pending |
| `IF-10` | Acknowledge success | — | — | Inherited v1 text; reconciliation pending |
| `IF-11` | Retry failed delivery | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/event-bus/spec.md) | — | Enrichment text; clean-install review pending |
| `IF-12` | Abandon exhausted delivery | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/event-bus/spec.md) | — | Enrichment text; clean-install review pending |
| `IF-13` | Acknowledgement progress | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/event-bus/spec.md) | — | Enrichment text; clean-install review pending |
| `IF-24` | Consumer loop lifecycle | — | — | Inherited v1 text; reconciliation pending |

## ingestion

| ID | v1 requirement | Enrichment | Architecture | Preliminary disposition |
|---|---|---|---|---|
| `MOD-1` | One record per accepted webhook | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-2` | Repeated webhooks remain independent | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-3` | Record key and identifier | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-4` | Collision retry | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-7` | Record value schema | — | — | Inherited v1 text; reconciliation pending |
| `MOD-8` | JSON-equivalent body preservation | — | — | Inherited v1 text; reconciliation pending |
| `MOD-9` | Alert counting | — | — | Inherited v1 text; reconciliation pending |
| `MOD-10` | Invalid request body | — | — | Inherited v1 text; reconciliation pending |
| `MOD-11` | Oversized record | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-12` | Record-store failure | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-13` | One event per alert | — | — | Inherited v1 text; reconciliation pending |
| `MOD-14` | Alert-event subject and stream | — | — | Inherited v1 text; reconciliation pending |
| `MOD-15` | Alert-event payload | — | — | [Legacy — historical reference](../../openspec/specs/ingestion/spec.md#requirement-mod-15--alert-event-payload); superseded by `MOD-24` in native v2 |
| `MOD-16` | Alert-event message identifier | — | — | Inherited v1 text; reconciliation pending |
| `MOD-18` | Persist-before-publish ordering | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-19` | Zero-alert success | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-20` | Event-publication failure | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-21` | Success response | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-22` | Work survives client cancellation | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ingestion/spec.md) | Architecture text; clean-install review pending |
| `MOD-24` | — | — | — | [Active v2 payload](../../openspec/specs/ingestion/spec.md#requirement-mod-24--v2-alert-event-payload); added during contract reconciliation |
| `IF-23` | Detached ingestion context | — | — | Inherited v1 text; reconciliation pending |

## linking

| ID | v1 requirement | Enrichment | Architecture | Preliminary disposition |
|---|---|---|---|---|
| `LNK-1` | Linking consumer | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-2` | Linking input | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-3` | Alert identity | — | — | Inherited v1 text; reconciliation pending |
| `LNK-4` | Link key | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-5` | Link value written by linking | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-6` | Linking state ownership | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-7` | Episode identifier | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-8` | Membership | — | — | Inherited v1 text; reconciliation pending |
| `LNK-9` | Link event | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-10` | Linking commit order | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-11` | Linking behaviour table | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Retired by architecture delta |
| `LNK-12` | Linking failure boundary | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-13` | Linking redelivery safety | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-14` | Linking progress points | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Architecture text; clean-install review pending |
| `LNK-18` | Linking outcome records | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/linking/spec.md) | Retired by architecture delta |

## procedure-runtime

| ID | v1 requirement | Enrichment | Architecture | Preliminary disposition |
|---|---|---|---|---|
| `PRC-1` | Startup loading | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/procedure-runtime/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/procedure-runtime/spec.md) | Architecture text; clean-install review pending |
| `PRC-2` | Procedure trigger | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/procedure-runtime/spec.md) | — | Enrichment text; clean-install review pending |
| `PRC-3` | Explicit modules | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/procedure-runtime/spec.md) | — | Enrichment text; clean-install review pending |
| `PRC-4` | Closed validated format | — | — | Inherited v1 text; reconciliation pending |
| `PRC-5` | Lexical execution scopes | — | — | Inherited v1 text; reconciliation pending |
| `PRC-6` | Input values | — | — | Inherited v1 text; reconciliation pending |
| `PRC-7` | Closed CEL surface | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/procedure-runtime/spec.md) | — | Enrichment text; clean-install review pending |
| `PRC-8` | CEL and JSON evaluation | — | — | Inherited v1 text; reconciliation pending |
| `PRC-9` | Current step set | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/procedure-runtime/spec.md) | — | Enrichment text; clean-install review pending |
| `PRC-10` | Ordered run and restart | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/procedure-runtime/spec.md) | — | Enrichment text; clean-install review pending |
| `PRC-11` | Checks, branches and calls | — | — | Inherited v1 text; reconciliation pending |
| `PRC-12` | Conditions and iteration | — | — | Inherited v1 text; reconciliation pending |
| `PRC-13` | Store steps | — | — | Inherited v1 text; reconciliation pending |
| `PRC-14` | Event publication step | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/procedure-runtime/spec.md) | — | Enrichment text; clean-install review pending |
| `PRC-15` | YouTrack steps | — | — | Inherited v1 text; reconciliation pending |
| `PRC-16` | External-call bounds and progress | — | — | Inherited v1 text; reconciliation pending |
| `PRC-17` | Bus-triggered run | — | — | Inherited v1 text; reconciliation pending |
| `PRC-18` | HTTP-triggered run | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/procedure-runtime/spec.md) | Architecture text; clean-install review pending |
| `PRC-19` | Consumer derivation and order | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/procedure-runtime/spec.md) | Architecture text; clean-install review pending |
| `PRC-20` | Procedure errors and logs | — | — | Inherited v1 text; reconciliation pending |

## process-lifecycle

| ID | v1 requirement | Enrichment | Architecture | Preliminary disposition |
|---|---|---|---|---|
| `IF-15` | Startup order | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/process-lifecycle/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Architecture text; clean-install review pending |
| `IF-16` | Unreachable NATS at startup | — | — | Inherited v1 text; reconciliation pending |
| `IF-17` | NATS loss while running | — | — | Inherited v1 text; reconciliation pending |
| `IF-18` | Configuration contract | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/process-lifecycle/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Architecture text; clean-install review pending |
| `IF-19` | Shared HTTP service | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Architecture text; clean-install review pending |
| `IF-20` | Structured and secret-safe logs | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/process-lifecycle/spec.md) | — | Enrichment text; clean-install review pending |
| `IF-21` | Process exit and graceful stop | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/process-lifecycle/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Architecture text; clean-install review pending |
| `IF-22` | Terminal runtime failure | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/process-lifecycle/spec.md) | — | Enrichment text; clean-install review pending |
| `LNK-15` | Linking consumer lifecycle | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Retired by architecture delta |
| `YT-15` | Ticket consumer lifecycle | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Retired by architecture delta |
| `RV-6` | Reverse listener lifecycle | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Retired by architecture delta |
| `RV-7` | Closure-before-ticket readiness | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Retired by architecture delta |
| `RV-14` | Closure consumer lifecycle | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Retired by architecture delta |
| `RV-25` | No reverse-specific configuration | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Retired by architecture delta |
| `RV-27` | Closure consumer composition | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md) | Retired by architecture delta |

## reverse-channel

| ID | v1 requirement | Enrichment | Architecture | Preliminary disposition |
|---|---|---|---|---|
| `RV-1` | YouTrack webhook endpoint | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Retired by architecture delta |
| `RV-2` | Webhook input and response boundary | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Retired by architecture delta |
| `RV-3` | Raw webhook publication | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Architecture text; clean-install review pending |
| `RV-4` | Webhook event identity | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Retired by architecture delta |
| `RV-5` | HTTP trigger progress | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Retired by architecture delta |
| `RV-8` | Closure payload gate | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Architecture text; clean-install review pending |
| `RV-9` | Indexed closure decision | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Architecture text; clean-install review pending |
| `RV-10` | Close-link write | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/reverse-channel/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Architecture text; clean-install review pending |
| `RV-11` | Closure failure boundary | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/reverse-channel/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Architecture text; clean-install review pending |
| `RV-12` | Closure redelivery safety | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Architecture text; clean-install review pending |
| `RV-13` | Closure progress points | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Architecture text; clean-install review pending |
| `RV-15` | Exclusive closure writer | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Architecture text; clean-install review pending |
| `RV-22` | External workflow payload | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Architecture text; clean-install review pending |
| `RV-23` | External delivery prerequisite | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Architecture text; clean-install review pending |
| `RV-26` | Shared HTTP route composition | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Retired by architecture delta |
| `RV-28` | Reverse-channel outcome records | — | [REMOVED](../../openspec/changes/add-aegis-v2/specs/reverse-channel/spec.md) | Retired by architecture delta |

## storage

| ID | v1 requirement | Enrichment | Architecture | Preliminary disposition |
|---|---|---|---|---|
| `MOD-5` | Record bucket | — | — | Inherited v1 text; reconciliation pending |
| `MOD-6` | Immutable records | — | — | Inherited v1 text; reconciliation pending |
| `IF-1` | Store-to-bucket mapping | — | — | Inherited v1 text; reconciliation pending |
| `IF-2` | Create result contract | — | — | Inherited v1 text; reconciliation pending |
| `IF-3` | Get result contract | — | — | Inherited v1 text; reconciliation pending |
| `IF-4` | Key validation | — | — | Inherited v1 text; reconciliation pending |
| `IF-5` | Store-call deadline | — | — | Inherited v1 text; reconciliation pending |
| `IF-14` | Store compatibility at startup | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/storage/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/storage/spec.md) | Architecture text; clean-install review pending |
| `LNK-16` | Mutable link overwrite | — | — | Inherited v1 text; reconciliation pending |

## ticketing

| ID | v1 requirement | Enrichment | Architecture | Preliminary disposition |
|---|---|---|---|---|
| `YT-1` | Ticket consumer | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-2` | Ticketing input | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-3` | Ticket-readable link | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-4` | Attach ticket to open link | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-5` | Ticket index | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-6` | Ticket creation commit order | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/ticketing/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-7` | Issue summary | — | — | Inherited v1 text; reconciliation pending |
| `YT-8` | Issue description | — | — | [Legacy — historical reference](../../openspec/specs/ticketing/spec.md#requirement-yt-8--issue-description); superseded by `YT-20` in native v2 |
| `YT-9` | Existing-ticket comment | — | — | Inherited v1 text; reconciliation pending |
| `YT-10` | Branch-specific required fields | — | — | Inherited v1 text; reconciliation pending |
| `YT-11` | Ticketing state behaviour | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-12` | Ticketing failure boundary | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-13` | Ticketing redelivery semantics | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/ticketing/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-14` | Ticketing progress points | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-16` | Project resolution cache | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `YT-18` | YouTrack connection configuration | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/ticketing/spec.md) | [REMOVED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Retired by architecture delta |
| `YT-19` | Ticketing outcome records | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/ticketing/spec.md) | [REMOVED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Retired by architecture delta |
| `YT-20` | — | — | — | [Active v2 issue description](../../openspec/specs/ticketing/spec.md#requirement-yt-20--v2-issue-description); added during contract reconciliation |
| `RV-16` | Poll-before-comment branch | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `RV-17` | Poll request and result | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `RV-18` | Comment unresolved ticket | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/ticketing/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `RV-19` | Synthetic closure event | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `RV-20` | Poll-branch failure and progress | — | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |
| `RV-21` | Poll-branch redelivery | [MODIFIED](../../openspec/changes/add-alert-enrichment/specs/ticketing/spec.md) | [MODIFIED](../../openspec/changes/add-aegis-v2/specs/ticketing/spec.md) | Architecture text; clean-install review pending |

## Enrichment additions subsequently modified

- effect-runtime: `EFR-1`, `EFR-2`, `EFR-4`, `EFR-5`, `EFR-9`, `EFR-15`, `EFR-16`, `EFR-19`, `EFR-21`, `EFR-22`, `EFR-24`.
- effect-scheduler: `SCH-2`, `SCH-3`, `SCH-6`.
- effector-contract: `EFC-1`, `EFC-2`, `EFC-5`, `EFC-6`, `EFC-13`, `EFC-15`.
- effector-primitives: `PRIM-1`, `PRIM-3`, `PRIM-13`, `PRIM-16`, `PRIM-17`, `PRIM-18`, `PRIM-19`, `PRIM-20`.
- enrichment: `ENR-1`, `ENR-2`, `ENR-3`, `ENR-17`.
- grafana-library: `GRL-1`, `GRL-9`, `GRL-14`, `GRL-23`.
- outbox: `OBX-4`, `OBX-5`.
- procedure-runtime: `PRC-24`.
- ticketing: `TEV-1`, `TEV-2`, `TEV-3`, `TEV-4`, `TEV-5`, `TEV-6`.
