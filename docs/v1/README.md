# aegis v1 documentation

> This is the primary English version. Russian translation: [README.ru.md](README.ru.md).
>
> Historical v1 guide. Read it in the `v1.0.0` checkout for the v1 code and normative specifications. In a v2 checkout, use the [v2 specification index](../../openspec/project.md).

This directory describes the current state of aegis: what the product does, how the implementation is structured, and how its behaviour relates to the normative specification. The v1 documents are self-contained and do not require the development history.

## Reading order

1. [Concept](concept.en.md) — product purpose, data model, flows, and limitations.
2. [Architecture](architecture.md) — implementation components and their responsibilities.
3. [Diagrams](diagrams.md) — principal flows and lifecycles.
4. [Examples](examples.md) — concrete requests, events, and state transitions.
5. [Specification index](spec.md) — navigation through the normative capability specifications.
6. [Traceability](traceability.md) — links from requirements to design, code, procedures, and tests.
7. [`operations/install.md`](operations/install.md), [`operations/configuration.md`](operations/configuration.md), [`operations/deployment.md`](operations/deployment.md), [`operations/runbook.md`](operations/runbook.md), and [`operations/verification.md`](operations/verification.md) — installation, configuration, deployment, diagnostics, and end-to-end verification.

The approved Russian concept is available as [concept.ru.md](concept.ru.md). Other explanatory documents keep a Russian translation beside the primary English file as `*.ru.md`.

## Source precedence

1. [`openspec/specs/`](../../openspec/specs/) — normative v1 behaviour.
2. Production code and [`procedures/now/`](../../procedures/now/) — actual implementation in the current checkout.
3. `docs/v1/` — explanation of the specification and implementation without additional requirements.
4. Pre-v1 development history is archived outside the current repository; it is not required to understand v1.

When specification and implementation differ, the discrepancy receives a `GAP-*` identifier in `traceability.md`. Neither code nor explanatory documentation silently supersedes a normative requirement.

## Capability specifications

| Capability | Normative specification | Implementation design |
|---|---|---|
| Alertmanager ingestion | [ingestion](../../openspec/specs/ingestion/spec.md) | [design](../../openspec/specs/ingestion/design.md) |
| Storage | [storage](../../openspec/specs/storage/spec.md) | [design](../../openspec/specs/storage/design.md) |
| Event bus | [event-bus](../../openspec/specs/event-bus/spec.md) | [design](../../openspec/specs/event-bus/design.md) |
| Procedure runtime | [procedure-runtime](../../openspec/specs/procedure-runtime/spec.md) | [design](../../openspec/specs/procedure-runtime/design.md) |
| Linking | [linking](../../openspec/specs/linking/spec.md) | [design](../../openspec/specs/linking/design.md) |
| Ticketing | [ticketing](../../openspec/specs/ticketing/spec.md) | [design](../../openspec/specs/ticketing/design.md) |
| Reverse channel | [reverse-channel](../../openspec/specs/reverse-channel/spec.md) | [design](../../openspec/specs/reverse-channel/design.md) |
| Process lifecycle | [process-lifecycle](../../openspec/specs/process-lifecycle/spec.md) | [design](../../openspec/specs/process-lifecycle/design.md) |

## Implementation and verification

- Process entry point: [`cmd/aegis`](../../cmd/aegis/).
- Core composition: [`internal/core`](../../internal/core/).
- NATS JetStream and KV: [`internal/natsx`](../../internal/natsx/).
- Procedure loading and execution: [`internal/procedure`](../../internal/procedure/) and [`internal/runner`](../../internal/runner/).
- CEL environment: [`internal/celenv`](../../internal/celenv/).
- YouTrack client: [`internal/ticket`](../../internal/ticket/).
- Active procedures and modules: [`procedures/now`](../../procedures/now/).
- Verifiable behaviour is covered by tests beside the corresponding packages.

## Source comment references

Comments in `cmd/`, `internal/`, and `tools/` must be understandable without development history. A comment that records a contract first explains the rule locally, then cites its current authority with a repository-relative path and a stable requirement identifier:

```go
// The listener opens only after all consumers are ready.
// See openspec/specs/process-lifecycle/spec.md, IF-15.
```

Use `spec.md` for normative behaviour. Use the adjacent `design.md` only for an implementation choice or boundary that is not itself a requirement, and name its exact Markdown heading:

```go
// Consumers are registered in dependency order before the HTTP listener starts.
// See openspec/specs/process-lifecycle/design.md, "Startup".
```

A reference must obey these rules:

- keep the explanation next to the code; a bare identifier or path is insufficient;
- cite the single owning requirement when possible and add another current requirement only when the code joins both contracts;
- cite a design heading only for implementation-specific reasoning;
- use repository-relative paths so the reference is searchable from the checkout;
- do not cite archived development documents, old stage/spec paths, test-case identifiers, owner statements, sessions, rounds, cycles, or historical decisions;
- do not preserve an obsolete reference merely because the surrounding code still behaves correctly.

Ordinary comments that explain mechanics without claiming a product or implementation contract need no citation. Tests follow the same rule when a comment asserts required behaviour; local fixture and helper explanations remain uncited unless an external contract is necessary to understand them.
