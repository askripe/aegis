# Aegis OpenSpec project

## Purpose

Aegis processes Alertmanager webhooks through NATS JetStream. Native v2 hosts record alerts and group them into episodes, coordinate ticket creation and closure, and route requests to effectors. YouTrack and optional Grafana enrichment are configured as integrations.

## Authority

1. The active requirements in the capability specifications below define the maintained v2 contract. Entries marked **Legacy — historical reference** document earlier behaviour. The [v2.0 clean installation profile](../docs/v2/clean-install.md) selects the requirements needed for a fresh deployment. The [runbook](../docs/v2/runbook.md) describes operations.
2. The [production Go code](../cmd/aegis/) and [shipped definitions](../procedures/processes/) implement the contract. Adjacent design notes explain implementation choices and may describe earlier versions. The [v2 traceability record](../docs/v2/traceability.md) maps the imported requirements to available evidence and records open discrepancies. A test reference alone does not establish end-to-end coverage.
3. The [enrichment proposal](changes/add-alert-enrichment/proposal.md) and [architecture proposal](changes/add-aegis-v2/proposal.md) are historical inputs already consolidated into the maintained specifications. Their deltas have already been applied.
4. For v1, read the [v1 guide](../docs/v1/README.md) and its relative specification links in the `v1.0.0` checkout. The same relative paths in a v2 checkout lead to v2 specifications.

The supported v2.0.0 deployment profile is a clean installation on isolated, empty JetStream resources. Native startup follows [`IF-15`](specs/process-lifecycle/spec.md). The [migration capability](specs/migration/spec.md) documents the separate v1 cutover path for reference. Import of v1 state, v1 payload compatibility, consumer takeover, replay, and v1/v2 equivalence are outside the v2.0.0 release contract. Legacy helpers and compatibility code remain in the tree for review and removal in v2.1. Shared workflow and recovery code stays in scope wherever the native v2 profile uses it.

Specifications are maintained as Markdown and can be reviewed without installing OpenSpec tooling.

## Specification conventions

- Each capability has one `spec.md` containing `## Purpose` and `## Requirements`.
- Each requirement heading has the form `### Requirement: <id> — <title>`.
- Every active requirement has at least one `#### Scenario:` section with testable GIVEN/WHEN/THEN statements.
- `SHALL` and `MUST` are mandatory. `SHOULD` is used only when a documented exception is valid. `MAY` is optional behaviour.
- A requirement states observable behaviour, inputs, outputs, constraints or error handling. Package names, libraries and internal algorithms belong in `design.md`.
- Cross-capability behaviour is defined once by its owning identifier and linked by other capabilities.
- Exact stored values, subjects, paths, message identifiers and log fields are normative when downstream systems or tests rely on them.

## Identifier policy

Keep existing requirement IDs stable. The retired `LNK-17`, `YT-17` and `RV-24` and the rejected `PRC-21` and `PRC-22` MUST NOT be reused. Additional removals from the consolidation are recorded in the [ID ledger](../docs/v2/spec-id-ledger.md). Verification identifiers identify evidence.

When a new observable contract replaces an earlier one, assign the replacement a new ID. Keep the earlier heading and anchor, mark the entry **Legacy — historical reference**, summarize the old behaviour and link to the replacement. Legacy entries are outside the active contract and their IDs remain reserved. Clarifications and additional scenarios for the same behaviour keep the existing ID.

Active requirements and their implementation and tests reference the active ID. If a supported mode still requires older behaviour, specify that obligation and its conditions under an active ID for that mode. A historical reference alone carries no compatibility obligation.

## Capabilities

- [aggregation](specs/aggregation/spec.md)
- [commands](specs/commands/spec.md)
- [effect-runtime](specs/effect-runtime/spec.md)
- [effect-scheduler](specs/effect-scheduler/spec.md)
- [effector-contract](specs/effector-contract/spec.md)
- [effector-primitives](specs/effector-primitives/spec.md)
- [enrichment](specs/enrichment/spec.md)
- [event-bus](specs/event-bus/spec.md)
- [grafana-library](specs/grafana-library/spec.md)
- [ingestion](specs/ingestion/spec.md)
- [ingress](specs/ingress/spec.md)
- [linking](specs/linking/spec.md)
- [migration](specs/migration/spec.md)
- [module-host](specs/module-host/spec.md)
- [observability](specs/observability/spec.md)
- [outbox](specs/outbox/spec.md)
- [procedure-runtime](specs/procedure-runtime/spec.md)
- [process-lifecycle](specs/process-lifecycle/spec.md)
- [rate-limiting](specs/rate-limiting/spec.md)
- [reconciliation](specs/reconciliation/spec.md)
- [registry](specs/registry/spec.md)
- [reverse-channel](specs/reverse-channel/spec.md)
- [storage](specs/storage/spec.md)
- [ticketing](specs/ticketing/spec.md)
- [youtrack-effector](specs/youtrack-effector/spec.md)
