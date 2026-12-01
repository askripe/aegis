# Aegis v2.0 clean installation profile

This profile describes the release path for a new installation. It selects the native v2 roles, stores and integration contracts from the existing OpenSpec. The [migration specification](../../openspec/specs/migration/spec.md) describes an installation that already has v1 data and consumers. Its transfer, takeover, v1 comparison and cleanup steps apply to that migration path.

This is an installation and acceptance profile. The shipped definitions and manifests still need to pass the clean-start rehearsal below before the profile is confirmed. Use the [v2 runbook](runbook.md) for role configuration, readiness and routine operations.

## What v2.0 supports

- An isolated JetStream stream, KV buckets and Object Store with no imported v1 data or consumer state. They may share a NATS cluster with another installation only when their account and resources are isolated.
- The `ingress`, `host` and `effector:<target>` roles, selected explicitly. Aegis recovers using its own durable consumers and state.
- Alertmanager and YouTrack ingress. The YouTrack workflow sends `changed_at` as an integer epoch-millisecond timestamp of the issue change. Ingress rejects a missing or invalid value with HTTP 400 before publication. Verify the installed workflow sends it before connecting YouTrack.
- Grafana enrichment as a separately verified profile. Prepare a base configuration with enrichment disabled or excluded from the active host definitions. The shipped example settings currently enable it. Choose the effective settings before starting the hosts.

Existing v1 launch and migration helpers may remain in the source tree for v2.0. They are outside this installation profile. Removal is deferred to v2.1 after checking for v2 callers. In particular, ordered procedures and shared recovery code are not classified as legacy solely because v1 also used them.

## Configure the roles

Use the same candidate image and JetStream resource names for every role in the installation. Provide a role-specific configuration and an admin listener for each process. The [deployment bundle](../../deploy/kustomization.yaml) is a template for Kubernetes. Its NATS and upstream addresses, image, Secret names, datasource UIDs and monitoring resources need to match the installation. Keep credentials in mounted files or the configured environment source. Ensure the NATS account can access the required streams and buckets. The platform provides durable storage and the selected replica topology.

| Role | Base workflow settings |
|---|---|
| `effector:youtrack` | Set the upstream URL, token file, allowed project and permitted operations. Use the same project in `settings/ticket.yaml`. Verify the `Aegis ID` field and search before enabling traffic. |
| `host` | Use normal mode and point `procedures.dir` at the shipped tree. To run only the base alert-to-ticket lifecycle, set `host.enable` to `[aggregate, closure, link, ticket]`. The loader still validates shipped variables. Supply the `grafana.base_url` and the base aliases referenced by those variables (`vm`, `loki` in the shipped host template). A base workflow needs no Grafana token or running Grafana-family effector. |
| `ingress` | Configure separate Alertmanager and YouTrack source credentials, body limits and an admin listener. Alertmanager posts to `/v1/alertmanager`. The YouTrack workflow posts state changes to `/v1/youtrack`, and optionally posts comments to `/v1/youtrack/comment` if the command workflow is enabled. Protect the hook listener and keep the admin listener private. |

Use the host configuration to provision, then start the YouTrack effector, host and ingress in the order below. Supply each role its own configuration file. The example paths are locations you provide.

```sh
aegis --config /etc/aegis/host.yaml provision
aegis --config /etc/aegis/youtrack.yaml --roles=effector:youtrack
aegis --config /etc/aegis/host.yaml --roles=host
aegis --config /etc/aegis/ingress.yaml --roles=ingress
```

Run each long-lived role in its own process or Deployment. Inspect `/readyz` on the admin listener and the host's `/v1/registry` before opening the hook routes. Keep optional modules disabled by the selected `host.enable` list until their dependencies are ready.

## Enable enrichment

Choose a profile in `settings/enrichment.yaml` and supply the variable and datasource mappings used by that profile. Set `links.grafana_base` to an HTTPS URL with the same scheme and host as `grafana.base_url`. Use the same base alias-to-UID mappings in the host and in the relevant effectors. Start each required `effector:metrics`, `effector:logs`, `effector:alerts` or `effector:grafana` role with its own configuration, upstream URL and scoped credential. Select `enrich` and the modules it calls in `host.enable`. The deployment bundle's wildcard enables every shipped module and therefore needs the full target set. Review the [runbook's deployment settings](runbook.md#10-deployment-inventory-and-configuration-rollout) and the [profile acceptance probes](../../openspec/specs/grafana-library/spec.md#requirement-grl-24--acceptance-probes-before-enabling-a-profile) for the selected renderer and queries.

Before enabling traffic for the profile, check that the registry shows the required operations live and that the linked process types are fetching. Verify query registrations, then send an alert that matches the profile and check the resulting YouTrack comment or attachment. Keep the base workflow independent of optional targets by enabling only the base module list when testing it.

Supply an installation-specific `runbooks` list or set `runbooks: []`. Use unique runbook IDs and reference a configured profile or specify a disabled reason for each entry. The host validates the configured list under [GRL-21](../../openspec/specs/grafana-library/spec.md#requirement-grl-21--runbook-coverage-and-pilot).

## Bootstrap sequence

| Order | Action | Evidence before proceeding |
|---|---|---|
| 1 | Select a disposable isolated environment and an exact candidate image. Prepare separate test Alertmanager and YouTrack inputs and the role configurations. Keep the webhook routes disconnected from senders. | The resource namespace/account, image, effective source settings and test integrations are recorded. Configurations contain references to secrets, without embedding their values. |
| 2 | Have the platform or test harness create the empty resources defined by [IF-14](../../openspec/specs/storage/spec.md#requirement-if-14--store-compatibility-at-startup). Configure per-message TTL for membership from the start under [STR-8](../../openspec/specs/storage/spec.md#requirement-str-8--membership-key-ttl). Use the chosen replica profile. | Check stream subjects, discard policy, size and age limits, bucket histories and TTLs, Object Store, and replica health. The effective ingress body limit and the single effective duplicate window must be compatible with the target source. The implementation currently requires the ingress and stream duplicate windows to match. |
| 3 | Run `aegis provision` with the host configuration. It checks pre-created stores and prepares stage and applicable process consumers. | `stage-ingest` exists with the expected subject and policy. Capture the full created, existing and skipped consumer list. `provision` can skip `proc-link` and `proc-ticket`, so this result alone does not permit traffic. |
| 4 | Start the required effectors, then hosts in normal mode using the shipped v2 process definitions. For the base profile this includes the YouTrack effector. Add the Grafana, metrics, logs and alerts effectors as required by the chosen enrichment configuration. | Check effectors and hosts on their admin listeners. Check `/v1/registry` on the host for the required targets and modules. A ready host can still have blocked types. Verify `stage-ingest`, `proc-link`, `proc-ticket`, `proc-closure` and any additional consumer required by the enabled profile exist on the isolated stream and the relevant hosts are fetching. |
| 5 | Start ingress replicas and verify readiness. Connect the sources only after the domain consumer and target checks pass. Send the first webhook from the test sender. | The clean-start evidence shows which component created each required durable, that no v1 consumer or sequence was used, and that the first hook reached the intended process. If a required consumer is absent, stop before sending traffic and investigate the native v2 bootstrap path. |

The current `provision` implementation reserves some consumers for takeover, while [IF-15](../../openspec/specs/process-lifecycle/spec.md#requirement-if-15--startup-order) assigns the missing durables to native hosts on a fresh installation. The release check must establish whether that path works with the shipped definitions. The migration takeover command is outside the clean-start sequence.

Keep the shipped `linking.compact_membership: false` for the clean v2.0 profile. The enablement described by [STR-9](../../openspec/specs/storage/spec.md#requirement-str-9--membership-compaction-of-closed-episodes) and [LNM-16](../../openspec/specs/linking/spec.md#requirement-lnm-16--membership-compaction-at-closure) applies to installations that complete v1 cleanup and its rollback window. In a clean installation individual membership keys expire from each write under STR-8 (120 days by default, configurable from 30 to 365 days). Link and ticket records do not receive that per-message TTL.

## Integration and acceptance checks

| Check | Pass criterion |
|---|---|
| Alertmanager admission | The effective body limit and the actual stream duplicate window fit the source's body sizes and receiver intervals. A valid hook receives `accepted` after publication. A retry at another replica uses the same message identity. |
| YouTrack admission | The test project exposes the `Aegis ID` custom field, exact search works, and the workflow sends a non-empty `issue`, boolean `resolved` and valid integer `changed_at`. An empty `issue` or missing or invalid `changed_at` yields HTTP 400 without a JetStream publication. |
| Ticket lifecycle | First firing opens one episode and creates one issue. A normal repeat uses the existing issue under the v2 aggregation rules. Resolution closes the link. A stale callback leaves newer state intact. A new firing opens a new episode. Record the effect counts and resulting KV state. |
| Delivery and recovery | Re-run provisioning, restart a role and interrupt one replica during the controlled test. Verify one stored `aegis.alert` per index when the same saved webhook is redelivered past the duplicate window, including after a lost PubAck. A fresh webhook stored at a new sequence produces its own events. Preserve the `ingest.` journal with the event stream for recovery. |
| Membership retention | Check the effective data-bucket per-message TTL support and the membership key TTL after a firing. Closing the episode preserves its individual membership keys until expiry and produces no `memberc.*` key with compaction disabled. Link and ticket records remain readable. |
| Optional enrichment | Explicitly enable one test profile after satisfying [GRL-24](../../openspec/specs/grafana-library/spec.md#requirement-grl-24--acceptance-probes-before-enabling-a-profile). Check the selected datasource, registrations, resulting context and renderer behavior against the configured mode. |

Record the candidate commit, toolchain, stream and consumer inventory before opening ingress, role and registry state, and the observed states and effect counts after the test. A local YAML render covers object shape. The later clean-start rehearsal covers actual startup and delivery.
