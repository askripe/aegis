# Probes — add-alert-enrichment

Read-only facts and pilot acceptance checks. The specs do not depend on the answers; only defaults do. Every probe uses the effector's Grafana Viewer token or YouTrack token; P-12 and P-23 write to a test issue during pilot acceptance only. There is no `grafana.datasources.<alias>.type` key and no `effectors.preflight.logs_selector` key: a datasource's kind is derived from the templates and operations registered for its alias, and the logs preflight is an empty-result query (PRIM-20, PRIM-24, IF-18).

Source labels map earlier probe numbers: `runtime P-x`, `enrichment P-x`, `primitives P-x`.

## A. Facts to obtain

| # | What it checks | How (read-only) | Pass criteria / assumed default | If different | Depending ids | Source |
|---|---|---|---|---|---|---|
| P-1 | NATS server version in production | `nats server info` or `/varz` `version` | ≥ 2.10 (`FilterSubjects`) | Startup fails when a process type is enabled; < 2.10 needs one consumer per subject; enrichment stays off | EFR-2, ENR-1 | runtime P-1, enrichment P-1, primitives P-0 |
| P-2 | Dashboard shape of `/api/dashboards/uid/{uid}` on Grafana 13.1.1 for the cBridge dashboards | `GET /api/dashboards/uid/<cbridge-v2-… uid>` | Legacy `dashboard.panels` shape | Schema v2 `spec` → `precondition` `unsupported_schema`; panels used only by pinned `panel_id` | PRIM-8, GRL-8, GRL-20 | runtime P-3, enrichment P-3, primitives P-6 |
| P-3 | `d-solo` panel id form | `GET /render/d-solo/<uid>/_?orgId=1&panelId=<n>&…` and with `panelId=panel-<n>` (staging 13.1.1 if no renderer in PROD) | Integer `panelId=<n>` renders | Only `panel-<n>` renders → PRIM-9 accepts both forms | PRIM-9, GRL-9 | enrichment P-3, primitives P-1 |
| P-4 | Grafana proxy GET route for the metrics datasource (`VictoriaMetrics`) | `GET /api/datasources/proxy/uid/<uid>/api/v1/query?query=vector(1)`; the datasource type is read once by an admin in the Grafana UI for information only (no settings key) | 200 with a Prometheus-compatible answer | 404/400/502 → alias gated `precondition` `unsupported_datasource`, query items become links; owner question O-6 is asked | PRIM-5, PRIM-10, PRIM-20, GRL-11, GRL-27, IF-18 | runtime P-4, enrichment P-4, primitives P-4 |
| P-5 | Grafana proxy GET route for the logs datasource (`loki.prod.cbrid.ge`), using the empty-result probe | `GET /api/datasources/proxy/uid/<uid>/loki/api/v1/query_range?query={aegis_probe="none"}&limit=1&start=…&end=…` | 200 `status: success`; an empty result passes | 404/502 → alias `precondition` `unsupported_datasource` | PRIM-10, PRIM-20, IF-18 | runtime P-4, enrichment P-4, primitives P-5 (adapted: no `logs_selector`) |
| P-6 | Exact Grafana answer when no renderer is installed | Render URL of P-3 on PROD without renderer; record status and first 4 KiB | HTTP 500, body contains `No image renderer available` | Identification rule of `renderer_unavailable` is adjusted | PRIM-9, PRIM-20, ENR-17 | runtime P-3, enrichment P-3, primitives P-2 |
| P-7 | Renderer `deviceScaleFactor` | Renderer config, or render preset `m` and read PNG size | 1 (`grafana.render_scale` 1) | 2 → `grafana.render_scale` 2, recheck the largest preset stays ≤ 5 MiB | PRIM-9, PRIM-12, EFC-12, IF-18 | runtime P-7, enrichment P-7, primitives P-3 |
| P-8 | Datasources hold their own server-side credentials after SRE-852 | Any proxy query of P-4/P-5; one render; look for "No data" or 401/403/502 from the datasource | Credentials held by Grafana | SRE action, not a design change; meanwhile `render.mode: disabled` and query items off | PRIM-10, PRIM-22, ENR-17 | runtime P-2, enrichment P-2, primitives P-11 |
| P-9 | Production vmalert writes `ALERTS_FOR_STATE` to the store the datasource reads | `…/api/v1/query?query=count(ALERTS_FOR_STATE{team="cbridge",kubernetes_cluster_name="gk8seu52"})` | Unknown; absent until shown | Empty → `active_since_ms` always absent (allowed, optional field) | PRIM-11, GRL-12 | runtime P-5, enrichment P-5, primitives P-7 |
| P-10 | Explore URL form on Grafana 13.1.1 (`left` vs `panes`) | Open one Explore link of each form in the UI | `panes` loads | Link helper switches to `left` | GRL-16 | runtime P-3, enrichment P-3, primitives P-12 |
| P-11 | YouTrack upload by readable id | `GET /api/issues/<readable>/attachments?fields=id,name,author(login)`; upload on a test issue during acceptance | Readable id accepted | `youtrack.attach` resolves `GET /api/issues/<readable>?fields=id` first | PRIM-14, PRIM-15 | runtime P-6, enrichment P-6, primitives P-8 |
| P-12 | YouTrack list visibility delay after a write | Test issue: time from POST answer to appearance in the list | Visible within 30 s | Longer → raise the reconcile grace (still honoured on every delivery, exempt from `backoff_max`/`not_after`); no re-send stays | PRIM-17, EFC-5, EFC-6, EFC-8 | runtime P-6, enrichment P-6, primitives P-9 |
| P-13 | YouTrack attachment size limit | YouTrack admin settings | ≥ 5 MiB | Lower PNG cap and presets | PRIM-12, PRIM-15, EFC-12 | runtime P-6, enrichment P-6, primitives P-10 |
| P-14 | Effector's own YouTrack login | `GET /api/users/me?fields=login` | Readable | 401/403 → token problem, see O-2 | PRIM-15, PRIM-16, PRIM-19, PRIM-22 | primitives P-13 |
| P-15 | Cluster matcher need | `count by (kubernetes_cluster_name)(ALERTS{team="cbridge"})` | Several clusters | One cluster: the required matcher stays (no change) | PRIM-11, ENR-5 | primitives P-14 |

## B. Acceptance probes before enabling a profile (GRL-24)

Pilot 1 `cb-rt-order-exec-latency`; pilot 2 `cb-gw-lp-disconnects`.

| # | What it checks | How | Pass criteria | Depending ids | Source |
|---|---|---|---|---|---|
| P-16 | Every configured panel title/id exists on its dashboard | Read the dashboard (P-2 route): pilot 1 `cbridge-v2-orders` "Mean order execution latency / 5m"; pilot 2 `cbridge-v2-svc-gateway` "LP disconnects / 1h", `cbridge-v2-pricing` "LP session status" | All found | GRL-8, GRL-20, GRL-24 | enrichment P-8 |
| P-17 | Every query template returns series for a recent firing; disabled metrics still absent | Instant/range query: `cbridge:rt_order_execution_duration_ms:mean5m`; `cbridge_gw_lp_disconnection_total` | Series returned; also run per runbook before re-enabling a `metric_unverified` entry | GRL-11, GRL-20, GRL-21, GRL-24 | enrichment P-9 |
| P-18 | Every `required_vars` entry exists as a dashboard variable | Dashboard read: `var-client_id` on Order Flow; `var-lp_id` on Pricing | All present | GRL-10, GRL-24 | enrichment P-10 |
| P-19 | `alerts.snapshot` with `team`, `kubernetes_cluster_name` returns the firing alert | Snapshot query during a firing | Alert present | PRIM-11, GRL-12, GRL-24 | enrichment P-11 |
| P-20 | Datasource aliases (`vm`, `loki`) resolve and pass preflight | Settings load plus preflight (P-4, P-5) | Both resolve; kind derived from registered templates | GRL-27, ENR-29, IF-18, PRIM-20 | enrichment P-12 |
| P-21 | Generated dashboard and Explore links open the right panel and window | Open the links of a test run | Correct panel and window | GRL-16, GRL-24 | enrichment P-13 |
| P-22 | Registration of all effective query templates succeeds at startup | Start with the profile's settings | No template rejected; no `${` left after expansion | GRL-18, GRL-26, PRIM-24, EFC-15, EFR-22 | enrichment P-14 |
| P-23 | YouTrack token can add comments and attachments on the target projects | Comment (and attach, if `render.mode: enabled`) on a test issue | Both writes succeed | PRIM-15, PRIM-16, GRL-14, GRL-28 | enrichment P-15; primitives P-8/P-9 pilot steps |

Default until a probe passes: the profile stays out of `pilot.profiles`. Pilot 1 in `render.mode: disabled` needs P-17, P-19, P-20, P-21, P-22 and P-23 (comment). P-3, P-6, P-7, P-16, P-18 and P-23 (attach) are needed only before `render.mode: enabled`.
