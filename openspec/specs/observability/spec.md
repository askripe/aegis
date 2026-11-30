# Observability Specification

## Purpose

Defines how aegis makes its own behaviour observable: OpenTelemetry spans in all three process kinds (ingress, hosts, effectors), one trace per hook path with W3C trace context (`traceparent`/`tracestate`) carried in NATS message headers on every bus message, and Prometheus metrics for the four golden signals (latency, traffic, errors, saturation) per process kind, module and effector, with bounded label cardinality and a visible storm backlog objective of 5 minutes. Metrics of the NATS server itself are out of scope and belong to the NATS platform component (SRE-1258).

## Requirements

### Requirement: OBS-1 — Trace export in every process kind

Ingress, host and effector code SHALL be able to export OpenTelemetry traces over OTLP. Export SHALL be configured only by these startup keys read by every role (`IF-18`): `telemetry.traces.exporter` (`none` or `otlp`, default `none`), `telemetry.traces.endpoint` (OTLP endpoint, required when `otlp`), `telemetry.traces.protocol` (`grpc` or `http`, default `grpc`), `telemetry.traces.sample_ratio` (0..1, default 1.0) and `telemetry.service_name` (default `aegis`). Every span SHALL carry the resource attributes `service.name`, `service.version`, `service.instance.id` (the instance id of `REG-2`, or the pod name for ingress) and `aegis.kind` (`ingress`, `host` or `effector`).

#### Scenario: Exporter enabled on an effector

- **GIVEN** an effector started with `telemetry.traces.exporter: otlp` and a valid endpoint
- **WHEN** it executes a command
- **THEN** it SHALL export the spans of that execution with `aegis.kind=effector` and its instance id

### Requirement: OBS-2 — Disabled or failing exporter is a no-op

With `telemetry.traces.exporter: none` the process SHALL open no exporter connection. It SHALL use non-recording spans with valid IDs for propagation and trace-aware logs. A child of a valid incoming context SHALL retain its trace id and tracestate and receive a new span id. Work without a valid parent SHALL start a local root (`OBS-4`). With an exporter configured, export SHALL be asynchronous with a bounded queue; an unreachable collector, a full queue or an export error SHALL drop spans, increase `aegis_trace_spans_dropped_total`, and SHALL NOT delay, fail or retry any hook, transition, command or acknowledgement, and SHALL NOT affect readiness.

#### Scenario: Collector down

- **GIVEN** a host with an OTLP exporter whose collector is unreachable
- **WHEN** a storm of alerts is processed
- **THEN** every transition SHALL commit as without tracing, readiness SHALL stay true and the dropped-span counter SHALL increase

#### Scenario: Tracing off still forwards context

- **GIVEN** a host with `telemetry.traces.exporter: none`
- **WHEN** it consumes a message with a `traceparent` header and publishes a command from that transition
- **THEN** the command SHALL carry a `traceparent` with the same trace id and a new span id while opening no exporter connection

### Requirement: OBS-3 — One trace per hook path

Every hook accepted by ingress SHALL start exactly one trace (or continue the caller's trace when the HTTP request carries a valid `traceparent`). All work caused by that hook SHALL belong to that trace: the `ingest` stage fan-out to `aegis.alert`, the transitions of `link`, `ticket`, `closure`, `enrich`, `command` and every other module, module calls on `aegis.cmd.proc.<module>`, effector commands on `aegis.cmd.<target>.<op>`, results on `aegis.res.<caller type>`, waiting signals on `aegis.wait.<caller type>`, cross-process signals (`aegis.sig.*`, `aegis.ticket*`, `aegis.link`, `aegis.enrich.refresh`, `aegis.reconcile.*`), one-shot timers on `aegis.timer.<type>` armed by a transition of the path, and dead letters. Work not caused by a hook SHALL start its own root trace: a recurring `cron:` timer firing, `aegis.host.started`, a ticket poll branch (`RV-19`), a `check` run by cron or at host start, and an operator request without context.

#### Scenario: Alert to ticket in one trace

- **GIVEN** an Alertmanager notification with two alerts accepted by ingress
- **WHEN** both alerts are linked, one ticket is created by the YouTrack effector and the result returns to `ticket`
- **THEN** the ingress span, the stage span, both `link` transitions, the `ticket` transitions, the `youtrack` command execution and the result handling SHALL share one trace id

#### Scenario: Cron timer starts a new trace

- **WHEN** the scheduler fires a recurring `cron:` timer for `ticket` state polling
- **THEN** the resulting transition SHALL start a new root trace

### Requirement: OBS-4 — W3C trace context in NATS headers

Every message an aegis process publishes on `aegis.>` (including `aegis.shadow.>`) SHALL carry the W3C `traceparent` header and, when present, `tracestate`, taken from the span that caused the publication; this SHALL hold for hook messages, stage outputs, module and effector commands, results (including synthetic results of `REG-9` and core targets of `REG-14`), waiting signals, signals, timers, reconciliation messages and dead letters. Every consumer SHALL extract the context and parent its handling span on it; a missing or malformed header SHALL start a new root trace and SHALL NOT reject the message. Trace headers SHALL NOT be part of the message id or the payload, so deduplication (`IF-7`) and envelopes are unchanged.

#### Scenario: Malformed traceparent

- **WHEN** a host consumes an `aegis.sig.ticket` message with an invalid `traceparent`
- **THEN** it SHALL process the message normally under a new root trace

#### Scenario: Redelivery keeps the trace

- **WHEN** a command is redelivered after a negative acknowledgement
- **THEN** the effector span of the second delivery SHALL belong to the same trace as the first

### Requirement: OBS-5 — Trace context survives deferred publication

When a publication is deferred past the handling of the causing message, the context SHALL be stored with the deferred item and used at publication: a slot's `pending` command and outbox entries SHALL store `traceparent` and `tracestate`, a one-shot timer record SHALL store the context of the transition that armed it, and an effector's eventual-outcome work (marker search, repeat write, final event; decision 6) SHALL use the context of the accepted command. A restart between write and publication SHALL NOT lose the context.

#### Scenario: Host restarts before outbox publish

- **GIVEN** a transition committed a pending command and the host stopped before publishing it
- **WHEN** another host publishes the command from the outbox
- **THEN** the command SHALL carry the trace context of the original transition

#### Scenario: Snooze timer fires later

- **GIVEN** `/aegis snooze 2h` armed a one-shot timer for `ticket`
- **WHEN** the timer fires two hours later
- **THEN** the `ticket` transition SHALL belong to the trace of the comment hook that carried the command

### Requirement: OBS-6 — Span names, kinds and attributes

Spans SHALL use these names: `ingress.receive` (SERVER, per hook request), `bus.publish <subject family>` (PRODUCER), `stage.ingest` (CONSUMER), `proc.transition <type>` (CONSUMER, per committed or failed transition), `proc.helper <name>` (INTERNAL, optional), `effector.execute <target>.<op>` (CONSUMER), `effector.reconcile <target>.<op>` (INTERNAL, marker search after index lag), `limiter.acquire <target>` (INTERNAL), `upstream <target>.<op>` (CLIENT, per upstream HTTP call) and `kv <bucket> <operation>` (CLIENT, optional). The subject family is the subject with variable tokens replaced by their placeholder (`aegis.cmd.youtrack.<op>` becomes `aegis.cmd.youtrack.comment`, never an id). Spans SHALL carry the attributes `messaging.system=nats`, `messaging.destination.name`, `messaging.message.id` (the NATS message id), `aegis.type`, `aegis.entry` (start, signal, result, wait, timer), `aegis.target`, `aegis.op`, `aegis.pid`, `aegis.cmd_id`, `aegis.source`, `aegis.outcome`, `aegis.error.class`, `aegis.error.code`, `http.response.status_code` where applicable, and status ERROR for a failed transition, dead letter or final effector failure. Spans and their attributes and events SHALL NOT carry the data excluded by `PRIM-18`: no tokens, Authorization headers, request or response bodies, comment, description or message text, or query label values.

#### Scenario: Upstream call span

- **WHEN** the YouTrack effector calls the YouTrack REST API for `youtrack.comment`
- **THEN** a CLIENT span `upstream youtrack.comment` SHALL record the status code and duration and SHALL NOT record the comment text or token

### Requirement: OBS-7 — Trace ids in logs

Every log record written while a span is active SHALL carry `trace_id` and `span_id`, also when the exporter is `none`, so that logs of one hook path can be joined.

#### Scenario: Find logs of a hook

- **GIVEN** the trace id of an ingress request
- **WHEN** an operator filters logs by that `trace_id`
- **THEN** the log records of ingress, the hosts and the effectors handling that hook SHALL be returned

### Requirement: OBS-8 — Metrics endpoint per process

Every process SHALL expose Prometheus metrics in text exposition format on `GET /metrics` of its admin listener `admin.listen` (`IF-19`); ingress SHALL serve `/metrics` on `admin.listen` and SHALL NOT serve it on the hook listener `http.listen`. A combined-role process (`HST-8`) SHALL expose one endpoint whose series carry the `kind` label of the role that produced them. Every process SHALL export `aegis_build_info{kind,version}` (gauge, 1) and the standard Go runtime and process collectors. Scraping SHALL NOT read KV or call NATS synchronously; values read from NATS (consumer info) SHALL be cached and refreshed every 15 s.

#### Scenario: Hook route does not expose metrics

- **WHEN** `GET /metrics` is sent to ingress's `http.listen`
- **THEN** it SHALL return `404`, and the same request on its `admin.listen` SHALL return metrics

### Requirement: OBS-9 — Latency metrics

Processes SHALL export these histograms (seconds; buckets 0.005, 0.025, 0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800):
- `aegis_ingress_request_duration_seconds{source,code}` (ingress): hook request to answer;
- `aegis_hook_age_seconds{kind,unit}`: on finishing the handling of a message of a hook path, now minus the time ingress accepted the hook, carried in the header `Aegis-Hook-At` (milliseconds) beside `traceparent` and copied like it (`OBS-4`, `OBS-5`); `unit` is the process type or `<target>.<op>`;
- `aegis_hook_final_seconds{source,unit}`: hook acceptance to the final event of the path, observed when a process emits its final event for the path (a process finishing, or an effector publishing its one final result) ;
- `aegis_queue_wait_seconds{kind,consumer}`: delivery time minus the publication time of the message (NATS metadata timestamp of the first delivery);
- `aegis_transition_duration_seconds{type,entry,outcome}` (host): transition evaluation to commit;
- `aegis_effector_op_duration_seconds{target,op,outcome}` (effector): command delivery to final result, across attempts for the attempt that finishes it;
- `aegis_upstream_request_duration_seconds{target,op,status_class}` (effector): one external call, `status_class` in `2xx`, `3xx`, `4xx`, `429`, `5xx`, `error`, `timeout`.

#### Scenario: Slow upstream visible

- **GIVEN** YouTrack answers in 4 s
- **WHEN** metrics are scraped
- **THEN** `aegis_upstream_request_duration_seconds{target="youtrack"}` SHALL have observations in the 5 s bucket and not below 2.5 s

### Requirement: OBS-10 — Traffic metrics

Processes SHALL export these counters:
- `aegis_ingress_requests_total{source,code}` (ingress);
- `aegis_messages_published_total{kind,family}` and `aegis_messages_consumed_total{kind,consumer,outcome}` with `outcome` in `ack`, `nak`, `term`, `in_progress`;
- `aegis_transitions_total{type,entry,outcome}` (host);
- `aegis_commands_sent_total{kind,target,op}` (publisher side) and `aegis_commands_executed_total{target,op}` (effector);
- `aegis_results_total{kind,target,op,status}` with the final status of EFC-3;
- `aegis_waiting_signals_total{target,op}`;
- `aegis_group_ops_total{type,kind,outcome}` (host) for the all-or-nothing group operations of EFR-28, `kind` in `close`, `relink` and `outcome` in `committed`, `skipped`, `compensated`, `compensation_failed`;
- `aegis_operator_commands_total{verb,outcome}` (host, `command` module) with `verb` in the verbs of CMD (`help`, `status`, `refresh`, `snooze`, `unsnooze`, `check`, `recreate`, `close`, `relink`) or `unknown`, and `outcome` in `accepted`, `rejected_unknown_verb`, `rejected_bad_argument`, `denied`, `declined` (the `outcome` and `reason` of CMD-14; an edited comment is dropped by the host as `already_started` or declined `stale`, CMD-20, and has no outcome of its own); denied and rejected attempts, which get no reply in YouTrack, SHALL be counted here;
- limiter counters of `RLM-11`: `aegis_limiter_tokens_granted_total{key}`, `aegis_limiter_holds_total{key}`, `aegis_limiter_deferrals_total{key}` and `aegis_limiter_waiting_signals_total{key}`.
Rates per second are derived by the query (`rate()`), not exported.

#### Scenario: Denied command counted silently

- **GIVEN** an author not on the allowlist of `close`
- **WHEN** they write `/aegis close`
- **THEN** no comment SHALL be written and `aegis_operator_commands_total{verb="close",outcome="denied"}` SHALL increase by one

### Requirement: OBS-11 — Error metrics by class

Processes SHALL export these counters:
- `aegis_ingress_rejections_total{source,reason}` with `reason` in `auth`, `body_too_large`, `invalid`, `not_ready`, `publish_failed`;
- `aegis_transition_errors_total{type,class}` with `class` in `cel_error`, `limit_exceeded`, `invalid_output`, `cas_conflict`, `store_error`, `timeout`;
- `aegis_effector_errors_total{target,op,class,code}` with `class` from EFC-4 and `code` from the closed list of PRIM-3;
- `aegis_dead_letters_total{kind,family,unit}` with `family` in `stage`, `proc`, `effector`, `advisory`;
- `aegis_target_check_rejections_total{type,phase,target}` with `phase` in `load` (`REG-8`) and `run` (`REG-9`);
- `aegis_trace_spans_dropped_total{kind}`;
- limiter counters of `RLM-11`: `aegis_limiter_refusals_total{key,reason}` (`reason` from the closed refusal set of `RLM-*`), `aegis_limiter_cas_conflicts_total{key}` and `aegis_limiter_pauses_total{key}` (upstream pauses raised, `RLM-7`).

#### Scenario: Dead letter counted

- **WHEN** a host dead-letters a message on `aegis.dlq.proc.enrich`
- **THEN** `aegis_dead_letters_total{kind="host",family="proc",unit="enrich"}` SHALL increase by one

### Requirement: OBS-12 — Saturation metrics

Processes SHALL export these gauges and histograms:
- `aegis_consumer_pending{kind,consumer}` and `aegis_consumer_ack_pending{kind,consumer}` (gauges, from consumer info of the consumers the process fetches from; this is the scaling signal of `HST-7`);
- `aegis_in_flight{kind,unit}` and `aegis_in_flight_limit{kind,unit}` (gauges; `max_in_flight` of hosts, `concurrency` of effector operations);
- `aegis_waiting_slots{type}` (gauge, armed slots waiting under `RLM-8`);
- `aegis_limiter_wait_seconds{key}` (histogram, time held or deferred before a token, `RLM-5`) and `aegis_limiter_bucket_fill_ratio{key}` (gauge, tokens divided by capacity, `RLM-2`), the `RLM-11` gauges `aegis_limiter_block_until_seconds{key}` (current `block_until_ms` as Unix seconds, 0 when none) and `aegis_limiter_clock_skew_seconds` (no label), and `aegis_rate_degraded{key}` (gauge, 1 while `RLM-10` local mode is active);
- `aegis_store_bytes{store}` and `aegis_store_max_bytes{store}` (gauges) for the `AEGIS` stream and each aegis KV and Object Store bucket, read from cached stream or bucket info (refreshed every 15 s, `OBS-8`) by the process that ensures that store (`STR-*`, IF-14), with `store` from the closed set of IF-14 store names (`stream`, `data`, `records`, `aegis_proc`, `aegis_effects`, `aegis_outbox`, `aegis_timers`, `aegis_locks`, `aegis_rate`, `aegis_registry`, `aegis_catalog`, `aegis_blobs`); these are values aegis reads itself, not NATS server metrics (`OBS-15`);
- `aegis_outbox_pending{kind}` (gauge, unpublished outbox entries);
- `aegis_module_halted{type}` (gauge, 1 while the process type is halted after repeated group failures, EFR-29).

#### Scenario: Backlog visible per consumer

- **GIVEN** 5000 undelivered messages on the `proc-link` consumer
- **WHEN** a host fetching from it is scraped
- **THEN** `aegis_consumer_pending{consumer="proc-link"}` SHALL report about 5000

#### Scenario: Stream near full

- **GIVEN** the `AEGIS` stream holds 4.5 GiB with `max_bytes` 6 GiB
- **WHEN** a host is scraped after its stream info cache refresh
- **THEN** `aegis_store_bytes{store="stream"}` SHALL report about 4.5 GiB and `aegis_store_max_bytes{store="stream"}` 6 GiB, so the 70 % alert of `STR-*` fires

### Requirement: OBS-13 — Bounded label cardinality

Every metric label value SHALL come from a closed set fixed by this change, from the configuration or from the loaded definitions and manifests: `kind`, `source`, `type`, `unit`, `target`, `op`, `consumer` (durable names), `family` (subject family of `OBS-6`), `class`, `code`, `reason`, `outcome`, `status`, `status_class`, `verb`, `entry`, `phase`, `store` (IF-14 store names), and `key` (limiter keys derived from configured projects and targets, `RLM-1`). A value outside its set SHALL be reported as `other`. Labels SHALL NOT carry issue ids, alert fingerprints or label values, hashes, pids, cmd ids, message ids, user names, comment ids or any free text; those belong in spans (`OBS-6`). Each process SHALL keep at most 5000 aegis series and SHALL count series refused above that in `aegis_metric_series_refused_total`.

#### Scenario: Unknown verb does not create a series per word

- **WHEN** users write `/aegis foo`, `/aegis bar` and `/aegis baz`
- **THEN** only the series `aegis_operator_commands_total{verb="unknown",outcome="rejected_unknown_verb"}` SHALL increase

### Requirement: OBS-14 — Storm latency objective is visible

The acceptable storm backlog latency of 5 minutes (decision 14) SHALL be observable from the metrics of `OBS-9` and `OBS-12` alone: the deployment SHALL ship recording and alert rules that fire when the 0.99 quantile of `aegis_queue_wait_seconds` or of `aegis_hook_final_seconds` over 5 minutes exceeds 300 s for any consumer or source, and a dashboard showing per consumer the pending count, queue wait and hook age. The histogram buckets SHALL include 300 so that the objective is measured exactly.

#### Scenario: Storm within objective

- **GIVEN** a storm that grows `proc-link` pending to 20000 and drains it in 4 minutes
- **WHEN** the rules are evaluated
- **THEN** the latency alert SHALL NOT fire and the dashboard SHALL show the queue wait peak below 300 s

#### Scenario: Storm exceeds objective

- **WHEN** messages on `proc-ticket` wait more than 300 s at the 0.99 quantile for 5 minutes
- **THEN** the latency alert SHALL fire naming the consumer

### Requirement: OBS-15 — NATS server metrics are out of scope

This change SHALL NOT export, scrape or alert on metrics of the NATS server (server, JetStream, stream storage, cluster and route metrics); they come with the NATS platform component (SRE-1258). Aegis SHALL export only what aegis processes observe themselves, including the consumer info they read for their own consumers (`OBS-12`).

#### Scenario: Stream disk use

- **WHEN** an operator looks for the disk use of stream `AEGIS`
- **THEN** it SHALL be found in the NATS platform metrics of SRE-1258, not in an `aegis_*` series
