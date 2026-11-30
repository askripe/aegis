package metrics

import "time"

const (
	BuildInfo               = "aegis_build_info"
	IngressRequestDuration  = "aegis_ingress_request_duration_seconds"
	HookAge                 = "aegis_hook_age_seconds"
	HookFinal               = "aegis_hook_final_seconds"
	QueueWait               = "aegis_queue_wait_seconds"
	TransitionDuration      = "aegis_transition_duration_seconds"
	EffectorOpDuration      = "aegis_effector_op_duration_seconds"
	UpstreamRequestDuration = "aegis_upstream_request_duration_seconds"
	IngressRequests         = "aegis_ingress_requests_total"
	MessagesPublished       = "aegis_messages_published_total"
	MessagesConsumed        = "aegis_messages_consumed_total"
	Transitions             = "aegis_transitions_total"
	CommandsSent            = "aegis_commands_sent_total"
	CommandsExecuted        = "aegis_commands_executed_total"
	Results                 = "aegis_results_total"
	WaitingSignals          = "aegis_waiting_signals_total"
	GroupOps                = "aegis_group_ops_total"
	OperatorCommands        = "aegis_operator_commands_total"
	LimiterTokensGranted    = "aegis_limiter_tokens_granted_total"
	LimiterHolds            = "aegis_limiter_holds_total"
	LimiterDeferrals        = "aegis_limiter_deferrals_total"
	LimiterWaitingSignals   = "aegis_limiter_waiting_signals_total"
	IngressRejections       = "aegis_ingress_rejections_total"
	TransitionErrors        = "aegis_transition_errors_total"
	EffectorErrors          = "aegis_effector_errors_total"
	DeadLetters             = "aegis_dead_letters_total"
	TargetCheckRejections   = "aegis_target_check_rejections_total"
	TraceSpansDropped       = "aegis_trace_spans_dropped_total"
	LimiterRefusals         = "aegis_limiter_refusals_total"
	LimiterCASConflicts     = "aegis_limiter_cas_conflicts_total"
	LimiterPauses           = "aegis_limiter_pauses_total"
	ConsumerPending         = "aegis_consumer_pending"
	ConsumerAckPending      = "aegis_consumer_ack_pending"
	InFlight                = "aegis_in_flight"
	InFlightLimit           = "aegis_in_flight_limit"
	WaitingSlots            = "aegis_waiting_slots"
	LimiterWait             = "aegis_limiter_wait_seconds"
	LimiterBucketFillRatio  = "aegis_limiter_bucket_fill_ratio"
	LimiterBlockUntil       = "aegis_limiter_block_until_seconds"
	LimiterClockSkew        = "aegis_limiter_clock_skew_seconds"
	RateDegraded            = "aegis_rate_degraded"
	StoreBytes              = "aegis_store_bytes"
	StoreMaxBytes           = "aegis_store_max_bytes"
	OutboxPending           = "aegis_outbox_pending"
	ModuleHalted            = "aegis_module_halted"
	MetricSeriesRefused     = "aegis_metric_series_refused_total"
	// YouTrackDuplicateIssues counts create_issue results with non-empty
	// duplicates (YTE-14), labelled target and op (owner answer E-56 to F-642).
	YouTrackDuplicateIssues = "aegis_youtrack_duplicate_issues_total"
)

const (
	DefaultSeriesLimit   = 5000
	DefaultCacheInterval = 15 * time.Second
)

var durationBuckets = []float64{0.005, 0.025, 0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800}

type metricKind uint8

const (
	counterMetric metricKind = iota
	gaugeMetric
	histogramMetric
)

type codeKind uint8

const (
	noCode codeKind = iota
	httpCode
	errorCode
)

type labelDef struct {
	name     string
	fixed    map[string]bool
	dynamic  bool
	fallback string
	code     codeKind
}

type metricDef struct {
	kind   metricKind
	help   string
	labels []labelDef
}

func fixed(values ...string) map[string]bool {
	m := make(map[string]bool, len(values))
	for _, value := range values {
		m[value] = true
	}
	return m
}

func label(name string, dynamic bool) labelDef {
	return labelDef{name: name, dynamic: dynamic, fallback: "other"}
}

func enum(name string, values ...string) labelDef {
	return labelDef{name: name, fixed: fixed(values...), fallback: "other"}
}

func fallbackEnum(name, fallback string, values ...string) labelDef {
	return labelDef{name: name, fixed: fixed(values...), fallback: fallback}
}

var (
	kindLabel       = enum("kind", "ingress", "host", "effector")
	sourceLabel     = label("source", true)
	typeLabel       = label("type", true)
	unitLabel       = label("unit", true)
	targetLabel     = label("target", true)
	opLabel         = label("op", true)
	consumerLabel   = label("consumer", true)
	familyLabel     = label("family", true)
	limiterKeyLabel = label("key", true)
	versionLabel    = label("version", true)
	outcomeLabel    = label("outcome", true)
	statusLabel     = enum("status", "ok", "failed", "expired", "exhausted", "cancelled")
	statusClass     = enum("status_class", "2xx", "3xx", "4xx", "429", "5xx", "error", "timeout")
	entryLabel      = enum("entry", "start", "signal", "result", "wait", "timer")
	phaseLabel      = enum("phase", "load", "run")
	storeLabel      = enum("store", "stream", "data", "records", "aegis_proc", "aegis_effects", "aegis_outbox", "aegis_timers", "aegis_locks", "aegis_rate", "aegis_registry", "aegis_catalog", "aegis_blobs")
	classLabel      = enum("class", "transient", "timeout", "permanent", "invalid", "unauthorized", "limit", "precondition", "uncertain", "expired", "exhausted", "transition_error")
	errorCodeLabel  = labelDef{name: "code", fallback: "other", code: errorCode}
	httpCodeLabel   = labelDef{name: "code", fallback: "other", code: httpCode}
)

var errorCodes = fixed(
	"http_5xx", "connect", "bad_answer", "rate_limited", "own_user_unknown", "lock_busy",
	"timeout", "http_401", "http_403", "redirect", "too_large", "renderer_unavailable",
	"unknown_datasource", "unsupported_api", "unsupported_datasource", "unsupported_schema",
	"issue_not_found", "list_truncated", "cap_reached", "state_mismatch", "concurrent_change",
	"not_own_comment", "comment_full", "create_gate_closed", "unknown_operation", "bad_uid",
	"bad_limit", "bad_window", "bad_panel_id", "bad_vars", "bad_args", "bad_step",
	"missing_matcher", "bad_matcher", "placeholder_mismatch", "unknown_template",
	"template_kind_mismatch", "datasource_mismatch", "bad_name", "bad_marker", "bad_text",
	"marker_in_text", "bad_blob", "bad_project", "bad_summary", "bad_field", "bad_state",
	"bad_link_type", "bad_tag", "bad_part", "http_4xx", "bad_query", "write_not_confirmed",
	"expired", "wait_exceeds_deadline", "cancelled", "args_schema", "target_unknown",
	"target_unavailable", "depth_exceeded", "unreconciled", "no_outcome", "keyed_closed",
	"render_wait", "write_sent", "already_started", "stale",
)

var definitions = map[string]metricDef{
	BuildInfo:               {kind: gaugeMetric, help: "Aegis build information; value is always 1.", labels: []labelDef{kindLabel, versionLabel}},
	IngressRequestDuration:  {kind: histogramMetric, help: "Ingress hook request duration in seconds.", labels: []labelDef{sourceLabel, httpCodeLabel}},
	HookAge:                 {kind: histogramMetric, help: "Age of a hook-path message when handling finishes.", labels: []labelDef{kindLabel, unitLabel}},
	HookFinal:               {kind: histogramMetric, help: "Hook acceptance to a final event in seconds.", labels: []labelDef{sourceLabel, unitLabel}},
	QueueWait:               {kind: histogramMetric, help: "First-delivery queue wait in seconds.", labels: []labelDef{kindLabel, consumerLabel}},
	TransitionDuration:      {kind: histogramMetric, help: "Transition evaluation to commit in seconds.", labels: []labelDef{typeLabel, entryLabel, outcomeLabel}},
	EffectorOpDuration:      {kind: histogramMetric, help: "Effector delivery to final result in seconds.", labels: []labelDef{targetLabel, opLabel, outcomeLabel}},
	UpstreamRequestDuration: {kind: histogramMetric, help: "One upstream request duration in seconds.", labels: []labelDef{targetLabel, opLabel, statusClass}},
	IngressRequests:         {kind: counterMetric, help: "Accepted and answered ingress hook requests.", labels: []labelDef{sourceLabel, httpCodeLabel}},
	MessagesPublished:       {kind: counterMetric, help: "Aegis messages published by bounded subject family.", labels: []labelDef{kindLabel, familyLabel}},
	MessagesConsumed:        {kind: counterMetric, help: "Aegis message settlement outcomes.", labels: []labelDef{kindLabel, consumerLabel, enum("outcome", "ack", "nak", "term", "in_progress")}},
	Transitions:             {kind: counterMetric, help: "Committed or failed process transitions.", labels: []labelDef{typeLabel, entryLabel, outcomeLabel}},
	CommandsSent:            {kind: counterMetric, help: "Commands sent by publishers.", labels: []labelDef{kindLabel, targetLabel, opLabel}},
	CommandsExecuted:        {kind: counterMetric, help: "Commands executed by effectors.", labels: []labelDef{targetLabel, opLabel}},
	Results:                 {kind: counterMetric, help: "Final command results.", labels: []labelDef{kindLabel, targetLabel, opLabel, statusLabel}},
	WaitingSignals:          {kind: counterMetric, help: "Waiting signals published for operations.", labels: []labelDef{targetLabel, opLabel}},
	GroupOps:                {kind: counterMetric, help: "All-or-nothing process group operations.", labels: []labelDef{typeLabel, enum("kind", "close", "relink"), enum("outcome", "committed", "skipped", "compensated", "compensation_failed")}},
	OperatorCommands:        {kind: counterMetric, help: "Operator commands, including silent denials and rejections.", labels: []labelDef{fallbackEnum("verb", "unknown", "help", "status", "refresh", "snooze", "unsnooze", "check", "recreate", "close", "relink", "unknown"), enum("outcome", "accepted", "rejected_unknown_verb", "rejected_bad_argument", "denied", "declined")}},
	LimiterTokensGranted:    {kind: counterMetric, help: "Limiter tokens granted.", labels: []labelDef{limiterKeyLabel}},
	LimiterHolds:            {kind: counterMetric, help: "Limiter holds.", labels: []labelDef{limiterKeyLabel}},
	LimiterDeferrals:        {kind: counterMetric, help: "Limiter deferrals.", labels: []labelDef{limiterKeyLabel}},
	LimiterWaitingSignals:   {kind: counterMetric, help: "Limiter waiting signals.", labels: []labelDef{limiterKeyLabel}},
	IngressRejections:       {kind: counterMetric, help: "Ingress hook rejections.", labels: []labelDef{sourceLabel, enum("reason", "auth", "body_too_large", "invalid", "not_ready", "publish_failed")}},
	TransitionErrors:        {kind: counterMetric, help: "Transition errors by bounded class.", labels: []labelDef{typeLabel, enum("class", "cel_error", "limit_exceeded", "invalid_output", "cas_conflict", "store_error", "timeout")}},
	EffectorErrors:          {kind: counterMetric, help: "Effector errors by class and closed code.", labels: []labelDef{targetLabel, opLabel, classLabel, errorCodeLabel}},
	DeadLetters:             {kind: counterMetric, help: "Aegis dead letters.", labels: []labelDef{kindLabel, enum("family", "stage", "proc", "effector", "advisory"), unitLabel}},
	TargetCheckRejections:   {kind: counterMetric, help: "Load-time and run-time target check rejections.", labels: []labelDef{typeLabel, phaseLabel, targetLabel}},
	TraceSpansDropped:       {kind: counterMetric, help: "Spans dropped by asynchronous export.", labels: []labelDef{kindLabel}},
	LimiterRefusals:         {kind: counterMetric, help: "Limiter refusals by reason.", labels: []labelDef{limiterKeyLabel, enum("reason", "local_limit", "upstream_pause", "contention", "concurrency")}},
	LimiterCASConflicts:     {kind: counterMetric, help: "Limiter compare-and-set conflicts.", labels: []labelDef{limiterKeyLabel}},
	LimiterPauses:           {kind: counterMetric, help: "Upstream limiter pauses raised.", labels: []labelDef{limiterKeyLabel}},
	ConsumerPending:         {kind: gaugeMetric, help: "Cached undelivered messages for an aegis consumer.", labels: []labelDef{kindLabel, consumerLabel}},
	ConsumerAckPending:      {kind: gaugeMetric, help: "Cached delivered but unacknowledged aegis messages.", labels: []labelDef{kindLabel, consumerLabel}},
	InFlight:                {kind: gaugeMetric, help: "Current local in-flight work.", labels: []labelDef{kindLabel, unitLabel}},
	InFlightLimit:           {kind: gaugeMetric, help: "Configured in-flight limit.", labels: []labelDef{kindLabel, unitLabel}},
	WaitingSlots:            {kind: gaugeMetric, help: "Armed slots waiting for limiter tokens.", labels: []labelDef{typeLabel}},
	LimiterWait:             {kind: histogramMetric, help: "Time held or deferred before limiter tokens.", labels: []labelDef{limiterKeyLabel}},
	LimiterBucketFillRatio:  {kind: gaugeMetric, help: "Limiter tokens divided by capacity.", labels: []labelDef{limiterKeyLabel}},
	LimiterBlockUntil:       {kind: gaugeMetric, help: "Current limiter block end as Unix seconds, or zero.", labels: []labelDef{limiterKeyLabel}},
	LimiterClockSkew:        {kind: gaugeMetric, help: "Smoothed limiter clock skew in seconds.", labels: nil},
	RateDegraded:            {kind: gaugeMetric, help: "Whether local degraded limiter mode is active.", labels: []labelDef{limiterKeyLabel}},
	StoreBytes:              {kind: gaugeMetric, help: "Cached logical bytes observed by aegis for its own stream or bucket, not physical server disk use.", labels: []labelDef{storeLabel}},
	StoreMaxBytes:           {kind: gaugeMetric, help: "Cached configured logical byte limit for an aegis store.", labels: []labelDef{storeLabel}},
	OutboxPending:           {kind: gaugeMetric, help: "Unpublished outbox entries.", labels: []labelDef{kindLabel}},
	ModuleHalted:            {kind: gaugeMetric, help: "Whether a process type is halted after repeated group failures.", labels: []labelDef{typeLabel}},
	YouTrackDuplicateIssues: {kind: counterMetric, help: "YouTrack create_issue results that found duplicate issues for one marker.", labels: []labelDef{targetLabel, opLabel}},
}
