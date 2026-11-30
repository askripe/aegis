package metrics

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// Role is the emitter of one process kind (ingress, host or effector) on the
// shared registry of a process. Every method of a nil *Role is a no-op, so
// packages accept an optional emitter without nil checks at each call site.
type Role struct {
	registry *Registry
	kind     string
}

// Role returns the emitter that labels its series with kind. A nil registry
// returns a nil emitter.
func (r *Registry) Role(kind string) *Role {
	if r == nil {
		return nil
	}
	return &Role{registry: r, kind: kind}
}

// Kind returns the process kind of this emitter.
func (m *Role) Kind() string {
	if m == nil {
		return ""
	}
	return m.kind
}

// Registry returns the shared registry of this emitter.
func (m *Role) Registry() *Registry {
	if m == nil {
		return nil
	}
	return m.registry
}

// subjectWords are the fixed tokens of the aegis subject grammar. Together with
// the configured type, target, op and source values they form the closed
// vocabulary of a subject family (OBS-6, OBS-13).
var subjectWords = fixed(
	"in", "alert", "link", "ticket", "cmd", "res", "wait", "sig", "timer", "dlq",
	"proc", "stage", "ingest", "reconcile", "request", "enrich", "refresh", "host",
	"started", "notification", "state", "comment", "closed", "created", "resolved",
	"reopened", "relinked", "alertmanager", "youtrack",
)

// Family returns the bounded subject family of OBS-6: every token that is not a
// fixed subject word or a configured type, target, op or source becomes <id>,
// so an identifier never becomes a label value.
func (r *Registry) Family(subject string) string {
	prefix := "aegis."
	rest, ok := strings.CutPrefix(subject, "aegis.shadow.")
	if ok {
		prefix = "aegis.shadow."
	} else if rest, ok = strings.CutPrefix(subject, "aegis."); !ok || rest == "" {
		return "other"
	}
	tokens := strings.Split(rest, ".")
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, token := range tokens {
		if subjectWords[token] || placeholderPattern.MatchString(token) {
			continue
		}
		known := false
		if dynamicNamePattern.MatchString(token) {
			for _, label := range []string{"type", "target", "op", "source"} {
				if r.allowed[label][token] {
					known = true
					break
				}
			}
		}
		if !known {
			tokens[i] = "<id>"
		}
	}
	family := prefix + strings.Join(tokens, ".")
	if !validFamily(family) {
		return "other"
	}
	r.allowed["family"][family] = true
	return family
}

// Published records one acknowledged, non-duplicate publication of this
// process: aegis_messages_published_total for every subject and, by subject
// family, aegis_commands_sent_total, aegis_results_total,
// aegis_waiting_signals_total and aegis_dead_letters_total.
func (m *Role) Published(subject string, data []byte) {
	if m == nil {
		return
	}
	r := m.registry
	r.Inc(MessagesPublished, m.kind, r.Family(subject))
	rest, ok := strings.CutPrefix(subject, "aegis.shadow.")
	if !ok {
		rest, ok = strings.CutPrefix(subject, "aegis.")
	}
	if !ok {
		return
	}
	tokens := strings.Split(rest, ".")
	switch tokens[0] {
	case "cmd":
		if len(tokens) == 3 {
			r.Inc(CommandsSent, m.kind, tokens[1], tokens[2])
		}
	case "res":
		var frame struct {
			Kind   string `json:"kind"`
			Target string `json:"target"`
			Op     string `json:"op"`
			Status string `json:"status"`
		}
		if json.Unmarshal(data, &frame) == nil && frame.Status != "" {
			r.Inc(Results, m.kind, frame.Target, frame.Op, frame.Status)
		}
	case "wait":
		var frame struct {
			Target string `json:"target"`
			Op     string `json:"op"`
		}
		if json.Unmarshal(data, &frame) == nil && frame.Target != "" {
			r.Inc(WaitingSignals, frame.Target, frame.Op)
		}
	case "dlq":
		family, unit := deadLetterUnit(m.kind, tokens[1:])
		r.Inc(DeadLetters, m.kind, family, unit)
	}
}

// deadLetterUnit maps aegis.dlq.proc.<type>, aegis.dlq.stage.<stage> and
// aegis.dlq.<target>.<op> to the family and unit labels of OBS-11. A host
// publishes a target dead letter only from the advisory bridge (SCH-6).
func deadLetterUnit(kind string, tokens []string) (string, string) {
	switch {
	case len(tokens) == 2 && tokens[0] == "proc":
		return "proc", tokens[1]
	case len(tokens) == 2 && tokens[0] == "stage":
		return "stage", tokens[1]
	case len(tokens) == 2 && kind == "host":
		return "advisory", tokens[0] + "." + tokens[1]
	case len(tokens) == 2:
		return "effector", tokens[0] + "." + tokens[1]
	default:
		return "other", "other"
	}
}

// Consumed records one settlement of a delivery: ack, nak, term or
// in_progress.
func (m *Role) Consumed(consumer, outcome string) {
	if m == nil {
		return
	}
	m.registry.Inc(MessagesConsumed, m.kind, consumer, outcome)
}

// QueueWait records the wait of a first delivery. Redeliveries are ignored so
// that every message is observed exactly once.
func (m *Role) QueueWait(consumer string, numDelivered uint64, published, delivered time.Time) {
	if m == nil || numDelivered != 1 || published.IsZero() {
		return
	}
	m.registry.ObserveQueueWait(m.kind, consumer, published, delivered)
}

// HookAge records aegis_hook_age_seconds when the handled message carries the
// Aegis-Hook-At header (Unix milliseconds). Messages not caused by a hook carry
// no header and are not observed.
func (m *Role) HookAge(unit, hookAt string, finished time.Time) {
	if m == nil || hookAt == "" {
		return
	}
	accepted, err := strconv.ParseInt(hookAt, 10, 64)
	if err != nil || accepted <= 0 {
		return
	}
	m.registry.ObserveHookAge(m.kind, unit, accepted, finished.UnixMilli())
}

// HookFinal records aegis_hook_final_seconds when the final event of a hook
// path is emitted: a process finishing, or an effector publishing its one
// final result (OBS-9). hookAt is the carried Aegis-Hook-At value (Unix
// milliseconds) and source the carried Aegis-Hook-Source value (D-24). An
// event without either header is not on a hook path known to carry a source
// and is not observed.
func (m *Role) HookFinal(source, unit, hookAt string, final time.Time) {
	if m == nil || hookAt == "" || source == "" {
		return
	}
	accepted, err := strconv.ParseInt(hookAt, 10, 64)
	if err != nil || accepted <= 0 {
		return
	}
	m.registry.ObserveHookFinal(source, unit, accepted, final.UnixMilli())
}

// InFlight sets the current local in-flight work of one unit.
func (m *Role) InFlight(unit string, value int) {
	if m == nil {
		return
	}
	m.registry.Set(InFlight, float64(value), m.kind, unit)
}

// InFlightLimit sets the configured in-flight limit of one unit.
func (m *Role) InFlightLimit(unit string, value int) {
	if m == nil {
		return
	}
	m.registry.Set(InFlightLimit, float64(value), m.kind, unit)
}

// IngressRequest records one answered hook request.
func (m *Role) IngressRequest(source string, code int, duration time.Duration) {
	if m == nil {
		return
	}
	value := strconv.Itoa(code)
	m.registry.Inc(IngressRequests, source, value)
	if duration >= 0 {
		m.registry.Observe(IngressRequestDuration, duration.Seconds(), source, value)
	}
}

// IngressRejected records one refused hook request by its OBS-11 reason.
func (m *Role) IngressRejected(source, reason string) {
	if m == nil {
		return
	}
	m.registry.Inc(IngressRejections, source, reason)
}

// Transition records one committed transition and its evaluation-to-commit
// duration.
func (m *Role) Transition(processType, entry, outcome string, duration time.Duration) {
	if m == nil {
		return
	}
	m.registry.Inc(Transitions, processType, entry, outcome)
	if duration >= 0 {
		m.registry.Observe(TransitionDuration, duration.Seconds(), processType, entry, outcome)
	}
}

// TransitionError records one transition error by its OBS-11 class.
func (m *Role) TransitionError(processType, class string) {
	if m == nil {
		return
	}
	m.registry.Inc(TransitionErrors, processType, class)
}

// GroupOutcome records one finished group operation (EFR-28).
func (m *Role) GroupOutcome(processType, kind, outcome string) {
	if m == nil {
		return
	}
	m.registry.Inc(GroupOps, processType, kind, outcome)
}

// ModuleHalted exports the EFR-29 halt state of one process type.
func (m *Role) ModuleHalted(processType string, halted bool) {
	if m == nil {
		return
	}
	value := 0.0
	if halted {
		value = 1
	}
	m.registry.Set(ModuleHalted, value, processType)
}

// OperatorCommand records one operator command outcome (CMD-14).
func (m *Role) OperatorCommand(verb, outcome string) {
	if m == nil {
		return
	}
	m.registry.Inc(OperatorCommands, verb, outcome)
}

// TargetCheckRejected records one REG-8 (load) or REG-9 (run) rejection.
func (m *Role) TargetCheckRejected(processType, phase, target string) {
	if m == nil {
		return
	}
	if name, _, found := strings.Cut(target, "."); found {
		target = name
	}
	m.registry.Inc(TargetCheckRejections, processType, phase, target)
}

// OutboxPending sets the number of unpublished outbox entries seen by the
// last sweep of this process.
func (m *Role) OutboxPending(count int) {
	if m == nil {
		return
	}
	m.registry.Set(OutboxPending, float64(count), m.kind)
}

// EffectorFinal records the final result of one command executed by this
// effector: aegis_commands_executed_total, aegis_effector_op_duration_seconds
// (when the delivery start is known) and, for a result that is not ok,
// aegis_effector_errors_total.
func (m *Role) EffectorFinal(target, op, status, class, code string, duration time.Duration, timed bool) {
	if m == nil {
		return
	}
	r := m.registry
	r.Inc(CommandsExecuted, target, op)
	if timed && duration >= 0 {
		r.Observe(EffectorOpDuration, duration.Seconds(), target, op, status)
	}
	if status != "ok" && class != "" {
		r.Inc(EffectorErrors, target, op, class, code)
	}
}

// Upstream records one external call of an effector operation.
func (m *Role) Upstream(target, op string, status int, err error, duration time.Duration) {
	if m == nil {
		return
	}
	m.registry.ObserveUpstream(target, op, status, err, duration)
}

type operationKey struct{}

type operation struct {
	target string
	op     string
	start  time.Time
}

// WithOperation marks ctx as the handling of one delivery of target.op that
// started at start. Upstream calls and the final result made under ctx are
// attributed to that operation.
func WithOperation(ctx context.Context, target, op string, start time.Time) context.Context {
	return context.WithValue(ctx, operationKey{}, operation{target: target, op: op, start: start})
}

// OperationFrom returns the operation marked by WithOperation.
func OperationFrom(ctx context.Context) (target, op string, start time.Time, ok bool) {
	if ctx == nil {
		return "", "", time.Time{}, false
	}
	value, ok := ctx.Value(operationKey{}).(operation)
	return value.target, value.op, value.start, ok
}

// LimiterSink mirrors the limiter's metric inputs (RLM-11, OBS-12) into the
// registry. Limiter metric names are the registry names.
type LimiterSink struct{ Registry *Registry }

// LimiterAdd increments a limiter counter.
func (s LimiterSink) LimiterAdd(name, key, reason string, value float64) {
	if s.Registry == nil {
		return
	}
	if name == LimiterRefusals {
		s.Registry.Add(name, value, key, reason)
		return
	}
	s.Registry.Add(name, value, key)
}

// LimiterSet updates a limiter gauge. The clock-skew gauge has no key label.
func (s LimiterSink) LimiterSet(name, key string, value float64) {
	if s.Registry == nil {
		return
	}
	if name == LimiterClockSkew {
		s.Registry.Set(name, value)
		return
	}
	s.Registry.Set(name, value, key)
}

// LimiterObserve records a limiter histogram observation in seconds.
func (s LimiterSink) LimiterObserve(name, key string, value float64) {
	if s.Registry == nil {
		return
	}
	s.Registry.Observe(name, value, key)
}
