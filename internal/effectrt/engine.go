package effectrt

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/celenv"
	"github.com/askripe/aegis/internal/store"
)

// CASRetryError carries the randomized NAK delay required after repeated CAS
// conflicts. It is not logged as a process failure.
type CASRetryError struct{ Delay time.Duration }

func (e *CASRetryError) Error() string {
	return fmt.Sprintf("%s; retry after %s", ErrCASExhausted, e.Delay)
}
func (e *CASRetryError) Unwrap() error { return ErrCASExhausted }

// postCommitError requests infrastructure redelivery without exposing a CAS
// sentinel. The transition is already durable and must never be re-evaluated.
type postCommitError struct{ err error }

func (e *postCommitError) Error() string {
	return fmt.Sprintf("effectrt: post-commit effects: %v", e.err)
}

// Unwrap keeps the cause visible to the caller, except for a CAS sentinel: a
// revision or exists conflict after the commit must stay hidden, so no caller
// is steered back into commit evaluation.
func (e *postCommitError) Unwrap() error {
	if errors.Is(e.err, store.ErrRevision) || errors.Is(e.err, store.ErrExists) {
		return nil
	}
	return e.err
}

// ConflictRetryDelay returns a random delay in [100ms, 500ms].
func ConflictRetryDelay() time.Duration {
	var b [8]byte
	if _, err := io.ReadFull(rand.Reader, b[:]); err != nil {
		return 100 * time.Millisecond
	}
	n := binary.BigEndian.Uint64(b[:]) % 401
	return time.Duration(100+n) * time.Millisecond
}

type logEntry struct {
	level string
	msg   string
	args  []any
}

type applyResult struct {
	direct   []Publication
	logs     []logEntry
	started  bool
	finished bool
	group    *Group
	drop     bool
	// declined is the decline reason of a declined start transition.
	declined string
	// outcome and note are the domain outcome members of a committed transition.
	outcome string
	note    string
}

// Handle decodes and applies one stream delivery. Nil means the delivery may be
// acknowledged. Infrastructure errors and CASRetryError require redelivery.
func (e *Engine) Handle(ctx context.Context, delivery Delivery) error {
	if len(delivery.Data) > MaxEventBytes {
		e.logger.Warn("event dropped", "type", e.def.Name, "subject", delivery.Subject, "reason", "too_large")
		return nil
	}
	if e.halts.Halted(e.def.Name) && !strings.HasPrefix(delivery.Subject, "aegis.res.") && !strings.HasPrefix(delivery.Subject, "aegis.wait.") && !strings.HasPrefix(delivery.Subject, "aegis.timer.") {
		return ErrHalted
	}
	event, err := e.decodeDelivery(delivery)
	if err != nil {
		return err
	}
	if trigger, kind, ok := e.triggerFor(delivery.Subject); ok && kind == "signal" && trigger.Keys != "" {
		keys, err := e.evaluateKeys(trigger, event)
		if err != nil {
			return err
		}
		// One delivery is acknowledged only after every distinct, non-empty fanout
		// key has committed. An empty list has no recipient and is acknowledged.
		for _, key := range keys {
			keyed := event
			keyed.Kind = kind
			keyed.Key = key
			keyed.PID = ProcessID(e.def.Name, key)
			if err := e.Apply(ctx, keyed); err != nil {
				return err
			}
		}
		return nil
	}
	return e.Apply(ctx, event)
}

// Apply applies a classified event with the same CAS/replay path as Handle.
func (e *Engine) Apply(ctx context.Context, event Event) error {
	// SCH-9: a recurring timer event is a start of <key>:<due ms> or a signal
	// for the non-terminal root that declares it, decided over the live state.
	if event.Recurring {
		routed, err := e.routeRecurringEvent(ctx, event)
		if err != nil {
			return err
		}
		event = routed
	}
	started := time.Now()
	// The proc.transition span (OBS-6) wraps the whole delivery handling and
	// its context becomes the handling context (OBS-7).
	ctx, finishTransition := e.beginTransitionSpan(ctx, event)
	var last error
	for reevaluation := 0; reevaluation <= MaxCASReevaluations; reevaluation++ {
		outcome, err := e.runAttempt(ctx, event, started)
		if err == nil {
			finishTransition(outcome, outcome == "failed")
			return nil
		}
		last = err
		if !errors.Is(err, store.ErrRevision) && !errors.Is(err, store.ErrExists) {
			if class := infrastructureErrorClass(err); class != "" {
				e.metrics.TransitionError(e.def.Name, class)
			}
			// An infrastructure error is redelivered and retried under a fresh
			// span; an outcome of an already committed transition is recorded.
			finishTransition(outcome, outcome == "failed")
			return err
		}
	}
	_ = last
	e.metrics.TransitionError(e.def.Name, "cas_conflict")
	finishTransition("", false)
	return &CASRetryError{Delay: ConflictRetryDelay()}
}

// frameNamesProcessOnly reports whether an event kind addresses its process by
// pid alone, so a missing record is a drop rather than a creation.
func frameNamesProcessOnly(kind string) bool {
	switch kind {
	case "result", "waiting", "timer":
		return true
	}
	return false
}

// infrastructureErrorClass maps an error that prevented a transition from
// committing to its OBS-11 class. A halted type and a non-process event are
// not transition errors.
func infrastructureErrorClass(err error) string {
	switch {
	case errors.Is(err, ErrHalted), errors.Is(err, ErrNotProcessEvent), errors.Is(err, context.Canceled):
		return ""
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		return "store_error"
	}
}

// transitionErrorClass maps a transition_error to the OBS-11 classes
// cel_error, limit_exceeded and invalid_output.
func transitionErrorClass(err error) string {
	text := err.Error()
	switch {
	case strings.Contains(text, "CEL evaluation failed"), strings.Contains(text, "invalid CEL input"),
		strings.Contains(text, "invalid slot input"), strings.Contains(text, "output conversion"):
		return "cel_error"
	case strings.Contains(text, "exceeded"), strings.Contains(text, "exceeds"), strings.Contains(text, " above "),
		strings.Contains(text, "outside process bounds"):
		return "limit_exceeded"
	default:
		return "invalid_output"
	}
}

// transitionEntry maps an event kind to the OBS-9 entry label.
func transitionEntry(kind string) string {
	if kind == "waiting" {
		return "wait"
	}
	return kind
}

// runAttempt performs one CAS attempt and returns the transition outcome
// label of the attempt (committed, failed, declined, or empty when no
// transition was evaluated) beside the usual error.
func (e *Engine) runAttempt(ctx context.Context, event Event, started time.Time) (string, error) {
	record, err := e.loadForPID(ctx, event.PID, event.Key)
	if err != nil {
		return "", err
	}
	if record == nil && event.Key == "" && e.def.Record != nil && frameNamesProcessOnly(event.Kind) {
		// A result, waiting or timer frame carries no root key, so the record
		// is located by the prefix listing of loadForPID. That listing is
		// served by a KV watcher whose initial replay can end early while
		// other writers commit (observed as "result dropped: no_process" on a
		// record committed milliseconds earlier, F-285): re-list once before
		// the absence concludes, so a live record is never dropped by a
		// partial read. A genuinely absent record stays absent and is dropped
		// as before.
		select {
		case <-ctx.Done():
			return "", context.Cause(ctx)
		case <-time.After(ConflictRetryDelay()):
		}
		record, err = e.loadForPID(ctx, event.PID, event.Key)
		if err != nil {
			return "", err
		}
	}
	// Pending effects from a crashed earlier delivery are always flushed before
	// this delivery is classified or evaluated.
	if record != nil && len(record.Pending) != 0 {
		if err := e.flushPending(ctx, record, record.Pending); err != nil {
			return "", err
		}
		record, err = e.loadAt(ctx, record.location)
		if err != nil {
			return "", err
		}
		if record == nil {
			return "", store.ErrRevision
		}
	}
	base := record
	next, action, applyErr := e.applyEvent(ctx, base, event)
	if next != nil && next.groupAction != nil {
		action = *next.groupAction
	}
	if applyErr != nil && !isTransitionError(applyErr) {
		return "", applyErr
	}
	failedClass := ""
	if isTransitionError(applyErr) {
		failedClass = transitionErrorClass(applyErr)
		next, action, err = e.failureRecord(base, event, applyErr)
		if err != nil {
			return "", err
		}
	}
	if next != nil {
		if _, err := e.encodeRecord(next); isTransitionError(err) {
			failedClass = transitionErrorClass(err)
			next, action, err = e.failureRecord(base, event, withGroupFinish(err, next))
			if err != nil {
				return "", err
			}
		}
		if err := e.saveRecord(ctx, next); err != nil {
			if isTransitionError(err) {
				failedClass = transitionErrorClass(err)
				next, action, err = e.failureRecord(base, event, withGroupFinish(err, next))
				if err != nil {
					return "", err
				}
				if err := e.saveRecord(ctx, next); err != nil {
					return "", err
				}
			} else {
				return "", err
			}
		}
		outcome := "committed"
		if failedClass != "" {
			outcome = "failed"
			e.metrics.TransitionError(e.def.Name, failedClass)
		}
		e.metrics.Transition(e.def.Name, transitionEntry(event.Kind), outcome, time.Since(started))
		if action.finished {
			// The committed final transition is the final event of the hook path
			// of the event that caused it (OBS-9, D-24).
			e.metrics.HookFinal(headerValue(event.Headers, hookSourceHeader), e.def.Name, headerValue(event.Headers, hookAtHeader), time.Now())
		}
		if action.outcome != "" {
			e.metrics.DomainOutcome(e.def.Name, DomainOutcome{Outcome: action.outcome, Note: action.note, Data: next.Data, Event: eventDataMap(event.Data)})
		}
		for _, rejection := range next.pendingRejections {
			e.metrics.TargetCheckRejected(e.def.Name, "run", rejection)
		}
		for _, entry := range action.logs {
			e.emitLog(ctx, entry)
		}
		for _, entry := range next.pendingLogs {
			e.emitLog(ctx, entry)
		}
		if action.group != nil {
			e.metrics.GroupOutcome(e.def.Name, action.group.Kind, action.group.Outcome)
		}
		if len(next.Pending) != 0 {
			if err := e.flushPending(ctx, next, next.Pending); err != nil {
				if contextErr := context.Cause(ctx); contextErr != nil {
					return outcome, contextErr
				}
				return outcome, &postCommitError{err: err}
			}
		}
		for _, publication := range action.direct {
			if len(publication.Headers) == 0 {
				publication.Headers = e.traceHeaders(ctx, nil)
			}
			if err := e.publisher.Publish(ctx, publication); err != nil {
				return outcome, err
			}
		}
		return outcome, nil
	}
	for _, publication := range action.direct {
		if len(publication.Headers) == 0 {
			publication.Headers = e.traceHeaders(ctx, nil)
		}
		if err := e.publisher.Publish(ctx, publication); err != nil {
			return "", err
		}
	}
	if action.declined != "" {
		e.metrics.Transition(e.def.Name, transitionEntry(event.Kind), "declined", time.Since(started))
		e.metrics.DomainOutcome(e.def.Name, DomainOutcome{Decline: action.declined, Event: eventDataMap(event.Data)})
	}
	for _, entry := range action.logs {
		e.emitLog(ctx, entry)
	}
	if action.declined != "" {
		return "declined", nil
	}
	return "", nil
}

// emitLog writes one transition log record under the handling context, so a
// trace-aware handler adds the active span's trace_id and span_id (OBS-7).
func (e *Engine) emitLog(ctx context.Context, entry logEntry) {
	switch entry.level {
	case "error":
		e.logger.ErrorContext(ctx, entry.msg, entry.args...)
	case "warn":
		e.logger.WarnContext(ctx, entry.msg, entry.args...)
	case "debug":
		e.logger.DebugContext(ctx, entry.msg, entry.args...)
	default:
		e.logger.InfoContext(ctx, entry.msg, entry.args...)
	}
}

func (e *Engine) decodeDelivery(d Delivery) (Event, error) {
	if d.Type != "" && d.Type != e.def.Name {
		return Event{}, fmt.Errorf("%w: delivery type %s for %s", ErrNotProcessEvent, d.Type, e.def.Name)
	}
	object, err := decodeObject(d.Data)
	if err != nil {
		return Event{}, fmt.Errorf("effectrt: decode event on %s: %w", d.Subject, err)
	}
	event := Event{ID: d.MsgID, Subject: d.Subject, Seq: d.Seq, Data: object, At: d.StreamTime, Headers: cloneHeaders(d.Headers)}
	if event.ID == "" {
		event.ID = fmt.Sprintf("seq:%d", d.Seq)
	}
	if event.At.IsZero() {
		event.At = e.clock()
	}
	if created, ok := parseTime(object["created_at"]); ok {
		event.At = created
	}
	// SCH-9: the scheduler's recurring timer payload is routed after
	// classification, because the decision needs the live root state. Every
	// other delivery on aegis.timer.<type> keeps the trigger-first order a
	// declaring type relies on.
	if recurringDelivery(object) {
		event.Recurring = true
		event.Kind = "timer"
		event.TimerName, _ = object["name"].(string)
		event.Key, _ = object["key"].(string)
		if due, ok := parseTime(object["due"]); ok {
			event.At = due
		}
		return event, nil
	}
	if trigger, kind, ok := e.triggerFor(d.Subject); ok {
		event.Kind = kind
		if trigger.Keys != "" {
			return event, nil
		}
		var err error
		event.Key, err = e.evaluateKey(trigger, event)
		if err != nil {
			return Event{}, err
		}
		event.PID = ProcessID(e.def.Name, event.Key)
		return event, nil
	}
	switch {
	case e.def.Callable && d.Subject == "aegis.cmd.proc."+e.def.Name:
		cmd, err := decodeCommand(object)
		if err != nil {
			return Event{}, err
		}
		event.Kind, event.Command, event.Data = "start", &cmd, object
		if issued, ok := parseTime(cmd.IssuedAt); ok {
			event.At = issued
		}
		event.Key = cmd.Key
		if e.def.Keyed {
			event.PID = KeyedModuleID(e.def.Name, cmd.Key)
		} else {
			event.PID = ModuleID(cmd.CmdID)
		}
		return event, nil
	case d.Subject == "aegis.res."+e.def.Name:
		result, err := decodeResult(object)
		if err != nil {
			return Event{}, err
		}
		event.Kind, event.Result, event.Data = "result", &result, object
		event.PID, event.Slot = result.Caller.PID, result.Caller.Slot
		if finished, ok := parseTime(result.FinishedAt); ok {
			event.At = finished
		}
		return event, nil
	case d.Subject == "aegis.wait."+e.def.Name:
		waiting, err := decodeWaiting(object)
		if err != nil {
			return Event{}, err
		}
		event.Kind, event.Waiting, event.Data = "waiting", waiting, object
		caller, _ := waiting["caller"].(map[string]any)
		event.PID, _ = caller["pid"].(string)
		event.Slot, _ = caller["slot"].(string)
		if at, ok := parseTime(waiting["at"]); ok {
			event.At = at
		}
		return event, nil
	case d.Subject == "aegis.timer."+e.def.Name:
		name, _ := object["name"].(string)
		pid, _ := object["pid"].(string)
		gen, _ := asInt(object["gen"])
		event.Kind, event.TimerName, event.PID, event.Gen = "timer", name, pid, int(gen)
		if due, ok := parseTime(object["due"]); ok {
			event.At = due
		}
		return event, nil
	case e.def.Callable && d.Subject == "aegis.sig."+e.def.Name:
		op, _ := object["op"].(string)
		pid, _ := object["pid"].(string)
		if op == "cancel" && pid != "" {
			event.Kind, event.PID = "cancel", pid
			return event, nil
		}
	}
	return Event{}, fmt.Errorf("%w: %s", ErrNotProcessEvent, d.Subject)
}

func (e *Engine) triggerFor(subject string) (Trigger, string, bool) {
	for _, trigger := range e.def.Start {
		if trigger.Subject == subject {
			return trigger, "start", true
		}
	}
	for _, trigger := range e.def.Signals {
		if trigger.Subject == subject {
			return trigger, "signal", true
		}
	}
	return Trigger{}, "", false
}

func (e *Engine) evaluateKey(trigger Trigger, event Event) (string, error) {
	value, err := e.evaluateTrigger(trigger, event)
	if err != nil {
		return "", err
	}
	key, ok := value.AsString()
	if !ok || key == "" {
		return "", fmt.Errorf("effectrt: key expression on %s did not produce a non-empty string", trigger.Subject)
	}
	return key, nil
}

func (e *Engine) evaluateKeys(trigger Trigger, event Event) ([]string, error) {
	value, err := e.evaluateTrigger(trigger, event)
	if err != nil {
		return nil, err
	}
	items, ok := value.AsList()
	if !ok {
		return nil, fmt.Errorf("effectrt: keys expression on %s did not produce a list", trigger.Subject)
	}
	keys := make([]string, 0, len(items))
	seen := make(map[string]bool, len(items))
	for index, item := range items {
		key, ok := item.AsString()
		if !ok {
			return nil, fmt.Errorf("effectrt: keys expression on %s produced a non-string element at %d", trigger.Subject, index)
		}
		if key == "" || seen[key] {
			continue
		}
		seen[key] = true
		keys = append(keys, key)
	}
	return keys, nil
}

func (e *Engine) evaluateTrigger(trigger Trigger, event Event) (celenv.Value, error) {
	if trigger.program == nil {
		return celenv.Value{}, fmt.Errorf("effectrt: uncompiled key for %s", trigger.Subject)
	}
	vars, err := celVars(map[string]any{
		"state": e.def.Initial, "data": event.Data, "event": eventCEL(event),
		"slot": nil, "result": nil, "slots": map[string]any{}, "start_at": event.At,
		"settings": e.def.Settings, "settings_revision": e.def.SettingsRevision,
	})
	if err != nil {
		return celenv.Value{}, err
	}
	value, err := trigger.program.Eval(vars)
	if err != nil {
		return celenv.Value{}, fmt.Errorf("effectrt: key expression on %s: %w", trigger.Subject, err)
	}
	return value, nil
}

func eventCEL(event Event) map[string]any {
	return map[string]any{
		"kind": event.Kind, "id": event.ID, "subject": event.Subject, "seq": int64(event.Seq),
		"at": event.At, "data": event.Data, "restarted": event.Restarted,
		"slot": event.Slot, "waiting": event.Waiting, "name": event.TimerName,
		"gen": event.Gen,
	}
}

func decodeCommand(object map[string]any) (Command, error) {
	// Args is validated as a module input after the rest of the envelope has
	// decoded. Removing it here lets a missing or non-object value reach the
	// terminal invalid/args_schema path instead of becoming a delivery error.
	wire := cloneMap(object)
	delete(wire, "args")
	b, err := json.Marshal(wire)
	if err != nil {
		return Command{}, err
	}
	var cmd Command
	if err := json.Unmarshal(b, &cmd); err != nil {
		return Command{}, fmt.Errorf("effectrt: invalid command: %w", err)
	}
	if cmd.V != 1 || cmd.Kind != "command" || cmd.CmdID == "" || cmd.Corr == "" || cmd.Caller.Type == "" || cmd.Caller.PID == "" || cmd.Caller.Slot == "" {
		return Command{}, errors.New("effectrt: incomplete command envelope")
	}
	if args, ok := object["args"].(map[string]any); ok {
		cmd.Args = normalizeNumbers(args).(map[string]any)
	}
	return cmd, nil
}

func decodeResult(object map[string]any) (Result, error) {
	b, err := json.Marshal(object)
	if err != nil {
		return Result{}, err
	}
	var result Result
	if err := json.Unmarshal(b, &result); err != nil {
		return Result{}, fmt.Errorf("effectrt: invalid result: %w", err)
	}
	if result.V != 1 || result.Kind != "result" || result.CmdID == "" || result.Caller.PID == "" || result.Caller.Slot == "" || !validResultStatus(result.Status) {
		return Result{}, errors.New("effectrt: incomplete result envelope")
	}
	result.Output, _ = normalizeNumbers(result.Output).(map[string]any)
	return result, nil
}

func decodeWaiting(object map[string]any) (map[string]any, error) {
	if _, ok := object["caller"].(map[string]any); !ok {
		return nil, errors.New("effectrt: waiting caller is absent")
	}
	seq, ok := asInt(object["seq"])
	if !ok || seq <= 0 || object["cmd_id"] == "" || object["corr"] == "" {
		return nil, errors.New("effectrt: invalid waiting frame")
	}
	return object, nil
}
