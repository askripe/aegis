package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/celenv"
	effectscheduler "github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

func (e *Engine) applyEvent(ctx context.Context, base *Record, event Event) (*Record, applyResult, error) {
	var action applyResult
	if e.def.Keyed && event.Kind == "start" && event.Command != nil {
		if rejection := e.validateKeyedCommand(*event.Command); rejection != nil {
			result := e.resultForCommand(*event.Command, "failed", nil, rejection, event.At)
			action.direct = []Publication{resultPublication(result, event.Command.CmdID)}
			action.drop = true
			return nil, action, nil
		}
	}
	if event.PID == "" && event.Key != "" {
		event.PID = ProcessID(e.def.Name, event.Key)
	}
	if base == nil {
		switch event.Kind {
		case "start":
			return e.startAbsent(ctx, event)
		case "cancel":
			if !e.def.Callable {
				action.logs = []logEntry{{level: "warn", msg: "event dropped", args: []any{"type", e.def.Name, "pid", event.PID, "reason", "no_process"}}}
				action.drop = true
				return nil, action, nil
			}
			location, err := e.locationFor(event.Key, event.PID)
			if err != nil {
				return nil, action, err
			}
			r := e.newRecord(event, location)
			r.Status, r.State = "cancelled", e.def.Initial
			if e.def.Keyed {
				data, _ := event.Data.(map[string]any)
				cmdID, _ := data["cmd_id"].(string)
				if cmdID == "" {
					return e.dropEvent(event, "invalid_cancel")
				}
				// A keyed cancellation tombstones only its caller. The zero-version
				// answered entry is completed from the invocation if that caller's
				// start arrives later; another caller may start the shared instance.
				r.Answered = []Answered{{CmdID: cmdID, Result: Result{CmdID: cmdID, Status: "cancelled", FinishedAt: formatTime(event.At)}}}
			}
			return r, action, nil
		default:
			reason := "no_process"
			logName := "event dropped"
			if event.Kind == "result" {
				logName = "result dropped"
			} else if event.Kind == "waiting" {
				logName = "wait dropped"
			}
			action.logs = []logEntry{{level: dropLevel(event.Kind), msg: logName, args: dropArgs(e.def.Name, event, reason)}}
			action.drop = true
			return nil, action, nil
		}
	}
	if base.Status == "starting" {
		if event.Kind == "start" && event.Command != nil && base.Invocation != nil && base.Invocation.CmdID == event.Command.CmdID {
			event.RecordRevision = base.revision
			return e.evaluateReservedStart(base, event)
		}
		// A different caller waits for the incarnation's first CAS result rather
		// than evaluating against a partially initialized aggregate.
		return nil, action, store.ErrRevision
	}
	if (event.Kind == "start" || event.Kind == "signal") && containsString(base.EventIDs, event.ID) {
		action.drop = true
		return nil, action, nil
	}
	if isTerminalRecord(base) {
		if event.Kind == "start" {
			return e.startTerminal(ctx, base, event)
		}
		reason := "terminal_process"
		logName := "event dropped"
		if event.Kind == "result" {
			logName = "result dropped"
		} else if event.Kind == "waiting" {
			logName = "wait dropped"
		}
		action.logs = []logEntry{{level: dropLevel(event.Kind), msg: logName, args: dropArgs(e.def.Name, event, reason)}}
		action.drop = true
		return nil, action, nil
	}

	switch event.Kind {
	case "start":
		if e.def.Keyed && event.Command != nil {
			if _, exists := base.Callers[event.Command.CmdID]; exists {
				return e.dropEvent(event, "already_started")
			}
			for _, answered := range base.Answered {
				if answered.CmdID == event.Command.CmdID {
					result := e.resultForAnswered(answered, *event.Command, base.StartAt)
					action.direct = []Publication{resultPublication(result, answered.CmdID)}
					action.drop = true
					return nil, action, nil
				}
			}
		} else if e.def.Callable {
			return e.dropEvent(event, "already_started")
		}
		isSignal := false
		if !e.def.Callable {
			for _, trigger := range e.def.Signals {
				if trigger.Subject == event.Subject {
					isSignal = true
					break
				}
			}
			if !isSignal {
				return e.dropEvent(event, "already_started")
			}
			event.Kind = "signal"
		}
	case "cancel":
		if e.def.Keyed {
			return e.cancelKeyedCaller(base, event)
		}
		next, err := cloneRecord(base)
		if err != nil {
			return nil, action, err
		}
		next.Status, next.Class = "cancelled", "cancelled"
		next.Result = map[string]any{"status": "cancelled", "error": map[string]any{"class": "precondition", "code": "cancelled"}}
		next.Transitions++
		if err := e.cancelAll(next, event); err != nil {
			return nil, action, err
		}
		if err := e.answerOrdinaryModule(next, event); err != nil {
			return nil, action, err
		}
		e.sealPending(next)
		action.finished = true
		action.logs = append(action.logs, logEntry{level: "info", msg: "process finished", args: []any{"type", e.def.Name, "pid", next.PID, "state", next.State, "reason", "cancelled"}})
		return next, action, nil
	case "result":
		slot, reason := matchSlot(base, event.Slot, event.Result.CmdID, event.Result.Corr, event.Result.Caller.Gen)
		if reason != "" {
			action.logs = []logEntry{{level: "warn", msg: "result dropped", args: dropArgs(e.def.Name, event, reason)}}
			action.drop = true
			return nil, action, nil
		}
		next, err := cloneRecord(base)
		if err != nil {
			return nil, action, err
		}
		if err := e.completeSlot(next, event.Slot, event.Result); err != nil {
			return nil, action, err
		}
		if handled, next, action, err := e.applyGroupWriteResult(next, event, action); handled {
			return next, action, err
		}
		_ = slot
		return e.evaluateTransition(next, event, true)
	case "waiting":
		return e.applyWaiting(base, event)
	case "timer":
		return e.applyTimer(base, event)
	case "signal":
		if handled, next, action, err := e.applyGroupAnswer(base, event, action); handled {
			return next, action, err
		}
	case "call", "call_cancelled":
		// Keyed commands/cancellations reach the ordinary CEL path below.
	}

	if event.Kind == "start" && event.Command != nil && e.def.Keyed {
		event.Kind = "call"
	}
	next, err := cloneRecord(base)
	if err != nil {
		return nil, action, err
	}
	if event.Kind == "call" && event.Command != nil {
		if next.Callers == nil {
			next.Callers = map[string]Command{}
		}
		next.Callers[event.Command.CmdID] = *event.Command
	}
	return e.evaluateTransition(next, event, true)
}

func (e *Engine) startAbsent(ctx context.Context, event Event) (*Record, applyResult, error) {
	var action applyResult
	location, err := e.locationFor(event.Key, event.PID)
	if err != nil {
		return nil, action, err
	}
	if event.Command != nil && event.Command.Caller.Depth > 4 {
		if e.def.Keyed {
			result := e.resultForCommand(*event.Command, "failed", nil, &Error{Class: "invalid", Code: "depth_exceeded"}, event.At)
			action.direct = []Publication{resultPublication(result, event.Command.CmdID)}
			action.drop = true
			return nil, action, nil
		}
		r := e.newRecord(event, location)
		r.Status, r.Class = "failed", "invalid"
		r.Result = map[string]any{"status": "failed", "error": map[string]any{"class": "invalid", "code": "depth_exceeded"}}
		r.Transitions = 0
		if err := e.answerOrdinaryModule(r, event); err != nil {
			return nil, action, err
		}
		e.sealPending(r)
		return r, action, nil
	}
	r := e.newRecord(event, location)
	if event.Command != nil && event.Command.Key != "" && !e.def.Keyed {
		result := e.resultForCommand(*event.Command, "failed", nil, &Error{Class: "invalid", Code: "args_schema"}, event.At)
		action.direct = []Publication{resultPublication(result, event.Command.CmdID)}
		action.drop = true
		return nil, action, nil
	}
	if event.Command != nil && (event.Command.Args == nil || e.def.ArgsValidator != nil) {
		invalid := event.Command.Args == nil
		if !invalid && e.def.ArgsValidator != nil {
			invalid = e.def.ArgsValidator.Validate(event.Command.Args) != nil
		}
		if invalid {
			if e.def.Keyed {
				result := e.resultForCommand(*event.Command, "failed", nil, &Error{Class: "invalid", Code: "args_schema", Message: "arguments rejected"}, event.At)
				action.direct = []Publication{resultPublication(result, event.Command.CmdID)}
				action.drop = true
				return nil, action, nil
			}
			r.Status, r.Class = "failed", "invalid"
			r.Result = map[string]any{"status": "failed", "error": map[string]any{"class": "invalid", "code": "args_schema"}}
			if err := e.answerOrdinaryModule(r, event); err != nil {
				return nil, action, err
			}
			e.sealPending(r)
			return r, action, nil
		}
	}
	if e.def.Keyed && event.Command != nil && e.revisionStartRequired() {
		return e.reserveKeyedIncarnation(ctx, event, location)
	}
	if !e.def.Lifetime.Open {
		if err := e.armLifetime(r, event); err != nil {
			return nil, action, err
		}
	}
	next, action, err := e.evaluateTransition(r, event, false)
	if err != nil || next == nil {
		return next, action, err
	}
	action.started = true
	action.logs = append([]logEntry{{level: "info", msg: "process started", args: startedArgs(e.def.Name, next, event)}}, action.logs...)
	return next, action, nil
}

func (e *Engine) revisionStartRequired() bool {
	program := e.programFor(e.def.Initial, "start")
	return program != nil && strings.Contains(program.Source(), "_record_revision")
}

// reserveKeyedIncarnation obtains the globally unique creation revision before
// evaluating a transition whose external identity depends on it. The internal
// starting record is never evaluated by another caller; its creator resumes it
// after a crash by presenting the same invoking command.
func (e *Engine) reserveKeyedIncarnation(ctx context.Context, event Event, location recordLocation) (*Record, applyResult, error) {
	var action applyResult
	record := e.newRecord(event, location)
	record.Status = "starting"
	if err := e.saveRecord(ctx, record); err != nil {
		return nil, action, err
	}
	event.RecordRevision = record.revision
	return e.evaluateReservedStart(record, event)
}

func (e *Engine) evaluateReservedStart(base *Record, event Event) (*Record, applyResult, error) {
	var action applyResult
	event = withRecordRevision(event, base.revision)
	record, err := cloneRecord(base)
	if err != nil {
		return nil, action, err
	}
	record.Status = "running"
	if !e.def.Lifetime.Open {
		if err := e.armLifetime(record, event); err != nil {
			return nil, action, err
		}
	}
	next, action, err := e.evaluateTransition(record, event, false)
	if isTransitionError(err) {
		return e.failureRecord(base, event, err)
	}
	if err != nil {
		return nil, action, err
	}
	if next == nil && action.drop {
		bucket, bucketErr := e.bucket(base.location)
		if bucketErr != nil {
			return nil, action, bucketErr
		}
		if deleteErr := bucket.Delete(context.Background(), base.location.key, base.revision); deleteErr != nil {
			return nil, action, deleteErr
		}
		return nil, action, nil
	}
	action.started = true
	action.logs = append([]logEntry{{level: "info", msg: "process started", args: startedArgs(e.def.Name, next, event)}}, action.logs...)
	return next, action, nil
}

func withRecordRevision(event Event, revision uint64) Event {
	event.RecordRevision = revision
	if object, ok := event.Data.(map[string]any); ok {
		copyOfObject := cloneMap(object)
		copyOfObject["_record_revision"] = revision
		event.Data = copyOfObject
	}
	return event
}

func (e *Engine) startTerminal(ctx context.Context, base *Record, event Event) (*Record, applyResult, error) {
	var action applyResult
	if base.Status == "cancelled" && event.Command != nil && !e.def.Keyed {
		result := e.resultForCommand(*event.Command, "cancelled", nil, &Error{Class: "precondition", Code: "cancelled"}, base.StartAt)
		action.direct = []Publication{resultPublication(result, event.Command.CmdID)}
		action.drop = true
		return nil, action, nil
	}
	if event.Command != nil {
		for _, answered := range base.Answered {
			if answered.CmdID == event.Command.CmdID {
				result := e.resultForAnswered(answered, *event.Command, base.StartAt)
				action.direct = []Publication{resultPublication(result, answered.CmdID)}
				action.drop = true
				return nil, action, nil
			}
		}
		if !e.def.Keyed && base.TerminalResult != nil {
			action.direct = []Publication{resultPublication(*base.TerminalResult, base.TerminalResult.CmdID)}
			action.drop = true
			return nil, action, nil
		}
	}
	if e.def.Keyed && event.Command != nil {
		fresh := restartRecord(base, event, base.location, false)
		fresh.State = e.def.Initial
		fresh.EventIDs = []string{}
		fresh.Slots = map[string]*Slot{}
		fresh.Timers = map[string]*Timer{}
		fresh.Foreign = map[string]json.RawMessage{}
		fresh.Answered = append([]Answered(nil), base.Answered...)
		if e.revisionStartRequired() {
			fresh.Status = "starting"
			// AGG-5: a first incarnation is reserved by a create-only write; a new
			// incarnation on top of a terminal record of the same key is reserved by
			// this revision-conditioned update of that key. Both writes return a KV
			// revision that is unique in the bucket and strictly increasing for the
			// key, so two incarnations never share inc (finding F-35).
			if err := e.saveRecord(ctx, fresh); err != nil {
				return nil, action, err
			}
			event.RecordRevision = fresh.revision
			return e.evaluateReservedStart(fresh, event)
		}
		if !e.def.Lifetime.Open {
			if err := e.armLifetime(fresh, event); err != nil {
				return nil, action, err
			}
		}
		return e.evaluateTransition(fresh, event, true)
	}
	if !e.def.Callable && e.def.Lifetime.Open && (base.Status == "expired" || (base.Status == "closed" && e.def.Record != nil)) {
		fresh := restartRecord(base, event, base.location, e.def.Record != nil)
		fresh.State = e.def.Initial
		event.Restarted = true
		// An open-lifetime record arms no lifetime timer (EFR-21).
		next, action, err := e.evaluateTransition(fresh, event, true)
		if err == nil && next != nil {
			action.logs = append([]logEntry{{level: "info", msg: "process started", args: []any{"type", e.def.Name, "pid", next.PID, "state", next.State, "reason", "restarted"}}}, action.logs...)
		}
		return next, action, err
	}
	return e.dropEvent(event, "terminal_process")
}

func (e *Engine) resultForAnswered(answered Answered, command Command, fallback time.Time) Result {
	if answered.Result.V == 0 && answered.Result.Status == "cancelled" {
		at := fallback
		if parsed, ok := parseTime(answered.Result.FinishedAt); ok {
			at = parsed
		}
		return e.resultForCommand(command, "cancelled", nil, &Error{Class: "precondition", Code: "cancelled"}, at)
	}
	return answered.Result
}

func (e *Engine) validateKeyedCommand(command Command) *Error {
	if command.Caller.Depth > 4 {
		return &Error{Class: "invalid", Code: "depth_exceeded"}
	}
	if command.Args == nil {
		return &Error{Class: "invalid", Code: "args_schema", Message: "arguments rejected"}
	}
	if !keyedKeyRE.MatchString(command.Key) {
		return &Error{Class: "invalid", Code: "args_schema", Message: "a valid key is required"}
	}
	if e.def.ArgsValidator != nil {
		if err := e.def.ArgsValidator.Validate(command.Args); err != nil {
			return &Error{Class: "invalid", Code: "args_schema", Message: "arguments rejected"}
		}
	}
	return nil
}

func (e *Engine) dropEvent(event Event, reason string) (*Record, applyResult, error) {
	name := "event dropped"
	if event.Kind == "result" {
		name = "result dropped"
	} else if event.Kind == "waiting" {
		name = "wait dropped"
	}
	return nil, applyResult{drop: true, logs: []logEntry{{level: dropLevel(event.Kind), msg: name, args: dropArgs(e.def.Name, event, reason)}}}, nil
}

func dropLevel(kind string) string {
	if kind == "waiting" {
		return "debug"
	}
	return "warn"
}

func dropArgs(processType string, event Event, reason string) []any {
	args := []any{"type", processType, "pid", event.PID, "reason", reason}
	if event.Slot != "" {
		args = append(args, "slot", event.Slot)
	}
	if event.Result != nil {
		args = append(args, "gen", event.Result.Caller.Gen, "cmd_id", event.Result.CmdID)
	} else if event.Gen != 0 {
		args = append(args, "gen", event.Gen)
	}
	return args
}

// startedArgs are the EFR-20 fields of `process started`; a module start
// also names the command that started it.
func startedArgs(processType string, record *Record, event Event) []any {
	args := []any{"type", processType, "pid", record.PID, "state", record.State}
	if event.Command != nil {
		args = append(args, "cmd_id", event.Command.CmdID)
	}
	return args
}

// transitionEventArgs are the EFR-20 command identity fields of `process
// transition`: a result names its slot, generation and command, while a module
// command names only its command, never the caller's slot or generation. A
// slot expiry reaches here as the synthetic expired result of its slot
// (applyTimer), so it names the slot, the timer's generation and the slot's
// command too. A waiting signal names the caller slot it arrived for and the
// generation and command of its frame (F-1079).
func transitionEventArgs(event Event) []any {
	switch {
	case event.Result != nil:
		return []any{"slot", event.Slot, "gen", event.Result.Caller.Gen, "cmd_id", event.Result.CmdID}
	case event.Command != nil:
		return []any{"cmd_id", event.Command.CmdID}
	case event.Kind == "waiting":
		args := []any{"slot", event.Slot}
		frame, _ := event.Data.(map[string]any)
		caller, _ := frame["caller"].(map[string]any)
		if gen, ok := asInt(caller["gen"]); ok {
			args = append(args, "gen", int(gen))
		}
		if cmdID, _ := frame["cmd_id"].(string); cmdID != "" {
			args = append(args, "cmd_id", cmdID)
		}
		return args
	}
	return nil
}

func matchSlot(record *Record, name, cmdID, corr string, gen int) (*Slot, string) {
	slot, exists := record.Slots[name]
	if !exists {
		return nil, "unknown_slot"
	}
	if slot.Gen != gen {
		return slot, "stale_generation"
	}
	if slot.Status != "armed" {
		return slot, "not_armed"
	}
	if slot.CmdID != cmdID || slot.Corr != corr {
		return slot, "id_mismatch"
	}
	return slot, ""
}

func (e *Engine) evaluateTransition(record *Record, event Event, existing bool) (*Record, applyResult, error) {
	var action applyResult
	if !e.def.Lifetime.Open && record.Transitions >= uint64(e.def.MaxTransitions) {
		return nil, action, transitionError("max_transitions %d exceeded", e.def.MaxTransitions)
	}
	program := e.programFor(record.State, event.Kind)
	if event.Kind == "waiting" && e.def.onWaitingProgram != nil {
		program = e.def.onWaitingProgram
	}
	if program == nil {
		return nil, action, transitionError("no %s transition for state %s", event.Kind, record.State)
	}
	var resultInput any
	if event.Result != nil {
		b, _ := json.Marshal(event.Result)
		var decoded any
		dec := json.NewDecoder(strings.NewReader(string(b)))
		dec.UseNumber()
		_ = dec.Decode(&decoded)
		resultInput = normalizeNumbers(decoded)
	}
	params := record.Params
	invocation := record.Invocation
	if e.def.Keyed {
		// F-854 (E-50, P-67): a keyed module sees the not_after of the command
		// of a start or call event only; on other events it is null, not the
		// deadline of the caller that created the shared instance.
		invocation = nil
	}
	if event.Command != nil {
		params = event.Command.Args
		invocation = event.Command
	}
	var notAfter any
	if invocation != nil {
		if deadline, ok := parseTime(invocation.NotAfter); ok {
			notAfter = deadline
		}
	}
	slotValues, err := slotsForCEL(record.Slots)
	if err != nil {
		return nil, action, transitionError("invalid slot input: %v", err)
	}
	input := map[string]any{
		"state": record.State, "data": record.Data, "event": eventCEL(event),
		"slot": nil, "result": resultInput, "slots": slotValues,
		"start_at": record.StartAt, "settings": e.def.Settings,
		"settings_revision": e.def.SettingsRevision,
	}
	if event.Slot != "" {
		input["slot"] = event.Slot
	}
	if e.def.Callable {
		input["params"] = params
		input[celenv.RootNotAfter] = notAfter
	}
	if len(e.def.Imports) > 0 {
		imports := e.def.ImportValues
		if imports == nil {
			imports = map[string]any{}
		}
		input[celenv.RootImports] = imports
	}
	vars, err := celVars(input)
	if err != nil {
		return nil, action, transitionError("invalid CEL input: %v", err)
	}
	value, err := program.Eval(vars)
	if err != nil {
		return nil, action, transitionError("CEL evaluation failed")
	}
	native, err := nativeCEL(value)
	if err != nil {
		return nil, action, transitionError("output conversion: %v", err)
	}
	out, err := parseTransitionOutput(e.def, native, event, existing)
	if err != nil {
		return nil, action, err
	}
	if out.Declined {
		action.drop = true
		action.declined = out.Decline
		action.logs = []logEntry{{level: "warn", msg: "event dropped", args: []any{"type", e.def.Name, "pid", event.PID, "reason", "declined:" + out.Decline}}}
		// CMD-14: a decline that names an outcome gets the INFO outcome record
		// built from its note map (no record is created by a decline).
		if out.Outcome != "" {
			// CMD-14 and the owner's answer E-37 (F-550): the record carries the
			// outcome member and the bare decline reason (self, not_command, stale);
			// the WARN event dropped keeps the declined:<reason> form of EFR-4.
			args := []any{"type", e.def.Name, "outcome", "declined", "reason", out.Decline}
			for _, key := range []string{"source", "key", "verb", "author", "ticket", "comment_id"} {
				if value, present := out.DeclineNote[key]; present {
					args = appendOutcomeValue(args, key, value)
				}
			}
			action.logs = append(action.logs, logEntry{level: "info", msg: out.Outcome, args: args})
		}
		return nil, action, nil
	}
	record.Transitions++
	if out.DataPresent {
		record.Data = cloneMap(out.Data)
	}
	record.State = out.State
	if out.Result != nil {
		record.Result = cloneMap(out.Result)
	}
	commitAt := e.commitTime(event)
	for _, slotName := range out.Cancel {
		if err := e.cancelSlot(record, slotName, "cancelled", event); err != nil {
			return nil, action, err
		}
	}
	for _, timerName := range out.CancelTimers {
		if err := e.cancelDomainTimer(record, timerName); err != nil {
			return nil, action, err
		}
	}
	for _, call := range out.Calls {
		if err := e.armCall(context.Background(), record, call, event, commitAt); err != nil {
			return nil, action, err
		}
	}
	for _, timer := range out.Timers {
		// SCH-5: due = commit + after, bounded by max_lifetime, or by the six-day
		// open delay and one-second floor the scheduler declares.
		max := e.def.MaxLifetime
		if e.def.Lifetime.Open {
			max = effectscheduler.MaximumOpenDelay
		}
		if timer.After < effectscheduler.MinimumDomainDelay || timer.After > max {
			return nil, action, transitionError("timer %s after %s outside process bounds", timer.Name, timer.After)
		}
		if err := e.armDomainTimer(record, timer, commitAt, event.Headers); err != nil {
			return nil, action, err
		}
	}
	// EFR-21 re-arms sys:idle with every committed start or signal; for a keyed
	// module (EFR-27) every new call is the new item of AGG-9 as amended by
	// P-42, so the backstop counts six days from the last call.
	if e.def.Lifetime.Open && e.def.Lifetime.IdleTimeout != nil && (event.Kind == "start" || event.Kind == "signal" || (event.Kind == "call" && e.def.Keyed)) {
		if err := e.armSystemTimer(record, "sys:idle", commitAt.Add(*e.def.Lifetime.IdleTimeout), event.Headers); err != nil {
			return nil, action, err
		}
	}
	for _, put := range out.Puts {
		record.Pending = append(record.Pending, PendingItem{Kind: "put", Put: &put})
	}
	for _, compact := range out.Compacts {
		record.Pending = append(record.Pending, PendingItem{Kind: "compact", Compact: &compact})
	}
	for _, publication := range out.Publications {
		record.Pending = append(record.Pending, PendingItem{Kind: "publish", Subject: publication.Subject, MsgID: publication.MsgID, Data: publication.Data, Headers: cloneHeaders(event.Headers)})
	}
	if out.Wait {
		if err := e.forwardWaiting(record, event); err != nil {
			return nil, action, err
		}
	}
	if len(out.Replies) != 0 {
		if err := e.applyReplies(record, out.Replies, commitAt, event.Headers); err != nil {
			return nil, action, err
		}
	}
	if out.Group != nil {
		if err := e.startGroup(context.Background(), record, out.Group, event, commitAt); err != nil {
			return nil, action, err
		}
	}
	if e.def.Lifetime.Open && event.Kind == "signal" && containsString(e.def.Lifetime.CloseOn, event.Subject) {
		record.Status = "closed"
	}
	if e.def.Terminal(record.State) && record.Status == "running" {
		setTerminalStatus(record)
	}
	if isTerminalRecord(record) {
		if e.def.OutputValidator != nil && record.Result != nil {
			output, _ := record.Result["output"]
			if err := e.def.OutputValidator.Validate(output); err != nil {
				return nil, action, transitionError("output schema: %v", err)
			}
		}
		if e.def.Callable && !e.def.Keyed {
			if reason := moduleResultShapeError(record.Result, moduleResultStatus(record.Result, record.Status), false); reason != "" {
				return nil, action, transitionError("invalid module result: %s", reason)
			}
		}
		if err := e.cancelAll(record, event); err != nil {
			return nil, action, err
		}
		if e.def.Keyed {
			if err := e.closeKeyedCallers(record, commitAt, nil, event.Headers); err != nil {
				return nil, action, err
			}
		} else if err := e.answerOrdinaryModule(record, event); err != nil {
			return nil, action, err
		}
		action.finished = true
	}
	if event.Kind == "start" || event.Kind == "signal" {
		rememberEvent(record, event.ID)
	}
	e.sealPending(record)
	args := append([]any{"type", e.def.Name, "pid", record.PID, "state", record.State}, transitionEventArgs(event)...)
	if out.Note != "" {
		args = append(args, "reason", out.Note)
	}
	action.logs = append(action.logs, logEntry{level: "info", msg: "process transition", args: args})
	action.outcome, action.note = out.Outcome, out.Note
	if out.Outcome != "" {
		action.logs = append(action.logs, e.domainOutcome(record, event, out))
	}
	if action.finished {
		action.logs = append(action.logs, logEntry{level: "info", msg: "process finished", args: []any{"type", e.def.Name, "pid", record.PID, "state", record.State, "reason", record.Status}})
	}
	return record, action, nil
}

func (e *Engine) programFor(state, kind string) *celenv.Program {
	if byKind := e.def.programs[state]; byKind != nil && byKind[kind] != nil {
		return byKind[kind]
	}
	return e.def.programs["*"][kind]
}

func rememberEvent(record *Record, id string) {
	if id == "" || containsString(record.EventIDs, id) {
		return
	}
	record.EventIDs = append(record.EventIDs, id)
	if len(record.EventIDs) > MaxEventIDs {
		record.EventIDs = append([]string(nil), record.EventIDs[len(record.EventIDs)-MaxEventIDs:]...)
	}
}

// moduleResultStatus is the status an ordinary module's caller receives: the
// one its terminal result declares, or the default derived from the record
// status when the result declares none, as the answer path has always done.
func moduleResultStatus(result map[string]any, recordStatus string) string {
	if status, ok := result["status"].(string); ok && status != "" {
		return status
	}
	switch recordStatus {
	case "failed", "expired", "cancelled":
		return recordStatus
	}
	return "ok"
}

func setTerminalStatus(record *Record) {
	status, _ := record.Result["status"].(string)
	switch status {
	case "failed":
		record.Status = "failed"
	case "expired":
		record.Status = "expired"
	case "cancelled":
		record.Status = "cancelled"
	default:
		record.Status = "completed"
	}
	if errorMap, ok := record.Result["error"].(map[string]any); ok {
		record.Class, _ = errorMap["class"].(string)
	}
}

func (e *Engine) failureRecord(base *Record, event Event, cause error) (*Record, applyResult, error) {
	var action applyResult
	var record *Record
	if base == nil {
		location, err := e.locationFor(event.Key, event.PID)
		if err != nil {
			return nil, action, err
		}
		record = e.newRecord(event, location)
	} else {
		var err error
		record, err = cloneRecord(base)
		if err != nil {
			return nil, action, err
		}
	}
	record.Transitions++
	record.Status, record.Class = "failed", "transition_error"
	record.Result = map[string]any{"status": "failed", "error": map[string]any{
		"class": "transition_error", "code": "transition_error", "message": safeMessage(cause),
	}}
	if err := e.cancelAll(record, event); err != nil {
		return nil, action, err
	}
	if e.def.Keyed {
		failure := &Error{Class: "transition_error", Code: "transition_error", Message: safeMessage(cause)}
		if err := e.closeKeyedCallers(record, e.commitTime(event), failure, event.Headers); err != nil {
			return nil, action, err
		}
	} else if err := e.answerOrdinaryModule(record, event); err != nil {
		return nil, action, err
	}
	// A group operation that finished in the failed transition is counted and
	// reported independently of it (EFR-28, EFR-29; F-950, F-951): its halt
	// count and control signals are flushed with the failure record, the
	// stored group keeps its final state, and its line and metric are emitted.
	var finished *groupFinishError
	if errors.As(cause, &finished) && finished.finish != nil {
		record.Pending = append(record.Pending, finished.finish.items...)
		if err := e.storeGroup(record, finished.finish.group); err != nil {
			return nil, action, err
		}
		action.group = finished.finish.group
		action.logs = append(action.logs, finished.finish.log)
	}
	e.sealPending(record)
	e.fitFailureRecord(record)
	action.finished = true
	action.logs = append(action.logs, logEntry{level: "error", msg: "process failed", args: []any{"type", e.def.Name, "pid", record.PID, "state", record.State, "reason", "transition_error"}})
	return record, action, nil
}

func (e *Engine) commitTime(event Event) time.Time {
	t := event.At
	if now := e.clock(); now.After(t) {
		t = now
	}
	// Every wire timestamp has millisecond precision. Normalize c before
	// deriving deadlines so slot.deadline, timer.due and command.not_after are
	// the same instant rather than differing by sub-millisecond truncation.
	return t.UTC().Truncate(time.Millisecond)
}

func resultPublication(result Result, commandID string) Publication {
	data, _ := json.Marshal(result)
	subject := result.ReplyTo
	if subject == "" {
		subject = "aegis.res." + result.Caller.Type
	}
	return Publication{Subject: subject, MsgID: "res:" + commandID, Data: data}
}

func (e *Engine) resultForCommand(cmd Command, status string, output map[string]any, failure *Error, at time.Time) Result {
	return Result{
		V: 1, Kind: "result", CmdID: cmd.CmdID, EffectKey: cmd.EffectKey,
		Corr: cmd.Corr, Target: cmd.Target, Op: cmd.Op, Caller: cmd.Caller,
		Status: status, Output: output, Error: failure, Attempts: 1,
		FinishedAt: formatTime(at), ReplyTo: cmd.ReplyTo,
	}
}

func (e *Engine) answerOrdinaryModule(record *Record, event Event) error {
	if !e.def.Callable || e.def.Keyed || record.Invocation == nil || record.TerminalResult != nil {
		return nil
	}
	status := moduleResultStatus(record.Result, record.Status)
	var output map[string]any
	if raw, ok := record.Result["output"].(map[string]any); ok {
		output = cloneMap(raw)
	} else if status == "ok" {
		output = map[string]any{"outcome": "complete"}
	}
	var failure *Error
	if raw, ok := record.Result["error"].(map[string]any); ok {
		failure = &Error{}
		failure.Class, _ = raw["class"].(string)
		failure.Code, _ = raw["code"].(string)
		failure.Message, _ = raw["message"].(string)
	}
	result := e.resultForCommand(*record.Invocation, status, output, failure, e.commitTime(event))
	if status == "ok" && output != nil {
		if _, exists := output["outcome"]; !exists {
			output["outcome"] = "complete"
		}
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	if len(encoded) > MaxResultBytes {
		result.Output = nil
		result.Status = "failed"
		result.Error = &Error{Class: "limit", Code: "too_large"}
		encoded, _ = json.Marshal(result)
	}
	record.TerminalResult = &result
	record.Pending = append(record.Pending, PendingItem{Kind: "publish", Subject: result.ReplyTo, MsgID: "res:" + result.CmdID, Data: encoded, Headers: cloneHeaders(event.Headers)})
	return nil
}

func (e *Engine) sealPending(record *Record) {
	index := 0
	for i := range record.Pending {
		if record.Pending[i].ID == "" {
			record.Pending[i].ID = fmt.Sprintf("%d.%d", record.Transitions, index)
			index++
		}
	}
}

func (e *Engine) applyTimer(base *Record, event Event) (*Record, applyResult, error) {
	var action applyResult
	if strings.HasPrefix(event.TimerName, "slot:") {
		name := strings.TrimPrefix(event.TimerName, "slot:")
		slot, exists := base.Slots[name]
		if !exists {
			return e.dropEvent(event, "unknown_slot")
		}
		if slot.Gen != event.Gen {
			return e.dropEvent(event, "stale_generation")
		}
		if slot.Status != "armed" {
			return e.dropEvent(event, "not_armed")
		}
		next, err := cloneRecord(base)
		if err != nil {
			return nil, action, err
		}
		if err := e.cancelSlot(next, name, "timed_out", event); err != nil {
			return nil, action, err
		}
		cmdID := next.Slots[name].CmdID
		corr := next.Slots[name].Corr
		event.Slot = name
		event.Kind = "result"
		event.Result = &Result{V: 1, Kind: "result", CmdID: cmdID, Corr: corr,
			Caller: Caller{Type: e.def.Name, PID: next.PID, Slot: name, Gen: event.Gen},
			Status: "expired", Error: &Error{Class: "expired", Code: "expired"}, FinishedAt: formatTime(event.At)}
		if handled, groupNext, groupAction, err := e.applyGroupWriteResult(next, event, action); handled {
			return groupNext, groupAction, err
		}
		return e.evaluateTransition(next, event, true)
	}
	if strings.HasPrefix(event.TimerName, "group:") {
		return e.applyGroupTimer(base, event)
	}
	timer, exists := base.Timers[event.TimerName]
	if !exists || timer.Gen != event.Gen || timer.Status != "pending" {
		return e.dropEvent(event, "stale_timer")
	}
	// A self-rooted timer's firing starts its own root trace (OBS-3): the
	// arming transition's stored headers are never inherited for it.
	if len(event.Headers) == 0 && !e.timerRootsTrace(event.TimerName) {
		event.Headers = cloneHeaders(timer.Headers)
	}
	if event.TimerName == "sys:lifetime" || event.TimerName == "sys:idle" {
		next, err := cloneRecord(base)
		if err != nil {
			return nil, action, err
		}
		next.Timers[event.TimerName].Status = "fired"
		next.Status, next.Class = "expired", "expired"
		if event.TimerName == "sys:lifetime" {
			next.Status = "failed"
		}
		next.Result = map[string]any{"status": "expired", "error": map[string]any{"class": "expired", "code": "expired"}}
		next.Transitions++
		if err := e.cancelAll(next, event); err != nil {
			return nil, action, err
		}
		if e.def.Keyed {
			if err := e.closeKeyedCallers(next, e.commitTime(event), &Error{Class: "expired", Code: "keyed_closed"}, event.Headers); err != nil {
				return nil, action, err
			}
		} else if err := e.answerOrdinaryModule(next, event); err != nil {
			return nil, action, err
		}
		e.sealPending(next)
		action.finished = true
		action.logs = []logEntry{{level: "info", msg: "process finished", args: []any{"type", e.def.Name, "pid", next.PID, "state", next.State, "reason", "expired"}}}
		return next, action, nil
	}
	next, err := cloneRecord(base)
	if err != nil {
		return nil, action, err
	}
	next.Timers[event.TimerName].Status = "fired"
	return e.evaluateTransition(next, event, true)
}

func (e *Engine) cancelKeyedCaller(base *Record, event Event) (*Record, applyResult, error) {
	data, _ := event.Data.(map[string]any)
	cmdID, _ := data["cmd_id"].(string)
	if cmdID == "" {
		return e.dropEvent(event, "invalid_cancel")
	}
	if _, exists := base.Callers[cmdID]; !exists {
		return e.dropEvent(event, "already_started")
	}
	next, err := cloneRecord(base)
	if err != nil {
		return nil, applyResult{}, err
	}
	delete(next.Callers, cmdID)
	event.Kind = "call_cancelled"
	return e.evaluateTransition(next, event, true)
}

func (e *Engine) armLifetime(record *Record, event Event) error {
	due := e.commitTime(event).Add(e.def.MaxLifetime)
	if event.Command != nil && !e.def.Keyed {
		if notAfter, ok := parseTime(event.Command.NotAfter); ok && notAfter.Before(due) {
			due = notAfter
		}
	}
	return e.armSystemTimer(record, "sys:lifetime", due, event.Headers)
}
