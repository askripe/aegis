package effectrt

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

func (e *Engine) armCall(ctx context.Context, record *Record, call Call, event Event, commitAt time.Time) error {
	if !e.targetAllowed(call.Target) {
		return transitionError("target %s is not declared", call.Target)
	}
	if strings.Contains(call.Target, ".") && call.Key != "" {
		return transitionError("key is valid only for a process module call")
	}
	if call.Callers != nil && !e.def.Keyed {
		return transitionError("callers is valid only for a call made by a keyed module")
	}
	if !e.def.Lifetime.Open && call.Timeout > e.def.MaxLifetime {
		return transitionError("call timeout %s exceeds max_lifetime %s", call.Timeout, e.def.MaxLifetime)
	}
	old, exists := record.Slots[call.Slot]
	if exists && old.Status == "armed" {
		return transitionError("slot %s is already armed", call.Slot)
	}
	if !exists && len(record.Slots) >= e.def.MaxSlots {
		return transitionError("max_slots %d exceeded", e.def.MaxSlots)
	}
	generation := 1
	if exists {
		generation = old.Gen + 1
	}
	corr := fmt.Sprintf("%s.%s.%d", record.PID, call.Slot, generation)
	_, targetName, op := subjectForCall(call.Target)
	suffix := call.Target
	if targetName == "proc" {
		suffix = "proc." + op
	}
	cmdID, effectKey, err := CommandIdentity(record.PID, call.Slot, generation, suffix, call.Args)
	if err != nil {
		return transitionError("call arguments are not canonical JSON")
	}
	deadline := commitAt.Add(call.Timeout)
	if !e.def.Keyed && record.Invocation != nil {
		if notAfter, ok := parseTime(record.Invocation.NotAfter); ok && notAfter.Before(deadline) {
			deadline = notAfter
		}
	}
	timerID := TimerID(record.PID, "slot:"+call.Slot, generation)
	depth := e.outgoingDepth(record, call)
	slot := &Slot{
		Status: "armed", Gen: generation, CmdID: cmdID, Corr: corr, Target: call.Target,
		Deadline: deadline, TimerID: timerID, CommitAt: commitAt, EffectKey: effectKey,
		Depth: depth,
	}
	if call.Callers != nil {
		carried := make([]string, 0, len(call.Callers))
		for _, caller := range call.Callers {
			carried = append(carried, caller.CmdID)
		}
		slot.Callers = &carried
	}
	if targetName == "proc" {
		slot.Module = op
		if e.moduleKeyed(op) {
			slot.ChildPID = KeyedModuleID(op, call.Key)
		} else {
			slot.ChildPID = ModuleID(cmdID)
		}
	}
	record.Slots[call.Slot] = slot
	if err := e.armSlotTimer(record, slot, event.Headers); err != nil {
		return err
	}
	resolution, err := e.resolveCall(ctx, call.Target)
	if err != nil {
		return err
	}
	if slot.Module != "" && resolution.Keyed {
		slot.ChildPID = KeyedModuleID(slot.Module, call.Key)
	}
	// Process modules have no effector manifest and use the explicit embedding
	// fallback. External operations always carry the resolved manifest policy.
	// A resolver that carries no policy (a manifest registered without limit
	// validation, as test rigs do) must still publish a valid command: the
	// envelope requires max_attempts 1..20, and an effector applies the smaller
	// of the command's and its own manifest's values, so the manifest default
	// of 5 never lowers a declared limit.
	retry := resolution.Retry
	if retry.MaxAttempts == 0 {
		retry.MaxAttempts = 5
	}
	if targetName == "proc" {
		retry = e.retry
	}
	cmd := Command{
		V: 1, Kind: "command", CmdID: cmdID, EffectKey: effectKey, Corr: corr,
		Target: targetName, Op: op,
		Caller:  Caller{Type: e.def.Name, PID: record.PID, Slot: call.Slot, Gen: generation, Depth: depth},
		ReplyTo: "aegis.res." + e.def.Name, Args: cloneMap(call.Args),
		IssuedAt: formatTime(commitAt), NotAfter: formatTime(deadline), Retry: retry,
		Key: call.Key, Opts: cloneMap(call.Opts),
	}
	var rejection *Error
	argsInvalid := false
	if resolution.ValidateArgs != nil {
		argsInvalid = resolution.ValidateArgs(call.Args) != nil
	} else if resolution.ArgsSchema != nil {
		argsInvalid = resolution.ArgsSchema.Validate(call.Args) != nil
	}
	switch {
	case argsInvalid:
		rejection = &Error{Class: "invalid", Code: "args_schema", Message: "arguments rejected"}
	case resolution.Keyed && call.Key == "":
		rejection = &Error{Class: "invalid", Code: "args_schema", Message: "key is required"}
	case !resolution.Keyed && targetName == "proc" && call.Key != "":
		rejection = &Error{Class: "invalid", Code: "args_schema", Message: "key is not accepted"}
	case resolution.Status == "unknown":
		rejection = &Error{Class: "precondition", Code: "target_unknown"}
	case resolution.Status == "unavailable" && call.OnUnavailable == "fail":
		rejection = &Error{Class: "precondition", Code: "target_unavailable"}
	}
	if rejection != nil {
		result := e.resultForCommand(cmd, "failed", nil, rejection, commitAt)
		result.Attempts = 0
		data, err := json.Marshal(result)
		if err != nil {
			return err
		}
		record.Pending = append(record.Pending, PendingItem{Kind: "publish", Subject: cmd.ReplyTo, MsgID: "res:" + cmdID, Data: data, Headers: cloneHeaders(event.Headers)})
		record.pendingLogs = append(record.pendingLogs, logEntry{level: "warn", msg: "call rejected", args: []any{"type", e.def.Name, "pid", record.PID, "slot", call.Slot, "target", call.Target, "code", rejection.Code}})
		if rejection.Code == "target_unknown" || rejection.Code == "target_unavailable" {
			record.pendingRejections = append(record.pendingRejections, call.Target)
		}
		return nil
	}
	subject, _, _ := subjectForCall(call.Target)
	msgID := call.MessageID
	if msgID == "" {
		msgID = "cmd:" + cmdID
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return transitionError("command is not JSON")
	}
	if len(data) > MaxCommandBytes {
		return transitionError("encoded command exceeds 256 KiB")
	}
	record.Pending = append(record.Pending, PendingItem{Kind: "publish", Subject: subject, MsgID: msgID, Data: data, Headers: cloneHeaders(event.Headers)})
	return nil
}

func (e *Engine) targetAllowed(target string) bool {
	if containsString(e.def.Targets, target) {
		return true
	}
	for _, pattern := range e.def.DynamicTargets {
		switch {
		case pattern == target:
			return true
		case pattern == "proc.*" && !strings.Contains(target, "."):
			return true
		case strings.HasSuffix(pattern, ".*") && strings.HasPrefix(target, strings.TrimSuffix(pattern, "*")) && strings.Contains(target, "."):
			return true
		}
	}
	return false
}

func (e *Engine) resolveCall(ctx context.Context, target string) (TargetResolution, error) {
	resolution := TargetResolution{Status: "available", Queue: true}
	if !strings.Contains(target, ".") {
		if e.modules != nil {
			if module, ok := e.modules.ProcessModule(target); ok {
				resolution.Keyed = module.Keyed
				resolution.Transparent = module.Depth == "transparent"
			} else {
				resolution.Status = "unknown"
			}
		}
	}
	if e.resolver != nil {
		resolved, err := e.resolver.ResolveTarget(ctx, target)
		if err != nil {
			return TargetResolution{}, err
		}
		if resolved.Status == "" {
			resolved.Status = "available"
		}
		if resolved.ArgsSchema == nil {
			resolved.ArgsSchema = resolution.ArgsSchema
		}
		resolved.Keyed = resolved.Keyed || resolution.Keyed
		resolved.Transparent = resolved.Transparent || resolution.Transparent
		resolution = resolved
	}
	return resolution, nil
}

func (e *Engine) moduleKeyed(name string) bool {
	if e.modules != nil {
		if module, ok := e.modules.ProcessModule(name); ok {
			return module.Keyed
		}
	}
	return false
}

func (e *Engine) outgoingDepth(record *Record, call Call) int {
	target := call.Target
	if !e.def.Callable && (e.def.Lifetime.Open || record.Invocation == nil) {
		if !strings.Contains(target, ".") && e.moduleTransparent(target) {
			return 0
		}
		return 1
	}
	if e.def.Keyed && e.def.Depth == "transparent" {
		return carriedCallerDepth(record, call.Callers) + 1
	}
	depth := 0
	if record.Invocation != nil {
		depth = record.Invocation.Caller.Depth
	}
	if !strings.Contains(target, ".") && e.moduleTransparent(target) {
		return depth
	}
	return depth + 1
}

// carriedCallerDepth is the largest depth among the callers whose items a
// call of a transparent keyed module carries (EFR-16). When the call names
// them (member callers), only those count. For each named caller the depth
// is the larger of the depth the module stored with its item and the depth
// the record still holds for that cmd_id: in callers while it waits, or in
// its stored result in answered once it was answered (reply accepted). The
// record value is a floor the module cannot lower; the module value keeps the
// depth of a caller whose answered entry has rolled out of the bounded list.
// A call that names no callers counts every attached caller.
func carriedCallerDepth(record *Record, carried []CarriedCaller) int {
	depth := 0
	if carried == nil {
		for _, caller := range record.Callers {
			if caller.Caller.Depth > depth {
				depth = caller.Caller.Depth
			}
		}
		return depth
	}
	for _, named := range carried {
		if named.Depth > depth {
			depth = named.Depth
		}
		if caller, ok := record.Callers[named.CmdID]; ok {
			if caller.Caller.Depth > depth {
				depth = caller.Caller.Depth
			}
			continue
		}
		for i := len(record.Answered) - 1; i >= 0; i-- {
			if record.Answered[i].CmdID == named.CmdID {
				if record.Answered[i].Result.Caller.Depth > depth {
					depth = record.Answered[i].Result.Caller.Depth
				}
				break
			}
		}
	}
	return depth
}

func (e *Engine) moduleTransparent(name string) bool {
	if e.modules != nil {
		if module, ok := e.modules.ProcessModule(name); ok {
			return module.Depth == "transparent"
		}
	}
	return false
}

func (e *Engine) armSlotTimer(record *Record, slot *Slot, headers map[string]string) error {
	name := "slot:" + slotNameByPointer(record, slot)
	timerData := map[string]any{
		"v": 1, "kind": "timer", "timer_id": slot.TimerID, "name": name,
		"pid": record.PID, "type": e.def.Name, "gen": slot.Gen, "due": formatTime(slot.Deadline),
	}
	data, err := json.Marshal(timerData)
	if err != nil {
		return err
	}
	timer := Timer{TimerID: slot.TimerID, Name: name, Gen: slot.Gen, Due: slot.Deadline,
		Status: "pending", Subject: "aegis.timer." + e.def.Name, MsgID: "timer:" + slot.TimerID,
		Data: data, Headers: cloneHeaders(headers)}
	record.Pending = append(record.Pending, PendingItem{Kind: "timer_arm", Timer: &timer})
	return nil
}

func slotNameByPointer(record *Record, wanted *Slot) string {
	for name, slot := range record.Slots {
		if slot == wanted {
			return name
		}
	}
	return ""
}

// timerRootsTrace reports whether the declared domain timer name is self-rooted
// (OBS-3): its firing is work not caused by a hook and starts its own root
// trace instead of inheriting the arming transition's trace headers.
func (e *Engine) timerRootsTrace(name string) bool {
	for _, declared := range e.def.Timers {
		if declared.Name == name {
			return declared.RootTrace
		}
	}
	return false
}

func (e *Engine) armDomainTimer(record *Record, request TimerRequest, commitAt time.Time, headers map[string]string) error {
	if e.timerRootsTrace(request.Name) {
		// A self-rooted timer (for example ticket state_poll, RV-19) must not
		// carry the arming transition's trace or hook headers.
		headers = nil
	}
	return e.armNamedTimer(record, request.Name, commitAt.Add(request.After), headers)
}

func (e *Engine) armSystemTimer(record *Record, name string, due time.Time, headers map[string]string) error {
	return e.armNamedTimer(record, name, due, headers)
}

func (e *Engine) armNamedTimer(record *Record, name string, due time.Time, headers map[string]string) error {
	generation := 1
	if old := record.Timers[name]; old != nil {
		generation = old.Gen + 1
		if old.Status == "pending" && old.TimerID != "" {
			e.cancelTimer(record, old.TimerID)
		}
	}
	timerID := TimerID(record.PID, name, generation)
	data, err := json.Marshal(map[string]any{
		"v": 1, "kind": "timer", "timer_id": timerID, "name": name,
		"pid": record.PID, "type": e.def.Name, "gen": generation, "due": formatTime(due),
	})
	if err != nil {
		return err
	}
	timer := &Timer{TimerID: timerID, Name: name, Gen: generation, Due: due, Status: "pending",
		Subject: "aegis.timer." + e.def.Name, MsgID: "timer:" + timerID, Data: data, Headers: cloneHeaders(headers)}
	record.Timers[name] = timer
	record.Pending = append(record.Pending, PendingItem{Kind: "timer_arm", Timer: timer})
	return nil
}

func (e *Engine) cancelSlot(record *Record, name, status string, event Event) error {
	slot, exists := record.Slots[name]
	if !exists {
		return transitionError("cancel names unknown slot %s", name)
	}
	if slot.Status != "armed" {
		return nil
	}
	slot.Status = status
	slot.Waiting = nil
	if slot.TimerID != "" {
		e.cancelTimer(record, slot.TimerID)
	}
	if slot.Module != "" && slot.ChildPID != "" {
		payload := map[string]any{"pid": slot.ChildPID, "op": "cancel"}
		if e.moduleKeyed(slot.Module) {
			payload["cmd_id"] = slot.CmdID
		}
		data, _ := json.Marshal(payload)
		msgID := "sig:" + slot.ChildPID + ":cancel"
		if e.moduleKeyed(slot.Module) {
			// Ordinary module pids are unique per invocation. A keyed pid is shared,
			// so the caller suffix prevents NATS deduplication from suppressing a
			// different caller's cancellation while retaining the required prefix.
			msgID += ":" + slot.CmdID
		}
		record.Pending = append(record.Pending, PendingItem{Kind: "publish", Subject: "aegis.sig." + slot.Module,
			MsgID: msgID, Data: data, Headers: cloneHeaders(event.Headers)})
	}
	return nil
}

func (e *Engine) completeSlot(record *Record, name string, result *Result) error {
	slot := record.Slots[name]
	switch result.Status {
	case "ok":
		slot.Status = "completed"
	case "expired":
		slot.Status = "timed_out"
	default:
		slot.Status = "failed"
	}
	if slot.TimerID != "" {
		e.cancelTimer(record, slot.TimerID)
	}
	return nil
}

func (e *Engine) cancelAll(record *Record, event Event) error {
	slots := make([]string, 0, len(record.Slots))
	for name := range record.Slots {
		slots = append(slots, name)
	}
	sort.Strings(slots)
	for _, name := range slots {
		if err := e.cancelSlot(record, name, "cancelled", event); err != nil {
			return err
		}
	}
	timers := make([]string, 0, len(record.Timers))
	for name := range record.Timers {
		timers = append(timers, name)
	}
	sort.Strings(timers)
	for _, name := range timers {
		timer := record.Timers[name]
		if timer.Status == "pending" {
			timer.Status = "cancelled"
			e.cancelTimer(record, timer.TimerID)
		}
	}
	return nil
}

func (e *Engine) cancelDomainTimer(record *Record, name string) error {
	timer := record.Timers[name]
	if timer == nil {
		return transitionError("cancel_timers names unknown timer %s", name)
	}
	if timer.Status != "pending" {
		return nil
	}
	timer.Status = "cancelled"
	e.cancelTimer(record, timer.TimerID)
	return nil
}

func (e *Engine) cancelTimer(record *Record, timerID string) {
	if timerID == "" {
		return
	}
	for _, item := range record.Pending {
		if item.Kind == "timer_cancel" && item.TimerID == timerID {
			return
		}
	}
	record.Pending = append(record.Pending, PendingItem{Kind: "timer_cancel", TimerID: timerID})
}
