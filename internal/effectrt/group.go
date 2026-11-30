package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

func (e *Engine) startGroup(ctx context.Context, record *Record, group *Group, event Event, commitAt time.Time) error {
	if !group.StepWaitExplicit {
		group.StepWait = e.group.StepWait
		group.StepWaitText = durationText(group.StepWait)
	}
	groups, _ := record.Data["groups"].(map[string]any)
	if groups == nil {
		groups = map[string]any{}
	}
	if _, exists := groups[group.Op]; exists {
		return transitionError("group %s is already present", group.Op)
	}
	groups[group.Op] = groupToMap(group)
	record.Data["groups"] = groups
	return e.sendGroupDo(ctx, record, group, 0, event, commitAt)
}

func (e *Engine) sendGroupDo(ctx context.Context, record *Record, group *Group, index int, event Event, commitAt time.Time) error {
	if index >= len(group.Steps) {
		return e.finishForward(ctx, record, group, event)
	}
	group.State, group.Await, group.AwaitStep, group.AwaitKey = "running", "do", index, group.Steps[index].Key
	group.Next = index
	group.Steps[index].Status = "running"
	group.Steps[index].Attempts++
	if err := e.storeGroup(record, group); err != nil {
		return err
	}
	data, err := json.Marshal(group.Steps[index].Signal)
	if err != nil {
		return transitionError("group step signal is not JSON")
	}
	record.Pending = append(record.Pending, PendingItem{Kind: "publish", Subject: "aegis.sig.link",
		MsgID: fmt.Sprintf("grp:%s:%d:do", group.Op, index), Data: data, Headers: cloneHeaders(event.Headers)})
	return e.armGroupWait(record, group, event, commitAt)
}

func (e *Engine) finishForward(ctx context.Context, record *Record, group *Group, event Event) error {
	group.Await, group.AwaitKey, group.AwaitTimer = "", "", ""
	done, skipped := 0, 0
	firstReason := ""
	for _, step := range group.Steps {
		switch step.Status {
		case "done":
			done++
		case "skipped":
			skipped++
			if firstReason == "" {
				firstReason = step.Reason
			}
		}
	}
	if done == 0 && skipped == len(group.Steps) {
		group.State, group.Outcome, group.Reason = "skipped", "skipped", firstReason
		return e.finishGroup(record, group, event)
	}
	if len(group.Write) == 0 {
		return e.commitGroup(record, group, event)
	}
	group.State = "writing"
	group.WriteIndex = 0
	return e.armGroupWrite(ctx, record, group, event)
}

func (e *Engine) armGroupWrite(ctx context.Context, record *Record, group *Group, event Event) error {
	if group.WriteIndex >= len(group.Write) {
		return e.commitGroup(record, group, event)
	}
	call := group.Write[group.WriteIndex]
	call.Timeout = group.StepWait
	call.MessageID = fmt.Sprintf("grp:%s:w%d", group.Op, group.WriteIndex)
	group.State, group.Await, group.WriteSlot = "writing", "write", call.Slot
	if err := e.storeGroup(record, group); err != nil {
		return err
	}
	return e.armCall(ctx, record, call, event, e.commitTime(event))
}

func (e *Engine) applyGroupWriteResult(record *Record, event Event, action applyResult) (bool, *Record, applyResult, error) {
	group := e.groupForWriteSlot(record, event.Slot)
	if group == nil {
		return false, record, action, nil
	}
	record.Transitions++
	index := group.WriteIndex
	if event.Result.Status == "ok" {
		call := group.Write[index]
		group.WriteOutput = cloneMap(event.Result.Output)
		group.Written = append(group.Written, WrittenEffect{Item: fmt.Sprintf("write:%d", index), Target: call.Target, Args: cloneMap(call.Args)})
		group.WriteIndex++
		group.Await, group.WriteSlot = "", ""
		if group.WriteIndex < len(group.Write) {
			if err := e.armGroupWrite(context.Background(), record, group, event); err != nil {
				return true, nil, action, err
			}
			e.sealPending(record)
			rememberEvent(record, event.ID)
			return true, record, action, nil
		}
		if err := e.commitGroup(record, group, event); err != nil {
			return true, nil, action, err
		}
		return true, record, action, nil
	}
	group.FailedStep = "write"
	class, code := "", ""
	if event.Result.Error != nil {
		class, code = event.Result.Error.Class, event.Result.Error.Code
	}
	group.Reason = class
	if code != "" {
		group.Reason = strings.Trim(class+"."+code, ".")
	}
	if group.Reason == "" {
		group.Reason = event.Result.Status
	}
	if err := e.beginCompensation(record, group, event); err != nil {
		return true, nil, action, err
	}
	rememberEvent(record, event.ID)
	return true, record, action, nil
}

func (e *Engine) commitGroup(record *Record, group *Group, event Event) error {
	for index, step := range group.Steps {
		if step.Status != "done" {
			continue
		}
		data, err := json.Marshal(e.groupControlPayload(group, index, "commit"))
		if err != nil {
			return transitionError("group commit signal is not JSON")
		}
		record.Pending = append(record.Pending, PendingItem{Kind: "publish", Subject: "aegis.sig.link",
			MsgID: fmt.Sprintf("grp:%s:%d:commit", group.Op, index), Data: data, Headers: cloneHeaders(event.Headers)})
	}
	group.State, group.Outcome = "committed", "committed"
	return e.finishGroup(record, group, event)
}

func (e *Engine) groupControlPayload(group *Group, index int, verb string) map[string]any {
	step := group.Steps[index]
	from, _ := step.Signal["from"].(string)
	if from == "" {
		from = e.def.Name
	}
	replyKey, _ := step.Signal["reply_key"].(string)
	if replyKey == "" {
		replyKey = group.Ticket
	}
	return map[string]any{
		"op": group.Op, "key": step.Key, "signal": verb,
		"from": from, "reply_key": replyKey,
	}
}

func (e *Engine) beginCompensation(record *Record, group *Group, event Event) error {
	group.Compensating = true
	group.State = "running"
	group.Await, group.AwaitKey, group.WriteSlot = "", "", ""
	group.UndoIndex = len(group.Done) - 1
	for _, written := range group.Written {
		group.NotUndone = append(group.NotUndone, written.Item)
	}
	return e.sendNextUndo(record, group, event)
}

func (e *Engine) sendNextUndo(record *Record, group *Group, event Event) error {
	for group.UndoIndex >= 0 {
		key := group.Done[group.UndoIndex]
		index := groupStepIndex(group, key)
		group.UndoIndex--
		if index < 0 {
			continue
		}
		step := &group.Steps[index]
		step.Status = "undoing"
		step.Attempts = 1
		group.Await, group.AwaitKey, group.AwaitStep = "undo", key, index
		data, err := json.Marshal(e.groupControlPayload(group, index, "undo"))
		if err != nil {
			return transitionError("group undo signal is not JSON")
		}
		record.Pending = append(record.Pending, PendingItem{Kind: "publish", Subject: "aegis.sig.link",
			MsgID: fmt.Sprintf("grp:%s:%d:undo", group.Op, index), Data: data, Headers: cloneHeaders(event.Headers)})
		if err := e.storeGroup(record, group); err != nil {
			return err
		}
		return e.armGroupWait(record, group, event, e.commitTime(event))
	}
	outcome := "compensated"
	if len(group.NotUndone) != 0 || len(group.Written) != 0 {
		outcome = "compensation_failed"
	}
	group.State, group.Outcome = outcome, outcome
	return e.finishGroup(record, group, event)
}

func (e *Engine) finishGroup(record *Record, group *Group, event Event) error {
	group.Await, group.AwaitKey, group.AwaitTimer = "", "", ""
	if err := e.storeGroup(record, group); err != nil {
		return err
	}
	record.Pending = append(record.Pending, PendingItem{Kind: "halt", Halt: &HaltOperation{Type: e.def.Name, Op: group.Op, Outcome: group.Outcome}})
	rememberEvent(record, event.ID)
	event.Kind = "group"
	event.Data = groupEventData(group)
	level, msg := "info", "group committed"
	if group.Outcome == "compensated" {
		level, msg = "warn", "group compensated"
	} else if group.Outcome == "compensation_failed" {
		level, msg = "error", "group compensation failed"
	} else if group.Outcome == "skipped" {
		msg = "group skipped"
	}
	args := []any{"type", e.def.Name, "pid", record.PID, "op", group.Op, "kind", group.Kind, "ticket", group.Ticket}
	if group.FailedStep != "" {
		args = append(args, "failed_step", group.FailedStep, "reason", group.Reason)
	}
	finish := &groupFinish{group: group, log: logEntry{level: level, msg: msg, args: args}}
	for _, item := range record.Pending {
		if runtimeGroupItem(item, group.Op) {
			item.ID = ""
			finish.items = append(finish.items, item)
		}
	}
	next, action, err := e.evaluateTransition(record, event, true)
	if err != nil {
		// The operation finished whatever the caller's group transition does
		// (EFR-28, EFR-29): its count, control signals, line and metric reach
		// the failure record (F-950, F-951).
		return &groupFinishError{err: err, finish: finish}
	}
	action.logs = append(action.logs, finish.log)
	action.group = group
	next.groupAction = &action
	next.groupOutcome = group
	next.groupFinish = finish
	return nil
}

// groupFinish is the runtime-owned outcome of one finished group operation:
// the halt count and the control signals of the operation as pending items,
// the finished group and its EFR-28 line.
type groupFinish struct {
	group *Group
	items []PendingItem
	log   logEntry
}

// groupFinishError is the caller's failed group transition carrying the
// operation's runtime-owned outcome to the failure record.
type groupFinishError struct {
	err    error
	finish *groupFinish
}

func (e *groupFinishError) Error() string { return e.err.Error() }

func (e *groupFinishError) Unwrap() error { return e.err }

// withGroupFinish attaches the group outcome a record finished in this
// transition to a later failure of that transition (encoding, saving).
func withGroupFinish(err error, record *Record) error {
	var carried *groupFinishError
	if record == nil || record.groupFinish == nil || errors.As(err, &carried) {
		return err
	}
	return &groupFinishError{err: err, finish: record.groupFinish}
}

// runtimeGroupItem reports whether a pending item belongs to the runtime side
// of group operation op: its halt count or a control signal on aegis.sig.link.
func runtimeGroupItem(item PendingItem, op string) bool {
	if item.Kind == "halt" {
		return item.Halt != nil && item.Halt.Op == op
	}
	return item.Kind == "publish" && item.Subject == "aegis.sig.link" && strings.HasPrefix(item.MsgID, "grp:"+op+":")
}

func groupEventData(group *Group) map[string]any {
	done := append([]string(nil), group.Done...)
	skipped := []string{}
	for _, step := range group.Steps {
		if step.Status == "skipped" {
			skipped = append(skipped, step.Key)
		}
	}
	data := map[string]any{"op": group.Op, "outcome": group.Outcome, "done": done, "skipped": skipped}
	if group.FailedStep != "" {
		data["failed_step"] = group.FailedStep
		data["reason"] = group.Reason
		data["undone"] = append([]string(nil), group.Undone...)
		notUndone := []any{}
		for _, item := range group.NotUndone {
			if strings.HasPrefix(item, "write:") {
				for _, written := range group.Written {
					if written.Item == item {
						notUndone = append(notUndone, map[string]any{"item": written.Item, "target": written.Target, "args": written.Args})
					}
				}
			} else {
				notUndone = append(notUndone, item)
			}
		}
		data["not_undone"] = notUndone
	}
	if group.Outcome == "skipped" {
		data["reason"] = group.Reason
	}
	if group.Outcome == "committed" && len(group.WriteOutput) != 0 {
		data["write_output"] = cloneMap(group.WriteOutput)
		if changedAt, present := group.WriteOutput["resolved"]; present && changedAt != nil {
			data["changed_at"] = changedAt
		} else if changedAt, present := group.WriteOutput["changed_at"]; present && changedAt != nil {
			data["changed_at"] = changedAt
		}
	}
	return data
}

func (e *Engine) applyGroupAnswer(base *Record, event Event, action applyResult) (bool, *Record, applyResult, error) {
	data, _ := event.Data.(map[string]any)
	op, _ := data["op"].(string)
	if op == "" {
		return false, nil, action, nil
	}
	if signal, _ := data["signal"].(string); signal != "" {
		switch signal {
		case "close_result", "relink_result", "undo_result":
		default:
			return false, nil, action, nil
		}
	} else if e.def.Name == "link" {
		return false, nil, action, nil
	}
	group := e.loadGroup(base, op)
	if group == nil {
		next, action, err := e.dropEvent(event, "stale_group")
		return true, next, action, err
	}
	if group.Await != "do" && group.Await != "undo" {
		next, action, err := e.dropEvent(event, "stale_group")
		return true, next, action, err
	}
	if key := groupAnswerKey(data); key != "" && key != group.AwaitKey {
		next, action, err := e.dropEvent(event, "stale_group")
		return true, next, action, err
	}
	next, err := cloneRecord(base)
	if err != nil {
		return true, nil, action, err
	}
	group = e.loadGroup(next, op)
	next.Transitions++
	step := &group.Steps[group.AwaitStep]
	status, _ := data["status"].(string)
	if status == "" {
		status, _ = data["result"].(string)
	}
	reason, _ := data["reason"].(string)
	if group.Await == "undo" {
		if status == "undone" {
			step.Status = "undone"
			group.Undone = append(group.Undone, step.Key)
		} else {
			step.Status = "not_undone"
			group.NotUndone = append(group.NotUndone, step.Key)
		}
		group.Await = ""
		if err := e.sendNextUndo(next, group, event); err != nil {
			return true, nil, action, err
		}
		rememberEvent(next, event.ID)
		e.sealPending(next)
		return true, next, action, nil
	}
	switch {
	case (group.Kind == "close" && status == "closed") || (group.Kind == "relink" && status == "relinked"):
		step.Status = "done"
		group.Done = append(group.Done, step.Key)
	case status == "rejected" && (reason == "stale" || reason == "closed"):
		step.Status, step.Reason = "skipped", reason
	default:
		step.Status = "failed"
		group.FailedStep = step.Key
		group.Reason = reason
		if group.Reason == "" {
			group.Reason = status
		}
		if group.Reason == "" {
			group.Reason = "no_process"
		}
		if err := e.beginCompensation(next, group, event); err != nil {
			return true, nil, action, err
		}
		rememberEvent(next, event.ID)
		e.sealPending(next)
		return true, next, action, nil
	}
	group.Await = ""
	if err := e.sendGroupDo(context.Background(), next, group, group.Next+1, event, e.commitTime(event)); err != nil {
		return true, nil, action, err
	}
	rememberEvent(next, event.ID)
	e.sealPending(next)
	return true, next, action, nil
}

func groupAnswerKey(data map[string]any) string {
	for _, name := range []string{"key", "link", "link_hash", "hash"} {
		if key, _ := data[name].(string); key != "" {
			return key
		}
	}
	return ""
}

func (e *Engine) applyGroupTimer(base *Record, event Event) (*Record, applyResult, error) {
	var action applyResult
	op := strings.TrimPrefix(event.TimerName, "group:")
	group := e.loadGroup(base, op)
	timer := base.Timers[event.TimerName]
	if group == nil || timer == nil || timer.Gen != event.Gen || timer.Status != "pending" || group.AwaitTimer != timer.TimerID {
		return e.dropEvent(event, "stale_timer")
	}
	if len(event.Headers) == 0 {
		event.Headers = cloneHeaders(timer.Headers)
	}
	next, err := cloneRecord(base)
	if err != nil {
		return nil, action, err
	}
	next.Transitions++
	group = e.loadGroup(next, op)
	next.Timers[event.TimerName].Status = "fired"
	step := &group.Steps[group.AwaitStep]
	if step.Attempts < 2 {
		step.Attempts++
		var data []byte
		var msgID string
		if group.Await == "do" {
			data, _ = json.Marshal(step.Signal)
			msgID = fmt.Sprintf("grp:%s:%d:do", group.Op, group.AwaitStep)
		} else {
			data, _ = json.Marshal(e.groupControlPayload(group, group.AwaitStep, "undo"))
			msgID = fmt.Sprintf("grp:%s:%d:undo", group.Op, group.AwaitStep)
		}
		next.Pending = append(next.Pending, PendingItem{Kind: "publish", Subject: "aegis.sig.link", MsgID: msgID, Data: data, Headers: cloneHeaders(event.Headers)})
		if err := e.armGroupWait(next, group, event, e.commitTime(event)); err != nil {
			return nil, action, err
		}
		e.sealPending(next)
		return next, action, nil
	}
	if group.Await == "do" {
		step.Status = "failed"
		group.FailedStep, group.Reason = step.Key, "no_answer"
		if err := e.beginCompensation(next, group, event); err != nil {
			return nil, action, err
		}
	} else {
		step.Status = "not_undone"
		group.NotUndone = append(group.NotUndone, step.Key)
		group.Await = ""
		if err := e.sendNextUndo(next, group, event); err != nil {
			return nil, action, err
		}
	}
	e.sealPending(next)
	return next, action, nil
}

func (e *Engine) armGroupWait(record *Record, group *Group, event Event, commitAt time.Time) error {
	name := "group:" + group.Op
	if err := e.armNamedTimer(record, name, commitAt.Add(group.StepWait), event.Headers); err != nil {
		return err
	}
	group.AwaitTimer = record.Timers[name].TimerID
	for i := len(record.Pending) - 1; i >= 0; i-- {
		if record.Pending[i].Kind == "timer_arm" && record.Pending[i].Timer != nil && record.Pending[i].Timer.Name == name {
			record.Pending[i].Timer.Headers = cloneHeaders(event.Headers)
			break
		}
	}
	return e.storeGroup(record, group)
}

func (e *Engine) storeGroup(record *Record, group *Group) error {
	groups, _ := record.Data["groups"].(map[string]any)
	if groups == nil {
		groups = map[string]any{}
	}
	groups[group.Op] = groupToMap(group)
	record.Data["groups"] = groups
	return nil
}

func (e *Engine) loadGroup(record *Record, op string) *Group {
	groups, _ := record.Data["groups"].(map[string]any)
	raw, exists := groups[op]
	if !exists {
		return nil
	}
	group, err := groupFromMap(raw)
	if err != nil {
		return nil
	}
	return group
}

func (e *Engine) groupForWriteSlot(record *Record, slot string) *Group {
	groups, _ := record.Data["groups"].(map[string]any)
	for _, raw := range groups {
		group, err := groupFromMap(raw)
		if err == nil && group.State == "writing" && group.Await == "write" && group.WriteSlot == slot {
			return group
		}
	}
	return nil
}

func groupStepIndex(group *Group, key string) int {
	for i := range group.Steps {
		if group.Steps[i].Key == key {
			return i
		}
	}
	return -1
}
