package effectrt

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

var waitingContentKeys = []string{
	"reason", "limiter_keys", "expected_start", "wait_ms", "deferrals",
	"queued_ahead", "rate", "not_after", "effect_key",
}

func (e *Engine) applyWaiting(base *Record, event Event) (*Record, applyResult, error) {
	var action applyResult
	cmdID, _ := event.Waiting["cmd_id"].(string)
	corr, _ := event.Waiting["corr"].(string)
	caller, _ := event.Waiting["caller"].(map[string]any)
	gen64, _ := asInt(caller["gen"])
	_, reason := matchSlot(base, event.Slot, cmdID, corr, int(gen64))
	if reason == "" {
		seq, _ := asInt(event.Waiting["seq"])
		previous, _ := asInt(base.Slots[event.Slot].Waiting["seq"])
		if seq <= previous {
			reason = "stale_seq"
		}
	}
	if reason != "" {
		action.logs = []logEntry{{level: "debug", msg: "wait dropped", args: dropArgs(e.def.Name, event, reason)}}
		action.drop = true
		return nil, action, nil
	}
	next, err := cloneRecord(base)
	if err != nil {
		return nil, action, err
	}
	slot := next.Slots[event.Slot]
	waiting := map[string]any{}
	seq, _ := asInt(event.Waiting["seq"])
	waiting["seq"] = seq
	waiting["at"] = event.Waiting["at"]
	for _, key := range waitingContentKeys {
		if value, exists := event.Waiting[key]; exists {
			waiting[key] = value
		}
	}
	waiting["received_at"] = formatTime(e.clock())
	if expected, ok := parseTime(waiting["expected_start"]); ok && expected.After(slot.Deadline) {
		waiting["beyond_deadline"] = true
	}
	slot.Waiting = waiting
	event.Waiting = cloneMap(waiting)
	if e.def.onWaitingProgram == nil {
		return next, action, nil
	}
	return e.evaluateTransition(next, event, true)
}

func (e *Engine) forwardWaiting(record *Record, event Event) error {
	seq, _ := asInt(event.Waiting["seq"])
	commands := []Command{}
	if e.def.Keyed {
		// EFR-25: forward to every caller whose item the waiting call carries.
		// A slot armed with the call member callers names them; a caller of
		// that list no longer attached (answered or cancelled) gets nothing.
		var ids []string
		if slot := record.Slots[event.Slot]; slot != nil && slot.Callers != nil {
			for _, id := range *slot.Callers {
				if _, attached := record.Callers[id]; attached {
					ids = append(ids, id)
				}
			}
		} else {
			for id := range record.Callers {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		for _, id := range ids {
			commands = append(commands, record.Callers[id])
		}
	} else if record.Invocation != nil {
		commands = append(commands, *record.Invocation)
	}
	for _, command := range commands {
		if command.Caller.Type == "" || command.ReplyTo == "" {
			continue
		}
		payload := map[string]any{
			"v": 1, "kind": "waiting", "cmd_id": command.CmdID,
			"corr": command.Corr, "target": command.Target, "op": command.Op,
			"caller": command.Caller, "seq": seq, "at": formatTime(e.clock()),
		}
		for _, key := range waitingContentKeys {
			if value, exists := event.Waiting[key]; exists {
				payload[key] = value
			}
		}
		data, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		if len(data) > 4096 {
			return transitionError("forwarded waiting signal exceeds 4 KiB")
		}
		record.Pending = append(record.Pending, PendingItem{Kind: "publish",
			Subject: "aegis.wait." + command.Caller.Type,
			MsgID:   fmt.Sprintf("wait:%s:%d", command.CmdID, seq), Data: data,
			Headers: cloneHeaders(event.Headers)})
	}
	return nil
}

func (e *Engine) applyReplies(record *Record, replies []Reply, at time.Time, headers map[string]string) error {
	for _, reply := range replies {
		command, exists := record.Callers[reply.CmdID]
		if !exists {
			return transitionError("reply for unknown caller %s", reply.CmdID)
		}
		result := e.resultForCommand(command, reply.Status, reply.Output, reply.Error, at)
		if result.Status == "ok" && result.Output != nil {
			if _, exists := result.Output["outcome"]; !exists {
				result.Output["outcome"] = "complete"
			}
		}
		data, err := json.Marshal(result)
		if err != nil {
			return err
		}
		if len(data) > MaxResultBytes {
			return transitionError("reply result exceeds 256 KiB")
		}
		record.Pending = append(record.Pending, PendingItem{Kind: "publish", Subject: command.ReplyTo,
			MsgID: "res:" + reply.CmdID, Data: data, Headers: cloneHeaders(headers)})
		delete(record.Callers, reply.CmdID)
		record.Answered = append(record.Answered, Answered{CmdID: reply.CmdID, Result: result})
		if len(record.Answered) > MaxAnswered {
			record.Answered = append([]Answered(nil), record.Answered[len(record.Answered)-MaxAnswered:]...)
		}
	}
	return nil
}

func (e *Engine) closeKeyedCallers(record *Record, at time.Time, failure *Error, headers map[string]string) error {
	ids := make([]string, 0, len(record.Callers))
	for id := range record.Callers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		command := record.Callers[id]
		errValue := failure
		if errValue == nil {
			errValue = &Error{Class: "expired", Code: "keyed_closed"}
		}
		result := e.resultForCommand(command, "failed", nil, errValue, at)
		data, err := json.Marshal(result)
		if err != nil {
			return err
		}
		record.Pending = append(record.Pending, PendingItem{Kind: "publish", Subject: command.ReplyTo, MsgID: "res:" + id, Data: data, Headers: cloneHeaders(headers)})
		delete(record.Callers, id)
		record.Answered = append(record.Answered, Answered{CmdID: id, Result: result})
	}
	if len(record.Answered) > MaxAnswered {
		record.Answered = append([]Answered(nil), record.Answered[len(record.Answered)-MaxAnswered:]...)
	}
	return nil
}
