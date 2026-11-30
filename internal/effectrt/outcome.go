package effectrt

import (
	"encoding/json"
	"time"
)

// domainOutcome projects the small, specification-owned logging surface of a
// transition outcome. It deliberately never serializes the record, event data,
// result output, or arbitrary maps: several of those contain alert bodies or
// upstream secrets. Only the fields named by domain outcome requirements are
// considered, and collection values are sanitized member by member.
func (e *Engine) domainOutcome(record *Record, event Event, out transitionOutput) logEntry {
	level := "info"
	switch out.Outcome {
	case "duplicate ticket", "duplicate tickets", "closure rejected", "closure failed":
		level = "warn"
	}
	args := []any{"type", e.def.Name, "pid", record.PID, "state", record.State}

	base, _ := record.Data["base"].(map[string]any)
	for _, key := range []string{"link", "episode"} {
		if value, present := record.Data[key]; present {
			args = appendOutcomeValue(args, key, value)
		} else if value, present := base[key]; present {
			args = appendOutcomeValue(args, key, value)
		}
	}
	for _, key := range []string{
		"ticket", "source", "key", "verb", "author", "run", "scope", "trigger", "mode",
		"fail_reason", "own", "partial", "repaired", "category", "action",
	} {
		if value, present := record.Data[key]; present {
			args = appendOutcomeValue(args, key, value)
		}
	}
	if _, hasTicket := record.Data["ticket"]; !hasTicket {
		if value, present := record.Data["own_issue"]; present {
			args = appendOutcomeValue(args, "ticket", value)
		}
	}

	resultOutput := map[string]any(nil)
	if event.Result != nil {
		resultOutput = event.Result.Output
	}
	if value, present := resultOutput["issue"]; present && out.Outcome == "ticket created" {
		args = appendOutcomeValue(args, "ticket", value)
	}
	if out.Outcome == "ticket created" {
		reused := false
		if value, present := resultOutput["reused"]; present {
			if boolean, ok := value.(bool); ok {
				reused = boolean
			}
		}
		args = append(args, "created", !reused, "reused", reused)
	} else if value, present := resultOutput["reused"]; present {
		args = appendOutcomeValue(args, "reused", value)
	}
	for _, key := range []string{"duplicates", "resolved", "counts"} {
		if value, present := resultOutput[key]; present {
			args = appendOutcomeValue(args, key, value)
		}
	}

	if out.Outcome == "alert linked" {
		sequence := event.Seq
		if sequence == 0 {
			if value, ok := asInt(record.Data["last_seq"]); ok && value > 0 {
				sequence = uint64(value)
			}
		}
		args = append(args, "seq", sequence, "opened", out.Note == "opened")
	}
	if out.Outcome == "ticket relinked" {
		args = appendOutcomeValue(args, "from", record.Data["relinked_from"])
		args = appendOutcomeValue(args, "to", record.Data["ticket"])
	}
	if out.Outcome == "duplicate ticket" {
		args = appendOutcomeValue(args, "duplicate", record.Data["duplicate"])
	}
	args = reconcileOutcomeFields(args, record, event, out)

	for _, key := range []string{"outcome", "reason", "class", "code", "fail_reason", "partial", "counts", "repaired", "result"} {
		if value, present := record.Result[key]; present {
			args = appendOutcomeValue(args, key, value)
		}
	}
	if event.Result != nil && event.Result.Error != nil {
		args = appendOutcomeValue(args, "class", event.Result.Error.Class)
		args = appendOutcomeValue(args, "code", event.Result.Error.Code)
	}
	if out.Outcome == "command accepted" {
		args = appendOutcomeValue(args, "outcome", "accepted")
	}
	if out.Note != "" {
		args = appendOutcomeValue(args, "reason", out.Note)
	}
	for _, key := range []string{"failed_step"} {
		if value, present := eventDataMap(event.Data)[key]; present {
			args = appendOutcomeValue(args, key, value)
		}
	}
	if value, present := eventDataMap(event.Data)["not_undone"]; present {
		args = appendOutcomeValue(args, "not_undone", value)
	}
	return logEntry{level: level, msg: out.Outcome, args: args}
}

// reconcileOutcomeFields adds the RCN-12 members that the reconciliation
// types do not keep at the top level of their record data: a `reconcile
// repair` record carries the category, action and result of the repair the
// transition just appended to data.repairs; the gate's `reconcile started`
// takes run, trigger and mode from the aegis.reconcile.run it publishes; the
// gate's `reconcile finished` takes counts, partial and repaired from the
// finished signal of the run. The run's `reconcile finished` also carries the
// sink_failure {slot, class, code} of its result when a sink send or a report
// write failed (RCN-11, RCN-12, D-178). Members already present are left
// unchanged.
func reconcileOutcomeFields(args []any, record *Record, event Event, out transitionOutput) []any {
	present := func(key string) bool {
		for index := 0; index+1 < len(args); index += 2 {
			if args[index] == key {
				return true
			}
		}
		return false
	}
	switch out.Outcome {
	case "reconcile repair":
		repairs, _ := record.Data["repairs"].([]any)
		if len(repairs) == 0 {
			return args
		}
		last, _ := repairs[len(repairs)-1].(map[string]any)
		for _, key := range []string{"category", "action", "result"} {
			if value, ok := last[key]; ok {
				args = appendOutcomeValue(args, key, value)
			}
		}
	case "reconcile started":
		for _, publication := range out.Publications {
			if publication.Subject != "aegis.reconcile.run" {
				continue
			}
			var run map[string]any
			if json.Unmarshal(publication.Data, &run) != nil {
				continue
			}
			for _, key := range []string{"run", "scope", "trigger", "mode"} {
				if value, ok := run[key]; ok && !present(key) {
					args = appendOutcomeValue(args, key, value)
				}
			}
		}
	case "reconcile finished":
		data := eventDataMap(event.Data)
		for _, key := range []string{"counts", "partial", "repaired"} {
			if value, ok := data[key]; ok && !present(key) {
				args = appendOutcomeValue(args, key, value)
			}
		}
		if value, ok := record.Result["sink_failure"]; ok && value != nil && !present("sink_failure") {
			args = appendOutcomeValue(args, "sink_failure", value)
		}
	}
	return args
}

func eventDataMap(value any) map[string]any {
	object, _ := value.(map[string]any)
	return object
}

func appendOutcomeValue(args []any, key string, value any) []any {
	if sanitized, present := sanitizeOutcomeValue(value, key, 0); present {
		for index := 0; index+1 < len(args); index += 2 {
			if args[index] == key {
				args[index+1] = sanitized
				return args
			}
		}
		return append(args, key, sanitized)
	}
	return args
}

func sanitizeOutcomeValue(value any, key string, depth int) (any, bool) {
	if depth > 4 {
		return nil, false
	}
	switch typed := value.(type) {
	case nil:
		return nil, true
	case string, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, json.Number:
		return typed, true
	case time.Time:
		return typed.UTC().Format(time.RFC3339Nano), true
	case []string:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			if len(out) == 64 {
				break
			}
			out = append(out, item)
		}
		return out, true
	case []any:
		out := make([]any, 0, len(typed))
		for _, item := range typed {
			if len(out) == 64 {
				break
			}
			if sanitized, present := sanitizeOutcomeValue(item, key, depth+1); present {
				out = append(out, sanitized)
			}
		}
		return out, true
	case map[string]any:
		// The only maps admitted here are small domain summaries. In particular,
		// args, output, text and labels are never recursively logged.
		if key == "sink_failure" {
			out := map[string]any{}
			for _, member := range []string{"slot", "class", "code"} {
				if text, ok := typed[member].(string); ok {
					out[member] = text
				}
			}
			return out, true
		}
		if key != "counts" && key != "not_undone" {
			return nil, false
		}
		out := map[string]any{}
		for _, member := range keysOf(typed) {
			switch member {
			case "args", "output", "data", "settings", "text", "body", "description", "labels", "token", "secret":
				continue
			}
			if member != "item" && member != "target" && key == "not_undone" {
				continue
			}
			if sanitized, present := sanitizeOutcomeValue(typed[member], member, depth+1); present {
				out[member] = sanitized
			}
			if len(out) == 64 {
				break
			}
		}
		return out, true
	default:
		return nil, false
	}
}
