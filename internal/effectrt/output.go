package effectrt

import (
	"encoding/json"
	"errors"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// Call is one validated transition call.
type Call struct {
	Slot          string
	Target        string
	Args          map[string]any
	Timeout       time.Duration
	Key           string
	Opts          map[string]any
	OnUnavailable string
	MessageID     string
	// Callers lists, for a call made by a keyed module (EFR-27), the callers
	// whose items the call carries (EFR-16, EFR-25). Nil when the transition
	// output does not set the member.
	Callers []CarriedCaller
}

// CarriedCaller is one entry of the call member callers: the cmd_id of a
// caller whose item the call carries and the caller depth the module stored
// with that item when the runtime handed it over (event.data.caller.depth).
type CarriedCaller struct {
	CmdID string
	Depth int
}

// TimerRequest is one domain timer requested by a transition.
type TimerRequest struct {
	Name  string
	After time.Duration
}

// Reply is one keyed-module response selected by CEL.
type Reply struct {
	CmdID  string
	Status string
	Output map[string]any
	Error  *Error
}

// GroupStep is one ordered link action.
type GroupStep struct {
	Key      string         `json:"key"`
	Signal   map[string]any `json:"signal"`
	Status   string         `json:"status"`
	Reason   string         `json:"reason,omitempty"`
	Attempts int            `json:"attempts"`
}

// WrittenEffect records an external write that cannot be compensated.
type WrittenEffect struct {
	Item   string         `json:"item"`
	Target string         `json:"target"`
	Args   map[string]any `json:"args"`
}

// Group is the durable runtime-owned group state stored in data.groups[op].
type Group struct {
	Op               string           `json:"op"`
	Kind             string           `json:"kind"`
	Ticket           string           `json:"ticket"`
	Steps            []GroupStep      `json:"steps"`
	Done             []string         `json:"done"`
	State            string           `json:"state"`
	StepWait         time.Duration    `json:"-"`
	StepWaitText     string           `json:"step_wait"`
	StepWaitExplicit bool             `json:"-"`
	Write            []Call           `json:"-"`
	WriteRaw         []map[string]any `json:"write,omitempty"`
	Next             int              `json:"next"`
	WriteIndex       int              `json:"write_index"`
	WriteSlot        string           `json:"write_slot,omitempty"`
	WriteOutput      map[string]any   `json:"write_output,omitempty"`
	Written          []WrittenEffect  `json:"written,omitempty"`
	FailedStep       string           `json:"failed_step,omitempty"`
	Reason           string           `json:"reason,omitempty"`
	Undone           []string         `json:"undone"`
	NotUndone        []string         `json:"not_undone"`
	Compensating     bool             `json:"compensating"`
	UndoIndex        int              `json:"undo_index"`
	Await            string           `json:"await"`
	AwaitKey         string           `json:"await_key"`
	AwaitStep        int              `json:"await_step"`
	AwaitTimer       string           `json:"await_timer,omitempty"`
	Outcome          string           `json:"outcome,omitempty"`
}

type transitionOutput struct {
	State        string
	Data         map[string]any
	DataPresent  bool
	Calls        []Call
	Timers       []TimerRequest
	Cancel       []string
	CancelTimers []string
	Result       map[string]any
	Note         string
	Decline      string
	DeclineNote  map[string]any
	Declined     bool
	Puts         []Put
	Compacts     []Compact
	Publications []Publication
	Outcome      string
	Wait         bool
	Replies      []Reply
	Group        *Group
}

var outputMembers = map[string]bool{
	"state": true, "data": true, "calls": true, "timers": true,
	"cancel": true, "cancel_timers": true, "result": true, "note": true, "decline": true,
	"puts": true, "compact": true, "publish": true, "outcome": true,
	"wait": true, "replies": true, "group": true,
}

func parseTransitionOutput(def *Definition, value any, event Event, recordExists bool) (transitionOutput, error) {
	var out transitionOutput
	m, ok := value.(map[string]any)
	if !ok {
		return out, transitionError("transition output is not a map")
	}
	for key := range m {
		if !outputMembers[key] {
			return out, transitionError("unknown output member %s", key)
		}
	}
	if raw, exists := m["decline"]; exists {
		reason, ok := raw.(string)
		// A decline may carry two optional members: outcome (the INFO outcome
		// record the runtime logs for the decline, CMD-14 'command declined')
		// and note (a map whose entries become that record's arguments).
		// Every other member still makes the decline invalid.
		if !ok || reason == "" || event.Kind != "start" || recordExists {
			return out, transitionError("decline is valid alone on an absent-record start")
		}
		for key := range m {
			if key != "decline" && key != "outcome" && key != "note" {
				return out, transitionError("decline is valid alone on an absent-record start")
			}
		}
		if rawOutcome, hasOutcome := m["outcome"]; hasOutcome {
			outcome, ok := rawOutcome.(string)
			if !ok || outcome == "" {
				return out, transitionError("decline outcome must be a non-empty string")
			}
			out.Outcome = outcome
		}
		if rawNote, hasNote := m["note"]; hasNote {
			note, ok := rawNote.(map[string]any)
			if !ok {
				return out, transitionError("decline note must be a map")
			}
			out.DeclineNote = note
		}
		out.Decline, out.Declined = reason, true
		return out, nil
	}
	state, ok := m["state"].(string)
	if !ok || state == "" {
		return out, transitionError("output state must be a non-empty string")
	}
	if _, declared := def.States[state]; !declared {
		return out, transitionError("output state %s is not declared", state)
	}
	out.State = state
	if raw, exists := m["data"]; exists {
		data, ok := raw.(map[string]any)
		if !ok {
			return out, transitionError("data must be a map")
		}
		out.Data, out.DataPresent = data, true
	}
	if raw, exists := m["result"]; exists {
		result, ok := raw.(map[string]any)
		if !ok {
			return out, transitionError("result must be a map")
		}
		out.Result = result
	}
	if def.Terminal(state) && out.Result == nil {
		return out, transitionError("terminal state %s requires result", state)
	}
	if raw, exists := m["note"]; exists {
		note, ok := raw.(string)
		if !ok || utf8.RuneCountInString(note) > 200 {
			return out, transitionError("note must be a string of at most 200 characters")
		}
		out.Note = note
	}
	if raw, exists := m["outcome"]; exists {
		outcome, ok := raw.(string)
		if !ok || outcome == "" {
			return out, transitionError("outcome must be a non-empty string")
		}
		out.Outcome = outcome
	}
	var err error
	if raw, exists := m["calls"]; exists {
		if out.Calls, err = parseCalls(raw); err != nil {
			return out, err
		}
	}
	if raw, exists := m["timers"]; exists {
		if out.Timers, err = parseTimerRequests(raw); err != nil {
			return out, err
		}
	}
	if raw, exists := m["cancel"]; exists {
		if out.Cancel, err = stringList(raw); err != nil {
			return out, transitionError("cancel: %v", err)
		}
		seen := map[string]bool{}
		for _, slot := range out.Cancel {
			if !slotRE.MatchString(slot) || seen[slot] {
				return out, transitionError("invalid or duplicate cancel slot %q", slot)
			}
			seen[slot] = true
		}
	}
	if raw, exists := m["cancel_timers"]; exists {
		if out.CancelTimers, err = stringList(raw); err != nil {
			return out, transitionError("cancel_timers: %v", err)
		}
		seen := map[string]bool{}
		for _, name := range out.CancelTimers {
			if !validDomainTimerName(name) || seen[name] {
				return out, transitionError("invalid or duplicate cancel timer %q", name)
			}
			seen[name] = true
		}
	}
	if raw, exists := m["puts"]; exists {
		if out.Puts, err = parsePuts(raw); err != nil {
			return out, err
		}
	}
	if raw, exists := m["compact"]; exists {
		if def.Name != "link" {
			return out, transitionError("compact is allowed only for link")
		}
		if out.Compacts, err = parseCompacts(raw); err != nil {
			return out, err
		}
	}
	if raw, exists := m["publish"]; exists {
		if out.Publications, err = parsePublications(def, raw); err != nil {
			return out, err
		}
	}
	if raw, exists := m["wait"]; exists {
		wait, ok := raw.(bool)
		if !ok || !wait || event.Kind != "waiting" || !def.Callable || def.onWaitingProgram == nil {
			return out, transitionError("wait: true is valid only in callable on_waiting")
		}
		for key := range m {
			switch key {
			case "state", "wait", "data", "timers", "note", "outcome":
			default:
				return out, transitionError("wait: true allows only state, data, timers, note and outcome")
			}
		}
		out.Wait = true
	}
	if raw, exists := m["replies"]; exists {
		if !def.Keyed {
			return out, transitionError("replies require a keyed module")
		}
		if out.Replies, err = parseReplies(raw); err != nil {
			return out, err
		}
	}
	if raw, exists := m["group"]; exists {
		if out.Group, err = parseGroup(raw, event); err != nil {
			return out, err
		}
	}
	return out, nil
}

func parseCalls(raw any) ([]Call, error) {
	return parseCallList(raw, false)
}

func parseCallList(raw any, allowSequentialReuse bool) ([]Call, error) {
	list, ok := raw.([]any)
	if !ok {
		return nil, transitionError("calls must be a list")
	}
	out := make([]Call, len(list))
	seen := map[string]bool{}
	for i, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, transitionError("calls[%d] is not a map", i)
		}
		for key := range m {
			switch key {
			case "slot", "target", "args", "timeout", "key", "opts", "on_unavailable", "wait_signal_after_ms", "callers":
			default:
				return nil, transitionError("calls[%d] unknown member %s", i, key)
			}
		}
		call := Call{Args: map[string]any{}, OnUnavailable: "queue"}
		call.Slot, _ = m["slot"].(string)
		call.Target, _ = m["target"].(string)
		if !slotRE.MatchString(call.Slot) || !targetRE.MatchString(call.Target) {
			return nil, transitionError("calls[%d] has invalid slot or target", i)
		}
		if seen[call.Slot] && !allowSequentialReuse {
			return nil, transitionError("slot %s is armed twice in one transition", call.Slot)
		}
		seen[call.Slot] = true
		if rawArgs, exists := m["args"]; exists {
			args, ok := rawArgs.(map[string]any)
			if !ok {
				return nil, transitionError("calls[%d].args must be a map", i)
			}
			call.Args = args
		}
		argsJSON, err := json.Marshal(call.Args)
		if err != nil || len(argsJSON) > MaxArgsBytes {
			return nil, transitionError("calls[%d].args exceeds 64 KiB or is not JSON", i)
		}
		call.Timeout, err = outputDuration(m["timeout"])
		if err != nil || call.Timeout < time.Second || call.Timeout > 24*time.Hour {
			return nil, transitionError("calls[%d].timeout is outside 1s..24h", i)
		}
		if rawKey, exists := m["key"]; exists {
			call.Key, _ = rawKey.(string)
			if !keyedKeyRE.MatchString(call.Key) {
				return nil, transitionError("calls[%d].key has invalid keyed-module syntax", i)
			}
		}
		if rawOpts, exists := m["opts"]; exists {
			opts, ok := rawOpts.(map[string]any)
			if !ok {
				return nil, transitionError("calls[%d].opts must be a map", i)
			}
			call.Opts = opts
		}
		if threshold, exists := m["wait_signal_after_ms"]; exists {
			if call.Opts != nil {
				return nil, transitionError("calls[%d] sets waiting threshold twice", i)
			}
			call.Opts = map[string]any{"wait_signal_after_ms": threshold}
		}
		if call.Opts != nil {
			if len(call.Opts) != 1 {
				return nil, transitionError("calls[%d].opts has unknown members", i)
			}
			threshold, ok := asInt(call.Opts["wait_signal_after_ms"])
			if !ok || threshold < 0 || threshold > 60000 {
				return nil, transitionError("calls[%d] waiting threshold outside 0..60000", i)
			}
			call.Opts["wait_signal_after_ms"] = threshold
		}
		if value, exists := m["on_unavailable"]; exists {
			call.OnUnavailable, _ = value.(string)
		}
		if call.OnUnavailable != "queue" && call.OnUnavailable != "fail" {
			return nil, transitionError("calls[%d].on_unavailable must be queue or fail", i)
		}
		if rawCallers, exists := m["callers"]; exists {
			callers, err := parseCallCallers(rawCallers)
			if err != nil {
				return nil, transitionError("calls[%d].%v", i, err)
			}
			call.Callers = callers
		}
		out[i] = call
	}
	return out, nil
}

// parseCallCallers reads the call member callers: a list of
// {cmd_id, depth} objects, cmd_id a non-empty string and depth an integer of
// at least 0. Entries are returned sorted by cmd_id, one per cmd_id with the
// largest depth named for it, so that the stored slot value is deterministic.
func parseCallCallers(raw any) ([]CarriedCaller, error) {
	list, ok := raw.([]any)
	if !ok {
		return nil, errors.New("callers must be a list of {cmd_id, depth} objects")
	}
	byID := map[string]int{}
	for _, item := range list {
		entry, ok := item.(map[string]any)
		if !ok || len(entry) != 2 {
			return nil, errors.New("callers must be a list of {cmd_id, depth} objects")
		}
		id, ok := entry["cmd_id"].(string)
		if !ok || id == "" {
			return nil, errors.New("callers cmd_id must be a non-empty string")
		}
		depth, ok := asInt(entry["depth"])
		if !ok || depth < 0 || depth > 4 {
			return nil, errors.New("callers depth must be an integer from 0 to 4")
		}
		if previous, seen := byID[id]; !seen || int(depth) > previous {
			byID[id] = int(depth)
		}
	}
	out := make([]CarriedCaller, 0, len(byID))
	for id, depth := range byID {
		out = append(out, CarriedCaller{CmdID: id, Depth: depth})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CmdID < out[j].CmdID })
	return out, nil
}

func outputDuration(v any) (time.Duration, error) {
	switch d := v.(type) {
	case time.Duration:
		return d, nil
	case string:
		return time.ParseDuration(d)
	case int64:
		return time.Duration(d), nil
	default:
		return 0, errors.New("duration required")
	}
}

func validDomainTimerName(name string) bool {
	return name != "" && !strings.HasPrefix(name, "sys:") && !strings.HasPrefix(name, "slot:") && !strings.HasPrefix(name, "group:")
}

func parseTimerRequests(raw any) ([]TimerRequest, error) {
	list, ok := raw.([]any)
	if !ok {
		return nil, transitionError("timers must be a list")
	}
	out := make([]TimerRequest, len(list))
	seen := map[string]bool{}
	for i, rawItem := range list {
		m, ok := rawItem.(map[string]any)
		if !ok || len(m) != 2 {
			return nil, transitionError("timers[%d] must contain name and after", i)
		}
		name, _ := m["name"].(string)
		if !validDomainTimerName(name) || seen[name] {
			return nil, transitionError("timers[%d] has reserved or duplicate name", i)
		}
		after, err := outputDuration(m["after"])
		if err != nil || after < 0 || after > 366*24*time.Hour {
			return nil, transitionError("timers[%d].after is invalid", i)
		}
		out[i] = TimerRequest{Name: name, After: after}
		seen[name] = true
	}
	return out, nil
}

func parsePuts(raw any) ([]Put, error) {
	list, ok := raw.([]any)
	if !ok {
		return nil, transitionError("puts must be a list")
	}
	out := make([]Put, len(list))
	for i, item := range list {
		m, ok := item.(map[string]any)
		if !ok || len(m) != 4 {
			return nil, transitionError("puts[%d] must have alias, key, value and mode", i)
		}
		put := Put{}
		put.BucketAlias, _ = m["bucket_alias"].(string)
		put.Key, _ = m["key"].(string)
		put.Mode, _ = m["mode"].(string)
		put.Value, _ = m["value"].(map[string]any)
		if put.BucketAlias != "data" || put.Value == nil {
			return nil, transitionError("puts[%d] has invalid alias or value", i)
		}
		switch put.Mode {
		case "create_or_keep":
			if !strings.HasPrefix(put.Key, "member.") {
				return nil, transitionError("puts[%d] create_or_keep requires member prefix", i)
			}
		case "add_link":
			link, _ := put.Value["link"].(string)
			if !strings.HasPrefix(put.Key, "ticket.") || link == "" {
				return nil, transitionError("puts[%d] add_link requires ticket prefix and value.link", i)
			}
		default:
			return nil, transitionError("puts[%d] has invalid mode", i)
		}
		if !recordKeyRE.MatchString(put.Key) {
			return nil, transitionError("puts[%d] has invalid key", i)
		}
		out[i] = put
	}
	return out, nil
}

func parseCompacts(raw any) ([]Compact, error) {
	list, ok := raw.([]any)
	if !ok {
		return nil, transitionError("compact must be a list")
	}
	out := make([]Compact, len(list))
	for i, item := range list {
		m, ok := item.(map[string]any)
		if !ok || len(m) != 3 {
			return nil, transitionError("compact[%d] must contain link, episode and value", i)
		}
		link, _ := m["link"].(string)
		episode, _ := m["episode"].(string)
		value, err := json.Marshal(m["value"])
		if err != nil || link == "" || episode == "" || strings.Contains(link, ".") || strings.Contains(episode, ".") {
			return nil, transitionError("compact[%d] has invalid identity or value", i)
		}
		out[i] = Compact{Link: link, Episode: episode, Value: value}
	}
	return out, nil
}

func parsePublications(def *Definition, raw any) ([]Publication, error) {
	list, ok := raw.([]any)
	if !ok {
		return nil, transitionError("publish must be a list")
	}
	out := make([]Publication, len(list))
	for i, item := range list {
		m, ok := item.(map[string]any)
		if !ok || len(m) != 3 {
			return nil, transitionError("publish[%d] must contain subject, data and msg_id", i)
		}
		subject, _ := m["subject"].(string)
		msgID, _ := m["msg_id"].(string)
		data, err := json.Marshal(m["data"])
		if err != nil || subject == "" || msgID == "" || len(data) > MaxEventBytes {
			return nil, transitionError("publish[%d] has invalid subject, data or msg_id", i)
		}
		if forbiddenPublication(def, subject) {
			return nil, transitionError("publish[%d] uses reserved subject %s", i, subject)
		}
		out[i] = Publication{Subject: subject, MsgID: msgID, Data: data}
	}
	return out, nil
}

// forbiddenPublication applies EFR-4 (D-27): the runtime families are closed,
// and the synthetic hook exception aegis.in.youtrack.state is publishable only
// by a type that declares it in publishes.
func forbiddenPublication(def *Definition, subject string) bool {
	for _, prefix := range []string{"aegis.cmd.", "aegis.res.", "aegis.wait.", "aegis.timer.", "aegis.dlq."} {
		if strings.HasPrefix(subject, prefix) {
			return true
		}
	}
	if strings.HasPrefix(subject, "aegis.in.") {
		if subject != "aegis.in.youtrack.state" {
			return true
		}
		return !containsString(def.Publishes, subject)
	}
	return false
}

var moduleResultCodeRE = regexp.MustCompile(`^[a-z][a-z0-9]*(?:_[a-z0-9]+)*$`)

// moduleResultShapeError applies the EFC-3/EFC-4 producer contract to both
// ordinary terminal results and keyed replies. status is the status the caller
// receives: the declared one, or the default moduleResultStatus derives. The
// runtime adds the default outcome after validation, so an omitted
// output/outcome is valid where the caller does not require an explicit output
// object.
func moduleResultShapeError(result map[string]any, status string, requireOKOutput bool) string {
	if !validResultStatus(status) {
		return "status is invalid"
	}
	rawError, hasError := result["error"]
	hasError = hasError && rawError != nil
	if (status == "ok") == hasError {
		return "status and error disagree"
	}
	if status != "ok" {
		errorMap, ok := rawError.(map[string]any)
		if !ok {
			return "error must be a map"
		}
		class, _ := errorMap["class"].(string)
		if !validModuleErrorClass(class) {
			return "error.class is invalid"
		}
		code, _ := errorMap["code"].(string)
		if !moduleResultCodeRE.MatchString(code) {
			return "error.code is not snake_case"
		}
		return ""
	}
	rawOutput, hasOutput := result["output"]
	if !hasOutput || rawOutput == nil {
		if requireOKOutput {
			return "ok output must be an object with outcome"
		}
		return ""
	}
	output, ok := rawOutput.(map[string]any)
	if !ok {
		return "ok output must be a map"
	}
	if rawOutcome, exists := output["outcome"]; exists {
		outcome, ok := rawOutcome.(string)
		if !ok || !validModuleOutcome(outcome) {
			return "ok output.outcome is invalid"
		}
	}
	return ""
}

func validModuleErrorClass(class string) bool {
	switch class {
	case "transient", "timeout", "permanent", "invalid", "unauthorized", "limit",
		"precondition", "uncertain", "expired", "exhausted", "transition_error":
		return true
	}
	return false
}

func validModuleOutcome(outcome string) bool {
	switch outcome {
	case "complete", "partial", "skipped", "failed":
		return true
	}
	return false
}

func parseReplies(raw any) ([]Reply, error) {
	list, ok := raw.([]any)
	if !ok {
		return nil, transitionError("replies must be a list")
	}
	out := make([]Reply, len(list))
	seen := map[string]bool{}
	for i, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, transitionError("replies[%d] is not a map", i)
		}
		for key := range m {
			if key != "cmd_id" && key != "status" && key != "output" && key != "error" {
				return nil, transitionError("replies[%d] unknown member %s", i, key)
			}
		}
		reply := Reply{}
		reply.CmdID, _ = m["cmd_id"].(string)
		reply.Status, _ = m["status"].(string)
		if reply.CmdID == "" || seen[reply.CmdID] || !validResultStatus(reply.Status) {
			return nil, transitionError("replies[%d] has invalid or duplicate caller/status", i)
		}
		seen[reply.CmdID] = true
		if reason := moduleResultShapeError(m, reply.Status, true); reason != "" {
			return nil, transitionError("replies[%d] %s", i, reason)
		}
		if rawOutput, exists := m["output"]; exists && rawOutput != nil {
			reply.Output, _ = rawOutput.(map[string]any)
			if reply.Output == nil || reply.Error != nil {
				return nil, transitionError("replies[%d].output must be a map", i)
			}
		}
		if rawError, exists := m["error"]; exists && rawError != nil {
			em, ok := rawError.(map[string]any)
			if !ok {
				return nil, transitionError("replies[%d].error must be a map", i)
			}
			reply.Error = &Error{}
			reply.Error.Class, _ = em["class"].(string)
			reply.Error.Code, _ = em["code"].(string)
			reply.Error.Message, _ = em["message"].(string)
		}
		out[i] = reply
	}
	return out, nil
}

func validResultStatus(status string) bool {
	switch status {
	case "ok", "failed", "expired", "exhausted", "cancelled":
		return true
	}
	return false
}

func parseGroup(raw any, event Event) (*Group, error) {
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, transitionError("group must be a map")
	}
	for key := range m {
		switch key {
		case "op", "kind", "ticket", "steps", "step_wait", "write":
		default:
			return nil, transitionError("group unknown member %s", key)
		}
	}
	g := &Group{State: "running", Done: []string{}, Undone: []string{}, NotUndone: []string{}, Next: 0, Await: "do"}
	g.Op, _ = m["op"].(string)
	g.Kind, _ = m["kind"].(string)
	g.Ticket, _ = m["ticket"].(string)
	expectedPrefix := "grp:" + event.PID + ":" + event.ID
	if g.Op != expectedPrefix || (g.Kind != "close" && g.Kind != "relink") || g.Ticket == "" {
		return nil, transitionError("group op, kind or ticket is invalid")
	}
	g.StepWait = 10 * time.Minute
	if rawWait, exists := m["step_wait"]; exists {
		d, err := outputDuration(rawWait)
		if err != nil {
			return nil, transitionError("group.step_wait is invalid")
		}
		g.StepWait = d
		g.StepWaitExplicit = true
	}
	if g.StepWait < time.Minute || g.StepWait > time.Hour {
		return nil, transitionError("group.step_wait is outside 1m..60m")
	}
	g.StepWaitText = durationText(g.StepWait)
	steps, ok := m["steps"].([]any)
	if !ok || len(steps) == 0 {
		return nil, transitionError("group.steps must be a non-empty list")
	}
	seen := map[string]bool{}
	for i, rawStep := range steps {
		sm, ok := rawStep.(map[string]any)
		if !ok || len(sm) != 2 {
			return nil, transitionError("group.steps[%d] must contain key and signal", i)
		}
		step := GroupStep{Status: "pending"}
		step.Key, _ = sm["key"].(string)
		step.Signal, _ = sm["signal"].(map[string]any)
		if step.Key == "" || step.Signal == nil || seen[step.Key] {
			return nil, transitionError("group.steps[%d] has invalid key or signal", i)
		}
		seen[step.Key] = true
		step.Signal = cloneMap(step.Signal)
		step.Signal["op"] = g.Op
		g.Steps = append(g.Steps, step)
	}
	if rawWrite, exists := m["write"]; exists {
		calls, err := parseCallList(rawWrite, true)
		if err != nil {
			return nil, transitionError("group.write: %v", err)
		}
		g.Write = calls
		for _, call := range calls {
			callJSON, _ := json.Marshal(map[string]any{
				"slot": call.Slot, "target": call.Target, "args": call.Args,
				"timeout": durationText(call.Timeout), "key": call.Key,
				"opts": call.Opts, "on_unavailable": call.OnUnavailable,
			})
			var stored map[string]any
			_ = json.Unmarshal(callJSON, &stored)
			g.WriteRaw = append(g.WriteRaw, stored)
		}
	}
	return g, nil
}

func groupFromMap(raw any) (*Group, error) {
	b, err := json.Marshal(raw)
	if err != nil {
		return nil, err
	}
	var g Group
	if err := json.Unmarshal(b, &g); err != nil {
		return nil, err
	}
	if g.StepWaitText != "" {
		g.StepWait, err = time.ParseDuration(g.StepWaitText)
		if err != nil {
			return nil, err
		}
	}
	for _, rawCall := range g.WriteRaw {
		call := Call{Args: map[string]any{}, OnUnavailable: "queue"}
		call.Slot, _ = rawCall["slot"].(string)
		call.Target, _ = rawCall["target"].(string)
		call.Args, _ = rawCall["args"].(map[string]any)
		call.Key, _ = rawCall["key"].(string)
		call.Opts, _ = rawCall["opts"].(map[string]any)
		call.OnUnavailable, _ = rawCall["on_unavailable"].(string)
		call.Timeout, err = outputDuration(rawCall["timeout"])
		if err != nil {
			return nil, err
		}
		g.Write = append(g.Write, call)
	}
	return &g, nil
}

func groupToMap(g *Group) map[string]any {
	b, err := json.Marshal(g)
	if err != nil {
		return nil
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		return nil
	}
	return out
}
