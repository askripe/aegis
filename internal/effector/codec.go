package effector

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// ErrResultTooLarge asks the callee to truncate output or finish limit/too_large.
var ErrResultTooLarge = errors.New("effector: result exceeds 256 KiB")

// CodecError is a safe envelope rejection. CmdID and ReplyTo are recovered when
// possible so Processor can produce the EFC-13 invalid result.
type CodecError struct {
	CmdID   string
	ReplyTo string
	Class   ErrorClass
	Code    string
	Message string
}

func (e *CodecError) Error() string { return e.Message }

// durationMS is the canonical integer-millisecond duration representation.
type durationMS time.Duration

func (d durationMS) MarshalJSON() ([]byte, error) {
	return []byte(strconv.FormatInt(time.Duration(d).Milliseconds(), 10)), nil
}

func (d *durationMS) UnmarshalJSON(data []byte) error {
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		return fmt.Errorf("duration is required")
	}
	if data[0] == '"' {
		var text string
		if err := json.Unmarshal(data, &text); err != nil {
			return fmt.Errorf("invalid duration")
		}
		value, err := time.ParseDuration(text)
		if err != nil || value < 0 || value%time.Millisecond != 0 {
			return fmt.Errorf("invalid duration")
		}
		*d = durationMS(value)
		return nil
	}
	var millis json.Number
	if err := json.Unmarshal(data, &millis); err != nil {
		return fmt.Errorf("invalid duration")
	}
	value, err := strconv.ParseInt(millis.String(), 10, 64)
	if err != nil || value < 0 || value > int64((time.Duration(1<<63-1))/time.Millisecond) {
		return fmt.Errorf("invalid duration")
	}
	*d = durationMS(time.Duration(value) * time.Millisecond)
	return nil
}

type retryWire struct {
	MaxAttempts int        `json:"max_attempts"`
	Backoff     durationMS `json:"backoff"`
	BackoffMax  durationMS `json:"backoff_max"`
}

type commandWire struct {
	V         int             `json:"v"`
	Kind      string          `json:"kind"`
	CmdID     string          `json:"cmd_id"`
	EffectKey string          `json:"effect_key"`
	Corr      string          `json:"corr"`
	Target    string          `json:"target"`
	Op        string          `json:"op"`
	Caller    Caller          `json:"caller"`
	ReplyTo   string          `json:"reply_to"`
	Args      json.RawMessage `json:"args"`
	IssuedAt  string          `json:"issued_at"`
	NotAfter  string          `json:"not_after"`
	Retry     retryWire       `json:"retry"`
	Opts      json.RawMessage `json:"opts,omitempty"`
}

type resultWire struct {
	V          int             `json:"v"`
	Kind       string          `json:"kind"`
	CmdID      string          `json:"cmd_id"`
	EffectKey  string          `json:"effect_key"`
	Corr       string          `json:"corr"`
	Target     string          `json:"target"`
	Op         string          `json:"op"`
	Caller     Caller          `json:"caller"`
	Status     Status          `json:"status"`
	Output     json.RawMessage `json:"output"`
	Error      json.RawMessage `json:"error"`
	Attempts   int             `json:"attempts"`
	FinishedAt string          `json:"finished_at"`
}

var commandFields = []string{"v", "kind", "cmd_id", "effect_key", "corr", "target", "op", "caller", "reply_to", "args", "issued_at", "not_after", "retry"}
var resultFields = []string{"v", "kind", "cmd_id", "effect_key", "corr", "target", "op", "caller", "status", "output", "error", "attempts", "finished_at"}

func formatTime(t time.Time) string { return t.UTC().Format(utcMillisLayout) }

func parseTime(text string) (time.Time, error) {
	if text != formatTime(parseTimeIgnoringError(text)) {
		return time.Time{}, fmt.Errorf("timestamp is not RFC 3339 UTC milliseconds")
	}
	return time.Parse(utcMillisLayout, text)
}

func parseTimeIgnoringError(text string) time.Time {
	t, _ := time.Parse(utcMillisLayout, text)
	return t
}

func objectFields(data []byte) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&fields); err != nil || fields == nil {
		return nil, fmt.Errorf("one JSON object required")
	}
	if err := ensureJSONEnd(dec); err != nil {
		return nil, err
	}
	if err := rejectDuplicateKeys(data); err != nil {
		return nil, err
	}
	return fields, nil
}

func ensureJSONEnd(dec *json.Decoder) error {
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("multiple JSON values")
		}
		return err
	}
	return nil
}

// rejectDuplicateKeys walks every object so closed envelopes and nested caller,
// retry, opts and args objects cannot hide a second value behind map decoding.
func rejectDuplicateKeys(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := scanJSONValue(dec); err != nil {
		return err
	}
	return ensureJSONEnd(dec)
}

func scanJSONValue(dec *json.Decoder) error {
	token, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for dec.More() {
			keyToken, err := dec.Token()
			if err != nil {
				return err
			}
			key := keyToken.(string)
			if _, exists := seen[key]; exists {
				return fmt.Errorf("duplicate object member")
			}
			seen[key] = struct{}{}
			if err := scanJSONValue(dec); err != nil {
				return err
			}
		}
		_, err = dec.Token()
		return err
	case '[':
		for dec.More() {
			if err := scanJSONValue(dec); err != nil {
				return err
			}
		}
		_, err = dec.Token()
		return err
	default:
		return fmt.Errorf("unexpected JSON delimiter")
	}
}

func strictDecode(data []byte, out any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	if err := dec.Decode(out); err != nil {
		return err
	}
	return ensureJSONEnd(dec)
}

func requireFields(fields map[string]json.RawMessage, required []string, optional ...string) error {
	allowed := make(map[string]struct{}, len(required)+len(optional))
	for _, name := range required {
		allowed[name] = struct{}{}
		if _, ok := fields[name]; !ok {
			return fmt.Errorf("missing member %s", name)
		}
	}
	for _, name := range optional {
		allowed[name] = struct{}{}
	}
	for name := range fields {
		if _, ok := allowed[name]; !ok {
			return fmt.Errorf("unknown member %s", name)
		}
	}
	return nil
}

func recoverCommandAddress(data []byte) (cmdID, replyTo string) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil {
		return "", ""
	}
	_ = json.Unmarshal(fields["cmd_id"], &cmdID)
	_ = json.Unmarshal(fields["reply_to"], &replyTo)
	return strings.TrimSpace(cmdID), strings.TrimSpace(replyTo)
}

func commandCodecError(err error, class ErrorClass, code string) *CodecError {
	return &CodecError{Class: class, Code: code, Message: code + ": " + safeCodecCause(err)}
}

func safeCodecCause(err error) string {
	if err == nil {
		return "invalid command"
	}
	// Decoder errors contain no payload values; keep only their bounded text.
	text := err.Error()
	if len(text) > 240 {
		text = text[:240]
	}
	return text
}

// DecodeCommand validates the exact closed envelope and its nested frames.
func DecodeCommand(data []byte) (Command, error) {
	var zero Command
	cmdID, replyTo := recoverCommandAddress(data)
	fail := func(err error, class ErrorClass, code string) (Command, error) {
		e := commandCodecError(err, class, code)
		e.CmdID, e.ReplyTo = cmdID, replyTo
		return zero, e
	}
	if len(data) == 0 || len(data) > MaxCommandBytes {
		return fail(fmt.Errorf("command size outside 1..%d", MaxCommandBytes), ClassInvalid, CodeInvalidEnvelope)
	}
	fields, err := objectFields(data)
	if err != nil {
		return fail(err, ClassInvalid, CodeInvalidEnvelope)
	}
	if err := requireFields(fields, commandFields, "opts"); err != nil {
		return fail(err, ClassInvalid, CodeInvalidEnvelope)
	}
	if raw, present := fields["opts"]; present {
		var optsFields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &optsFields); err != nil || optsFields == nil {
			return fail(fmt.Errorf("opts must be an object"), ClassInvalid, CodeArgsSchema)
		}
		if err := requireFields(optsFields, []string{"wait_signal_after_ms"}); err != nil {
			return fail(err, ClassInvalid, CodeArgsSchema)
		}
	}
	var wire commandWire
	if err := strictDecode(data, &wire); err != nil {
		code := CodeInvalidEnvelope
		if strings.Contains(err.Error(), "opts") {
			code = CodeArgsSchema
		}
		return fail(err, ClassInvalid, code)
	}
	var args map[string]any
	argsDecoder := json.NewDecoder(bytes.NewReader(wire.Args))
	argsDecoder.UseNumber()
	if err := argsDecoder.Decode(&args); err != nil || args == nil || len(wire.Args) > MaxArgsBytes {
		return fail(fmt.Errorf("args must be an object of at most %d bytes", MaxArgsBytes), ClassInvalid, CodeArgsSchema)
	}
	issuedAt, err := parseTime(wire.IssuedAt)
	if err != nil {
		return fail(err, ClassInvalid, CodeInvalidEnvelope)
	}
	notAfter, err := parseTime(wire.NotAfter)
	if err != nil {
		return fail(err, ClassInvalid, CodeInvalidEnvelope)
	}
	cmd := Command{
		V: wire.V, Kind: wire.Kind, CmdID: wire.CmdID, EffectKey: wire.EffectKey,
		Corr: wire.Corr, Target: wire.Target, Op: wire.Op, Caller: wire.Caller,
		ReplyTo: wire.ReplyTo, Args: args, IssuedAt: issuedAt, NotAfter: notAfter,
		Retry: Retry{MaxAttempts: wire.Retry.MaxAttempts, Backoff: time.Duration(wire.Retry.Backoff), BackoffMax: time.Duration(wire.Retry.BackoffMax)},
	}
	if len(wire.Opts) != 0 && !bytes.Equal(wire.Opts, []byte("null")) {
		var opts CommandOptions
		if err := strictDecode(wire.Opts, &opts); err != nil || opts.WaitSignalAfterMS < 0 || opts.WaitSignalAfterMS > 60000 {
			return fail(fmt.Errorf("wait_signal_after_ms outside 0..60000"), ClassInvalid, CodeArgsSchema)
		}
		cmd.Opts = &opts
	}
	if err := validateCommand(cmd); err != nil {
		code := CodeInvalidEnvelope
		if strings.Contains(err.Error(), "retry") {
			code = CodeArgsSchema
		}
		return fail(err, ClassInvalid, code)
	}
	return cmd, nil
}

func validateCommand(cmd Command) error {
	switch {
	case cmd.V != 1, cmd.Kind != "command":
		return fmt.Errorf("invalid command version or kind")
	case strings.TrimSpace(cmd.CmdID) == "", strings.TrimSpace(cmd.EffectKey) == "", strings.TrimSpace(cmd.Corr) == "":
		return fmt.Errorf("command identifiers are required")
	case !namePattern.MatchString(cmd.Target), !namePattern.MatchString(cmd.Op):
		return fmt.Errorf("invalid target or operation")
	case !namePattern.MatchString(cmd.Caller.Type), strings.TrimSpace(cmd.Caller.PID) == "", strings.TrimSpace(cmd.Caller.Slot) == "":
		return fmt.Errorf("invalid caller")
	case cmd.Caller.Gen < 0, cmd.Caller.Depth < 0:
		return fmt.Errorf("invalid caller generation or depth")
	case cmd.ReplyTo != resultSubject(cmd.Caller.Type):
		return fmt.Errorf("reply_to does not match caller type")
	case cmd.Args == nil:
		return fmt.Errorf("args must be an object")
	case cmd.Retry.MaxAttempts < 1 || cmd.Retry.MaxAttempts > 20:
		return fmt.Errorf("retry max_attempts outside 1..20")
	case cmd.Retry.Backoff < 0 || cmd.Retry.BackoffMax < cmd.Retry.Backoff:
		return fmt.Errorf("retry backoff bounds are invalid")
	case cmd.IssuedAt.IsZero() || cmd.NotAfter.IsZero():
		return fmt.Errorf("command timestamps are required")
	case cmd.Opts != nil && (cmd.Opts.WaitSignalAfterMS < 0 || cmd.Opts.WaitSignalAfterMS > 60000):
		return fmt.Errorf("retry opts wait threshold is invalid")
	}
	return nil
}

// EncodeCommand returns the canonical closed JSON frame.
func EncodeCommand(cmd Command) ([]byte, error) {
	if err := validateCommand(cmd); err != nil {
		return nil, err
	}
	args, err := json.Marshal(cmd.Args)
	if err != nil {
		return nil, fmt.Errorf("effector: encode args: %w", err)
	}
	if len(args) > MaxArgsBytes {
		return nil, fmt.Errorf("effector: args exceed %d bytes", MaxArgsBytes)
	}
	wire := commandWire{
		V: 1, Kind: "command", CmdID: cmd.CmdID, EffectKey: cmd.EffectKey,
		Corr: cmd.Corr, Target: cmd.Target, Op: cmd.Op, Caller: cmd.Caller,
		ReplyTo: cmd.ReplyTo, Args: args, IssuedAt: formatTime(cmd.IssuedAt),
		NotAfter: formatTime(cmd.NotAfter),
		Retry:    retryWire{MaxAttempts: cmd.Retry.MaxAttempts, Backoff: durationMS(cmd.Retry.Backoff), BackoffMax: durationMS(cmd.Retry.BackoffMax)},
	}
	if cmd.Opts != nil {
		wire.Opts, _ = json.Marshal(cmd.Opts)
	}
	data, err := json.Marshal(wire)
	if err != nil {
		return nil, err
	}
	if len(data) > MaxCommandBytes {
		return nil, fmt.Errorf("effector: command exceeds %d bytes", MaxCommandBytes)
	}
	return data, nil
}

func validErrorClass(class ErrorClass) bool {
	switch class {
	case ClassTransient, ClassTimeout, ClassPermanent, ClassInvalid, ClassUnauthorized,
		ClassLimit, ClassPrecondition, ClassUncertain, ClassExpired, ClassExhausted, ClassTransitionError:
		return true
	default:
		return false
	}
}

func validateError(e *Error) error {
	if e == nil || !validErrorClass(e.Class) || !codePattern.MatchString(e.Code) || strings.TrimSpace(e.Message) == "" {
		return fmt.Errorf("invalid result error")
	}
	return nil
}

func validOutcome(outcome string) bool {
	switch outcome {
	case "ok", "empty", "not_found", "complete", "partial", "skipped", "failed",
		"found", "absent", "page", "stored":
		return true
	default:
		return false
	}
}

func validateResult(result Result) error {
	switch {
	case result.V != 1, result.Kind != "result":
		return fmt.Errorf("invalid result version or kind")
	case result.CmdID == "", result.EffectKey == "", result.Corr == "", !namePattern.MatchString(result.Target), !namePattern.MatchString(result.Op):
		return fmt.Errorf("invalid result identity")
	case result.Attempts < 0, result.FinishedAt.IsZero():
		return fmt.Errorf("invalid result accounting")
	}
	switch result.Status {
	case StatusOK:
		if result.Error != nil || result.Output == nil || !validOutcome(fmt.Sprint(result.Output["outcome"])) {
			return fmt.Errorf("successful result requires a documented output outcome and null error")
		}
	case StatusFailed, StatusExpired, StatusExhausted, StatusCancelled:
		if result.Output != nil || validateError(result.Error) != nil {
			return fmt.Errorf("failed result requires null output and a valid error")
		}
		if result.Status == StatusExpired && result.Error.Class != ClassExpired {
			return fmt.Errorf("expired status requires expired class")
		}
		if result.Status == StatusExhausted && result.Error.Class != ClassExhausted {
			return fmt.Errorf("exhausted status requires exhausted class")
		}
	default:
		return fmt.Errorf("unknown result status")
	}
	return nil
}

// EncodeResult returns the canonical result or ErrResultTooLarge.
func EncodeResult(result Result) ([]byte, error) {
	if err := validateResult(result); err != nil {
		return nil, err
	}
	var output, failure json.RawMessage
	var err error
	if result.Output != nil {
		output, err = json.Marshal(result.Output)
		if err != nil {
			return nil, err
		}
	} else {
		output = json.RawMessage("null")
	}
	if result.Error != nil {
		failure, err = json.Marshal(result.Error)
		if err != nil {
			return nil, err
		}
	} else {
		failure = json.RawMessage("null")
	}
	wire := resultWire{V: 1, Kind: "result", CmdID: result.CmdID, EffectKey: result.EffectKey,
		Corr: result.Corr, Target: result.Target, Op: result.Op, Caller: result.Caller,
		Status: result.Status, Output: output, Error: failure, Attempts: result.Attempts, FinishedAt: formatTime(result.FinishedAt)}
	data, err := json.Marshal(wire)
	if err != nil {
		return nil, err
	}
	if len(data) > MaxResultBytes {
		return nil, ErrResultTooLarge
	}
	return data, nil
}

// DecodeResult validates a stored or received complete result.
func DecodeResult(data []byte) (Result, error) {
	var zero Result
	if len(data) == 0 || len(data) > MaxResultBytes {
		return zero, fmt.Errorf("effector: invalid result size")
	}
	fields, err := objectFields(data)
	if err != nil {
		return zero, err
	}
	if err := requireFields(fields, resultFields); err != nil {
		return zero, err
	}
	var wire resultWire
	if err := strictDecode(data, &wire); err != nil {
		return zero, err
	}
	finished, err := parseTime(wire.FinishedAt)
	if err != nil {
		return zero, err
	}
	result := Result{V: wire.V, Kind: wire.Kind, CmdID: wire.CmdID, EffectKey: wire.EffectKey,
		Corr: wire.Corr, Target: wire.Target, Op: wire.Op, Caller: wire.Caller,
		Status: wire.Status, Attempts: wire.Attempts, FinishedAt: finished}
	if !bytes.Equal(wire.Output, []byte("null")) {
		dec := json.NewDecoder(bytes.NewReader(wire.Output))
		dec.UseNumber()
		if err := dec.Decode(&result.Output); err != nil || result.Output == nil {
			return zero, fmt.Errorf("result output must be an object or null")
		}
	}
	if !bytes.Equal(wire.Error, []byte("null")) {
		if err := strictDecode(wire.Error, &result.Error); err != nil {
			return zero, err
		}
	}
	if err := validateResult(result); err != nil {
		return zero, err
	}
	return result, nil
}

// Recheck is the EFC-19 reconciliation request.
type Recheck struct {
	V      int       `json:"v"`
	Kind   string    `json:"kind"`
	Target string    `json:"target"`
	CmdID  string    `json:"cmd_id"`
	By     string    `json:"by"`
	At     time.Time `json:"-"`
}

// DecodeRecheck validates a recheck before any marker lookup.
func DecodeRecheck(data []byte) (Recheck, error) {
	var wire struct {
		V      int    `json:"v"`
		Kind   string `json:"kind"`
		Target string `json:"target"`
		CmdID  string `json:"cmd_id"`
		By     string `json:"by"`
		At     string `json:"at"`
	}
	if len(data) > MaxWaitingBytes {
		return Recheck{}, fmt.Errorf("effector: recheck too large")
	}
	fields, err := objectFields(data)
	if err != nil {
		return Recheck{}, err
	}
	if err := requireFields(fields, []string{"v", "kind", "target", "cmd_id", "by", "at"}); err != nil {
		return Recheck{}, err
	}
	if err := strictDecode(data, &wire); err != nil {
		return Recheck{}, err
	}
	at, err := parseTime(wire.At)
	if err != nil {
		return Recheck{}, err
	}
	request := Recheck{V: wire.V, Kind: wire.Kind, Target: wire.Target, CmdID: wire.CmdID, By: wire.By, At: at}
	if request.V != 1 || request.Kind != "recheck" || !namePattern.MatchString(request.Target) || request.CmdID == "" || request.By == "" {
		return Recheck{}, fmt.Errorf("effector: invalid recheck")
	}
	return request, nil
}

// EncodeDeadLetter wraps a command and result without adding error text,
// credentials, headers or upstream bodies. A malformed non-JSON command is null.
func EncodeDeadLetter(command json.RawMessage, result *Result) ([]byte, error) {
	if len(command) == 0 || !json.Valid(command) {
		command = json.RawMessage("null")
	}
	var encodedResult json.RawMessage = json.RawMessage("null")
	if result != nil {
		data, err := EncodeResult(*result)
		if err != nil {
			return nil, err
		}
		encodedResult = data
	}
	return json.Marshal(struct {
		Command json.RawMessage `json:"command"`
		Result  json.RawMessage `json:"result"`
	}{Command: command, Result: encodedResult})
}
