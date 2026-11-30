package effectrt

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/celenv"
)

func formatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

func parseTime(v any) (time.Time, bool) {
	s, ok := v.(string)
	if !ok || s == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	return t, err == nil
}

func hashPrefix(text string, n int) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])[:n]
}

// ProcessID returns the 32-character identity of a root process.
func ProcessID(processType, key string) string { return hashPrefix(processType+"\n"+key, 32) }

// ModuleID returns the identity of an ordinary process-module invocation.
func ModuleID(commandID string) string { return hashPrefix(commandID, 32) }

// KeyedModuleID returns the stable shared identity of a keyed module.
func KeyedModuleID(module, key string) string { return hashPrefix(module+"\n"+key, 32) }

// TimerID returns the deterministic durable timer identity.
func TimerID(pid, name string, generation int) string {
	return hashPrefix(pid+"\n"+name+"\n"+strconv.Itoa(generation), 40)
}

func canonicalJSON(v any) ([]byte, error) {
	return json.Marshal(v)
}

// CommandIdentity derives both deterministic identities from canonical args.
func CommandIdentity(pid, slot string, generation int, subjectSuffix string, args map[string]any) (cmdID, effectKey string, err error) {
	canonical, err := canonicalJSON(args)
	if err != nil {
		return "", "", err
	}
	gen := strconv.Itoa(generation)
	cmdID = hashPrefix(pid+"\n"+slot+"\n"+gen+"\n"+subjectSuffix+"\n"+string(canonical), 40)
	effectKey = hashPrefix(pid+"\n"+slot+"\n"+subjectSuffix+"\n"+string(canonical), 40)
	return cmdID, effectKey, nil
}

func decodeJSON(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("multiple JSON values")
		}
		return nil, err
	}
	return normalizeNumbers(v), nil
}

func decodeObject(data []byte) (map[string]any, error) {
	v, err := decodeJSON(data)
	if err != nil {
		return nil, err
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("JSON payload is not an object")
	}
	return m, nil
}

func normalizeNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return i
			}
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil && !math.IsInf(f, 0) && !math.IsNaN(f) {
			return f
		}
		return s
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = normalizeNumbers(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = normalizeNumbers(x[i])
		}
		return out
	default:
		return v
	}
}

func cloneRecord(r *Record) (*Record, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	var out Record
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	out.revision = r.revision
	out.location = r.location
	return &out, nil
}

func cloneHeaders(headers map[string]string) map[string]string {
	if len(headers) == 0 {
		return nil
	}
	out := make(map[string]string, len(headers))
	for key, value := range headers {
		out[key] = value
	}
	return out
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	b, err := json.Marshal(m)
	if err != nil {
		return map[string]any{}
	}
	var out map[string]any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		return map[string]any{}
	}
	return normalizeNumbers(out).(map[string]any)
}

func jsonNative(value any) (any, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var decoded any
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	if err := decoder.Decode(&decoded); err != nil {
		return nil, err
	}
	return normalizeNumbers(decoded), nil
}

func slotsForCEL(slots map[string]*Slot) (map[string]any, error) {
	value, err := jsonNative(slots)
	if err != nil {
		return nil, err
	}
	out, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("slots are not an object")
	}
	return out, nil
}

func asInt(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n), true
		}
	case float64:
		if n == math.Trunc(n) && n >= math.MinInt64 && n <= math.MaxInt64 {
			return int64(n), true
		}
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	}
	return 0, false
}

func keysOf(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func stringList(v any) ([]string, error) {
	l, ok := v.([]any)
	if !ok {
		return nil, errors.New("must be a list")
	}
	out := make([]string, len(l))
	for i, e := range l {
		s, ok := e.(string)
		if !ok {
			return nil, fmt.Errorf("element %d is not a string", i)
		}
		out[i] = s
	}
	return out, nil
}

func nativeCEL(v celenv.Value) (any, error) {
	if v.IsNull() {
		return nil, nil
	}
	if s, ok := v.AsString(); ok {
		return s, nil
	}
	if b, ok := v.AsBool(); ok {
		return b, nil
	}
	if i, ok := v.AsInt(); ok {
		return i, nil
	}
	if d, ok := v.AsDuration(); ok {
		return d, nil
	}
	if t, ok := v.AsTimestamp(); ok {
		return t, nil
	}
	if m, ok := v.AsMap(); ok {
		out := map[string]any{}
		for k, e := range m {
			n, err := nativeCEL(e)
			if err != nil {
				return nil, fmt.Errorf("member %s: %w", k, err)
			}
			out[k] = n
		}
		return out, nil
	}
	if l, ok := v.AsList(); ok {
		out := make([]any, len(l))
		for i, e := range l {
			n, err := nativeCEL(e)
			if err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
			out[i] = n
		}
		return out, nil
	}
	return v.Native()
}

func celVars(v map[string]any) (celenv.Vars, error) {
	out := make(celenv.Vars, len(v))
	for k, n := range v {
		value, err := celenv.FromNative(n)
		if err != nil {
			return nil, fmt.Errorf("CEL input %s: %w", k, err)
		}
		out[k] = value
	}
	return out, nil
}

func transitionError(format string, args ...any) error {
	return fmt.Errorf("transition_error: "+format, args...)
}

func isTransitionError(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "transition_error:")
}

func safeMessage(_ error) string {
	// Validation errors often contain transition-controlled member names, states
	// or values. Do not echo any part of them into a terminal result: the class
	// and code carry the machine-readable diagnosis without risking a secret.
	return "transition_error"
}

// headerValue returns the value of the application header name, matched
// without regard to case as NATS header names may arrive in either form.
func headerValue(headers map[string]string, name string) string {
	if value, ok := headers[name]; ok {
		return value
	}
	for key, value := range headers {
		if strings.EqualFold(key, name) {
			return value
		}
	}
	return ""
}
