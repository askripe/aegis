// Package logcheck is a test helper for the closed structured-log vocabulary.
// It checks that each line is one JSON object with the required common fields
// and the level and fields assigned to its message.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
package logcheck

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
)

// Row describes the level, required keys, and optional keys of one log message.
type Row struct {
	Level    string
	Keys     []string
	Optional []string
}

// Table is the full structured-log vocabulary, keyed by msg.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
var Table = map[string]Row{
	"NATS connect attempt failed":                 {Level: "WARN", Keys: []string{"url", "attempt", "error"}},
	"NATS connected":                              {Level: "INFO", Keys: []string{"url"}},
	"store ready":                                 {Level: "INFO", Keys: []string{"store", "kind", "created"}},
	"store property differs":                      {Level: "WARN", Keys: []string{"store", "property", "want", "have"}},
	"consumer started":                            {Level: "INFO", Keys: []string{"consumer", "subject"}},
	"listening":                                   {Level: "INFO", Keys: []string{"address"}},
	"webhook stored":                              {Level: "INFO", Keys: []string{"status", "record", "alerts", "events"}},
	"webhook refused":                             {Level: "WARN", Keys: []string{"status", "error"}, Optional: []string{"record"}},
	"alert linked":                                {Level: "INFO", Keys: []string{"consumer", "seq", "link", "episode", "opened"}},
	"alert not linked":                            {Level: "INFO", Keys: []string{"consumer", "seq", "link", "state"}},
	"ticket created":                              {Level: "INFO", Keys: []string{"consumer", "seq", "link", "episode", "ticket"}},
	"comment added":                               {Level: "INFO", Keys: []string{"consumer", "seq", "link", "episode", "ticket"}},
	"ticket skipped":                              {Level: "INFO", Keys: []string{"consumer", "seq", "link", "state"}},
	"youtrack webhook published":                  {Level: "INFO", Keys: []string{"status", "event"}},
	"closure skipped":                             {Level: "INFO", Keys: []string{"consumer", "seq", "state"}},
	"link closed":                                 {Level: "INFO", Keys: []string{"consumer", "seq", "issue", "link", "episode", "ticket"}},
	"closure published":                           {Level: "INFO", Keys: []string{"consumer", "seq", "link", "episode", "ticket"}},
	"HTTP server error":                           {Level: "WARN", Keys: []string{"error"}},
	"NATS connection lost":                        {Level: "WARN", Keys: []string{"error"}},
	"NATS connection restored":                    {Level: "INFO", Keys: []string{"url"}},
	"NATS async error":                            {Level: "WARN", Keys: []string{"error"}, Optional: []string{"subject"}},
	"consumer pull error":                         {Level: "WARN", Keys: []string{"consumer", "error"}},
	"consumer loop stopped":                       {Level: "ERROR", Keys: []string{"consumer", "error"}},
	"consumer message without metadata":           {Level: "ERROR", Keys: []string{"consumer", "subject"}},
	"consumer ack failed":                         {Level: "WARN", Keys: []string{"consumer", "seq", "error"}},
	"consumer term failed":                        {Level: "WARN", Keys: []string{"consumer", "seq", "error"}},
	"handler failed, message will be redelivered": {Level: "WARN", Keys: []string{"consumer", "seq", "delivery", "error"}},
	"message abandoned":                           {Level: "ERROR", Keys: []string{"consumer", "seq", "delivery", "error"}},
	"stopping":                                    {Level: "INFO", Keys: []string{"signal"}},
	"HTTP serve":                                  {Level: "ERROR", Keys: []string{"error"}},
	"HTTP shutdown":                               {Level: "WARN", Keys: []string{"error"}},
	"stopped":                                     {Level: "INFO"},
	"stopped before start completed":              {Level: "INFO", Keys: []string{"signal"}},
	"start failed":                                {Level: "ERROR", Keys: []string{"error"}},
	"stopped on error":                            {Level: "ERROR", Keys: []string{"error"}},
}

// Line is one parsed log line.
type Line struct {
	Msg    string
	Level  string
	Fields map[string]any
}

// Parse parses one line; it fails unless the line is one JSON object with the
// string keys time, level and msg.
func Parse(line []byte) (Line, error) {
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return Line{}, fmt.Errorf("not a JSON object: %q: %v", line, err)
	}
	if dec.More() {
		return Line{}, fmt.Errorf("more than one JSON value: %q", line)
	}
	for _, k := range []string{"time", "level", "msg"} {
		if _, ok := m[k].(string); !ok {
			return Line{}, fmt.Errorf("no string %q: %q", k, line)
		}
	}
	return Line{Msg: m["msg"].(string), Level: m["level"].(string), Fields: m}, nil
}

// Check fails unless line belongs to the structured-log vocabulary: its msg is
// known, its level matches, and its non-common keys are required or optional.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
func Check(line []byte) error {
	l, err := Parse(line)
	if err != nil {
		return err
	}
	row, ok := Table[l.Msg]
	if !ok {
		return fmt.Errorf("msg %q is not in the IF-20 table: %s", l.Msg, line)
	}
	if l.Level != row.Level {
		return fmt.Errorf("msg %q has level %s, want %s: %s", l.Msg, l.Level, row.Level, line)
	}
	var keys []string
	for k := range l.Fields {
		if k != "time" && k != "level" && k != "msg" {
			keys = append(keys, k)
		}
	}
	for _, k := range row.Keys {
		if !slices.Contains(keys, k) {
			return fmt.Errorf("msg %q has no key %q: %s", l.Msg, k, line)
		}
	}
	for _, k := range keys {
		if !slices.Contains(row.Keys, k) && !slices.Contains(row.Optional, k) {
			return fmt.Errorf("msg %q has key %q, which its IF-20 row does not list: %s", l.Msg, k, line)
		}
	}
	return nil
}

// CheckAll checks every non-empty line of output and returns one error per bad line.
func CheckAll(output string) []error {
	var errs []error
	for _, line := range Lines(output) {
		if err := Check([]byte(line)); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

// Lines splits output into its non-empty lines.
func Lines(output string) []string {
	var out []string
	for _, l := range strings.Split(output, "\n") {
		if strings.TrimSpace(l) != "" {
			out = append(out, l)
		}
	}
	return out
}

// Msgs returns the msg of every line of output, in order; a line that does not
// parse gives "?".
func Msgs(output string) []string {
	var out []string
	for _, line := range Lines(output) {
		l, err := Parse([]byte(line))
		if err != nil {
			out = append(out, "?")
			continue
		}
		out = append(out, l.Msg)
	}
	return out
}

// Find returns the parsed lines of output whose msg is msg.
func Find(output, msg string) []Line {
	var out []Line
	for _, line := range Lines(output) {
		l, err := Parse([]byte(line))
		if err == nil && l.Msg == msg {
			out = append(out, l)
		}
	}
	return out
}

// Keys returns the sorted keys of l besides time, level and msg.
func (l Line) Keys() []string {
	var keys []string
	for k := range l.Fields {
		if k != "time" && k != "level" && k != "msg" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

// String returns the value of key as text ("" when absent).
func (l Line) String(key string) string {
	v, ok := l.Fields[key]
	if !ok {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case json.Number:
		return x.String()
	default:
		b, _ := json.Marshal(x)
		return string(b)
	}
}
