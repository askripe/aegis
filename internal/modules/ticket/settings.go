package ticket

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/askripe/aegis/internal/celenv"
	"gopkg.in/yaml.v3"
)

const (
	DefaultCreateRetries   = 3
	DefaultMaxCommentParts = 4
)

// Settings is the closed ticket.yaml document. Text duration members are
// converted for validation and retained for CEL's duration(...) conversion.
type Settings struct {
	Project          string            `yaml:"project" json:"project"`
	Fields           map[string]string `yaml:"fields" json:"fields"`
	CreateDeadline   string            `yaml:"create_deadline" json:"create_deadline"`
	CreateRetryAfter string            `yaml:"create_retry_after" json:"create_retry_after"`
	CreateRetries    *int              `yaml:"create_retries" json:"create_retries"`
	MaxCommentParts  *int              `yaml:"max_comment_parts" json:"max_comment_parts"`
	Poll             PollSettings      `yaml:"poll" json:"poll"`
}

// PollSettings controls the periodic fallback state poll.
type PollSettings struct {
	Every string `yaml:"every" json:"every"`
	When  string `yaml:"when" json:"when"`
}

// DefaultSettings returns an independent settings value with all TKM-12
// defaults materialized for the immutable process environment.
func DefaultSettings() Settings {
	retries := DefaultCreateRetries
	parts := DefaultMaxCommentParts
	return Settings{
		Fields:           map[string]string{},
		CreateDeadline:   "10m",
		CreateRetryAfter: "2m",
		CreateRetries:    &retries,
		MaxCommentParts:  &parts,
		Poll:             PollSettings{Every: "1h", When: "true"},
	}
}

// ParseSettings decodes exactly one document, rejects unknown fields, applies
// defaults, validates ranges, and compiles poll.when in a data/now scope.
func ParseSettings(input []byte) (Settings, error) {
	defaults := DefaultSettings()
	var raw Settings
	dec := yaml.NewDecoder(bytes.NewReader(input))
	dec.KnownFields(true)
	if err := dec.Decode(&raw); err != nil {
		return Settings{}, fmt.Errorf("ticket settings: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return Settings{}, errors.New("ticket settings: multiple YAML documents")
		}
		return Settings{}, fmt.Errorf("ticket settings: %w", err)
	}
	if raw.CreateDeadline == "" {
		raw.CreateDeadline = defaults.CreateDeadline
	}
	if raw.CreateRetryAfter == "" {
		raw.CreateRetryAfter = defaults.CreateRetryAfter
	}
	if raw.CreateRetries == nil {
		raw.CreateRetries = defaults.CreateRetries
	}
	if raw.MaxCommentParts == nil {
		raw.MaxCommentParts = defaults.MaxCommentParts
	}
	if raw.Fields == nil {
		raw.Fields = defaults.Fields
	}
	if raw.Poll.Every == "" {
		raw.Poll.Every = defaults.Poll.Every
	}
	if raw.Poll.When == "" {
		raw.Poll.When = defaults.Poll.When
	}
	if raw.Project == "" {
		return Settings{}, errors.New("ticket settings: project is required")
	}
	if err := validateDuration("create_deadline", raw.CreateDeadline, time.Second, 24*time.Hour); err != nil {
		return Settings{}, err
	}
	if err := validateDuration("create_retry_after", raw.CreateRetryAfter, 10*time.Second, 30*time.Minute); err != nil {
		return Settings{}, err
	}
	if *raw.CreateRetries < 0 || *raw.CreateRetries > 10 {
		return Settings{}, errors.New("ticket settings: create_retries must be from 0 through 10")
	}
	if *raw.MaxCommentParts < 1 || *raw.MaxCommentParts > 8 {
		return Settings{}, errors.New("ticket settings: max_comment_parts must be from 1 through 8")
	}
	if err := validateDuration("poll.every", raw.Poll.Every, 5*time.Minute, 24*time.Hour); err != nil {
		return Settings{}, err
	}
	if err := CompilePollWhen(raw.Poll.When); err != nil {
		return Settings{}, err
	}
	return raw, nil
}

func validateDuration(name, text string, min, max time.Duration) error {
	value, err := time.ParseDuration(text)
	if err != nil || value < min || value > max {
		return fmt.Errorf("ticket settings: %s must be a duration from %s through %s", name, min, max)
	}
	return nil
}

// CompilePollWhen validates the poll.when settings predicate with the roots
// data and now that eval_when gives it at run time (TKM-12, TKM-19).
func CompilePollWhen(expression string) error {
	if err := celenv.CompilePredicate(expression); err != nil {
		return fmt.Errorf("ticket settings: poll.when does not compile: %w", err)
	}
	return nil
}

// Map returns the immutable CEL settings shape.
func (s Settings) Map() map[string]any {
	return map[string]any{
		"project":            s.Project,
		"fields":             cloneStrings(s.Fields),
		"create_deadline":    s.CreateDeadline,
		"create_retry_after": s.CreateRetryAfter,
		"create_retries":     *s.CreateRetries,
		"max_comment_parts":  *s.MaxCommentParts,
		"poll": map[string]any{
			"every": s.Poll.Every,
			"when":  s.Poll.When,
		},
	}
}

func cloneStrings(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

// ProcessType is the process type whose settings ValidateLoadedSettings owns.
const ProcessType = "ticket"

// ValidateLoadedSettings is the TKM-12 semantic check for a settings document
// that the generic loader has already decoded and validated against
// SettingsSchema. It applies the domain validator of ParseSettings (duration
// ranges, poll.when compilation) and materializes every default in place, so
// the loader retains and hashes the complete document. Documents of other
// process types are left untouched. Its signature matches
// effectrt.SettingsValidator once the definition argument is dropped by the
// caller: func(def *effectrt.Definition, s any) error { if def.Name ==
// ticket.ProcessType { return ticket.ValidateLoadedSettings(s) }; return nil }.
func ValidateLoadedSettings(settings any) error {
	document, ok := settings.(map[string]any)
	if !ok {
		return errors.New("ticket settings: document is not a map")
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		return fmt.Errorf("ticket settings: %w", err)
	}
	parsed, err := ParseSettings(encoded)
	if err != nil {
		return err
	}
	fields := make(map[string]any, len(parsed.Fields))
	for key, value := range parsed.Fields {
		fields[key] = value
	}
	document["project"] = parsed.Project
	document["fields"] = fields
	document["create_deadline"] = parsed.CreateDeadline
	document["create_retry_after"] = parsed.CreateRetryAfter
	document["create_retries"] = int64(*parsed.CreateRetries)
	document["max_comment_parts"] = int64(*parsed.MaxCommentParts)
	document["poll"] = map[string]any{"every": parsed.Poll.Every, "when": parsed.Poll.When}
	return nil
}

// SettingsSchema is the JSON Schema used by loader integration tests and by
// hosts that materialize schema artifacts from domain packages.
const SettingsSchema = `{
  "type":"object",
  "additionalProperties":false,
  "required":["project"],
  "properties":{
    "project":{"type":"string","minLength":1},
    "fields":{"type":"object","additionalProperties":{"type":"string"}},
    "create_deadline":{"type":"string","default":"10m"},
    "create_retry_after":{"type":"string","default":"2m"},
    "create_retries":{"type":"integer","minimum":0,"maximum":10,"default":3},
    "max_comment_parts":{"type":"integer","minimum":1,"maximum":8,"default":4},
    "poll":{
      "type":"object","additionalProperties":false,
      "properties":{
        "every":{"type":"string","default":"1h"},
        "when":{"type":"string","default":"true"}
      }
    }
  }
}`
