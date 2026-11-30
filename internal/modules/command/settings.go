package command

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	DefaultReplyMaxWait = 10 * time.Minute
	DefaultMaxAge       = time.Hour
	DefaultCloseState   = "Done"
	DefaultRelinkState  = "Duplicate"
	DefaultRelinkType   = "duplicates"
)

// Settings is the validated immutable command settings value.
type Settings struct {
	Self         SelfSettings            `yaml:"self" json:"self"`
	Verbs        map[string]VerbSettings `yaml:"verbs" json:"verbs"`
	ReplyMaxWait time.Duration           `yaml:"-" json:"-"`
	MaxAge       time.Duration           `yaml:"-" json:"-"`
	Close        CloseSettings           `yaml:"close" json:"close"`
	Relink       RelinkSettings          `yaml:"relink" json:"relink"`

	ReplyMaxWaitText string `yaml:"reply_max_wait" json:"reply_max_wait"`
	MaxAgeText       string `yaml:"max_age" json:"max_age"`
}

type SelfSettings struct {
	YouTrackLogin string `yaml:"youtrack_login" json:"youtrack_login"`
}

type VerbSettings struct {
	Allow []string `yaml:"allow" json:"allow"`
}

type CloseSettings struct {
	State string `yaml:"state" json:"state"`
}

type RelinkSettings struct {
	State    string `yaml:"state" json:"state"`
	LinkType string `yaml:"link_type" json:"link_type"`
}

// ValidationOptions supplies values owned by the YouTrack effector manifest
// and configuration. Empty allowlists select the effector defaults.
type ValidationOptions struct {
	YouTrackLogin    string
	AllowedStates    []string
	AllowedLinkTypes []string
}

// DefaultSettings returns CMD-15 defaults without mutating a shared map.
func DefaultSettings() Settings {
	verbs := make(map[string]VerbSettings, len(Verbs))
	for _, verb := range Verbs {
		verbs[verb] = VerbSettings{Allow: []string{}}
	}
	verbs["help"] = VerbSettings{Allow: []string{"*"}}
	verbs["status"] = VerbSettings{Allow: []string{"*"}}
	return Settings{
		Verbs: verbs, ReplyMaxWait: DefaultReplyMaxWait, MaxAge: DefaultMaxAge,
		ReplyMaxWaitText: "10m", MaxAgeText: "1h",
		Close:  CloseSettings{State: DefaultCloseState},
		Relink: RelinkSettings{State: DefaultRelinkState, LinkType: DefaultRelinkType},
	}
}

// ParseSettings decodes exactly one closed-schema YAML document, applies the
// documented defaults, and validates every command-owned setting before use.
func ParseSettings(input []byte, opts ValidationOptions) (Settings, error) {
	dec := yaml.NewDecoder(bytes.NewReader(input))
	dec.KnownFields(true)
	var raw Settings
	if err := dec.Decode(&raw); err != nil {
		return Settings{}, fmt.Errorf("commands settings: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return Settings{}, errors.New("commands settings: multiple YAML documents")
		}
		return Settings{}, fmt.Errorf("commands settings: %w", err)
	}
	return ValidateSettings(raw, opts)
}

// ValidateSettings applies defaults and validates a decoded settings value.
func ValidateSettings(raw Settings, opts ValidationOptions) (Settings, error) {
	defaults := DefaultSettings()
	if raw.Verbs == nil {
		raw.Verbs = defaults.Verbs
	} else {
		for verb, configured := range raw.Verbs {
			if !knownVerb(verb) {
				return Settings{}, fmt.Errorf("commands settings: verbs.%s is not a command verb", verb)
			}
			if configured.Allow == nil {
				configured.Allow = []string{}
				raw.Verbs[verb] = configured
			}
		}
		for _, verb := range Verbs {
			if _, ok := raw.Verbs[verb]; !ok {
				raw.Verbs[verb] = defaults.Verbs[verb]
			}
		}
	}
	for verb, configured := range raw.Verbs {
		seen := map[string]bool{}
		for _, login := range configured.Allow {
			if login == "" || strings.TrimSpace(login) != login || strings.ContainsAny(login, "\r\n") {
				return Settings{}, fmt.Errorf("commands settings: verbs.%s.allow contains an invalid login", verb)
			}
			if seen[login] {
				return Settings{}, fmt.Errorf("commands settings: verbs.%s.allow contains duplicate %q", verb, login)
			}
			seen[login] = true
		}
	}
	if raw.Self.YouTrackLogin == "" {
		raw.Self.YouTrackLogin = opts.YouTrackLogin
	}
	if strings.ContainsAny(raw.Self.YouTrackLogin, "\r\n") {
		return Settings{}, errors.New("commands settings: self.youtrack_login is invalid")
	}
	var err error
	if raw.ReplyMaxWaitText == "" {
		raw.ReplyMaxWait = defaults.ReplyMaxWait
		raw.ReplyMaxWaitText = defaults.ReplyMaxWaitText
	} else {
		raw.ReplyMaxWait, err = time.ParseDuration(raw.ReplyMaxWaitText)
		if err != nil || raw.ReplyMaxWait < time.Second || raw.ReplyMaxWait > 24*time.Hour {
			return Settings{}, errors.New("commands settings: reply_max_wait must be between 1s and 24h")
		}
	}
	if raw.MaxAgeText == "" {
		raw.MaxAge = defaults.MaxAge
		raw.MaxAgeText = defaults.MaxAgeText
	} else {
		raw.MaxAge, err = time.ParseDuration(raw.MaxAgeText)
		if err != nil || raw.MaxAge < time.Minute || raw.MaxAge > 24*time.Hour {
			return Settings{}, errors.New("commands settings: max_age must be between 1m and 24h")
		}
	}
	if raw.Close.State == "" {
		raw.Close.State = DefaultCloseState
	}
	if raw.Relink.State == "" {
		raw.Relink.State = DefaultRelinkState
	}
	if raw.Relink.LinkType == "" {
		raw.Relink.LinkType = DefaultRelinkType
	}
	states := opts.AllowedStates
	if len(states) == 0 {
		states = []string{"Done", "Duplicate"}
	}
	if !contains(states, raw.Close.State) {
		return Settings{}, fmt.Errorf("commands settings: close.state %q is not writable", raw.Close.State)
	}
	if !contains(states, raw.Relink.State) {
		return Settings{}, fmt.Errorf("commands settings: relink.state %q is not writable", raw.Relink.State)
	}
	linkTypes := opts.AllowedLinkTypes
	if len(linkTypes) == 0 {
		linkTypes = []string{"Relates", "duplicates"}
	}
	if !contains(linkTypes, raw.Relink.LinkType) {
		return Settings{}, fmt.Errorf("commands settings: relink.link_type %q is not writable", raw.Relink.LinkType)
	}
	return raw, nil
}

func contains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}
