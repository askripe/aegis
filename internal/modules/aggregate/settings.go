// Package aggregate contains pure validation and identity helpers for the
// CEL-driven keyed aggregation module. It does not execute processes or calls.
package aggregate

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	// ComposeComment escapes external values while composing a bounded comment.
	ComposeComment = "agg_compose_comment"
	// ComposePrepared preserves producer-prepared Markdown with the same limits.
	ComposePrepared = "agg_compose_prepared"
	// YouTrackCommentBytes is the external comment text ceiling.
	YouTrackCommentBytes = 16 << 10
)

var familyNameRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,23}$`)

// OperationRegistered reports whether a target operation is in the registry.
type OperationRegistered func(target, op string) bool

// Sink identifies one registered effector operation.
type Sink struct {
	Target string
	Op     string
}

// Append configures durable appending for a YouTrack comment family.
type Append struct {
	MaxOwnComments int
	Keep           int
}

// Family is one validated aggregation family with all defaults applied.
type Family struct {
	Sink     Sink
	Mode     string
	Window   time.Duration
	MinGap   time.Duration
	MaxItems int
	MaxBytes int
	MaxWait  time.Duration
	Compose  string
	Reply    string
	Rearms   int
	Append   *Append
}

// Settings contains accepted families and the families rejected solely because
// their operation is absent from the registry. Rejected families behave as
// unknown families without disabling unrelated families.
type Settings struct {
	Families map[string]Family
	Rejected map[string]string
}

// settingsFile accepts the family table and the JSON Schema keywords carried by
// procedures/settings/aggregate.yaml. That JSON-valid-YAML file is its own
// schema, keeping settings validation within the capability's assigned artifact.
type settingsFile struct {
	Families    map[string]familyFile `yaml:"families"`
	Type        string                `yaml:"type"`
	Required    []string              `yaml:"required"`
	Properties  map[string]any        `yaml:"properties"`
	Definitions map[string]any        `yaml:"$defs"`
}

type familyFile struct {
	Sink     sinkFile    `yaml:"sink"`
	Mode     string      `yaml:"mode"`
	Window   string      `yaml:"window"`
	MinGap   string      `yaml:"min_gap"`
	MaxItems *int        `yaml:"max_items"`
	MaxBytes *int        `yaml:"max_bytes"`
	MaxWait  string      `yaml:"max_wait"`
	Compose  string      `yaml:"compose"`
	Reply    string      `yaml:"reply"`
	Rearms   *int        `yaml:"rearms"`
	Append   *appendFile `yaml:"append"`
}

type sinkFile struct {
	Target string `yaml:"target"`
	Op     string `yaml:"op"`
}

type appendFile struct {
	MaxOwnComments int `yaml:"max_own_comments"`
	Keep           int `yaml:"keep"`
}

// ParseSettings strictly decodes aggregate settings, applies documented
// defaults, rejects invalid or Telegram families, and removes families whose
// known operation is not registered. An unknown operation is recorded in
// Rejected and does not disable the other families.
func ParseSettings(raw []byte, registered OperationRegistered) (Settings, error) {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var file settingsFile
	if err := dec.Decode(&file); err != nil {
		return Settings{}, fmt.Errorf("aggregate settings: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return Settings{}, errors.New("aggregate settings: multiple YAML documents")
		}
		return Settings{}, fmt.Errorf("aggregate settings: %w", err)
	}
	if len(file.Families) == 0 {
		return Settings{}, errors.New("aggregate settings: families must not be empty")
	}
	out := Settings{Families: map[string]Family{}, Rejected: map[string]string{}}
	for name, rawFamily := range file.Families {
		if !familyNameRE.MatchString(name) {
			return Settings{}, fmt.Errorf("aggregate family %q: invalid name", name)
		}
		family, err := validateFamily(name, rawFamily)
		if err != nil {
			return Settings{}, err
		}
		if registered != nil && !registered(family.Sink.Target, family.Sink.Op) {
			out.Rejected[name] = "unknown_family"
			continue
		}
		out.Families[name] = family
	}
	return out, nil
}

// ValidateLoadedSettings applies ParseSettings to the loader's normalized
// document and removes only families whose sink operation is not registered.
// Other families remain available and the aggregate type stays enabled.
func ValidateLoadedSettings(settings any, registered OperationRegistered) error {
	document, ok := settings.(map[string]any)
	if !ok {
		return errors.New("aggregate settings: normalized document must be an object")
	}
	families, ok := document["families"].(map[string]any)
	if !ok {
		return errors.New("aggregate settings: normalized families must be an object")
	}
	raw, err := json.Marshal(document)
	if err != nil {
		return fmt.Errorf("aggregate settings: encode normalized document: %w", err)
	}
	parsed, err := ParseSettings(raw, registered)
	if err != nil {
		return err
	}
	for name := range parsed.Rejected {
		delete(families, name)
	}
	return nil
}

func validateFamily(name string, file familyFile) (Family, error) {
	path := "aggregate family " + name
	if file.Sink.Target == "telegram" || strings.HasPrefix(file.Sink.Target, "telegram.") {
		return Family{}, fmt.Errorf("%s: Telegram sinks are forbidden", path)
	}
	sink := Sink{Target: file.Sink.Target, Op: file.Sink.Op}
	if sink != (Sink{Target: "youtrack", Op: "comment"}) && sink != (Sink{Target: "grafana", Op: "render_panel"}) {
		return Family{}, fmt.Errorf("%s: unsupported sink %s.%s", path, file.Sink.Target, file.Sink.Op)
	}
	if file.Mode != "window" && file.Mode != "leading" && file.Mode != "coalesce" {
		return Family{}, fmt.Errorf("%s: invalid mode %q", path, file.Mode)
	}
	if file.Mode == "coalesce" && sink != (Sink{Target: "grafana", Op: "render_panel"}) {
		return Family{}, fmt.Errorf("%s: coalesce requires grafana.render_panel", path)
	}
	window, err := settingDuration(path, "window", file.Window, 10*time.Second)
	if err != nil {
		return Family{}, err
	}
	if window < time.Second || window > 10*time.Minute {
		return Family{}, fmt.Errorf("%s: window outside 1s..10m", path)
	}
	minGap, err := settingDuration(path, "min_gap", file.MinGap, 0)
	if err != nil {
		return Family{}, err
	}
	if minGap < 0 || minGap > 10*time.Minute {
		return Family{}, fmt.Errorf("%s: min_gap outside 0s..10m", path)
	}
	maxWait, err := settingDuration(path, "max_wait", file.MaxWait, 10*time.Minute)
	if err != nil {
		return Family{}, err
	}
	if maxWait != 0 && (maxWait < 10*time.Second || maxWait > time.Hour) {
		return Family{}, fmt.Errorf("%s: max_wait must be 0 or within 10s..1h", path)
	}
	maxItems := 20
	if file.MaxItems != nil {
		maxItems = *file.MaxItems
	}
	if maxItems < 1 || maxItems > 50 {
		return Family{}, fmt.Errorf("%s: max_items outside 1..50", path)
	}
	maxBytes := YouTrackCommentBytes
	if file.MaxBytes != nil {
		maxBytes = *file.MaxBytes
	}
	if maxBytes < 1 || maxBytes > YouTrackCommentBytes {
		return Family{}, fmt.Errorf("%s: max_bytes outside 1..16384", path)
	}
	if file.Compose != ComposeComment && file.Compose != ComposePrepared {
		return Family{}, fmt.Errorf("%s: compose must be agg_compose_comment or agg_compose_prepared", path)
	}
	if file.Reply != "accepted" && file.Reply != "delivered" {
		return Family{}, fmt.Errorf("%s: invalid reply %q", path, file.Reply)
	}
	rearms := 2
	if file.Rearms != nil {
		rearms = *file.Rearms
	}
	if rearms < 0 || rearms > 5 {
		return Family{}, fmt.Errorf("%s: rearms outside 0..5", path)
	}
	family := Family{
		Sink: sink, Mode: file.Mode, Window: window, MinGap: minGap,
		MaxItems: maxItems, MaxBytes: maxBytes, MaxWait: maxWait,
		Compose: file.Compose, Reply: file.Reply, Rearms: rearms,
	}
	if file.Append != nil {
		if sink != (Sink{Target: "youtrack", Op: "comment"}) {
			return Family{}, fmt.Errorf("%s: append is valid only for youtrack.comment", path)
		}
		maxOwn := file.Append.MaxOwnComments
		keep := file.Append.Keep
		if maxOwn < 1 || maxOwn > 20 || keep < 1 || keep > maxOwn {
			return Family{}, fmt.Errorf("%s: invalid append limits", path)
		}
		family.Append = &Append{MaxOwnComments: maxOwn, Keep: keep}
	}
	return family, nil
}

func settingDuration(path, field, text string, defaultValue time.Duration) (time.Duration, error) {
	if text == "" {
		return defaultValue, nil
	}
	value, err := time.ParseDuration(text)
	if err != nil {
		return 0, fmt.Errorf("%s: %s: %w", path, field, err)
	}
	return value, nil
}
