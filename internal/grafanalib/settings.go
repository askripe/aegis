// Package grafanalib contains the pure validation and formatting helpers used
// by the Grafana process library. It performs no network or storage operations.
package grafanalib

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration is a YAML duration string. It is kept distinct from time.Duration
// so a numeric YAML value cannot silently be accepted as nanoseconds.
type Duration time.Duration

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode || n.Tag != "!!str" {
		return fmt.Errorf("must be a duration string")
	}
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", n.Value, err)
	}
	*d = Duration(v)
	return nil
}

func (d Duration) Duration() time.Duration   { return time.Duration(d) }
func (d Duration) Milliseconds() int64       { return time.Duration(d).Milliseconds() }
func (d Duration) String() string            { return time.Duration(d).String() }
func (d Duration) MarshalYAML() (any, error) { return time.Duration(d).String(), nil }
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

type Settings struct {
	Enabled bool   `yaml:"enabled" json:"enabled"`
	Links   Links  `yaml:"links" json:"links"`
	Render  Render `yaml:"render" json:"render"`
	// RenderWaitMax is the ENR-17 render wait threshold (0..30m, default 5m).
	RenderWaitMax Duration          `yaml:"render_wait_max,omitempty" json:"render_wait_max,omitempty"`
	Defaults      Defaults          `yaml:"defaults" json:"defaults"`
	Families      map[string]Family `yaml:"families" json:"families"`
	Profiles      []Profile         `yaml:"profiles" json:"profiles"`
	Runbooks      []Runbook         `yaml:"runbooks" json:"runbooks"`
	Pilot         *Pilot            `yaml:"pilot,omitempty" json:"pilot,omitempty"`

	Effective []EffectiveProfile `yaml:"-" json:"-"`
}

type Links struct {
	GrafanaBase     string   `yaml:"grafana_base" json:"grafana_base"`
	RunbookPrefixes []string `yaml:"runbook_prefixes" json:"runbook_prefixes"`
}

type Render struct {
	Mode string `yaml:"mode" json:"mode"`
	Size string `yaml:"size" json:"size"`
}

type Defaults struct {
	Window WindowSettings `yaml:"window" json:"window"`
	Repeat RepeatDefaults `yaml:"repeat" json:"repeat"`
	Limits Limits         `yaml:"limits" json:"limits"`
}

type WindowSettings struct {
	Before   Duration `yaml:"before" json:"before"`
	After    Duration `yaml:"after" json:"after"`
	AfterCap Duration `yaml:"after_cap" json:"after_cap"`
	Max      Duration `yaml:"max" json:"max"`
}

type RepeatDefaults struct {
	MinInterval       Duration `yaml:"min_interval" json:"min_interval"`
	MaxSlices         int      `yaml:"max_slices" json:"max_slices"`
	OnClosed          string   `yaml:"on_closed" json:"on_closed"`
	FirstFiringMaxAge Duration `yaml:"first_firing_max_age" json:"first_firing_max_age"`
}

type Limits struct {
	RunTimeout      Duration `yaml:"run_timeout" json:"run_timeout"`
	CommentTimeout  Duration `yaml:"comment_timeout" json:"comment_timeout"`
	MaxRenders      int      `yaml:"max_renders" json:"max_renders"`
	MaxRendersTotal int      `yaml:"max_renders_total" json:"max_renders_total"`
	MaxItems        int      `yaml:"max_items" json:"max_items"`
	MaxCommentBytes int      `yaml:"max_comment_bytes" json:"max_comment_bytes"`
	MaxSeries       int      `yaml:"max_series" json:"max_series"`
	MaxLogLines     int      `yaml:"max_log_lines" json:"max_log_lines"`
	MaxAlerts       int      `yaml:"max_alerts" json:"max_alerts"`
}

type LimitsPatch struct {
	RunTimeout      *Duration `yaml:"run_timeout,omitempty" json:"run_timeout,omitempty"`
	CommentTimeout  *Duration `yaml:"comment_timeout,omitempty" json:"comment_timeout,omitempty"`
	MaxRenders      *int      `yaml:"max_renders,omitempty" json:"max_renders,omitempty"`
	MaxRendersTotal *int      `yaml:"max_renders_total,omitempty" json:"max_renders_total,omitempty"`
	MaxItems        *int      `yaml:"max_items,omitempty" json:"max_items,omitempty"`
	MaxCommentBytes *int      `yaml:"max_comment_bytes,omitempty" json:"max_comment_bytes,omitempty"`
	MaxSeries       *int      `yaml:"max_series,omitempty" json:"max_series,omitempty"`
	MaxLogLines     *int      `yaml:"max_log_lines,omitempty" json:"max_log_lines,omitempty"`
	MaxAlerts       *int      `yaml:"max_alerts,omitempty" json:"max_alerts,omitempty"`
}

type Family struct {
	Vars         map[string]string `yaml:"vars" json:"vars"`
	RequiredVars []string          `yaml:"required_vars" json:"required_vars"`
	Items        []Item            `yaml:"items" json:"items"`
	Repeat       RepeatSpec        `yaml:"repeat" json:"repeat"`
	Window       string            `yaml:"window,omitempty" json:"window,omitempty"`
	Limits       *LimitsPatch      `yaml:"limits,omitempty" json:"limits,omitempty"`
}

type RepeatSpec struct {
	Items       []Item    `yaml:"items" json:"items"`
	MinInterval *Duration `yaml:"min_interval,omitempty" json:"min_interval,omitempty"`
	MaxSlices   *int      `yaml:"max_slices,omitempty" json:"max_slices,omitempty"`
}

type Profile struct {
	Name         string            `yaml:"name" json:"name"`
	Extends      string            `yaml:"extends" json:"extends"`
	Enabled      *bool             `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	Match        []Match           `yaml:"match" json:"match"`
	Scope        Scope             `yaml:"scope" json:"scope"`
	Params       map[string]string `yaml:"params,omitempty" json:"params,omitempty"`
	Vars         map[string]string `yaml:"vars,omitempty" json:"vars,omitempty"`
	RequiredVars []string          `yaml:"required_vars,omitempty" json:"required_vars,omitempty"`
	Items        []Item            `yaml:"items,omitempty" json:"items,omitempty"`
	Repeat       *RepeatSpec       `yaml:"repeat,omitempty" json:"repeat,omitempty"`
	Limits       *LimitsPatch      `yaml:"limits,omitempty" json:"limits,omitempty"`
}

type Match struct {
	Alertnames []string          `yaml:"alertnames" json:"alertnames"`
	Labels     map[string]string `yaml:"labels,omitempty" json:"labels,omitempty"`
}

type Scope struct {
	Clusters   []string `yaml:"clusters" json:"clusters"`
	Namespaces []string `yaml:"namespaces" json:"namespaces"`
	Nonprod    string   `yaml:"nonprod" json:"nonprod"`
}

type Item struct {
	ID           string        `yaml:"id" json:"id"`
	Window       string        `yaml:"window,omitempty" json:"window,omitempty"`
	Panel        *Panel        `yaml:"panel,omitempty" json:"panel,omitempty"`
	Query        *Query        `yaml:"query,omitempty" json:"query,omitempty"`
	ActiveAlerts *ActiveAlerts `yaml:"active_alerts,omitempty" json:"active_alerts,omitempty"`
	Explore      *Explore      `yaml:"explore,omitempty" json:"explore,omitempty"`
	Link         *Link         `yaml:"link,omitempty" json:"link,omitempty"`
	Compare      *Compare      `yaml:"compare,omitempty" json:"compare,omitempty"`
}

type Panel struct {
	Dashboard string  `yaml:"dashboard" json:"dashboard"`
	PanelID   *int64  `yaml:"panel_id,omitempty" json:"panel_id,omitempty"`
	Title     *string `yaml:"title,omitempty" json:"title,omitempty"`
}

type Query struct {
	Datasource string             `yaml:"datasource" json:"datasource"`
	Kind       string             `yaml:"kind" json:"kind"`
	Template   string             `yaml:"template" json:"template"`
	Matchers   []string           `yaml:"matchers" json:"matchers"`
	Params     map[string]float64 `yaml:"params,omitempty" json:"params,omitempty"`
	Title      string             `yaml:"title" json:"title"`
}

type ActiveAlerts struct {
	FilterLabels []string `yaml:"filter_labels,omitempty" json:"filter_labels,omitempty"`
}

type Explore struct {
	From string `yaml:"from" json:"from"`
}

type Link struct {
	Dashboard string `yaml:"dashboard" json:"dashboard"`
}

type Compare struct {
	Offset Duration `yaml:"offset" json:"offset"`
	Items  []string `yaml:"items" json:"items"`
}

type Runbook struct {
	Runbook    string   `yaml:"runbook" json:"runbook"`
	CatalogID  string   `yaml:"catalog_id" json:"catalog_id"`
	Alertnames []string `yaml:"alertnames" json:"alertnames"`
	Profile    string   `yaml:"profile,omitempty" json:"profile,omitempty"`
	Disabled   string   `yaml:"disabled,omitempty" json:"disabled,omitempty"`
}

type Pilot struct {
	Profiles []string `yaml:"profiles" json:"profiles"`
}

type EffectiveProfile struct {
	Name         string            `json:"name"`
	Extends      string            `json:"extends"`
	Enabled      bool              `json:"enabled"`
	Match        []Match           `json:"match"`
	Scope        Scope             `json:"scope"`
	Params       map[string]string `json:"params,omitempty"`
	Vars         map[string]string `json:"vars"`
	RequiredVars []string          `json:"required_vars"`
	Items        []Item            `json:"items"`
	Repeat       EffectiveRepeat   `json:"repeat"`
	Window       string            `json:"window"`
	Limits       Limits            `json:"limits"`
}

type EffectiveRepeat struct {
	Items       []Item   `json:"items"`
	MinInterval Duration `json:"min_interval"`
	MaxSlices   int      `json:"max_slices"`
}

type TemplateRegistration struct {
	ID         string
	Kind       string
	Datasource string
	Text       string
}

type LoadOptions struct {
	// Datasources maps configured aliases to datasource UIDs. No datasource type
	// key is accepted; the query item kind supplies the registration kind.
	Datasources map[string]string
	// GrafanaBaseURL is the effector's configured base URL. Its scheme and host
	// must equal links.grafana_base.
	GrafanaBaseURL string
	// Register receives each expanded template synchronously during loading.
	// A nil hook performs the same local grammar validation without exporting it.
	Register func(TemplateRegistration) error
	// AdditionalDatasources are the datasources a variables module declares
	// beside the configured ones (owner answer E-41): alias -> uid. They are
	// known aliases for the settings checks, and a registration of a template
	// on one carries its uid as datasource_uid.
	AdditionalDatasources map[string]string
}

var (
	uidRE               = regexp.MustCompile(`^[A-Za-z0-9_-]{1,40}$`)
	itemIDRE            = regexp.MustCompile(`^[a-z0-9-]{1,40}$`)
	profileIDRE         = regexp.MustCompile(`^[a-z0-9-]{1,80}$`)
	templateProfileIDRE = regexp.MustCompile(`^[a-z0-9_-]{1,64}$`)
	labelRE             = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	numRE               = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
	runbookRE           = regexp.MustCompile(`^ITI-A-[0-9]+$`)
	paramRE             = regexp.MustCompile(`^[A-Za-z0-9_:-]{1,128}$`)
	profileRefRE        = regexp.MustCompile(`\$\{profile\.([A-Za-z0-9_]+)\}`)
)

func defaultSettings() Settings {
	return Settings{
		Render:        Render{Size: "l"},
		RenderWaitMax: Duration(5 * time.Minute),
		Defaults: Defaults{
			Window: WindowSettings{Before: Duration(time.Hour), After: Duration(15 * time.Minute), AfterCap: Duration(15 * time.Minute), Max: Duration(24 * time.Hour)},
			Repeat: RepeatDefaults{MinInterval: Duration(30 * time.Minute), MaxSlices: 5, OnClosed: "finish", FirstFiringMaxAge: Duration(time.Hour)},
			Limits: Limits{RunTimeout: Duration(4 * time.Minute), CommentTimeout: Duration(3 * time.Minute), MaxRenders: 6, MaxRendersTotal: 30, MaxItems: 12, MaxCommentBytes: 16 * 1024, MaxSeries: 10, MaxLogLines: 50, MaxAlerts: 30},
		},
	}
}

// LoadSettings strictly decodes, defaults, expands and validates one immutable
// enrichment settings document. It does not read files or contact Grafana.
func LoadSettings(raw []byte, opts LoadOptions) (*Settings, error) {
	if len(raw) == 0 {
		return nil, errors.New("settings: empty document")
	}
	if len(raw) > 1024*1024 {
		return nil, errors.New("settings: exceeds 1 MiB")
	}
	var top yaml.Node
	if err := yaml.Unmarshal(raw, &top); err != nil {
		return nil, fmt.Errorf("settings YAML: %w", err)
	}
	if err := checkTopFields(&top); err != nil {
		return nil, err
	}
	if err := rejectNullScalars(top.Content[0], "settings"); err != nil {
		return nil, err
	}
	s := defaultSettings()
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("settings schema: %s%w", yamlErrorPath(&top, err), err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("settings: multiple YAML documents are not allowed")
		}
		return nil, fmt.Errorf("settings YAML: %w", err)
	}
	if err := rejectMisplacedProfileRefs(s); err != nil {
		return nil, err
	}
	if err := validateBase(&s, opts); err != nil {
		return nil, err
	}
	effective, err := expandProfiles(&s)
	if err != nil {
		return nil, err
	}
	s.Effective = effective
	for i := range s.Effective {
		p := &s.Effective[i]
		if err := validateEffectiveProfile(p, opts.Datasources); err != nil {
			return nil, fmt.Errorf("profiles.%s: %w", p.Name, err)
		}
	}
	if err := ValidateShippedLedger(s.Runbooks); err != nil {
		return nil, err
	}
	if err := validateRunbookMappings(&s); err != nil {
		return nil, err
	}
	if opts.Register == nil {
		opts.Register = func(TemplateRegistration) error { return nil }
	}
	if err := RegisterTemplates(s.Effective, opts.Register); err != nil {
		return nil, err
	}
	return &s, nil
}

var yamlErrorLineRE = regexp.MustCompile(`line ([0-9]+)`)
var yamlErrorValueRE = regexp.MustCompile("`([^`]*)`")

func yamlErrorPath(top *yaml.Node, err error) string {
	match := yamlErrorLineRE.FindStringSubmatch(err.Error())
	if len(match) == 0 {
		return ""
	}
	line, convErr := strconv.Atoi(match[1])
	if convErr != nil {
		return ""
	}
	want := ""
	if value := yamlErrorValueRE.FindStringSubmatch(err.Error()); len(value) != 0 {
		want = value[1]
	}
	path := yamlPathAtLine(top.Content[0], "", line, want)
	if path == "" {
		return ""
	}
	return path + ": "
}

func yamlPathAtLine(node *yaml.Node, path string, line int, want string) string {
	if node == nil {
		return ""
	}
	switch node.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(node.Content); i += 2 {
			key, value := node.Content[i], node.Content[i+1]
			next := key.Value
			if path != "" {
				next = path + "." + key.Value
			}
			if nested := yamlPathAtLine(value, next, line, want); nested != "" {
				return nested
			}
			if value.Kind == yaml.ScalarNode && value.Line == line && (want == "" || value.Value == want) {
				return next
			}
		}
	case yaml.SequenceNode:
		for i, child := range node.Content {
			next := fmt.Sprintf("%s.%d", path, i)
			if nested := yamlPathAtLine(child, next, line, want); nested != "" {
				return nested
			}
		}
	}
	return ""
}

func checkTopFields(top *yaml.Node) error {
	if len(top.Content) != 1 || top.Content[0].Kind != yaml.MappingNode {
		return errors.New("settings: top level must be a mapping")
	}
	required := map[string]bool{"enabled": true, "links": true, "render": true, "defaults": true, "families": true, "profiles": true, "runbooks": true}
	allowed := map[string]bool{"pilot": true, "render_wait_max": true}
	seen := map[string]bool{}
	m := top.Content[0]
	for i := 0; i < len(m.Content); i += 2 {
		k := m.Content[i].Value
		if !required[k] && !allowed[k] {
			return fmt.Errorf("settings: unknown top-level field %s", k)
		}
		if seen[k] {
			return fmt.Errorf("settings: duplicate top-level field %s", k)
		}
		seen[k] = true
	}
	for k := range required {
		if !seen[k] {
			return fmt.Errorf("settings: missing top-level field %s", k)
		}
	}
	return nil
}

func rejectNullScalars(node *yaml.Node, path string) error {
	if node == nil {
		return nil
	}
	if node.Kind == yaml.ScalarNode && node.Tag == "!!null" {
		return fmt.Errorf("%s: null is not a valid settings value", path)
	}
	switch node.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(node.Content); i += 2 {
			next := node.Content[i].Value
			if path != "" {
				next = path + "." + next
			}
			if err := rejectNullScalars(node.Content[i+1], next); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		for i, child := range node.Content {
			if err := rejectNullScalars(child, fmt.Sprintf("%s.%d", path, i)); err != nil {
				return err
			}
		}
	case yaml.DocumentNode:
		for _, child := range node.Content {
			if err := rejectNullScalars(child, path); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateBase(s *Settings, opts LoadOptions) error {
	if err := validateBaseURL("links.grafana_base", s.Links.GrafanaBase); err != nil {
		return err
	}
	if opts.GrafanaBaseURL != "" {
		a, _ := url.Parse(s.Links.GrafanaBase)
		b, err := url.Parse(opts.GrafanaBaseURL)
		if err != nil || !strings.EqualFold(a.Scheme, b.Scheme) || !strings.EqualFold(a.Host, b.Host) {
			return errors.New("links.grafana_base: scheme and host differ from grafana.base_url")
		}
	}
	for i, p := range s.Links.RunbookPrefixes {
		if !strings.HasPrefix(p, "https://") {
			return fmt.Errorf("links.runbook_prefixes.%d: must begin with https://", i)
		}
		u, err := url.Parse(p)
		if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("links.runbook_prefixes.%d: invalid HTTPS URL prefix", i)
		}
	}
	if s.Render.Mode != "enabled" && s.Render.Mode != "disabled" {
		return fmt.Errorf("render.mode: must be enabled or disabled, got %q", s.Render.Mode)
	}
	if s.Render.Size != "s" && s.Render.Size != "m" && s.Render.Size != "l" {
		return fmt.Errorf("render.size: unknown preset %q", s.Render.Size)
	}
	if wait := s.RenderWaitMax.Duration(); wait < 0 || wait > 30*time.Minute {
		return fmt.Errorf("render_wait_max: outside inclusive range [0s, 30m]")
	}
	if err := validateRanges(s.Defaults); err != nil {
		return err
	}
	if len(s.Families) == 0 {
		return errors.New("families: at least one family is required")
	}
	if len(s.Profiles) == 0 {
		return errors.New("profiles: at least one profile is required")
	}
	return nil
}

func validateRanges(d Defaults) error {
	checks := []struct {
		path            string
		value, min, max time.Duration
	}{
		{"window.before", d.Window.Before.Duration(), 5 * time.Minute, 6 * time.Hour},
		{"window.after", d.Window.After.Duration(), 0, time.Hour},
		{"window.after_cap", d.Window.AfterCap.Duration(), 0, time.Hour},
		{"window.max", d.Window.Max.Duration(), time.Hour, 7 * 24 * time.Hour},
		{"repeat.min_interval", d.Repeat.MinInterval.Duration(), 5 * time.Minute, 24 * time.Hour},
		{"repeat.first_firing_max_age", d.Repeat.FirstFiringMaxAge.Duration(), 5 * time.Minute, 24 * time.Hour},
		{"limits.run_timeout", d.Limits.RunTimeout.Duration(), 30 * time.Second, 15 * time.Minute},
		{"limits.comment_timeout", d.Limits.CommentTimeout.Duration(), 30 * time.Second, 10 * time.Minute},
	}
	for _, c := range checks {
		if c.value < c.min || c.value > c.max {
			return fmt.Errorf("defaults.%s: outside inclusive range [%s, %s]", c.path, c.min, c.max)
		}
	}
	ints := []struct {
		path            string
		value, min, max int
	}{
		{"repeat.max_slices", d.Repeat.MaxSlices, 0, 18},
		{"limits.max_renders", d.Limits.MaxRenders, 0, 12},
		{"limits.max_renders_total", d.Limits.MaxRendersTotal, 0, 30},
		{"limits.max_items", d.Limits.MaxItems, 1, 30},
		{"limits.max_comment_bytes", d.Limits.MaxCommentBytes, 1024, 16 * 1024},
		{"limits.max_series", d.Limits.MaxSeries, 1, 50},
		{"limits.max_log_lines", d.Limits.MaxLogLines, 0, 200},
		{"limits.max_alerts", d.Limits.MaxAlerts, 1, 100},
	}
	for _, c := range ints {
		if c.value < c.min || c.value > c.max {
			return fmt.Errorf("defaults.%s: outside inclusive range [%d, %d]", c.path, c.min, c.max)
		}
	}
	if d.Repeat.OnClosed != "finish" && d.Repeat.OnClosed != "abandon" {
		return fmt.Errorf("defaults.repeat.on_closed: must be finish or abandon, got %q", d.Repeat.OnClosed)
	}
	if 2+d.Repeat.MaxSlices > 20 {
		return errors.New("defaults.repeat.max_slices: exceeds the per-issue comment cap")
	}
	return nil
}

func expandProfiles(s *Settings) ([]EffectiveProfile, error) {
	profiles := make(map[string]Profile, len(s.Profiles))
	for _, p := range s.Profiles {
		if !profileIDRE.MatchString(p.Name) {
			return nil, fmt.Errorf("profiles.%s: malformed profile name", p.Name)
		}
		if profiles[p.Name].Name != "" {
			return nil, fmt.Errorf("profiles.%s: duplicate profile name", p.Name)
		}
		profiles[p.Name] = p
	}
	out := make([]EffectiveProfile, 0, len(s.Profiles))
	for _, raw := range s.Profiles {
		f, ok := s.Families[raw.Extends]
		if !ok {
			return nil, fmt.Errorf("profiles.%s.extends: unknown family %q", raw.Name, raw.Extends)
		}
		enabled := true
		if raw.Enabled != nil {
			enabled = *raw.Enabled
		}
		p := EffectiveProfile{Name: raw.Name, Extends: raw.Extends, Enabled: enabled, Match: raw.Match, Scope: raw.Scope, Params: copyMap(raw.Params), Vars: mergeMaps(f.Vars, raw.Vars), RequiredVars: f.RequiredVars, Items: cloneItems(f.Items), Window: f.Window, Limits: applyLimits(applyLimits(s.Defaults.Limits, f.Limits), raw.Limits)}
		if p.Window == "" {
			p.Window = "alert"
		}
		if raw.RequiredVars != nil {
			p.RequiredVars = raw.RequiredVars
		}
		if raw.Items != nil {
			p.Items = cloneItems(raw.Items)
		}
		p.Repeat = EffectiveRepeat{Items: cloneItems(f.Repeat.Items), MinInterval: s.Defaults.Repeat.MinInterval, MaxSlices: s.Defaults.Repeat.MaxSlices}
		if f.Repeat.MinInterval != nil {
			p.Repeat.MinInterval = *f.Repeat.MinInterval
		}
		if f.Repeat.MaxSlices != nil {
			p.Repeat.MaxSlices = *f.Repeat.MaxSlices
		}
		if raw.Repeat != nil {
			if raw.Repeat.Items != nil {
				p.Repeat.Items = cloneItems(raw.Repeat.Items)
			}
			if raw.Repeat.MinInterval != nil {
				p.Repeat.MinInterval = *raw.Repeat.MinInterval
			}
			if raw.Repeat.MaxSlices != nil {
				p.Repeat.MaxSlices = *raw.Repeat.MaxSlices
			}
		}
		if err := validateEffectiveRepeat(p, s.Defaults.Repeat); err != nil {
			return nil, fmt.Errorf("profiles.%s: %w", p.Name, err)
		}
		for k, v := range p.Params {
			if strings.Contains(v, "${") || !paramRE.MatchString(v) {
				return nil, fmt.Errorf("profiles.%s.params.%s: invalid or nested profile substitution value", p.Name, k)
			}
		}
		if err := expandItems(p.Items, p.Params, "items"); err != nil {
			return nil, fmt.Errorf("profiles.%s: %w", p.Name, err)
		}
		if err := expandItems(p.Repeat.Items, p.Params, "repeat.items"); err != nil {
			return nil, fmt.Errorf("profiles.%s: %w", p.Name, err)
		}
		out = append(out, p)
	}
	return out, nil
}

func validateEffectiveRepeat(p EffectiveProfile, d RepeatDefaults) error {
	if p.Repeat.MinInterval.Duration() < 5*time.Minute || p.Repeat.MinInterval.Duration() > 24*time.Hour {
		return errors.New("repeat.min_interval: outside inclusive range [5m, 24h]")
	}
	if p.Repeat.MaxSlices < 0 || p.Repeat.MaxSlices > 18 || 2+p.Repeat.MaxSlices > 20 {
		return errors.New("repeat.max_slices: outside inclusive range [0, 18]")
	}
	_ = d
	return nil
}

func expandItems(items []Item, params map[string]string, path string) error {
	for i := range items {
		it := &items[i]
		at := fmt.Sprintf("%s.%s", path, it.ID)
		if it.Panel != nil {
			var err error
			it.Panel.Dashboard, err = expandProfileText(it.Panel.Dashboard, params)
			if err != nil {
				return fmt.Errorf("%s.panel.dashboard: %w", at, err)
			}
			if it.Panel.Title != nil {
				v, err := expandProfileText(*it.Panel.Title, params)
				if err != nil {
					return fmt.Errorf("%s.panel.title: %w", at, err)
				}
				it.Panel.Title = &v
			}
		}
		if it.Query != nil {
			v, err := expandProfileText(it.Query.Template, params)
			if err != nil {
				return fmt.Errorf("%s.query.template: %w", at, err)
			}
			it.Query.Template = v
		}
		if it.Link != nil {
			v, err := expandProfileText(it.Link.Dashboard, params)
			if err != nil {
				return fmt.Errorf("%s.link.dashboard: %w", at, err)
			}
			it.Link.Dashboard = v
		}
	}
	return nil
}

func expandProfileText(src string, params map[string]string) (string, error) {
	var failed error
	out := profileRefRE.ReplaceAllStringFunc(src, func(ref string) string {
		m := profileRefRE.FindStringSubmatch(ref)
		v, ok := params[m[1]]
		if !ok {
			failed = fmt.Errorf("unknown profile param %q", m[1])
			return ref
		}
		return v
	})
	if failed != nil {
		return "", failed
	}
	if strings.Contains(out, "${") {
		return "", errors.New("invalid or nested ${...} reference")
	}
	return out, nil
}

func rejectMisplacedProfileRefs(s Settings) error {
	var walk func(reflect.Value, string) error
	walk = func(v reflect.Value, path string) error {
		if !v.IsValid() {
			return nil
		}
		if v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return nil
			}
			return walk(v.Elem(), path)
		}
		switch v.Kind() {
		case reflect.String:
			if !strings.Contains(v.String(), "${") {
				return nil
			}
			allowed := strings.HasSuffix(path, ".query.template") || strings.HasSuffix(path, ".panel.dashboard") || strings.HasSuffix(path, ".panel.title") || strings.HasSuffix(path, ".link.dashboard")
			if !allowed {
				return fmt.Errorf("%s: profile substitution is not allowed in this field", path)
			}
		case reflect.Struct:
			t := v.Type()
			for i := 0; i < v.NumField(); i++ {
				if t.Field(i).Tag.Get("yaml") == "-" {
					continue
				}
				name := strings.Split(t.Field(i).Tag.Get("yaml"), ",")[0]
				if name == "" {
					name = strings.ToLower(t.Field(i).Name)
				}
				if err := walk(v.Field(i), path+"."+name); err != nil {
					return nilOrFieldError(path, err)
				}
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < v.Len(); i++ {
				if err := walk(v.Index(i), fmt.Sprintf("%s.%d", path, i)); err != nil {
					return err
				}
			}
		case reflect.Map:
			iter := v.MapRange()
			for iter.Next() {
				if err := walk(iter.Value(), fmt.Sprintf("%s.%v", path, iter.Key().Interface())); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return walk(reflect.ValueOf(s), "settings")
}

// nilOrFieldError keeps reflection plumbing out of diagnostics while retaining
// the exact offending YAML-style field path.
func nilOrFieldError(_ string, err error) error { return err }

func validateEffectiveProfile(p *EffectiveProfile, datasources map[string]string) error {
	if len(p.Match) == 0 {
		return errors.New("match: at least one match entry is required")
	}
	for i, m := range p.Match {
		if len(m.Alertnames) == 0 {
			return fmt.Errorf("match.%d.alertnames: must not be empty", i)
		}
		for k := range m.Labels {
			if !labelRE.MatchString(k) {
				return fmt.Errorf("match.%d.labels.%s: invalid label name", i, k)
			}
		}
	}
	if len(p.Scope.Clusters) == 0 || len(p.Scope.Namespaces) == 0 {
		return errors.New("scope: clusters and namespaces must not be empty")
	}
	if p.Scope.Nonprod != "skip" && p.Scope.Nonprod != "queries_only" {
		return errors.New("scope.nonprod: must be skip or queries_only")
	}
	if err := validateVars(p.Vars, p.RequiredVars); err != nil {
		return err
	}
	if len(p.Items) == 0 {
		return errors.New("items: must not be empty")
	}
	if err := validateItemList(p.Items, p.Items, p.Window, datasources); err != nil {
		return fmt.Errorf("items: %w", err)
	}
	// F-1001 (E-53, answer (b), P-85): a reference of a repeat.items entry names
	// an entry of repeat.items or, failing that, of items; on a duplicate id
	// the repeat.items entry wins, as in the enrich transition (GRL-27).
	repeatBase := append(append([]Item(nil), p.Items...), p.Repeat.Items...)
	if err := validateItemList(p.Repeat.Items, repeatBase, p.Window, datasources); err != nil {
		return fmt.Errorf("repeat.items: %w", err)
	}
	rangeDefaults := defaultSettings().Defaults
	rangeDefaults.Limits = p.Limits
	rangeDefaults.Repeat.MinInterval = p.Repeat.MinInterval
	rangeDefaults.Repeat.MaxSlices = p.Repeat.MaxSlices
	if err := validateRanges(rangeDefaults); err != nil {
		return err
	}
	return nil
}

func validateVars(vars map[string]string, required []string) error {
	for k, v := range vars {
		if !labelRE.MatchString(k) || strings.EqualFold(k, "cluster") || k == "kubernetes_cluster_name" {
			return fmt.Errorf("vars.%s: invalid or cluster variable name", k)
		}
		if strings.HasPrefix(v, "label:") {
			label := strings.TrimPrefix(v, "label:")
			if !labelRE.MatchString(label) || strings.EqualFold(label, "cluster") || label == "kubernetes_cluster_name" {
				return fmt.Errorf("vars.%s: invalid or cluster source label", k)
			}
		}
	}
	seen := map[string]bool{}
	for _, k := range required {
		if seen[k] {
			return fmt.Errorf("required_vars.%s: duplicate variable", k)
		}
		seen[k] = true
		if _, ok := vars[k]; !ok {
			return fmt.Errorf("required_vars.%s: variable is not declared", k)
		}
	}
	return nil
}

func validateItemList(items, base []Item, familyWindow string, datasources map[string]string) error {
	byID := map[string]Item{}
	for _, b := range base {
		byID[b.ID] = b
	}
	seen := map[string]bool{}
	for i := range items {
		it := &items[i]
		at := it.ID
		if !itemIDRE.MatchString(it.ID) {
			return fmt.Errorf("%s.id: malformed item id", at)
		}
		if seen[it.ID] {
			return fmt.Errorf("%s: duplicate item id", at)
		}
		seen[it.ID] = true
		kinds := 0
		for _, present := range []bool{it.Panel != nil, it.Query != nil, it.ActiveAlerts != nil, it.Explore != nil, it.Link != nil, it.Compare != nil} {
			if present {
				kinds++
			}
		}
		if kinds != 1 {
			return fmt.Errorf("%s: exactly one item kind is required", at)
		}
		w := it.Window
		if w == "" {
			w = familyWindow
		}
		if err := validateItemWindow(w); err != nil {
			return fmt.Errorf("%s.window: %w", at, err)
		}
		if it.Panel != nil {
			if !uidRE.MatchString(it.Panel.Dashboard) {
				return fmt.Errorf("%s.panel.dashboard: invalid dashboard uid", at)
			}
			if (it.Panel.PanelID == nil) == (it.Panel.Title == nil) {
				return fmt.Errorf("%s.panel: exactly one of panel_id and title is required", at)
			}
			if it.Panel.PanelID != nil && *it.Panel.PanelID <= 0 {
				return fmt.Errorf("%s.panel.panel_id: must be positive", at)
			}
			if it.Panel.Title != nil && *it.Panel.Title == "" {
				return fmt.Errorf("%s.panel.title: must not be empty", at)
			}
		}
		if it.Query != nil {
			q := it.Query
			if q.Datasource == "" {
				return fmt.Errorf("%s.query.datasource: alias is required", at)
			}
			if uid := datasources[q.Datasource]; !uidRE.MatchString(uid) {
				return fmt.Errorf("%s.query.datasource: unknown grafana.datasources.%s.uid alias", at, q.Datasource)
			}
			if q.Kind != "metrics_range" && q.Kind != "metrics_instant" && q.Kind != "logs_range" {
				return fmt.Errorf("%s.query.kind: unsupported kind %q", at, q.Kind)
			}
			if q.Title == "" || q.Template == "" {
				return fmt.Errorf("%s.query: title and template are required", at)
			}
			for _, label := range q.Matchers {
				if !labelRE.MatchString(label) {
					return fmt.Errorf("%s.query.matchers.%s: invalid label name", at, label)
				}
			}
			for name, value := range q.Params {
				if !numRE.MatchString(name) || math.IsNaN(value) || math.IsInf(value, 0) {
					return fmt.Errorf("%s.query.params.%s: invalid numeric parameter", at, name)
				}
			}
		}
		if it.ActiveAlerts != nil {
			labels := it.ActiveAlerts.FilterLabels
			if len(labels) == 0 {
				labels = []string{"kubernetes_cluster_name", "team", "category"}
			}
			present := map[string]bool{}
			for _, label := range labels {
				if !labelRE.MatchString(label) || present[label] {
					return fmt.Errorf("%s.active_alerts.filter_labels.%s: invalid or duplicate label", at, label)
				}
				present[label] = true
			}
			if !present["team"] || !present["kubernetes_cluster_name"] {
				return fmt.Errorf("%s.active_alerts.filter_labels: team and kubernetes_cluster_name are required", at)
			}
		}
		if it.Link != nil && !uidRE.MatchString(it.Link.Dashboard) {
			return fmt.Errorf("%s.link.dashboard: invalid dashboard uid", at)
		}
		if it.Explore != nil {
			ref, ok := byID[it.Explore.From]
			if !ok || ref.Query == nil {
				return fmt.Errorf("%s.explore.from: must reference a query item", at)
			}
		}
		if it.Compare != nil {
			d := it.Compare.Offset.Duration()
			if d < time.Hour || d > 7*24*time.Hour {
				return fmt.Errorf("%s.compare.offset: outside inclusive range [1h, 168h]", at)
			}
			if len(it.Compare.Items) == 0 {
				return fmt.Errorf("%s.compare.items: must not be empty", at)
			}
			for _, id := range it.Compare.Items {
				ref, ok := byID[id]
				if !ok || (ref.Panel == nil && ref.Query == nil) {
					return fmt.Errorf("%s.compare.items.%s: must reference a panel or query item", at, id)
				}
			}
		}
	}
	return nil
}

func validateItemWindow(w string) error {
	if w == "" || w == "alert" || w == "since_previous" {
		return nil
	}
	if strings.HasPrefix(w, "lookback:") {
		d, err := time.ParseDuration(strings.TrimPrefix(w, "lookback:"))
		if err == nil && d > 0 {
			return nil
		}
	}
	return fmt.Errorf("must be alert, since_previous or lookback:<duration>, got %q", w)
}

func validateRunbookMappings(s *Settings) error {
	profiles := map[string]bool{}
	for _, p := range s.Profiles {
		profiles[p.Name] = true
	}
	for _, r := range s.Runbooks {
		if !runbookRE.MatchString(r.Runbook) || r.CatalogID == "" || len(r.Alertnames) == 0 {
			return fmt.Errorf("runbooks.%s: malformed runbook, catalog_id or alertnames", r.Runbook)
		}
		if (r.Profile == "") == (r.Disabled == "") {
			return fmt.Errorf("runbooks.%s: exactly one of profile and disabled reason is required", r.Runbook)
		}
		if r.Profile != "" && !profiles[r.Profile] {
			return fmt.Errorf("runbooks.%s.profile: unknown profile %q", r.Runbook, r.Profile)
		}
	}
	if s.Pilot != nil {
		seen := map[string]bool{}
		for _, name := range s.Pilot.Profiles {
			if !profiles[name] || seen[name] {
				return fmt.Errorf("pilot.profiles.%s: unknown or duplicate profile", name)
			}
			seen[name] = true
		}
	}
	return nil
}

func cloneItems(in []Item) []Item {
	if in == nil {
		return nil
	}
	out := make([]Item, len(in))
	copy(out, in)
	for i := range out {
		if in[i].Panel != nil {
			p := *in[i].Panel
			if in[i].Panel.Title != nil {
				title := *in[i].Panel.Title
				p.Title = &title
			}
			if in[i].Panel.PanelID != nil {
				id := *in[i].Panel.PanelID
				p.PanelID = &id
			}
			out[i].Panel = &p
		}
		if in[i].Query != nil {
			q := *in[i].Query
			q.Matchers = append([]string(nil), in[i].Query.Matchers...)
			q.Params = map[string]float64{}
			for k, v := range in[i].Query.Params {
				q.Params[k] = v
			}
			out[i].Query = &q
		}
		if in[i].ActiveAlerts != nil {
			a := *in[i].ActiveAlerts
			a.FilterLabels = append([]string(nil), in[i].ActiveAlerts.FilterLabels...)
			out[i].ActiveAlerts = &a
		}
		if in[i].Explore != nil {
			e := *in[i].Explore
			out[i].Explore = &e
		}
		if in[i].Link != nil {
			l := *in[i].Link
			out[i].Link = &l
		}
		if in[i].Compare != nil {
			c := *in[i].Compare
			c.Items = append([]string(nil), in[i].Compare.Items...)
			out[i].Compare = &c
		}
	}
	return out
}

func copyMap(in map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range in {
		out[k] = v
	}
	return out
}

func mergeMaps(base, override map[string]string) map[string]string {
	out := copyMap(base)
	for k, v := range override {
		out[k] = v
	}
	return out
}

func applyLimits(base Limits, patch *LimitsPatch) Limits {
	if patch == nil {
		return base
	}
	v := reflect.ValueOf(&base).Elem()
	p := reflect.ValueOf(patch).Elem()
	for i := 0; i < p.NumField(); i++ {
		if !p.Field(i).IsNil() {
			v.Field(i).Set(p.Field(i).Elem())
		}
	}
	return base
}

// RegisterTemplates validates the complete placeholder grammar and hands every
// distinct expanded query to the effector registration hook.
func RegisterTemplates(profiles []EffectiveProfile, register func(TemplateRegistration) error) error {
	for _, p := range profiles {
		seen := map[string]TemplateRegistration{}
		lists := [][]Item{p.Items, p.Repeat.Items}
		for _, items := range lists {
			for _, it := range items {
				if it.Query == nil {
					continue
				}
				kind := "metrics"
				if it.Query.Kind == "logs_range" {
					kind = "logs"
				}
				id, err := StableTemplateID(p.Name, it.ID)
				if err != nil {
					return fmt.Errorf("enrich.%s.%s: %w", p.Name, it.ID, err)
				}
				r := TemplateRegistration{ID: id, Kind: kind, Datasource: it.Query.Datasource, Text: it.Query.Template}
				if err := ValidateQueryTemplate(r.Text, it.Query.Matchers, it.Query.Params); err != nil {
					return fmt.Errorf("%s: %w", r.ID, err)
				}
				if previous, ok := seen[r.ID]; ok {
					if previous != r {
						return fmt.Errorf("%s: base and repeat registrations differ", r.ID)
					}
					continue
				}
				if err := register(r); err != nil {
					return fmt.Errorf("%s: registration failed: %w", r.ID, err)
				}
				seen[r.ID] = r
			}
		}
	}
	return nil
}

// ValidateQueryTemplate enforces PRIM-24 without substituting label values.
func ValidateQueryTemplate(text string, matchers []string, params map[string]float64) error {
	if strings.Contains(text, "${") {
		return errors.New("registered template contains an unexpanded ${...} reference")
	}
	selectorCount := 0
	values := map[string]int{}
	nums := map[string]int{}
	for pos := 0; pos < len(text); {
		open := strings.Index(text[pos:], "{{")
		close := strings.Index(text[pos:], "}}")
		if close >= 0 && (open < 0 || close < open) {
			return errors.New("unexpected }} placeholder terminator")
		}
		if open < 0 {
			break
		}
		open += pos
		end := strings.Index(text[open+2:], "}}")
		if end < 0 {
			return errors.New("unterminated {{ placeholder")
		}
		end += open + 2
		token := text[open+2 : end]
		switch {
		case token == "selector":
			selectorCount++
		case strings.HasPrefix(token, "value:") && labelRE.MatchString(strings.TrimPrefix(token, "value:")):
			values[strings.TrimPrefix(token, "value:")]++
		case strings.HasPrefix(token, "num:") && numRE.MatchString(strings.TrimPrefix(token, "num:")):
			nums[strings.TrimPrefix(token, "num:")]++
		default:
			return fmt.Errorf("invalid runtime placeholder {{%s}}", token)
		}
		pos = end + 2
	}
	matcherSet := map[string]bool{}
	for _, m := range matchers {
		matcherSet[m] = true
	}
	for name := range values {
		if !matcherSet[name] {
			return fmt.Errorf("value placeholder %s does not occur in matchers", name)
		}
	}
	if selectorCount == 0 {
		if len(values) != len(matcherSet) {
			return errors.New("template without selector must declare value placeholders for exactly all matchers")
		}
		for m := range matcherSet {
			if values[m] == 0 {
				return fmt.Errorf("missing {{value:%s}}", m)
			}
		}
	}
	if len(nums) != len(params) {
		return errors.New("numeric placeholders must exactly match params")
	}
	for name := range nums {
		if _, ok := params[name]; !ok {
			return fmt.Errorf("numeric placeholder %s does not match params", name)
		}
	}
	for name := range params {
		if nums[name] == 0 {
			return fmt.Errorf("missing {{num:%s}}", name)
		}
	}
	return nil
}

func validateBaseURL(path, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("%s: must be an absolute HTTP(S) base URL without credentials, query or fragment", path)
	}
	return nil
}

// ValidateRunbookLedger compares the runbook-keyed inventory exactly and
// diagnoses duplicates, missing rows and extra rows in deterministic order.
func ValidateRunbookLedger(got, expected []Runbook) error {
	want := map[string]int{}
	for _, r := range expected {
		want[r.Runbook]++
	}
	seen := map[string]int{}
	for _, r := range got {
		seen[r.Runbook]++
		if seen[r.Runbook] == 2 {
			return fmt.Errorf("runbooks: duplicate runbook %s", r.Runbook)
		}
	}
	missing, extra := []string{}, []string{}
	for id := range want {
		if seen[id] == 0 {
			missing = append(missing, id)
		}
	}
	for id := range seen {
		if want[id] == 0 {
			extra = append(extra, id)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) != 0 {
		return fmt.Errorf("runbooks: missing runbook(s) %s", strings.Join(missing, ","))
	}
	if len(extra) != 0 {
		return fmt.Errorf("runbooks: extra runbook(s) %s", strings.Join(extra, ","))
	}
	return nil
}

// ValidateShippedLedger additionally checks catalog IDs, alert names and the
// selected profile/disable reason against the reviewed frozen inventory.
func ValidateShippedLedger(got []Runbook) error {
	if err := ValidateRunbookLedger(got, coverageLedger); err != nil {
		return err
	}
	want := map[string]Runbook{}
	for _, r := range coverageLedger {
		want[r.Runbook] = r
	}
	for _, r := range got {
		if !reflect.DeepEqual(r, want[r.Runbook]) {
			return fmt.Errorf("runbooks.%s: ledger row differs from the frozen ITI-A-448 equality record", r.Runbook)
		}
	}
	return nil
}

// StableTemplateID validates and returns the registered ID used at a call
// boundary. Query text is intentionally not part of this API.
func StableTemplateID(profile, item string) (string, error) {
	if !templateProfileIDRE.MatchString(profile) || !itemIDRE.MatchString(item) {
		return "", errors.New("invalid profile or item id for template registration")
	}
	return "enrich." + profile + "." + item, nil
}
