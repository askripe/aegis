// Package reconcile contains the pure validation helpers used by the
// reconciliation process definitions. Process decisions and finding computation
// remain in CEL; this package does not implement another process runtime.
package reconcile

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	DefaultCron        = "17 */6 * * *"
	DefaultMinInterval = 10 * time.Minute
	DefaultLookback    = 14 * 24 * time.Hour
	DefaultGrace       = 30 * time.Minute
	DefaultMaxRun      = 15 * time.Minute
	DefaultMaxFindings = 500
	DefaultMaxYTCalls  = 200
	MaxCronPeriod      = 5 * 24 * time.Hour
)

// Settings is the validated immutable reconcile settings value. The Text
// members preserve the duration strings exposed to CEL by the process loader.
type Settings struct {
	Cron             string        `yaml:"cron" json:"cron"`
	OnStart          bool          `yaml:"on_start" json:"on_start"`
	MinInterval      time.Duration `yaml:"-" json:"-"`
	Lookback         time.Duration `yaml:"-" json:"-"`
	Grace            time.Duration `yaml:"-" json:"-"`
	MaxRun           time.Duration `yaml:"-" json:"-"`
	MaxFindings      int           `yaml:"max_findings" json:"max_findings"`
	MaxYTCalls       int           `yaml:"max_yt_calls" json:"max_yt_calls"`
	Report           ReportSink    `yaml:"report" json:"report"`
	ReportEmpty      bool          `yaml:"report_empty" json:"report_empty"`
	UnresolvedStates []string      `yaml:"unresolved_states" json:"unresolved_states"`

	MinIntervalText string `yaml:"min_interval" json:"min_interval"`
	LookbackText    string `yaml:"lookback" json:"lookback"`
	GraceText       string `yaml:"grace" json:"grace"`
	MaxRunText      string `yaml:"max_run" json:"max_run"`
}

// ReportSink configures the optional direct YouTrack summary comment. An empty
// issue disables the sink; reply_to comments are independent of this setting.
type ReportSink struct {
	Issue string `yaml:"issue" json:"issue"`
}

// DefaultSettings returns RCN-13 defaults with fresh slices and maps.
func DefaultSettings() Settings {
	return Settings{
		Cron: DefaultCron, MinInterval: DefaultMinInterval, Lookback: DefaultLookback,
		Grace: DefaultGrace, MaxRun: DefaultMaxRun, MaxFindings: DefaultMaxFindings,
		MaxYTCalls: DefaultMaxYTCalls, UnresolvedStates: []string{"Open", "In Progress"},
		MinIntervalText: "10m", LookbackText: "336h", GraceText: "30m", MaxRunText: "15m",
	}
}

// ParseSettings decodes exactly one closed-schema YAML document, applies
// defaults, and performs validations JSON Schema alone cannot express.
func ParseSettings(input []byte) (Settings, error) {
	dec := yaml.NewDecoder(bytes.NewReader(input))
	dec.KnownFields(true)
	var raw Settings
	if err := dec.Decode(&raw); err != nil {
		return Settings{}, fmt.Errorf("reconcile settings: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return Settings{}, errors.New("reconcile settings: multiple YAML documents")
		}
		return Settings{}, fmt.Errorf("reconcile settings: %w", err)
	}
	return ValidateSettings(raw)
}

// ValidateNormalizedSettings adapts the normalized map supplied by the
// definition loader's settings hook to the strict domain decoder. Hosts can
// register this function for both reconciliation process types without
// another YAML decode.
func ValidateNormalizedSettings(value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("reconcile settings: %w", err)
	}
	_, err = ParseSettings(raw)
	return err
}

// ValidateSettings applies defaults and validates every reconciliation-owned
// setting. No repair switch or category allowlist is accepted by the decoder.
func ValidateSettings(raw Settings) (Settings, error) {
	defaults := DefaultSettings()
	if raw.Cron == "" {
		raw.Cron = defaults.Cron
	}
	if err := ValidateCron(raw.Cron); err != nil {
		return Settings{}, err
	}
	var err error
	if raw.MinIntervalText == "" {
		raw.MinInterval, raw.MinIntervalText = defaults.MinInterval, defaults.MinIntervalText
	} else if raw.MinInterval, err = time.ParseDuration(raw.MinIntervalText); err != nil || raw.MinInterval <= 0 {
		return Settings{}, errors.New("reconcile settings: min_interval must be a positive duration")
	}
	if raw.LookbackText == "" {
		raw.Lookback, raw.LookbackText = defaults.Lookback, defaults.LookbackText
	} else if raw.Lookback, err = time.ParseDuration(raw.LookbackText); err != nil || raw.Lookback <= 0 {
		return Settings{}, errors.New("reconcile settings: lookback must be a positive duration")
	}
	if raw.GraceText == "" {
		raw.Grace, raw.GraceText = defaults.Grace, defaults.GraceText
	} else if raw.Grace, err = time.ParseDuration(raw.GraceText); err != nil || raw.Grace < 0 {
		return Settings{}, errors.New("reconcile settings: grace must be a non-negative duration")
	}
	if raw.MaxRunText == "" {
		raw.MaxRun, raw.MaxRunText = defaults.MaxRun, defaults.MaxRunText
	} else if raw.MaxRun, err = time.ParseDuration(raw.MaxRunText); err != nil || raw.MaxRun <= 0 || raw.MaxRun > 24*time.Hour {
		return Settings{}, errors.New("reconcile settings: max_run must be between 1ns and 24h")
	}
	if raw.MaxFindings == 0 {
		raw.MaxFindings = defaults.MaxFindings
	}
	if raw.MaxFindings < 1 || raw.MaxFindings > DefaultMaxFindings {
		return Settings{}, errors.New("reconcile settings: max_findings must be between 1 and 500")
	}
	if raw.MaxYTCalls == 0 {
		raw.MaxYTCalls = defaults.MaxYTCalls
	}
	if raw.MaxYTCalls < 1 {
		return Settings{}, errors.New("reconcile settings: max_yt_calls must be positive")
	}
	if raw.UnresolvedStates == nil {
		raw.UnresolvedStates = append([]string(nil), defaults.UnresolvedStates...)
	}
	if len(raw.UnresolvedStates) == 0 {
		return Settings{}, errors.New("reconcile settings: unresolved_states must not be empty")
	}
	seen := map[string]bool{}
	for _, state := range raw.UnresolvedStates {
		if state == "" || strings.TrimSpace(state) != state || strings.ContainsAny(state, "\r\n") {
			return Settings{}, errors.New("reconcile settings: unresolved_states contains an invalid state")
		}
		if seen[state] {
			return Settings{}, fmt.Errorf("reconcile settings: duplicate unresolved state %q", state)
		}
		seen[state] = true
	}
	if strings.ContainsAny(raw.Report.Issue, "\r\n") {
		return Settings{}, errors.New("reconcile settings: report.issue is invalid")
	}
	return raw, nil
}

// cronSpec is the numeric five-field UTC cron subset used by process schedules.
type cronSpec struct {
	minute, hour, dom, month, dow map[int]bool
	domStar, dowStar              bool
	times                         []int
}

// ValidateCron rejects malformed schedules and every schedule whose adjacent
// occurrences can be more than five days apart. The four-year verification
// interval includes leap-day and year-boundary gaps.
func ValidateCron(expression string) error {
	spec, err := parseCron(expression)
	if err != nil {
		return fmt.Errorf("reconcile settings: cron: %w", err)
	}
	start := time.Date(2023, time.January, 1, 0, 0, 0, 0, time.UTC)
	// A schedule that occurs on every calendar day cannot have a gap over 24h.
	// Prove that directly instead of walking millions of per-minute occurrences.
	daily := true
	for day := start; day.Before(start.Add(400 * 24 * time.Hour)); day = day.AddDate(0, 0, 1) {
		if !spec.month[int(day.Month())] || !spec.dayMatches(day) {
			daily = false
			break
		}
	}
	if daily {
		return nil
	}
	first, ok := spec.next(start)
	if !ok {
		return errors.New("reconcile settings: cron has no occurrence in the validation interval")
	}
	previous := first
	until := start.Add(4 * 365 * 24 * time.Hour)
	for previous.Before(until) {
		next, ok := spec.next(previous)
		if !ok || next.Sub(previous) > MaxCronPeriod {
			return errors.New("reconcile settings: cron period exceeds 5d")
		}
		previous = next
	}
	return nil
}

func parseCron(expression string) (*cronSpec, error) {
	fields := strings.Fields(expression)
	if len(fields) != 5 || strings.Join(fields, " ") != strings.TrimSpace(expression) {
		return nil, errors.New("expected five single-space-separated fields")
	}
	bounds := [5][2]int{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 7}}
	sets := make([]map[int]bool, 5)
	stars := make([]bool, 5)
	for i, field := range fields {
		set, star, err := parseCronField(field, bounds[i][0], bounds[i][1], i)
		if err != nil {
			return nil, fmt.Errorf("field %d: %w", i+1, err)
		}
		sets[i], stars[i] = set, star
	}
	s := &cronSpec{minute: sets[0], hour: sets[1], dom: sets[2], month: sets[3], dow: sets[4], domStar: stars[2], dowStar: stars[4]}
	for minute := range s.minute {
		for hour := range s.hour {
			s.times = append(s.times, hour*60+minute)
		}
	}
	for i := 1; i < len(s.times); i++ {
		for j := i; j > 0 && s.times[j] < s.times[j-1]; j-- {
			s.times[j], s.times[j-1] = s.times[j-1], s.times[j]
		}
	}
	if len(s.times) == 0 {
		return nil, errors.New("schedule has no times")
	}
	return s, nil
}

func parseCronField(field string, low, high int, fieldIndex int) (map[int]bool, bool, error) {
	out := map[int]bool{}
	star := field == "*"
	dow := fieldIndex == 4
	for _, part := range strings.Split(field, ",") {
		if part == "" {
			return nil, false, errors.New("empty list item")
		}
		base, stepText, hasStep := strings.Cut(part, "/")
		step := 1
		if hasStep {
			parsed, err := strconv.Atoi(stepText)
			if err != nil || parsed <= 0 {
				return nil, false, errors.New("invalid step")
			}
			step = parsed
		}
		start, end := low, high
		if base != "*" {
			bounds := strings.Split(base, "-")
			if len(bounds) > 2 {
				return nil, false, errors.New("invalid range")
			}
			parsed, err := parseCronValue(bounds[0], fieldIndex)
			if err != nil {
				return nil, false, errors.New("invalid number")
			}
			start, end = parsed, parsed
			if len(bounds) == 2 {
				parsed, err = parseCronValue(bounds[1], fieldIndex)
				if err != nil {
					return nil, false, errors.New("invalid range")
				}
				end = parsed
			} else if hasStep {
				end = high
			}
		} else if !hasStep && len(field) > 1 {
			star = false
		}
		if start < low || end > high || start > end {
			return nil, false, errors.New("value outside range")
		}
		for value := start; value <= end; {
			if dow && value == 7 {
				out[0] = true
			} else {
				out[value] = true
			}
			if step > end-value {
				break
			}
			value += step
		}
	}
	return out, star, nil
}

func parseCronValue(value string, fieldIndex int) (int, error) {
	if number, err := strconv.Atoi(value); err == nil {
		return number, nil
	}
	names := map[int][]string{
		3: {"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"},
		4: {"sun", "mon", "tue", "wed", "thu", "fri", "sat"},
	}[fieldIndex]
	for index, name := range names {
		if strings.EqualFold(value, name) {
			if fieldIndex == 3 {
				return index + 1, nil
			}
			return index, nil
		}
	}
	return 0, errors.New("invalid cron value")
}

// next returns the first occurrence strictly after t. The 400-day ceiling is
// sufficient to reject annual and sparser schedules under the 5-day rule.
func (s *cronSpec) next(t time.Time) (time.Time, bool) {
	t = t.UTC().Truncate(time.Minute).Add(time.Minute)
	day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	for range 400 {
		if s.month[int(day.Month())] && s.dayMatches(day) {
			for _, minute := range s.times {
				candidate := day.Add(time.Duration(minute) * time.Minute)
				if !candidate.Before(t) {
					return candidate, true
				}
			}
		}
		day = day.AddDate(0, 0, 1)
	}
	return time.Time{}, false
}

func (s *cronSpec) dayMatches(day time.Time) bool {
	dom := s.dom[day.Day()]
	dow := s.dow[int(day.Weekday())]
	if !s.domStar && !s.dowStar {
		return dom || dow
	}
	return dom && dow
}
