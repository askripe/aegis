package effectrt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/celenv"
	"gopkg.in/yaml.v3"
)

const maxSettingsBytes = 1024 * 1024

// SettingsValidator performs domain-specific semantic checks after JSON Schema
// validation. The settings value is a fresh normalized document: a validator
// may materialize defaults in place, and those changes are retained and hashed.
type SettingsValidator func(definition *Definition, settings any) error

// LoadOptions supplies registry checks and logging without connecting to NATS.
type LoadOptions struct {
	Resolver              Resolver
	Logger                *slog.Logger
	AllowedRecordPrefixes []string
	SettingsValidator     SettingsValidator
	// DomainSettingsValidators optionally replaces a registered domain validator
	// for this load, for example with a registry-backed aggregate family check.
	DomainSettingsValidators map[string]DomainSettingsValidator
}

// LoadResult distinguishes fatal definition errors from host-local blocked or
// settings-disabled types. Definitions includes blocked types for registry and
// consumer planning; Disabled explains which ones must not fetch or register.
// Registrations carries the EFC-15 registrations of each type whose entries
// expressions evaluated (process type -> registration target -> full ids,
// sorted) and RegistrationEntries the evaluated entries (process type ->
// target -> local id -> entry).
type LoadResult struct {
	Definitions         Catalog
	Disabled            map[string]string
	Files               map[string]string
	Registrations       map[string]map[string][]string
	RegistrationEntries map[string]map[string]map[string]any
}

// LoadDefinitions reads processes/*.yaml once. Settings are never scanned as
// process definitions. A YAML/field/CEL/location error is fatal; target and
// settings failures disable only the affected types.
func LoadDefinitions(proceduresDir string, opts LoadOptions) (*LoadResult, error) {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	processDir := filepath.Join(proceduresDir, "processes")
	entries, err := os.ReadDir(processDir)
	if errors.Is(err, os.ErrNotExist) {
		return &LoadResult{Definitions: Catalog{}, Disabled: map[string]string{},
			Files:         map[string]string{},
			Registrations: map[string]map[string][]string{}, RegistrationEntries: map[string]map[string]map[string]any{}}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read process definitions: %w", err)
	}
	result := &LoadResult{Definitions: Catalog{}, Disabled: map[string]string{},
		Files:         map[string]string{},
		Registrations: map[string]map[string][]string{}, RegistrationEntries: map[string]map[string]map[string]any{}}
	prefixOwner := map[string]*Definition{}
	variables, err := LoadVariables(proceduresDir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".yaml" {
			continue
		}
		path := filepath.Join(processDir, entry.Name())
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read process %s: %w", path, err)
		}
		def, err := ParseDefinition(raw, path)
		if err != nil {
			return nil, err
		}
		if err := attachImports(def, variables); err != nil {
			return nil, err
		}
		if err := LoadDefinitionSchemas(def, proceduresDir); err != nil {
			return nil, err
		}
		if previous, exists := result.Definitions[def.Name]; exists {
			return nil, fmt.Errorf("process type %s collides in %s and %s", def.Name, previous.Source, path)
		}
		result.Definitions[def.Name] = def
		result.Files[def.Name] = path
		if def.Record != nil {
			prefix := recordPrefix(def.Record.Key)
			if previous, exists := prefixOwner[prefix]; exists {
				return nil, fmt.Errorf("record prefix %s of type %s (%s) collides with type %s (%s)", prefix, def.Name, path, previous.Name, previous.Source)
			}
			prefixOwner[prefix] = def
			if err := validateRecordPrefix(def, opts.AllowedRecordPrefixes); err != nil {
				return nil, err
			}
		}
	}
	// Settings are host-local and immutable after this pass.
	for _, name := range sortedDefinitionNames(result.Definitions) {
		def := result.Definitions[name]
		if def.SettingsRef == nil {
			continue
		}
		settings, revision, err := loadSettings(proceduresDir, def.SettingsRef)
		validated := false
		domain := registeredSettingsValidator(name)
		if override, present := opts.DomainSettingsValidators[name]; present {
			domain = override
		}
		if err == nil && domain != nil {
			err = domain(settings)
			validated = true
		}
		if err == nil && opts.SettingsValidator != nil {
			err = opts.SettingsValidator(def, settings)
			validated = true
		}
		if err == nil && validated {
			revision, err = settingsRevision(settings)
		}
		if err != nil {
			result.Disabled[name] = "settings:" + err.Error()
			opts.Logger.Error("process settings rejected", "type", name, "file", def.SettingsRef.File, "path", schemaErrorPath(err))
			continue
		}
		def.Settings = settings
		def.SettingsRevision = revision
		if evalErr := result.evaluateRegistrations(name, def, opts.Logger); evalErr != nil {
			continue
		}
	}
	// Resolve static targets after all callable definitions are known. Dynamic
	// targets are deliberately resolved only at commit.
	for _, name := range sortedDefinitionNames(result.Definitions) {
		if _, disabled := result.Disabled[name]; disabled {
			continue
		}
		def := result.Definitions[name]
		for _, target := range def.Targets {
			if !strings.Contains(target, ".") {
				callee, ok := result.Definitions[target]
				if !ok || !callee.Callable {
					result.Disabled[name] = "target_unknown:" + target
					break
				}
				if reason, blocked := result.Disabled[target]; blocked {
					result.Disabled[name] = "target_disabled:" + target + ":" + reason
					break
				}
				continue
			}
			if opts.Resolver == nil {
				continue
			}
			resolution, err := opts.Resolver.ResolveTarget(context.Background(), target)
			if err != nil {
				return nil, fmt.Errorf("resolve target %s for %s: %w", target, name, err)
			}
			if resolution.Status == "unknown" {
				result.Disabled[name] = "target_unknown:" + target
				break
			}
		}
	}
	// Dependency disablement is transitive.
	for changed := true; changed; {
		changed = false
		for _, name := range sortedDefinitionNames(result.Definitions) {
			if _, disabled := result.Disabled[name]; disabled {
				continue
			}
			for _, target := range result.Definitions[name].Targets {
				if !strings.Contains(target, ".") {
					if reason, blocked := result.Disabled[target]; blocked {
						result.Disabled[name] = "target_disabled:" + target + ":" + reason
						opts.Logger.Error("process settings rejected", "type", name, "reason", "target_disabled", "target", target)
						changed = true
						break
					}
				}
			}
		}
	}
	return result, nil
}

func sortedDefinitionNames(c Catalog) []string {
	out := make([]string, 0, len(c))
	for name := range c {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func schemaErrorPath(err error) string {
	var path interface{ Error() string }
	if errors.As(err, &path) {
		text := err.Error()
		if i := strings.Index(text, "$."); i >= 0 {
			return text[i:]
		}
	}
	return "$"
}

// lifetimeFile accepts both lifetime: open plus top-level close_on and
// idle_timeout, and the equivalent mapping form.
type lifetimeFile struct {
	Open        bool     `yaml:"open"`
	CloseOn     []string `yaml:"close_on"`
	IdleTimeout string   `yaml:"idle_timeout"`
}

type definitionFile struct {
	Kind              string           `yaml:"kind"`
	Name              string           `yaml:"name"`
	Use               yaml.Node        `yaml:"use"`
	Import            yaml.Node        `yaml:"import"`
	Initial           string           `yaml:"initial"`
	Start             []Trigger        `yaml:"start"`
	Callable          bool             `yaml:"callable"`
	Layer             string           `yaml:"layer"`
	Calls             []string         `yaml:"calls"`
	Signals           []Trigger        `yaml:"signals"`
	Publishes         []string         `yaml:"publishes"`
	Registrations     []Registration   `yaml:"registrations"`
	Timers            []TimerDecl      `yaml:"timers"`
	Targets           []string         `yaml:"targets"`
	DynamicTargets    []string         `yaml:"dynamic_targets"`
	DynamicTargetsAck bool             `yaml:"dynamic_targets_ack"`
	States            map[string]State `yaml:"states"`
	Transitions       Transitions      `yaml:"transitions"`
	Settings          *SettingsRef     `yaml:"settings"`
	ArgsSchema        string           `yaml:"args_schema"`
	OutputSchema      string           `yaml:"output_schema"`
	OnWaiting         string           `yaml:"on_waiting"`
	Schedules         []Schedule       `yaml:"schedules"`
	Record            *RecordRef       `yaml:"record"`
	Keyed             bool             `yaml:"keyed"`
	Depth             string           `yaml:"depth"`
	Lifetime          yaml.Node        `yaml:"lifetime"`
	CloseOn           []string         `yaml:"close_on"`
	IdleTimeout       string           `yaml:"idle_timeout"`
	MaxSlots          int              `yaml:"max_slots"`
	MaxLifetime       string           `yaml:"max_lifetime"`
	MaxTransitions    int              `yaml:"max_transitions"`
}

// ParseDefinition strictly decodes and compiles one process YAML document.
// A process definition SHALL NOT declare use (PRC-3, amendment P-41): the
// functions of its transitions are exactly those of PRC-23 and PRC-24, so a
// document with the member fails to load naming it.
func ParseDefinition(raw []byte, source string) (*Definition, error) {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var f definitionFile
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("process %s: %w", source, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("process %s: multiple YAML documents", source)
		}
		return nil, fmt.Errorf("process %s: %w", source, err)
	}
	if f.Kind != "process" {
		return nil, fmt.Errorf("process %s: kind must be process", source)
	}
	if f.Use.Kind != 0 {
		return nil, fmt.Errorf("process %s: member use is not allowed in a process definition (PRC-3)", source)
	}
	var imports []string
	if f.Import.Kind != 0 {
		if f.Import.Kind != yaml.SequenceNode {
			return nil, fmt.Errorf("process %s: import must be a list of variables modules", source)
		}
		if err := f.Import.Decode(&imports); err != nil {
			return nil, fmt.Errorf("process %s: import: %w", source, err)
		}
	}
	if err := validateImportSyntax(source, imports, f.Import.Kind != 0); err != nil {
		return nil, err
	}
	def := &Definition{
		Kind: f.Kind, Name: f.Name, Initial: f.Initial, Start: f.Start,
		Callable: f.Callable, Signals: f.Signals, Publishes: f.Publishes, Imports: imports,
		Registrations: f.Registrations, Timers: f.Timers, Targets: f.Targets,
		DynamicTargets: f.DynamicTargets, DynamicTargetsAck: f.DynamicTargetsAck,
		States: f.States, Transitions: f.Transitions, SettingsRef: f.Settings,
		ArgsSchema: f.ArgsSchema, OutputSchema: f.OutputSchema, OnWaiting: f.OnWaiting,
		Schedules: f.Schedules, Record: f.Record, Keyed: f.Keyed, Depth: f.Depth,
		MaxSlots: f.MaxSlots, MaxTransitions: f.MaxTransitions, Source: source,
	}
	if err := validateLibraryDeclaration(f.Layer, f.Calls, f.Targets, f.Callable); err != nil {
		return nil, fmt.Errorf("process %s: %w", source, err)
	}
	def.Layer, def.Calls = f.Layer, append([]string(nil), f.Calls...)
	def.Lifetime.CloseOn = append([]string(nil), f.CloseOn...)
	idle := f.IdleTimeout
	if f.Lifetime.Kind != 0 {
		if f.Lifetime.Kind == yaml.ScalarNode {
			var value string
			if err := f.Lifetime.Decode(&value); err != nil {
				return nil, fmt.Errorf("process %s: lifetime: %w", source, err)
			}
			switch value {
			case "open":
				def.Lifetime.Open = true
			case "", "bounded":
			default:
				return nil, fmt.Errorf("process %s: unknown lifetime %q", source, value)
			}
		} else {
			var life lifetimeFile
			if err := f.Lifetime.Decode(&life); err != nil {
				return nil, fmt.Errorf("process %s: lifetime: %w", source, err)
			}
			def.Lifetime.Open = life.Open
			def.Lifetime.CloseOn = life.CloseOn
			idle = life.IdleTimeout
		}
	}
	if idle != "" {
		if idle == "none" {
			def.Lifetime.IdleTimeout = nil
		} else {
			d, err := time.ParseDuration(idle)
			if err != nil {
				return nil, fmt.Errorf("process %s: idle_timeout: %w", source, err)
			}
			def.Lifetime.IdleTimeout = &d
		}
	} else if def.Lifetime.Open {
		d := 6 * 24 * time.Hour
		def.Lifetime.IdleTimeout = &d
	}
	if f.MaxLifetime != "" {
		d, err := time.ParseDuration(f.MaxLifetime)
		if err != nil {
			return nil, fmt.Errorf("process %s: max_lifetime: %w", source, err)
		}
		if d <= 0 {
			return nil, fmt.Errorf("process %s: max_lifetime must be positive", source)
		}
		def.MaxLifetime = d
	}
	if err := validateDeclarationMembers(source, f, def); err != nil {
		return nil, err
	}
	rev, err := definitionRevision(raw)
	if err != nil {
		return nil, fmt.Errorf("process %s: definition revision: %w", source, err)
	}
	def.DefinitionRev = rev
	if err := validateRegistrations(source, def.Registrations, def.SettingsRef); err != nil {
		return nil, err
	}
	if err := finalizeDefinition(def); err != nil {
		return nil, fmt.Errorf("process %s: %w", source, err)
	}
	if def.ArgsSchema != "" || def.OutputSchema != "" {
		// File-backed schemas are loaded by LoadDefinitionSchemas, which knows
		// the procedures root rather than guessing from the source path.
	}
	return def, nil
}

// validateDeclarationMembers applies the closed declaration-member checks of
// the process grammar that only the file path enforces: string members are
// sets without duplicates, the runtime-owned proc namespace is never a static
// or plain dynamic target, the open-lifetime members are placed only on the
// open form, schedules carry a valid five-field cron expression and a key,
// state names follow the process grammar, and the initial state is not
// terminal. Programmatically built definitions reach finalizeDefinition only,
// which keeps their construction independent of the YAML grammar.
func validateDeclarationMembers(source string, f definitionFile, def *Definition) error {
	seenTargets := map[string]bool{}
	for _, target := range def.Targets {
		if seenTargets[target] {
			return fmt.Errorf("process %s: duplicate target %s", source, target)
		}
		seenTargets[target] = true
		if target == "proc" || strings.HasPrefix(target, "proc.") {
			return fmt.Errorf("process %s: invalid static target %q", source, target)
		}
	}
	seenDynamic := map[string]bool{}
	for _, pattern := range def.DynamicTargets {
		if seenDynamic[pattern] {
			return fmt.Errorf("process %s: duplicate dynamic target pattern %s", source, pattern)
		}
		seenDynamic[pattern] = true
	}
	if def.DynamicTargetsAck && len(def.DynamicTargets) == 0 {
		return fmt.Errorf("process %s: dynamic_targets_ack has no dynamic targets", source)
	}
	// The top-level lifetime members belong to the open form; the equivalent
	// mapping members are decoded inside lifetime itself.
	if f.CloseOn != nil && !def.Lifetime.Open {
		return fmt.Errorf("process %s: close_on requires lifetime: open", source)
	}
	if f.IdleTimeout != "" && !def.Lifetime.Open {
		return fmt.Errorf("process %s: idle_timeout requires lifetime: open", source)
	}
	if def.Lifetime.Open && (f.MaxLifetime != "" || f.MaxTransitions != 0) {
		return fmt.Errorf("process %s: open lifetime has no max_lifetime or max_transitions", source)
	}
	seenCloseOn := map[string]bool{}
	for _, subject := range f.CloseOn {
		if seenCloseOn[subject] {
			return fmt.Errorf("process %s: duplicate close_on subject %s", source, subject)
		}
		seenCloseOn[subject] = true
	}
	seenSchedules := map[string]bool{}
	for _, schedule := range def.Schedules {
		if !nameRE.MatchString(schedule.Name) || seenSchedules[schedule.Name] {
			return fmt.Errorf("process %s: invalid or duplicate schedule %q", source, schedule.Name)
		}
		seenSchedules[schedule.Name] = true
		if !validCron(schedule.Cron) {
			return fmt.Errorf("process %s: schedule %s has an invalid cron expression %q", source, schedule.Name, schedule.Cron)
		}
		if schedule.Key == "" {
			return fmt.Errorf("process %s: schedule %s has an empty key", source, schedule.Name)
		}
	}
	for name := range def.States {
		if !nameRE.MatchString(name) {
			return fmt.Errorf("process %s: invalid state name %q", source, name)
		}
	}
	if def.States[def.Initial].Terminal {
		return fmt.Errorf("process %s: initial state %s is terminal", source, def.Initial)
	}
	return nil
}

// validCron accepts exactly five space-separated fields (minute, hour,
// day of month, month, day of week) with numbers, ranges, lists and steps.
func validCron(expression string) bool {
	fields := strings.Fields(expression)
	if len(fields) != 5 || strings.Join(fields, " ") != expression {
		return false
	}
	limits := [][2]int{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 7}}
	for i, field := range fields {
		if !validCronField(field, limits[i][0], limits[i][1]) {
			return false
		}
	}
	return true
}

func validCronField(field string, minimum, maximum int) bool {
	for _, part := range strings.Split(field, ",") {
		base := part
		if slash := strings.IndexByte(part, '/'); slash >= 0 {
			base = part[:slash]
			step, err := strconv.Atoi(part[slash+1:])
			if err != nil || step <= 0 {
				return false
			}
		}
		if base == "*" {
			continue
		}
		bounds := strings.Split(base, "-")
		if len(bounds) > 2 {
			return false
		}
		first, err := strconv.Atoi(bounds[0])
		if err != nil || first < minimum || first > maximum {
			return false
		}
		if len(bounds) == 2 {
			last, err := strconv.Atoi(bounds[1])
			if err != nil || last < first || last > maximum {
				return false
			}
		}
	}
	return true
}

// definitionRevision implements REG-7: def_rev is the first 16 hex
// characters of SHA-256 of the canonical definition — the EFR-11 canonical
// JSON of the parsed document, not the raw file bytes — so a comment or
// key-order edit leaves it unchanged while a changed transition changes it.
func definitionRevision(raw []byte) (string, error) {
	var doc any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return "", err
	}
	full, err := canonicalRevision(doc)
	if err != nil {
		return "", err
	}
	return full[:16], nil
}

// LoadDefinitionSchemas loads callable argument/output schemas relative to the
// settings directory. It is called by LoadDefinitionWithSchemas and hosts that
// construct definitions directly.
func LoadDefinitionSchemas(def *Definition, proceduresDir string) error {
	if def.ArgsSchema != "" {
		s, err := loadSchemaFile(proceduresDir, def.ArgsSchema)
		if err != nil {
			return fmt.Errorf("process %s args_schema: %w", def.Name, err)
		}
		def.ArgsValidator = s
	}
	if def.OutputSchema != "" {
		s, err := loadSchemaFile(proceduresDir, def.OutputSchema)
		if err != nil {
			return fmt.Errorf("process %s output_schema: %w", def.Name, err)
		}
		def.OutputValidator = s
	}
	return nil
}

func finalizeDefinition(def *Definition) error {
	if def.Kind == "" {
		def.Kind = "process"
	}
	if def.Kind != "process" {
		return errors.New("kind must be process")
	}
	if !nameRE.MatchString(def.Name) || def.Name == "proc" {
		return fmt.Errorf("invalid or reserved process type %q", def.Name)
	}
	if def.Initial == "" {
		return errors.New("initial state is required")
	}
	if (len(def.Start) == 0) == !def.Callable {
		return errors.New("declare exactly one of non-empty start or callable: true")
	}
	if def.Callable && len(def.Targets) == 0 {
		return errors.New("callable process with empty targets must be a pure CEL helper")
	}
	if def.MaxSlots < 0 || def.MaxSlots > 64 {
		return fmt.Errorf("max_slots %d outside 0..64", def.MaxSlots)
	}
	if def.MaxTransitions == 0 {
		def.MaxTransitions = 1000
	}
	if def.MaxTransitions < 1 || def.MaxTransitions > 1000 {
		return fmt.Errorf("max_transitions %d outside 1..1000", def.MaxTransitions)
	}
	if !def.Lifetime.Open {
		if def.MaxLifetime == 0 {
			def.MaxLifetime = time.Hour
		}
		if def.MaxLifetime < time.Second || def.MaxLifetime > 24*time.Hour {
			return fmt.Errorf("max_lifetime %s outside 1s..24h", def.MaxLifetime)
		}
	} else {
		if def.Callable && !def.Keyed {
			return errors.New("open lifetime for a callable module requires keyed: true")
		}
		if def.Callable && len(def.Lifetime.CloseOn) != 0 {
			return errors.New("close_on is root-only")
		}
		if def.Lifetime.IdleTimeout == nil {
			if def.Record == nil {
				return fmt.Errorf("process type %q: idle_timeout none requires a record location", def.Name)
			}
		} else if *def.Lifetime.IdleTimeout < time.Hour || *def.Lifetime.IdleTimeout > 6*24*time.Hour {
			return fmt.Errorf("idle_timeout %s outside 1h..144h", *def.Lifetime.IdleTimeout)
		}
	}
	if def.Callable && def.Record != nil {
		return errors.New("record location is root-only")
	}
	if !def.Callable && (def.Keyed || def.Depth != "" || def.ArgsSchema != "" || def.OutputSchema != "") {
		return errors.New("keyed, depth and schemas are callable-only")
	}
	if def.Callable && len(def.Schedules) != 0 {
		return errors.New("schedules are root-only")
	}
	if def.Keyed == false && def.Depth != "" {
		return errors.New("depth is allowed only for keyed modules")
	}
	if def.Depth != "" && def.Depth != "transparent" {
		return fmt.Errorf("unknown depth %q", def.Depth)
	}
	if len(def.DynamicTargets) > 8 || containsString(def.DynamicTargets, "proc.*") {
		if !def.DynamicTargetsAck {
			return errors.New("proc.* or more than 8 dynamic patterns requires dynamic_targets_ack")
		}
	}
	for _, pattern := range def.DynamicTargets {
		if !validDynamicPattern(pattern) {
			return fmt.Errorf("invalid dynamic target pattern %q", pattern)
		}
	}
	for _, target := range def.Targets {
		if !targetRE.MatchString(target) {
			return fmt.Errorf("invalid target %q", target)
		}
	}
	if def.Record != nil {
		if err := validateRecordTemplate(def.Record); err != nil {
			return fmt.Errorf("type %s record %s: %w", def.Name, def.Record.Key, err)
		}
	}
	signalSubjects := map[string]bool{}
	for _, trigger := range def.Start {
		if !strings.HasPrefix(trigger.Subject, "aegis.") || trigger.Subject == "aegis." || strings.ContainsAny(trigger.Subject, " *>") {
			return fmt.Errorf("invalid process subject %q", trigger.Subject)
		}
		if trigger.Key == "" || trigger.Keys != "" {
			return fmt.Errorf("start subject %s must declare key and must not declare keys", trigger.Subject)
		}
	}
	for _, trigger := range def.Signals {
		if !strings.HasPrefix(trigger.Subject, "aegis.") || trigger.Subject == "aegis." || strings.ContainsAny(trigger.Subject, " *>") {
			return fmt.Errorf("invalid process subject %q", trigger.Subject)
		}
		if (trigger.Key == "") == (trigger.Keys == "") {
			return fmt.Errorf("signal subject %s must declare exactly one of key or keys", trigger.Subject)
		}
	}
	if err := validatePublishes(def); err != nil {
		return err
	}
	if err := validateTimerDeclarations(def); err != nil {
		return err
	}
	// A domain module may close the entry subjects of its type (CMD-13 for
	// command): a start or signal subject outside that set fails the load.
	if allowed, restricted := registeredEntrySubjects(def.Name); restricted {
		for _, trigger := range append(append([]Trigger{}, def.Start...), def.Signals...) {
			if !containsString(allowed, trigger.Subject) {
				return fmt.Errorf("subject %s is not declared by module %s", trigger.Subject, def.Name)
			}
		}
	}
	for _, trigger := range def.Signals {
		signalSubjects[trigger.Subject] = true
	}
	for _, subject := range def.Lifetime.CloseOn {
		if !signalSubjects[subject] {
			return fmt.Errorf("close_on subject %s is not a signal", subject)
		}
	}
	if def.States == nil {
		def.States = map[string]State{def.Initial: {}}
	}
	if _, ok := def.States[def.Initial]; !ok {
		return fmt.Errorf("initial state %s is not declared", def.Initial)
	}
	def.terminal = map[string]bool{}
	for name, state := range def.States {
		if name == "" {
			return errors.New("empty state name")
		}
		if state.Terminal {
			def.terminal[name] = true
		}
	}
	return compilePrograms(def)
}

func compilePrograms(def *Definition) error {
	env, err := celenv.NewTransition()
	if err != nil {
		return err
	}
	if def.programs == nil {
		def.programs = map[string]map[string]*celenv.Program{}
	}
	compile := func(src string) (*celenv.Program, error) {
		if src == "" {
			return nil, nil
		}
		p, err := env.CompileImports(src, def.Callable, len(def.Imports) > 0)
		if err != nil {
			return nil, err
		}
		return p, nil
	}
	global := transitionSources(def.Transitions)
	if def.programs["*"] == nil {
		def.programs["*"] = map[string]*celenv.Program{}
	}
	for kind, src := range global {
		if def.programs["*"][kind] == nil {
			p, err := compile(src)
			if err != nil {
				return fmt.Errorf("global %s transition: %w", kind, err)
			}
			def.programs["*"][kind] = p
		}
	}
	for name, state := range def.States {
		if def.programs[name] == nil {
			def.programs[name] = map[string]*celenv.Program{}
		}
		for kind, src := range transitionSources(stateTransitions(state)) {
			if def.programs[name][kind] == nil {
				p, err := compile(src)
				if err != nil {
					return fmt.Errorf("state %s %s transition: %w", name, kind, err)
				}
				def.programs[name][kind] = p
			}
		}
	}
	if def.OnWaiting != "" && def.onWaitingProgram == nil {
		p, err := compile(def.OnWaiting)
		if err != nil {
			return fmt.Errorf("on_waiting transition: %w", err)
		}
		def.onWaitingProgram = p
	}
	for i := range def.Start {
		if def.Start[i].program == nil {
			p, err := compile(def.Start[i].Key)
			if err != nil {
				return fmt.Errorf("start %s key: %w", def.Start[i].Subject, err)
			}
			def.Start[i].program = p
		}
	}
	for i := range def.Signals {
		if def.Signals[i].program == nil {
			source := def.Signals[i].Key
			member := "key"
			if def.Signals[i].Keys != "" {
				source = def.Signals[i].Keys
				member = "keys"
			}
			p, err := compile(source)
			if err != nil {
				return fmt.Errorf("signal %s %s: %w", def.Signals[i].Subject, member, err)
			}
			def.Signals[i].program = p
		}
	}
	for i := range def.Registrations {
		if def.Registrations[i].program == nil {
			p, err := env.CompileRegistration(def.Registrations[i].Entries, len(def.Imports) > 0)
			if err != nil {
				return fmt.Errorf("registration %s entries: %w", def.Registrations[i].Target, err)
			}
			def.Registrations[i].program = p
		}
	}
	return nil
}

func transitionSources(t Transitions) map[string]string {
	return map[string]string{
		"start": t.Start, "signal": t.Signal, "result": t.Result,
		"timer": t.Timer, "waiting": t.Waiting, "call": t.Call,
		"call_cancelled": t.CallCancelled, "group": t.Group,
	}
}

func stateTransitions(s State) Transitions {
	return Transitions{Start: s.Start, Signal: s.Signal, Result: s.Result,
		Timer: s.Timer, Waiting: s.Waiting, Call: s.Call,
		CallCancelled: s.CallCancelled, Group: s.Group}
}

// validDynamicPattern accepts the wildcard forms of a dynamic target
// declaration: proc.* itself, <module>.* for a plain module name, and any
// static target grammar — but never the runtime-owned proc namespace as a
// plain pattern, which only the proc.* wildcard may express.
func validDynamicPattern(pattern string) bool {
	if pattern == "proc.*" {
		return true
	}
	if strings.HasSuffix(pattern, ".*") {
		base := strings.TrimSuffix(pattern, ".*")
		return base != "proc" && nameRE.MatchString(base)
	}
	return targetRE.MatchString(pattern) && pattern != "proc" && !strings.HasPrefix(pattern, "proc.")
}

// forbiddenPublishFamilies are the runtime-owned subjects no transition may
// publish (EFR-4).
var forbiddenPublishFamilies = []string{"aegis.cmd.", "aegis.res.", "aegis.wait.", "aegis.timer.", "aegis.dlq."}

// validatePublishes checks the D-27 declaration that authorizes the synthetic
// hook publication of EFR-4: valid subjects without wildcards, no forbidden
// runtime family, and no aegis.in. subject beyond the synthetic resolution.
func validatePublishes(def *Definition) error {
	seen := map[string]bool{}
	for _, subject := range def.Publishes {
		if seen[subject] {
			return fmt.Errorf("duplicate publishes subject %s", subject)
		}
		seen[subject] = true
		if !strings.HasPrefix(subject, "aegis.") || subject == "aegis." || strings.ContainsAny(subject, " *>") {
			return fmt.Errorf("invalid publishes subject %q", subject)
		}
		for _, prefix := range forbiddenPublishFamilies {
			if strings.HasPrefix(subject, prefix) {
				return fmt.Errorf("publishes subject %q is in a forbidden runtime family", subject)
			}
		}
		if strings.HasPrefix(subject, "aegis.in.") && subject != "aegis.in.youtrack.state" {
			return fmt.Errorf("publishes subject %q is not a publishable synthetic hook", subject)
		}
	}
	return nil
}

// validateTimerDeclarations checks the declared domain timer behavior flags.
func validateTimerDeclarations(def *Definition) error {
	seen := map[string]bool{}
	for _, declared := range def.Timers {
		if !validDomainTimerName(declared.Name) || seen[declared.Name] {
			return fmt.Errorf("invalid or duplicate timer declaration %q", declared.Name)
		}
		seen[declared.Name] = true
	}
	return nil
}

func containsString(list []string, want string) bool {
	for _, value := range list {
		if value == want {
			return true
		}
	}
	return false
}

var recordPlaceholderRE = regexp.MustCompile(`\{(key(?:_hash)?(?:\.[0-9]+)?)\}`)

// recordTemplatePlaceholders returns the key placeholders of a record key
// template in order, rejecting malformed braces.
func recordTemplatePlaceholders(template string) ([]string, error) {
	matches := recordPlaceholderRE.FindAllStringSubmatch(template, -1)
	if len(matches) == 0 {
		return nil, errors.New("record key template has no key placeholder")
	}
	if strings.Count(template, "{") != len(matches) || strings.Count(template, "}") != len(matches) {
		return nil, errors.New("record key template has malformed braces")
	}
	out := make([]string, 0, len(matches))
	for _, match := range matches {
		out = append(out, match[1])
	}
	return out, nil
}

// compositePlaceholderCount returns the placeholder count of a valid composite
// template ({key.0}..{key.N-1} in strict order, N >= 2), or 0 for any other
// template.
func compositePlaceholderCount(template string) int {
	placeholders, err := recordTemplatePlaceholders(template)
	if err != nil || len(placeholders) < 2 {
		return 0
	}
	for i, placeholder := range placeholders {
		if placeholder != "key."+strconv.Itoa(i) {
			return 0
		}
	}
	return len(placeholders)
}

// compositeTemplateBody is the dot-joined placeholder body of a composite
// template of n parts.
func compositeTemplateBody(n int) string {
	parts := make([]string, 0, n)
	for i := 0; i < n; i++ {
		parts = append(parts, fmt.Sprintf("{key.%d}", i))
	}
	return strings.Join(parts, ".")
}

// mirrorReservedMembers are the record members a mirror declaration may never
// replace: the runtime-owned and bookkeeping top level of every stored record.
var mirrorReservedMembers = map[string]bool{
	"status": true, "class": true, "state": true, "data": true, "params": true,
	"slots": true, "timers": true, "pending": true, "result": true, "terminal_result": true,
	"start_at": true, "created_at": true, "updated_at": true, "transitions": true,
	"event_ids": true, "events": true, "callers": true, "answered": true, "caller": true,
	"invocation": true, "pid": true, "type": true, "key": true, "def_rev": true,
	"settings_revision": true, "groups": true, "revision": true, "generation": true,
}

func validateRecordTemplate(ref *RecordRef) error {
	if ref.Bucket != "data" {
		return errors.New("record bucket must be data")
	}
	if ref.Key == "" || strings.ContainsAny(ref.Key, " \t\r\n*>\x00") {
		return errors.New("invalid record key template")
	}
	placeholders, err := recordTemplatePlaceholders(ref.Key)
	if err != nil {
		return err
	}
	// No literal may follow the last placeholder: the template ends with the
	// process key it places.
	if !strings.HasSuffix(ref.Key, "{"+placeholders[len(placeholders)-1]+"}") {
		return errors.New("record key template has a suffix after its last placeholder")
	}
	if composite := compositePlaceholderCount(ref.Key); composite >= 2 {
		// The E-8 composite grammar: dot separators, no suffix, and every part
		// named by the mandatory parts member.
		if ref.Key != ref.Key[:strings.Index(ref.Key, "{")]+compositeTemplateBody(composite) {
			return errors.New("composite placeholders must be {key.0}..{key.N} joined by dots")
		}
		if len(ref.Parts) != composite {
			return fmt.Errorf("composite key of %d placeholders needs %d named parts, got %d", composite, composite, len(ref.Parts))
		}
		seen := map[string]bool{}
		for _, name := range ref.Parts {
			if !nameRE.MatchString(name) || seen[name] {
				return fmt.Errorf("invalid or duplicate record part name %q", name)
			}
			seen[name] = true
		}
	} else {
		if len(placeholders) != 1 || (placeholders[0] != "key" && placeholders[0] != "key_hash") {
			return errors.New("template needs one {key}/{key_hash} or composite {key.0}..{key.N}")
		}
		if len(ref.Parts) != 0 {
			return errors.New("record parts are allowed only for a composite key")
		}
	}
	if strings.Contains(ref.Key, "{") || strings.Contains(ref.Key, "}") {
		probe := ref.Key
		for i, placeholder := range placeholders {
			probe = strings.Replace(probe, "{"+placeholder+"}", fmt.Sprintf("part%d", i), 1)
		}
		probe = strings.NewReplacer("{key_hash}", "hash", "{key}", "key").Replace(probe)
		if strings.ContainsAny(probe, "{}") || !recordKeyRE.MatchString(probe) {
			return errors.New("invalid placeholder or resulting key grammar")
		}
	}
	seenMirror := map[string]bool{}
	for _, mirror := range ref.Mirror {
		if !nameRE.MatchString(mirror) || mirrorReservedMembers[mirror] || seenMirror[mirror] {
			return fmt.Errorf("invalid or duplicate record mirror member %q", mirror)
		}
		seenMirror[mirror] = true
	}
	return nil
}

func recordPrefix(template string) string {
	if i := strings.Index(template, "{"); i >= 0 {
		return template[:i]
	}
	return template
}

func validateRecordPrefix(def *Definition, allowed []string) error {
	if def.Record == nil {
		return nil
	}
	if len(allowed) == 0 {
		allowed = []string{"link.", "tkr."}
	}
	prefix := recordPrefix(def.Record.Key)
	for _, candidate := range allowed {
		if prefix == candidate {
			return nil
		}
	}
	return fmt.Errorf("process %s record key template %s uses disallowed prefix %s", def.Name, def.Record.Key, prefix)
}

// RecordKey expands the E-8 placeholders by splitting the root key on colons
// into exactly as many parts as the template's composite grammar declares. No
// colon-to-dot substitution is performed for the single {key} form.
func RecordKey(ref *RecordRef, key string) (string, error) {
	if ref == nil {
		return "", errors.New("nil record location")
	}
	parts := strings.Split(key, ":")
	expected := compositePlaceholderCount(ref.Key)
	if expected > 0 {
		if len(parts) != expected {
			return "", fmt.Errorf("composite process key %q has %d parts; template requires %d", key, len(parts), expected)
		}
		for i := 0; i < expected; i++ {
			if parts[i] == "" {
				return "", fmt.Errorf("composite process key %q has an empty part %d", key, i)
			}
		}
	}
	out := strings.ReplaceAll(ref.Key, "{key_hash}", hashPrefix(key, 40))
	for i := 0; i < expected; i++ {
		out = strings.ReplaceAll(out, fmt.Sprintf("{key.%d}", i), parts[i])
	}
	out = strings.ReplaceAll(out, "{key}", key)
	if !recordKeyRE.MatchString(out) || strings.ContainsAny(out, "{}") {
		return "", fmt.Errorf("record key %q does not match bucket grammar", out)
	}
	return out, nil
}

// registrationLocalIDPattern is the local id grammar of an EFC-15
// registration entry; the full id is <process type>.<local id>.
var registrationLocalIDPattern = regexp.MustCompile(`^[a-z0-9_.-]{1,64}$`)

// validateRegistrations checks the registrations member of one process
// document (EFC-15, owner answer E-50 to F-1009): a list of {target, entries}
// for a type that declares settings, every target a target name declared
// once, every entries a non-empty CEL expression. The expressions compile
// with the definition and are evaluated by evaluateRegistrations once the
// settings have loaded.
func validateRegistrations(source string, registrations []Registration, settings *SettingsRef) error {
	if len(registrations) == 0 {
		return nil
	}
	if settings == nil {
		return fmt.Errorf("process %s: registrations require settings", source)
	}
	seen := map[string]bool{}
	for _, registration := range registrations {
		if !nameRE.MatchString(registration.Target) {
			return fmt.Errorf("process %s: invalid registration target %q", source, registration.Target)
		}
		if seen[registration.Target] {
			return fmt.Errorf("process %s: registration target %s is declared twice", source, registration.Target)
		}
		seen[registration.Target] = true
		if strings.TrimSpace(registration.Entries) == "" {
			return fmt.Errorf("process %s: registration target %s declares no entries expression", source, registration.Target)
		}
	}
	return nil
}

// evaluateRegistrations evaluates the entries expression of every
// registration of one type over its validated settings and imports (EFC-15):
// each must return a map from local id to an entry object. The result holds
// the full ids per target in Registrations and the entries in
// RegistrationEntries. A failure disables only this type with a reason that
// names the target (EFR-22).
func (r *LoadResult) evaluateRegistrations(name string, def *Definition, logger *slog.Logger) error {
	if len(def.Registrations) == 0 {
		return nil
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	disable := func(err error) error {
		r.Disabled[name] = "registrations:" + err.Error()
		logger.Error("process settings rejected", "type", name, "file", def.SettingsRef.File, "reason", "registrations", "error", err.Error())
		return err
	}
	input := map[string]any{"settings": def.Settings}
	if len(def.Imports) > 0 {
		imports := def.ImportValues
		if imports == nil {
			imports = map[string]any{}
		}
		input[celenv.RootImports] = imports
	}
	vars, err := celVars(input)
	if err != nil {
		return disable(fmt.Errorf("registration input: %v", err))
	}
	ids := make(map[string][]string, len(def.Registrations))
	entries := make(map[string]map[string]any, len(def.Registrations))
	for _, registration := range def.Registrations {
		if registration.program == nil {
			return disable(fmt.Errorf("registration target %s: entries expression is not compiled", registration.Target))
		}
		value, err := registration.program.Eval(vars)
		if err != nil {
			return disable(fmt.Errorf("registration target %s: entries evaluation failed: %v", registration.Target, err))
		}
		native, err := nativeCEL(value)
		if err != nil {
			return disable(fmt.Errorf("registration target %s: entries conversion: %v", registration.Target, err))
		}
		built, ok := native.(map[string]any)
		if !ok {
			return disable(fmt.Errorf("registration target %s: entries must be a map from local id to entry, got %T", registration.Target, native))
		}
		for _, local := range sortedKeys(built) {
			if !registrationLocalIDPattern.MatchString(local) {
				return disable(fmt.Errorf("registration target %s: local id %q does not match [a-z0-9_.-]{1,64}", registration.Target, local))
			}
			if _, object := built[local].(map[string]any); !object {
				return disable(fmt.Errorf("registration target %s: entry %s.%s is not an object", registration.Target, name, local))
			}
			ids[registration.Target] = append(ids[registration.Target], name+"."+local)
		}
		entries[registration.Target] = built
	}
	r.Registrations[name] = ids
	r.RegistrationEntries[name] = entries
	return nil
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for key := range m {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func loadSettings(proceduresDir string, ref *SettingsRef) (any, string, error) {
	if ref == nil {
		return nil, "", nil
	}
	if ref.File == "" || ref.Schema == "" {
		return nil, "", errors.New("settings file and schema are required")
	}
	path, err := confinedPath(filepath.Join(proceduresDir, "settings"), ref.File)
	if err != nil {
		return nil, "", err
	}
	raw, err := readSettingsDocument(path)
	if err != nil {
		return nil, "", err
	}
	normalized, err := decodeYAML(raw)
	if err != nil {
		return nil, "", fmt.Errorf("settings YAML: %w", err)
	}
	schema, err := loadSchemaFile(proceduresDir, ref.Schema)
	if err != nil {
		return nil, "", err
	}
	if err := schema.Validate(normalized); err != nil {
		return nil, "", err
	}
	revision, err := settingsRevision(normalized)
	if err != nil {
		return nil, "", err
	}
	return normalized, revision, nil
}

// settingsRevision derives the immutable revision of a loaded settings value
// from the canonical form of the value after every validator ran, so defaults
// a validator materialized in place are covered.
func settingsRevision(value any) (string, error) {
	return canonicalRevision(value)
}

func loadSchemaFile(proceduresDir, name string) (*Schema, error) {
	path, err := confinedPath(filepath.Join(proceduresDir, "settings"), name)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseSchema(raw)
}
