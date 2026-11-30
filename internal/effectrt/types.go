// Package effectrt implements the generic, asynchronous CEL process runtime.
// Domain decisions live in process YAML; this package owns durable records,
// compare-and-set commits, deterministic calls, slots, timers, pending effects,
// keyed modules, waiting signals, and all-or-nothing group operations.
package effectrt

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sync/atomic"
	"time"

	"github.com/askripe/aegis/internal/celenv"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
)

const (
	// MaxEventBytes is the largest event that may reach CEL evaluation.
	MaxEventBytes = 256 * 1024
	// MaxRecordBytes is the encoded process-record ceiling.
	MaxRecordBytes = 768 * 1024
	// MaxArgsBytes is the command-argument ceiling.
	MaxArgsBytes = 64 * 1024
	// MaxCommandBytes and MaxResultBytes are the effect-envelope ceilings.
	MaxCommandBytes = 256 * 1024
	MaxResultBytes  = 256 * 1024
	// MaxEventIDs bounds the replay window of start and signal identities.
	MaxEventIDs = 64
	// MaxAnswered bounds keyed-module answer history.
	MaxAnswered = 256
	// MaxCASReevaluations is the number of re-read/re-evaluate attempts.
	MaxCASReevaluations = 3
)

var (
	// ErrCASExhausted asks the consumer to NAK with a randomized bounded delay.
	ErrCASExhausted = errors.New("effectrt: compare-and-set retries exhausted")
	// ErrHalted tells a fetch supervisor not to fetch a halted process type.
	ErrHalted = errors.New("effectrt: process type halted")
	// ErrNotProcessEvent identifies a delivery outside the definition filters.
	ErrNotProcessEvent = errors.New("effectrt: not a process event")
	nameRE             = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
	targetRE           = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}(\.[a-z][a-z0-9_]{0,30})?$`)
	slotRE             = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}(\.[0-9]{1,4})?$`)
	keyedKeyRE         = regexp.MustCompile(`^[A-Za-z0-9._:=-]{1,128}$`)
	recordKeyRE        = regexp.MustCompile(`^[A-Za-z0-9._:=-]+$`)
)

// RetryPolicy is copied into each command. The runtime never retries an
// external operation itself; the effector owns that policy's execution.
type RetryPolicy struct {
	MaxAttempts int           `json:"max_attempts"`
	Backoff     time.Duration `json:"-"`
	BackoffMax  time.Duration `json:"-"`
}

func (r RetryPolicy) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		MaxAttempts int    `json:"max_attempts"`
		Backoff     string `json:"backoff"`
		BackoffMax  string `json:"backoff_max"`
	}{r.MaxAttempts, durationText(r.Backoff), durationText(r.BackoffMax)})
}

func (r *RetryPolicy) UnmarshalJSON(b []byte) error {
	var v struct {
		MaxAttempts int    `json:"max_attempts"`
		Backoff     string `json:"backoff"`
		BackoffMax  string `json:"backoff_max"`
	}
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	var err error
	r.MaxAttempts = v.MaxAttempts
	if r.Backoff, err = time.ParseDuration(v.Backoff); err != nil {
		return fmt.Errorf("retry.backoff: %w", err)
	}
	if r.BackoffMax, err = time.ParseDuration(v.BackoffMax); err != nil {
		return fmt.Errorf("retry.backoff_max: %w", err)
	}
	return nil
}

// Caller identifies exactly one waiting slot of a calling process.
type Caller struct {
	Type  string `json:"type"`
	PID   string `json:"pid"`
	Slot  string `json:"slot"`
	Gen   int    `json:"gen"`
	Depth int    `json:"depth"`
}

// Command is the common EFC command envelope. Key is present only on keyed
// module commands. Opts never participates in command/effect identities.
type Command struct {
	V         int            `json:"v"`
	Kind      string         `json:"kind"`
	CmdID     string         `json:"cmd_id"`
	EffectKey string         `json:"effect_key"`
	Corr      string         `json:"corr"`
	Target    string         `json:"target"`
	Op        string         `json:"op"`
	Caller    Caller         `json:"caller"`
	ReplyTo   string         `json:"reply_to"`
	Args      map[string]any `json:"args"`
	IssuedAt  string         `json:"issued_at"`
	NotAfter  string         `json:"not_after"`
	Retry     RetryPolicy    `json:"retry"`
	Key       string         `json:"key,omitempty"`
	Opts      map[string]any `json:"opts,omitempty"`
}

// Error describes a final, secret-free effect failure.
type Error struct {
	Class   string `json:"class"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

// Result is the common EFC result envelope.
type Result struct {
	V          int            `json:"v"`
	Kind       string         `json:"kind"`
	CmdID      string         `json:"cmd_id"`
	EffectKey  string         `json:"effect_key"`
	Corr       string         `json:"corr"`
	Target     string         `json:"target"`
	Op         string         `json:"op"`
	Caller     Caller         `json:"caller"`
	Status     string         `json:"status"`
	Output     map[string]any `json:"output"`
	Error      *Error         `json:"error"`
	Attempts   int            `json:"attempts"`
	FinishedAt string         `json:"finished_at"`
	ReplyTo    string         `json:"-"`
}

// Trigger binds a subject to the pure CEL expression producing its process key.
// Signals may instead use Keys to fan out one delivery to distinct non-empty keys.
type Trigger struct {
	Subject string `yaml:"subject" json:"subject"`
	Key     string `yaml:"key,omitempty" json:"key,omitempty"`
	Keys    string `yaml:"keys,omitempty" json:"keys,omitempty"`
	program *celenv.Program
}

// SettingsRef identifies immutable settings and their JSON Schema.
type SettingsRef struct {
	File   string `yaml:"file" json:"file"`
	Schema string `yaml:"schema" json:"schema"`
}

// RecordRef places a root record in the data bucket. Key is a literal prefix
// followed by exactly one {key}, {key_hash}, or the composite placeholders
// {key.0}..{key.N} of the E-8 grammar; Parts names the composite parts and is
// mandatory for a composite key.
type RecordRef struct {
	Bucket string   `yaml:"bucket" json:"bucket"`
	Key    string   `yaml:"key" json:"key"`
	Parts  []string `yaml:"parts,omitempty" json:"parts,omitempty"`
	Mirror []string `yaml:"mirror,omitempty" json:"mirror,omitempty"`
}

// Registration is one EFC-15 registration declaration of a process
// definition: the effector target and the CEL expression that derives its
// entries (local id -> entry object) from the validated settings and, for a
// type that declares import, the imports root (owner answer E-50, P-69).
type Registration struct {
	Target  string `yaml:"target" json:"target"`
	Entries string `yaml:"entries" json:"entries"`
	program *celenv.Program
}

// TimerDecl declares the runtime-owned behavior of one domain timer name.
type TimerDecl struct {
	Name string `yaml:"name" json:"name"`
	// RootTrace marks work not caused by a hook (OBS-3): the timer's firing
	// starts its own root trace instead of inheriting the arming transition's
	// trace headers.
	RootTrace bool `yaml:"root_trace,omitempty" json:"root_trace,omitempty"`
}

// Lifetime configures an open root process. IdleTimeout is nil only for none.
type Lifetime struct {
	Open        bool
	CloseOn     []string
	IdleTimeout *time.Duration
}

// State describes terminal behavior and optional state-specific CEL sources.
// Sources override the corresponding process-wide transition.
type State struct {
	Terminal      bool   `yaml:"terminal,omitempty" json:"terminal,omitempty"`
	Start         string `yaml:"start,omitempty" json:"start,omitempty"`
	Signal        string `yaml:"signal,omitempty" json:"signal,omitempty"`
	Result        string `yaml:"result,omitempty" json:"result,omitempty"`
	Timer         string `yaml:"timer,omitempty" json:"timer,omitempty"`
	Waiting       string `yaml:"waiting,omitempty" json:"waiting,omitempty"`
	Call          string `yaml:"call,omitempty" json:"call,omitempty"`
	CallCancelled string `yaml:"call_cancelled,omitempty" json:"call_cancelled,omitempty"`
	Group         string `yaml:"group,omitempty" json:"group,omitempty"`
}

// Transitions contains process-wide CEL sources, used when a state has no
// state-specific override.
type Transitions struct {
	Start         string `yaml:"start,omitempty" json:"start,omitempty"`
	Signal        string `yaml:"signal,omitempty" json:"signal,omitempty"`
	Result        string `yaml:"result,omitempty" json:"result,omitempty"`
	Timer         string `yaml:"timer,omitempty" json:"timer,omitempty"`
	Waiting       string `yaml:"waiting,omitempty" json:"waiting,omitempty"`
	Call          string `yaml:"call,omitempty" json:"call,omitempty"`
	CallCancelled string `yaml:"call_cancelled,omitempty" json:"call_cancelled,omitempty"`
	Group         string `yaml:"group,omitempty" json:"group,omitempty"`
}

// Schedule is a root-only recurring scheduler declaration. The scheduler
// package owns recurrence; process loading validates and preserves it.
type Schedule struct {
	Name string `yaml:"name" json:"name"`
	Cron string `yaml:"cron" json:"cron"`
	Key  string `yaml:"key" json:"key"`
}

// Definition is one fully validated process definition. Programs are compiled
// once at load and safe for concurrent evaluation.
type Definition struct {
	Kind     string    `yaml:"kind" json:"kind"`
	Name     string    `yaml:"name" json:"name"`
	Initial  string    `yaml:"initial" json:"initial"`
	Start    []Trigger `yaml:"start,omitempty" json:"start,omitempty"`
	Callable bool      `yaml:"callable,omitempty" json:"callable,omitempty"`
	// Layer and Calls are the GRL-1 library declarations of a callable module.
	Layer   string    `yaml:"layer,omitempty" json:"layer,omitempty"`
	Calls   []string  `yaml:"calls,omitempty" json:"calls,omitempty"`
	Signals []Trigger `yaml:"signals,omitempty" json:"signals,omitempty"`
	// Publishes lists the synthetic hook subjects this type may publish (D-27).
	// It authorizes publication only; it never subscribes.
	Publishes []string `yaml:"publishes,omitempty" json:"publishes,omitempty"`
	// Imports lists the variables modules the type reads as imports.<module>
	// (owner answer E-35/E-36, P-47); ImportValues holds their values after
	// LoadDefinitions.
	Imports      []string       `yaml:"import,omitempty" json:"import,omitempty"`
	ImportValues map[string]any `yaml:"-" json:"-"`
	// Registrations are the EFC-15 startup registrations of a type with
	// settings: per target a CEL entries expression over settings (and imports)
	// returning local id -> entry, evaluated once the settings are validated.
	Registrations []Registration `yaml:"registrations,omitempty" json:"registrations,omitempty"`
	// Timers declares runtime-owned behavior of domain timer names.
	Timers            []TimerDecl      `yaml:"timers,omitempty" json:"timers,omitempty"`
	Targets           []string         `yaml:"targets" json:"targets"`
	DynamicTargets    []string         `yaml:"dynamic_targets,omitempty" json:"dynamic_targets,omitempty"`
	DynamicTargetsAck bool             `yaml:"dynamic_targets_ack,omitempty" json:"dynamic_targets_ack,omitempty"`
	States            map[string]State `yaml:"states" json:"states"`
	Transitions       Transitions      `yaml:"transitions" json:"transitions"`
	SettingsRef       *SettingsRef     `yaml:"settings,omitempty" json:"settings,omitempty"`
	ArgsSchema        string           `yaml:"args_schema,omitempty" json:"args_schema,omitempty"`
	OutputSchema      string           `yaml:"output_schema,omitempty" json:"output_schema,omitempty"`
	OnWaiting         string           `yaml:"on_waiting,omitempty" json:"on_waiting,omitempty"`
	Schedules         []Schedule       `yaml:"schedules,omitempty" json:"schedules,omitempty"`
	Record            *RecordRef       `yaml:"record,omitempty" json:"record,omitempty"`
	Keyed             bool             `yaml:"keyed,omitempty" json:"keyed,omitempty"`
	Depth             string           `yaml:"depth,omitempty" json:"depth,omitempty"`
	Lifetime          Lifetime         `yaml:"-" json:"-"`
	MaxSlots          int              `yaml:"max_slots" json:"max_slots"`
	MaxLifetime       time.Duration    `yaml:"-" json:"-"`
	MaxTransitions    int              `yaml:"max_transitions" json:"max_transitions"`
	Settings          any              `yaml:"-" json:"-"`
	SettingsRevision  string           `yaml:"-" json:"-"`
	Source            string           `yaml:"-" json:"-"`
	DefinitionRev     string           `yaml:"-" json:"-"`
	ArgsValidator     SchemaValidator  `yaml:"-" json:"-"`
	OutputValidator   SchemaValidator  `yaml:"-" json:"-"`
	programs          map[string]map[string]*celenv.Program
	onWaitingProgram  *celenv.Program
	terminal          map[string]bool
}

// Module returns a copy of d, preventing mutation of shared definitions.
func (d *Definition) Module() Definition {
	if d == nil {
		return Definition{}
	}
	return *d
}

// Terminal reports whether state is declared terminal.
func (d *Definition) Terminal(state string) bool { return d.terminal[state] }

// ModuleCatalog resolves callable definitions for keyed and depth semantics.
type ModuleCatalog interface {
	ProcessModule(name string) (*Definition, bool)
}

// Catalog is an immutable in-memory catalog assembled at host startup.
type Catalog map[string]*Definition

// ProcessModule implements ModuleCatalog.
func (c Catalog) ProcessModule(name string) (*Definition, bool) {
	d, ok := c[name]
	return d, ok && d.Callable
}

// SchemaValidator is implemented by process-definition and registry schemas.
type SchemaValidator interface {
	Validate(any) error
}

// TargetResolution is the registry answer used at load and every commit.
type TargetResolution struct {
	Status       string // available, unavailable, unknown
	Queue        bool
	ArgsSchema   SchemaValidator
	ValidateArgs func(map[string]any) error
	Retry        RetryPolicy
	Transparent  bool
	Keyed        bool
}

// Resolver is the clean boundary to the registry package.
type Resolver interface {
	ResolveTarget(ctx context.Context, target string) (TargetResolution, error)
}

// Publication is one pending bus write with its immutable replay identity.
type Publication struct {
	Subject string
	MsgID   string
	Data    []byte
	Headers map[string]string
}

// Publisher is the clean boundary to the event bus/outbox implementation.
type Publisher interface {
	Publish(ctx context.Context, p Publication) error
}

// PublisherFunc adapts a function to Publisher.
type PublisherFunc func(context.Context, Publication) error

// Publish implements Publisher.
func (f PublisherFunc) Publish(ctx context.Context, p Publication) error { return f(ctx, p) }

// Timer is one scheduler operation, persisted in pending before it is applied.
type Timer struct {
	TimerID string            `json:"timer_id"`
	Name    string            `json:"name"`
	Gen     int               `json:"gen"`
	Due     time.Time         `json:"due"`
	Status  string            `json:"status"`
	Subject string            `json:"subject,omitempty"`
	MsgID   string            `json:"msg_id,omitempty"`
	Data    json.RawMessage   `json:"data,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

// Scheduler is the clean boundary to the durable timer implementation.
type Scheduler interface {
	Arm(ctx context.Context, timer Timer) error
	Cancel(ctx context.Context, timerID string) error
}

// Slot is one generation-fenced outstanding call.
type Slot struct {
	Status    string         `json:"status"`
	Gen       int            `json:"gen"`
	CmdID     string         `json:"cmd_id,omitempty"`
	Corr      string         `json:"corr,omitempty"`
	Target    string         `json:"target,omitempty"`
	Deadline  time.Time      `json:"deadline,omitempty"`
	TimerID   string         `json:"timer_id,omitempty"`
	CommitAt  time.Time      `json:"commit_at,omitempty"`
	ChildPID  string         `json:"child_pid,omitempty"`
	Module    string         `json:"module,omitempty"`
	EffectKey string         `json:"effect_key,omitempty"`
	Depth     int            `json:"depth,omitempty"`
	Waiting   map[string]any `json:"waiting,omitempty"`
	// Callers holds, for a slot armed by a keyed module with the call member
	// callers, the cmd_ids of the callers whose items the call carries; the
	// waiting signals of the slot are forwarded only to them (EFR-25). A
	// pointer keeps an explicit empty list distinct from an absent member
	// across the JSON round trip of the record.
	Callers *[]string `json:"callers,omitempty"`
}

// PendingItem is one atomic post-commit effect. Data is the full immutable
// command/result/event payload, never a reference to mutable transition data.
type PendingItem struct {
	ID      string            `json:"id"`
	Kind    string            `json:"kind"`
	Subject string            `json:"subject,omitempty"`
	MsgID   string            `json:"msg_id,omitempty"`
	Data    json.RawMessage   `json:"data,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Timer   *Timer            `json:"timer,omitempty"`
	TimerID string            `json:"timer_id,omitempty"`
	Put     *Put              `json:"put,omitempty"`
	Compact *Compact          `json:"compact,omitempty"`
	Halt    *HaltOperation    `json:"halt,omitempty"`
}

// Put is a whitelisted data-bucket side write.
type Put struct {
	BucketAlias string         `json:"bucket_alias"`
	Key         string         `json:"key"`
	Value       map[string]any `json:"value"`
	Mode        string         `json:"mode"`
}

// Compact is one idempotent membership compaction operation.
type Compact struct {
	Link    string          `json:"link"`
	Episode string          `json:"episode"`
	Value   json.RawMessage `json:"value"`
}

// HaltOperation makes per-type group counters replay-safe through pending.
type HaltOperation struct {
	Type    string `json:"type"`
	Op      string `json:"op"`
	Outcome string `json:"outcome"`
}

// Answered retains a keyed caller's stable result for duplicate commands.
type Answered struct {
	CmdID  string `json:"cmd_id"`
	Result Result `json:"result"`
}

// Record is the durable process object. Foreign retains all non-runtime
// top-level members at declared data-bucket locations.
type Record struct {
	Type           string                     `json:"type"`
	PID            string                     `json:"pid"`
	Key            string                     `json:"key"`
	Status         string                     `json:"status"`
	Class          string                     `json:"class,omitempty"`
	State          string                     `json:"state"`
	Data           map[string]any             `json:"data"`
	Params         map[string]any             `json:"params,omitempty"`
	Result         map[string]any             `json:"result,omitempty"`
	TerminalResult *Result                    `json:"terminal_result,omitempty"`
	StartAt        time.Time                  `json:"start_at"`
	DefRev         DefRevisions               `json:"def_rev,omitempty"`
	Transitions    uint64                     `json:"transitions"`
	Slots          map[string]*Slot           `json:"slots"`
	Timers         map[string]*Timer          `json:"timers"`
	Pending        []PendingItem              `json:"pending"`
	EventIDs       []string                   `json:"event_ids"`
	Invocation     *Command                   `json:"invocation,omitempty"`
	Callers        map[string]Command         `json:"callers,omitempty"`
	Answered       []Answered                 `json:"answered,omitempty"`
	Foreign        map[string]json.RawMessage `json:"-"`
	pendingLogs    []logEntry
	// pendingRejections are the targets of REG-9 run-time rejections of this
	// transition, counted only when the record commits.
	pendingRejections []string
	groupAction       *applyResult
	groupOutcome      *Group
	// groupFinish keeps the runtime-owned outcome of a group operation that
	// finished in this transition, for a failure record built after it.
	groupFinish *groupFinish
	revision    uint64
	location    recordLocation
}

var runtimeRecordMembers = map[string]bool{
	"type": true, "pid": true, "key": true, "status": true, "class": true,
	"state": true, "data": true, "params": true, "result": true, "terminal_result": true, "start_at": true,
	"def_rev": true, "transitions": true, "slots": true, "timers": true, "pending": true,
	"event_ids": true, "invocation": true, "callers": true, "answered": true,
}

// DefRevisions carries the two definition revisions of HST-4 (E-16, amendment
// P-2): Created is the revision of the creating host, Committed the revision of
// the last committing host. A record written before the object form carried a
// plain def_rev string; it reads as Committed with an empty Created, which the
// first v2 commit fills (P-2). Outside the process record def_rev stays a
// string (registry mod.<type>.*/module.<type> and cron.<type>.<name>).
type DefRevisions struct {
	Created   string `json:"created,omitempty"`
	Committed string `json:"committed,omitempty"`
}

// UnmarshalJSON accepts the object form and the legacy plain string form.
func (d *DefRevisions) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '"' {
		var legacy string
		if err := json.Unmarshal(b, &legacy); err != nil {
			return err
		}
		d.Created, d.Committed = "", legacy
		return nil
	}
	type plain DefRevisions
	var p plain
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&p); err != nil {
		return err
	}
	*d = DefRevisions(p)
	return nil
}

// MarshalJSON omits the member when no revision was ever recorded.
func (d DefRevisions) MarshalJSON() ([]byte, error) {
	if d.Created == "" && d.Committed == "" {
		return []byte("null"), nil
	}
	type plain DefRevisions
	return json.Marshal(plain(d))
}

// UnmarshalJSON preserves unknown members verbatim.
func (r *Record) UnmarshalJSON(b []byte) error {
	type plain Record
	var p plain
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&p); err != nil {
		return err
	}
	*r = Record(p)
	var all map[string]json.RawMessage
	if err := json.Unmarshal(b, &all); err != nil {
		return err
	}
	r.Foreign = map[string]json.RawMessage{}
	for k, v := range all {
		if !runtimeRecordMembers[k] {
			r.Foreign[k] = append(json.RawMessage(nil), v...)
		}
	}
	if r.Data == nil {
		r.Data = map[string]any{}
	} else {
		r.Data = normalizeNumbers(r.Data).(map[string]any)
	}
	if r.Params != nil {
		r.Params = normalizeNumbers(r.Params).(map[string]any)
	}
	if r.Result != nil {
		r.Result = normalizeNumbers(r.Result).(map[string]any)
	}
	for _, slot := range r.Slots {
		if slot.Waiting != nil {
			slot.Waiting = normalizeNumbers(slot.Waiting).(map[string]any)
		}
	}
	if r.Invocation != nil && r.Invocation.Args != nil {
		r.Invocation.Args = normalizeNumbers(r.Invocation.Args).(map[string]any)
	}
	for id, command := range r.Callers {
		if command.Args != nil {
			command.Args = normalizeNumbers(command.Args).(map[string]any)
			r.Callers[id] = command
		}
	}
	for i := range r.Answered {
		if r.Answered[i].Result.Output != nil {
			r.Answered[i].Result.Output = normalizeNumbers(r.Answered[i].Result.Output).(map[string]any)
		}
	}
	if r.Slots == nil {
		r.Slots = map[string]*Slot{}
	}
	if r.Timers == nil {
		r.Timers = map[string]*Timer{}
	}
	if r.Pending == nil {
		r.Pending = []PendingItem{}
	}
	if r.EventIDs == nil {
		r.EventIDs = []string{}
	}
	return nil
}

// MarshalJSON writes runtime members plus unchanged foreign members.
func (r Record) MarshalJSON() ([]byte, error) {
	type plain Record
	persisted := r
	if len(r.Callers) != 0 {
		// Attached callers need their envelope for replies, cancellation, waiting
		// fanout and depth accounting. Their args are already represented by the
		// keyed module's items; persisting a second payload copy can otherwise
		// exhaust the record budget before AGG-9's collection bound is reached.
		persisted.Callers = make(map[string]Command, len(r.Callers))
		for id, command := range r.Callers {
			command.Args = nil
			persisted.Callers[id] = command
		}
	}
	base, err := json.Marshal(plain(persisted))
	if err != nil {
		return nil, err
	}
	var all map[string]json.RawMessage
	if err := json.Unmarshal(base, &all); err != nil {
		return nil, err
	}
	for k, v := range r.Foreign {
		if !runtimeRecordMembers[k] {
			all[k] = v
		}
	}
	if r.DefRev.Created == "" && r.DefRev.Committed == "" {
		delete(all, "def_rev")
	}
	return json.Marshal(all)
}

// Revision is the KV revision used by the current CAS attempt.
func (r *Record) Revision() uint64 { return r.revision }

// Event is the pure input envelope delivered to a transition.
type Event struct {
	Kind      string    `json:"kind"`
	ID        string    `json:"id"`
	Subject   string    `json:"subject"`
	Seq       uint64    `json:"seq"`
	At        time.Time `json:"-"`
	Data      any       `json:"data"`
	Restarted bool      `json:"restarted"`
	Key       string    `json:"-"`
	PID       string    `json:"-"`
	Slot      string    `json:"slot,omitempty"`
	Result    *Result   `json:"-"`
	Command   *Command  `json:"-"`
	// RecordRevision is the revision reserved for a keyed incarnation's first
	// transition. It is exposed to CEL through event.data._record_revision.
	RecordRevision uint64 `json:"-"`
	TimerName      string `json:"timer_name,omitempty"`
	Gen            int    `json:"gen,omitempty"`
	// Recurring marks the scheduler's SCH-9 recurring timer payload, which is
	// routed to its start/signal root before the delivery is evaluated.
	Recurring bool              `json:"-"`
	Headers   map[string]string `json:"-"`
	Waiting   map[string]any    `json:"waiting,omitempty"`
}

// Delivery is one stream message before envelope classification.
type Delivery struct {
	Type         string
	Subject      string
	Data         []byte
	MsgID        string
	Seq          uint64
	StreamTime   time.Time
	NumDelivered int
	Headers      map[string]string
}

// GroupOptions controls runtime-owned group waits and halt thresholds.
type GroupOptions struct {
	StepWait  time.Duration
	HaltAfter int
}

// Metrics is intentionally small; the observability package can adapt counters
// and gauges without the runtime importing a metrics implementation.
type Metrics interface {
	GroupOutcome(processType, kind, outcome string)
	ModuleHalted(processType string, halted bool)
	// Transition counts one committed transition (outcome committed, failed or
	// declined) and its evaluation-to-commit duration (OBS-9, OBS-10).
	Transition(processType, entry, outcome string, duration time.Duration)
	// TransitionError counts one transition error by OBS-11 class.
	TransitionError(processType, class string)
	// TargetCheckRejected counts one REG-9 run-time target rejection.
	TargetCheckRejected(processType, phase, target string)
	// DomainOutcome reports the domain outcome of one committed or declined
	// transition, for metrics derived from it (operator commands, OBS-10).
	DomainOutcome(processType string, outcome DomainOutcome)
	// Consumed counts one settlement of a process delivery.
	Consumed(consumer, outcome string)
	// QueueWait observes the first-delivery queue wait of a process delivery.
	QueueWait(consumer string, numDelivered uint64, published, delivered time.Time)
	// HookAge observes the hook age when the handling of a delivery finishes.
	HookAge(unit, hookAt string, finished time.Time)
	// HookFinal observes aegis_hook_final_seconds when a process finishes on a
	// hook path, with the carried Aegis-Hook-Source and Aegis-Hook-At values
	// (OBS-9, D-24).
	HookFinal(source, unit, hookAt string, final time.Time)
	// InFlight and InFlightLimit export local process work (OBS-12).
	InFlight(unit string, value int)
	InFlightLimit(unit string, value int)
}

// DomainOutcome is the bounded domain result of one transition: the output
// member outcome and note of a committed transition, or the decline reason of
// a declined start, with the committed record data and the event data.
type DomainOutcome struct {
	Outcome string
	Note    string
	Decline string
	Data    map[string]any
	Event   map[string]any
}

// MetricsFuncs adapts observability callbacks.
type MetricsFuncs struct {
	GroupOutcomeFunc        func(string, string, string)
	ModuleHaltedFunc        func(string, bool)
	TransitionFunc          func(string, string, string, time.Duration)
	TransitionErrorFunc     func(string, string)
	TargetCheckRejectedFunc func(string, string, string)
	DomainOutcomeFunc       func(string, DomainOutcome)
	ConsumedFunc            func(string, string)
	QueueWaitFunc           func(string, uint64, time.Time, time.Time)
	HookAgeFunc             func(string, string, time.Time)
	HookFinalFunc           func(string, string, string, time.Time)
	InFlightFunc            func(string, int)
	InFlightLimitFunc       func(string, int)
}

// GroupOutcome implements Metrics.
func (m MetricsFuncs) GroupOutcome(t, k, o string) {
	if m.GroupOutcomeFunc != nil {
		m.GroupOutcomeFunc(t, k, o)
	}
}

// ModuleHalted implements Metrics.
func (m MetricsFuncs) ModuleHalted(t string, h bool) {
	if m.ModuleHaltedFunc != nil {
		m.ModuleHaltedFunc(t, h)
	}
}

// Transition implements Metrics.
func (m MetricsFuncs) Transition(t, entry, outcome string, d time.Duration) {
	if m.TransitionFunc != nil {
		m.TransitionFunc(t, entry, outcome, d)
	}
}

// TransitionError implements Metrics.
func (m MetricsFuncs) TransitionError(t, class string) {
	if m.TransitionErrorFunc != nil {
		m.TransitionErrorFunc(t, class)
	}
}

// TargetCheckRejected implements Metrics.
func (m MetricsFuncs) TargetCheckRejected(t, phase, target string) {
	if m.TargetCheckRejectedFunc != nil {
		m.TargetCheckRejectedFunc(t, phase, target)
	}
}

// DomainOutcome implements Metrics.
func (m MetricsFuncs) DomainOutcome(t string, outcome DomainOutcome) {
	if m.DomainOutcomeFunc != nil {
		m.DomainOutcomeFunc(t, outcome)
	}
}

// Consumed implements Metrics.
func (m MetricsFuncs) Consumed(consumer, outcome string) {
	if m.ConsumedFunc != nil {
		m.ConsumedFunc(consumer, outcome)
	}
}

// QueueWait implements Metrics.
func (m MetricsFuncs) QueueWait(consumer string, n uint64, published, delivered time.Time) {
	if m.QueueWaitFunc != nil {
		m.QueueWaitFunc(consumer, n, published, delivered)
	}
}

// HookAge implements Metrics.
func (m MetricsFuncs) HookAge(unit, hookAt string, finished time.Time) {
	if m.HookAgeFunc != nil {
		m.HookAgeFunc(unit, hookAt, finished)
	}
}

// HookFinal implements Metrics.
func (m MetricsFuncs) HookFinal(source, unit, hookAt string, final time.Time) {
	if m.HookFinalFunc != nil {
		m.HookFinalFunc(source, unit, hookAt, final)
	}
}

// InFlight implements Metrics.
func (m MetricsFuncs) InFlight(unit string, value int) {
	if m.InFlightFunc != nil {
		m.InFlightFunc(unit, value)
	}
}

// InFlightLimit implements Metrics.
func (m MetricsFuncs) InFlightLimit(unit string, value int) {
	if m.InFlightLimitFunc != nil {
		m.InFlightLimitFunc(unit, value)
	}
}

// Dependencies are explicit interfaces to packages owned outside effectrt.
type Dependencies struct {
	Proc      store.Store
	Data      store.Store
	Catalog   store.Store
	Publisher Publisher
	Scheduler Scheduler
	Resolver  Resolver
	Modules   ModuleCatalog
	Clock     func() time.Time
	Logger    *slog.Logger
	Metrics   Metrics
	Group     GroupOptions
	Retry     RetryPolicy
	Halts     *HaltSet
	// Telemetry starts the proc.transition spans of the runtime (OBS-3,
	// OBS-6). It may be nil; every use is guarded.
	Telemetry *telemetry.Telemetry
	// CompactDisabled reflects a failed STR-9 storage capability check.
	CompactDisabled bool
	// MemberTTL documents the storage policy; natsx applies the actual KeyTTL.
	MemberTTL time.Duration
	// Instance is the host instance id (REG-2). The runtime writes it into the
	// ingress member of every synthetic hook envelope it publishes on
	// aegis.in.* (ING-10: ingress is the publishing instance).
	Instance string
}

// Engine executes one process type. Any number of Engine instances may share
// the same stores and durable consumers; correctness relies on CAS, not mutexes.
type Engine struct {
	def       *Definition
	proc      store.Store
	data      store.Store
	catalog   store.Store
	publisher Publisher
	instance  string
	scheduler Scheduler
	resolver  Resolver
	modules   ModuleCatalog
	clock     func() time.Time
	logger    *slog.Logger
	metrics   Metrics
	group     GroupOptions
	retry     RetryPolicy
	halts     *HaltSet
	telemetry *telemetry.Telemetry
	compact   bool
	memberTTL time.Duration
	// inFlight counts the deliveries this instance is handling (OBS-12).
	inFlight atomic.Int64
}

// New validates the runtime dependencies and finalizes definition defaults.
func New(def *Definition, deps Dependencies) (*Engine, error) {
	if def == nil {
		return nil, errors.New("effectrt: nil process definition")
	}
	if err := finalizeDefinition(def); err != nil {
		return nil, err
	}
	if deps.Proc == nil {
		return nil, errors.New("effectrt: process store is required")
	}
	if deps.Publisher == nil {
		return nil, errors.New("effectrt: publisher is required")
	}
	if deps.Scheduler == nil {
		return nil, errors.New("effectrt: scheduler is required")
	}
	if def.Record != nil && deps.Data == nil {
		return nil, errors.New("effectrt: data store is required by record location")
	}
	if def.Keyed && def.Callable == false {
		return nil, fmt.Errorf("effectrt: %s: keyed requires callable", def.Name)
	}
	if deps.Clock == nil {
		deps.Clock = time.Now
	}
	if deps.Logger == nil {
		deps.Logger = slog.New(slog.DiscardHandler)
	}
	if deps.Metrics == nil {
		deps.Metrics = MetricsFuncs{}
	}
	if deps.Group.StepWait == 0 {
		deps.Group.StepWait = 10 * time.Minute
	}
	if deps.Group.StepWait < time.Minute || deps.Group.StepWait > time.Hour {
		return nil, fmt.Errorf("effectrt: group step wait %s outside 1m..60m", deps.Group.StepWait)
	}
	if deps.Group.HaltAfter == 0 {
		deps.Group.HaltAfter = 3
	}
	if deps.Group.HaltAfter < 1 || deps.Group.HaltAfter > 20 {
		return nil, fmt.Errorf("effectrt: group halt_after %d outside 1..20", deps.Group.HaltAfter)
	}
	if deps.Halts == nil {
		deps.Halts = NewHaltSet()
	}
	e := &Engine{
		def: def, proc: deps.Proc, data: deps.Data, catalog: deps.Catalog,
		publisher: deps.Publisher, scheduler: deps.Scheduler, resolver: deps.Resolver,
		modules: deps.Modules, clock: deps.Clock, logger: deps.Logger,
		metrics: deps.Metrics, group: deps.Group, retry: deps.Retry,
		halts: deps.Halts, telemetry: deps.Telemetry,
		compact: !deps.CompactDisabled, memberTTL: deps.MemberTTL,
		instance: deps.Instance,
	}
	deps.Halts.observe(def.Name, deps.Logger, deps.Metrics)
	return e, nil
}

// Definition returns the immutable loaded definition.
func (e *Engine) Definition() *Definition { return e.def }

// HaltSet returns the shared fetch gate.
func (e *Engine) HaltSet() *HaltSet { return e.halts }

func durationText(d time.Duration) string {
	if d == 0 {
		return "0s"
	}
	return d.String()
}
