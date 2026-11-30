package host

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
)

const (
	ProcessAckWait    = 30 * time.Second
	ProcessMaxDeliver = 20
)

// Type is the host-facing projection of a validated process definition. The
// runtime retains the complete definition and owns Handler. Subjects contains
// every start/command/signal/result/wait/timer subject in canonical (unprefixed)
// form; NewService adds the four runtime subjects when the loader omitted them.
type Type struct {
	Name             string
	DefinitionRev    string
	SettingsRevision string
	Callable         bool
	Keyed            bool
	Targets          []string
	DynamicTargets   []string
	ArgsSchema       any
	OutputSchema     any
	Subjects         []string
	Handler          bus.Handler

	// SettingsError is the per-host EFR-22 rejection. Such a type is visible to
	// dependent target checks but gets no registration or consumer on this host.
	SettingsError error
}

// ConsumerSpec is the complete EFR-19 consumer shape. It deliberately uses a
// subject list rather than a single filter: process consumers have multiple
// declared and runtime-generated entry points.
type ConsumerSpec struct {
	Name              string
	Subjects          []string
	Concurrency       int
	MaxAckPending     int
	AckWait           time.Duration
	MaxDeliver        int
	DeadLetterSubject string
	NakDelay          time.Duration
}

// ConsumerDriver is implemented by the shared bus adapter. Ensure creates or
// validates a durable without fetching. Start returns only after its workers
// have parked a pull request and are therefore eligible for deliveries.
type ConsumerDriver interface {
	Ensure(ctx context.Context, spec ConsumerSpec) error
	Start(ctx context.Context, spec ConsumerSpec, handler bus.Handler) error
}

// SelectTypes applies host.enable without silently ignoring a typo. Returned
// definitions retain their loader order; consumer start order is deterministic
// by type name in NewService.
func SelectTypes(loaded []Type, enable []string) ([]Type, error) {
	byName := make(map[string]Type, len(loaded))
	for _, definition := range loaded {
		if definition.Name == "" {
			return nil, fmt.Errorf("host: loaded process type has an empty name")
		}
		if _, exists := byName[definition.Name]; exists {
			return nil, fmt.Errorf("host: duplicate process type %s", definition.Name)
		}
		byName[definition.Name] = definition
	}
	if len(enable) == 0 {
		enable = []string{"*"}
	}
	if len(enable) == 1 && enable[0] == "*" {
		out := slices.Clone(loaded)
		slices.SortFunc(out, func(a, b Type) int { return strings.Compare(a.Name, b.Name) })
		return out, nil
	}
	seen := make(map[string]bool, len(enable))
	out := make([]Type, 0, len(enable))
	for _, name := range enable {
		if name == "*" {
			return nil, fmt.Errorf("host: host.enable mixes wildcard and names")
		}
		if seen[name] {
			return nil, fmt.Errorf("host: host.enable contains duplicate type %s", name)
		}
		seen[name] = true
		definition, ok := byName[name]
		if !ok {
			return nil, fmt.Errorf("host: enabled process type %s is not loaded", name)
		}
		out = append(out, definition)
	}
	slices.SortFunc(out, func(a, b Type) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// ProcessConsumer derives one durable and all its filters from the same mapped
// definition. Message identifiers are intentionally not inputs.
func ProcessConsumer(mapper SubjectMapper, definition Type, tuning config.HostTypeConfig) (ConsumerSpec, error) {
	if tuning.Concurrency == 0 {
		tuning.Concurrency = 4
	}
	if tuning.MaxInFlight == 0 {
		tuning.MaxInFlight = 32
	}
	if tuning.Concurrency < 1 || tuning.Concurrency > 32 || tuning.MaxInFlight < 1 || tuning.MaxInFlight > 256 {
		return ConsumerSpec{}, fmt.Errorf("host: invalid consumer bounds for %s", definition.Name)
	}
	if definition.Handler == nil {
		return ConsumerSpec{}, fmt.Errorf("host: process type %s has no runtime handler", definition.Name)
	}
	canonical := append([]string{}, definition.Subjects...)
	canonical = append(canonical,
		"aegis.res."+definition.Name,
		"aegis.wait."+definition.Name,
		"aegis.timer."+definition.Name,
		"aegis.sig."+definition.Name,
	)
	seen := make(map[string]bool, len(canonical))
	subjects := make([]string, 0, len(canonical))
	for _, declared := range canonical {
		if seen[declared] {
			continue
		}
		seen[declared] = true
		mapped, err := mapper.Subject(declared)
		if err != nil {
			return ConsumerSpec{}, fmt.Errorf("host: process type %s: %w", definition.Name, err)
		}
		subjects = append(subjects, mapped)
	}
	if len(subjects) == 0 {
		return ConsumerSpec{}, fmt.Errorf("host: process type %s has no entry subjects", definition.Name)
	}
	dlq, err := mapper.Subject("aegis.dlq.proc." + definition.Name)
	if err != nil {
		return ConsumerSpec{}, err
	}
	return ConsumerSpec{
		Name: mapper.ProcessConsumer(definition.Name), Subjects: subjects,
		Concurrency: tuning.Concurrency, MaxAckPending: tuning.MaxInFlight,
		AckWait: ProcessAckWait, MaxDeliver: ProcessMaxDeliver, DeadLetterSubject: dlq,
	}, nil
}
