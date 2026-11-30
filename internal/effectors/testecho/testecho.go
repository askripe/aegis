// Package testecho implements the test-only loopback effector target
// test.echo of add-alert-enrichment task 2.7. The target declares its manifest
// exactly like a production effector target and registers through the normal
// registry path (registry.Agent.RegisterEffector over the registry and catalog
// KV buckets); it executes every command locally with no network, no upstream
// client and no external state. It succeeds on the first attempt and its output
// echoes the declared argument fields, so end-to-end tests can assert that an
// external identity supplied in args (EFC-11) survives a re-arm above the
// caller while cmd_id and effect_key change.
package testecho

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/registry"
)

// Target and Op form the operation identity test.echo; commands reach this
// target on aegis.cmd.test.echo.
const (
	Target = "test"
	Op     = "echo"
)

// The documented argument and output formats of the loopback operation. The
// caller-supplied name is the external identity of the effect (EFC-11): the
// args schema pattern is its documented format, and it is echoed verbatim in
// the output.
const (
	argsSchemaText   = `{"type":"object","properties":{"name":{"type":"string","pattern":"^[a-z0-9][a-z0-9._-]{0,127}$"}},"required":["name"],"additionalProperties":false}`
	outputSchemaText = `{"type":"object","properties":{"outcome":{"const":"ok"},"echo_of":{"type":"string"}},"required":["outcome","echo_of"],"additionalProperties":false}`
)

// CommandSubject is the single command subject of the loopback target.
func CommandSubject() string {
	return "aegis.cmd." + Target + "." + Op
}

// OperationManifest returns the processor-side operation manifest used with
// effector.NewProcessor. The operation is read class: a pure loopback has no
// external write to reconcile or repeat.
func OperationManifest() effector.OperationManifest {
	return effector.OperationManifest{
		Class:      effector.Read,
		ArgsSchema: schemaMap(argsSchemaText),
		Outcomes:   []string{"ok"},
		Errors:     []effector.ErrorDescriptor{{Class: effector.ClassInvalid, Code: effector.CodeArgsSchema}},
		Limits: effector.Limits{
			Concurrency: 4, MaxInFlight: 8, AttemptTimeout: time.Second,
			MaxAttempts: 1, Backoff: time.Millisecond, BackoffMax: 10 * time.Millisecond,
			RateKeys: []string{},
		},
	}
}

// Manifest returns the registration-shaped manifest for the normal target
// registration path: registry.Agent.RegisterEffector validates it, contends
// the instance id, writes manifest.test to the catalog bucket and starts the
// live heartbeat, exactly as a production effector role does.
func Manifest(instance, version string, startedAt time.Time) registry.Manifest {
	return registry.Manifest{
		V: 1, Target: Target, Version: version, Instance: instance, StartedAt: startedAt,
		ReplicasMax: 1, Identity: registry.Identity{}, Gates: map[string]string{},
		Ops: map[string]registry.Operation{
			Op: {
				Class:      registry.ClassRead,
				ArgsSchema: json.RawMessage(argsSchemaText), OutputSchema: json.RawMessage(outputSchemaText),
				Outcomes: []string{"ok"},
				Errors:   []registry.ErrorDeclaration{{Class: string(effector.ClassInvalid), Code: effector.CodeArgsSchema}},
				Limits: registry.Limits{
					Concurrency: 4, MaxInFlight: 8, AttemptTimeout: registry.NewDuration(time.Second),
					MaxAttempts: 1, Backoff: registry.NewDuration(time.Millisecond),
					BackoffMax: registry.NewDuration(10 * time.Millisecond), RateKeys: []string{},
				},
			},
		},
	}
}

// Arrival records one command that reached the loopback target, before any
// gate held it, so a test can observe the command identities as they arrive.
// CallerPID is the pid of the calling process: a re-arm above the caller
// changes it together with cmd_id and effect_key (EFC-11).
type Arrival struct {
	CmdID     string
	EffectKey string
	CallerPID string
	Name      string
	Args      map[string]any
}

// Execution records one completed loopback execution with its echoed output.
type Execution struct {
	CmdID     string
	EffectKey string
	Name      string
	Args      map[string]any
	Output    map[string]any
}

// Effector is the loopback operation. It is safe for concurrent use.
type Effector struct {
	mu         sync.Mutex
	arrivals   []Arrival
	executions []Execution
	// gate, when non-nil, holds every execution until it is closed; a test
	// uses it to keep echo answers past a caller's deadline (EFR-10, EFC-11).
	gate chan struct{}
}

// New constructs the loopback operation.
func New() *Effector { return &Effector{} }

// Hold makes every execution wait until Release is called.
func (e *Effector) Hold() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.gate == nil {
		e.gate = make(chan struct{})
	}
}

// Release lets held executions proceed; it is idempotent.
func (e *Effector) Release() {
	e.mu.Lock()
	gate := e.gate
	e.gate = nil
	e.mu.Unlock()
	if gate != nil {
		close(gate)
	}
}

// Arrivals returns a copy of the recorded command arrivals.
func (e *Effector) Arrivals() []Arrival {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Arrival, len(e.arrivals))
	copy(out, e.arrivals)
	return out
}

// Executions returns a copy of the completed executions in completion order.
func (e *Effector) Executions() []Execution {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Execution, len(e.executions))
	copy(out, e.executions)
	return out
}

// Identify validates the caller-supplied external identity (EFC-11): the
// semantic name in args is the identity of the effect, never a command-derived
// substitute. Its documented format is the args schema pattern, which the
// processor checks before Identify (EFC-13); a missing or empty name is
// invalid args_schema.
func (e *Effector) Identify(cmd effector.Command) (effector.Identity, *effector.Error) {
	name, ok := cmd.Args["name"].(string)
	if !ok || name == "" {
		return effector.Identity{}, effector.Failure(effector.ClassInvalid, effector.CodeArgsSchema)
	}
	return effector.Identity{Name: name}, nil
}

// Execute echoes the declared fields and always succeeds on the first attempt.
func (e *Effector) Execute(ctx context.Context, request effector.Request) effector.AttemptResult {
	name, ok := request.Command.Args["name"].(string)
	if !ok || name == "" {
		return effector.AttemptResult{Failure: effector.Failure(effector.ClassInvalid, effector.CodeArgsSchema)}
	}
	e.mu.Lock()
	e.arrivals = append(e.arrivals, Arrival{
		CmdID: request.Command.CmdID, EffectKey: request.Command.EffectKey,
		CallerPID: request.Command.Caller.PID, Name: name, Args: cloneArgs(request.Command.Args),
	})
	gate := e.gate
	e.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return effector.AttemptResult{Failure: effector.Failure(effector.ClassTimeout, effector.CodeTimeout)}
		}
	}
	output := map[string]any{"outcome": "ok", "echo_of": name}
	e.mu.Lock()
	e.executions = append(e.executions, Execution{
		CmdID: request.Command.CmdID, EffectKey: request.Command.EffectKey,
		Name: name, Args: cloneArgs(request.Command.Args), Output: cloneArgs(output),
	})
	e.mu.Unlock()
	return effector.AttemptResult{Output: output}
}

// Reconcile never runs for a read-class operation; a found answer with the
// echoed identity is returned defensively if it is ever called.
func (e *Effector) Reconcile(_ context.Context, request effector.Request) effector.ReconcileResult {
	name, _ := request.Command.Args["name"].(string)
	return effector.ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok", "echo_of": name}}
}

func cloneArgs(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}
	out := make(map[string]any, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}

func schemaMap(text string) map[string]any {
	var document map[string]any
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	if err := decoder.Decode(&document); err != nil {
		return map[string]any{"type": "object"}
	}
	return document
}
