// Package dryrun implements the shadow-only effector. It executes commands
// through the common effector processor while replacing every upstream operation
// with a deterministic local fixture. It has no HTTP client, token source, or
// registry manifest.
package dryrun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/store"
)

const (
	normalResultPrefix = "aegis.res."
	shadowIssueCounter = "mark.dryrun.create_issue.counter"
)

var shadowSubjectMapper = func() host.SubjectMapper {
	mapper, err := host.NewSubjectMapper(host.ShadowMode)
	if err != nil {
		panic(err)
	}
	return mapper
}()

// ResultSubject returns the shadow result subject for a calling process type.
func ResultSubject(callerType string) string {
	return shadowSubjectMapper.MustSubject(normalResultPrefix + callerType)
}

// Fixtures maps a fully qualified target.operation to its successful output.
// The outcome defaults to ok and create_issue receives SHADOW-<n> when no issue
// fixture is supplied. Fixture maps are copied at construction and execution.
type Fixtures map[string]map[string]any

// Effector executes any target operation locally. Supporting multiple targets in
// one process is the documented dry-run exception to the one-target rule.
type Effector struct {
	effects   store.Store
	publisher effector.Publisher
	fixtures  Fixtures
	logger    *slog.Logger

	mu         sync.Mutex
	processors map[string]*effector.Processor
	now        func() time.Time
}

// New constructs a dry-run effector. The supplied store must be the shadow
// effects store. All subjects passed to publisher are shadow subjects, even
// though the common processor internally validates normal result envelopes.
func New(effects store.Store, publisher effector.Publisher, fixtures Fixtures, logger *slog.Logger) (*Effector, error) {
	if effects == nil || publisher == nil {
		return nil, errors.New("dryrun: shadow effects store and publisher are required")
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	copied := make(Fixtures, len(fixtures))
	for operation, output := range fixtures {
		if strings.Count(operation, ".") != 1 {
			return nil, fmt.Errorf("dryrun: fixture %q must be target.operation", operation)
		}
		copied[operation] = clone(output)
	}
	return &Effector{
		effects: effects, publisher: shadowPublisher{next: publisher}, fixtures: copied,
		logger: logger, processors: map[string]*effector.Processor{}, now: time.Now,
	}, nil
}

// SetNow installs a deterministic clock for local tests before commands run.
func (e *Effector) SetNow(now func() time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if now == nil {
		e.now = time.Now
	} else {
		e.now = now
	}
	for _, processor := range e.processors {
		processor.SetNow(e.now)
	}
}

// Handle validates the shadow reply address, adapts only that transport field
// for the common closed-envelope decoder, and executes the common processor.
func (e *Effector) Handle(ctx context.Context, delivery effector.Delivery) error {
	if delivery == nil {
		return errors.New("dryrun: nil delivery")
	}
	normalized, target, op, err := normalizeCommand(delivery.Data())
	if err != nil {
		return err
	}
	processor, err := e.processor(target, op)
	if err != nil {
		return err
	}
	return processor.Handle(ctx, deliveryWithData{Delivery: delivery, data: normalized})
}

func (e *Effector) processor(target, op string) (*effector.Processor, error) {
	key := target + "." + op
	e.mu.Lock()
	defer e.mu.Unlock()
	if processor := e.processors[key]; processor != nil {
		return processor, nil
	}
	manifest := effector.OperationManifest{
		Class:      effector.Read,
		ArgsSchema: map[string]any{"type": "object"},
		Outcomes:   []string{"ok", "empty", "not_found", "complete", "partial", "skipped"},
		Limits: effector.Limits{
			Concurrency: 1, MaxInFlight: 1, AttemptTimeout: time.Second,
			MaxAttempts: 1, Backoff: time.Millisecond, BackoffMax: time.Millisecond,
		},
	}
	processor, err := effector.NewProcessor(target, op, manifest, operation{owner: e, key: key}, e.effects, e.publisher, e.logger)
	if err != nil {
		return nil, fmt.Errorf("dryrun: processor %s: %w", key, err)
	}
	processor.SetNow(e.now)
	e.processors[key] = processor
	return processor, nil
}

type operation struct {
	owner *Effector
	key   string
}

func (o operation) Execute(ctx context.Context, _ effector.Request) effector.AttemptResult {
	o.owner.mu.Lock()
	defer o.owner.mu.Unlock()
	output := clone(o.owner.fixtures[o.key])
	if output == nil {
		output = map[string]any{}
	}
	if _, present := output["outcome"]; !present {
		output["outcome"] = "ok"
	}
	if o.key == "youtrack.create_issue" {
		if issue, _ := output["issue"].(string); issue == "" {
			issue, err := o.owner.nextShadowIssue(ctx)
			if err != nil {
				o.owner.logger.Error("dry-run issue allocation failed", "reason", effector.CodeStoreUnavailable)
				return effector.AttemptResult{Failure: effector.Failure(effector.ClassTransient, effector.CodeStoreUnavailable)}
			}
			output["issue"] = issue
		}
	}
	return effector.AttemptResult{Output: output}
}

// nextShadowIssue reserves each generated identity in the shadow effects store.
// The CAS record makes allocation safe across restarts and concurrent dry-run
// instances; a crash between reservation and the done record may leave a gap but
// can never issue one SHADOW-<n> identity for two commands.
func (e *Effector) nextShadowIssue(ctx context.Context) (string, error) {
	type counter struct {
		V      int    `json:"v"`
		Issued uint64 `json:"issued"`
	}
	for attempt := 0; attempt < 64; attempt++ {
		entry, err := e.effects.Get(ctx, shadowIssueCounter)
		if errors.Is(err, store.ErrNotFound) {
			encoded, _ := json.Marshal(counter{V: 1, Issued: 1})
			if _, err := e.effects.Create(ctx, shadowIssueCounter, encoded); err == nil {
				return "SHADOW-1", nil
			} else if !errors.Is(err, store.ErrExists) {
				return "", fmt.Errorf("dryrun: create issue counter: %w", err)
			}
			continue
		}
		if err != nil {
			return "", fmt.Errorf("dryrun: read issue counter: %w", err)
		}
		var current counter
		if err := json.Unmarshal(entry.Value, &current); err != nil || current.V != 1 {
			return "", errors.New("dryrun: invalid issue counter record")
		}
		if current.Issued == ^uint64(0) {
			return "", errors.New("dryrun: issue counter exhausted")
		}
		next := counter{V: 1, Issued: current.Issued + 1}
		encoded, _ := json.Marshal(next)
		if _, err := e.effects.Update(ctx, shadowIssueCounter, encoded, entry.Revision); err == nil {
			return fmt.Sprintf("SHADOW-%d", next.Issued), nil
		} else if !errors.Is(err, store.ErrRevision) && !errors.Is(err, store.ErrNotFound) {
			return "", fmt.Errorf("dryrun: update issue counter: %w", err)
		}
	}
	return "", errors.New("dryrun: issue counter CAS did not converge")
}

func (o operation) Reconcile(context.Context, effector.Request) effector.ReconcileResult {
	// Every dry-run operation is a read-class local fixture. The common processor
	// therefore never performs write reconciliation or an upstream retry.
	return effector.ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
}

type deliveryWithData struct {
	effector.Delivery
	data []byte
}

func (d deliveryWithData) Data() []byte { return bytes.Clone(d.data) }

func normalizeCommand(raw []byte) (normalized []byte, target, op string, err error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, "", "", fmt.Errorf("dryrun: command is not a JSON object: %w", err)
	}
	var address struct {
		Target  string `json:"target"`
		Op      string `json:"op"`
		ReplyTo string `json:"reply_to"`
		Caller  struct {
			Type string `json:"type"`
		} `json:"caller"`
	}
	if err := json.Unmarshal(raw, &address); err != nil {
		return nil, "", "", fmt.Errorf("dryrun: invalid command address: %w", err)
	}
	expected := ResultSubject(address.Caller.Type)
	if address.ReplyTo == "" || address.ReplyTo != expected {
		return nil, "", "", fmt.Errorf("dryrun: reply_to must be %s", expected)
	}
	if address.Target == "" || address.Op == "" {
		return nil, "", "", errors.New("dryrun: target and operation are required")
	}
	fields["reply_to"], _ = json.Marshal(normalResultPrefix + address.Caller.Type)
	normalized, err = json.Marshal(fields)
	if err != nil {
		return nil, "", "", fmt.Errorf("dryrun: normalize command: %w", err)
	}
	return normalized, address.Target, address.Op, nil
}

type shadowPublisher struct{ next effector.Publisher }

func (p shadowPublisher) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	if !strings.HasPrefix(subject, "aegis.") || strings.HasPrefix(subject, "aegis.shadow.") {
		return 0, fmt.Errorf("dryrun: invalid internal publication subject %q", subject)
	}
	mapped, err := shadowSubjectMapper.Subject(subject)
	if err != nil {
		return 0, err
	}
	return p.next.Publish(ctx, mapped, msgID, data)
}

func clone(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return map[string]any{}
	}
	var output map[string]any
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	if err := decoder.Decode(&output); err != nil {
		return map[string]any{}
	}
	return output
}
