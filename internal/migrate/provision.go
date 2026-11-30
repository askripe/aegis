package migrate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/nats-io/nats.go/jetstream"
)

const StageConsumer = "stage-ingest"

// ConsumerCreator can inspect and create consumers but deliberately has no
// update operation. Provision therefore cannot repair or mutate an existing
// consumer or any stream/KV/Object Store setting.
type ConsumerCreator interface {
	Consumer(context.Context, string, string) (jetstream.Consumer, error)
	CreateConsumer(context.Context, string, jetstream.ConsumerConfig) (jetstream.Consumer, error)
}

// ProvisionOptions supplies loaded definitions and the separately performed
// host-store compatibility check. Takeover types are derived from v1 subjects.
type ProvisionOptions struct {
	Stream      string
	Definitions effectrt.Catalog
	MaxInFlight map[string]int
	CheckStores func(context.Context) error
	Logger      *slog.Logger
}

// ProvisionResult records creates and idempotent no-ops for the rollout record.
type ProvisionResult struct {
	Created  []string `json:"created"`
	Existing []string `json:"existing"`
	Skipped  []string `json:"skipped"`
}

// StageConsumerConfig derives the normal ingest durable without touching a store.
func StageConsumerConfig() jetstream.ConsumerConfig {
	return stageConsumerConfig(StageConsumer, "aegis.in.alertmanager.notification")
}

func stageConsumerConfig(name, subject string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable: name, FilterSubject: subject, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: 30 * time.Second, MaxDeliver: -1, MaxAckPending: 32,
		DeliverPolicy: jetstream.DeliverNewPolicy,
	}
}

// Provision checks stores first, then creates stage-ingest and every process
// consumer that does not take over a v1 subject. Existing settings are compared
// only where startup requires compatibility and are never updated.
func Provision(ctx context.Context, consumers ConsumerCreator, options ProvisionOptions) (ProvisionResult, error) {
	result := ProvisionResult{Created: []string{}, Existing: []string{}, Skipped: []string{}}
	if consumers == nil || options.Stream == "" || options.Definitions == nil || options.CheckStores == nil {
		return result, errors.New("migrate: provision stream, definitions, consumer manager, and store check are required")
	}
	if err := options.CheckStores(ctx); err != nil {
		return result, fmt.Errorf("migrate: provision store check: %w", err)
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	created, err := ensureConsumer(ctx, consumers, options.Stream, StageConsumerConfig(), true)
	if err != nil {
		return result, fmt.Errorf("migrate: provision stage consumer: %w", err)
	}
	result.add(StageConsumer, created)
	for _, def := range sortedDefinitions(options.Definitions) {
		if def == nil {
			return result, errors.New("migrate: provision contains a nil process definition")
		}
		if takesOverV1Subject(def) {
			result.Skipped = append(result.Skipped, "proc-"+def.Name)
			continue
		}
		maxInFlight := 0
		if options.MaxInFlight != nil {
			maxInFlight = options.MaxInFlight[def.Name]
		}
		want := effectrt.ProcessConsumerConfig(def, maxInFlight)
		created, err := ensureConsumer(ctx, consumers, options.Stream, want, false)
		if err != nil {
			return result, fmt.Errorf("migrate: provision consumer %s: %w", want.Durable, err)
		}
		result.add(want.Durable, created)
		if !created {
			logger.Info("provision consumer already exists", "consumer", want.Durable)
		}
	}
	sort.Strings(result.Created)
	sort.Strings(result.Existing)
	sort.Strings(result.Skipped)
	return result, nil
}

func (r *ProvisionResult) add(name string, created bool) {
	if created {
		r.Created = append(r.Created, name)
	} else {
		r.Existing = append(r.Existing, name)
	}
}

func sortedDefinitions(catalog effectrt.Catalog) []*effectrt.Definition {
	names := make([]string, 0, len(catalog))
	for name := range catalog {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]*effectrt.Definition, 0, len(names))
	for _, name := range names {
		out = append(out, catalog[name])
	}
	return out
}

func takesOverV1Subject(def *effectrt.Definition) bool {
	if def == nil {
		return false
	}
	for _, trigger := range append(append([]effectrt.Trigger{}, def.Start...), def.Signals...) {
		if trigger.Subject == "aegis.alert" || trigger.Subject == "aegis.link" {
			return true
		}
	}
	return false
}

func ensureConsumer(ctx context.Context, manager ConsumerCreator, stream string, want jetstream.ConsumerConfig, checkStage bool) (created bool, err error) {
	consumer, err := manager.Consumer(ctx, stream, want.Durable)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		created = true
		consumer, err = manager.CreateConsumer(ctx, stream, want)
		if errors.Is(err, jetstream.ErrConsumerExists) {
			created = false
			consumer, err = manager.Consumer(ctx, stream, want.Durable)
		}
	}
	if err != nil {
		return false, err
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return false, err
	}
	if checkStage {
		have := info.Config
		if have.Durable != want.Durable || have.FilterSubject != want.FilterSubject ||
			have.AckPolicy != want.AckPolicy || have.MaxAckPending != want.MaxAckPending {
			return false, fmt.Errorf("consumer %s settings differ: have %+v want %+v", want.Durable, have, want)
		}
	}
	return created, nil
}

// TakeoverConsumerConfig derives the MIG-6 exception to deliver-new. The v1
// process must already be stopped; F+1 includes its first unacknowledged message.
func TakeoverConsumerConfig(def *effectrt.Definition, maxInFlight int, ackFloor uint64) (jetstream.ConsumerConfig, error) {
	if def == nil {
		return jetstream.ConsumerConfig{}, errors.New("migrate: takeover definition is required")
	}
	if ackFloor == ^uint64(0) {
		return jetstream.ConsumerConfig{}, errors.New("migrate: ack floor overflows start sequence")
	}
	config := effectrt.ProcessConsumerConfig(def, maxInFlight)
	config.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
	config.OptStartSeq = ackFloor + 1
	return config, nil
}

// ReplayClosureDedupKey gives replay-closure a stable identity across reruns.
func ReplayClosureDedupKey(v1StreamSequence uint64) string {
	return fmt.Sprintf("yts-req:v1seq:%d", v1StreamSequence)
}
