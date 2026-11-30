package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
)

// RuntimeEnvironment contains the real shared packages used by every process
// engine. Host role configuration deliberately has no upstream client fields.
type RuntimeEnvironment struct {
	ProceduresDir string
	Proc          store.Store
	Data          store.Store
	Catalog       store.Store
	Bus           bus.V2
	Scheduler     effectrt.Scheduler
	Registry      *registry.View
	Halts         *effectrt.HaltSet
	Mapper        SubjectMapper
	Clock         func() time.Time
	Logger        *slog.Logger
	Metrics       effectrt.Metrics
	Group         effectrt.GroupOptions
	Compact       bool
	MemberTTL     time.Duration
	// Telemetry is this host role's tracing runtime (OBS-1). It is handed to
	// the effect runtime, which parents proc.transition spans on the message
	// trace and restores trace context for trace-aware logs.
	Telemetry *telemetry.Telemetry
	// Instance is this host instance id (REG-2), stamped into synthetic hooks.
	Instance string
}

// RuntimeSet is the immutable host projection of loaded definitions.
type RuntimeSet struct {
	Types     []Type
	Consumers map[string]RuntimeConsumer
	Halts     *effectrt.HaltSet
	Publisher effectrt.Publisher
}

// RegistryTypes is the schema-free loaded-type projection needed while the
// registry facade is being constructed. Full engines use BuildRuntime below.
func RegistryTypes(loaded *effectrt.LoadResult) []Type {
	if loaded == nil {
		return nil
	}
	names := make([]string, 0, len(loaded.Definitions))
	for name := range loaded.Definitions {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]Type, 0, len(names))
	for _, name := range names {
		definition := loaded.Definitions[name]
		revision := definition.DefinitionRev
		if len(revision) > 16 {
			revision = revision[:16]
		}
		projection := Type{
			Name: name, DefinitionRev: revision, SettingsRevision: definition.SettingsRevision,
			Callable: definition.Callable, Keyed: definition.Keyed,
			Targets: append([]string{}, definition.Targets...), DynamicTargets: append([]string{}, definition.DynamicTargets...),
			Subjects: definitionSubjects(definition),
		}
		projection.SettingsError = settingsRejection(loaded, name)
		out = append(out, projection)
	}
	return out
}

// settingsRejection returns the EFR-22 disablement of one loaded type: a
// settings file that failed to load or validate ("settings:") and settings the
// registration builder rejected under EFC-15 ("registrations:") both disable
// the type on this host. Other loader reasons (target_unknown,
// target_disabled) are REG-8 load-time states the registry facade evaluates.
func settingsRejection(loaded *effectrt.LoadResult, name string) error {
	reason, disabled := loaded.Disabled[name]
	if !disabled || !(strings.HasPrefix(reason, "settings:") || strings.HasPrefix(reason, "registrations:")) {
		return nil
	}
	return errors.New(reason)
}

func BuildRuntime(loaded *effectrt.LoadResult, env RuntimeEnvironment) (*RuntimeSet, error) {
	if loaded == nil || env.Proc == nil || env.Data == nil || env.Catalog == nil || env.Bus == nil || env.Scheduler == nil {
		return nil, errors.New("host: incomplete runtime environment")
	}
	mapper := env.Mapper
	if mapper.Mode() == "" {
		mapper, _ = NewSubjectMapper(NormalMode)
	}
	if env.Clock == nil {
		env.Clock = time.Now
	}
	if env.Logger == nil {
		env.Logger = slog.Default()
	}
	if env.Halts == nil {
		env.Halts = effectrt.NewHaltSet()
	}
	if env.MemberTTL == 0 {
		env.MemberTTL = 120 * 24 * time.Hour
	}
	publisher := runtimePublisher(env.Bus, mapper)
	resolver := registryRuntimeResolver{view: env.Registry, modules: loaded.Definitions}
	result := &RuntimeSet{Consumers: make(map[string]RuntimeConsumer), Halts: env.Halts, Publisher: publisher}
	names := make([]string, 0, len(loaded.Definitions))
	for name := range loaded.Definitions {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		definition := loaded.Definitions[name]
		subjects := definitionSubjects(definition)
		if err := mapper.ValidateDefinition(definition.Source, subjects...); err != nil {
			return nil, err
		}
		argsSchema, outputSchema, err := loadRegistrationSchemas(env.ProceduresDir, definition)
		if err != nil {
			return nil, err
		}
		defRev := definition.DefinitionRev
		if len(defRev) > 16 {
			defRev = defRev[:16]
		}
		typeProjection := Type{
			Name: name, DefinitionRev: defRev, SettingsRevision: definition.SettingsRevision,
			Callable: definition.Callable, Keyed: definition.Keyed,
			Targets: append([]string{}, definition.Targets...), DynamicTargets: append([]string{}, definition.DynamicTargets...),
			ArgsSchema: argsSchema, OutputSchema: outputSchema, Subjects: subjects,
		}
		if rejection := settingsRejection(loaded, name); rejection != nil {
			typeProjection.SettingsError = rejection
			result.Types = append(result.Types, typeProjection)
			continue
		}
		runtimeDefinition := *definition
		runtimeDefinition.DefinitionRev = defRev
		engine, err := effectrt.New(&runtimeDefinition, effectrt.Dependencies{
			Proc: env.Proc, Data: env.Data, Catalog: env.Catalog, Publisher: publisher,
			Scheduler: env.Scheduler, Resolver: resolver, Modules: loaded.Definitions,
			Clock: env.Clock, Logger: env.Logger, Metrics: env.Metrics, Group: env.Group,
			Halts: env.Halts, CompactDisabled: !env.Compact, MemberTTL: env.MemberTTL,
			Instance: env.Instance, Telemetry: env.Telemetry,
		})
		if err != nil {
			return nil, fmt.Errorf("host: construct process %s: %w", name, err)
		}
		typeProjection.Handler = runtimeHandler(engine, mapper, env.Clock)
		result.Types = append(result.Types, typeProjection)
		result.Consumers[name] = RuntimeConsumer{
			Definition: &runtimeDefinition, Engine: engine,
			RegisteredDefRev: func() string { return catalogDefinitionRev(env.Catalog, name) },
		}
	}
	return result, nil
}

// ValidateDefinitions applies HST-9 before a host opens NATS.
func ValidateDefinitions(loaded *effectrt.LoadResult, mapper SubjectMapper) error {
	if loaded == nil {
		return errors.New("host: no process definitions loaded")
	}
	for name, definition := range loaded.Definitions {
		if err := mapper.ValidateDefinition(definition.Source, definitionSubjects(definition)...); err != nil {
			return fmt.Errorf("host: process type %s: %w", name, err)
		}
	}
	return nil
}

func definitionSubjects(definition *effectrt.Definition) []string {
	var subjects []string
	if definition.Callable {
		subjects = append(subjects, "aegis.cmd.proc."+definition.Name)
	} else {
		for _, trigger := range definition.Start {
			subjects = append(subjects, trigger.Subject)
		}
	}
	for _, trigger := range definition.Signals {
		subjects = append(subjects, trigger.Subject)
	}
	return subjects
}

func loadRegistrationSchemas(dir string, definition *effectrt.Definition) (json.RawMessage, json.RawMessage, error) {
	read := func(name string) (json.RawMessage, error) {
		if name == "" {
			return nil, nil
		}
		data, err := os.ReadFile(filepath.Join(dir, "settings", name))
		if err != nil {
			return nil, fmt.Errorf("host: read schema for %s: %w", definition.Name, err)
		}
		return json.RawMessage(data), nil
	}
	args, err := read(definition.ArgsSchema)
	if err != nil {
		return nil, nil, err
	}
	output, err := read(definition.OutputSchema)
	return args, output, err
}

func catalogDefinitionRev(catalog store.Store, processType string) string {
	entry, err := catalog.Get(context.Background(), "module."+processType)
	if err != nil {
		return ""
	}
	var module registry.CatalogModule
	if json.Unmarshal(entry.Value, &module) != nil {
		return ""
	}
	return module.DefRev
}

func runtimePublisher(publisher bus.V2, mapper SubjectMapper) effectrt.Publisher {
	return effectrt.PublisherFunc(func(ctx context.Context, publication effectrt.Publication) error {
		subject, err := mapper.Subject(publication.Subject)
		if err != nil {
			return err
		}
		headers := make(map[string]string)
		trace := bus.TraceFromContext(ctx)
		for key, value := range publication.Headers {
			switch strings.ToLower(key) {
			case "traceparent":
				trace.Traceparent = value
			case "tracestate":
				trace.Tracestate = value
			case "nats-msg-id":
				// The pending record retains the identity for replay; the bus owns
				// its wire header and must not receive a duplicate user header.
			default:
				headers[key] = value
			}
		}
		_, err = publisher.PublishMessage(ctx, bus.Publication{
			Subject: subject, MsgID: publication.MsgID, Data: publication.Data, Headers: headers, Trace: trace,
		})
		return err
	})
}

// Optional metadata interfaces are implemented by the full NATS delivery
// adapter. The bus.Message fallback remains safe for legacy messages.
type messageIDer interface{ MessageID() string }
type messageTimer interface{ StreamTime() time.Time }
type messageHeaders interface{ Headers() map[string]string }

func runtimeHandler(engine *effectrt.Engine, mapper SubjectMapper, clock func() time.Time) bus.Handler {
	return func(ctx context.Context, message bus.Message) error {
		if message == nil {
			return errors.New("host: nil process delivery")
		}
		subject := message.Subject()
		if mapper.Mode() == ShadowMode {
			if !strings.HasPrefix(subject, "aegis.shadow.") {
				return fmt.Errorf("host: shadow consumer received non-shadow subject")
			}
			subject = "aegis." + strings.TrimPrefix(subject, "aegis.shadow.")
		} else if strings.HasPrefix(subject, "aegis.shadow.") {
			return fmt.Errorf("host: normal consumer received shadow subject")
		}
		trace := bus.NewTraceContext(bus.TraceFromMessage(message))
		headers := map[string]string{"traceparent": trace.Traceparent}
		if trace.Tracestate != "" {
			headers["tracestate"] = trace.Tracestate
		}
		if source, ok := message.(messageHeaders); ok {
			for key, value := range source.Headers() {
				headers[key] = value
			}
		}
		delivery := effectrt.Delivery{
			Type: engine.Definition().Name, Subject: subject, Data: message.Data(), Seq: message.Seq(),
			NumDelivered: int(message.NumDelivered()), StreamTime: clock(), Headers: headers,
		}
		if source, ok := message.(messageIDer); ok {
			delivery.MsgID = source.MessageID()
		}
		if source, ok := message.(messageTimer); ok {
			delivery.StreamTime = source.StreamTime()
		}
		return engine.Handle(hostHandlingContext(ctx, trace), delivery)
	}
}

// hostHandlingContext restores the delivery's W3C trace into an OpenTelemetry
// context (OBS-4) and carries it beside the bus trace value, so every host log
// record of the handling gains trace_id and span_id (OBS-7), also when the
// exporter is none (OBS-2). A missing or malformed header leaves a new root.
func hostHandlingContext(ctx context.Context, trace bus.TraceContext) context.Context {
	ctx = telemetry.Restore(ctx, telemetry.Metadata{Traceparent: trace.Traceparent, Tracestate: trace.Tracestate})
	return bus.ContextWithTrace(ctx, trace)
}

type registryRuntimeResolver struct {
	view    *registry.View
	modules effectrt.Catalog
}

func resolvedRetry(retry registry.OperationRetry) effectrt.RetryPolicy {
	return effectrt.RetryPolicy{MaxAttempts: retry.MaxAttempts, Backoff: retry.Backoff, BackoffMax: retry.BackoffMax}
}

func (r registryRuntimeResolver) ResolveTarget(_ context.Context, target string) (effectrt.TargetResolution, error) {
	if r.view == nil {
		return effectrt.TargetResolution{Status: "unknown"}, nil
	}
	resolution := r.view.Resolve(target)
	out := effectrt.TargetResolution{Status: string(resolution.State), Keyed: resolution.Keyed, Queue: resolution.State == registry.Unavailable, Retry: resolvedRetry(resolution.Retry)}
	if definition, ok := r.modules[strings.TrimPrefix(target, "proc.")]; ok {
		out.Transparent = definition.Depth == "transparent"
	}
	schemas := resolution.Schemas()
	if len(schemas) == 1 {
		compiled, err := effectrt.ParseSchema(schemas[0])
		if err != nil {
			return out, err
		}
		out.ArgsSchema = compiled
	} else if len(schemas) > 1 {
		document, err := json.Marshal(map[string]any{"allOf": schemas})
		if err != nil {
			return out, err
		}
		compiled, err := effectrt.ParseSchema(document)
		if err != nil {
			return out, err
		}
		out.ArgsSchema = compiled
	}
	return out, nil
}
