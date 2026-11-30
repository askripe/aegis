package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
)

// RegistryFacade composes the real registry and runtime halt packages behind
// the host supervisor interface. It does not reimplement resolution or CAS.
type RegistryFacade struct {
	view         *registry.View
	agent        *registry.Agent
	controller   *registry.LoadController
	halts        *effectrt.HaltSet
	catalog      store.Store
	instance     string
	version      string
	startedAt    time.Time
	registerCore func(context.Context) error

	mu       sync.Mutex
	types    map[string]Type
	updates  chan struct{}
	failures chan error
	cancel   context.CancelFunc
	workers  sync.WaitGroup
}

func NewRegistryFacade(conn *natsx.Conn, cfg registry.Config, instance, version string, startedAt time.Time, halts *effectrt.HaltSet, definitions []Type) (*RegistryFacade, error) {
	if conn == nil || halts == nil {
		return nil, errors.New("host: registry facade requires NATS and a halt set")
	}
	if cfg.Clock == nil {
		cfg.Clock = store.NewServerClock()
	}
	view, err := registry.NewViewFromNATS(conn, cfg)
	if err != nil {
		return nil, err
	}
	agent, err := registry.NewAgentFromNATS(conn, cfg)
	if err != nil {
		return nil, err
	}
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		return nil, err
	}
	facade := &RegistryFacade{
		view: view, agent: agent, halts: halts, catalog: catalog,
		instance: instance, version: version, startedAt: startedAt,
		types: make(map[string]Type), updates: make(chan struct{}, 1), failures: make(chan error, 1),
	}
	for _, definition := range definitions {
		facade.types[definition.Name] = definition
	}
	facade.registerCore = func(ctx context.Context) error {
		return facade.agent.RegisterCore(ctx, facade.instance, facade.version, facade.startedAt)
	}
	facade.controller = registry.NewLoadController(view, registry.LoadHooks{
		// Host.Service owns the actual consumer and fetching lifecycle. These
		// hooks intentionally record no second consumer implementation.
		EnsureConsumer: func(context.Context, string) error { return nil },
		SetFetching:    func(context.Context, string, bool) error { return nil },
		Logger:         cfg.Logger,
	})
	return facade, nil
}

func (f *RegistryFacade) Start(ctx context.Context) error {
	if err := f.view.Start(ctx); err != nil {
		return err
	}
	if err := f.registerCore(ctx); err != nil {
		return err
	}
	entries, err := store.List(ctx, f.catalog, "halt.")
	if err != nil {
		return fmt.Errorf("host: initial halt view: %w", err)
	}
	for _, entry := range entries {
		var record effectrt.HaltRecord
		if err := json.Unmarshal(entry.Value, &record); err != nil {
			return fmt.Errorf("host: decode %s: %w", entry.Key, err)
		}
		f.halts.Set(strings.TrimPrefix(entry.Key, "halt."), record.Halted, record.Failures, record.LastOp)
	}
	watchContext, cancel := context.WithCancel(ctx)
	f.cancel = cancel
	f.workers.Add(2)
	go func() {
		defer f.workers.Done()
		if err := f.halts.WatchHalts(watchContext, f.catalog); err != nil && watchContext.Err() == nil {
			select {
			case f.failures <- fmt.Errorf("host: halt watch: %w", err):
			default:
			}
		}
	}()
	go func() {
		defer f.workers.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-watchContext.Done():
				return
			case <-f.view.Changes():
			case <-ticker.C:
			}
			select {
			case f.updates <- struct{}{}:
			default:
			}
		}
	}()
	return nil
}

func (f *RegistryFacade) EnsureType(ctx context.Context, definition Type) error {
	if definition.SettingsError != nil {
		return nil
	}
	return f.controller.AddType(ctx, registry.TypeSpec{Type: definition.Name, Targets: append([]string(nil), definition.Targets...)})
}

func (f *RegistryFacade) Recheck(ctx context.Context) error { return f.controller.Recheck(ctx) }

// Running reports the load controller's current consumer-fetch decision.
func (f *RegistryFacade) Running(processType string) bool { return f.controller.Running(processType) }

// OperationRegistered resolves aggregate family sinks against durable catalog
// manifests. Registered but currently unavailable operations remain admitted.
func (f *RegistryFacade) OperationRegistered(ctx context.Context) func(target, op string) bool {
	return func(target, op string) bool {
		entry, err := f.catalog.Get(ctx, "manifest."+target)
		if err != nil {
			return false
		}
		manifest, err := registry.DecodeManifest(entry.Value)
		if err != nil || manifest.Target != target {
			return false
		}
		_, present := manifest.Ops[op]
		return present
	}
}

// ReplaceTypes refreshes the schema-free projections after the production
// registry-backed settings load and before consumers are built.
func (f *RegistryFacade) ReplaceTypes(definitions []Type) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.types = make(map[string]Type, len(definitions))
	for _, definition := range definitions {
		f.types[definition.Name] = definition
	}
}

// DisableType applies a runtime EFR-22 disablement (an EFC-15 registration
// rejection) to the registry view: the type is reported settings_rejected,
// types declaring it as a target are blocked target_disabled, and the
// instance's live mod.<type> entry, when one was written, is deleted.
func (f *RegistryFacade) DisableType(ctx context.Context, processType string, reason error) error {
	f.mu.Lock()
	definition := f.types[processType]
	definition.Name = processType
	definition.SettingsError = reason
	f.types[processType] = definition
	f.mu.Unlock()
	return f.agent.RemoveModule(ctx, processType, f.instance)
}

func (f *RegistryFacade) RegisterModule(ctx context.Context, registration ModuleRegistration) error {
	definitionRev := registration.DefinitionRev
	if len(definitionRev) > 16 {
		definitionRev = definitionRev[:16]
	}
	return f.agent.RegisterModules(ctx, []registry.Module{{
		V: 1, Type: registration.Type, Instance: registration.Instance, DefRev: definitionRev,
		SettingsRevision: registration.SettingsRevision, Callable: registration.Callable, Keyed: registration.Keyed,
		Targets: append([]string{}, registration.Targets...), DynamicTargets: append([]string{}, registration.DynamicTargets...),
		ArgsSchema: schemaBytes(registration.ArgsSchema), OutputSchema: schemaBytes(registration.OutputSchema),
	}})
}

func schemaBytes(value any) json.RawMessage {
	switch typed := value.(type) {
	case nil:
		return nil
	case json.RawMessage:
		return append(json.RawMessage(nil), typed...)
	case []byte:
		return append(json.RawMessage(nil), typed...)
	case string:
		return json.RawMessage(typed)
	default:
		encoded, _ := json.Marshal(typed)
		return encoded
	}
}

func (f *RegistryFacade) Updates() <-chan struct{} { return f.updates }

// InitialView is closed once the registry and catalog watches delivered their
// initial view; the host reports ready only after it (HST-6).
func (f *RegistryFacade) InitialView() <-chan struct{} { return f.view.InitialView() }

func (f *RegistryFacade) Failures() <-chan error { return f.failures }

func (f *RegistryFacade) Admission(processType string) Admission {
	f.mu.Lock()
	definition := f.types[processType]
	disabled := make(map[string]bool)
	for _, target := range definition.Targets {
		if dependency, ok := f.types[target]; ok && dependency.SettingsError != nil {
			disabled[target] = true
		}
	}
	f.mu.Unlock()
	admission := Admission{}
	for _, target := range definition.Targets {
		if disabled[target] {
			admission.UnknownTargets = append(admission.UnknownTargets, "target_disabled:"+target)
		}
		switch f.view.Resolve(target).State {
		case registry.Unavailable:
			admission.UnavailableTargets = append(admission.UnavailableTargets, target)
		}
	}
	if blocked, ok := f.controller.Blocked()[processType]; ok {
		admission.UnknownTargets = append(admission.UnknownTargets, blocked.Targets...)
		admission.ReportedTargets = append(admission.ReportedTargets, blocked.Targets...)
	} else if !f.controller.Running(processType) && definition.SettingsError == nil {
		admission.UnknownTargets = append(admission.UnknownTargets, "load_not_ready")
	}
	return admission
}

func (f *RegistryFacade) View() RegistryView {
	blocked := f.controller.Blocked()
	f.mu.Lock()
	definitions := make(map[string]Type, len(f.types))
	for name, definition := range f.types {
		definitions[name] = definition
	}
	f.mu.Unlock()
	for name, definition := range definitions {
		if definition.SettingsError != nil {
			blocked[name] = registry.BlockInfo{Type: name, Reason: "settings_rejected"}
			continue
		}
		for _, target := range definition.Targets {
			if dependency, ok := definitions[target]; ok && dependency.SettingsError != nil {
				blocked[name] = registry.BlockInfo{Type: name, Reason: "target_disabled", Targets: []string{target}}
			}
		}
	}
	view := RegistryView{Halted: make(map[string]Halt), Snapshot: f.view.Snapshot(blocked)}
	for name := range definitions {
		resolution := f.view.Resolve(name)
		for _, revision := range resolution.DefRevs {
			view.Modules = append(view.Modules, ModuleHeartbeat{Type: name, DefinitionRev: revision, Live: resolution.LiveInstances > 0})
		}
		state := f.halts.State(name)
		view.Halted[name] = Halt{Failures: state.Failures, Halted: state.Halted, LastOp: state.LastOp}
	}
	return view
}

func (f *RegistryFacade) DeleteInstance(ctx context.Context) error {
	if f.cancel != nil {
		f.cancel()
		f.workers.Wait()
		f.cancel = nil
	}
	agentErr := f.agent.Close(ctx)
	f.view.Close()
	return agentErr
}

// RuntimeView exposes the actual resolver used by effectrt, not a copy.
func (f *RegistryFacade) RuntimeView() *registry.View { return f.view }

// CanFetch reports the REG-5 heartbeat gate of this host's registry agent:
// false once the last successful heartbeat is at least one registry.ttl old.
func (f *RegistryFacade) CanFetch() bool { return f.agent.CanFetch() }

// RegistryHandler serves the same current view used by readiness and skew
// monitoring, including host-local settings/target blocking.
func (f *RegistryFacade) RegistryHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.EscapedPath() != "/v1/registry" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(f.View().Snapshot)
	})
}

var (
	_ Registry          = (*RegistryFacade)(nil)
	_ TypeRegistrar     = (*RegistryFacade)(nil)
	_ RegistryRechecker = (*RegistryFacade)(nil)
	_ TypeDisabler      = (*RegistryFacade)(nil)
	_ FailureSource     = (*RegistryFacade)(nil)
)
