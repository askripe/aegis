package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/store"
)

var errRegistrationChanged = errors.New("registry: live entry changed during registration")

type registration struct {
	key         string
	target      string
	version     string
	manifest    *Manifest
	module      *Module
	registries  map[string]RegistrationStatus
	revision    uint64
	sequence    uint64
	lastSuccess time.Time
}

// Agent owns all registry keys for one host or effector process. It has no bus
// publication dependency: registration and heartbeat can only write KV.
type Agent struct {
	registry store.Store
	catalog  store.Store
	cfg      Config

	mu     sync.Mutex
	agents map[string]*registration
	cancel context.CancelFunc
	wg     sync.WaitGroup
	now    func() time.Time
	wait   func(context.Context, time.Duration) error
}

func NewAgent(registryStore, catalogStore store.Store, cfg Config) (*Agent, error) {
	if registryStore == nil || catalogStore == nil {
		return nil, errors.New("registry: both KV stores are required")
	}
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	return &Agent{
		registry: registryStore, catalog: catalogStore, cfg: cfg,
		agents: make(map[string]*registration), now: time.Now,
		wait: func(ctx context.Context, duration time.Duration) error {
			timer := time.NewTimer(duration)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-timer.C:
				return nil
			}
		},
	}, nil
}

// RegisterEffector validates, contends the instance id, updates the catalog by
// semver, writes the first heartbeat, and starts periodic heartbeats.
func (a *Agent) RegisterEffector(ctx context.Context, manifest Manifest) error {
	return a.registerEffector(ctx, manifest, false)
}

func (a *Agent) registerEffector(ctx context.Context, manifest Manifest, allowCore bool) error {
	if err := validateManifest(manifest, allowCore); err != nil {
		return &StartError{Reason: "manifest_invalid", Err: err}
	}
	key := "eff." + manifest.Target + "." + manifest.Instance
	expectedRevision, err := a.contendInstance(ctx, key, manifest.StartedAt)
	if err != nil {
		return err
	}
	if err := a.updateManifestCatalog(ctx, manifest, allowCore); err != nil {
		return err
	}
	entry := &registration{key: key, target: manifest.Target, version: manifest.Version, manifest: &manifest}
	for attempts := 0; attempts < 32; attempts++ {
		err = a.writeInitial(ctx, entry, &expectedRevision)
		if !errors.Is(err, errRegistrationChanged) {
			if errors.Is(err, store.ErrRevision) || errors.Is(err, store.ErrExists) {
				return &StartError{Reason: "instance_id_in_use", Err: err}
			}
			if err == nil {
				a.addAndStart(ctx, entry)
				a.cfg.Logger.Info("registered", "instance", manifest.Instance, "target", manifest.Target, "version", manifest.Version)
			}
			return err
		}
		// A process that won the create race after our first absent read must
		// still prove that its revision does not advance during one full TTL.
		expectedRevision, err = a.contendInstance(ctx, key, manifest.StartedAt)
		if err != nil {
			return err
		}
	}
	return &StartError{Reason: "instance_id_in_use", Err: ErrInstanceIDInUse}
}

// RegisterCore installs the two reserved host manifests and their heartbeats.
func (a *Agent) RegisterCore(ctx context.Context, instance, version string, startedAt time.Time) error {
	for _, manifest := range CoreManifests(instance, version, startedAt) {
		if err := a.registerEffector(ctx, manifest, true); err != nil {
			return err
		}
	}
	return nil
}

func (a *Agent) contendInstance(ctx context.Context, key string, startedAt time.Time) (uint64, error) {
	entry, err := a.registry.Get(ctx, key)
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	a.cfg.Clock.Observe(entry.Created)
	live, decodeErr := decodeLiveManifest(entry.Value)
	if decodeErr != nil || live.StartedAt.Equal(startedAt) || !entryLiveAt(a.cfg, entry, live.Heartbeat) {
		return entry.Revision, nil
	}
	revision := entry.Revision
	if err := a.wait(ctx, a.cfg.TTL); err != nil {
		return 0, err
	}
	entry, err = a.registry.Get(ctx, key)
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	a.cfg.Clock.Observe(entry.Created)
	if entry.Revision != revision {
		return 0, &StartError{Reason: "instance_id_in_use", Err: ErrInstanceIDInUse}
	}
	return entry.Revision, nil
}

func entryLiveAt(cfg Config, entry store.Entry, heartbeatMS int64) bool {
	if heartbeatMS < 2000 || heartbeatMS > 30000 {
		return false
	}
	heartbeat := time.Duration(heartbeatMS) * time.Millisecond
	if entry.Created.IsZero() {
		return false
	}
	ttl := cfg.TTL
	if 3*heartbeat > ttl {
		ttl = 3 * heartbeat
	}
	return cfg.Clock.Now().Sub(entry.Created) < ttl
}

func (a *Agent) updateManifestCatalog(ctx context.Context, manifest Manifest, allowCore bool) error {
	data, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	key := "manifest." + manifest.Target
	for attempts := 0; attempts < 32; attempts++ {
		entry, err := a.catalog.Get(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			_, err = a.catalog.Create(ctx, key, data)
			if err == nil {
				return nil
			}
			if errors.Is(err, store.ErrExists) || errors.Is(err, store.ErrRevision) {
				continue
			}
			return err
		}
		if err != nil {
			return err
		}
		a.cfg.Clock.Observe(entry.Created)
		stored, err := decodeManifest(entry.Value, allowCore)
		if err != nil {
			return fmt.Errorf("registry: stored catalog manifest is invalid: %w", err)
		}
		comparison, err := CompareVersions(manifest.Version, stored.Version)
		if err != nil {
			return err
		}
		if comparison < 0 {
			a.cfg.Logger.Warn("manifest older than catalog", "target", manifest.Target, "version", manifest.Version)
			return nil
		}
		_, err = a.catalog.Update(ctx, key, data, entry.Revision)
		if err == nil {
			return nil
		}
		if !errors.Is(err, store.ErrRevision) && !errors.Is(err, store.ErrExists) {
			return err
		}
	}
	return errors.New("registry: manifest catalog update contention")
}

// RegisterModules writes each startup catalog authority and starts live module
// heartbeats. Heartbeat calls never touch module.<type> catalog records.
func (a *Agent) RegisterModules(ctx context.Context, modules []Module) error {
	for _, module := range modules {
		if err := ValidateModule(module); err != nil {
			return &StartError{Reason: "manifest_invalid", Err: err}
		}
		if err := a.updateModuleCatalog(ctx, module); err != nil {
			return err
		}
		entry := &registration{
			key:    "mod." + module.Type + "." + module.Instance,
			target: module.Type, version: module.DefRev, module: &module,
		}
		if err := a.writeInitial(ctx, entry, nil); err != nil {
			return err
		}
		a.addAndStart(ctx, entry)
		a.cfg.Logger.Info("registered", "instance", module.Instance, "type", module.Type, "version", module.DefRev)
	}
	return nil
}

func (a *Agent) updateModuleCatalog(ctx context.Context, module Module) error {
	data, err := json.Marshal(module.Catalog())
	if err != nil {
		return err
	}
	key := "module." + module.Type
	for attempts := 0; attempts < 32; attempts++ {
		entry, err := a.catalog.Get(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			_, err = a.catalog.Create(ctx, key, data)
			if err == nil {
				return nil
			}
			if errors.Is(err, store.ErrExists) || errors.Is(err, store.ErrRevision) {
				continue
			}
			return err
		}
		if err != nil {
			return err
		}
		a.cfg.Clock.Observe(entry.Created)
		var stored CatalogModule
		if err := decodeStrict(entry.Value, &stored); err != nil {
			return fmt.Errorf("registry: stored module catalog is invalid: %w", err)
		}
		if stored.DefRev == module.DefRev {
			return nil
		}
		_, err = a.catalog.Update(ctx, key, data, entry.Revision)
		if err == nil {
			return nil
		}
		if !errors.Is(err, store.ErrRevision) && !errors.Is(err, store.ErrExists) {
			return err
		}
	}
	return errors.New("registry: module catalog update contention")
}

func (a *Agent) writeInitial(ctx context.Context, entry *registration, expectedRevision *uint64) error {
	now := a.now()
	for attempts := 0; attempts < 32; attempts++ {
		entry.sequence = 1
		data, err := a.liveValue(entry)
		if err != nil {
			return err
		}
		current, err := a.registry.Get(ctx, entry.key)
		if errors.Is(err, store.ErrNotFound) {
			revision, createErr := a.registry.Create(ctx, entry.key, data)
			if createErr == nil {
				entry.revision = revision
				entry.lastSuccess = now
				return nil
			}
			if errors.Is(createErr, store.ErrExists) || errors.Is(createErr, store.ErrRevision) {
				if expectedRevision != nil {
					return errRegistrationChanged
				}
				continue
			}
			return createErr
		}
		if err != nil {
			return err
		}
		a.cfg.Clock.Observe(current.Created)
		if expectedRevision != nil && current.Revision != *expectedRevision {
			return errRegistrationChanged
		}
		revision, err := a.registry.Update(ctx, entry.key, data, current.Revision)
		if err == nil {
			entry.revision = revision
			entry.lastSuccess = now
			return nil
		}
		if errors.Is(err, store.ErrRevision) || errors.Is(err, store.ErrExists) {
			if expectedRevision != nil {
				return errRegistrationChanged
			}
			continue
		}
		return err
	}
	return store.ErrRevision
}

func (a *Agent) liveValue(entry *registration) ([]byte, error) {
	switch {
	case entry.manifest != nil:
		return json.Marshal(LiveManifest{Manifest: *entry.manifest, HeartbeatSeq: entry.sequence, Heartbeat: a.cfg.Heartbeat.Milliseconds(), Registrations: cloneRegistrationStatuses(entry.registries)})
	case entry.module != nil:
		return json.Marshal(LiveModule{Module: *entry.module, HeartbeatSeq: entry.sequence, Heartbeat: a.cfg.Heartbeat.Milliseconds()})
	default:
		return nil, errors.New("registry: empty live registration")
	}
}

func cloneRegistrationStatuses(input map[string]RegistrationStatus) map[string]RegistrationStatus {
	if input == nil {
		return nil
	}
	output := make(map[string]RegistrationStatus, len(input))
	for processType, status := range input {
		output[processType] = status
	}
	return output
}

// SetRegistrations updates the live-only EFC-15 reports used by subsequent
// heartbeats. Catalog manifests are deliberately left unchanged.
func (a *Agent) SetRegistrations(target, instance string, statuses map[string]RegistrationStatus) {
	a.mu.Lock()
	defer a.mu.Unlock()
	entry := a.agents["eff."+target+"."+instance]
	if entry == nil {
		return
	}
	entry.registries = cloneRegistrationStatuses(statuses)
}

// UpdateEffector refreshes gates and other dynamic manifest fields, updates the
// version-guarded catalog record, and makes the next heartbeat carry the new
// manifest without restarting the instance's registration loop.
func (a *Agent) UpdateEffector(ctx context.Context, manifest Manifest) error {
	if err := validateManifest(manifest, false); err != nil {
		return &StartError{Reason: "manifest_invalid", Err: err}
	}
	if err := a.updateManifestCatalog(ctx, manifest, false); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	entry := a.agents["eff."+manifest.Target+"."+manifest.Instance]
	if entry != nil {
		copy := manifest
		entry.manifest = &copy
	}
	return nil
}

func (a *Agent) addAndStart(ctx context.Context, entry *registration) {
	a.mu.Lock()
	a.agents[entry.key] = entry
	if a.cancel == nil {
		var heartbeatContext context.Context
		heartbeatContext, a.cancel = context.WithCancel(context.Background())
		a.wg.Add(1)
		go a.run(heartbeatContext)
	}
	a.mu.Unlock()
}

func (a *Agent) run(ctx context.Context) {
	defer a.wg.Done()
	ticker := time.NewTicker(a.cfg.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = a.Heartbeat(context.Background())
		}
	}
}

// Heartbeat performs one retry round. Later rounds use only the revision most
// recently written by this process, so a stale process cannot steal a new
// process's registry entry after a CAS conflict.
func (a *Agent) Heartbeat(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	var errs []error
	for _, entry := range a.agents {
		entry.sequence++
		data, err := a.liveValue(entry)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		revision, err := a.registry.Update(ctx, entry.key, data, entry.revision)
		if errors.Is(err, store.ErrNotFound) {
			revision, err = a.registry.Create(ctx, entry.key, data)
		}
		if err != nil {
			a.cfg.Logger.Warn("heartbeat failed", "instance", registrationInstance(entry), "error", err)
			errs = append(errs, err)
			continue
		}
		entry.revision = revision
		entry.lastSuccess = a.now()
	}
	return errors.Join(errs...)
}

// CanFetch is false for every registration whose last successful heartbeat is
// at least one registry.ttl old. It uses only this instance's monotonic clock.
func (a *Agent) CanFetch() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.agents) == 0 {
		return false
	}
	now := a.now()
	for _, entry := range a.agents {
		if entry.lastSuccess.IsZero() || now.Sub(entry.lastSuccess) >= a.cfg.TTL {
			return false
		}
	}
	return true
}

func registrationInstance(entry *registration) string {
	if entry.manifest != nil {
		return entry.manifest.Instance
	}
	if entry.module != nil {
		return entry.module.Instance
	}
	return ""
}

// RemoveModule deletes the live mod.<type>.<instance> entry this process owns
// and stops its heartbeat; the module.<type> catalog record is kept. A host
// uses it when a type it registered is disabled while running (EFR-22 via an
// EFC-15 registration rejection). An unknown entry is a no-op.
func (a *Agent) RemoveModule(ctx context.Context, processType, instance string) error {
	key := "mod." + processType + "." + instance
	a.mu.Lock()
	entry := a.agents[key]
	delete(a.agents, key)
	var revision uint64
	if entry != nil {
		revision = entry.revision
	}
	a.mu.Unlock()
	if entry == nil {
		return nil
	}
	if err := store.DeleteAtRevision(ctx, a.registry, key, revision); err != nil {
		return err
	}
	a.cfg.Logger.Info("deregistered", "instance", entry.module.Instance, "type", entry.module.Type, "version", entry.module.DefRev)
	return nil
}

// Close deletes only revisions still owned by this process and never deletes a
// catalog record. Registered and deregistered records contain no schema bodies.
func (a *Agent) Close(ctx context.Context) error {
	a.mu.Lock()
	cancel := a.cancel
	a.cancel = nil
	a.mu.Unlock()
	if cancel != nil {
		cancel()
		a.wg.Wait()
	}
	a.mu.Lock()
	entries := make([]*registration, 0, len(a.agents))
	for _, entry := range a.agents {
		entries = append(entries, entry)
	}
	a.agents = make(map[string]*registration)
	a.mu.Unlock()
	var errs []error
	for _, entry := range entries {
		if err := store.DeleteAtRevision(ctx, a.registry, entry.key, entry.revision); err != nil {
			errs = append(errs, err)
			continue
		}
		if entry.manifest != nil {
			a.cfg.Logger.Info("deregistered", "instance", entry.manifest.Instance, "target", entry.manifest.Target, "version", entry.manifest.Version)
		} else {
			a.cfg.Logger.Info("deregistered", "instance", entry.module.Instance, "type", entry.module.Type, "version", entry.module.DefRev)
		}
	}
	return errors.Join(errs...)
}
