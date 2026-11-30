package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/store"
)

type State string

const (
	Available   State = "available"
	Unavailable State = "unavailable"
	Unknown     State = "unknown"
)

// OperationRetry is the retry policy declared by one resolved operation
// manifest. It is runtime metadata and is excluded from inspection JSON.
type OperationRetry struct {
	MaxAttempts int
	Backoff     time.Duration
	BackoffMax  time.Duration
}

// retryFromLimits is the retry policy an operation hands to its callers. An
// operation registered without limit validation (test rigs) may leave
// max_attempts unset; the manifest default of 5 keeps the command envelope
// valid and never lowers a declared effector limit.
func retryFromLimits(limits Limits) OperationRetry {
	retry := OperationRetry{MaxAttempts: limits.MaxAttempts, Backoff: limits.Backoff.Duration, BackoffMax: limits.BackoffMax.Duration}
	if retry.MaxAttempts == 0 {
		retry.MaxAttempts = 5
	}
	return retry
}

// Resolution is one target state at the reader's current server-time estimate.
// Schemas are intentionally excluded from JSON inspection output.
type Resolution struct {
	Target        string         `json:"target"`
	State         State          `json:"state"`
	Class         Class          `json:"class,omitempty"`
	LiveInstances int            `json:"live_instances"`
	InstanceIDs   []string       `json:"instance_ids"`
	Versions      []string       `json:"versions"`
	DefRevs       []string       `json:"def_revs,omitempty"`
	Skew          bool           `json:"skew"`
	Keyed         bool           `json:"keyed"`
	Retry         OperationRetry `json:"-"`

	schemas []json.RawMessage
}

// ValidateArgs checks an argument object under every live schema, or the
// catalog schema when no live instance supplies the operation.
func (r Resolution) ValidateArgs(args json.RawMessage) error {
	return ValidateArguments(r.schemas, args)
}

// Schemas returns defensive copies for the runtime. It must not be serialized
// by the admin endpoint.
func (r Resolution) Schemas() []json.RawMessage {
	out := make([]json.RawMessage, len(r.schemas))
	for index, schema := range r.schemas {
		out[index] = cloneRaw(schema)
	}
	return out
}

// View maintains both KV watches and never consumes process/event streams.
type View struct {
	registry store.Store
	catalog  store.Store
	cfg      Config

	mu       sync.RWMutex
	live     map[string]store.Entry
	catalogd map[string]store.Entry

	changes chan struct{}
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	readyRegistry sync.Once
	readyCatalog  sync.Once
	regReady      chan struct{}
	catReady      chan struct{}
	// delivered is closed once both watches delivered their initial view, also
	// when that happens after LoadGrace (HST-6).
	deliveredOnce sync.Once
	delivered     chan struct{}
}

func NewView(registryStore, catalogStore store.Store, cfg Config) (*View, error) {
	if registryStore == nil || catalogStore == nil {
		return nil, errors.New("registry: both KV stores are required")
	}
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	return &View{
		registry: registryStore, catalog: catalogStore, cfg: cfg,
		live: make(map[string]store.Entry), catalogd: make(map[string]store.Entry),
		changes: make(chan struct{}, 1), regReady: make(chan struct{}), catReady: make(chan struct{}), delivered: make(chan struct{}),
	}, nil
}

// Start launches both watches and waits for initial synchronization up to
// LoadGrace. A quiet or delayed watch does not prevent other host types from
// being evaluated after that grace.
func (v *View) Start(ctx context.Context) error {
	if v.cancel != nil {
		return errors.New("registry: view already started")
	}
	watchContext, cancel := context.WithCancel(ctx)
	v.cancel = cancel
	v.wg.Add(3)
	go func() {
		defer v.wg.Done()
		v.watchLoop(watchContext, v.registry, true)
	}()
	go func() {
		defer v.wg.Done()
		v.watchLoop(watchContext, v.catalog, false)
	}()
	go func() {
		defer v.wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-watchContext.Done():
				return
			case <-ticker.C:
				v.Reevaluate()
			}
		}
	}()
	timer := time.NewTimer(v.cfg.LoadGrace)
	defer timer.Stop()
	registryReady := false
	catalogReady := false
	for !registryReady || !catalogReady {
		select {
		case <-v.regReady:
			registryReady = true
		case <-v.catReady:
			catalogReady = true
		case <-timer.C:
			return nil
		case <-ctx.Done():
			v.Close()
			return context.Cause(ctx)
		}
	}
	return nil
}

// markReady records the end of one watch's initial snapshot and, once both
// watches have delivered theirs, closes InitialView.
func (v *View) markReady(live bool) {
	if live {
		v.readyRegistry.Do(func() { close(v.regReady) })
	} else {
		v.readyCatalog.Do(func() { close(v.catReady) })
	}
	select {
	case <-v.regReady:
	default:
		return
	}
	select {
	case <-v.catReady:
	default:
		return
	}
	v.deliveredOnce.Do(func() { close(v.delivered) })
}

// InitialView is closed once both watches delivered their initial view. Start
// may return earlier, when LoadGrace ends first; a host is not ready before
// this channel is closed (HST-6).
func (v *View) InitialView() <-chan struct{} { return v.delivered }

// Close stops watches and the re-evaluation source. It is idempotent.
func (v *View) Close() {
	if v.cancel != nil {
		v.cancel()
		v.wg.Wait()
		v.cancel = nil
	}
}

// Changes coalesces KV changes and the at-least-one-second liveness
// re-evaluation ticks used by load controllers.
func (v *View) Changes() <-chan struct{} { return v.changes }

func (v *View) notify() {
	select {
	case v.changes <- struct{}{}:
	default:
	}
}

func (v *View) watchLoop(ctx context.Context, bucket store.Store, live bool) {
	for ctx.Err() == nil {
		watch, err := store.StartWatch(ctx, bucket, "")
		if err != nil {
			v.cfg.Logger.Warn("registry watch failed", "error", err)
			if !waitContext(ctx, 100*time.Millisecond) {
				return
			}
			continue
		}
		initial := true
		seen := make(map[string]bool)
		for {
			select {
			case <-ctx.Done():
				_ = watch.Stop()
				return
			case entry, open := <-watch.Updates():
				if !open {
					_ = watch.Stop()
					goto reconnect
				}
				if entry == nil {
					if initial {
						v.reconcileSnapshot(live, seen)
						initial = false
					}
					v.markReady(live)
					v.notify()
					continue
				}
				if initial {
					seen[entry.Key] = true
				}
				if live {
					v.ObserveRegistry(*entry)
				} else {
					v.ObserveCatalog(*entry)
				}
			}
		}
	reconnect:
		if !waitContext(ctx, 100*time.Millisecond) {
			return
		}
	}
}

// reconcileSnapshot removes cache entries absent from a complete initial watch
// snapshot. A delete or TTL expiry while disconnected need not have a tombstone
// in the replacement watch, so retaining every old key would resurrect it.
func (v *View) reconcileSnapshot(live bool, seen map[string]bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	entries := v.catalogd
	if live {
		entries = v.live
	}
	for key := range entries {
		if !seen[key] {
			delete(entries, key)
		}
	}
}

func waitContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// ObserveRegistry applies one watched registry revision. Created is always the
// server timestamp supplied by store.Entry, not a writer value.
func (v *View) ObserveRegistry(entry store.Entry) {
	v.cfg.Clock.Observe(entry.Created)
	v.mu.Lock()
	if entry.Operation == store.OperationPut {
		entry.Value = bytes.Clone(entry.Value)
		v.live[entry.Key] = entry
	} else {
		delete(v.live, entry.Key)
	}
	v.mu.Unlock()
	v.notify()
}

// ObserveCatalog applies one watched durable-catalog revision.
func (v *View) ObserveCatalog(entry store.Entry) {
	v.cfg.Clock.Observe(entry.Created)
	v.mu.Lock()
	if entry.Operation == store.OperationPut {
		entry.Value = bytes.Clone(entry.Value)
		v.catalogd[entry.Key] = entry
	} else {
		delete(v.catalogd, entry.Key)
	}
	v.mu.Unlock()
	v.notify()
}

// Reevaluate expires entries against the latest server-time estimate even when
// the watch has been quiet, and wakes load controllers at least once a second.
func (v *View) Reevaluate() { v.notify() }

func (v *View) Resolve(target string) Resolution {
	v.mu.RLock()
	defer v.mu.RUnlock()
	now := v.cfg.Clock.Now()
	if namePattern.MatchString(target) {
		return v.resolveModuleLocked(target, now)
	}
	parts := strings.Split(target, ".")
	if len(parts) != 2 || !namePattern.MatchString(parts[0]) || !namePattern.MatchString(parts[1]) || parts[0] == "proc" {
		return Resolution{Target: target, State: Unknown}
	}
	return v.resolveOperationLocked(parts[0], parts[1], now)
}

func (v *View) resolveOperationLocked(target, operation string, now time.Time) Resolution {
	resolution := Resolution{Target: target + "." + operation, State: Unknown}
	prefix := "eff." + target + "."
	var firstArgs, firstOutput, firstClass string
	retryInstance := ""
	for key, entry := range v.live {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		live, err := decodeLiveManifest(entry.Value)
		if err != nil || live.Target != target || key != prefix+live.Instance || !v.entryLive(entry, live.Heartbeat, now) {
			continue
		}
		op, present := live.Ops[operation]
		if !present {
			continue
		}
		retry := retryFromLimits(op.Limits)
		if retryInstance != "" && resolution.Retry != retry {
			resolution.Skew = true
		}
		// A mixed live set already reports skew. Keep selection deterministic
		// while every instance still applies its own manifest minima.
		if retryInstance == "" || live.Instance < retryInstance {
			retryInstance = live.Instance
			resolution.Retry = retry
		}
		resolution.InstanceIDs = append(resolution.InstanceIDs, live.Instance)
		resolution.Versions = appendUnique(resolution.Versions, live.Version)
		resolution.schemas = append(resolution.schemas, cloneRaw(op.ArgsSchema))
		argsCanonical := canonicalJSON(op.ArgsSchema)
		outputCanonical := canonicalJSON(op.OutputSchema)
		if firstArgs == "" {
			firstArgs, firstOutput, firstClass = argsCanonical, outputCanonical, string(op.Class)
			resolution.Class = op.Class
		} else if firstArgs != argsCanonical || firstOutput != outputCanonical || firstClass != string(op.Class) {
			resolution.Skew = true
		}
		if classRank(op.Class) > classRank(resolution.Class) {
			resolution.Class = op.Class
		}
	}
	sort.Strings(resolution.InstanceIDs)
	sort.Strings(resolution.Versions)
	resolution.LiveInstances = len(resolution.InstanceIDs)
	if resolution.LiveInstances > 0 {
		resolution.State = Available
		return resolution
	}
	resolution.schemas = nil
	resolution.Class = ""
	if entry, present := v.catalogd["manifest."+target]; present && entry.Operation == store.OperationPut {
		manifest, err := decodeManifest(entry.Value, true)
		if err == nil {
			if op, present := manifest.Ops[operation]; present {
				resolution.State = Unavailable
				resolution.Class = op.Class
				resolution.Retry = retryFromLimits(op.Limits)
				resolution.schemas = []json.RawMessage{cloneRaw(op.ArgsSchema)}
				return resolution
			}
		}
	}
	return resolution
}

func (v *View) resolveModuleLocked(moduleType string, now time.Time) Resolution {
	resolution := Resolution{Target: moduleType, State: Unknown}
	prefix := "mod." + moduleType + "."
	var firstDefRev string
	for key, entry := range v.live {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		live, err := decodeLiveModule(entry.Value)
		if err != nil || live.Type != moduleType || key != prefix+live.Instance || !live.Callable || !v.entryLive(entry, live.Heartbeat, now) {
			continue
		}
		resolution.InstanceIDs = append(resolution.InstanceIDs, live.Instance)
		resolution.DefRevs = appendUnique(resolution.DefRevs, live.DefRev)
		if firstDefRev == "" {
			firstDefRev = live.DefRev
			resolution.Keyed = live.Keyed
		} else if firstDefRev != live.DefRev || resolution.Keyed != live.Keyed {
			resolution.Skew = true
			resolution.Keyed = resolution.Keyed || live.Keyed
		}
		if len(live.ArgsSchema) > 0 {
			resolution.schemas = append(resolution.schemas, cloneRaw(live.ArgsSchema))
		}
	}
	sort.Strings(resolution.InstanceIDs)
	sort.Strings(resolution.DefRevs)
	resolution.LiveInstances = len(resolution.InstanceIDs)
	if resolution.LiveInstances > 0 {
		resolution.State = Available
		return resolution
	}
	resolution.schemas = nil
	resolution.Keyed = false
	if entry, present := v.catalogd["module."+moduleType]; present && entry.Operation == store.OperationPut {
		var module CatalogModule
		if decodeStrict(entry.Value, &module) == nil && module.V == 1 && module.Type == moduleType && definitionRevisionPattern.MatchString(module.DefRev) {
			if !module.Callable {
				return Resolution{Target: moduleType, State: Unknown}
			}
			resolution.State = Unavailable
			resolution.Keyed = module.Keyed
			resolution.DefRevs = []string{module.DefRev}
			if len(module.ArgsSchema) > 0 {
				resolution.schemas = []json.RawMessage{cloneRaw(module.ArgsSchema)}
			}
		}
	}
	return resolution
}

func (v *View) entryLive(entry store.Entry, heartbeatMS int64, now time.Time) bool {
	if heartbeatMS < 2000 || heartbeatMS > 30000 {
		return false
	}
	heartbeat := time.Duration(heartbeatMS) * time.Millisecond
	if entry.Created.IsZero() {
		return false
	}
	ttl := v.cfg.TTL
	if entryTTL := 3 * heartbeat; entryTTL > ttl {
		ttl = entryTTL
	}
	return now.Sub(entry.Created) < ttl
}

func decodeLiveManifest(data []byte) (LiveManifest, error) {
	var live LiveManifest
	if len(data) > MaxManifestBytes+256 {
		return live, ErrManifestInvalid
	}
	if err := decodeStrict(data, &live); err != nil {
		return live, err
	}
	if err := validateManifest(live.Manifest, true); err != nil {
		return live, err
	}
	return live, nil
}

func decodeLiveModule(data []byte) (LiveModule, error) {
	var live LiveModule
	if err := decodeStrict(data, &live); err != nil {
		return live, err
	}
	if err := ValidateModule(live.Module); err != nil {
		return live, err
	}
	return live, nil
}

func classRank(class Class) int {
	switch class {
	case ClassWriteNonidempotent:
		return 3
	case ClassWriteIdempotent:
		return 2
	case ClassRead:
		return 1
	default:
		return 0
	}
}

func canonicalJSON(raw json.RawMessage) string {
	value, err := decodeJSONValue(raw)
	if err != nil {
		return ""
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	return string(encoded)
}

func appendUnique(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

// String gives concise diagnostic state without schemas or identity data.
func (r Resolution) String() string {
	return fmt.Sprintf("%s %s live=%d skew=%t", r.Target, r.State, r.LiveInstances, r.Skew)
}
