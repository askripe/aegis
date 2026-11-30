package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	youtrack "github.com/askripe/aegis/internal/effectors/youtrack"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
	"github.com/nats-io/nats.go/jetstream"
)

type targetImplementation interface {
	Manifest() effector.Manifest
	Preflight(context.Context) map[string]primitive.CheckReport
}

type deliveryHandler interface {
	Handle(context.Context, effector.Delivery) error
}

type effectorAssembly struct {
	implementation targetImplementation
	agent          *registry.Agent
	handlers       map[string]deliveryHandler
	rechecker      deliveryHandler
	registrations  *effector.RegistrationManager
	// rateFeed watches the target's live manifests and feeds their rate
	// policies into the shared limiter (RLM-1); nil targets need no feed.
	rateFeed *rateRegistryFeed
}

// rateRegistryFeed watches the live effector registry entries of one target.
// It merges the rate policies every live manifest declares into the shared
// limiter (RLM-1: conflicting declarations resolve to the stricter value and
// log rate_policy_conflict once per key) and answers the limiter's registry
// view with the live instance count and its refresh time (RLM-10, REG-5).
type rateRegistryFeed struct {
	target  string
	store   store.Store
	limiter *limiter.Limiter
	logger  *slog.Logger
	ttl     time.Duration
	now     func() time.Time

	mu      sync.Mutex
	entries map[string]store.Entry
}

func newRateRegistryFeed(target string, registryStore store.Store, shared *limiter.Limiter, ttl time.Duration, now func() time.Time, logger *slog.Logger) *rateRegistryFeed {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	if now == nil {
		now = time.Now
	}
	return &rateRegistryFeed{target: target, store: registryStore, limiter: shared, logger: logger,
		ttl: ttl, now: now, entries: make(map[string]store.Entry)}
}

// LiveInstances implements limiter.RegistryView from the watched entries: the
// count of entries whose heartbeat is still inside its TTL, with the newest
// registry revision time as the refresh time.
func (f *rateRegistryFeed) LiveInstances(target string) (int, time.Time, bool) {
	if target != f.target {
		return 0, time.Time{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	count := 0
	var refreshed time.Time
	for _, entry := range f.entries {
		live, ok := decodeLiveEffector(entry.Value)
		if !ok || !f.entryLive(entry, live, now) {
			continue
		}
		count++
		if entry.Created.After(refreshed) {
			refreshed = entry.Created
		}
	}
	if count == 0 {
		return 0, time.Time{}, false
	}
	return count, refreshed, true
}

// entryLive mirrors the registry view's TTL rule: a heartbeat of 2..30 s keeps
// an entry alive for its tripled heartbeat, never shorter than the configured
// registry TTL.
func (f *rateRegistryFeed) entryLive(entry store.Entry, live registry.LiveManifest, now time.Time) bool {
	if live.Heartbeat < 2000 || live.Heartbeat > 30000 || entry.Created.IsZero() {
		return false
	}
	ttl := f.ttl
	if heartbeatTTL := 3 * time.Duration(live.Heartbeat) * time.Millisecond; heartbeatTTL > ttl {
		ttl = heartbeatTTL
	}
	return now.Sub(entry.Created) < ttl
}

func decodeLiveEffector(data []byte) (registry.LiveManifest, bool) {
	var live registry.LiveManifest
	if json.Unmarshal(data, &live) != nil || live.V != 1 || live.Target == "" || live.Instance == "" {
		return registry.LiveManifest{}, false
	}
	return live, true
}

// observe applies one watched registry revision to the snapshot.
func (f *rateRegistryFeed) observe(entry store.Entry) {
	f.mu.Lock()
	if entry.Operation == store.OperationPut {
		f.entries[entry.Key] = entry
	} else {
		delete(f.entries, entry.Key)
	}
	f.mu.Unlock()
}

// run keeps the snapshot current and re-feeds the merged policies on every
// change; the one-second tick also covers TTL expiry, which need not push a
// watch revision of its own. The initial snapshot completion feeds once at
// start (RLM-1).
func (f *rateRegistryFeed) run(ctx context.Context) {
	prefix := "eff." + f.target + "."
	feed := func() {
		f.mu.Lock()
		entries := make([]store.Entry, 0, len(f.entries))
		for _, entry := range f.entries {
			entries = append(entries, entry)
		}
		f.mu.Unlock()
		declarations := make([][]limiter.Policy, 0, len(entries))
		for _, entry := range entries {
			live, ok := decodeLiveEffector(entry.Value)
			if !ok {
				continue
			}
			var declaration []limiter.Policy
			for _, operation := range live.Ops {
				if operation.Limits.Rate == nil {
					continue
				}
				for _, policy := range operation.Limits.Rate.Policies {
					declaration = append(declaration, limiter.Policy{
						KeyTemplate: policy.KeyTemplate, Rate: policy.Rate, Burst: policy.Burst, ReserveMax: policy.ReserveMax,
					})
				}
			}
			if len(declaration) > 0 {
				declarations = append(declarations, declaration)
			}
		}
		if err := f.limiter.ObservePolicies(declarations...); err != nil {
			f.logger.Warn("rate policy merge failed", "target", f.target, "error", err.Error())
		}
	}
	for ctx.Err() == nil {
		watch, err := store.StartWatch(ctx, f.store, prefix)
		if err != nil {
			if !sleepContextFeed(ctx, 100*time.Millisecond) {
				return
			}
			continue
		}
		ticker := time.NewTicker(time.Second)
	feedLoop:
		for {
			select {
			case <-ctx.Done():
				ticker.Stop()
				_ = watch.Stop()
				return
			case <-ticker.C:
				feed()
			case entry, open := <-watch.Updates():
				if !open {
					break feedLoop
				}
				if entry == nil {
					// The initial snapshot completed; this is the start feed.
					feed()
					continue
				}
				f.observe(*entry)
				feed()
			}
		}
		ticker.Stop()
		_ = watch.Stop()
		if !sleepContextFeed(ctx, 100*time.Millisecond) {
			return
		}
	}
}

func sleepContextFeed(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func buildV2Effector(ctx context.Context, cfg config.V2Config, role config.Role, instance string, logger *slog.Logger, obs roleObservability, trace *telemetry.Telemetry) (roleService, []func(), error) {
	target := strings.TrimPrefix(string(role), "effector:")
	effectorCfg := cfg.EffectorFor(target)
	if effectorCfg == nil && cfg.Effector != nil && cfg.Effector.Target == "" {
		// Preserve the single-target embedding shape used before Effectors was
		// introduced. The target belongs to the selected role, not to a mutation
		// of the caller's startup configuration.
		effectorCfg = cfg.Effector
	}
	if effectorCfg == nil {
		return nil, nil, fmt.Errorf("effector %s configuration is required", target)
	}
	if effectorCfg.Target == "" {
		configured := *effectorCfg
		configured.Target = target
		effectorCfg = &configured
	}
	effectorMetrics := obs.role("effector")
	conn, err := openV2Effector(ctx, cfg, effectorMetrics, logger)
	if err != nil {
		return nil, nil, err
	}
	conn.SetTelemetry(trace)
	var assembly effectorAssembly
	switch target {
	case "youtrack":
		assembly, err = buildYouTrackEffector(conn, effectorCfg, cfg.Registry, cfg.NATS.Stream, instance, logger, obs, trace)
	case "grafana", "metrics", "logs", "alerts":
		assembly, err = buildGrafanaEffector(conn, effectorCfg, cfg.Registry, instance, logger, obs)
		if grafana, ok := assembly.implementation.(*grafanaTarget); ok && err == nil {
			grafana.depth = newQueueDepthReader(conn, cfg.NATS.Stream, grafana.target)
		}
	default:
		err = fmt.Errorf("effector target %s is not built in", target)
	}
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	wireEffectorTelemetry(assembly, effectorCfg.Target, trace)
	service := newEffectorRole(conn, effectorCfg, cfg.Registry, cfg.NATS.Stream, assembly, logger)
	service.metrics = effectorMetrics
	service.obs = obs
	service.registerObservability()
	return service, []func(){conn.Close}, nil
}

func openV2Effector(ctx context.Context, cfg config.V2Config, busMetrics natsx.BusMetrics, logger *slog.Logger) (*natsx.Conn, error) {
	return natsx.OpenRole(ctx, natsx.Config{
		URL: cfg.NATS.URL, User: cfg.NATS.User, Password: cfg.NATS.Password, Stream: cfg.NATS.Stream,
		Replicas: cfg.NATS.Replicas, DuplicateWindow: cfg.NATS.DuplicateWindow, MemberTTL: cfg.NATS.MemberTTL, Logger: logger,
		Metrics: busMetrics,
	}, natsx.RoleEffector)
}

// wireEffectorTelemetry hands the role's tracing runtime to every processor,
// limiter and upstream client of the assembled target (OBS-1, OBS-6). The
// setters are optional seams: a target without one simply keeps running without
// spans, exactly as before the wiring.
func wireEffectorTelemetry(assembly effectorAssembly, target string, trace *telemetry.Telemetry) {
	if setter, ok := assembly.implementation.(interface {
		SetTelemetry(*telemetry.Telemetry)
	}); ok {
		setter.SetTelemetry(trace)
	}
	for _, handler := range assembly.handlers {
		if setter, ok := handler.(interface {
			SetTelemetry(*telemetry.Telemetry)
		}); ok {
			setter.SetTelemetry(trace)
		}
	}
	if assembly.rechecker != nil {
		if setter, ok := assembly.rechecker.(interface {
			SetTelemetry(*telemetry.Telemetry)
		}); ok {
			setter.SetTelemetry(trace)
		}
	}
	if grafana, ok := assembly.implementation.(*grafanaTarget); ok {
		if grafana.limiter != nil {
			grafana.limiter.SetTelemetry(trace)
		}
		if grafana.service != nil && grafana.service.HTTP != nil {
			grafana.service.HTTP.SetTelemetry(target, trace)
		}
	}
}

func buildYouTrackEffector(conn *natsx.Conn, effectorCfg *config.EffectorConfig, registryCfg *config.RegistryConfig, stream, instance string, logger *slog.Logger, obs roleObservability, trace *telemetry.Telemetry) (effectorAssembly, error) {
	yt := effectorCfg.YouTrack
	if yt == nil {
		return effectorAssembly{}, errors.New("effector YouTrack configuration is required")
	}
	tokens, err := primitive.NewTokenSource("youtrack.token_file", yt.Token, yt.TokenFile, logger, primitive.TokenOptions{})
	if err != nil {
		return effectorAssembly{}, err
	}
	effects, err := conn.Store(store.KindEffects)
	if err != nil {
		return effectorAssembly{}, err
	}
	rate, err := conn.Store(store.KindRate)
	if err != nil {
		return effectorAssembly{}, err
	}
	locks, err := conn.Store(store.KindLocks)
	if err != nil {
		return effectorAssembly{}, err
	}
	httpClient, err := primitive.NewHTTPClient(primitive.HTTPConfig{BaseURL: yt.BaseURL, Tokens: tokens,
		Target: "youtrack", Telemetry: trace, Observe: upstreamObserver(obs.role("effector"))})
	if err != nil {
		return effectorAssembly{}, err
	}
	registryStore, _, err := registry.StoresFromNATS(conn)
	if err != nil {
		return effectorAssembly{}, err
	}
	rateFeed := newRateRegistryFeed("youtrack", registryStore, nil, registryTTL(registryCfg), connectionClock{conn: conn}.Now, logger)
	external, err := youtrack.New(youtrack.Config{
		HTTP: httpClient, LimiterMetrics: limiterMetrics(obs.registry),
		BaseURL: yt.BaseURL, Tokens: tokens, Effects: effects, Rate: rate, Locks: locks,
		Blobs: objectBlobStore{store: conn.Blobs()}, Projects: append([]string{}, yt.Projects...),
		StateField: yt.StateField, ReadableFields: cloneStrings(yt.ReadableFields),
		WritableFields: cloneStrings(yt.WritableFields), AllowedStates: cloneStrings(yt.AllowedStates),
		AllowedLinkTypes: cloneStrings(yt.AllowedLinkTypes), AllowedTags: cloneStrings(yt.AllowedTags),
		CommentCaps: cloneIntMap(yt.CommentCaps), CreateGrace: yt.CreateGrace, RepeatMax: yt.RepeatMax, RepeatMaxSet: true,
		ReplicasMax: yt.ReplicasMax, PreflightInterval: effectorCfg.Preflight.Interval,
		PreflightIssue: effectorCfg.Preflight.YouTrackIssue,
		Instance:       instance, Version: buildVersion, Logger: logger, ServerNow: conn.ServerTime,
		Publisher: busEffectorPublisher{publisher: conn.BusV2(), metrics: obs.role("effector")}, Registry: rateFeed,
		// YTE-14: create_issue results with duplicates are counted on the
		// role registry (aegis_youtrack_duplicate_issues_total{target, op}).
		Metrics: duplicateMetrics(obs.registry),
		// RLM-9 queued_ahead of the waiting signals (owner answer E-70 to
		// blocker F-1043, option (a) of D-204 with the recheck path, P-143).
		QueueDepth: newQueueDepthReader(conn, stream, "youtrack").Ahead,
	})
	if err != nil {
		return effectorAssembly{}, err
	}
	rateFeed.limiter = external.Limiter()
	if rateFeed.limiter == nil {
		rateFeed = nil
	}
	agent, err := registry.NewAgentFromNATS(conn, registry.Config{
		Heartbeat: registryHeartbeat(registryCfg), TTL: registryTTL(registryCfg),
		Clock: connectionClock{conn: conn}, Logger: logger,
	})
	if err != nil {
		return effectorAssembly{}, err
	}
	handlers := make(map[string]deliveryHandler, len(external.Manifest().Ops))
	for name := range external.Manifest().Ops {
		processor, err := youtrack.NewProcessor(external, name, busEffectorPublisher{publisher: conn.BusV2(), metrics: obs.role("effector")}, logger)
		if err != nil {
			return effectorAssembly{}, err
		}
		handlers[name] = processor
	}
	processors := make(map[string]*youtrack.Processor, len(handlers))
	for name, handler := range handlers {
		processors[name] = handler.(*youtrack.Processor)
	}
	rechecker, err := youtrack.NewRechecker(external, processors, effector.CommandLoaderFunc(func(ctx context.Context, sequence uint64) ([]byte, error) {
		loaded, err := conn.BridgeBackend().LoadCommand(ctx, stream, sequence)
		return loaded.Data, err
	}))
	if err != nil {
		return effectorAssembly{}, err
	}
	return effectorAssembly{implementation: external, agent: agent, handlers: handlers, rechecker: rechecker, rateFeed: rateFeed}, nil
}

// Registry durations come from the shared role configuration; zero values keep
// the registry package's documented defaults for programmatic configurations.
func registryHeartbeat(cfg *config.RegistryConfig) time.Duration {
	if cfg != nil {
		return cfg.Heartbeat
	}
	return 0
}

func registryTTL(cfg *config.RegistryConfig) time.Duration {
	if cfg != nil {
		return cfg.TTL
	}
	return 0
}

type connectionClock struct{ conn *natsx.Conn }

func (connectionClock) Observe(time.Time) {}
func (c connectionClock) Now() time.Time  { return c.conn.ServerTime() }

func newEffectorRole(conn *natsx.Conn, effectorCfg *config.EffectorConfig, registryCfg *config.RegistryConfig, stream string, assembly effectorAssembly, logger *slog.Logger) *effectorRole {
	role := &effectorRole{
		basicRole: &basicRole{conn: conn}, implementation: assembly.implementation,
		agent: assembly.agent, handlers: assembly.handlers, rechecker: assembly.rechecker, rateFeed: assembly.rateFeed,
		registrations: assembly.registrations, stream: stream, effectorCfg: effectorCfg,
		registryCfg: registryCfg, logger: logger, errors: make(chan error, 1),
		workers: make(map[string]context.CancelFunc),
	}
	var connFailures <-chan error
	if conn != nil {
		connFailures = conn.Failed()
	}
	role.failures = mergeFailures(connFailures, role.errors)
	if role.registrations != nil {
		role.registrations.Report = func(ctx context.Context, _ string, _ effector.RegistrationStatus) {
			role.publishRegistrationStatuses(ctx)
		}
	}
	return role
}

type effectorRole struct {
	*basicRole
	implementation targetImplementation
	agent          *registry.Agent
	handlers       map[string]deliveryHandler
	rechecker      deliveryHandler
	registrations  *effector.RegistrationManager
	rateFeed       *rateRegistryFeed
	stream         string
	effectorCfg    *config.EffectorConfig
	registryCfg    *config.RegistryConfig
	logger         *slog.Logger
	errors         chan error
	// failures merges the connection failure and errors once (IF-22).
	failures    <-chan error
	workers     map[string]context.CancelFunc
	workerGroup sync.WaitGroup
	// fetchGroup counts the consume loops only. Stop waits for it before it
	// waits for attemptGroup, so no loop adds an attempt while Stop waits on
	// attemptGroup (F-1096).
	fetchGroup sync.WaitGroup
	// attempts is the context of every delivery attempt. It does not end with
	// the Start context: Stop first stops the fetch loops, gives in-flight
	// attempts up to the largest operation attempt_timeout to finish, and only
	// then cancels it (EFC-16, F-1070).
	attempts       context.Context
	cancelAttempts context.CancelFunc
	// cancelBackground ends the rate feed and the preflight loop; Stop calls it
	// with the fetch loops, so a failure stop does not wait for them (F-1145).
	cancelBackground context.CancelFunc
	attemptGroup     sync.WaitGroup
	metrics          *metrics.Role
	obs              roleObservability
}

func (r *effectorRole) Start(parent context.Context) (returnErr error) {
	r.attempts, r.cancelAttempts = context.WithCancel(context.WithoutCancel(parent))
	defer func() {
		if returnErr != nil {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = r.Stop(cleanupCtx)
		}
	}()
	manifest := r.implementation.Manifest()
	allowUpdate, err := r.consumerUpdateAllowed(parent, manifest)
	if err != nil {
		return err
	}
	for _, spec := range effector.ManifestConsumerSpecs(manifest) {
		if err := ensureEffectorConsumer(parent, r.conn.JetStream(), r.stream, spec, allowUpdate); err != nil {
			return err
		}
	}
	if r.rechecker != nil {
		spec := effector.RecheckConsumerSpec(manifest.Target, manifest)
		if err := ensureEffectorConsumer(parent, r.conn.JetStream(), r.stream, spec, allowUpdate); err != nil {
			return err
		}
	}
	r.runPreflight(parent)
	// EFC-16 start order: consumers, then the catalog update (REG-4) so a
	// target is never in the catalog without its consumers, then the EFC-15
	// registration load, the heartbeat (REG-5), and only then the fetch loops.
	registered := registryManifest(r.implementation.Manifest())
	if err := r.agent.RegisterEffector(parent, registered); err != nil {
		return err
	}
	if r.registrations != nil {
		if err := r.registrations.Start(parent); err != nil {
			return fmt.Errorf("registrations: %w", err)
		}
	}
	r.agent.SetRegistrations(manifest.Target, manifest.Instance, r.registrationStatuses())
	if r.registrations != nil {
		if err := r.agent.Heartbeat(parent); err != nil {
			return err
		}
	}
	for name, handler := range r.handlers {
		spec := effector.OperationConsumerSpec(manifest.Target, name, manifest.Ops[name])
		if err := r.startConsumer(parent, name, spec, handler); err != nil {
			return err
		}
	}
	if r.rechecker != nil {
		spec := effector.RecheckConsumerSpec(manifest.Target, manifest)
		if err := r.startConsumer(parent, "recheck", spec, r.rechecker); err != nil {
			return err
		}
	}
	// F-1145: the rate feed and the preflight loop run on a role-owned context
	// that Stop cancels, not on the start context, which stays open on a
	// failure stop (IF-22).
	background, cancelBackground := context.WithCancel(parent)
	r.cancelBackground = cancelBackground
	if r.rateFeed != nil && r.rateFeed.limiter != nil {
		r.workerGroup.Add(1)
		go func() {
			defer r.workerGroup.Done()
			r.rateFeed.run(background)
		}()
	}
	r.workerGroup.Add(1)
	go r.preflightLoop(background)
	r.started.Store(true)
	return nil
}

// registerObservability allows the manifest label values and adds this role's
// consumers and stores to the cached NATS information (OBS-8, OBS-12, OBS-13).
func (r *effectorRole) registerObservability() {
	manifest := r.implementation.Manifest()
	allowEffectorLabels(r.obs.registry, manifest)
	consumerNames := []string{}
	for name, operation := range manifest.Ops {
		consumerNames = append(consumerNames, effector.OperationConsumerSpec(manifest.Target, name, operation).Name)
	}
	if r.rechecker != nil {
		consumerNames = append(consumerNames, effector.RecheckConsumerSpec(manifest.Target, manifest).Name)
	}
	r.obs.addInfo(infoSource{kind: "effector", conn: r.conn, stream: r.stream, consumers: func() []string { return consumerNames }})
}

func (r *effectorRole) consumerUpdateAllowed(ctx context.Context, manifest effector.Manifest) (bool, error) {
	catalog, err := r.conn.Store(store.KindCatalog)
	if err != nil {
		return false, err
	}
	entry, err := catalog.Get(ctx, "manifest."+manifest.Target)
	if errors.Is(err, store.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	stored, err := registry.DecodeManifest(entry.Value)
	if err != nil {
		return false, err
	}
	return effector.ConsumerUpdateAllowed(manifest.Version, stored.Version)
}

func (r *effectorRole) registrationStatuses() map[string]registry.RegistrationStatus {
	if r.registrations == nil {
		return nil
	}
	statuses := r.registrations.Statuses()
	converted := make(map[string]registry.RegistrationStatus, len(statuses))
	for processType, status := range statuses {
		converted[processType] = registry.RegistrationStatus{
			SettingsRevision: status.SettingsRevision, Status: status.Status, Path: status.Path,
		}
	}
	return converted
}

func (r *effectorRole) publishRegistrationStatuses(ctx context.Context) {
	manifest := r.implementation.Manifest()
	r.agent.SetRegistrations(manifest.Target, manifest.Instance, r.registrationStatuses())
	if r.started.Load() {
		if err := r.agent.Heartbeat(ctx); err != nil && ctx.Err() == nil {
			r.logger.Warn("registration heartbeat failed", "error", err.Error())
		}
	}
}

func (r *effectorRole) startConsumer(parent context.Context, operation string, spec effector.ConsumerSpec, handler deliveryHandler) error {
	consumer, err := r.conn.JetStream().Consumer(parent, r.stream, spec.Name)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	r.workers[spec.Name] = cancel
	concurrency := r.effectorCfg.Concurrency(operation, spec.Concurrency)
	source := newJetStreamSource(consumer, concurrency)
	// REG-5: the source re-checks the heartbeat gate after it waited for a
	// free slot, right before it fetches.
	source.canFetch = r.agent.CanFetch
	target := r.implementation.Manifest().Target
	source.instrument(r.metrics, spec.Name, target+"."+operation)
	source.logger = r.logger
	r.fetchGroup.Add(1)
	go func() {
		defer r.fetchGroup.Done()
		r.logger.Info("consumer started", "consumer", spec.Name, "subject", spec.FilterSubject)
		r.consumeLoop(ctx, source, handler, target, operation)
	}()
	return waitEffectorFetch(parent, consumer)
}

// consumeLoop handles deliveries of one consumer. A delivery of an operation
// consumer is marked with its target, operation and start, so that upstream
// calls and the final result are attributed to it (OBS-9).
func (r *effectorRole) consumeLoop(ctx context.Context, source *jetStreamSource, handle deliveryHandler, target, operation string) {
	// IF-22 as amended by P-152 (owner answer E-72 (a) to blocker F-1143,
	// D-232): the WARN of a transient pull failure follows the rule of P-114
	// and P-150 per consumer.
	pullErrors := pullErrorLimiter{interval: natsx.PullErrorInterval, now: time.Now}
	for ctx.Err() == nil {
		if !r.agent.CanFetch() {
			select {
			case <-ctx.Done():
				return
			case <-time.After(20 * time.Millisecond):
				continue
			}
		}
		deliveries, err := source.Receive(ctx, 32)
		if err == nil && len(deliveries) > 0 {
			pullErrors.reset()
		}
		// PRIM-13 (F-1139): the deliveries a fetch returned together with an
		// error each hold a slot; they start (or, after Stop began, are
		// negatively acknowledged) exactly as an error-free batch before the
		// error is handled, so no slot is lost.
		if err == nil || len(deliveries) > 0 {
			if !r.startBatch(ctx, deliveries, handle, target, operation) {
				return
			}
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			// IF-22 (F-1135): a deleted consumer or stream is a terminal
			// failure of this consume loop, not a transient pull error. A pull
			// outstanding at the deletion ends with "409 Consumer Deleted";
			// without one, every later pull is answered "503 No Responders",
			// so the consumer's absence is confirmed first (F-1129). The role
			// reports it on its failure channel and the process stops with
			// `stopped on error` through the normal stop drain.
			err = natsx.ConfirmConsumerGone(ctx, source.consumer, err)
			if natsx.ConsumerGone(err) {
				select {
				case r.errors <- fmt.Errorf("effector consumer %s ended: %w", source.name, err):
				default:
				}
				return
			}
			if pullErrors.log(err.Error()) {
				r.logger.Warn("effector consumer pull failed", "consumer", source.name, "error", err.Error())
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
	}
}

// startBatch starts one attempt per fetched delivery. When the fetch stopped
// while the batch was in flight, every delivery is negatively acknowledged
// instead and startBatch returns false, which ends the consume loop.
func (r *effectorRole) startBatch(ctx context.Context, deliveries []effector.Delivery, handle deliveryHandler, target, operation string) bool {
	effectorBatchHook(ctx, effectorBatchReceived, len(deliveries))
	// The batch is counted before the stop check: Stop waits for this
	// loop (fetchGroup) before it waits for attemptGroup, so every Add
	// happens before that Wait (F-1096).
	r.attemptGroup.Add(len(deliveries))
	if ctx.Err() != nil {
		// The fetch stopped while this batch was in flight: no attempt
		// starts after Stop began; each delivery is negatively
		// acknowledged at once for another instance (EFC-16, F-1070).
		for _, delivery := range deliveries {
			if err := delivery.Nak(r.attemptContext(), 0); err != nil {
				r.logger.Warn("effector settlement failed", "error", err.Error())
			}
			r.attemptGroup.Done()
		}
		return false
	}
	effectorBatchHook(ctx, effectorBatchAccepted, len(deliveries))
	for _, delivery := range deliveries {
		delivery := delivery
		go func() {
			defer r.attemptGroup.Done()
			// The attempt runs on the attempt context, not on the fetch
			// context: stopping the fetch loop does not cancel it (F-1070).
			attemptCtx := r.attemptContext()
			deliveryCtx := attemptCtx
			if traced, ok := delivery.(interface{ TraceContext() bus.TraceContext }); ok {
				// The delivery's W3C trace is restored as an OpenTelemetry
				// context, so effector log records carry trace_id and
				// span_id (OBS-7), also with exporter none (OBS-2).
				deliveryCtx = restoredTraceContext(attemptCtx, traced.TraceContext())
			}
			if operation != "recheck" {
				deliveryCtx = metrics.WithOperation(deliveryCtx, target, operation, time.Now())
			}
			deliveryCtx = contextWithDeliveryHook(deliveryCtx, delivery)
			if err := handle.Handle(deliveryCtx, delivery); err != nil && deliveryCtx.Err() == nil {
				r.logger.Warn("effector settlement failed", "error", err.Error())
			}
		}()
	}
	return true
}

// runPreflight publishes every secret-safe PRIM-20 report through the role
// logger as `preflight check`: WARN for a failed check, INFO for passed and
// not configured (owner answer E-56 to F-672, option a'). Sorting keeps each
// run's set contiguous and deterministic without adding operational failures
// to preflight.
func (r *effectorRole) runPreflight(ctx context.Context) {
	reports := r.implementation.Preflight(ctx)
	checks := make([]string, 0, len(reports))
	for check := range reports {
		checks = append(checks, check)
	}
	sort.Strings(checks)
	for _, check := range checks {
		report := reports[check]
		level := slog.LevelInfo
		if report.State == primitive.CheckFailed {
			level = slog.LevelWarn
		}
		r.logger.Log(ctx, level, "preflight check", "target", r.effectorCfg.Target,
			"check", check, "state", report.State, "reason", report.Reason)
	}
}

func (r *effectorRole) preflightLoop(ctx context.Context) {
	defer r.workerGroup.Done()
	interval := r.effectorCfg.Preflight.Interval
	if interval == 0 {
		interval = 5 * time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.runPreflight(ctx)
			if err := r.agent.UpdateEffector(ctx, registryManifest(r.implementation.Manifest())); err != nil && ctx.Err() == nil {
				r.logger.Warn("effector preflight registration failed", "error", err.Error())
			}
			r.agent.SetRegistrations(r.implementation.Manifest().Target, r.implementation.Manifest().Instance, r.registrationStatuses())
		}
	}
}

// Errors returns the one failure stream built in newEffectorRole: every call
// returns the same channel, so the single connection failure reaches its
// reader (IF-22).
func (r *effectorRole) Errors() <-chan error { return r.failures }

// Stop ends the role in the EFC-16 order: the fetch loops stop first (no new
// delivery is taken), in-flight attempts get up to the largest operation
// attempt_timeout to finish and settle, and only then is the attempt context
// cancelled, so a still running attempt ends as a timeout and is negatively
// acknowledged on its settlement context (F-1070). The consume loops are
// waited for before the attempts are counted, so no loop adds an attempt
// while Stop waits for them (F-1096). When ctx ends before the attempts have
// settled, the attempts are still cancelled and waited for, and the registry
// key is still deleted, each within effectorSettlementGrace on a context that
// ignores the end of ctx; ctx's cause is then returned (EFC-16, F-1119).
func (r *effectorRole) Stop(ctx context.Context) error {
	r.active.Store(false)
	r.stopped.Store(true)
	for _, cancel := range r.workers {
		cancel()
	}
	if r.cancelBackground != nil {
		r.cancelBackground()
	}
	if r.registrations != nil {
		r.registrations.Stop()
	}
	var stopErr error
	loopsDone := waitGroupDone(&r.fetchGroup)
	select {
	case <-loopsDone:
	case <-ctx.Done():
		stopErr = context.Cause(ctx)
	}
	if stopErr == nil {
		attemptsDone := waitGroupDone(&r.attemptGroup)
		grace := time.NewTimer(r.attemptTimeout())
		select {
		case <-attemptsDone:
		case <-grace.C:
		case <-ctx.Done():
			stopErr = context.Cause(ctx)
		}
		grace.Stop()
	}
	if r.cancelAttempts != nil {
		r.cancelAttempts()
	}
	if stopErr == nil {
		select {
		case <-waitGroupsDone(&r.attemptGroup, &r.workerGroup):
		case <-ctx.Done():
			stopErr = context.Cause(ctx)
		}
	}
	closeCtx := ctx
	if stopErr != nil {
		// F-1119: the stop context ended before the attempts settled. The
		// cancelled attempts still get the settlement grace to negatively
		// acknowledge, and the deregistration its own grace, before the
		// process closes its connections.
		settleCtx, cancelSettle := context.WithTimeout(context.WithoutCancel(ctx), effectorSettlementGrace)
		select {
		case <-loopsDone:
			select {
			case <-waitGroupsDone(&r.attemptGroup, &r.workerGroup):
			case <-settleCtx.Done():
			}
		case <-settleCtx.Done():
		}
		cancelSettle()
		var cancelClose context.CancelFunc
		closeCtx, cancelClose = context.WithTimeout(context.WithoutCancel(ctx), effectorSettlementGrace)
		defer cancelClose()
	}
	if err := r.agent.Close(closeCtx); err != nil && stopErr == nil {
		stopErr = err
	}
	return stopErr
}

// effectorSettlementGrace bounds, after the stop context ended, the wait for
// cancelled attempts and the deregistration; it is the processor's settlement
// grace (effector.SettlementGrace), not a new drain value. A test may shorten
// it.
var effectorSettlementGrace = effector.SettlementGrace

// effectorBatchReceived and effectorBatchAccepted name the two points of
// consumeLoop where effectorBatchHook is called: right after a fetch returned
// a batch, and after the batch passed the stop check.
const (
	effectorBatchReceived = "received"
	effectorBatchAccepted = "accepted"
)

// effectorBatchHook is a test seam of consumeLoop; it does nothing in the
// process.
var effectorBatchHook = func(context.Context, string, int) {}

// waitGroupDone closes the returned channel when group's counter is zero.
// The caller must not let anything add to group once this is called.
func waitGroupDone(group *sync.WaitGroup) <-chan struct{} {
	done := make(chan struct{})
	go func() { group.Wait(); close(done) }()
	return done
}

// waitGroupsDone closes the returned channel when every group is at zero.
func waitGroupsDone(groups ...*sync.WaitGroup) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		for _, group := range groups {
			group.Wait()
		}
		close(done)
	}()
	return done
}

// attemptContext is the context of one delivery attempt (F-1070); a role used
// without Start answers the background context.
func (r *effectorRole) attemptContext() context.Context {
	if r.attempts == nil {
		return context.Background()
	}
	return r.attempts
}

// attemptTimeout is the largest limits.attempt_timeout of the target's
// operations: the time Stop gives an in-flight attempt to finish (EFC-16).
func (r *effectorRole) attemptTimeout() time.Duration {
	var longest time.Duration
	if r.implementation == nil {
		return longest
	}
	for _, operation := range r.implementation.Manifest().Ops {
		longest = max(longest, operation.Limits.AttemptTimeout)
	}
	return longest
}

// effectorFirstPullTimeout bounds the wait for an effector consumer to park
// its first pull at start; past it the start fails and the process exits 1
// (owner answer E-49 to F-997). A test may shorten it (F-1077).
var effectorFirstPullTimeout = 5 * time.Second

func waitEffectorFetch(ctx context.Context, consumer jetstream.Consumer) error {
	deadline := time.NewTimer(effectorFirstPullTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		info, err := consumer.Info(ctx)
		if err == nil && info.NumWaiting >= 1 {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-deadline.C:
			return errors.New("effector consumer did not park its first pull")
		case <-ticker.C:
		}
	}
}

func registryManifest(input effector.Manifest) registry.Manifest {
	identity := registry.Identity{}
	if raw, err := json.Marshal(input.Identity); err == nil {
		_ = json.Unmarshal(raw, &identity)
	}
	output := registry.Manifest{
		V: input.V, Target: input.Target, Version: input.Version, Instance: input.Instance,
		StartedAt: input.StartedAt, ReplicasMax: input.ReplicasMax, Identity: identity,
		Gates: input.Gates, Ops: make(map[string]registry.Operation, len(input.Ops)),
	}
	for name, operation := range input.Ops {
		limits := registry.Limits{
			Concurrency: operation.Limits.Concurrency, MaxInFlight: operation.Limits.MaxInFlight,
			AttemptTimeout: registry.NewDuration(operation.Limits.AttemptTimeout), MaxAttempts: operation.Limits.MaxAttempts,
			Backoff: registry.NewDuration(operation.Limits.Backoff), BackoffMax: registry.NewDuration(operation.Limits.BackoffMax),
			DeferMax: operation.Limits.DeferMax, LockMax: operation.Limits.LockMax, RepeatMax: operation.Limits.RepeatMax,
			HoldMax: registry.NewDuration(operation.Limits.HoldMax), RateKeys: append([]string{}, operation.Limits.RateKeys...),
		}
		if operation.Limits.Rate != nil {
			rate := &registry.RatePolicies{PauseGroup: append([]string{}, operation.Limits.Rate.PauseGroup...)}
			for _, policy := range operation.Limits.Rate.Policies {
				rate.Policies = append(rate.Policies, registry.RatePolicy{KeyTemplate: policy.KeyTemplate, Rate: policy.Rate, Burst: policy.Burst, ReserveMax: policy.ReserveMax})
			}
			limits.Rate = rate
		}
		var reconcile *registry.Reconcile
		if operation.Reconcile != nil {
			reconcile = &registry.Reconcile{Grace: registry.NewDuration(operation.Reconcile.Grace)}
		}
		errorsList := []registry.ErrorDeclaration{}
		for _, descriptor := range operation.Errors {
			errorsList = append(errorsList, registry.ErrorDeclaration{Class: string(descriptor.Class), Code: descriptor.Code})
		}
		outputSchema := operation.OutputSchema
		if outputSchema == nil {
			outputSchema = map[string]any{"type": "object"}
		}
		output.Ops[name] = registry.Operation{
			Class: registry.Class(operation.Class), ArgsSchema: jsonRawSchema(operation.ArgsSchema), OutputSchema: jsonRawSchema(outputSchema),
			Outcomes: append([]string{}, operation.Outcomes...), Errors: errorsList, Limits: limits, Reconcile: reconcile,
		}
	}
	return output
}

func jsonRawSchema(value any) json.RawMessage {
	encoded, _ := json.Marshal(value)
	return encoded
}

func cloneIntMap(input map[string]int) map[string]int {
	output := make(map[string]int, len(input))
	for key, value := range input {
		output[key] = value
	}
	return output
}

func cloneStrings(input []string) []string {
	if input == nil {
		return nil
	}
	return append([]string{}, input...)
}

func ensureEffectorConsumer(ctx context.Context, manager jetstream.JetStream, stream string, spec effector.ConsumerSpec, allowUpdate bool) error {
	config := jetstream.ConsumerConfig{
		Durable: spec.Name, FilterSubject: spec.FilterSubject, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: spec.AckWait, MaxDeliver: spec.MaxDeliver, MaxAckPending: spec.MaxAckPending,
		DeliverPolicy: jetstream.DeliverNewPolicy, BackOff: spec.BackOff,
	}
	consumer, err := manager.Consumer(ctx, stream, spec.Name)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		_, err = manager.CreateConsumer(ctx, stream, config)
		return err
	}
	if err != nil {
		return err
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return err
	}
	have := info.Config
	if have.Durable != config.Durable || have.FilterSubject != config.FilterSubject || have.AckPolicy != config.AckPolicy ||
		have.AckWait != config.AckWait || have.MaxDeliver != config.MaxDeliver || have.MaxAckPending != config.MaxAckPending || have.DeliverPolicy != config.DeliverPolicy {
		if !allowUpdate {
			return fmt.Errorf("effector consumer %s settings differ", spec.Name)
		}
		_, err = manager.UpdateConsumer(ctx, stream, config)
		return err
	}
	return nil
}

type jetStreamSource struct {
	consumer jetstream.Consumer
	tokens   chan struct{}
	// canFetch is the fetch gate of the role (REG-5: an effector fetches only
	// while its heartbeat is current); nil fetches whenever a slot is free.
	canFetch func() bool

	// startedMu guards started, the number of handed-out deliveries that are
	// not settled yet, and serializes the aegis_in_flight updates derived
	// from it, so the gauge never counts a slot reserved for a fetch.
	startedMu sync.Mutex
	started   int

	// metrics, name and unit label the deliveries of this consumer (OBS-9,
	// OBS-10, OBS-12); a nil emitter records nothing.
	metrics *metrics.Role
	name    string
	unit    string

	// logger records a delivery whose metadata does not parse; nil discards.
	logger *slog.Logger
}

// instrument attaches the role emitter and exports the concurrency of this
// operation consumer as its in-flight limit.
func (s *jetStreamSource) instrument(role *metrics.Role, consumer, unit string) {
	s.metrics, s.name, s.unit = role, consumer, unit
	role.InFlightLimit(unit, cap(s.tokens))
	s.addStarted(0)
}

func newJetStreamSource(consumer jetstream.Consumer, concurrency int) *jetStreamSource {
	if concurrency < 1 {
		concurrency = 1
	}
	if sourceConsumerHook != nil {
		consumer = sourceConsumerHook(consumer)
	}
	return &jetStreamSource{consumer: consumer, tokens: make(chan struct{}, concurrency)}
}

// Receive fetches at most as many deliveries as this instance has free local
// execution slots (PRIM-13, EFC-5). The slots are reserved before the fetch:
// with every slot busy it fetches nothing and waits until a delivery settles
// (or ctx ends), so no fetched, unstarted delivery waits for a slot while its
// AckWait runs. After the wait it re-checks the fetch gate (REG-5) and
// fetches nothing when the gate is closed.
func (s *jetStreamSource) Receive(ctx context.Context, max int) ([]effector.Delivery, error) {
	if max <= 0 {
		return []effector.Delivery{}, nil
	}
	select {
	case s.tokens <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	reserved := 1
	defer func() {
		// Return the reserved slots no fetched delivery took.
		for ; reserved > 0; reserved-- {
			<-s.tokens
		}
	}()
	if s.canFetch != nil && !s.canFetch() {
		return []effector.Delivery{}, nil
	}
	// An idle source fetches a batch up to its free slots; a busy one fetches
	// one delivery for the slot it reserved.
	if len(s.tokens) == 1 {
		max = min(max, cap(s.tokens))
	} else {
		max = 1
	}
fill:
	for reserved < max {
		select {
		case s.tokens <- struct{}{}:
			reserved++
		default:
			break fill
		}
	}
	batch, err := s.consumer.Fetch(reserved, jetstream.FetchMaxWait(100*time.Millisecond))
	if err != nil {
		return nil, err
	}
	out := make([]effector.Delivery, 0, reserved)
	for message := range batch.Messages() {
		delivery, err := newJetStreamDelivery(message, s.tokens)
		if err != nil {
			// P-153 (owner answer E-72 (a') to blocker F-1146, D-233): a
			// delivery whose metadata does not parse is logged and its
			// termination is tried; it takes no slot, is not a pull failure,
			// and the rest of the batch is handled.
			s.discardUnreadable(message)
			continue
		}
		// The delivery takes one reserved slot and releases it at settlement.
		reserved--
		s.addStarted(1)
		delivery.source = s
		delivery.published = metadataTimestamp(message)
		s.metrics.QueueWait(s.name, delivery.delivered, delivery.published, time.Now())
		out = append(out, delivery)
	}
	if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) {
		return out, err
	}
	return out, nil
}

// addStarted changes the number of started deliveries and exports it as
// aegis_in_flight under one lock, so concurrent updates land in order.
func (s *jetStreamSource) addStarted(delta int) {
	s.startedMu.Lock()
	defer s.startedMu.Unlock()
	s.started += delta
	s.metrics.InFlight(s.unit, s.started)
}

// discardUnreadable tries to terminate a delivery whose JetStream metadata
// does not parse and logs ERROR `consumer message without metadata` (P-153).
// Such a delivery has no JetStream acknowledgement subject, so the Term may
// not reach the server: the delivery may come back after AckWait, up to
// MaxDeliver, and is logged on every delivery.
func (s *jetStreamSource) discardUnreadable(message jetstream.Msg) {
	err := message.Term()
	if err == nil && s.metrics != nil {
		s.metrics.Consumed(s.name, "term")
	}
	if s.logger != nil {
		s.logger.Error("consumer message without metadata", "consumer", s.name, "subject", message.Subject())
	}
}

func (s *jetStreamSource) Close() error { return nil }

type jetStreamDelivery struct {
	message   jetstream.Msg
	seq       uint64
	delivered uint64
	tokens    chan struct{}
	once      sync.Once
	source    *jetStreamSource
	published time.Time
}

func metadataTimestamp(message jetstream.Msg) time.Time {
	if metadata, err := message.Metadata(); err == nil && metadata != nil {
		return metadata.Timestamp
	}
	return time.Time{}
}

// settled records one settlement; a final one also records the hook age.
func (d *jetStreamDelivery) settled(outcome string, err error) {
	if err != nil || d.source == nil || d.source.metrics == nil {
		return
	}
	d.source.metrics.Consumed(d.source.name, outcome)
	if outcome == "ack" || outcome == "term" {
		d.source.metrics.HookAge(d.source.unit, d.message.Headers().Get(natsx.HookAtHeader), time.Now())
	}
}

func newJetStreamDelivery(message jetstream.Msg, tokens chan struct{}) (*jetStreamDelivery, error) {
	metadata, err := message.Metadata()
	if err != nil {
		return nil, err
	}
	return &jetStreamDelivery{message: message, seq: metadata.Sequence.Stream, delivered: metadata.NumDelivered, tokens: tokens}, nil
}

func (d *jetStreamDelivery) Data() []byte         { return append([]byte(nil), d.message.Data()...) }
func (d *jetStreamDelivery) Seq() uint64          { return d.seq }
func (d *jetStreamDelivery) NumDelivered() uint64 { return d.delivered }
func (d *jetStreamDelivery) InProgress(context.Context) error {
	err := d.message.InProgress()
	d.settled("in_progress", err)
	return err
}

// HookAt returns the carried hook acceptance time of the command (OBS-9).
func (d *jetStreamDelivery) HookAt() string { return d.message.Headers().Get(natsx.HookAtHeader) }

// HookSource returns the carried hook source of the command (D-24).
func (d *jetStreamDelivery) HookSource() string {
	return d.message.Headers().Get(natsx.HookSourceHeader)
}

func (d *jetStreamDelivery) TraceContext() bus.TraceContext {
	return bus.TraceContext{
		Traceparent: d.message.Headers().Get("traceparent"),
		Tracestate:  d.message.Headers().Get("tracestate"),
	}
}
func (d *jetStreamDelivery) Ack(context.Context) error {
	err := d.message.Ack()
	d.release()
	d.settled("ack", err)
	return err
}
func (d *jetStreamDelivery) Term(context.Context) error {
	err := d.message.Term()
	d.release()
	d.settled("term", err)
	return err
}
func (d *jetStreamDelivery) Nak(_ context.Context, delay time.Duration) error {
	var err error
	if delay > 0 {
		err = d.message.NakWithDelay(delay)
	} else {
		err = d.message.Nak()
	}
	d.release()
	d.settled("nak", err)
	return err
}
func (d *jetStreamDelivery) release() {
	d.once.Do(func() {
		<-d.tokens
		if d.source != nil {
			d.source.addStarted(-1)
		}
	})
}

type objectBlobStore struct{ store jetstream.ObjectStore }

func (s objectBlobStore) Get(ctx context.Context, _, name string) (primitive.BlobObject, error) {
	data, err := s.store.GetBytes(ctx, name)
	if err != nil {
		return primitive.BlobObject{}, primitive.ErrObjectNotFound
	}
	info, err := s.store.GetInfo(ctx, name)
	if err != nil {
		return primitive.BlobObject{}, err
	}
	return primitive.BlobObject{Ref: primitive.MakeBlobRef(info.Bucket, name, info.Metadata["content_type"], data), Data: data}, nil
}

func (s objectBlobStore) Put(ctx context.Context, _, name, contentType string, data []byte) (primitive.BlobRef, error) {
	_, err := s.store.Put(ctx, jetstream.ObjectMeta{Name: name, Metadata: map[string]string{"content_type": contentType}}, bytes.NewReader(data))
	if err != nil {
		return primitive.BlobRef{}, err
	}
	return primitive.MakeBlobRef(primitive.BlobBucket, name, contentType, data), nil
}

var _ effector.DeliverySource = (*jetStreamSource)(nil)
var _ effector.Delivery = (*jetStreamDelivery)(nil)
var _ primitive.BlobStore = objectBlobStore{}

// sourceConsumerHook, when a test sets it, wraps the JetStream consumer of
// every delivery source, so a test can make a fetch end with an error; nil in
// production.
var sourceConsumerHook func(jetstream.Consumer) jetstream.Consumer
