package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/ingest"
	"github.com/askripe/aegis/internal/modules/command"
	"github.com/askripe/aegis/internal/outbox"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/runner"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
)

type bridgeBackendProvider interface {
	BridgeBackend() scheduler.BridgeBackend
}

type advisorySourceProvider interface {
	AdvisorySource() scheduler.AdvisorySource
}

var v2BridgeFactory = func(_ context.Context, conn any) (scheduler.BridgeBackend, scheduler.AdvisorySource, error) {
	backendProvider, ok := conn.(bridgeBackendProvider)
	if !ok {
		return nil, nil, errors.New("integration: natsx.Conn does not expose the advisory bridge backend")
	}
	sourceProvider, ok := conn.(advisorySourceProvider)
	if !ok {
		return nil, nil, errors.New("integration: natsx.Conn does not expose the advisory subscription source")
	}
	return backendProvider.BridgeBackend(), sourceProvider.AdvisorySource(), nil
}

func buildV2Host(ctx context.Context, cfg config.V2Config, instance string, logger *slog.Logger, obs roleObservability, trace *telemetry.Telemetry) (service roleService, registryHandler http.Handler, closers []func(), returnErr error) {
	// ENR-23 / EFC-15: link the enrich settings checks and registration builder
	// before the definitions load.
	registerEnrichDomainLinks(cfg)
	ordered, err := loadOrderedProcedures(cfg, logger)
	if err != nil {
		return nil, nil, nil, err
	}
	loaded, err := loadV2Definitions(cfg)
	if err != nil {
		return nil, nil, nil, err
	}
	mapper, err := host.NewSubjectMapper(cfg.Host.Mode)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := host.ValidateDefinitions(loaded, mapper); err != nil {
		return nil, nil, nil, err
	}
	hostMetrics := obs.role("host")
	allowHostLabels(obs.registry, loaded, mapper)
	conn, err := openV2HostMetered(ctx, cfg, false, hostMetrics, logger)
	if err != nil {
		return nil, nil, nil, err
	}
	conn.SetTelemetry(trace)
	var productionClosers []func()
	// EFC-15 in shadow mode: the registration is written to and the effector
	// reports are read from the production buckets, where the live effectors
	// are; the shadow buckets hold no effector heartbeats.
	var registrationCatalog, registrationRegistry store.Store
	defer func() {
		if returnErr != nil {
			for _, closeProduction := range productionClosers {
				closeProduction()
			}
			conn.Close()
		}
	}()
	if cfg.Host.Mode == host.ShadowMode {
		productionCfg := cfg
		hostCfg := *cfg.Host
		hostCfg.Mode = host.NormalMode
		productionCfg.Host = &hostCfg
		production, err := openV2Host(ctx, productionCfg, true, logger)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("shadow production registry: %w", err)
		}
		productionRegistry, registryOK := production.Bucket(store.KindRegistry)
		productionCatalog, catalogOK := production.Bucket(store.KindCatalog)
		if !registryOK || !catalogOK {
			production.Close()
			return nil, nil, nil, errors.New("shadow production registry stores are unavailable")
		}
		conn.SetResolutionStores(productionRegistry, productionCatalog)
		registrationCatalog, registrationRegistry = productionCatalog, productionRegistry
		productionClosers = append(productionClosers, production.Close)
	}
	manager, err := v2ConsumerManagerFactory(ctx, conn)
	if err != nil {
		return nil, nil, nil, err
	}
	backend, source, err := v2BridgeFactory(ctx, conn)
	if err != nil {
		return nil, nil, nil, err
	}
	halts := effectrt.NewHaltSet()
	startedAt := time.Now().UTC()
	facade, err := host.NewRegistryFacade(conn, registry.Config{
		Heartbeat: cfg.Registry.Heartbeat, TTL: cfg.Registry.TTL, LoadGrace: cfg.Host.RegistryLoadGrace,
		Clock: connectionClock{conn: conn}, Logger: logger,
	}, instance, buildVersion, startedAt, halts, host.RegistryTypes(loaded))
	if err != nil {
		return nil, nil, nil, err
	}
	// AGG-1: reject only aggregate families whose sink is absent from the
	// durable registry. The runtime must use this registry-backed settings load,
	// not the earlier offline administrative load.
	loaded, err = loadV2DefinitionsWithOperations(cfg, facade.OperationRegistered(ctx))
	if err != nil {
		return nil, nil, nil, err
	}
	facade.ReplaceTypes(host.RegistryTypes(loaded))
	timers, err := conn.Store(store.KindTimers)
	if err != nil {
		return nil, nil, nil, err
	}
	locks, err := conn.Store(store.KindLocks)
	if err != nil {
		return nil, nil, nil, err
	}
	effects, err := conn.Store(store.KindEffects)
	if err != nil {
		return nil, nil, nil, err
	}
	outboxStore, err := conn.Store(store.KindOutbox)
	if err != nil {
		return nil, nil, nil, err
	}
	registryStore, err := conn.Store(store.KindRegistry)
	if err != nil {
		return nil, nil, nil, err
	}
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		return nil, nil, nil, err
	}
	// E-27 / F-254 code gap: the binary reads the YouTrack effector's
	// manifest identity and feeds it into the CMD-3 fallback — an empty
	// self.youtrack_login of the shipped settings takes the login from
	// manifest.youtrack instead of staying empty outside tests.
	applyYouTrackLoginFallback(ctx, catalog, loaded)
	proc, err := conn.Store(store.KindProc)
	if err != nil {
		return nil, nil, nil, err
	}
	publisher := schedulerPublisher(conn.BusV2(), mapper)
	bridge, err := scheduler.NewBridge(scheduler.BridgeConfig{
		Effects: effects, Publisher: publisher, Backend: backend, Source: source,
		Stream: cfg.NATS.Stream, Logger: logger,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	oneShot, err := scheduler.New(scheduler.Config{
		Timers: timers, Locks: locks, Publisher: publisher, Holder: instance,
		ServerNow: conn.ServerTime, Logger: logger,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	cron, err := scheduler.NewCron(scheduler.CronConfig{
		Timers: timers, Catalog: catalog, Registry: registryStore, Publisher: publisher,
		Lease: oneShot.Lease(), Logger: logger,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	sweeper, err := outbox.NewSweeper(outbox.SweeperConfig{
		Outbox: outboxStore, Data: conn.Data(), Locks: locks, Publisher: publisher,
		Holder: instance, OrphanAfter: cfg.Host.OutboxOrphanAfter, ServerNow: conn.ServerTime, Logger: logger,
		Pending: hostMetrics.OutboxPending,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	schedules := v2Schedules(loaded.Definitions)
	var bridgeComponent host.Component = newAsyncComponent("advisory bridge", nil, bridge.Run)
	schedulerComponent := newAsyncComponent("scheduler", func(ctx context.Context) error {
		if err := cron.Ensure(ctx, schedules); err != nil {
			return err
		}
		_, err := oneShot.Acquire(ctx)
		return err
	}, func(ctx context.Context) error { return runSchedulerAndCron(ctx, oneShot, cron) })
	sweepComponent := newAsyncComponent("outbox sweep", func(ctx context.Context) error {
		_, err := sweeper.Acquire(ctx)
		return err
	}, sweeper.Run)
	subjectPrefix := "aegis."
	if mapper.Mode() == host.ShadowMode {
		subjectPrefix = "aegis.shadow."
	}
	stage, err := ingest.New(conn.Records(), conn.BusV2(), ingest.Options{
		SubjectPrefix: subjectPrefix, ConsumerName: mapper.IngestConsumer(), Concurrency: 4,
		Telemetry: trace,
	}, logger)
	if err != nil {
		return nil, nil, nil, err
	}
	runtimeSet, err := host.BuildRuntime(loaded, host.RuntimeEnvironment{
		ProceduresDir: cfg.Host.ProceduresDir, Proc: proc, Data: conn.Data(), Catalog: catalog,
		Bus: conn.BusV2(), Scheduler: timerScheduler{timers: timers, mapper: mapper}, Registry: facade.RuntimeView(),
		Halts: halts, Mapper: mapper, Clock: conn.ServerTime, Logger: logger,
		Metrics:  hostRuntimeMetrics{Role: hostMetrics},
		Instance: instance,
		// Telemetry is this host role's tracing runtime; the effect runtime
		// parents proc.transition spans on the message trace through it.
		Telemetry: trace,
		// A running host has passed the STR-8 per-message TTL startup check of its
		// data bucket (IF-14), which is the storage capability compaction needs.
		Compact: true,
		// The membership TTL of member.* writes (STR-8) as configured through
		// nats.member_ttl; natsx applies the actual per-key TTL, this documents
		// the policy to the effect runtime.
		MemberTTL: cfg.NATS.MemberTTL,
		// runtime.group.step_wait and runtime.group.halt_after (EFR-28,
		// EFR-29, owner Q-2951); zero values select the runtime defaults.
		Group: effectrt.GroupOptions{StepWait: cfg.Host.GroupStepWait, HaltAfter: cfg.Host.GroupHaltAfter},
	})
	if err != nil {
		return nil, nil, nil, err
	}
	driver := host.NewEffectConsumerDriver(manager, cfg.NATS.Stream, conn.Bus(), runtimeSet.Consumers, logger)
	// REG-5 / F-272: gate process fetching on the registry heartbeat.
	driver.SetCanFetch(facade.CanFetch)
	pending, err := newPendingFlush(conn, cfg.Host.OutboxOrphanAfter, logger)
	if err != nil {
		return nil, nil, nil, err
	}
	coreService, err := newCoreTargetService(conn, instance, startedAt, logger)
	if err != nil {
		return nil, nil, nil, err
	}
	coreService.metrics = hostMetrics
	for _, manifest := range coreService.manifests {
		allowEffectorLabels(obs.registry, manifest)
	}
	coreComponent := newAsyncComponent("core targets", func(ctx context.Context) error {
		return coreService.Start(ctx, cfg.NATS.Stream)
	}, coreService.Wait)
	bridgeComponent = newComponentSequence("advisory bridge and core targets", bridgeComponent, coreComponent)
	orderedRunner := runner.NewHost(ordered, runner.Deps{
		Records: conn.Records(), Data: conn.Data(), Bus: conn.Bus(),
		YouTrack: newOrderedYouTrackAdapter(conn, instance),
		Outbox:   runner.NewStoreOutbox(outboxStore, conn.Bus(), logger), Logger: logger,
		Now: conn.ServerTime,
	})
	orderedConsumers := make([]host.Consumer, 0, len(procedure.ConsumerOrder(ordered)))
	for _, orderedProcedure := range procedure.ConsumerOrder(ordered) {
		orderedConsumers = append(orderedConsumers, host.Consumer{
			Spec: host.ConsumerSpec{Name: orderedProcedure.Name, Subjects: []string{orderedProcedure.Subject}, Concurrency: 1, MaxAckPending: 1},
			Handler: func(ctx context.Context, message bus.Message) error {
				return orderedRunner.BusHandler(orderedProcedure)(withOrderedInvocation(ctx, orderedProcedure, message), message)
			},
		})
	}
	if registrationCatalog == nil {
		registrationCatalog = catalog
	}
	if registrationRegistry == nil {
		registrationRegistry = registryStore
	}
	stageConsumer := stage.Consumer()
	service, err = host.NewService(host.Options{
		Instance: instance, Host: *cfg.Host, Registry: facade, Driver: driver, Publisher: conn.BusV2(),
		Types:  runtimeSet.Types,
		Ingest: &stageConsumer,
		Bridge: bridgeComponent, Scheduler: schedulerComponent, Sweep: sweepComponent,
		Pending: []host.PendingFlusher{pending}, Procedures: orderedConsumers,
		// F-1069: the core targets fetch outside the driver; the host stops
		// their fetching with its own consumers and drains their handlers.
		Fetchers: []host.Fetcher{coreService},
		Failures: mergeFailures(conn.Failed(), driver.Failures()), Logger: logger,
		Metrics: hostMetrics,
		// EFR-2: the connected server's version gates process consumer creation.
		ServerVersion: conn.ServerVersion,
		// EFC-15 hand-over: the loader-built registrations of every declaring
		// type are written at start and gated on the effector reports.
		Registrations:        host.RegistrationsOf(loaded),
		RegistrationCatalog:  registrationCatalog,
		RegistrationRegistry: registrationRegistry,
		RegistrationVersion:  buildVersion,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	hostConsumers := []string{mapper.IngestConsumer()}
	hostConsumers = append(hostConsumers, coreService.consumerNames()...)
	for name := range runtimeSet.Consumers {
		hostConsumers = append(hostConsumers, mapper.ProcessConsumer(name))
	}
	for _, orderedProcedure := range procedure.ConsumerOrder(ordered) {
		hostConsumers = append(hostConsumers, orderedProcedure.Name)
	}
	processTypes := make([]string, 0, len(runtimeSet.Consumers))
	for name := range runtimeSet.Consumers {
		processTypes = append(processTypes, name)
	}
	obs.addInfo(infoSource{kind: "host", conn: conn, stream: cfg.NATS.Stream, consumers: func() []string { return hostConsumers },
		proc: proc, types: func() []string { return processTypes }})
	closers = append(productionClosers, conn.Close, driver.Close)
	return service, facade.RegistryHandler(), closers, nil
}

// v2Schedules derives the recurring scheduler declarations of the loaded
// definitions. A schedule named "cron" whose definition carries a loaded
// settings map with a "cron" member follows the setting instead of the
// definition literal, so the operator's settings change reaches the scheduler
// (RCN-1: the reconcile_gate schedule is <reconcile.cron>, not the literal).
// The reconcile domain validator has already validated the expression.
// reconcileGateType is the process type whose recurring schedule carries the
// RCN-1 placeholder <reconcile.cron>.
const reconcileGateType = "reconcile_gate"

func v2Schedules(definitions effectrt.Catalog) []scheduler.Schedule {
	schedules := make([]scheduler.Schedule, 0)
	for name, definition := range definitions {
		for _, schedule := range definition.Schedules {
			cron := schedule.Cron
			// RCN-1: only reconcile_gate's schedule "cron" reads the reconcile.cron
			// setting; every other schedule keeps its definition literal (F-152).
			if name == reconcileGateType && schedule.Name == "cron" {
				if settingsCron, ok := settingsCronExpression(definition.Settings); ok {
					cron = settingsCron
				}
			}
			revision := definition.DefinitionRev
			if len(revision) > 16 {
				revision = revision[:16]
			}
			schedules = append(schedules, scheduler.Schedule{Type: name, Name: schedule.Name, Cron: cron, Key: schedule.Key, DefRev: revision})
		}
	}
	return schedules
}

// settingsCronExpression reads the cron member of a normalized loaded
// settings document.
func settingsCronExpression(settings any) (string, bool) {
	members, ok := settings.(map[string]any)
	if !ok {
		return "", false
	}
	value, ok := members["cron"].(string)
	if !ok || value == "" {
		return "", false
	}
	return value, true
}

func runSchedulerAndCron(ctx context.Context, oneShot *scheduler.Scheduler, cron *scheduler.Cron) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errorsCh := make(chan error, 2)
	go func() { errorsCh <- oneShot.Run(runCtx) }()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-runCtx.Done():
			return nil
		case err := <-errorsCh:
			return err
		case <-ticker.C:
			if err := cron.ScanOnce(runCtx); err != nil && !errors.Is(err, scheduler.ErrLeaseLost) {
				return err
			}
		}
	}
}

func mergeFailures(channels ...<-chan error) <-chan error {
	out := make(chan error, len(channels))
	for _, channel := range channels {
		if channel == nil {
			continue
		}
		go func() {
			if err, ok := <-channel; ok && err != nil {
				out <- err
			}
		}()
	}
	return out
}

// applyYouTrackLoginFallback implements the CMD-3 fallback of E-27 / F-254 in
// the binary: it reads the YouTrack effector's manifest identity
// (manifest.youtrack, identity.youtrack_login) from the catalog and, when the
// loaded commands settings carry an empty self.youtrack_login, fills it in
// before the runtime starts. The settings stay immutable afterwards (EFR-3);
// later loads take the same fallback through the registered settings
// validator.
func applyYouTrackLoginFallback(ctx context.Context, catalog store.Store, loaded *effectrt.LoadResult) {
	if catalog == nil || loaded == nil {
		return
	}
	entry, err := catalog.Get(ctx, "manifest.youtrack")
	if err != nil || len(entry.Value) == 0 {
		return
	}
	var manifest struct {
		Identity map[string]string `json:"identity"`
	}
	if err := json.Unmarshal(entry.Value, &manifest); err != nil {
		return
	}
	login := manifest.Identity["youtrack_login"]
	if login == "" {
		return
	}
	command.SetOwnLoginFallback(login)
	for _, def := range loaded.Definitions {
		if def == nil || def.Settings == nil || def.Name != "command" {
			continue
		}
		command.MaterializeOwnLoginFallback(def.Settings, login)
	}
}
