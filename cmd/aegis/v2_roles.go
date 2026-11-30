package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/dryrun"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/ingress"
	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
)

const buildVersion = "2.0.0"

// v2RoleTelemetry builds one role's tracing runtime from its validated
// Options. Production always uses telemetry.New; composition tests replace it
// with telemetry.NewWithExporter over an in-memory exporter so the spans of the
// real role composition can be asserted.
var v2RoleTelemetry = telemetry.New

func runV2Roles(ctx context.Context, cfg config.V2Config, roles []config.Role, logger *slog.Logger) error {
	logger = slog.New(telemetry.NewContextHandler(logger.Handler()))
	instance, err := registry.NewInstanceID()
	if err != nil {
		return err
	}
	builds := make([]metrics.Build, 0, len(roles))
	for _, role := range roles {
		kind := "effector"
		if role == config.RoleIngress || role == config.RoleHost {
			kind = string(role)
		}
		builds = append(builds, metrics.Build{Kind: kind, Version: buildVersion})
	}
	metricRegistry, err := metrics.New(metrics.Options{Builds: builds})
	if err != nil {
		return err
	}
	obs := roleObservability{registry: metricRegistry, info: &infoProvider{}}
	var (
		services      []roleService
		closers       []func()
		registryView  http.Handler
		ingressServer roleHTTPServer
		hookListen    string
		drain         time.Duration
		httpGrace     time.Duration
	)
	composed := false
	defer func() {
		if !composed {
			for i := len(closers) - 1; i >= 0; i-- {
				closers[i]()
			}
		}
	}()
	for _, role := range roles {
		telemetryKind := "effector"
		if role == config.RoleIngress || role == config.RoleHost {
			telemetryKind = string(role)
		}
		trace, err := v2RoleTelemetry(ctx, telemetry.Options{
			Config: telemetry.Config(cfg.Telemetry), Kind: telemetryKind, InstanceID: instance,
			Version: buildVersion, Drops: metricRegistry,
		})
		if err != nil {
			return err
		}
		closers = append(closers, func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = trace.Shutdown(shutdownCtx)
		})
		switch {
		case role == config.RoleIngress:
			service, server, listen, serviceDrain, closeFns, err := buildV2Ingress(ctx, cfg, instance, logger, obs, trace)
			if err != nil {
				return err
			}
			services = append(services, service)
			ingressServer, hookListen, drain = server, listen, serviceDrain
			httpGrace = server.PublishTimeout()
			closers = append(closers, closeFns...)
		case role == config.RoleHost:
			service, registryHandler, closeFns, err := buildV2Host(ctx, cfg, instance, logger, obs, trace)
			if err != nil {
				return err
			}
			services = append(services, service)
			registryView = registryHandler
			closers = append(closers, closeFns...)
			if cfg.Host.Drain > drain {
				drain = cfg.Host.Drain
			}
		case role == config.EffectorRole("dryrun"):
			service, closeFns, err := buildV2Dryrun(ctx, cfg, logger, obs, trace)
			if err != nil {
				return err
			}
			services = append(services, service)
			closers = append(closers, closeFns...)
		default:
			service, closeFns, err := buildV2Effector(ctx, cfg, role, instance, logger, obs, trace)
			if err != nil {
				return err
			}
			services = append(services, service)
			closers = append(closers, closeFns...)
		}
	}
	var process *roleProcess
	admin, err := buildV2Admin(metricRegistry, func() bool { return process.Ready() }, func() bool { return process.Live() }, registryView)
	if err != nil {
		return err
	}
	infoCache, err := metrics.NewInfoCache(metricRegistry, obs.info.snapshot, 0)
	if err != nil {
		return err
	}
	cacheCtx, stopCache := context.WithCancel(ctx)
	cacheDone := make(chan struct{})
	go func() {
		defer close(cacheDone)
		infoCache.Run(cacheCtx)
	}()
	// Closers run in reverse order: the cache stops before the role connections
	// close, so that no refresh races a closed connection.
	closers = append(closers, func() { stopCache(); <-cacheDone })
	process = newRoleProcess(roleProcessOptions{
		AdminListen: cfg.AdminListen, HookListen: hookListen, Admin: admin, Ingress: ingressServer,
		Roles: services, Closers: closers, Drain: drain, HTTPGrace: httpGrace, Logger: logger,
	})
	composed = true
	return process.Run(ctx)
}

// buildV2Admin builds the one admin router of a role process (IF-19, OBS-8):
// exact-path GET /readyz, /livez and /metrics over the process metric
// registry, and GET /v1/registry only when registryHandler is set (a host
// role is composed). No hook route is ever registered on it.
func buildV2Admin(registry *metrics.Registry, ready, live func() bool, registryHandler http.Handler) (http.Handler, error) {
	return metrics.NewAdminHandler(metrics.AdminOptions{
		Registry: registry, Ready: ready, Live: live, RegistryHandler: registryHandler,
	})
}

type basicRole struct {
	conn    *natsx.Conn
	started atomic.Bool
	active  atomic.Bool
	stopped atomic.Bool
	readyFn func() bool
	stop    func()
}

func (r *basicRole) Start(context.Context) error {
	if r.conn == nil {
		return errors.New("role connection is not configured")
	}
	r.started.Store(true)
	return nil
}
func (r *basicRole) Activate() error {
	if !r.started.Load() || r.stopped.Load() {
		return errors.New("role cannot activate before startup")
	}
	r.active.Store(true)
	return nil
}
func (r *basicRole) Ready() bool {
	if !r.active.Load() || r.stopped.Load() {
		return false
	}
	if r.readyFn != nil {
		return r.readyFn()
	}
	return true
}
func (r *basicRole) Live() bool           { return r.started.Load() && !r.stopped.Load() }
func (r *basicRole) Errors() <-chan error { return r.conn.Failed() }
func (r *basicRole) Stop(context.Context) error {
	r.active.Store(false)
	r.stopped.Store(true)
	if r.stop != nil {
		r.stop()
	}
	return nil
}

func buildV2Ingress(ctx context.Context, cfg config.V2Config, instance string, logger *slog.Logger, obs roleObservability, trace *telemetry.Telemetry) (roleService, roleHTTPServer, string, time.Duration, []func(), error) {
	stageConsumer, err := ingressStageConsumer(cfg.Ingress.SubjectPrefix)
	if err != nil {
		return nil, nil, "", 0, nil, err
	}
	conn, err := natsx.OpenRole(ctx, natsx.Config{
		URL: cfg.NATS.URL, User: cfg.NATS.User, Password: cfg.NATS.Password, Stream: cfg.NATS.Stream,
		Replicas: cfg.NATS.Replicas, DuplicateWindow: cfg.NATS.DuplicateWindow, MemberTTL: cfg.NATS.MemberTTL,
		IngressDedupWindow: cfg.Ingress.DedupWindow, StageConsumer: stageConsumer, Logger: logger,
		Metrics: obs.role("ingress"),
	}, natsx.RoleIngress)
	if err != nil {
		return nil, nil, "", 0, nil, err
	}
	conn.SetTelemetry(trace)
	server, err := ingress.New(conn.BusV2(), ingress.Options{
		InstanceID: instance, SubjectPrefix: cfg.Ingress.SubjectPrefix, Sources: cfg.Ingress.Sources,
		Drain: cfg.Ingress.Drain,
		// E-26 / F-136: the body limit follows the connected server's live
		// max_payload (ING-7 "Server raised in the rollout"), not the 1 MiB
		// fallback of a caller that does not know it.
		MaxPayload: conn.ServerMaxPayload(),
		Metrics:    obs.role("ingress"),
		Telemetry:  trace,
	}, logger)
	if err != nil {
		conn.Close()
		return nil, nil, "", 0, nil, err
	}
	role := &basicRole{conn: conn, readyFn: func() bool { return server.Ready(context.Background()) }}
	obs.addInfo(infoSource{kind: "ingress", conn: conn, stream: cfg.NATS.Stream})
	return role, server, cfg.Ingress.HTTPListen, cfg.Ingress.Drain, []func(){conn.Close}, nil
}

func buildV2Dryrun(ctx context.Context, cfg config.V2Config, logger *slog.Logger, obs roleObservability, trace *telemetry.Telemetry) (roleService, []func(), error) {
	conn, err := natsx.OpenRole(ctx, natsx.Config{
		URL: cfg.NATS.URL, User: cfg.NATS.User, Password: cfg.NATS.Password, Stream: cfg.NATS.Stream,
		Replicas: cfg.NATS.Replicas, DuplicateWindow: cfg.NATS.DuplicateWindow, MemberTTL: cfg.NATS.MemberTTL, DryRun: true, Logger: logger,
		Metrics: obs.role("effector"),
	}, natsx.RoleEffector)
	if err != nil {
		return nil, nil, err
	}
	conn.SetTelemetry(trace)
	effects, err := conn.Store("shadow_effects")
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	effectorService, err := dryrun.New(effects, busEffectorPublisher{publisher: conn.BusV2(), metrics: obs.role("effector")}, dryrunFixtures(cfg.EffectorFor("dryrun")), logger)
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	consumerCtx, cancel := context.WithCancel(context.Background())
	role := &basicRole{conn: conn, stop: cancel}
	if obs.registry != nil {
		_ = obs.registry.Allow("consumer", "eff-dryrun")
	}
	obs.addInfo(infoSource{kind: "effector", conn: conn, stream: cfg.NATS.Stream, consumers: func() []string { return []string{"eff-dryrun"} }})
	if err := conn.Bus().Consume(consumerCtx, bus.ConsumerSpec{
		Name: "eff-dryrun", Subject: "aegis.shadow.cmd.>", MaxAckPending: 32, Concurrency: 4,
	}, func(ctx context.Context, message bus.Message) error {
		return effectorService.Handle(restoredDeliveryContext(ctx, message), deliveryFromBus(dryrunReplyMessage(message)))
	}); err != nil {
		cancel()
		conn.Close()
		return nil, nil, err
	}
	return role, []func(){cancel, conn.Close}, nil
}

func dryrunFixtures(cfg *config.EffectorConfig) dryrun.Fixtures {
	if cfg == nil || cfg.DryRun == nil {
		return dryrun.Fixtures{}
	}
	return dryrun.Fixtures(cfg.DryRun.Outputs)
}

type dryrunMessage struct {
	bus.Message
	data []byte
}

func (m dryrunMessage) Data() []byte { return append([]byte(nil), m.data...) }

// The host's definitions deliberately retain normal reply_to values. Shadow
// mapping changes the transport subject, so the dry-run boundary applies the
// same mapping to that one envelope field before its strict validator runs.
func dryrunReplyMessage(message bus.Message) bus.Message {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(message.Data(), &fields); err != nil {
		return message
	}
	var replyTo string
	if err := json.Unmarshal(fields["reply_to"], &replyTo); err != nil || !strings.HasPrefix(replyTo, "aegis.res.") {
		return message
	}
	mapper, _ := host.NewSubjectMapper(host.ShadowMode)
	shadowReplyTo, err := mapper.Subject(replyTo)
	if err != nil {
		return message
	}
	fields["reply_to"], _ = json.Marshal(shadowReplyTo)
	data, err := json.Marshal(fields)
	if err != nil {
		return message
	}
	return dryrunMessage{Message: message, data: data}
}

// busEffectorPublisher publishes with the trace of ctx. With an effector
// emitter it also records the final results the effector publishes.
type busEffectorPublisher struct {
	publisher bus.V2
	metrics   *metrics.Role
}

func (p busEffectorPublisher) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	publication := bus.Publication{Subject: subject, MsgID: msgID, Data: data, Trace: bus.TraceFromContext(ctx)}
	// Results, waiting signals and dead letters of a hook path carry the hook
	// acceptance time and source of their command like traceparent (OBS-9,
	// D-24).
	publication.Headers = hookHeadersFromContext(ctx)
	result, err := p.publisher.PublishMessage(ctx, publication)
	if err == nil && !result.Duplicate {
		observeFinalResult(ctx, p.metrics, subject, data)
	}
	return result.Sequence, err
}

// roleObservability carries the process registry and the cached-info sources
// into the role builders (OBS-8 to OBS-12).
type roleObservability struct {
	registry *metrics.Registry
	info     *infoProvider
}

// role returns the emitter of one process kind; it is nil without a registry.
func (o roleObservability) role(kind string) *metrics.Role { return o.registry.Role(kind) }

func (o roleObservability) addInfo(source infoSource) {
	if o.info != nil {
		o.info.add(source)
	}
}

type retryDeliveryError struct{ delay time.Duration }

func (e retryDeliveryError) Error() string { return "delivery retry after " + e.delay.String() }

type busDelivery struct {
	message bus.Message
}

func deliveryFromBus(message bus.Message) effector.Delivery { return busDelivery{message: message} }
func (d busDelivery) Seq() uint64                           { return d.message.Seq() }
func (d busDelivery) NumDelivered() uint64                  { return d.message.NumDelivered() }
func (d busDelivery) InProgress(ctx context.Context) error  { return d.message.InProgress(ctx) }
func (busDelivery) Ack(context.Context) error               { return nil }
func (busDelivery) Term(context.Context) error              { return nil }
func (busDelivery) Nak(_ context.Context, delay time.Duration) error {
	return retryDeliveryError{delay: delay}
}

func (d busDelivery) Data() []byte { return d.message.Data() }

// restoredDeliveryContext carries a consumed message's W3C trace both as the
// bus trace value and as an OpenTelemetry span context, so every log record of
// the handling carries trace_id and span_id (OBS-7), also with exporter none
// (OBS-2). A missing or malformed header leaves a new root trace.
func restoredDeliveryContext(ctx context.Context, message bus.Message) context.Context {
	return restoredTraceContext(ctx, bus.TraceFromMessage(message))
}

// restoredTraceContext restores an already-extracted delivery trace the same
// way restoredDeliveryContext restores a whole message.
func restoredTraceContext(ctx context.Context, traceContext bus.TraceContext) context.Context {
	ctx = telemetry.Restore(ctx, telemetry.Metadata{Traceparent: traceContext.Traceparent, Tracestate: traceContext.Tracestate})
	return bus.ContextWithTrace(ctx, bus.NewTraceContext(traceContext))
}

func schedulerPublisher(publisher bus.V2, mapper host.SubjectMapper) scheduler.Publisher {
	return schedulerPublisherFunc(func(ctx context.Context, publication bus.Publication) (bus.PublishResult, error) {
		subject := publication.Subject
		if mapper.Mode() == host.ShadowMode && !strings.HasPrefix(subject, "aegis.shadow.") {
			var err error
			subject, err = mapper.Subject(subject)
			if err != nil {
				return bus.PublishResult{}, err
			}
		} else if mapper.Mode() == host.NormalMode && strings.HasPrefix(subject, "aegis.shadow.") {
			return bus.PublishResult{}, fmt.Errorf("normal host attempted shadow publication")
		}
		publication.Subject = subject
		return publisher.PublishMessage(ctx, publication)
	})
}

type schedulerPublisherFunc func(context.Context, bus.Publication) (bus.PublishResult, error)

func (f schedulerPublisherFunc) PublishMessage(ctx context.Context, publication bus.Publication) (bus.PublishResult, error) {
	return f(ctx, publication)
}

type timerScheduler struct {
	timers store.Store
	mapper host.SubjectMapper
}

func (s timerScheduler) Arm(ctx context.Context, timer effectrt.Timer) error {
	subject, err := s.mapper.Subject(timer.Subject)
	if err != nil {
		return err
	}
	return scheduler.ArmPending(ctx, s.timers, scheduler.Timer{
		Due: timer.Due, Subject: subject, MsgID: timer.MsgID, Data: timer.Data, Headers: timer.Headers,
	})
}

// Cancel applies a pending timer-cancel item through the scheduler's
// revision-conditioned deletion (SCH-1, F-307): an absent timer, or one deleted
// by a concurrent cancel or firing between the read and the delete, is a no-op,
// so a replayed cancel item never fails the pending flush.
func (s timerScheduler) Cancel(ctx context.Context, timerID string) error {
	return scheduler.CancelPending(ctx, s.timers, timerID)
}

func loadOrderedProcedures(cfg config.V2Config, logger *slog.Logger) (*procedure.Set, error) {
	// PRC-1 / PRC-18 / F-198: the host loader retires every HTTP-triggered file
	// with WARN `procedure retired` naming the file before it compiles anything,
	// so an invalid body of a retired file cannot stop the startup and the file
	// is never loaded into the set.
	return procedure.LoadHost(cfg.Host.ProceduresDir, logger)
}

// ingressStageConsumer names the stage consumer ingress checks for its subject
// prefix through the same host.SubjectMapper the host uses (F-151).
func ingressStageConsumer(subjectPrefix string) (string, error) {
	mode := host.NormalMode
	if subjectPrefix == "aegis.shadow." {
		mode = host.ShadowMode
	}
	mapper, err := host.NewSubjectMapper(mode)
	if err != nil {
		return "", err
	}
	return mapper.IngestConsumer(), nil
}
