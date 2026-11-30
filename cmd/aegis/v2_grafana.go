package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
)

type grafanaTarget struct {
	target     string
	service    *primitive.GrafanaService
	query      *primitive.QueryService
	preflight  *primitive.Preflight
	gates      *primitive.GateSet
	limiter    *limiter.Limiter
	operations map[string]effector.OperationManifest
	startedAt  time.Time
	instance   string
	// depth answers queued_ahead of the waiting signals (RLM-9, D-204);
	// nil gives null.
	depth *queueDepthReader
}

func buildGrafanaEffector(conn *natsx.Conn, effectorCfg *config.EffectorConfig, registryCfg *config.RegistryConfig, instance string, logger *slog.Logger, obs roleObservability) (effectorAssembly, error) {
	cfg := effectorCfg.Grafana
	if cfg == nil {
		return effectorAssembly{}, errors.New("effector Grafana configuration is required")
	}
	tokens, err := primitive.NewTokenSource("grafana.token_file", cfg.Token, cfg.TokenFile, logger, primitive.TokenOptions{})
	if err != nil {
		return effectorAssembly{}, err
	}
	httpClient, err := primitive.NewHTTPClient(primitive.HTTPConfig{BaseURL: cfg.BaseURL, Tokens: tokens, GrafanaOnly: true, Observe: upstreamObserver(obs.role("effector"))})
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
	gates := primitive.NewGateSet()
	service := &primitive.GrafanaService{
		HTTP: httpClient, OrgID: cfg.OrgID, RenderScale: cfg.RenderScale,
		Datasources: cloneStringMap(cfg.Datasources), Blobs: objectBlobStore{store: conn.Blobs()}, Gates: gates,
	}
	operations := grafanaOperations(effectorCfg.Target)
	rateManifest := grafanaRateManifest(effectorCfg.Target)
	registryStore, _, err := registry.StoresFromNATS(conn)
	if err != nil {
		return effectorAssembly{}, err
	}
	rateFeed := newRateRegistryFeed(effectorCfg.Target, registryStore, nil, registryTTL(registryCfg), connectionClock{conn: conn}.Now, logger)
	sharedLimiter, err := limiter.New(limiter.Config{
		Instance: instance, Target: effectorCfg.Target, RateStore: rate, EffectsStore: effects,
		Rate: limiterRateManifest(rateManifest), ReplicasMax: 3, Registry: rateFeed,
		Publisher: busEffectorPublisher{publisher: conn.BusV2()}, Logger: logger, Metrics: limiterMetrics(obs.registry),
	})
	if err != nil {
		return effectorAssembly{}, err
	}
	rateFeed.limiter = sharedLimiter
	target := &grafanaTarget{
		target: effectorCfg.Target, service: service, gates: gates, limiter: sharedLimiter,
		operations: operations, startedAt: time.Now().UTC(), instance: instance,
	}
	var registrations *effector.RegistrationManager
	if effectorCfg.Target == "metrics" || effectorCfg.Target == "logs" {
		catalog, err := conn.Store(store.KindCatalog)
		if err != nil {
			return effectorAssembly{}, err
		}
		templates := primitive.NewTemplateRegistry(cfg.Datasources)
		service.ExtraDatasource = templates.ExtraDatasource
		service.ExtraDatasourceFor = templates.ExtraDatasourceFor
		registrations = effector.NewRegistrationManager(effectorCfg.Target, catalog, nil)
		wireTemplateRegistrations(registrations, templates)
		registrations.Log = logger
		target.query = &primitive.QueryService{Grafana: service, Templates: templates}
		alertDatasources := map[string]bool{}
		target.preflight = &primitive.Preflight{
			Target: effectorCfg.Target, Grafana: service, Templates: templates, AlertDatasources: alertDatasources,
			Gates: gates, Interval: effectorCfg.Preflight.Interval, DashboardUID: effectorCfg.Preflight.DashboardUID,
			PanelID: effectorCfg.Preflight.PanelID,
		}
	} else {
		target.query = &primitive.QueryService{Grafana: service}
		alertDatasources := map[string]bool{}
		if effectorCfg.Target == "alerts" {
			for alias := range cfg.Datasources {
				alertDatasources[alias] = true
			}
		}
		target.preflight = &primitive.Preflight{
			Target: effectorCfg.Target, Grafana: service, AlertDatasources: alertDatasources,
			Gates: gates, Interval: effectorCfg.Preflight.Interval, DashboardUID: effectorCfg.Preflight.DashboardUID,
			PanelID: effectorCfg.Preflight.PanelID,
		}
	}
	agent, err := registry.NewAgentFromNATS(conn, registry.Config{
		Heartbeat: registryHeartbeat(registryCfg), TTL: registryTTL(registryCfg), Clock: connectionClock{conn: conn}, Logger: logger,
	})
	if err != nil {
		return effectorAssembly{}, err
	}
	handlers := make(map[string]deliveryHandler, len(operations))
	for name, operation := range operations {
		processor, err := effector.NewProcessor(effectorCfg.Target, name, operation,
			&grafanaOperation{owner: target, name: name}, effects, busEffectorPublisher{publisher: conn.BusV2(), metrics: obs.role("effector")}, logger)
		if err != nil {
			return effectorAssembly{}, err
		}
		processor.SetServerNow(conn.ServerTime)
		processor.SetConcurrencyWaiting(grafanaConcurrencyWaiting(target, name, operation))
		// F-979: the delivery that may have inserted a waiting-signal
		// deduplication entry removes it when it ends.
		processor.SetDeliveryEnd(sharedLimiter.ForgetDelivery)
		handlers[name] = processor
	}
	return effectorAssembly{implementation: target, agent: agent, handlers: handlers, registrations: registrations, rateFeed: rateFeed}, nil
}

// grafanaConcurrencyWaiting derives the RLM-8 concurrency waiting signal of a
// Grafana-family operation (PRIM-13) from a delivery that waited for a free
// local execution slot; the limiter decides eligibility itself.
func grafanaConcurrencyWaiting(target *grafanaTarget, name string, operation effector.OperationManifest) func(context.Context, effector.Command, uint64, time.Duration) {
	return func(ctx context.Context, cmd effector.Command, numDelivered uint64, waited time.Duration) {
		if target.limiter == nil {
			return
		}
		input := grafanaWaitingInput(ctx, target, name, operation, cmd, numDelivered)
		input.SlotWait = waited
		target.limiter.EmitConcurrencyWaiting(ctx, input)
	}
}

// grafanaWaitingInput builds the waiting-signal input of one Grafana-family
// command frame (cmd_id, corr, effect_key, not_after, caller, target, op) and
// the operation's wait_signal_after derivation (RLM-8).
func grafanaWaitingInput(ctx context.Context, target *grafanaTarget, name string, operation effector.OperationManifest, cmd effector.Command, numDelivered uint64) limiter.WaitingInput {
	caller, _ := json.Marshal(cmd.Caller)
	input := limiter.WaitingInput{
		CommandID: cmd.CmdID, Corr: cmd.Corr, Target: target.target, Op: name,
		CallerType: cmd.Caller.Type, Caller: caller, EffectKey: cmd.EffectKey,
		NotAfter: cmd.NotAfter, NumDelivered: numDelivered,
		LimiterKeys: append([]string(nil), operation.Limits.RateKeys...),
	}
	if cmd.Opts != nil {
		threshold := cmd.Opts.WaitSignalAfterMS
		input.WaitSignalAfterMS = &threshold
	} else if operation.Limits.Rate != nil && operation.Limits.Rate.WaitSignalAfterMS != nil {
		threshold := time.Duration(*operation.Limits.Rate.WaitSignalAfterMS) * time.Millisecond
		input.OperationWaitSignalAfter = &threshold
	}
	// RLM-9 queued_ahead from the operation's consumer, read at most 5 s
	// before (owner's answer E-70 to F-1043, P-143); every Grafana-family
	// command is a delivery of the operation's own durable.
	if ahead, at, ok := target.depth.Ahead(ctx, name, true); ok {
		input.QueuedAhead = &ahead
		input.QueuedAt = at
	}
	return input
}

func (t *grafanaTarget) Preflight(ctx context.Context) map[string]primitive.CheckReport {
	return t.preflight.RunOnce(ctx)
}

func (t *grafanaTarget) Manifest() effector.Manifest {
	gates := map[string]string{}
	for name, gate := range t.gates.Snapshot() {
		gates[name] = gate.State
	}
	operations := make(map[string]effector.OperationManifest, len(t.operations))
	for name, operation := range t.operations {
		operations[name] = cloneOperationManifest(operation)
	}
	return effector.Manifest{
		V: 1, Target: t.target, Version: buildVersion, Instance: t.instance, StartedAt: t.startedAt,
		ReplicasMax: 3, Identity: nil, Gates: gates, Ops: operations,
	}
}

func cloneOperationManifest(input effector.OperationManifest) effector.OperationManifest {
	encoded, _ := json.Marshal(input)
	var output effector.OperationManifest
	_ = json.Unmarshal(encoded, &output)
	output.Limits.AttemptTimeout = input.Limits.AttemptTimeout
	output.Limits.Backoff = input.Limits.Backoff
	output.Limits.BackoffMax = input.Limits.BackoffMax
	output.Limits.HoldMax = input.Limits.HoldMax
	if input.Reconcile != nil {
		output.Reconcile = &effector.ReconcileSpec{Grace: input.Reconcile.Grace}
	}
	return output
}

type grafanaOperation struct {
	owner *grafanaTarget
	name  string
}

func (o *grafanaOperation) Execute(ctx context.Context, request effector.Request) effector.AttemptResult {
	operation := o.owner.operations[o.name]
	if failure := o.acquire(ctx, request, operation); failure != nil {
		return effector.AttemptResult{Failure: failure}
	}
	output, failure := o.execute(primitive.WithHTTPRetryAcquirer(ctx, func(ctx context.Context) bool {
		if o.owner.limiter == nil || len(operation.Limits.RateKeys) == 0 {
			return true
		}
		acquire, _ := o.limiterRequest(ctx, request, operation, 1)
		result, err := o.owner.limiter.Acquire(ctx, acquire)
		return err == nil && result.Grant != nil
	}), request)
	if failure != nil {
		converted := convertPrimitiveError(failure)
		if failure.Code == primitive.CodeRateLimited || (failure.Code == primitive.CodeHTTP5xx && failure.RetryAfter > 0) {
			status := http.StatusTooManyRequests
			if failure.Code == primitive.CodeHTTP5xx {
				status = http.StatusServiceUnavailable
			}
			retryAfter := ""
			if failure.RetryAfter > 0 {
				retryAfter = strconv.FormatFloat(failure.RetryAfter.Seconds(), 'f', -1, 64)
			}
			waiting := grafanaWaitingInput(ctx, o.owner, o.name, operation, request.Command, uint64(max(request.Attempt, 1)))
			_ = o.owner.limiter.RaisePause(ctx, limiter.PauseRequest{
				UsedKeys: operation.Limits.RateKeys, StatusCode: status, RetryAfter: retryAfter,
				Backoff: operation.Limits.Backoff, Waiting: &waiting,
			})
		}
		return effector.AttemptResult{Failure: converted}
	}
	return effector.AttemptResult{Output: output}
}

func (o *grafanaOperation) limiterRequest(ctx context.Context, request effector.Request, operation effector.OperationManifest, tokens int) (limiter.AcquireRequest, *limiter.WaitingInput) {
	keys := make([]limiter.KeyRequest, 0, len(operation.Limits.RateKeys))
	for _, key := range operation.Limits.RateKeys {
		keys = append(keys, limiter.KeyRequest{Key: key, N: tokens})
	}
	limits := limiter.OperationLimits{
		HoldMax: operation.Limits.HoldMax, DeferMax: operation.Limits.DeferMax,
		WaitSignalAfter: effector.WaitSignalAfter(request.Command, operation),
		AttemptTimeout:  operation.Limits.AttemptTimeout, CallBound: primitive.CallBudget(o.owner.target, o.name, false),
		MaxAttempts: operation.Limits.MaxAttempts, Backoff: operation.Limits.Backoff, BackoffMax: operation.Limits.BackoffMax,
	}
	waiting := grafanaWaitingInput(ctx, o.owner, o.name, operation, request.Command, uint64(max(request.Attempt, 1)))
	return limiter.AcquireRequest{
		CommandID: request.Command.CmdID, Keys: keys, Limits: limits, NotAfter: request.Command.NotAfter,
		AttemptDeadline: time.Now().Add(operation.Limits.AttemptTimeout), NumDelivered: uint64(max(request.Attempt, 1)),
	}, &waiting
}

func (o *grafanaOperation) acquire(ctx context.Context, request effector.Request, operation effector.OperationManifest) *effector.Error {
	if len(operation.Limits.RateKeys) == 0 {
		return nil
	}
	// PRIM-13: tokens precede every upstream request of the attempt, so an
	// operation that sends two requests takes two tokens per key up front.
	requests := primitive.UpstreamRequests(o.owner.target, o.name)
	acquire, waiting := o.limiterRequest(ctx, request, operation, requests)
	result, err := o.owner.limiter.AcquireHeld(ctx, acquire, request.InProgress, waiting)
	if err != nil {
		failure := effector.Failure(effector.ClassTransient, effector.CodeRateLimited)
		return failure
	}
	if result.Refusal == nil {
		return nil
	}
	switch result.Decision.Kind {
	case limiter.DecisionExpired:
		return effector.Failure(effector.ClassExpired, "wait_exceeds_deadline")
	case limiter.DecisionDefer, limiter.DecisionRetry:
		return &effector.Error{Class: effector.ClassTransient, Code: effector.CodeRateLimited, Message: effector.CodeRateLimited, FixedDelay: result.Decision.Delay}
	default:
		return effector.Failure(effector.ClassTransient, effector.CodeRateLimited)
	}
}

func (o *grafanaOperation) execute(ctx context.Context, request effector.Request) (map[string]any, *primitive.Error) {
	args, err := json.Marshal(request.Command.Args)
	if err != nil {
		return nil, primitive.Failure(primitive.ClassInvalid, primitive.CodeBadArgs)
	}
	if o.owner.target != "grafana" {
		return o.owner.query.Execute(ctx, primitive.Command{
			CmdID: request.Command.CmdID, Corr: request.Command.Corr, Target: o.owner.target, Op: o.name,
			Args: args, NotAfter: request.Command.NotAfter, Attempt: request.Attempt,
		})
	}
	switch o.name {
	case "search":
		var input primitive.SearchArgs
		if failure := decodeGrafanaArgs(args, &input); failure != nil {
			return nil, failure
		}
		return o.owner.service.Search(ctx, input)
	case "dashboard":
		var input struct {
			UID string `json:"uid"`
		}
		if failure := decodeGrafanaArgs(args, &input); failure != nil {
			return nil, failure
		}
		return o.owner.service.Dashboard(ctx, input.UID)
	case "render_panel":
		input, failure := primitive.DecodeRenderArgs(args)
		if failure != nil {
			return nil, failure
		}
		return o.owner.service.Render(ctx, input)
	default:
		return nil, primitive.Failure(primitive.ClassInvalid, primitive.CodeUnknownOperation)
	}
}

func (o *grafanaOperation) Reconcile(context.Context, effector.Request) effector.ReconcileResult {
	return effector.ReconcileResult{Failure: effector.Failure(effector.ClassPermanent, effector.CodeOperationFailed)}
}

func decodeGrafanaArgs(data []byte, output any) *primitive.Error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	decoder.UseNumber()
	if err := decoder.Decode(output); err != nil {
		return primitive.Failure(primitive.ClassInvalid, primitive.CodeBadArgs)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return primitive.Failure(primitive.ClassInvalid, primitive.CodeBadArgs)
	}
	return nil
}

func convertPrimitiveError(failure *primitive.Error) *effector.Error {
	if failure == nil {
		return nil
	}
	return &effector.Error{
		Class: effector.ErrorClass(failure.Class), Code: failure.Code, Message: failure.Code,
		RetryAfter: failure.RetryAfter, Definite: failure.Code == primitive.CodeRateLimited,
		Method: failure.Method, Route: failure.Route, Status: failure.Status,
	}
}

// wireTemplateRegistrations connects the registration manager of the metrics
// or logs effector to its template registry: entries are validated with the
// settings revision of their record, and the registry keeps the template
// entries and the uids of additional datasources per process type and
// settings revision, accepting, rejecting and forgetting a revision as the
// manager does (EFC-15; owner answer E-71 to F-1061, option b, for the uids;
// owner answer E-79 to blockers F-1157 and F-1221, option (a) of D-240 and of
// D-245, P-160, P-161, for the entries).
func wireTemplateRegistrations(registrations *effector.RegistrationManager, templates *primitive.TemplateRegistry) {
	registrations.RevisionValidator = templateRegistrationValidator(templates)
	registrations.Applied = func(processType, settingsRevision string, accepted bool) {
		if accepted {
			templates.AcceptRevision(processType, settingsRevision)
		} else {
			templates.RejectRevision(processType, settingsRevision)
		}
	}
	registrations.Removed = templates.ForgetType
}

func templateRegistrationValidator(registry *primitive.TemplateRegistry) effector.RevisionEntryValidator {
	return func(settingsRevision, fullID string, raw json.RawMessage) (string, error) {
		local := fullID
		if _, after, ok := strings.Cut(fullID, "."); ok {
			local = after
		}
		path := "entries." + local + ".template"
		var entry struct {
			ID         string `json:"id,omitempty"`
			Kind       string `json:"kind"`
			Datasource string `json:"datasource"`
			Text       string `json:"text,omitempty"`
			Template   string `json:"template,omitempty"`
			// DatasourceUID carries the uid of an additional datasource of a
			// variables module (owner answer E-41).
			DatasourceUID string `json:"datasource_uid,omitempty"`
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&entry); err != nil {
			return path, errors.New("invalid template registration")
		}
		if entry.ID != "" && entry.ID != fullID {
			return path, errors.New("template id does not match registration key")
		}
		text := entry.Text
		if text == "" {
			text = entry.Template
		}
		kind := entry.Kind
		switch kind {
		case "metrics", "metrics_range":
			kind = "metrics"
		case "logs", "logs_range":
			kind = "logs"
		}
		if err := registry.Register(primitive.Template{ID: fullID, Kind: kind, Datasource: entry.Datasource, Text: text, DatasourceUID: entry.DatasourceUID, SettingsRevision: settingsRevision}); err != nil {
			return path, err
		}
		return "", nil
	}
}

func grafanaOperations(target string) map[string]effector.OperationManifest {
	names := []string{}
	switch target {
	case "grafana":
		names = []string{"search", "dashboard", "render_panel"}
	case "metrics":
		names = []string{"query", "query_range"}
	case "logs":
		names = []string{"query_range"}
	case "alerts":
		names = []string{"snapshot"}
	}
	operations := make(map[string]effector.OperationManifest, len(names))
	for _, name := range names {
		concurrency := 4
		attemptTimeout := 20 * time.Second
		if name == "render_panel" {
			concurrency, attemptTimeout = 2, 35*time.Second
		} else if name == "query_range" {
			concurrency, attemptTimeout = 2, 25*time.Second
		}
		rateKeys := grafanaRateKeys(target, name)
		operations[name] = effector.OperationManifest{
			Class: effector.Read, ArgsSchema: grafanaArgsSchema(target, name),
			OutputSchema: grafanaOutputSchema(target, name), Outcomes: []string{"ok", "empty", "not_found"},
			Errors: grafanaOperationErrors(target, name), Limits: effector.Limits{
				Concurrency: concurrency, MaxInFlight: 32, AttemptTimeout: attemptTimeout,
				MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second,
				DeferMax: 3, HoldMax: 2 * time.Second, RateKeys: rateKeys, Rate: grafanaRateManifest(target),
			},
		}
	}
	return operations
}

func grafanaPrimitiveError(class primitive.Class, code string) effector.ErrorDescriptor {
	return effector.ErrorDescriptor{Class: effector.ErrorClass(class), Code: code}
}

func grafanaOperationErrors(target, name string) []effector.ErrorDescriptor {
	descriptors := []effector.ErrorDescriptor{
		grafanaPrimitiveError(primitive.ClassTransient, primitive.CodeBadAnswer),
		grafanaPrimitiveError(primitive.ClassTransient, primitive.CodeConnect),
		grafanaPrimitiveError(primitive.ClassTransient, primitive.CodeHTTP5xx),
		grafanaPrimitiveError(primitive.ClassTransient, primitive.CodeRateLimited),
		grafanaPrimitiveError(primitive.ClassUnauthorized, primitive.CodeHTTP401),
		grafanaPrimitiveError(primitive.ClassUnauthorized, primitive.CodeHTTP403),
		grafanaPrimitiveError(primitive.ClassUnauthorized, primitive.CodeRedirect),
		grafanaPrimitiveError(primitive.ClassPermanent, primitive.CodeHTTP4xx),
		grafanaPrimitiveError(primitive.ClassExpired, primitive.CodeWaitExceedsDeadline),
	}
	invalid := func(codes ...string) {
		for _, code := range codes {
			descriptors = append(descriptors, grafanaPrimitiveError(primitive.ClassInvalid, code))
		}
	}
	precondition := func(codes ...string) {
		for _, code := range codes {
			descriptors = append(descriptors, grafanaPrimitiveError(primitive.ClassPrecondition, code))
		}
	}
	templateErrors := func() {
		invalid(primitive.CodeBadArgs, primitive.CodeBadMatcher, primitive.CodeUnknownTemplate,
			primitive.CodeTemplateKindMismatch, primitive.CodeDatasourceMismatch, primitive.CodePlaceholderMismatch)
		precondition(primitive.CodeUnknownDatasource, primitive.CodeUnsupportedDS)
		descriptors = append(descriptors, grafanaPrimitiveError(primitive.ClassPermanent, primitive.CodeBadQuery))
	}
	switch target {
	case "grafana":
		switch name {
		case "search":
			invalid(primitive.CodeBadArgs, primitive.CodeBadLimit, primitive.CodeBadUID)
			precondition(primitive.CodeUnsupportedAPI)
		case "dashboard":
			invalid(primitive.CodeBadArgs, primitive.CodeBadUID)
			precondition(primitive.CodeUnsupportedSchema)
		case "render_panel":
			invalid(primitive.CodeBadArgs, primitive.CodeBadUID, primitive.CodeBadPanelID,
				primitive.CodeBadWindow, primitive.CodeBadVars, primitive.CodeBadBlob)
			precondition(primitive.CodeRendererUnavailable)
		}
	case "metrics":
		templateErrors()
		if name == "query_range" {
			invalid(primitive.CodeBadWindow, primitive.CodeBadStep)
		}
	case "logs":
		templateErrors()
		invalid(primitive.CodeBadLimit, primitive.CodeBadWindow)
	case "alerts":
		invalid(primitive.CodeBadArgs, primitive.CodeBadMatcher, primitive.CodeMissingMatcher)
		precondition(primitive.CodeUnknownDatasource, primitive.CodeUnsupportedDS)
		descriptors = append(descriptors, grafanaPrimitiveError(primitive.ClassPermanent, primitive.CodeBadQuery))
	}
	return effector.ManifestErrors(effector.Read, descriptors...)
}

func grafanaRateKeys(target, operation string) []string {
	switch target {
	case "grafana":
		if operation == "render_panel" {
			return []string{"grafana.read", "grafana.render_panel"}
		}
		return []string{"grafana.read"}
	case "metrics":
		return []string{"metrics.query"}
	case "logs":
		return []string{"logs.query_range"}
	case "alerts":
		return []string{"metrics.query"}
	default:
		return nil
	}
}

func grafanaRateManifest(target string) *effector.RateManifest {
	policies := primitive.DefaultRatePolicies()
	keys := []string{}
	switch target {
	case "grafana":
		keys = []string{"grafana.read", "grafana.render_panel"}
	case "metrics", "alerts":
		keys = []string{"metrics.query"}
	case "logs":
		keys = []string{"logs.query_range"}
	}
	manifest := &effector.RateManifest{Policies: []effector.RatePolicy{}}
	for _, key := range keys {
		policy := policies[key]
		manifest.Policies = append(manifest.Policies, effector.RatePolicy{
			KeyTemplate: key, Rate: policy.Rate, Burst: policy.Burst, ReserveMax: policy.ReserveMax,
		})
	}
	return manifest
}

func limiterRateManifest(input *effector.RateManifest) limiter.RateManifest {
	output := limiter.RateManifest{Policies: []limiter.Policy{}, PauseGroup: append([]string{}, input.PauseGroup...)}
	for _, policy := range input.Policies {
		output.Policies = append(output.Policies, limiter.Policy{
			KeyTemplate: policy.KeyTemplate, Rate: policy.Rate, Burst: policy.Burst, ReserveMax: policy.ReserveMax,
		})
	}
	return output
}

func grafanaArgsSchema(target, operation string) map[string]any {
	object := func(properties map[string]any, required ...string) map[string]any {
		return map[string]any{"type": "object", "properties": properties, "required": stringsToAny(required), "additionalProperties": false}
	}
	stringSchema := map[string]any{"type": "string"}
	stringsSchema := map[string]any{"type": "array", "items": stringSchema}
	window := object(map[string]any{
		"time_ms":  map[string]any{"type": "integer", "minimum": 0},
		"start_ms": map[string]any{"type": "integer", "minimum": 0},
		"end_ms":   map[string]any{"type": "integer", "minimum": 1},
		"step_s":   map[string]any{"type": "number", "minimum": 0.001},
	})
	switch target {
	case "grafana":
		switch operation {
		case "search":
			return object(map[string]any{
				"query": stringSchema, "tag": stringSchema, "dashboard_uids": stringsSchema, "folder_uids": stringsSchema,
				"limit": map[string]any{"type": "integer", "minimum": 1, "maximum": 100},
			})
		case "dashboard":
			return object(map[string]any{"uid": stringSchema}, "uid")
		default:
			return object(map[string]any{
				"uid": stringSchema, "panel_id": map[string]any{"type": "integer", "minimum": 1},
				"from_ms": map[string]any{"type": "integer", "minimum": 0}, "to_ms": map[string]any{"type": "integer", "minimum": 1},
				"vars":  map[string]any{"type": "object", "additionalProperties": stringSchema},
				"size":  map[string]any{"type": "string", "enum": []any{"s", "m", "l"}},
				"theme": map[string]any{"type": "string", "enum": []any{"light", "dark"}},
			}, "uid", "panel_id", "from_ms", "to_ms", "vars", "size", "theme")
		}
	case "metrics":
		return object(map[string]any{
			"template_id": stringSchema, "matchers": map[string]any{"type": "object", "additionalProperties": stringSchema},
			"params":     map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "number"}},
			"datasource": stringSchema, "window": window,
		}, "template_id", "matchers", "params", "datasource", "window")
	case "logs":
		return object(map[string]any{
			"template_id": stringSchema, "matchers": map[string]any{"type": "object", "additionalProperties": stringSchema},
			"params":     map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "number"}},
			"datasource": stringSchema, "window": window,
			"limit":     map[string]any{"type": "integer", "minimum": 1, "maximum": 200},
			"direction": map[string]any{"type": "string", "enum": []any{"backward", "forward"}},
		}, "template_id", "matchers", "params", "datasource", "window")
	case "alerts":
		return object(map[string]any{
			"matchers": map[string]any{"type": "object", "additionalProperties": stringSchema}, "datasource": stringSchema,
			"window": object(map[string]any{"time_ms": map[string]any{"type": "integer", "minimum": 0}}, "time_ms"),
		}, "matchers", "datasource", "window")
	default:
		return map[string]any{"type": "object"}
	}
}

func stringsToAny(input []string) []any {
	output := make([]any, len(input))
	for index, value := range input {
		output[index] = value
	}
	return output
}

func cloneStringMap(input map[string]string) map[string]string {
	output := make(map[string]string, len(input))
	for key, value := range input {
		output[key] = value
	}
	return output
}

// grafanaOutputSchema is the typed output schema of one Grafana-family
// operation (PRIM-1): the members each operation returns, in the closed form of
// the YouTrack set_state schema; outcome and the members every output of the
// operation carries are required (owner answer E-70 to blocker F-1041, option
// (c) of D-203, P-142, F-1042). The processor validates the JSON form of an
// output against it.
func grafanaOutputSchema(target, name string) map[string]any {
	str := func() map[string]any { return map[string]any{"type": "string"} }
	integer := func() map[string]any { return map[string]any{"type": "integer"} }
	boolean := func() map[string]any { return map[string]any{"type": "boolean"} }
	array := func(items map[string]any) map[string]any { return map[string]any{"type": "array", "items": items} }
	object := func(properties map[string]any, required ...string) map[string]any {
		schema := map[string]any{"type": "object", "additionalProperties": false, "properties": properties}
		if len(required) > 0 {
			names := make([]any, 0, len(required))
			for _, member := range required {
				names = append(names, member)
			}
			schema["required"] = names
		}
		return schema
	}
	stringMap := func() map[string]any { return map[string]any{"type": "object", "additionalProperties": str()} }
	properties := map[string]any{"truncated": boolean()}
	outcomes := []any{"ok", "empty"}
	required := []string{"outcome"}
	switch {
	case target == "grafana" && name == "search":
		properties["items"] = array(object(map[string]any{
			"uid": str(), "title": str(), "folder_uid": str(), "tags": array(str()),
		}, "uid", "title", "folder_uid", "tags"))
		required = append(required, "items")
	case target == "grafana" && name == "dashboard":
		outcomes = []any{"ok", "not_found"}
		properties["uid"] = str()
		properties["version"] = integer()
		properties["title"] = str()
		properties["panels"] = array(object(map[string]any{
			"id": integer(), "title": str(), "type": str(), "row_title": str(),
		}, "id", "title", "type"))
		properties["variables"] = array(object(map[string]any{
			"name": str(), "value": map[string]any{}, "options": array(map[string]any{}), "truncated": boolean(),
		}, "name", "value", "options", "truncated"))
	case target == "grafana" && name == "render_panel":
		outcomes = []any{"ok"}
		properties["blob"] = object(map[string]any{
			"bucket": str(), "name": str(), "size": integer(), "sha256": str(), "content_type": str(),
		}, "bucket", "name", "size", "sha256", "content_type")
		properties["width"] = integer()
		properties["height"] = integer()
		required = append(required, "blob", "width", "height")
	case target == "metrics":
		properties["series"] = array(object(map[string]any{
			"metric": stringMap(), "values": array(map[string]any{}), "value": array(map[string]any{}),
		}))
		required = append(required, "series")
	case target == "logs":
		properties["streams"] = array(object(map[string]any{
			"stream": stringMap(), "values": array(map[string]any{}),
		}, "stream", "values"))
		required = append(required, "streams")
	case target == "alerts":
		properties["alerts"] = array(object(map[string]any{
			"alertname": str(), "labels": stringMap(), "active_since_ms": integer(),
		}, "alertname", "labels"))
		required = append(required, "alerts")
	}
	properties["outcome"] = map[string]any{"type": "string", "enum": outcomes}
	return object(properties, required...)
}
