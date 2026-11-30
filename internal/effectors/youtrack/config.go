package youtrack

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
)

const (
	ReadRateKey  = "youtrack.read"
	WriteRateKey = "youtrack.write"
)

// Config contains only target-owned settings. Common transport envelopes and
// result storage remain in internal/effector.
type Config struct {
	BaseURL  string
	Tokens   primitive.TokenSource
	Client   *http.Client
	HTTP     *primitive.HTTPClient
	Effects  store.Store
	Rate     store.Store
	Locks    store.Store
	Blobs    primitive.BlobStore
	Limiter  *limiter.Limiter
	Projects []string

	// RatePolicies and PauseGroup are the RLM-1 policy source of this target:
	// the limiter and every published manifest are built from them. Nil keeps
	// the YTE-12 defaults (youtrack.read 5/s burst 10, youtrack.write 2/s
	// burst 4, both with reserve_max equal to burst, and the pause group of
	// both keys).
	RatePolicies []limiter.Policy
	PauseGroup   []string
	// Publisher carries the RLM-8 waiting signals of the shared limiter; nil
	// leaves the limiter able to decide but unable to publish.
	Publisher limiter.Publisher
	// Registry is this instance's registry view of live youtrack replicas
	// (REG-5); it bounds the degraded-mode share (RLM-10) and replaces the
	// static replicas_max when fresh.
	Registry limiter.RegistryView

	StateField       string
	ReadableFields   []string
	WritableFields   []string
	AllowedStates    []string
	AllowedLinkTypes []string
	AllowedTags      []string
	CommentCaps      map[string]int

	CreateGrace       time.Duration
	RepeatMax         int
	RepeatMaxSet      bool
	ReplicasMax       int
	PreflightInterval time.Duration
	PreflightIssue    string
	AttemptTimeout    time.Duration
	MaxAttempts       int
	Instance          string
	Version           string

	Now     func() time.Time
	Sleep   func(context.Context, time.Duration) error
	Logger  *slog.Logger
	Metrics DuplicateMetrics
	// ServerNow is the reader's estimate of NATS server time (latest observed
	// revision timestamp plus monotonic time since, STR-5). The lock takeover
	// of YTE-12 compares it with the server timestamp of the lock entry's
	// latest revision. Nil falls back to Now.
	ServerNow func() time.Time
	// LimiterMetrics receives the metric inputs of the limiter built from Rate
	// when Limiter is nil (RLM-11); nil = local inputs only.
	LimiterMetrics *limiter.Metrics
	// QueueDepth answers queued_ahead of an operation's waiting signals (RLM-9)
	// and the time of the consumer read it comes from; ok false gives null.
	// inConsumer is false on the recheck path, whose command is not a delivery
	// of the operation's durable, so the command itself is not subtracted
	// (owner's answer E-70 to F-1043, P-143). Nil = queued_ahead null.
	QueueDepth func(ctx context.Context, op string, inConsumer bool) (ahead int, at time.Time, ok bool)
}

// DefaultRatePolicies returns the YTE-12 defaults used when the configuration
// carries no policies (RLM-1): read 5/s burst 10, write 2/s burst 4, both
// reserve_max equal to burst, and the pause group of both keys.
func DefaultRatePolicies() (policies []limiter.Policy, pauseGroup []string) {
	return []limiter.Policy{
		{KeyTemplate: ReadRateKey, Rate: 5, Burst: 10, ReserveMax: 10},
		{KeyTemplate: WriteRateKey, Rate: 2, Burst: 4, ReserveMax: 4},
	}, []string{ReadRateKey, WriteRateKey}
}

const maxLockHeldCallBudget = 20 * time.Second

// callBudgetTable is the PRIM-13 per-call table of the YouTrack effector. New
// checks it at start (YTE-12) and every YouTrack upstream call takes its bound
// from it (owner answer E-56 to F-668, option c'). A test may replace it.
var callBudgetTable = primitive.CallBudget

// validateLockHeldCallBudgets applies the YTE-12 load-time bound to every
// YouTrack call kind: a lock-holding operation sends reads (pre-read, search),
// writes and attachment uploads while it holds yt./ytc., and each call kind
// takes its bound from this table. The check reads the row before the
// lock-held cut of CallBudget (lockHeld false): a row above 20 s stops start
// instead of being cut to 20 s at every call (P-97, F-1072).
func validateLockHeldCallBudgets(callBudget func(target, op string, lockHeld bool) time.Duration) error {
	for _, kind := range primitive.YouTrackCallKinds {
		budget := callBudget("youtrack", kind, false)
		if budget > maxLockHeldCallBudget {
			return fmt.Errorf("youtrack: lock-held %s call budget %s exceeds %s", kind, budget, maxLockHeldCallBudget)
		}
	}
	return nil
}

// callBound returns the bound of one YouTrack call of the kind from the table
// New checked.
func (e *Effector) callBound(kind string) time.Duration {
	table := e.callBudget
	if table == nil {
		table = primitive.CallBudget
	}
	return table("youtrack", kind, true)
}

// rateManifest folds the configured policies into the limiter manifest shape.
// Nil configuration fields select the YTE-12 defaults.
func (cfg Config) rateManifest() (limiter.RateManifest, error) {
	policies := cfg.RatePolicies
	pauseGroup := cfg.PauseGroup
	if policies == nil && pauseGroup == nil {
		policies, pauseGroup = DefaultRatePolicies()
	}
	manifest := limiter.RateManifest{Policies: append([]limiter.Policy(nil), policies...), PauseGroup: append([]string(nil), pauseGroup...)}
	if err := manifest.Validate(); err != nil {
		return limiter.RateManifest{}, err
	}
	return manifest, nil
}

// DuplicateMetrics is the small metric surface owned by the effector. The
// composition root may adapt a Prometheus counter without coupling this package
// to a registry.
// IncDuplicateIssues receives the effector target and the operation (YTE-14,
// counter labels target and op).
type DuplicateMetrics interface{ IncDuplicateIssues(target, op string) }

// Effector is one horizontally scalable YouTrack target instance.
type Effector struct {
	cfg     Config
	http    *primitive.HTTPClient
	legacy  *primitive.YouTrackClient
	effects store.Store
	locks   store.Store
	limiter *limiter.Limiter
	log     *slog.Logger
	now     func() time.Time
	sleep   func(context.Context, time.Duration) error
	metrics DuplicateMetrics

	// callBudget is the per-call table checked by New (YTE-12, F-668).
	callBudget func(target, op string, lockHeld bool) time.Duration

	// serverNow is the STR-5 server-time estimate for the lock takeover.
	serverNow func() time.Time

	manifestMu sync.RWMutex
	ownLogin   string
	gateOpen   bool
	gateKnown  bool
	startedAt  time.Time

	projectMu       sync.Mutex
	projectIDs      map[string]string
	projectGates    map[string]projectGate
	linkTypeIDs     map[string]linkType
	forced          sync.Map
	failureMessages sync.Map
}

type projectGate struct {
	open    bool
	expires time.Time
}

// New constructs the external effector without performing network or store IO.
func New(cfg Config) (*Effector, error) {
	callBudget := callBudgetTable
	if err := validateLockHeldCallBudgets(callBudget); err != nil {
		return nil, err
	}
	if cfg.Instance == "" {
		cfg.Instance = "yt-1"
	}
	if cfg.Version == "" {
		cfg.Version = "2.0.0"
	}
	if cfg.CreateGrace == 0 {
		cfg.CreateGrace = 60 * time.Second
	}
	if cfg.CreateGrace < 10*time.Second || cfg.CreateGrace > 300*time.Second {
		return nil, fmt.Errorf("youtrack: create_grace outside 10..300s")
	}
	if cfg.RepeatMax < 0 || cfg.RepeatMax > 10 {
		return nil, fmt.Errorf("youtrack: repeat_max outside 0..10")
	}
	if !cfg.RepeatMaxSet && cfg.RepeatMax == 0 {
		cfg.RepeatMax = 3
	}
	if cfg.ReplicasMax == 0 {
		cfg.ReplicasMax = 3
	}
	if cfg.PreflightInterval == 0 {
		cfg.PreflightInterval = 5 * time.Minute
	}
	if cfg.AttemptTimeout == 0 {
		cfg.AttemptTimeout = 30 * time.Second
	}
	if cfg.AttemptTimeout < time.Second || cfg.AttemptTimeout > 10*time.Minute {
		return nil, fmt.Errorf("youtrack: invalid attempt timeout")
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.StateField == "" {
		cfg.StateField = "State"
	}
	if cfg.AllowedStates == nil {
		cfg.AllowedStates = []string{"Done", "Duplicate"}
	}
	if cfg.AllowedLinkTypes == nil {
		cfg.AllowedLinkTypes = []string{"Relates", "duplicates"}
	}
	if cfg.WritableFields == nil {
		cfg.WritableFields = []string{}
	}
	if cfg.AllowedTags == nil {
		cfg.AllowedTags = []string{}
	}
	for _, project := range cfg.Projects {
		if !primitive.ValidProject(project) {
			return nil, fmt.Errorf("youtrack: invalid configured project")
		}
	}
	if contains(cfg.WritableFields, AegisIDField) {
		return nil, fmt.Errorf("youtrack: Aegis ID cannot be writable through update_fields")
	}
	rate, rateErr := cfg.rateManifest()
	if rateErr != nil {
		return nil, fmt.Errorf("youtrack: %w", rateErr)
	}
	httpClient := cfg.HTTP
	if httpClient == nil {
		var err error
		httpClient, err = primitive.NewHTTPClient(primitive.HTTPConfig{BaseURL: cfg.BaseURL, Tokens: cfg.Tokens, Client: cfg.Client, Now: cfg.Now})
		if err != nil {
			return nil, err
		}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	serverNow := cfg.ServerNow
	if serverNow == nil {
		serverNow = now
	}
	sleep := cfg.Sleep
	if sleep == nil {
		sleep = sleepContext
	}
	e := &Effector{cfg: cfg, http: httpClient, legacy: primitive.NewYouTrackClient(httpClient),
		effects: cfg.Effects, locks: cfg.Locks, limiter: cfg.Limiter, log: logger, now: now, serverNow: serverNow, sleep: sleep,
		metrics: cfg.Metrics, callBudget: callBudget, projectIDs: make(map[string]string), projectGates: make(map[string]projectGate),
		linkTypeIDs: make(map[string]linkType), startedAt: now().UTC()}
	e.legacy.CallBound = e.callBound
	if cfg.Limiter == nil && cfg.Rate != nil {
		limiterCfg := limiter.Config{Instance: cfg.Instance, Target: "youtrack", RateStore: cfg.Rate,
			EffectsStore: cfg.Effects, Rate: rate, ReplicasMax: cfg.ReplicasMax, Registry: cfg.Registry,
			Publisher: cfg.Publisher, Logger: logger, Now: now, Sleep: sleep, Metrics: cfg.LimiterMetrics}
		if cfg.Now != nil {
			// A deterministic clock is a test seam; keep its deferral and CAS
			// timing deterministic with it (RLM-3/RLM-5 random jitter stays the
			// production behavior of an instance running on wall time).
			limiterCfg.CASJitter = func(int) time.Duration { return 0 }
			limiterCfg.DeferJitter = func(time.Duration) time.Duration { return 0 }
		}
		built, err := limiter.New(limiterCfg)
		if err != nil {
			return nil, err
		}
		e.limiter = built
	}
	return e, nil
}

// Limiter exposes the shared limiter of this instance so the composition root
// can feed live-manifest rate policies into it (RLM-1). It returns the limiter
// in use, whether injected or built from Rate.
func (e *Effector) Limiter() *limiter.Limiter { return e.limiter }

func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func contains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func (e *Effector) nowUTC() time.Time { return e.now().UTC() }

// SetTelemetry forwards the role's tracing runtime to the shared limiter
// (limiter.acquire spans, OBS-6). cmd/aegis calls it right after assembling
// the target; without it the limiter keeps running without spans.
func (e *Effector) SetTelemetry(trace *telemetry.Telemetry) {
	if e.limiter != nil {
		e.limiter.SetTelemetry(trace)
	}
}

// OwnLogin resolves and caches the external identity used by every loop guard.
func (e *Effector) OwnLogin(ctx context.Context) (string, *effector.Error) {
	e.manifestMu.RLock()
	login := e.ownLogin
	e.manifestMu.RUnlock()
	if login != "" {
		return login, nil
	}
	login, failure := e.legacy.OwnLogin(ctx)
	if failure != nil {
		return "", convertError(failure)
	}
	e.manifestMu.Lock()
	e.ownLogin = login
	e.manifestMu.Unlock()
	return login, nil
}

// SetOwnLogin installs an identity already learned by preflight.
func (e *Effector) SetOwnLogin(login string) {
	e.legacy.SetOwnLogin(login)
	e.manifestMu.Lock()
	e.ownLogin = login
	e.manifestMu.Unlock()
}

// Preflight refreshes own identity and the configured-project create gate.
// A failed probe preserves the previous gate, as PRIM-20 requires, but a
// definite not-attached answer closes it even when another configured
// project's probe failed: YTE-19 publishes the gate open exactly while the
// field is attached in every configured project.
func (e *Effector) Preflight(ctx context.Context) map[string]primitive.CheckReport {
	reports := make(map[string]primitive.CheckReport)
	login, failure := e.OwnLogin(ctx)
	if failure != nil {
		reports["own_user"] = primitive.CheckReport{State: primitive.CheckFailed, Reason: failure.Code}
	} else {
		reports["own_user"] = primitive.CheckReport{State: primitive.CheckPassed}
		e.SetOwnLogin(login)
	}
	if e.cfg.PreflightIssue == "" {
		reports["read"] = primitive.CheckReport{State: primitive.CheckNotConfigured}
	} else {
		attachments, readFailure := e.legacy.ListAttachments(ctx, e.cfg.PreflightIssue)
		switch {
		case readFailure != nil:
			reports["read"] = primitive.CheckReport{State: primitive.CheckFailed, Reason: readFailure.Code}
		case attachments.Outcome == "not_found":
			reports["read"] = primitive.CheckReport{State: primitive.CheckFailed, Reason: "not_found"}
		default:
			reports["read"] = primitive.CheckReport{State: primitive.CheckPassed}
		}
	}
	allOpen := true
	probeFailures := 0
	fieldMissing := false
	for _, project := range e.cfg.Projects {
		open, checkFailure := e.legacy.CheckAegisID(ctx, project)
		if checkFailure != nil {
			reports["aegis_id_field."+project] = primitive.CheckReport{State: primitive.CheckFailed, Reason: checkFailure.Code}
			probeFailures++
			continue
		}
		if !open {
			allOpen = false
			fieldMissing = true
			reports["aegis_id_field."+project] = primitive.CheckReport{State: primitive.CheckFailed, Reason: primitive.CodeCreateGateClosed}
		} else {
			reports["aegis_id_field."+project] = primitive.CheckReport{State: primitive.CheckPassed}
		}
		e.projectMu.Lock()
		e.projectGates[project] = projectGate{open: open, expires: e.now().Add(e.cfg.PreflightInterval)}
		e.projectMu.Unlock()
	}
	if len(e.cfg.Projects) == 0 {
		// Every configured project is vacuously attached. Each first create still
		// performs its own project check before writing.
		e.manifestMu.Lock()
		e.gateKnown, e.gateOpen = true, true
		e.manifestMu.Unlock()
	} else if fieldMissing || probeFailures == 0 {
		// A definite negative answer publishes the gate state (closed) no
		// matter what the other probes answered; only failed probes leave the
		// previously published state in place.
		e.manifestMu.Lock()
		e.gateKnown, e.gateOpen = true, allOpen
		e.manifestMu.Unlock()
	}
	return reports
}

// Manifest returns a fresh closed manifest with no live instance count.
func (e *Effector) Manifest() effector.Manifest {
	e.manifestMu.RLock()
	login := e.ownLogin
	gateKnown, gateOpen := e.gateKnown, e.gateOpen
	e.manifestMu.RUnlock()
	gate := "closed"
	if gateKnown && gateOpen {
		gate = "open"
	}
	own := "unknown"
	if login != "" {
		own = "known"
	}
	manifest := effector.Manifest{V: 1, Target: "youtrack", Version: e.cfg.Version, Instance: e.cfg.Instance,
		StartedAt: e.startedAt, ReplicasMax: e.cfg.ReplicasMax,
		Identity: map[string]any{"youtrack_login": login}, Gates: map[string]string{"aegis_id_field": gate, "own_user": own},
		Ops: make(map[string]effector.OperationManifest)}
	for name, class := range operationClasses {
		manifest.Ops[name] = e.operationManifest(name, class)
	}
	return manifest
}

var operationClasses = map[string]effector.OperationClass{
	"list_attachments": effector.Read,
	"list_comments":    effector.Read,
	"count_comments":   effector.Read,
	"get_issue":        effector.Read,
	"search_issues":    effector.Read,
	"attach":           effector.WriteNonIdempotent,
	"comment":          effector.WriteNonIdempotent,
	"create_issue":     effector.WriteNonIdempotent,
	"update_fields":    effector.WriteIdempotent,
	"set_state":        effector.WriteIdempotent,
	"link_issues":      effector.WriteIdempotent,
	"delete_comments":  effector.WriteIdempotent,
	"append_comment":   effector.WriteIdempotent,
}

// setStateOutputSchema declares the closed output of set_state (YTE-10):
// resolved is the issue's resolution time in epoch milliseconds read back
// after the write, or null while the issue is not resolved, so the synthetic
// resolution of CMD-18 carries YouTrack's own time (ING-10, D-32).
var setStateOutputSchema = map[string]any{
	"type": "object", "additionalProperties": false,
	"properties": map[string]any{
		"outcome":  map[string]any{"type": "string", "enum": []any{"ok"}},
		"changed":  map[string]any{"type": "boolean"},
		"reused":   map[string]any{"type": "boolean"},
		"resolved": map[string]any{"type": []any{"integer", "null"}},
	},
	"required": []any{"outcome", "changed", "reused", "resolved"},
}

// ratePolicies returns the configured RLM-1 policies in the manifest shape.
// It mirrors the limiter manifest built by New, so the published manifest and
// the enforced policies cannot drift apart.
func (e *Effector) ratePolicies() *effector.RateManifest {
	policies := e.cfg.RatePolicies
	pauseGroup := e.cfg.PauseGroup
	if policies == nil && pauseGroup == nil {
		policies, pauseGroup = DefaultRatePolicies()
	}
	rate := &effector.RateManifest{Policies: make([]effector.RatePolicy, 0, len(policies)), PauseGroup: append([]string(nil), pauseGroup...)}
	for _, policy := range policies {
		rate.Policies = append(rate.Policies, effector.RatePolicy{
			KeyTemplate: policy.KeyTemplate, Rate: policy.Rate, Burst: policy.Burst, ReserveMax: policy.ReserveMax,
		})
	}
	return rate
}

func manifestPrimitiveError(class primitive.Class, code string) effector.ErrorDescriptor {
	return effector.ErrorDescriptor{Class: effector.ErrorClass(class), Code: code}
}

// operationErrorDescriptors lists adapter failures for one operation together
// with the failures of the common processor path that actually wraps it.
func operationErrorDescriptors(name string, class effector.OperationClass) []effector.ErrorDescriptor {
	descriptors := []effector.ErrorDescriptor{
		manifestPrimitiveError(primitive.ClassTransient, primitive.CodeBadAnswer),
		manifestPrimitiveError(primitive.ClassTransient, primitive.CodeConnect),
		manifestPrimitiveError(primitive.ClassTransient, primitive.CodeHTTP5xx),
		manifestPrimitiveError(primitive.ClassTransient, primitive.CodeRateLimited),
		manifestPrimitiveError(primitive.ClassTransient, primitive.CodeOwnUserUnknown),
		manifestPrimitiveError(primitive.ClassTransient, effector.CodeStoreUnavailable),
		manifestPrimitiveError(primitive.ClassUnauthorized, primitive.CodeHTTP401),
		manifestPrimitiveError(primitive.ClassUnauthorized, primitive.CodeHTTP403),
		manifestPrimitiveError(primitive.ClassUnauthorized, primitive.CodeRedirect),
		manifestPrimitiveError(primitive.ClassPermanent, primitive.CodeHTTP4xx),
		manifestPrimitiveError(primitive.ClassExpired, primitive.CodeWaitExceedsDeadline),
	}
	invalid := func(codes ...string) {
		for _, code := range codes {
			descriptors = append(descriptors, manifestPrimitiveError(primitive.ClassInvalid, code))
		}
	}
	precondition := func(codes ...string) {
		for _, code := range codes {
			descriptors = append(descriptors, manifestPrimitiveError(primitive.ClassPrecondition, code))
		}
	}
	if class != effector.Read {
		descriptors = append(descriptors, manifestPrimitiveError(primitive.ClassTransient, primitive.CodeLockBusy))
	}
	switch name {
	case "list_attachments", "list_comments", "count_comments", "get_issue":
		invalid(primitive.CodeBadArgs)
	case "search_issues":
		invalid(primitive.CodeBadArgs, primitive.CodeBadLimit, primitive.CodeBadProject)
	case "comment":
		invalid(primitive.CodeBadArgs, primitive.CodeBadMarker, primitive.CodeBadText, primitive.CodeMarkerInText)
		precondition(primitive.CodeIssueNotFound, primitive.CodeListTruncated, primitive.CodeCapReached)
	case "attach":
		invalid(primitive.CodeBadArgs, primitive.CodeBadName, primitive.CodeBadBlob)
		precondition(primitive.CodeIssueNotFound, primitive.CodeListTruncated, primitive.CodeCapReached)
	case "create_issue":
		invalid(primitive.CodeBadProject, primitive.CodeBadSummary, primitive.CodeBadText, primitive.CodeBadMarker,
			primitive.CodeBadField, primitive.CodeBadTag, primitive.CodeMarkerInText)
		precondition(primitive.CodeCreateGateClosed)
		// A custom-field list cut at ten pages decides nothing (D-202, F-1040).
		descriptors = append(descriptors, manifestPrimitiveError(primitive.ClassTransient, primitive.CodeListTruncated))
	case "update_fields":
		invalid(primitive.CodeBadArgs, primitive.CodeBadField)
		precondition(primitive.CodeIssueNotFound, primitive.CodeConcurrentChange)
	case "set_state":
		invalid(primitive.CodeBadArgs, primitive.CodeBadState)
		precondition(primitive.CodeIssueNotFound, primitive.CodeStateMismatch, primitive.CodeConcurrentChange)
	case "link_issues":
		invalid(primitive.CodeBadArgs, primitive.CodeBadLinkType)
		precondition(primitive.CodeIssueNotFound, primitive.CodeConcurrentChange, primitive.CodeListTruncated)
	case "delete_comments":
		invalid(primitive.CodeBadArgs)
		precondition(primitive.CodeListTruncated, primitive.CodeNotOwnComment)
	case "append_comment":
		invalid(primitive.CodeBadArgs, primitive.CodeBadPart, primitive.CodeBadText, primitive.CodeMarkerInText)
		precondition(primitive.CodeIssueNotFound, primitive.CodeNotOwnComment, primitive.CodeConcurrentChange, primitive.CodeCommentFull)
	}
	processorClass := class
	if class == effector.WriteIdempotent {
		// NewProcessor deliberately uses the common read-style state machine for
		// idempotent writes, so write_not_confirmed is not publishable for them.
		processorClass = effector.Read
	}
	return effector.ManifestErrors(processorClass, descriptors...)
}

func (e *Effector) operationManifest(name string, class effector.OperationClass) effector.OperationManifest {
	rateKey := ReadRateKey
	repeatMax := 0
	if class != effector.Read {
		rateKey = WriteRateKey
	}
	if class == effector.WriteNonIdempotent {
		repeatMax = e.cfg.RepeatMax
	}
	lockMax := 0
	if class != effector.Read {
		// RLM-6: lock_max = ceil(not_after window / 2 s), capped at 50. The
		// default write window is 20 s; the comment path's longer window is
		// fixed by RLM-6's delivery-bound scenario at lock_max 30, so its
		// consumer gets MaxDeliver = 5 + 3*(1+3) + 3 + 30 = 50.
		lockMax = 10
	}
	if name == "comment" {
		lockMax = 30
	}
	limits := effector.Limits{Concurrency: 2, MaxInFlight: 8, AttemptTimeout: e.cfg.AttemptTimeout,
		MaxAttempts: e.cfg.MaxAttempts, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second,
		RepeatMax: repeatMax, DeferMax: 3, LockMax: lockMax, HoldMax: 2 * time.Second,
		RateKeys: []string{rateKey}, Rate: e.ratePolicies()}
	manifest := effector.OperationManifest{Class: class,
		ArgsSchema: map[string]any{"type": "object", "additionalProperties": true},
		Outcomes:   []string{"ok", "empty", "not_found"}, Errors: operationErrorDescriptors(name, class), Limits: limits}
	// Every operation publishes a typed output schema (owner answer E-70 to
	// blocker F-1041, option (c) of D-203, P-142, F-1042); set_state keeps its
	// closed one.
	manifest.OutputSchema = operationOutputSchemas()[name]
	if class != effector.Read {
		manifest.Reconcile = &effector.ReconcileSpec{Grace: e.cfg.CreateGrace}
	}
	return manifest
}

// Operation returns the domain handler for a manifest operation.
func (e *Effector) Operation(name string) (effector.Operation, bool) {
	class, ok := operationClasses[name]
	if !ok {
		return nil, false
	}
	return &operation{effector: e, name: name, class: class}, true
}
