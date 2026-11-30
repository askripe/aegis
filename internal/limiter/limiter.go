package limiter

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
)

// Publisher is the publication subset of bus.Bus. Waiting signals use the same
// acknowledged, deduplicated JetStream publication path as other effector
// frames.
type Publisher interface {
	Publish(ctx context.Context, subject, msgID string, data []byte) (seq uint64, err error)
}

// RegistryView supplies this instance's current view of live target replicas.
// The boolean is false when no usable view exists. RefreshedAt is compared with
// the limiter clock; views older than 60 seconds are ignored.
type RegistryView interface {
	LiveInstances(target string) (count int, refreshedAt time.Time, ok bool)
}

// Config wires one effector instance to the existing storage and bus adapters.
// Now, Sleep, CASJitter and DeferJitter are deterministic test seams; production
// uses wall time, context-aware timers and bounded random jitter.
type Config struct {
	Instance     string
	Target       string
	RateStore    store.Store
	EffectsStore store.Store
	Rate         RateManifest
	ReplicasMax  int
	Registry     RegistryView
	Publisher    Publisher
	Logger       *slog.Logger
	Metrics      *Metrics
	Now          func() time.Time
	Sleep        func(ctx context.Context, delay time.Duration) error
	CASJitter    func(try int) time.Duration
	DeferJitter  func(wait time.Duration) time.Duration
}

// Limiter is safe for concurrent deliveries. Shared-bucket CAS deliberately is
// not serialized per key; per-key mutexes protect only local degraded state and
// snapshots, preserving real cross-goroutine and cross-instance contention.
type Limiter struct {
	instance     string
	target       string
	rateStore    store.Store
	effectsStore store.Store
	replicasMax  int
	registry     RegistryView
	publisher    Publisher
	log          *slog.Logger
	metrics      *Metrics
	wallNow      func() time.Time
	sleep        func(context.Context, time.Duration) error
	casJitter    func(int) time.Duration
	deferJitter  func(time.Duration) time.Duration
	// trace starts the limiter.acquire span of this target (OBS-6); nil leaves
	// acquisition without spans, exactly as before the wiring.
	trace *telemetry.Telemetry

	policyMu     sync.RWMutex
	manifest     RateManifest
	policies     map[string]Policy
	conflictLogs map[string]struct{}

	stateMu sync.Mutex
	states  map[string]*keyState

	clockMu      sync.RWMutex
	skew         time.Duration
	skewMeasured bool
	lastSkewLog  time.Time

	signalMu       sync.Mutex
	signalDelivery map[string]uint64
}

type keyState struct {
	mu            sync.Mutex
	lastShared    *BucketRecord
	degraded      bool
	recoveryReads int
	local         localBucket
	lastLog       time.Time
}

type localBucket struct {
	initialized  bool
	tokensMilli  float64
	tsMS         int64
	blockUntilMS int64
	blockReason  *string
	rateMilli    float64
	burst        int
}

// New validates configuration and constructs an instance. It performs no store
// I/O and therefore starts no process, watcher or upstream trigger.
func New(cfg Config) (*Limiter, error) {
	if !instanceIDPattern.MatchString(cfg.Instance) {
		return nil, fmt.Errorf("%w: invalid instance id", ErrInvalidPolicy)
	}
	if cfg.Target == "" {
		return nil, fmt.Errorf("%w: empty target", ErrInvalidPolicy)
	}
	if cfg.RateStore == nil {
		return nil, fmt.Errorf("%w: nil rate store", ErrInvalidPolicy)
	}
	if err := cfg.Rate.Validate(); err != nil {
		return nil, err
	}
	replicasMax := cfg.ReplicasMax
	if replicasMax == 0 {
		replicasMax = DefaultReplicasMax
	}
	if replicasMax < 1 || replicasMax > 64 {
		return nil, fmt.Errorf("%w: replicas_max %d outside 1..64", ErrInvalidPolicy, replicasMax)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	metrics := cfg.Metrics
	if metrics == nil {
		metrics = NewMetrics()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	sleep := cfg.Sleep
	if sleep == nil {
		sleep = sleepContext
	}
	casJitter := cfg.CASJitter
	if casJitter == nil {
		casJitter = randomCASJitter
	}
	deferJitter := cfg.DeferJitter
	if deferJitter == nil {
		deferJitter = randomDeferJitter
	}
	l := &Limiter{
		instance: cfg.Instance, target: cfg.Target, rateStore: cfg.RateStore,
		effectsStore: cfg.EffectsStore, replicasMax: replicasMax, registry: cfg.Registry,
		publisher: cfg.Publisher, log: logger, metrics: metrics, wallNow: now,
		sleep: sleep, casJitter: casJitter, deferJitter: deferJitter,
		manifest: cfg.Rate.Clone(), policies: make(map[string]Policy),
		conflictLogs: make(map[string]struct{}), states: make(map[string]*keyState),
		signalDelivery: make(map[string]uint64),
	}
	for _, policy := range cfg.Rate.Policies {
		l.policies[policy.KeyTemplate] = policy
	}
	return l, nil
}

// Metrics returns this instance's thread-safe limiter metric inputs.
func (l *Limiter) Metrics() *Metrics { return l.metrics }

// RateManifest returns the currently enforced strict policy set.
func (l *Limiter) RateManifest() RateManifest {
	l.policyMu.RLock()
	defer l.policyMu.RUnlock()
	return l.manifest.Clone()
}

// ObservePolicies merges declarations from live instances and enforces the
// stricter value of every field. rate_policy_conflict is logged once per key on
// this instance, even if later declarations keep disagreeing.
func (l *Limiter) ObservePolicies(declarations ...[]Policy) error {
	merged := make(map[string]Policy)
	conflicts := make(map[string]bool)
	for _, declaration := range declarations {
		for _, policy := range declaration {
			if err := policy.Validate(); err != nil {
				return err
			}
			current, exists := merged[policy.KeyTemplate]
			if !exists {
				merged[policy.KeyTemplate] = policy
				continue
			}
			if current != policy {
				conflicts[policy.KeyTemplate] = true
			}
			strict, err := StricterPolicy(current, policy)
			if err != nil {
				return err
			}
			merged[policy.KeyTemplate] = strict
		}
	}
	l.policyMu.Lock()
	for template, current := range l.policies {
		incoming, exists := merged[template]
		if !exists {
			merged[template] = current
			continue
		}
		if current != incoming {
			conflicts[template] = true
		}
		strict, err := StricterPolicy(current, incoming)
		if err != nil {
			l.policyMu.Unlock()
			return err
		}
		merged[template] = strict
	}
	policies := make([]Policy, 0, len(merged))
	for _, policy := range merged {
		policies = append(policies, policy)
	}
	// Manifest order is stable and does not depend on map iteration.
	sortPolicies(policies)
	l.policies = merged
	l.manifest.Policies = policies
	l.policyMu.Unlock()
	now := l.wallNow()
	l.policyMu.Lock()
	for template := range conflicts {
		if _, logged := l.conflictLogs[template]; logged {
			continue
		}
		l.conflictLogs[template] = struct{}{}
		l.log.Warn("rate_policy_conflict", "key", template, "at", formatTime(now))
	}
	l.policyMu.Unlock()
	return nil
}

func sortPolicies(policies []Policy) {
	for i := 1; i < len(policies); i++ {
		for j := i; j > 0 && policies[j].KeyTemplate < policies[j-1].KeyTemplate; j-- {
			policies[j], policies[j-1] = policies[j-1], policies[j]
		}
	}
}

func (l *Limiter) policyFor(key string) (Policy, error) {
	if err := ValidateKey(key); err != nil {
		return Policy{}, err
	}
	l.policyMu.RLock()
	defer l.policyMu.RUnlock()
	var matched Policy
	found := false
	for _, policy := range l.policies {
		if !policy.Matches(key) {
			continue
		}
		if !found {
			matched, found = policy, true
			continue
		}
		strict, err := StricterPolicy(matched, policy)
		if err == nil {
			matched = strict
		}
	}
	if !found {
		return Policy{}, fmt.Errorf("%w: %s", ErrUnknownKey, key)
	}
	return matched, nil
}

func (l *Limiter) correctedNow() time.Time {
	wall := l.wallNow()
	l.clockMu.RLock()
	skew := l.skew
	l.clockMu.RUnlock()
	return wall.Add(-skew)
}

func (l *Limiter) logClockSkew(now time.Time, key string) {
	l.clockMu.Lock()
	defer l.clockMu.Unlock()
	if !l.skewMeasured || absDuration(l.skew) <= 2*time.Second {
		return
	}
	if !l.lastSkewLog.IsZero() && now.Sub(l.lastSkewLog) < time.Minute {
		return
	}
	l.lastSkewLog = now
	l.log.Warn("rate_clock_skew", "key", key, "skew_seconds", l.skew.Seconds())
}

func absDuration(value time.Duration) time.Duration {
	if value < 0 {
		return -value
	}
	return value
}

func (l *Limiter) stateFor(key string) *keyState {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	state := l.states[key]
	if state == nil {
		state = &keyState{}
		l.states[key] = state
	}
	return state
}

func (l *Limiter) storeContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, StoreTimeout)
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		default:
			return nil
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}

func randomCASJitter(try int) time.Duration {
	maximum := int64(5 * try * int(time.Millisecond))
	if maximum <= 0 {
		return 0
	}
	return time.Duration(randomInt63n(maximum + 1))
}

func randomDeferJitter(wait time.Duration) time.Duration {
	maximum := minDuration(wait/10, 2*time.Second)
	if maximum <= 0 {
		return 0
	}
	return time.Duration(randomInt63n(int64(maximum) + 1))
}

func randomInt63n(maximum int64) int64 {
	if maximum <= 1 {
		return 0
	}
	var buffer [8]byte
	if _, err := rand.Read(buffer[:]); err == nil {
		value := int64(binary.LittleEndian.Uint64(buffer[:]) & math.MaxInt64)
		return value % maximum
	}
	// crypto/rand failure is exceptionally unusual; zero jitter remains within
	// the specified range and does not turn a limiter refusal into an error.
	return 0
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func isConflict(err error) bool {
	return errors.Is(err, store.ErrRevision) || errors.Is(err, store.ErrExists) || errors.Is(err, store.ErrNotFound)
}
