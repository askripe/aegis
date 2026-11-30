// Package limiter implements the shared, revision-conditioned token buckets
// used by effectors before every upstream call. It also owns limiter
// reservations, defer accounting, upstream pauses, waiting signals and the
// degraded per-instance buckets used while the shared store is unavailable.
package limiter

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	// DefaultHoldMax is the longest default in-delivery limiter wait.
	DefaultHoldMax = 2 * time.Second
	// DefaultDeferMax is the default limiter-deferral budget per command.
	DefaultDeferMax = 3
	// DefaultWaitSignalAfter is the default waiting-signal threshold.
	DefaultWaitSignalAfter = 2 * time.Second
	// DefaultReplicasMax is used when the registry view is stale or absent.
	DefaultReplicasMax = 3
	// MaxAcquireTries includes the initial CAS attempt and seven retries.
	MaxAcquireTries = 8
	// StoreTimeout bounds each shared-store operation, including recovery reads.
	StoreTimeout = 500 * time.Millisecond
)

var (
	// ErrInvalidPolicy identifies an invalid key, policy or operation bound.
	ErrInvalidPolicy = errors.New("limiter: invalid policy")
	// ErrUnknownKey identifies an operation key without a configured policy.
	ErrUnknownKey = errors.New("limiter: unknown key")
	// ErrInvalidRecord identifies malformed or non-canonical persisted state.
	ErrInvalidRecord = errors.New("limiter: invalid record")
)

var limiterKeyPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}\.[a-z][a-z0-9_]{0,30}(\.[a-z0-9_-]{1,64})?$`)
var instanceIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// Policy is the shared policy of one limiter key template. Rate is tokens per
// second and must be representable exactly in the record's milli-token units.
// ReserveMax is explicit in Policy values.
type Policy struct {
	KeyTemplate string  `json:"key_template"`
	Rate        float64 `json:"rate"`
	Burst       int     `json:"burst"`
	ReserveMax  int     `json:"reserve_max"`
}

// ValidateKey enforces the closed two- or three-part limiter-key grammar.
func ValidateKey(key string) error {
	if !limiterKeyPattern.MatchString(key) {
		return fmt.Errorf("%w: invalid limiter key", ErrInvalidPolicy)
	}
	return nil
}

// ValidateKeyTemplate accepts a concrete key or one <sub> placeholder in its
// third part. Placeholders in the target or scope are never valid.
func ValidateKeyTemplate(template string) error {
	if strings.Count(template, "<sub>") > 1 {
		return fmt.Errorf("%w: key template has repeated placeholders", ErrInvalidPolicy)
	}
	if !strings.Contains(template, "<sub>") {
		return ValidateKey(template)
	}
	parts := strings.Split(template, ".")
	if len(parts) != 3 || strings.Contains(parts[0], "<") || strings.Contains(parts[1], "<") || parts[2] != "<sub>" {
		return fmt.Errorf("%w: key template placeholder is not in the third part", ErrInvalidPolicy)
	}
	if strings.Contains(strings.Replace(parts[2], "<sub>", "", 1), "<") {
		return fmt.Errorf("%w: key template has an unknown placeholder", ErrInvalidPolicy)
	}
	if err := ValidateKey(strings.Replace(template, "<sub>", "sub", 1)); err != nil {
		return err
	}
	return nil
}

// Validate checks all shared-policy ranges and the milli-rate representation.
func (p Policy) Validate() error {
	if err := ValidateKeyTemplate(p.KeyTemplate); err != nil {
		return err
	}
	if math.IsNaN(p.Rate) || math.IsInf(p.Rate, 0) || p.Rate < 0.001 || p.Rate > 1000 {
		return fmt.Errorf("%w: %s rate %v outside 0.001..1000", ErrInvalidPolicy, p.KeyTemplate, p.Rate)
	}
	if math.Abs(p.Rate*1000-math.Round(p.Rate*1000)) > 1e-7 {
		return fmt.Errorf("%w: %s rate %v is not representable in milli-tokens", ErrInvalidPolicy, p.KeyTemplate, p.Rate)
	}
	if p.Burst < 1 || p.Burst > 1000 {
		return fmt.Errorf("%w: %s burst %d outside 1..1000", ErrInvalidPolicy, p.KeyTemplate, p.Burst)
	}
	if p.ReserveMax < 0 || p.ReserveMax > 1000 {
		return fmt.Errorf("%w: %s reserve_max %d outside 0..1000", ErrInvalidPolicy, p.KeyTemplate, p.ReserveMax)
	}
	return nil
}

// RateMilli returns the exact record representation of tokens per second.
func (p Policy) RateMilli() int64 { return int64(math.Round(p.Rate * 1000)) }

// Matches reports whether key belongs to the policy template.
func (p Policy) Matches(key string) bool {
	if !strings.Contains(p.KeyTemplate, "<sub>") {
		return p.KeyTemplate == key
	}
	prefix, suffix, _ := strings.Cut(p.KeyTemplate, "<sub>")
	return strings.HasPrefix(key, prefix) && strings.HasSuffix(key, suffix) && len(key) >= len(prefix)+len(suffix) && ValidateKey(key) == nil
}

// StricterPolicy merges two declarations field by field. Lower rate, burst and
// reservation bounds are all stricter. The key template must be identical.
func StricterPolicy(a, b Policy) (Policy, error) {
	if a.KeyTemplate != b.KeyTemplate {
		return Policy{}, fmt.Errorf("%w: cannot merge %q and %q", ErrInvalidPolicy, a.KeyTemplate, b.KeyTemplate)
	}
	if err := a.Validate(); err != nil {
		return Policy{}, err
	}
	if err := b.Validate(); err != nil {
		return Policy{}, err
	}
	merged := a
	merged.Rate = math.Min(a.Rate, b.Rate)
	merged.Burst = min(a.Burst, b.Burst)
	merged.ReserveMax = min(a.ReserveMax, b.ReserveMax)
	return merged, nil
}

// StrictestPolicy returns the most restrictive refusing policy, using rate,
// burst and reserve_max in that order and key template as a deterministic tie
// breaker.
func StrictestPolicy(policies []Policy) (Policy, error) {
	if len(policies) == 0 {
		return Policy{}, fmt.Errorf("%w: no refusing policy", ErrInvalidPolicy)
	}
	ordered := append([]Policy(nil), policies...)
	sort.Slice(ordered, func(i, j int) bool {
		a, b := ordered[i], ordered[j]
		if a.Rate != b.Rate {
			return a.Rate < b.Rate
		}
		if a.Burst != b.Burst {
			return a.Burst < b.Burst
		}
		if a.ReserveMax != b.ReserveMax {
			return a.ReserveMax < b.ReserveMax
		}
		return a.KeyTemplate < b.KeyTemplate
	})
	return ordered[0], nil
}

// RateManifest is the closed limits.rate object published by a target.
type RateManifest struct {
	Policies   []Policy `json:"policies"`
	PauseGroup []string `json:"pause_group"`
}

// Validate checks a complete target rate object, including pause-group members.
func (r RateManifest) Validate() error {
	seen := make(map[string]struct{}, len(r.Policies))
	for _, p := range r.Policies {
		if err := p.Validate(); err != nil {
			return err
		}
		if _, exists := seen[p.KeyTemplate]; exists {
			return fmt.Errorf("%w: duplicate policy %q", ErrInvalidPolicy, p.KeyTemplate)
		}
		seen[p.KeyTemplate] = struct{}{}
	}
	for _, key := range r.PauseGroup {
		if err := ValidateKeyTemplate(key); err != nil {
			return fmt.Errorf("%w: pause_group: %v", ErrInvalidPolicy, err)
		}
		if _, exists := seen[key]; !exists {
			return fmt.Errorf("%w: pause_group key %q has no policy", ErrInvalidPolicy, key)
		}
	}
	seenPause := make(map[string]struct{}, len(r.PauseGroup))
	for _, key := range r.PauseGroup {
		if _, exists := seenPause[key]; exists {
			return fmt.Errorf("%w: duplicate pause_group key %q", ErrInvalidPolicy, key)
		}
		seenPause[key] = struct{}{}
	}
	return nil
}

// Clone returns an independent manifest value.
func (r RateManifest) Clone() RateManifest {
	policies := append([]Policy(nil), r.Policies...)
	if policies == nil {
		policies = []Policy{}
	}
	return RateManifest{Policies: policies, PauseGroup: append([]string(nil), r.PauseGroup...)}
}

// OperationLimits contains the per-operation values used by acquire, delivery
// accounting and waiting-signal decisions.
type OperationLimits struct {
	HoldMax         time.Duration
	DeferMax        int
	LockMax         int
	WaitSignalAfter time.Duration
	AttemptTimeout  time.Duration
	CallBound       time.Duration
	MaxAttempts     int
	RepeatMax       int
	Backoff         time.Duration
	BackoffMax      time.Duration
}

// DefaultOperationLimits returns the RLM defaults; call sites override only
// fields explicitly present in their operation configuration.
func DefaultOperationLimits() OperationLimits {
	return OperationLimits{HoldMax: DefaultHoldMax, DeferMax: DefaultDeferMax, WaitSignalAfter: DefaultWaitSignalAfter, MaxAttempts: 5}
}

// Validate checks the RLM and EFC ranges. Zero MaxAttempts is normalized by
// WithDefaults and is therefore not treated as an explicit configured value.
func (o OperationLimits) Validate() error {
	if o.HoldMax < 0 || o.HoldMax > 30*time.Second {
		return fmt.Errorf("%w: hold_max %s outside 0..30s", ErrInvalidPolicy, o.HoldMax)
	}
	if o.DeferMax < 0 || o.DeferMax > 5 {
		return fmt.Errorf("%w: defer_max %d outside 0..5", ErrInvalidPolicy, o.DeferMax)
	}
	if o.LockMax < 0 || o.LockMax > 50 {
		return fmt.Errorf("%w: lock_max %d outside 0..50", ErrInvalidPolicy, o.LockMax)
	}
	if o.WaitSignalAfter < 0 || o.WaitSignalAfter > 60*time.Second {
		return fmt.Errorf("%w: wait_signal_after %s outside 0..60s", ErrInvalidPolicy, o.WaitSignalAfter)
	}
	if o.AttemptTimeout < 0 || o.CallBound < 0 || o.Backoff < 0 || o.BackoffMax < 0 {
		return fmt.Errorf("%w: negative operation duration", ErrInvalidPolicy)
	}
	if o.AttemptTimeout != 0 && (o.AttemptTimeout < time.Second || o.AttemptTimeout > 10*time.Minute) {
		return fmt.Errorf("%w: attempt_timeout %s outside 1s..10m", ErrInvalidPolicy, o.AttemptTimeout)
	}
	if o.BackoffMax > 0 && o.BackoffMax < o.Backoff {
		return fmt.Errorf("%w: backoff_max below backoff", ErrInvalidPolicy)
	}
	if o.MaxAttempts < 0 || o.MaxAttempts > 20 || o.RepeatMax < 0 || o.RepeatMax > 10 {
		return fmt.Errorf("%w: invalid attempt or repeat bound", ErrInvalidPolicy)
	}
	return nil
}

// WithDefaults applies defaults only to omitted scalar values. Explicit zero
// HoldMax, DeferMax and WaitSignalAfter retain their normative meanings.
func (o OperationLimits) WithDefaults() OperationLimits {
	if o.MaxAttempts == 0 {
		o.MaxAttempts = 5
	}
	return o
}
