package limiter

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRLM_1_LimiterKeysAndPolicySource(t *testing.T) {
	t.Run("Operation governed by two keys", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, rate, newMemoryStore(clock.Now), clock, testManifest(
			MustPolicy("grafana.read", 10, 20), MustPolicy("grafana.render_panel", 0.5, 2),
		))
		result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "render-1",
			KeyRequest{Key: "grafana.read"}, KeyRequest{Key: "grafana.render_panel"},
		))
		if err != nil {
			t.Fatal(err)
		}
		if result.Grant == nil || len(result.Grant.Tokens) != 2 {
			t.Fatalf("both keys must be granted before send: %+v", result)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.read")).TokensMilli; got != 19000 {
			t.Fatalf("grafana.read tokens = %d, want 19000", got)
		}
		if got := decodeBucketForTest(t, rate.read(t, "rl.grafana.render_panel")).TokensMilli; got != 1000 {
			t.Fatalf("render tokens = %d, want 1000", got)
		}
	})

	t.Run("Conflicting policies", func(t *testing.T) {
		clock := newFakeClock()
		aPolicy := MustPolicy("grafana.render_panel", 0.5, 2)
		bPolicy := MustPolicy("grafana.render_panel", 1, 4)
		a, _, aLogs := newTestLimiter(t, newMemoryStore(clock.Now), nil, clock, testManifest(aPolicy))
		b, _, bLogs := newTestLimiter(t, newMemoryStore(clock.Now), nil, clock, testManifest(bPolicy))
		for _, l := range []*Limiter{a, b} {
			if err := l.ObservePolicies([]Policy{aPolicy}, []Policy{bPolicy}); err != nil {
				t.Fatal(err)
			}
			if err := l.ObservePolicies([]Policy{bPolicy}, []Policy{aPolicy}); err != nil {
				t.Fatal(err)
			}
			policy, err := l.policyFor("grafana.render_panel")
			if err != nil {
				t.Fatal(err)
			}
			if policy.Rate != 0.5 || policy.Burst != 2 {
				t.Fatalf("strict policy = %+v", policy)
			}
		}
		if got := strings.Count(aLogs.String(), "rate_policy_conflict"); got != 1 {
			t.Fatalf("instance A conflict logs = %d, want 1: %s", got, aLogs.String())
		}
		if got := strings.Count(bLogs.String(), "rate_policy_conflict"); got != 1 {
			t.Fatalf("instance B conflict logs = %d, want 1: %s", got, bLogs.String())
		}
	})

	t.Run("Concurrent policy reconciliation remains strict and logged once", func(t *testing.T) {
		clock := newFakeClock()
		l, _, logs := newTestLimiter(t, newMemoryStore(clock.Now), nil, clock, testManifest(MustPolicy("grafana.render_panel", 1, 4)))
		var wg sync.WaitGroup
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				rate := 0.5
				if i%2 == 0 {
					rate = 1
				}
				if err := l.ObservePolicies([]Policy{MustPolicy("grafana.render_panel", rate, 2)}); err != nil {
					t.Errorf("observe: %v", err)
				}
			}(i)
		}
		wg.Wait()
		policy, err := l.policyFor("grafana.render_panel")
		if err != nil || policy.Rate != 0.5 || policy.Burst != 2 {
			t.Fatalf("policy = %+v, err %v", policy, err)
		}
		if got := strings.Count(logs.String(), "rate_policy_conflict"); got != 1 {
			t.Fatalf("conflict logs = %d, want 1", got)
		}
	})

	// "Manifest rate fields" is asserted on the production YouTrack manifest by
	// TestRLM_1_ProductionManifestRateFields (rlm1_production_test.go).

	t.Run("Measured YouTrack load fits the write policy", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		l, _, _ := newTestLimiter(t, rate, nil, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		for i := 0; i < 150; i++ {
			if i > 0 {
				clock.Advance(24 * time.Second)
			}
			result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "hourly", KeyRequest{Key: "youtrack.write", N: 2}))
			if err != nil || result.Grant == nil {
				t.Fatalf("comment %d refused %+v, err %v", i, result.Refusal, err)
			}
		}
		clock.Advance(2 * time.Second)
		for i := 0; i < 4; i++ {
			result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "burst", KeyRequest{Key: "youtrack.write"}))
			if err != nil || result.Grant == nil {
				t.Fatalf("burst write %d = %+v, %v", i, result, err)
			}
		}
		result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "burst", KeyRequest{Key: "youtrack.write"}))
		if err != nil || result.Refusal == nil || result.Refusal.Reason != ReasonLocalLimit || result.Refusal.Wait != 500*time.Millisecond {
			t.Fatalf("fifth write in one burst = %+v, %v", result, err)
		}
	})

	t.Run("Key and policy boundaries", func(t *testing.T) {
		validKeys := []string{"a.b", "youtrack.issue.iti-42", "a123.b_c.x-y_z"}
		for _, key := range validKeys {
			if err := ValidateKey(key); err != nil {
				t.Errorf("valid key %q: %v", key, err)
			}
		}
		invalidKeys := []string{"", "A.b", "a.B", "a", "a.b.c.d", "a.b.", "a.b/issue", "1a.b"}
		for _, key := range invalidKeys {
			if err := ValidateKey(key); err == nil {
				t.Errorf("invalid key %q accepted", key)
			}
		}
		issuePolicy := MustPolicy("youtrack.issue.<sub>", 2, 4)
		if !issuePolicy.Matches("youtrack.issue.iti-42") {
			t.Fatal("youtrack.issue.<sub> does not govern youtrack.issue.iti-42")
		}
		for _, key := range []string{"youtrack.issue.ITI-42", "youtrack.issue.has.dot", "youtrack.issue.", "youtrack.issue", "youtrack.write.iti-42"} {
			if issuePolicy.Matches(key) {
				t.Errorf("youtrack.issue.<sub> governs %q", key)
			}
		}
		if MustPolicy("grafana.read", 10, 20).Matches("grafana.read.unexpected") {
			t.Fatal("concrete template governs a key with a sub")
		}
		for _, template := range []string{"<sub>.write", "youtrack.<sub>", "a.b.<sub>.<sub>", "a.b.<bad>", "a.b.prefix<sub>"} {
			if err := ValidateKeyTemplate(template); err == nil {
				t.Errorf("invalid template %q accepted", template)
			}
		}
		for _, policy := range []Policy{
			MustPolicy("a.b", 0.001, 1, 0), MustPolicy("a.b", 1000, 1000, 1000),
		} {
			if err := policy.Validate(); err != nil {
				t.Errorf("boundary policy rejected: %v", err)
			}
		}
		invalidPolicies := []Policy{
			{KeyTemplate: "a.b", Rate: 0.0009, Burst: 1}, {KeyTemplate: "a.b", Rate: 1001, Burst: 1},
			{KeyTemplate: "a.b", Rate: 1, Burst: 0}, {KeyTemplate: "a.b", Rate: 1, Burst: 1001},
			{KeyTemplate: "a.b", Rate: 1, Burst: 1, ReserveMax: -1}, {KeyTemplate: "a.b", Rate: 1, Burst: 1, ReserveMax: 1001},
		}
		for _, policy := range invalidPolicies {
			if err := policy.Validate(); err == nil {
				t.Errorf("invalid policy accepted: %+v", policy)
			}
		}
		limits := DefaultOperationLimits()
		limits.HoldMax = 30 * time.Second
		limits.DeferMax = 5
		if err := limits.Validate(); err != nil {
			t.Fatal(err)
		}
		limits.HoldMax++
		if err := limits.Validate(); err == nil {
			t.Fatal("hold_max above 30s accepted")
		}
		limits = DefaultOperationLimits()
		limits.LockMax = 50
		if err := limits.Validate(); err != nil {
			t.Fatalf("lock_max 50 rejected: %v", err)
		}
		limits.LockMax = 51
		if err := limits.Validate(); err == nil {
			t.Fatal("lock_max above 50 accepted")
		}
		limits = DefaultOperationLimits()
		limits.DeferMax = 6
		if err := limits.Validate(); err == nil {
			t.Fatal("defer_max above 5 accepted")
		}
	})

	// "Operation without rate keys has no limiter wait": a manifest operation
	// with hold_max but no rate keys, or with null rate_keys, is rejected by the
	// production manifest reader (internal/registry.TestREG3EffectorManifest,
	// subtests hold_without_keys and null_rate_keys). The empty-gates and
	// empty-policies wire forms of the deleted target-metadata builder have no
	// production writer (F-401).

	t.Run("Inherited operation and pause-group bounds", func(t *testing.T) {
		for name, limits := range map[string]OperationLimits{
			"attempts above twenty":  {MaxAttempts: 21},
			"attempt timeout short":  {AttemptTimeout: 500 * time.Millisecond},
			"attempt timeout long":   {AttemptTimeout: 11 * time.Minute},
			"backoff cap below base": {Backoff: 2 * time.Second, BackoffMax: time.Second},
		} {
			t.Run(name, func(t *testing.T) {
				if err := limits.Validate(); err == nil {
					t.Fatalf("invalid limits accepted: %+v", limits)
				}
			})
		}
		manifest := RateManifest{Policies: youtrackTestPolicies(), PauseGroup: []string{"youtrack.read", "youtrack.read"}}
		if err := manifest.Validate(); err == nil {
			t.Fatal("duplicate pause-group member accepted")
		}
	})

	t.Run("Constructor and manifest boundaries", func(t *testing.T) {
		clock := newFakeClock()
		rate := newMemoryStore(clock.Now)
		manifest := testManifest(MustPolicy("grafana.read", 10, 20))
		valid := Config{Instance: "instance-a", Target: "grafana", RateStore: rate, Rate: manifest}
		l, err := New(valid)
		if err != nil || l.replicasMax != 3 || l.Metrics() == nil {
			t.Fatalf("default constructor = %+v, %v", l, err)
		}
		for _, mutate := range []func(*Config){
			func(c *Config) { c.Instance = "INVALID" },
			func(c *Config) { c.Target = "" },
			func(c *Config) { c.RateStore = nil },
			func(c *Config) { c.ReplicasMax = 65 },
			func(c *Config) { c.Rate.Policies = append(c.Rate.Policies, c.Rate.Policies[0]) },
		} {
			cfg := valid
			mutate(&cfg)
			if _, err := New(cfg); err == nil {
				t.Errorf("invalid constructor accepted: %+v", cfg)
			}
		}
		limited := valid
		limited.ReplicasMax = 64
		if l, err := New(limited); err != nil || l.replicasMax != 64 {
			t.Fatalf("replicas_max 64 = %+v, %v", l, err)
		}
		if _, err := StrictestPolicy(nil); err == nil {
			t.Fatal("empty strictest policy accepted")
		}
		if _, err := NewPolicy("grafana.read", 10, 20, 1, 2); err == nil {
			t.Fatal("multiple reserve_max values accepted")
		}
		for _, key := range []string{"INVALID", "youtrack.issue.ITI-42", "grafana.read.has.dot"} {
			result, err := l.Acquire(context.Background(), testAcquireRequest(clock, "invalid-key", KeyRequest{Key: key}))
			if !errors.Is(err, ErrInvalidPolicy) || result.Grant != nil {
				t.Errorf("acquire of invalid key %q = %+v, %v", key, result, err)
			}
		}
		if len(rate.entries) != 0 {
			t.Fatalf("invalid keys wrote rate records: %v", rate.entries)
		}
	})
}
