package youtrack

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/limiter"
)

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// TestRLM_1_PoliciesComeFromTheEffectorConfiguration checks that the rate
// policies and pause group of the configuration (with the YTE-12 defaults when
// unset) build both the shared limiter and every published manifest, and that
// an invalid declaration is rejected under RLM-1 (F-267).
func TestRLM_1_PoliciesComeFromTheEffectorConfiguration(t *testing.T) {
	t.Run("Defaults build limiter and manifest", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate })
		manifest := e.Limiter().RateManifest()
		if len(manifest.Policies) != 2 || manifest.PauseGroup == nil {
			t.Fatalf("limiter manifest = %+v", manifest)
		}
		byTemplate := map[string]limiter.Policy{}
		for _, policy := range manifest.Policies {
			byTemplate[policy.KeyTemplate] = policy
		}
		if read := byTemplate[ReadRateKey]; read.Rate != 5 || read.Burst != 10 || read.ReserveMax != 10 {
			t.Fatalf("default read policy = %+v", read)
		}
		if write := byTemplate[WriteRateKey]; write.Rate != 2 || write.Burst != 4 || write.ReserveMax != 4 {
			t.Fatalf("default write policy = %+v", write)
		}
		if len(manifest.PauseGroup) != 2 || manifest.PauseGroup[0] != ReadRateKey || manifest.PauseGroup[1] != WriteRateKey {
			t.Fatalf("default pause group = %v", manifest.PauseGroup)
		}
		published := e.Manifest().Ops["comment"].Limits.Rate
		if published == nil || len(published.Policies) != 2 {
			t.Fatalf("published rate = %+v", published)
		}
		for _, policy := range published.Policies {
			if policy.KeyTemplate == WriteRateKey && (policy.Rate != 2 || policy.Burst != 4 || policy.ReserveMax != 4) {
				t.Fatalf("published write policy = %+v", policy)
			}
		}
		if len(published.PauseGroup) != 2 {
			t.Fatalf("published pause group = %v", published.PauseGroup)
		}
	})

	t.Run("Configured policies replace the defaults everywhere", func(t *testing.T) {
		rig := newTestRig(t)
		policies, pauseGroup := DefaultRatePolicies()
		policies[1].Rate = 1
		policies[1].Burst = 3
		e := rig.effector(t, func(cfg *Config) {
			cfg.Rate = rig.rate
			cfg.RatePolicies = policies
			cfg.PauseGroup = pauseGroup
		})
		for _, policy := range e.Limiter().RateManifest().Policies {
			if policy.KeyTemplate == WriteRateKey && (policy.Rate != 1 || policy.Burst != 3) {
				t.Fatalf("limiter write policy = %+v", policy)
			}
		}
		for _, policy := range e.Manifest().Ops["comment"].Limits.Rate.Policies {
			if policy.KeyTemplate == WriteRateKey && (policy.Rate != 1 || policy.Burst != 3) {
				t.Fatalf("published write policy = %+v", policy)
			}
		}
	})

	t.Run("Invalid policies are rejected", func(t *testing.T) {
		rig := newTestRig(t)
		policies, _ := DefaultRatePolicies()
		policies[0].Burst = 0
		if _, err := New(Config{BaseURL: rig.server.URL(), Effects: rig.effects, Rate: rig.rate,
			RatePolicies: policies, Logger: discardLogger()}); err == nil || !strings.Contains(err.Error(), "burst") {
			t.Fatalf("invalid burst accepted: %v", err)
		}
	})
}
