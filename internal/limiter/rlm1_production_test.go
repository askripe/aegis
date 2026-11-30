package limiter_test

import (
	"encoding/json"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/effectors/youtrack"
	"github.com/askripe/aegis/internal/limiter"
)

// TestRLM_1_ProductionDefaultPolicies asserts the default policies of RLM-1,
// YTE-12 and PRIM-13 on the tables the binary builds its limiters and
// manifests from: primitive.DefaultRatePolicies (Grafana, metrics, logs, and
// the Grafana-role manifests) and youtrack.DefaultRatePolicies (the YouTrack
// effector configuration default).
func TestRLM_1_ProductionDefaultPolicies(t *testing.T) {
	t.Run("Primitive targets", func(t *testing.T) {
		want := map[string]primitive.RatePolicy{
			"grafana.read":         {Rate: 10, Burst: 20, ReserveMax: 20},
			"grafana.render_panel": {Rate: 0.5, Burst: 2, ReserveMax: 2},
			"metrics.query":        {Rate: 10, Burst: 20, ReserveMax: 20},
			"logs.query_range":     {Rate: 5, Burst: 10, ReserveMax: 10},
			"youtrack.read":        {Rate: 5, Burst: 10, ReserveMax: 10},
			"youtrack.write":       {Rate: 2, Burst: 4, ReserveMax: 4},
		}
		got := primitive.DefaultRatePolicies()
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("primitive defaults = %#v, want %#v", got, want)
		}
		for key, policy := range got {
			converted := limiter.Policy{KeyTemplate: key, Rate: policy.Rate, Burst: policy.Burst, ReserveMax: policy.ReserveMax}
			if err := converted.Validate(); err != nil {
				t.Errorf("default %s is not a valid limiter policy: %v", key, err)
			}
		}
	})

	t.Run("YouTrack target", func(t *testing.T) {
		policies, pauseGroup := youtrack.DefaultRatePolicies()
		want := []limiter.Policy{
			{KeyTemplate: "youtrack.read", Rate: 5, Burst: 10, ReserveMax: 10},
			{KeyTemplate: "youtrack.write", Rate: 2, Burst: 4, ReserveMax: 4},
		}
		if !reflect.DeepEqual(policies, want) || !reflect.DeepEqual(pauseGroup, []string{"youtrack.read", "youtrack.write"}) {
			t.Fatalf("youtrack defaults = %+v %v", policies, pauseGroup)
		}
		if err := (limiter.RateManifest{Policies: policies, PauseGroup: pauseGroup}).Validate(); err != nil {
			t.Fatalf("youtrack default manifest invalid: %v", err)
		}
	})
}

// TestRLM_1_ProductionManifestRateFields asserts the RLM-1 scenario "Manifest
// rate fields" on the manifest the production YouTrack effector publishes
// (youtrack.Effector.Manifest, which cmd/aegis registers through
// registryManifest).
func TestRLM_1_ProductionManifestRateFields(t *testing.T) {
	t.Run("Manifest rate fields", func(t *testing.T) {
		e, err := youtrack.New(youtrack.Config{BaseURL: "http://127.0.0.1:1", ReplicasMax: 3,
			Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		e.SetOwnLogin("aegis-bot")
		manifest := e.Manifest()
		if manifest.ReplicasMax != 3 {
			t.Fatalf("replicas_max = %d, want 3", manifest.ReplicasMax)
		}
		if identity, ok := manifest.Identity.(map[string]any); !ok || !reflect.DeepEqual(identity, map[string]any{"youtrack_login": "aegis-bot"}) {
			t.Fatalf("identity = %#v", manifest.Identity)
		}
		if _, ok := manifest.Gates["aegis_id_field"]; !ok || manifest.Gates["own_user"] != "known" || len(manifest.Gates) != 2 {
			t.Fatalf("gates = %#v", manifest.Gates)
		}
		comment, ok := manifest.Ops["comment"]
		if !ok {
			t.Fatal("comment operation missing")
		}
		limits := comment.Limits
		if !reflect.DeepEqual(limits.RateKeys, []string{"youtrack.write"}) || limits.HoldMax != 2*time.Second || limits.DeferMax != 3 || limits.LockMax != 30 {
			t.Fatalf("comment limits = rate_keys %v hold_max %s defer_max %d lock_max %d, want [youtrack.write] 2s 3 30",
				limits.RateKeys, limits.HoldMax, limits.DeferMax, limits.LockMax)
		}
		wantRate := &effector.RateManifest{
			Policies: []effector.RatePolicy{
				{KeyTemplate: "youtrack.read", Rate: 5, Burst: 10, ReserveMax: 10},
				{KeyTemplate: "youtrack.write", Rate: 2, Burst: 4, ReserveMax: 4},
			},
			PauseGroup: []string{"youtrack.read", "youtrack.write"},
		}
		for name, operation := range manifest.Ops {
			if !reflect.DeepEqual(operation.Limits.Rate, wantRate) {
				t.Errorf("%s limits.rate = %+v, want %+v", name, operation.Limits.Rate, wantRate)
			}
		}
		if got := manifest.Ops["get_issue"].Limits.RateKeys; !reflect.DeepEqual(got, []string{"youtrack.read"}) {
			t.Fatalf("get_issue rate_keys = %v", got)
		}
		// RLM-6 lock_max: the manifests carry fixed values (F-276, F-404): 0 for
		// every read, 30 for comment, 10 (the 20 s write window / 2 s) for
		// every other write.
		for name, operation := range manifest.Ops {
			want := 10
			switch {
			case operation.Class == effector.Read:
				want = 0
			case name == "comment":
				want = 30
			}
			if operation.Limits.LockMax != want {
				t.Errorf("%s lock_max = %d, want %d", name, operation.Limits.LockMax, want)
			}
		}
		encoded, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		for _, field := range []string{"live_count", "live_instances", "instance_count", "replicas_live", "LiveInstances"} {
			if strings.Contains(string(encoded), field) {
				t.Fatalf("manifest carries a live instance count %q: %s", field, encoded)
			}
		}
	})
}
