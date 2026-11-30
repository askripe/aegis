package config

import (
	"reflect"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectors/primitive"
)

// TestIF20DatasourceKindKeyIsNotPartOfTheContract pins IF-20's scenario
// "Datasource kind key is not part of the contract": with
// grafana.datasources.vm.uid set, a grafana.datasources.vm.type: metrics key and
// a preflight logs_selector key (both at effectors.preflight, as the scenario
// writes it, and at the v2 effector's top-level preflight block) are ignored as
// unknown keys, so the loaded effector configuration equals the one loaded
// without them, and the kind of alias vm is derived only from the templates
// registered for it (PRIM-24 registration, PRIM-20 probe usage through
// TemplateRegistry.DatasourceKinds, the map Preflight.runGrafana probes).
// Additional datasources with a type live in a variables module, not in the
// effector configuration (owner answer E-41).
func TestIF20DatasourceKindKeyIsNotPartOfTheContract(t *testing.T) {
	env := map[string]string{PasswordEnv: "test-nats-password", GrafanaTokenEnv: "invented-test-token"}
	roles := []Role{EffectorRole("grafana")}
	base := grafanaConfigYAML()
	withKeys := strings.Replace(base, "    vm:\n      uid: test_uid-1\n", "    vm:\n      uid: test_uid-1\n      type: metrics\n", 1)
	if withKeys == base {
		t.Fatal("fixture lost the grafana.datasources.vm block")
	}
	withKeys += "preflight:\n  logs_selector: '{job=\"aegis\"}'\n"
	if !strings.Contains(withKeys, "\neffectors:\n") {
		withKeys += "effectors:\n  preflight:\n    logs_selector: '{job=\"aegis\"}'\n"
	} else {
		withKeys = strings.Replace(withKeys, "\neffectors:\n", "\neffectors:\n  preflight:\n    logs_selector: '{job=\"aegis\"}'\n", 1)
	}

	plain := mustLoadV2(t, base, roles, env)
	extended, err := loadV2ForTest(t, withKeys, roles, env)
	if err != nil {
		t.Fatalf("a datasource type key and a logs_selector key must be ignored as unknown keys, got %v", err)
	}
	if extended.Effector == nil || extended.Effector.Grafana == nil {
		t.Fatalf("grafana effector configuration missing: %+v", extended.Effector)
	}
	if got := extended.Effector.Grafana.Datasources; !reflect.DeepEqual(got, map[string]string{"vm": "test_uid-1"}) {
		t.Fatalf("datasources = %v, want exactly map[vm:test_uid-1]", got)
	}
	if !reflect.DeepEqual(extended.Effector.Grafana, plain.Effector.Grafana) {
		t.Fatalf("grafana configuration with ignored keys = %+v, want %+v", extended.Effector.Grafana, plain.Effector.Grafana)
	}
	if !reflect.DeepEqual(extended.Effector.Preflight, plain.Effector.Preflight) || !reflect.DeepEqual(extended.Effector.Operations, plain.Effector.Operations) {
		t.Fatalf("preflight/operations with ignored keys = %+v %+v, want %+v %+v",
			extended.Effector.Preflight, extended.Effector.Operations, plain.Effector.Preflight, plain.Effector.Operations)
	}

	t.Run("kind_follows_registered_templates", func(t *testing.T) {
		templates := primitive.NewTemplateRegistry(extended.Effector.Grafana.Datasources)
		if got := templates.DatasourceKinds(); len(got) != 0 {
			t.Fatalf("kinds before any registration = %v, want none (the configured type key gives no kind)", got)
		}
		// The configured type says metrics; the only registered template is logs.
		if err := templates.Register(primitive.Template{ID: "enrich.default.logs-tail", Kind: "logs", Datasource: "vm", Text: `{namespace={{value:namespace}}}`}); err != nil {
			t.Fatal(err)
		}
		if got, want := templates.DatasourceKinds(), map[string]map[string]bool{"vm": {"logs": true}}; !reflect.DeepEqual(got, want) {
			t.Fatalf("kinds = %v, want %v", got, want)
		}
		if err := templates.Register(primitive.Template{ID: "enrich.default.latency", Kind: "metrics", Datasource: "vm", Text: `up{namespace={{value:namespace}}}`}); err != nil {
			t.Fatal(err)
		}
		if got, want := templates.DatasourceKinds(), map[string]map[string]bool{"vm": {"logs": true, "metrics": true}}; !reflect.DeepEqual(got, want) {
			t.Fatalf("kinds = %v, want %v", got, want)
		}
	})
}
