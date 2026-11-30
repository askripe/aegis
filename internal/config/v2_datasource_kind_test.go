package config

import (
	"reflect"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectors/primitive"
)

// TestIF20DatasourceKindKeyIsNotPartOfTheContract verifies the IF-18 role configuration boundary.
// The configured UID determines the datasource; unrecognized keys are ignored.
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
