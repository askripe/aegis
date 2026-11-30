package config

import (
	"strings"
	"testing"
)

// TestF295DatasourceAliasLimit covers the configuration half of the owner's
// answer E-35/E-36 for F-295: a grafana.datasources alias is at most 20
// characters, so its gate name datasource_<alias> fits REG-3.
func TestF295DatasourceAliasLimit(t *testing.T) {
	env := map[string]string{PasswordEnv: "test-nats-password", GrafanaTokenEnv: "invented-test-token"}
	for _, tc := range []struct {
		alias string
		ok    bool
	}{{strings.Repeat("a", 20), true}, {strings.Repeat("a", 21), false}} {
		content := strings.Replace(grafanaConfigYAML(), "    vm:\n      uid: test_uid-1\n", "    "+tc.alias+":\n      uid: test_uid-1\n", 1)
		_, err := loadV2ForTest(t, content, []Role{EffectorRole("grafana")}, env)
		if tc.ok && err != nil {
			t.Fatalf("alias of %d characters must load: %v", len(tc.alias), err)
		}
		if !tc.ok {
			wantV2Error(t, err, "grafana.datasources")
		}
	}
}
