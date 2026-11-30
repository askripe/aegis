package config

import (
	"strings"
	"testing"
)

// TestE41HostGrafanaCopy checks the IF-18 host-side Grafana settings without a token, including
// alias and UID validation.
func TestE41HostGrafanaCopy(t *testing.T) {
	env := map[string]string{"NATS_PASSWORD": "invented-test-password"}
	text := v2YAML + "grafana:\n  base_url: https://grafana.example\n  datasources:\n    vm: {uid: victoria-metrics}\n    loki: {uid: loki}\n"
	c := mustLoadV2(t, text, []Role{RoleHost}, env)
	if c.Host.GrafanaBaseURL != "https://grafana.example" || c.Host.GrafanaDatasources["vm"] != "victoria-metrics" || c.Host.GrafanaDatasources["loki"] != "loki" {
		t.Fatalf("host grafana copy = %q %v", c.Host.GrafanaBaseURL, c.Host.GrafanaDatasources)
	}
	if c := mustLoadV2(t, v2YAML, []Role{RoleHost}, env); len(c.Host.GrafanaDatasources) != 0 {
		t.Fatalf("no copy configured must give no aliases: %v", c.Host.GrafanaDatasources)
	}
	_, err := loadV2ForTest(t, strings.Replace(text, "{uid: loki}", "{uid: 'bad uid'}", 1), []Role{RoleHost}, env)
	wantV2Error(t, err, "grafana.datasources")
	_, err = loadV2ForTest(t, strings.Replace(text, "    loki:", "    "+strings.Repeat("a", 21)+":", 1), []Role{RoleHost}, env)
	wantV2Error(t, err, "grafana.datasources")
}
