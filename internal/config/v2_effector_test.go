package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeCredential(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "credential")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func grafanaConfigYAML() string {
	content := strings.Replace(v2YAML, "target: youtrack", "target: grafana", 1)
	content = strings.Replace(content, "effectors:\n  youtrack:\n    comment:\n      concurrency: 2\n", "", 1)
	return content + `grafana:
  base_url: http://127.0.0.1:19090
  org_id: 1
  datasources:
    vm:
      uid: test_uid-1
`
}

func TestIF18EffectorCredentialSources(t *testing.T) {
	t.Run("YouTrack file wins and environment is read once", func(t *testing.T) {
		path := writeCredential(t, "secret-file-value\n")
		content := setV2Scalar(t, v2YAML, "youtrack.token_file", path)
		reads := 0
		pathConfig := writeV2Config(t, content)
		c, err := LoadV2(pathConfig, []Role{EffectorRole("youtrack")}, func(key string) string {
			if key == TokenEnv {
				reads++
				return "secret-token-value"
			}
			return "test-nats-password"
		})
		if err != nil {
			t.Fatal(err)
		}
		if reads != 1 || c.Effector.YouTrack.Token != "secret-file-value" || c.Effector.YouTrack.TokenFile != path {
			t.Fatalf("token sources: reads %d, config %+v", reads, c.Effector.YouTrack)
		}
	})

	t.Run("invalid YouTrack file never exposes contents", func(t *testing.T) {
		path := writeCredential(t, "bad-first-line\nbad-second-line")
		content := setV2Scalar(t, v2YAML, "youtrack.token_file", path)
		_, err := loadV2ForTest(t, content, []Role{EffectorRole("youtrack")}, map[string]string{PasswordEnv: "test-nats-password", TokenEnv: "secret-token-value"})
		if err == nil || !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid token file error = %v", err)
		}
		for _, canary := range []string{"bad-first-line", "bad-second-line", "secret-token-value"} {
			if strings.Contains(err.Error(), canary) {
				t.Fatalf("error exposes %q: %v", canary, err)
			}
		}
	})

	t.Run("Grafana defaults and required inputs", func(t *testing.T) {
		env := map[string]string{PasswordEnv: "test-nats-password", GrafanaTokenEnv: "secret-token-value"}
		c := mustLoadV2(t, grafanaConfigYAML(), []Role{EffectorRole("grafana")}, env)
		if c.Effector.Grafana.RenderScale != 1 || c.Effector.Grafana.OrgID != 1 || c.Effector.Grafana.Datasources["vm"] != "test_uid-1" || c.Effector.Grafana.Token != "secret-token-value" {
			t.Fatalf("Grafana configuration = %+v", c.Effector.Grafana)
		}
		for _, tc := range []struct{ key, value, want string }{
			{"grafana.base_url", "", "grafana.base_url"},
			{"grafana.org_id", "0", "grafana.org_id"},
			{"grafana.datasources.vm.uid", "", "grafana.datasources.vm.uid"},
			{"grafana.datasources.vm.uid", "bad uid", "grafana.datasources.vm.uid"},
			{"grafana.datasources.Bad.uid", "valid", "grafana.datasources.Bad"},
			{"grafana.render_scale", "0", "grafana.render_scale"},
			{"grafana.render_scale", "4", "grafana.render_scale"},
		} {
			content := setV2Scalar(t, grafanaConfigYAML(), tc.key, tc.value)
			_, err := loadV2ForTest(t, content, []Role{EffectorRole("grafana")}, env)
			wantV2Error(t, err, tc.want)
		}
		for _, value := range []string{"1", "3"} {
			content := setV2Scalar(t, grafanaConfigYAML(), "grafana.render_scale", value)
			if _, err := loadV2ForTest(t, content, []Role{EffectorRole("grafana")}, env); err != nil {
				t.Errorf("render scale %s: %v", value, err)
			}
		}
	})

	t.Run("Grafana operation without token names both sources", func(t *testing.T) {
		_, err := loadV2ForTest(t, grafanaConfigYAML(), []Role{EffectorRole("grafana")}, map[string]string{PasswordEnv: "test-nats-password"})
		wantV2Error(t, err, GrafanaTokenEnv, "grafana.token_file")
	})

	t.Run("Grafana file wins", func(t *testing.T) {
		path := writeCredential(t, "secret-file-value")
		content := setV2Scalar(t, grafanaConfigYAML(), "grafana.token_file", path)
		content = strings.Replace(content, "target: grafana", "target: metrics", 1)
		c := mustLoadV2(t, content, []Role{EffectorRole("metrics")}, map[string]string{PasswordEnv: "test-nats-password", GrafanaTokenEnv: "secret-token-value"})
		if c.Effector.Grafana.Token != "secret-file-value" || c.Effector.Target != "metrics" {
			t.Fatalf("Grafana token source = %+v", c.Effector.Grafana)
		}
	})

	t.Run("preflight is optional and bounded", func(t *testing.T) {
		env := map[string]string{PasswordEnv: "test-nats-password", TokenEnv: "secret-token-value"}
		for _, value := range []string{"1m", "1h"} {
			content := setV2Scalar(t, v2YAML, "preflight_interval", value)
			loaded, err := loadV2ForTest(t, content, []Role{EffectorRole("youtrack")}, env)
			if err != nil {
				t.Errorf("preflight interval %s: %v", value, err)
				continue
			}
			want, _ := time.ParseDuration(value)
			if got := loaded.Effector.Preflight.Interval; got != want {
				t.Errorf("preflight_interval %s loaded as %s, want %s", value, got, want)
			}
		}
		for _, value := range []string{"59s", "61m"} {
			content := setV2Scalar(t, v2YAML, "preflight_interval", value)
			_, err := loadV2ForTest(t, content, []Role{EffectorRole("youtrack")}, env)
			wantV2Error(t, err, "preflight_interval")
		}
		content := setV2Scalar(t, v2YAML, "preflight.panel_id", "0")
		_, err := loadV2ForTest(t, content, []Role{EffectorRole("youtrack")}, env)
		wantV2Error(t, err, "preflight.panel_id")

		content = setV2Scalar(t, v2YAML, "preflight.dashboard_uid", "dashboard-7")
		content = setV2Scalar(t, content, "preflight.panel_id", "4")
		content = setV2Scalar(t, content, "preflight.youtrack_issue", "SRE-123")
		loaded := mustLoadV2(t, content, []Role{EffectorRole("youtrack")}, env)
		if loaded.Effector.Preflight.DashboardUID != "dashboard-7" || loaded.Effector.Preflight.PanelID != 4 || loaded.Effector.Preflight.YouTrackIssue != "SRE-123" {
			t.Fatalf("preflight settings = %+v", loaded.Effector.Preflight)
		}

		// The former nested interval spelling is unknown and cannot replace the
		// v2 top-level preflight_interval contract.
		content = setV2Scalar(t, v2YAML, "preflight.interval", "61m")
		loaded = mustLoadV2(t, content, []Role{EffectorRole("youtrack")}, env)
		if loaded.Effector.Preflight.Interval != 5*time.Minute {
			t.Fatalf("unknown preflight.interval replaced the default: %s", loaded.Effector.Preflight.Interval)
		}
	})

	t.Run("YouTrack operation bounds", func(t *testing.T) {
		env := map[string]string{PasswordEnv: "test-nats-password", TokenEnv: "secret-token-value"}
		for _, tc := range []struct{ key, value string }{
			{"youtrack.create_grace", "9s"}, {"youtrack.create_grace", "301s"}, {"youtrack.repeat_max", "11"},
		} {
			content := setV2Scalar(t, v2YAML, tc.key, tc.value)
			_, err := loadV2ForTest(t, content, []Role{EffectorRole("youtrack")}, env)
			wantV2Error(t, err, tc.key)
		}
		content := setV2Scalar(t, v2YAML, "youtrack.create_grace", "10s")
		content = setV2Scalar(t, content, "youtrack.repeat_max", "0")
		content = setV2Scalar(t, content, "youtrack.projects", "[ITI, OPS]")
		c := mustLoadV2(t, content, []Role{EffectorRole("youtrack")}, env)
		if c.Effector.YouTrack.CreateGrace != 10*time.Second || c.Effector.YouTrack.RepeatMax != 0 || len(c.Effector.YouTrack.Projects) != 2 {
			t.Fatalf("YouTrack bounds = %+v", c.Effector.YouTrack)
		}
		content = setV2Scalar(t, content, "youtrack.projects", "[lower]")
		_, err := loadV2ForTest(t, content, []Role{EffectorRole("youtrack")}, env)
		wantV2Error(t, err, "youtrack.projects")
	})

	t.Run("dryrun requires no external credential", func(t *testing.T) {
		content := strings.Replace(v2YAML, "target: youtrack", "target: dryrun", 1)
		path := writeV2Config(t, content)
		c, err := LoadV2(path, []Role{EffectorRole("dryrun")}, func(key string) string {
			if key != PasswordEnv {
				t.Fatalf("dryrun requested external credential %s", key)
			}
			return "test-nats-password"
		})
		if err != nil || c.Effector.Target != "dryrun" || c.Effector.YouTrack != nil || c.Effector.Grafana != nil {
			t.Fatalf("dryrun configuration = %+v, %v", c.Effector, err)
		}
	})
}

func TestIF18IngressCredentialFiles(t *testing.T) {
	t.Run("named header secret is loaded at startup", func(t *testing.T) {
		path := writeCredential(t, "secret-file-value\n")
		content := strings.Replace(v2YAML, "kind: none", "kind: header\n        header: X-Aegis-Token\n        secret_files:\n          operator: "+path, 1)
		c := mustLoadV2(t, content, []Role{RoleIngress}, map[string]string{PasswordEnv: "test-nats-password"})
		source := c.Ingress.Sources["youtrack"]
		if source.AuthHeader != "X-Aegis-Token" || source.Secrets["operator"] != "secret-file-value" || source.SecretFiles["operator"] != path {
			t.Fatalf("source credentials = %+v", source)
		}
	})

	t.Run("bearer and basic accept named files", func(t *testing.T) {
		for _, kind := range []string{"bearer", "basic"} {
			path := writeCredential(t, "secret-file-value")
			content := strings.Replace(v2YAML, "kind: none", "kind: "+kind+"\n        secret_files:\n          operator: "+path, 1)
			if _, err := loadV2ForTest(t, content, []Role{RoleIngress}, map[string]string{PasswordEnv: "test-nats-password"}); err != nil {
				t.Errorf("auth kind %s: %v", kind, err)
			}
		}
	})

	t.Run("invalid credential files are safe errors", func(t *testing.T) {
		for _, tc := range []struct{ name, content string }{
			{"empty", ""},
			{"multiline", "bad-first-line\nbad-second-line"},
			{"newline only", "\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				path := writeCredential(t, tc.content)
				content := strings.Replace(v2YAML, "kind: none", "kind: bearer\n        secret_files:\n          operator: "+path, 1)
				_, err := loadV2ForTest(t, content, []Role{RoleIngress}, map[string]string{PasswordEnv: "test-nats-password"})
				wantV2Error(t, err, "ingress.sources.youtrack.auth.secret_files.operator")
				if strings.Contains(err.Error(), "bad-first-line") || strings.Contains(err.Error(), "bad-second-line") {
					t.Fatalf("credential error exposes contents: %v", err)
				}
			})
		}
		content := strings.Replace(v2YAML, "kind: none", "kind: bearer\n        secret_files:\n          operator: relative/path", 1)
		_, err := loadV2ForTest(t, content, []Role{RoleIngress}, map[string]string{PasswordEnv: "test-nats-password"})
		wantV2Error(t, err, "secret_files.operator", "absolute path")
	})

	t.Run("header name and max body validation", func(t *testing.T) {
		path := writeCredential(t, "secret-file-value")
		content := strings.Replace(v2YAML, "kind: none", "kind: header\n        header: \"Bad:Header\"\n        secret_files:\n          operator: "+path, 1)
		_, err := loadV2ForTest(t, content, []Role{RoleIngress}, map[string]string{PasswordEnv: "test-nats-password"})
		wantV2Error(t, err, "ingress.sources.youtrack.auth.header")
		content = setV2Scalar(t, v2YAML, "ingress.sources.youtrack.max_body", "0")
		_, err = loadV2ForTest(t, content, []Role{RoleIngress}, map[string]string{PasswordEnv: "test-nats-password"})
		wantV2Error(t, err, "ingress.sources.youtrack.max_body")
	})
}

func TestIF18RequiredKeysAndForms(t *testing.T) {
	for _, tc := range []struct {
		key   string
		roles []Role
	}{
		{"nats.url", []Role{RoleHost}}, {"nats.user", []Role{RoleHost}}, {"nats.stream", []Role{RoleHost}},
		{"admin.listen", []Role{RoleHost}}, {"nats.kv_bucket", []Role{RoleHost}},
		{"nats.records_bucket", []Role{RoleHost}}, {"procedures.dir", []Role{RoleHost}},
		{"http.listen", []Role{RoleIngress}}, {"effector.target", []Role{EffectorRole("youtrack")}},
	} {
		t.Run("missing "+tc.key, func(t *testing.T) {
			content := setV2Scalar(t, v2YAML, tc.key, "")
			_, err := loadV2ForTest(t, content, tc.roles, map[string]string{PasswordEnv: "test-nats-password", TokenEnv: "secret-token-value"})
			wantV2Error(t, err, tc.key)
		})
	}
	for _, tc := range []struct{ key, value string }{
		{"nats.url", "http://secret-config-value:4222"},
		{"nats.url", "nats://:4222"},
		{"admin.listen", "bad-listener"},
		{"http.listen", ":65536"},
		{"youtrack.base_url", "ftp://secret-config-value"},
		{"ingress.subject_prefix", "other."},
		{"host.mode", "other"},
		{"ingress.sources.youtrack.auth.kind", "unknown"},
	} {
		t.Run("invalid "+tc.key+" "+tc.value, func(t *testing.T) {
			content := setV2Scalar(t, v2YAML, tc.key, tc.value)
			roles := []Role{RoleHost}
			if strings.HasPrefix(tc.key, "http.") || strings.HasPrefix(tc.key, "ingress.") {
				roles = []Role{RoleIngress}
			}
			if strings.HasPrefix(tc.key, "youtrack.") {
				roles = []Role{EffectorRole("youtrack")}
			}
			_, err := loadV2ForTest(t, content, roles, map[string]string{PasswordEnv: "test-nats-password", TokenEnv: "secret-token-value"})
			wantV2Error(t, err, tc.key)
		})
	}
}
