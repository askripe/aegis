package config

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

const v2YAML = `nats:
  url: nats://nats-test.invalid:4222
  user: core
  stream: AEGIS
  kv_bucket: aegis
  records_bucket: aegis_records
http:
  listen: "127.0.0.1:0"
admin:
  listen: "127.0.0.1:0"
procedures:
  dir: /etc/aegis/procedures
youtrack:
  base_url: http://127.0.0.1:18080
effector:
  target: youtrack
effectors:
  youtrack:
    comment:
      concurrency: 2
ingress:
  sources:
    youtrack:
      auth:
        kind: none
`

func v2Env(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

func writeV2Config(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "aegis.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func loadV2ForTest(t *testing.T, content string, roles []Role, env map[string]string) (V2Config, error) {
	t.Helper()
	return LoadV2(writeV2Config(t, content), roles, v2Env(env))
}

func mustLoadV2(t *testing.T, content string, roles []Role, env map[string]string) V2Config {
	t.Helper()
	c, err := loadV2ForTest(t, content, roles, env)
	if err != nil {
		t.Fatalf("LoadV2: %v", err)
	}
	return c
}

func wantV2Error(t *testing.T, err error, keys ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("LoadV2 succeeded, want error naming %v", keys)
	}
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("error %v does not wrap ErrInvalid", err)
	}
	for _, key := range keys {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not name %s", err, key)
		}
	}
	for _, canary := range []string{"secret-config-value", "secret-token-value", "secret-file-value", "test-nats-password"} {
		if strings.Contains(err.Error(), canary) {
			t.Errorf("error %q exposes %s", err, canary)
		}
	}
}

func TestIF18RoleAwareConfiguration(t *testing.T) {
	t.Run("host without YouTrack token", func(t *testing.T) {
		var requested []string
		path := writeV2Config(t, v2YAML)
		c, err := LoadV2(path, []Role{RoleHost}, func(key string) string {
			requested = append(requested, key)
			if key == PasswordEnv {
				return "test-nats-password"
			}
			t.Fatalf("host requested external credential %s", key)
			return ""
		})
		if err != nil {
			t.Fatalf("host LoadV2: %v", err)
		}
		if !reflect.DeepEqual(requested, []string{PasswordEnv}) {
			t.Fatalf("environment reads = %v, want only NATS_PASSWORD", requested)
		}
		if c.Host == nil || c.Ingress != nil || c.Effector != nil || c.NATS.Password != "test-nats-password" {
			t.Fatalf("unexpected role configuration: %+v", c)
		}
	})

	t.Run("two hosts with one configuration", func(t *testing.T) {
		path := writeV2Config(t, v2YAML)
		env := v2Env(map[string]string{PasswordEnv: "test-nats-password"})
		first, err := LoadV2(path, []Role{RoleHost}, env)
		if err != nil {
			t.Fatal(err)
		}
		second, err := LoadV2(path, []Role{RoleHost}, env)
		if err != nil {
			t.Fatalf("second host was rejected: %v", err)
		}
		if !reflect.DeepEqual(first, second) {
			t.Fatalf("identical startup inputs differ:\nfirst %+v\nsecond %+v", first, second)
		}
	})

	t.Run("ingress source without secret", func(t *testing.T) {
		content := strings.Replace(v2YAML, "kind: none", "kind: header\n        header: X-Aegis-Token", 1)
		_, err := loadV2ForTest(t, content, []Role{RoleIngress}, map[string]string{PasswordEnv: "test-nats-password"})
		wantV2Error(t, err, "ingress.sources.youtrack.auth.secret_files")
	})

	t.Run("required NATS secret is missing", func(t *testing.T) {
		_, err := loadV2ForTest(t, v2YAML+"extra: secret-config-value\n", []Role{RoleHost}, nil)
		wantV2Error(t, err, PasswordEnv)
	})

	t.Run("required effector secret is missing", func(t *testing.T) {
		content := strings.Replace(v2YAML, "http://127.0.0.1:18080", "http://secret-config-value:18080", 1)
		_, err := loadV2ForTest(t, content, []Role{EffectorRole("youtrack")}, map[string]string{PasswordEnv: "test-nats-password"})
		wantV2Error(t, err, TokenEnv, "youtrack.token_file")
	})

	t.Run("URLs and listener are valid", func(t *testing.T) {
		content := strings.Replace(v2YAML, "nats://nats-test.invalid:4222", "tls://nats-test.invalid:4222", 1)
		ingress := mustLoadV2(t, content, []Role{RoleIngress}, map[string]string{PasswordEnv: "test-nats-password"})
		if ingress.Ingress.HTTPListen != "127.0.0.1:0" || ingress.NATS.URL != "tls://nats-test.invalid:4222" {
			t.Fatalf("valid listener or NATS URL not retained: %+v", ingress)
		}
		effector := mustLoadV2(t, content, []Role{EffectorRole("youtrack")}, map[string]string{PasswordEnv: "test-nats-password", TokenEnv: "secret-token-value"})
		if effector.Effector.YouTrack.BaseURL != "http://127.0.0.1:18080" {
			t.Fatalf("valid effector URL not retained: %+v", effector.Effector.YouTrack)
		}
	})

	t.Run("combined roles retain independent sections", func(t *testing.T) {
		roles, err := ParseRoles("ingress,host,effector:youtrack,host")
		if err != nil {
			t.Fatal(err)
		}
		c := mustLoadV2(t, v2YAML, roles, map[string]string{PasswordEnv: "test-nats-password", TokenEnv: "secret-token-value"})
		if c.Ingress == nil || c.Host == nil || c.Effector == nil || c.Registry == nil {
			t.Fatalf("combined configuration lost a role: %+v", c)
		}
		if c.Host.Enable[0] != "*" || c.Effector.Target != "youtrack" || c.Ingress.SubjectPrefix != "aegis." {
			t.Fatalf("combined role contracts changed: %+v", c)
		}
	})

	t.Run("configuration is startup only", func(t *testing.T) {
		path := writeV2Config(t, v2YAML)
		env := v2Env(map[string]string{PasswordEnv: "test-nats-password"})
		before, err := LoadV2(path, []Role{RoleHost}, env)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(strings.Replace(v2YAML, "aegis_records", "changed_records", 1)), 0o600); err != nil {
			t.Fatal(err)
		}
		if before.Host.RecordsBucket != "aegis_records" {
			t.Fatalf("loaded configuration changed after file write: %+v", before.Host)
		}
		after, err := LoadV2(path, []Role{RoleHost}, env)
		if err != nil {
			t.Fatal(err)
		}
		if after.Host.RecordsBucket != "changed_records" {
			t.Fatalf("restart did not read changed configuration: %+v", after.Host)
		}
	})

	t.Run("unknown keys and former enablement are ignored", func(t *testing.T) {
		content := v2YAML + "bots:\n  ignored_bot:\n    token: secret-config-value\neffectors:\n  enabled: [grafana]\nunknown:\n  nested: value\n"
		// Replace the second effectors mapping with a separate unknown document
		// shape would be duplicate YAML, so use a fresh file without the first.
		content = strings.Replace(v2YAML, "effectors:\n  youtrack:\n    comment:\n      concurrency: 2\n", "effectors:\n  enabled: [grafana]\n", 1)
		content += "bots:\n  ignored_bot:\n    token: secret-config-value\nunknown:\n  nested: value\n"
		c := mustLoadV2(t, content, []Role{RoleHost}, map[string]string{PasswordEnv: "test-nats-password"})
		if c.Effector != nil || len(c.Host.Types) != 0 {
			t.Fatalf("host enabled effectors from configuration: %+v", c)
		}
	})

	t.Run("duplicate and malformed values stay secret safe", func(t *testing.T) {
		for _, tc := range []struct{ name, content, key string }{
			{"duplicate", v2YAML + "admin:\n  listen: secret-config-value\n", "admin"},
			{"not YAML", "nats: [secret-config-value\n", ""},
			{"known value not scalar", strings.Replace(v2YAML, "stream: AEGIS", "stream: [secret-config-value]", 1), "nats.stream"},
			{"root not mapping", "secret-config-value\n", "aegis.yaml"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := loadV2ForTest(t, tc.content, []Role{RoleHost}, map[string]string{PasswordEnv: "test-nats-password"})
				wantV2Error(t, err, tc.key)
			})
		}
	})

	t.Run("duplicate unknown names cannot leak configured text", func(t *testing.T) {
		for _, content := range []string{
			v2YAML + "unknown:\n  secret-config-value: first\n  secret-config-value: second\n",
			strings.Replace(v2YAML, "  stream: AEGIS\n", "  stream: AEGIS\n  secret-config-value: first\n  secret-config-value: second\n", 1),
		} {
			_, err := loadV2ForTest(t, content, []Role{RoleHost}, map[string]string{PasswordEnv: "test-nats-password"})
			wantV2Error(t, err)
		}
	})

	t.Run("YAML merge keys retain v1 precedence", func(t *testing.T) {
		content := `base: &base
  url: nats://merged.invalid:4222
  user: merged
nats:
  <<: *base
  user: core
  stream: AEGIS
  kv_bucket: aegis
  records_bucket: aegis_records
admin:
  <<: [{listen: "127.0.0.1:0"}, {listen: "127.0.0.1:1"}]
procedures:
  dir: /etc/aegis/procedures
`
		c := mustLoadV2(t, content, []Role{RoleHost}, map[string]string{PasswordEnv: "test-nats-password"})
		if c.NATS.URL != "nats://merged.invalid:4222" || c.NATS.User != "core" || c.AdminListen != "127.0.0.1:0" {
			t.Fatalf("merged values not resolved: %+v", c)
		}
	})
}

func TestIF18RejectsAliasCycles(t *testing.T) {
	for _, content := range []string{
		"nats: &nats\n  <<: *nats\n",
		"root: &root [*root]\n",
	} {
		_, err := loadV2ForTest(t, content, []Role{RoleHost}, map[string]string{PasswordEnv: "test-nats-password"})
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("alias cycle error = %v", err)
		}
	}
}

func TestIF18ConfigurationDefaultsAndBoundaries(t *testing.T) {
	env := map[string]string{PasswordEnv: "test-nats-password"}
	t.Run("host defaults", func(t *testing.T) {
		c := mustLoadV2(t, v2YAML, []Role{RoleHost}, env)
		if c.NATS.Replicas != 3 || c.NATS.DuplicateWindow != 10*time.Minute || c.NATS.MemberTTL != 120*24*time.Hour || c.AdminListen != "127.0.0.1:0" {
			t.Fatalf("common defaults = %+v", c.NATS)
		}
		if c.Telemetry.Exporter != "none" || c.Telemetry.Protocol != "grpc" || c.Telemetry.SampleRatio != 1 || c.Telemetry.ServiceName != "aegis" {
			t.Fatalf("telemetry defaults = %+v", c.Telemetry)
		}
		h := c.Host
		if !reflect.DeepEqual(h.Enable, []string{"*"}) || h.Drain != 25*time.Second || h.Mode != "normal" || h.OutboxOrphanAfter != 900*time.Second {
			t.Fatalf("host defaults = %+v", h)
		}
		if got := h.Type("not_configured"); got != (HostTypeConfig{Concurrency: 4, MaxInFlight: 32}) {
			t.Fatalf("type defaults = %+v", got)
		}
		if c.Registry.Heartbeat != 10*time.Second || c.Registry.TTL != 30*time.Second || h.RegistryLoadGrace != 60*time.Second {
			t.Fatalf("registry defaults = %+v, grace %s", c.Registry, h.RegistryLoadGrace)
		}
		if h.MaxBytes["stream"] != 6<<30 || h.MaxBytes["aegis_outbox"] != 256<<20 || h.ShadowBuckets["data"] != "aegis_shadow" || h.ShadowBuckets["records"] != "aegis_records_shadow" || h.ShadowBuckets["aegis_effects"] != "aegis_shadow_effects" {
			t.Fatalf("store defaults = %+v, shadow %+v", h.MaxBytes, h.ShadowBuckets)
		}
	})

	t.Run("ingress defaults", func(t *testing.T) {
		c := mustLoadV2(t, v2YAML, []Role{RoleIngress}, env)
		if c.Ingress.DedupWindow != 10*time.Minute || c.Ingress.Drain != 5*time.Second || c.Ingress.SubjectPrefix != "aegis." {
			t.Fatalf("ingress defaults = %+v", c.Ingress)
		}
		source := c.Ingress.Sources["youtrack"]
		if source.AuthKind != "none" || source.MaxBody != 4*1024*1024 || len(source.Secrets) != 0 {
			t.Fatalf("source defaults = %+v", source)
		}
	})

	t.Run("effector defaults and manifest override", func(t *testing.T) {
		c := mustLoadV2(t, v2YAML, []Role{EffectorRole("youtrack")}, map[string]string{PasswordEnv: "test-nats-password", TokenEnv: "secret-token-value"})
		e := c.Effector
		if e.Preflight.Interval != 5*time.Minute || e.YouTrack.CreateGrace != 60*time.Second || e.YouTrack.RepeatMax != 3 {
			t.Fatalf("effector defaults = %+v", e)
		}
		if got := e.Concurrency("comment", 4); got != 2 {
			t.Fatalf("configured concurrency = %d, want 2", got)
		}
		if got := e.Concurrency("get_issue", 4); got != 4 {
			t.Fatalf("manifest fallback = %d, want 4", got)
		}
	})

	t.Run("replica values", func(t *testing.T) {
		for _, valid := range []int{1, 3, 5} {
			content := strings.Replace(v2YAML, "stream: AEGIS", "stream: AEGIS\n  replicas: "+string(rune('0'+valid)), 1)
			if got := mustLoadV2(t, content, []Role{RoleHost}, env).NATS.Replicas; got != valid {
				t.Errorf("replicas = %d, want %d", got, valid)
			}
		}
		for _, invalid := range []string{"0", "2", "4", "6", "-1", "three"} {
			content := strings.Replace(v2YAML, "stream: AEGIS", "stream: AEGIS\n  replicas: "+invalid, 1)
			_, err := loadV2ForTest(t, content, []Role{RoleHost}, env)
			wantV2Error(t, err, "nats.replicas")
		}
	})

	t.Run("member ttl set value", func(t *testing.T) {
		content := setV2Scalar(t, v2YAML, "nats.member_ttl", "2000h")
		c := mustLoadV2(t, content, []Role{RoleHost}, env)
		if c.NATS.MemberTTL != 2000*time.Hour {
			t.Fatalf("nats.member_ttl = %s, want 2000h", c.NATS.MemberTTL)
		}
	})

	t.Run("duration and ratio boundaries", func(t *testing.T) {
		for _, tc := range []struct {
			key, valid, invalid string
			roles               []Role
		}{
			{"nats.duplicate_window", "2m", "119s", []Role{RoleHost}},
			{"nats.duplicate_window", "60m", "61m", []Role{RoleHost}},
			{"nats.member_ttl", "720h", "719h", []Role{RoleHost}},
			{"nats.member_ttl", "8760h", "8761h", []Role{RoleHost}},
			{"nats.member_ttl", "2880h", "24h", []Role{RoleIngress}},
			{"ingress.dedup_window", "2m", "119s", []Role{RoleIngress}},
			{"outbox.orphan_after", "600s", "599s", []Role{RoleHost}},
			{"registry.heartbeat", "2s", "1s", []Role{RoleHost}},
			{"registry.heartbeat", "30s", "31s", []Role{RoleHost}},
			{"host.types.link.concurrency", "1", "0", []Role{RoleHost}},
			{"host.types.link.concurrency", "32", "33", []Role{RoleHost}},
			{"host.types.link.max_in_flight", "1", "0", []Role{RoleHost}},
			{"host.types.link.max_in_flight", "256", "257", []Role{RoleHost}},
			{"effectors.youtrack.comment.concurrency", "32", "33", []Role{EffectorRole("youtrack")}},
			{"effectors.youtrack.comment.concurrency", "1", "0", []Role{EffectorRole("youtrack")}},
			{"telemetry.traces.sample_ratio", "0", "-0.01", []Role{RoleHost}},
			{"telemetry.traces.sample_ratio", "1", "1.01", []Role{RoleHost}},
		} {
			t.Run(tc.key+"="+tc.valid, func(t *testing.T) {
				content := setV2Scalar(t, v2YAML, tc.key, tc.valid)
				localEnv := map[string]string{PasswordEnv: "test-nats-password", TokenEnv: "secret-token-value"}
				if _, err := loadV2ForTest(t, content, tc.roles, localEnv); err != nil {
					t.Fatalf("valid boundary %s=%s: %v", tc.key, tc.valid, err)
				}
			})
			t.Run(tc.key+"="+tc.invalid, func(t *testing.T) {
				content := setV2Scalar(t, v2YAML, tc.key, tc.invalid)
				localEnv := map[string]string{PasswordEnv: "test-nats-password", TokenEnv: "secret-token-value"}
				_, err := loadV2ForTest(t, content, tc.roles, localEnv)
				wantV2Error(t, err, tc.key)
			})
		}
	})

	t.Run("ingress dedup window upper bound", func(t *testing.T) {
		content := setV2Scalar(t, v2YAML, "nats.duplicate_window", "60m")
		content = setV2Scalar(t, content, "ingress.dedup_window", "60m")
		c := mustLoadV2(t, content, []Role{RoleIngress}, env)
		if c.Ingress.DedupWindow != 60*time.Minute {
			t.Fatalf("ingress.dedup_window = %s, want 60m", c.Ingress.DedupWindow)
		}
		content = setV2Scalar(t, content, "ingress.dedup_window", "61m")
		_, err := loadV2ForTest(t, content, []Role{RoleIngress}, env)
		wantV2Error(t, err, "ingress.dedup_window", "outside its duration range")
	})

	t.Run("ingress dedup window lower bound", func(t *testing.T) {
		content := setV2Scalar(t, v2YAML, "ingress.dedup_window", "2m")
		c := mustLoadV2(t, content, []Role{RoleIngress}, env)
		if c.Ingress.DedupWindow != 2*time.Minute {
			t.Fatalf("ingress.dedup_window = %s, want 2m", c.Ingress.DedupWindow)
		}
		content = setV2Scalar(t, content, "ingress.dedup_window", "119s")
		_, err := loadV2ForTest(t, content, []Role{RoleIngress}, env)
		wantV2Error(t, err, "ingress.dedup_window", "outside its duration range")
	})

	t.Run("dedup cannot exceed stream window", func(t *testing.T) {
		content := setV2Scalar(t, v2YAML, "nats.duplicate_window", "2m")
		_, err := loadV2ForTest(t, content, []Role{RoleIngress}, env)
		wantV2Error(t, err, "ingress.dedup_window", "nats.duplicate_window")
	})

	t.Run("registry TTL tracks heartbeat", func(t *testing.T) {
		content := setV2Scalar(t, v2YAML, "registry.heartbeat", "20s")
		content = setV2Scalar(t, content, "registry.ttl", "59s")
		_, err := loadV2ForTest(t, content, []Role{RoleHost}, env)
		wantV2Error(t, err, "registry.ttl")
		content = setV2Scalar(t, content, "registry.ttl", "60s")
		if _, err := loadV2ForTest(t, content, []Role{RoleHost}, env); err != nil {
			t.Fatalf("TTL exactly three heartbeats: %v", err)
		}
	})

	t.Run("telemetry validation", func(t *testing.T) {
		for _, tc := range []struct{ key, value string }{
			{"telemetry.traces.exporter", "invalid"},
			{"telemetry.traces.protocol", "websocket"},
			{"telemetry.service_name", ""},
			{"telemetry.traces.sample_ratio", "NaN"},
			{"telemetry.traces.sample_ratio", "+Inf"},
		} {
			content := setV2Scalar(t, v2YAML, tc.key, tc.value)
			_, err := loadV2ForTest(t, content, []Role{RoleHost}, env)
			wantV2Error(t, err, tc.key)
		}
		content := setV2Scalar(t, v2YAML, "telemetry.traces.exporter", "otlp")
		_, err := loadV2ForTest(t, content, []Role{RoleHost}, env)
		wantV2Error(t, err, "telemetry.traces.endpoint")
		content = setV2Scalar(t, content, "telemetry.traces.endpoint", "http://:4318")
		_, err = loadV2ForTest(t, content, []Role{RoleHost}, env)
		wantV2Error(t, err, "telemetry.traces.endpoint")
		content = setV2Scalar(t, content, "telemetry.traces.endpoint", "http://127.0.0.1:4318/v1/traces")
		content = setV2Scalar(t, content, "telemetry.traces.protocol", "http")
		content = setV2Scalar(t, content, "telemetry.traces.sample_ratio", "0.25")
		c := mustLoadV2(t, content, []Role{RoleHost}, env)
		if c.Telemetry.Endpoint != "http://127.0.0.1:4318/v1/traces" || c.Telemetry.Protocol != "http" || c.Telemetry.SampleRatio != 0.25 {
			t.Fatalf("custom telemetry = %+v", c.Telemetry)
		}
	})

	t.Run("host selection and byte sizes", func(t *testing.T) {
		for _, value := range []string{"[]", "[\"*\", link]", "[link, link]", "[Bad-Type]"} {
			content := setV2Scalar(t, v2YAML, "host.enable", value)
			_, err := loadV2ForTest(t, content, []Role{RoleHost}, env)
			wantV2Error(t, err, "host.enable")
		}
		content := setV2Scalar(t, v2YAML, "host.enable", "[link, ticket]")
		content = setV2Scalar(t, content, "nats.max_bytes.stream", "8GiB")
		content = setV2Scalar(t, content, "nats.max_bytes.unknown_store", "1GiB")
		c := mustLoadV2(t, content, []Role{RoleHost}, env)
		if !reflect.DeepEqual(c.Host.Enable, []string{"link", "ticket"}) || c.Host.MaxBytes["stream"] != 8<<30 {
			t.Fatalf("host selection or size = %+v", c.Host)
		}
		for _, value := range []string{"0", "-1GiB", "1.5GiB", "999999999999999999999GiB"} {
			content := setV2Scalar(t, v2YAML, "nats.max_bytes.stream", value)
			_, err := loadV2ForTest(t, content, []Role{RoleHost}, env)
			wantV2Error(t, err, "nats.max_bytes.stream")
		}
	})

	t.Run("role parsing and target validation", func(t *testing.T) {
		for _, value := range []string{"", "unknown", "effector:", "effector:proc", "effector:store", "effector:Bad"} {
			if _, err := ParseRoles(value); !errors.Is(err, ErrInvalid) {
				t.Errorf("ParseRoles(%q) error = %v", value, err)
			}
		}
		_, err := loadV2ForTest(t, v2YAML, []Role{EffectorRole("grafana")}, env)
		wantV2Error(t, err, "effector.target")
		_, err = loadV2ForTest(t, v2YAML, []Role{EffectorRole("grafana"), EffectorRole("logs")}, env)
		wantV2Error(t, err, "effector.target")
	})
}

// setV2Scalar replaces or inserts one nested YAML value in a test fixture.
func setV2Scalar(t *testing.T, content, key, value string) string {
	t.Helper()
	var root map[string]any
	if err := yaml.Unmarshal([]byte(content), &root); err != nil {
		t.Fatalf("invalid test fixture: %v", err)
	}
	parts := strings.Split(key, ".")
	current := root
	for _, part := range parts[:len(parts)-1] {
		next, ok := current[part].(map[string]any)
		if !ok {
			next = make(map[string]any)
			current[part] = next
		}
		current = next
	}
	var decoded any
	if value == "" {
		decoded = ""
	} else if err := yaml.Unmarshal([]byte(value), &decoded); err != nil {
		t.Fatalf("invalid test value for %s: %v", key, err)
	}
	current[parts[len(parts)-1]] = decoded
	encoded, err := yaml.Marshal(root)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}
