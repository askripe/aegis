package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// testPassword and testToken are made-up values, not secrets.
const (
	testPassword = "test-password-not-secret"
	testToken    = "test-youtrack-token-not-secret"
)

// lines of a full aegis.yaml (the installed form, aegis-yaml.md), by key.
var full = []struct{ key, line string }{
	{"", "nats:"},
	{"nats.url", "  url: nats://nats-host.invalid:4222"},
	{"nats.user", "  user: core"},
	{"nats.stream", "  stream: AEGIS"},
	{"nats.kv_bucket", "  kv_bucket: aegis"},
	{"nats.records_bucket", "  records_bucket: aegis_records"},
	{"", "http:"},
	{"http.listen", `  listen: ":8080"`},
	{"", "youtrack:"},
	{"youtrack.base_url", "  base_url: https://youtrack.invalid"},
	{"", "procedures:"},
	{"procedures.dir", "  dir: /etc/aegis/procedures"},
}

// yamlWith returns the full file with the line of key replaced by repl (""
// drops it) and extra appended.
func yamlWith(key, repl, extra string) string {
	var b strings.Builder
	for _, l := range full {
		line := l.line
		if key != "" && l.key == key {
			if repl == "" {
				continue
			}
			line = repl
		}
		b.WriteString(line + "\n")
	}
	b.WriteString(extra)
	return b.String()
}

func load(t *testing.T, content, password, token string) (Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "aegis.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(path, func(k string) string {
		switch k {
		case PasswordEnv:
			return password
		case TokenEnv:
			return token
		}
		return ""
	})
}

// TestLoad accepts the complete configuration contract and rejects malformed,
// missing, duplicate, or secret-bearing values without exposing those values.
// See openspec/specs/process-lifecycle/spec.md, IF-18 and IF-20.
// See openspec/specs/ticketing/spec.md, YT-18.
func TestConfig(t *testing.T) {
	t.Run("seven_keys_read", func(t *testing.T) {
		c, err := load(t, yamlWith("", "", ""), testPassword, testToken)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		want := Config{
			NATSURL: "nats://nats-host.invalid:4222", NATSUser: "core", NATSStream: "AEGIS", NATSKVBucket: "aegis",
			NATSRecordsBucket: "aegis_records", HTTPListen: ":8080", YouTrackBaseURL: "https://youtrack.invalid",
			ProceduresDir: "/etc/aegis/procedures", NATSPassword: testPassword, YouTrackToken: testToken,
		}
		if c != want {
			t.Fatalf("Load = %+v, want %+v", c, want)
		}
	})

	required := []string{"nats.url", "nats.user", "nats.stream", "nats.kv_bucket", "nats.records_bucket", "http.listen", "youtrack.base_url", "procedures.dir"}
	for _, key := range required {
		t.Run("missing_"+key, func(t *testing.T) {
			_, err := load(t, yamlWith(key, "", ""), testPassword, testToken)
			wantKeyError(t, err, key, "")
		})
		t.Run("empty_"+key, func(t *testing.T) {
			name := key[strings.Index(key, ".")+1:]
			_, err := load(t, yamlWith(key, "  "+name+`: ""`, ""), testPassword, testToken)
			wantKeyError(t, err, key, "")
		})
		t.Run("spaces_"+key, func(t *testing.T) {
			name := key[strings.Index(key, ".")+1:]
			_, err := load(t, yamlWith(key, "  "+name+`: "   "`, ""), testPassword, testToken)
			wantKeyError(t, err, key, "")
		})
	}
	t.Run("empty_password", func(t *testing.T) {
		_, err := load(t, yamlWith("", "", ""), "", testToken)
		wantKeyError(t, err, PasswordEnv, "")
	})
	t.Run("spaces_password", func(t *testing.T) {
		_, err := load(t, yamlWith("", "", ""), "   ", testToken)
		wantKeyError(t, err, PasswordEnv, "")
	})
	t.Run("empty_token", func(t *testing.T) { // unset and empty are one case for getenv
		_, err := load(t, yamlWith("", "", ""), testPassword, "")
		wantKeyError(t, err, TokenEnv, "")
	})
	t.Run("spaces_token", func(t *testing.T) {
		_, err := load(t, yamlWith("", "", ""), testPassword, "   ")
		wantKeyError(t, err, TokenEnv, "")
	})

	for _, tc := range []struct{ name, line, value string }{
		{"url_scheme_http", "  url: http://secret-host-value-1:4222", "secret-host-value-1"},
		{"url_no_scheme", "  url: secret-host-value-2:4222", "secret-host-value-2"},
		{"url_no_host", "  url: nats://:4222", "nats://:4222"},
		{"url_not_url", "  url: \"nats://secret value 3\"", "secret value 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(t, yamlWith("nats.url", tc.line, ""), testPassword, testToken)
			wantKeyError(t, err, "nats.url", tc.value)
		})
	}
	// youtrack.base_url requires an HTTP or HTTPS URL with a host.
	// See openspec/specs/ticketing/spec.md, YT-18.
	for _, tc := range []struct{ name, line, value string }{
		{"youtrack_no_scheme", "  base_url: secret-yt-value-1:9090", "secret-yt-value-1"},
		{"youtrack_wrong_scheme", "  base_url: ftp://secret-yt-value-2:9090", "secret-yt-value-2"},
		{"youtrack_no_host", "  base_url: https://:9090", "https://:9090"},
		{"youtrack_not_url", "  base_url: \"https://secret value 3\"", "secret value 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(t, yamlWith("youtrack.base_url", tc.line, ""), testPassword, testToken)
			wantKeyError(t, err, "youtrack.base_url", tc.value)
		})
	}
	t.Run("youtrack_http_valid", func(t *testing.T) { // HTTP remains valid for the local fake server
		c, err := load(t, yamlWith("youtrack.base_url", "  base_url: http://127.0.0.1:18080", ""), testPassword, testToken)
		if err != nil || c.YouTrackBaseURL != "http://127.0.0.1:18080" {
			t.Fatalf("Load with an http base URL: %q, %v", c.YouTrackBaseURL, err)
		}
	})
	for _, tc := range []struct{ name, line string }{
		{"listen_no_port_sep", `  listen: "secretlisten8080"`},
		{"listen_empty_port", `  listen: "secretlisten:"`},
		{"listen_too_many", `  listen: "secretlisten:80:80"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(t, yamlWith("http.listen", tc.line, ""), testPassword, testToken)
			wantKeyError(t, err, "http.listen", "secretlisten")
		})
	}
	t.Run("listen_port_not_decimal", func(t *testing.T) {
		for _, v := range []string{":http", ":abc", ":65536", ":-1", ":+80", ": 80"} {
			_, err := load(t, yamlWith("http.listen", `  listen: "`+v+`"`, ""), testPassword, testToken)
			wantKeyError(t, err, "http.listen", v)
		}
	})
	t.Run("listen_port_bounds", func(t *testing.T) {
		for _, v := range []string{":0", ":65535"} {
			if c, err := load(t, yamlWith("http.listen", `  listen: "`+v+`"`, ""), testPassword, testToken); err != nil || c.HTTPListen != v {
				t.Fatalf("Load(%q) = %q, %v", v, c.HTTPListen, err)
			}
		}
	})
	for _, tc := range []struct{ name, key, content, value string }{
		{"url_as_list", "nats.url", yamlWith("nats.url", "  url: [nats://secret-list-value:4222]", ""), "secret-list-value"},
		{"user_as_mapping", "nats.user", yamlWith("nats.user", "  user: {secretkey: secretvalue}", ""), "secret"},
		{"nats_as_scalar", "nats.url", "nats: secret-scalar-value\nhttp:\n  listen: \":8080\"\n", "secret-scalar-value"},
		{"youtrack_url_as_list", "youtrack.base_url", yamlWith("youtrack.base_url", "  base_url: [https://secret-yt.invalid]", ""), "secret-yt"},
		{"youtrack_url_as_mapping", "youtrack.base_url", yamlWith("youtrack.base_url", "  base_url: {secretk: secretv}", ""), "secret"},
		{"youtrack_as_scalar", "youtrack.base_url", strings.Replace(yamlWith("youtrack.base_url", "", ""), "youtrack:", "youtrack: secret-yt-section", 1), "secret-yt-section"},
		{"procedures_dir_as_list", "procedures.dir", yamlWith("procedures.dir", "  dir: [secret-dir-value]", ""), "secret-dir-value"},
		{"user_twice", "nats.user", yamlWith("nats.user", "  user: core\n  user: secret-second-user", ""), "secret-second-user"},
		{"nats_twice", "nats.url", yamlWith("", "", "nats:\n  user: secret-second-section\n"), "secret-second-section"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(t, tc.content, testPassword, testToken)
			wantKeyError(t, err, tc.key, tc.value)
		})
	}
	t.Run("merged_section", func(t *testing.T) { // yaml.v3's merge key "<<"
		content := "base: &b\n  url: nats://merged.invalid:4222\n  user: merged\n" +
			"nats:\n  <<: *b\n  user: core\n  stream: AEGIS\n  kv_bucket: aegis\n  records_bucket: aegis_records\n" +
			"http:\n  <<: [{listen: \":9090\"}, {listen: \":9191\"}]\n" +
			"youtrack:\n  <<: {base_url: \"https://merged-yt.invalid\"}\n" +
			"procedures:\n  dir: /etc/aegis/procedures\n"
		c, err := load(t, content, testPassword, testToken)
		if err != nil || c.NATSURL != "nats://merged.invalid:4222" || c.NATSUser != "core" || c.HTTPListen != ":9090" ||
			c.YouTrackBaseURL != "https://merged-yt.invalid" {
			t.Fatalf("Load with merged keys: %+v, %v", c, err)
		}
	})
	t.Run("unread_key_twice", func(t *testing.T) {
		if _, err := load(t, yamlWith("", "", "extra: secret-a\nextra: secret-b\n"), testPassword, testToken); err == nil || !errors.Is(err, ErrInvalid) || strings.Contains(err.Error(), "secret-") {
			t.Fatalf("Load of a file with a key given twice: %v", err)
		}
	})
	t.Run("not_yaml", func(t *testing.T) {
		if _, err := load(t, "nats: [secret-unclosed\n", testPassword, testToken); err == nil || !errors.Is(err, ErrInvalid) || strings.Contains(err.Error(), "secret-unclosed") {
			t.Fatalf("Load of a file that is not YAML: %v", err)
		}
	})
	t.Run("listen_host_port", func(t *testing.T) {
		c, err := load(t, yamlWith("http.listen", `  listen: "127.0.0.1:9090"`, ""), testPassword, testToken)
		if err != nil || c.HTTPListen != "127.0.0.1:9090" {
			t.Fatalf("Load = %q, %v", c.HTTPListen, err)
		}
	})
	t.Run("url_tls", func(t *testing.T) {
		c, err := load(t, yamlWith("nats.url", "  url: tls://nats-host.invalid:4222", ""), testPassword, testToken)
		if err != nil || c.NATSURL != "tls://nats-host.invalid:4222" {
			t.Fatalf("Load = %q, %v", c.NATSURL, err)
		}
	})

	t.Run("unknown_key_ignored", func(t *testing.T) {
		c, err := load(t, yamlWith("", "", "extra:\n  key: value\nnats_extra: 1\n"), testPassword, testToken)
		if err != nil || c.NATSUser != "core" {
			t.Fatalf("Load with unknown keys: %+v, %v", c, err)
		}
	})
	t.Run("password_never_in_errors", func(t *testing.T) {
		_, err := load(t, yamlWith("nats.user", "", ""), testPassword, testToken)
		if err == nil || strings.Contains(err.Error(), testPassword) {
			t.Fatalf("error %v holds the password", err)
		}
	})
	t.Run("token_never_in_errors", func(t *testing.T) {
		_, err := load(t, yamlWith("youtrack.base_url", "", ""), testPassword, "secret-token-value-9")
		if err == nil || strings.Contains(err.Error(), "secret-token-value-9") {
			t.Fatalf("error %v holds the token", err)
		}
	})
}

// wantKeyError fails unless err stops the start, names key and does not hold value.
func wantKeyError(t *testing.T, err error, key, value string) {
	t.Helper()
	if err == nil {
		t.Fatalf("Load succeeded, want an error naming %s", key)
	}
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("error %v does not wrap ErrInvalid", err)
	}
	if !strings.Contains(err.Error(), key+" ") {
		t.Fatalf("error %q does not name the key %s", err, key)
	}
	if value != "" && strings.Contains(err.Error(), value) {
		t.Fatalf("error %q holds the value %q", err, value)
	}
	if strings.Contains(err.Error(), testPassword) {
		t.Fatalf("error %q holds the password", err)
	}
	if strings.Contains(err.Error(), testToken) {
		t.Fatalf("error %q holds the token", err)
	}
}

// TestConfigAllMissingKeys asserts that Load reports every missing or empty
// required key, one "<key> is missing or empty" line per key.
// See openspec/specs/process-lifecycle/spec.md, IF-18.
func TestConfigAllMissingKeys(t *testing.T) {
	content := strings.Replace(yamlWith("procedures.dir", "", ""), "  base_url: https://youtrack.invalid", `  base_url: ""`, 1)
	_, err := load(t, content, "", testToken)
	if err == nil {
		t.Fatal("Load succeeded")
	}
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("error %v does not wrap ErrInvalid", err)
	}
	for _, key := range []string{"youtrack.base_url", "procedures.dir", PasswordEnv} {
		if n := strings.Count(err.Error(), key+" is missing or empty"); n != 1 {
			t.Errorf("error %q names %s %d times, want once", err, key, n)
		}
	}
	// The three required-key lines may appear in any order, with no extra line.
	want := map[string]bool{
		"youtrack.base_url is missing or empty": true,
		"procedures.dir is missing or empty":    true,
		PasswordEnv + " is missing or empty":    true,
	}
	lines := strings.Split(err.Error(), "\n")
	if len(lines) != len(want) {
		t.Errorf("error %q has %d lines, want %d required-key lines", err, len(lines), len(want))
	}
	for _, l := range lines {
		if !want[l] {
			t.Errorf("error %q has unexpected line %q", err, l)
		}
	}
}
