package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/host"
)

func TestV2InvocationGrammar(t *testing.T) {
	for _, tc := range []struct {
		name     string
		roles    string
		args     []string
		command  v2Command
		argument string
		want     []string
	}{
		{"ingress", "ingress", nil, v2RunRoles, "", []string{"ingress"}},
		{"combined", "ingress,host,effector:youtrack", nil, v2RunRoles, "", []string{"ingress", "host", "effector:youtrack"}},
		{"dryrun", "effector:dryrun", nil, v2RunRoles, "", []string{"effector:dryrun"}},
		{"duplicates", "host,host", nil, v2RunRoles, "", []string{"host"}},
		{"provision", "", []string{"provision"}, v2Provision, "", []string{"host"}},
		{"resume", "", []string{"module", "resume", "closure"}, v2ModuleResume, "closure", []string{"host"}},
		{"inventory", "", []string{"migrate", "inventory"}, v2MigrateInventory, "", []string{"host"}},
		{"seed-shadow", "", []string{"migrate", "seed-shadow"}, v2MigrateSeedShadow, "", []string{"host"}},
		{"replay-hooks", "", []string{"migrate", "replay-hooks", "--v1-url", "http://127.0.0.1:8080"}, v2MigrateReplayHooks, "http://127.0.0.1:8080", []string{"host"}},
		{"replay-hooks-trailing-slash", "", []string{"migrate", "replay-hooks", "--v1-url", "https://v1.example/aegis/"}, v2MigrateReplayHooks, "https://v1.example/aegis/", []string{"host"}},
		{"replay-links", "", []string{"migrate", "replay-links"}, v2MigrateReplayLinks, "", []string{"host"}},
		{"replay-closure", "", []string{"migrate", "replay-closure"}, v2MigrateReplayClosure, "", []string{"host"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			command, roles, argument, err := parseV2Invocation(tc.roles, tc.args)
			if err != nil {
				t.Fatal(err)
			}
			if command != tc.command || argument != tc.argument {
				t.Fatalf("command=%v argument=%q", command, argument)
			}
			got := make([]string, len(roles))
			for i, role := range roles {
				got[i] = string(role)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("roles=%v want %v", got, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		roles string
		args  []string
	}{
		{"host", []string{"extra"}}, {"", []string{"module", "resume"}}, {"", []string{"migrate", "unknown"}},
		{"effector:proc", nil}, {"not-a-role", nil}, {"host", []string{"secret-extra-arg"}},
		{"", []string{"migrate", "replay-hooks"}},
		{"", []string{"migrate", "replay-hooks", "--v1-url"}},
		{"", []string{"migrate", "replay-hooks", "--v1-url", ""}},
		{"", []string{"migrate", "replay-hooks", "http://127.0.0.1:8080"}},
		{"", []string{"migrate", "replay-hooks", "--v1-url", "http://127.0.0.1:8080", "--v1-url", "http://127.0.0.2:8080"}},
		{"", []string{"migrate", "replay-hooks", "--v1-url", "http://127.0.0.1:8080", "extra"}},
		{"", []string{"migrate", "replay-links", "--v1-url", "http://127.0.0.1:8080"}},
		{"", []string{"migrate", "replay-closure", "extra"}},
	} {
		if _, _, _, err := parseV2Invocation(tc.roles, tc.args); err == nil {
			t.Errorf("roles=%q args=%v accepted", tc.roles, tc.args)
		}
	}
}

func writeHostV2Config(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	procedures := filepath.Join(dir, "procedures")
	if err := os.MkdirAll(procedures, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "aegis.yaml")
	text := "nats:\n  url: nats://127.0.0.1:4222\n  user: core\n  stream: AEGIS\n  replicas: 1\n  kv_bucket: aegis\n  records_bucket: aegis_records\nadmin:\n  listen: 127.0.0.1:0\nprocedures:\n  dir: " + procedures + "\n"
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func testPassword(name string) string {
	if name == "NATS_PASSWORD" {
		return "test-password-not-secret"
	}
	return ""
}

func TestV2OperatorCommands(t *testing.T) {
	t.Run("provision", func(t *testing.T) {
		original := v2ProvisionRunner
		t.Cleanup(func() { v2ProvisionRunner = original })
		called := false
		v2ProvisionRunner = func(_ context.Context, cfg config.V2Config, _ *slog.Logger) error {
			called = true
			if cfg.Host == nil || cfg.Host.KVBucket != "aegis" {
				t.Fatalf("host config = %+v", cfg.Host)
			}
			return nil
		}
		if code := runV2CLI("", []string{"provision"}, writeHostV2Config(t), testPassword, io.Discard, slog.New(slog.DiscardHandler)); code != 0 || !called {
			t.Fatalf("code=%d called=%v", code, called)
		}
	})

	t.Run("inventory", func(t *testing.T) {
		original := v2InventoryRunner
		t.Cleanup(func() { v2InventoryRunner = original })
		v2InventoryRunner = func(_ context.Context, _ config.V2Config, output io.Writer, _ *slog.Logger) error {
			_, err := io.WriteString(output, `{"links":{"open":1}}`)
			return err
		}
		var output bytes.Buffer
		if code := runV2CLI("", []string{"migrate", "inventory"}, writeHostV2Config(t), testPassword, &output, slog.New(slog.DiscardHandler)); code != 0 || output.String() != `{"links":{"open":1}}` {
			t.Fatalf("code=%d output=%q", code, output.String())
		}
	})

	t.Run("invalid_argument_is_redacted", func(t *testing.T) {
		var logs bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logs, nil))
		code := runV2CLI("", []string{"secret-extra-arg"}, "unused", testPassword, io.Discard, logger)
		if code != 1 || !strings.Contains(logs.String(), "command line: unexpected argument") || strings.Contains(logs.String(), "secret-extra-arg") {
			t.Fatalf("code=%d logs=%s", code, logs.String())
		}
	})
}

func TestIF21V2ProcessRecords(t *testing.T) {
	original := v2RoleRunner
	t.Cleanup(func() { v2RoleRunner = original })
	for _, tc := range []struct {
		name string
		err  error
		code int
		log  string
	}{
		{"stopped", nil, 0, "stopped"},
		{"start_failed", &host.StartError{Err: errors.New("bad consumer")}, 1, "start failed"},
		{"runtime_failed", &host.RunError{Err: errors.New("relay ended")}, 1, "stopped on error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v2RoleRunner = func(context.Context, config.V2Config, []config.Role, *slog.Logger) error { return tc.err }
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			if code := runV2RolesWithSignals(config.V2Config{}, []config.Role{config.RoleHost}, logger); code != tc.code {
				t.Fatalf("code=%d want %d", code, tc.code)
			}
			if !strings.Contains(logs.String(), `"msg":"`+tc.log+`"`) {
				t.Fatalf("logs=%s want final %s", logs.String(), tc.log)
			}
		})
	}
}
