package closure_test

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

const (
	processPath  = "../../../procedures/processes/closure.yaml"
	settingsPath = "../../../procedures/settings/closure.yaml"
)

func readOwnedFile(t *testing.T, relative string) []byte {
	t.Helper()
	raw, err := os.ReadFile(relative)
	if err != nil {
		t.Fatalf("read %s: %v", relative, err)
	}
	return raw
}

func closureTestDir(t *testing.T, settings string) string {
	t.Helper()
	root := t.TempDir()
	for _, dir := range []string{"processes", "settings"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "processes", "closure.yaml"), readOwnedFile(t, processPath), 0o600); err != nil {
		t.Fatal(err)
	}
	if settings == "" {
		settings = string(readOwnedFile(t, settingsPath))
	}
	if err := os.WriteFile(filepath.Join(root, "settings", "closure.yaml"), []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func loadClosureDefinition(t *testing.T, settings string) *effectrt.Definition {
	t.Helper()
	loaded, err := effectrt.LoadDefinitions(closureTestDir(t, settings), effectrt.LoadOptions{
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available"}, nil
		}),
	})
	if err != nil {
		t.Fatalf("load closure definition: %v", err)
	}
	def := loaded.Definitions["closure"]
	if def == nil {
		t.Fatal("closure definition was not loaded")
	}
	if reason, disabled := loaded.Disabled["closure"]; disabled {
		t.Fatalf("closure was disabled: %s", reason)
	}
	return def
}

func TestCLM13_Settings(t *testing.T) {
	defaults := string(readOwnedFile(t, settingsPath))
	t.Run("defaults and boundaries", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			pendingTTL string
			closeWait  string
		}{
			{name: "default", pendingTTL: "3600", closeWait: "600"},
			{name: "minimum", pendingTTL: "60", closeWait: "60"},
			{name: "maximum", pendingTTL: "86400", closeWait: "3600"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := strings.Replace(defaults, "\"pending_ttl\": 3600", "\"pending_ttl\": "+tc.pendingTTL, 1)
				raw = strings.Replace(raw, "\"close_wait\": 600", "\"close_wait\": "+tc.closeWait, 1)
				def := loadClosureDefinition(t, raw)
				settings, ok := def.Settings.(map[string]any)
				if !ok {
					t.Fatalf("settings have type %T", def.Settings)
				}
				if got := settings["pending_ttl"]; !integerTextEqual(got, tc.pendingTTL) {
					t.Fatalf("pending_ttl = %#v, want %s", got, tc.pendingTTL)
				}
				if got := settings["close_wait"]; !integerTextEqual(got, tc.closeWait) {
					t.Fatalf("close_wait = %#v, want %s", got, tc.closeWait)
				}
			})
		}
	})

	t.Run("the loader retains the same settings artifact", func(t *testing.T) {
		def := loadClosureDefinition(t, "")
		if def.Settings == nil || def.SettingsRevision == "" {
			t.Fatalf("closure settings were not retained: %#v", def.Settings)
		}
		values := def.Settings.(map[string]any)
		if !integerTextEqual(values["pending_ttl"], "3600") || !integerTextEqual(values["close_wait"], "600") {
			t.Fatalf("closure settings = %#v", values)
		}
	})

	for _, tc := range []struct {
		name string
		old  string
		new  string
	}{
		{name: "bad close wait zero", old: "\"close_wait\": 600", new: "\"close_wait\": 0"},
		{name: "close wait above hour", old: "\"close_wait\": 600", new: "\"close_wait\": 3601"},
		{name: "close wait is not an integer", old: "\"close_wait\": 600", new: "\"close_wait\": \"600\""},
		{name: "pending below minute", old: "\"pending_ttl\": 3600", new: "\"pending_ttl\": 59"},
		{name: "pending above day", old: "\"pending_ttl\": 3600", new: "\"pending_ttl\": 86401"},
		{name: "pending is not an integer", old: "\"pending_ttl\": 3600", new: "\"pending_ttl\": 60.5"},
		{name: "close wait is missing", old: ",\n  \"close_wait\": 600", new: ""},
		{name: "unknown key", old: "\"close_wait\": 600", new: "\"close_wait\": 600,\n  \"unexpected\": true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := strings.Replace(defaults, tc.old, tc.new, 1)
			loaded, err := effectrt.LoadDefinitions(closureTestDir(t, raw), effectrt.LoadOptions{})
			if err != nil {
				t.Fatalf("definition load itself failed: %v", err)
			}
			if reason, disabled := loaded.Disabled["closure"]; !disabled || !strings.Contains(reason, "settings:") {
				t.Fatalf("invalid settings were not rejected, disabled = %#v", loaded.Disabled)
			}
		})
	}
}

func integerTextEqual(value any, want string) bool {
	switch n := value.(type) {
	case int:
		return want == strconv.FormatInt(int64(n), 10)
	case int64:
		return want == strconv.FormatInt(n, 10)
	case float64:
		return want == strconv.FormatInt(int64(n), 10) && float64(int64(n)) == n
	default:
		return false
	}
}
