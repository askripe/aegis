package aggregate

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

// TestAGG1RegisteredValidatorGuardsDefaultLoads checks the AGG-1 registration
// of the aggregate settings validator (F-886): a loader that passes no
// DomainSettingsValidators override still runs the semantic check this
// package registers in init. The settings copy widens the max_bytes schema
// bound so the value 20000 passes the schema and only the semantic check
// (max_bytes 1..16384) rejects it; the unmodified copy loads enabled.
func TestAGG1RegisteredValidatorGuardsDefaultLoads(t *testing.T) {
	load := func(t *testing.T, edit func(string) string) *effectrt.LoadResult {
		t.Helper()
		root := t.TempDir()
		for _, dir := range []string{"processes", "settings"} {
			if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		for _, name := range []string{"processes/aggregate.yaml", "settings/aggregate.yaml"} {
			raw, err := os.ReadFile(filepath.Join("../../../procedures", name))
			if err != nil {
				t.Fatal(err)
			}
			content := string(raw)
			if name == "settings/aggregate.yaml" {
				content = edit(content)
			}
			if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return loaded
	}

	unchanged := load(t, func(content string) string { return content })
	if reason, disabled := unchanged.Disabled["aggregate"]; disabled {
		t.Fatalf("the shipped settings were rejected: %s", reason)
	}

	widened := func(content string) string {
		schema := `"max_bytes": {"type": "integer", "minimum": 1, "maximum": 16384}`
		if !strings.Contains(content, schema) {
			t.Fatalf("the settings copy has no max_bytes schema bound %s", schema)
		}
		content = strings.Replace(content, schema, `"max_bytes": {"type": "integer", "minimum": 1, "maximum": 20000}`, 1)
		value := `"max_bytes": 16384,`
		if !strings.Contains(content, value) {
			t.Fatalf("the settings copy has no family max_bytes %s", value)
		}
		return strings.Replace(content, value, `"max_bytes": 20000,`, 1)
	}
	invalid := load(t, widened)
	reason, disabled := invalid.Disabled["aggregate"]
	if !disabled || !strings.HasPrefix(reason, "settings:") || !strings.Contains(reason, "max_bytes outside 1..16384") {
		t.Fatalf("semantically invalid settings: disabled=%v reason=%q, want the registered validator's rejection", disabled, reason)
	}
}
