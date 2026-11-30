package effectrt

import (
	"errors"
	"strings"
	"testing"
)

// TestRegisteredSettingsValidatorRunsWithoutOptions proves a domain settings
// validator registered by a module (TKM-12, RCN-*) runs on every load, may
// materialize defaults that then count in the settings revision, and disables
// the type with a settings: reason when it rejects the document.
func TestRegisteredSettingsValidatorRunsWithoutOptions(t *testing.T) {
	const processType = "registrytest"
	definition := "kind: process\nname: registrytest\ninitial: running\nstart:\n  - subject: aegis.test.registry\n    key: 'event.data.key'\nsettings:\n  file: registrytest.yaml\n  schema: registrytest.schema.json\nstates:\n  running:\n    start: '{\"state\":\"done\",\"data\":{}}'\n  done: {terminal: true}\n"
	load := func(t *testing.T, settings string) *LoadResult {
		t.Helper()
		root := t.TempDir()
		writeFixture(t, root, "processes/registrytest.yaml", definition)
		writeFixture(t, root, "settings/registrytest.yaml", settings)
		writeFixture(t, root, "settings/registrytest.schema.json", `{"type":"object","properties":{"limit":{"type":"integer"},"mode":{"type":"string"}},"additionalProperties":false}`)
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return loaded
	}
	t.Cleanup(func() { RegisterSettingsValidator(processType, nil) })

	unvalidated := load(t, "limit: 3\n")
	baseRevision := unvalidated.Definitions[processType].SettingsRevision

	RegisterSettingsValidator(processType, func(settings any) error {
		document := settings.(map[string]any)
		if limit, ok := document["limit"].(int64); ok && limit > 5 {
			return errors.New("limit must be at most 5")
		}
		if _, ok := document["mode"]; !ok {
			document["mode"] = "default"
		}
		return nil
	})
	t.Run("defaults are materialized and hashed", func(t *testing.T) {
		loaded := load(t, "limit: 3\n")
		if reason, disabled := loaded.Disabled[processType]; disabled {
			t.Fatalf("valid settings disabled: %s", reason)
		}
		def := loaded.Definitions[processType]
		if def.Settings.(map[string]any)["mode"] != "default" {
			t.Fatalf("default not materialized: %#v", def.Settings)
		}
		if def.SettingsRevision == "" || def.SettingsRevision == baseRevision {
			t.Fatalf("revision %q did not reflect the materialized default (base %q)", def.SettingsRevision, baseRevision)
		}
	})
	t.Run("rejection disables the type", func(t *testing.T) {
		loaded := load(t, "limit: 9\n")
		reason, disabled := loaded.Disabled[processType]
		if !disabled || !strings.HasPrefix(reason, "settings:") || !strings.Contains(reason, "at most 5") {
			t.Fatalf("disabled = %v, reason %q", disabled, reason)
		}
	})
	t.Run("unregistering restores the generic load", func(t *testing.T) {
		RegisterSettingsValidator(processType, nil)
		loaded := load(t, "limit: 9\n")
		if _, disabled := loaded.Disabled[processType]; disabled {
			t.Fatal("type disabled without a registered validator")
		}
	})
}
