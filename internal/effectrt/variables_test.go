package effectrt

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
)

const testVariablesModule = `kind: variables
name: grafana
values:
  datasources:
    alerts: vm
  windows:
    last_1h: {from: now-1h, to: now}
`

// importingProcess is the root fixture with import: [grafana] whose start
// transition stores imports.grafana.datasources.alerts in data.
func importingProcess(importLine string) string {
	return strings.Replace(rootYAML("  start: '{\"state\":\"idle\",\"data\":{\"alias\":imports.grafana.datasources.alerts}}'"),
		"targets: [grafana.render_panel]", importLine+"\ntargets: [grafana.render_panel]", 1)
}

// TestVariablesModuleAndImport covers the variables module of the owner's
// answer E-35/E-36 (F-293, F-295, direction P-47): a module holds names and
// values only; a process connects it by import and reads it in transitions
// as imports.<module>.<name>; a type without import does not see imports; a
// changed module changes the importing type's def_rev; malformed modules and
// imports fail the load naming the file or the module.
func TestVariablesModuleAndImport(t *testing.T) {
	t.Run("import makes the module values visible in transitions", func(t *testing.T) {
		root := t.TempDir()
		writeFixture(t, root, "variables/grafana.yaml", testVariablesModule)
		writeFixture(t, root, "processes/enrich.yaml", importingProcess("import: [grafana]"))
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		def := loaded.Definitions["enrich"]
		if len(def.Imports) != 1 || def.Imports[0] != "grafana" {
			t.Fatalf("imports = %v", def.Imports)
		}
		engine, err := New(def, Dependencies{Proc: newMemStore(), Data: newMemStore(), Catalog: newMemStore(),
			Publisher: &publicationLog{}, Scheduler: newSchedulerLog(), Clock: newFakeClock().Now})
		if err != nil {
			t.Fatal(err)
		}
		startEvent(t, engine, "T-1", "vars-1", nil)
		location, err := engine.locationFor("T-1", ProcessID(def.Name, "T-1"))
		if err != nil {
			t.Fatal(err)
		}
		record, err := engine.loadAt(context.Background(), location)
		if err != nil {
			t.Fatal(err)
		}
		if record == nil || record.Data["alias"] != "vm" {
			t.Fatalf("transition did not read imports.grafana.datasources.alerts: %+v", record)
		}
	})
	t.Run("a type without import does not see imports", func(t *testing.T) {
		text := rootYAML("  start: '{\"state\":\"idle\",\"data\":{\"alias\":imports.grafana.datasources.alerts}}'")
		if _, err := ParseDefinition([]byte(text), "enrich.yaml"); err == nil || !strings.Contains(err.Error(), "imports") {
			t.Fatalf("imports without import must fail compiling: %v", err)
		}
	})
	t.Run("changed module values change def_rev", func(t *testing.T) {
		revision := func(module string) string {
			root := t.TempDir()
			writeFixture(t, root, "variables/grafana.yaml", module)
			writeFixture(t, root, "processes/enrich.yaml", importingProcess("import: [grafana]"))
			loaded, err := LoadDefinitions(root, LoadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			return loaded.Definitions["enrich"].DefinitionRev
		}
		a := revision(testVariablesModule)
		b := revision(strings.Replace(testVariablesModule, "alerts: vm", "alerts: vm2", 1))
		if a == "" || a == b {
			t.Fatalf("def_rev %q / %q must differ when the imported values differ", a, b)
		}
		if a != revision(testVariablesModule) {
			t.Fatal("def_rev must be stable for the same module")
		}
	})
	t.Run("load errors", func(t *testing.T) {
		cases := map[string]struct{ module, importLine, want string }{
			"unknown module":       {testVariablesModule, "import: [other]", "variables module other, which is not loaded"},
			"duplicate import":     {testVariablesModule, "import: [grafana, grafana]", "twice"},
			"empty import":         {testVariablesModule, "import: []", "import lists no module"},
			"import is not a list": {testVariablesModule, "import: grafana", "import must be a list"},
			"wrong kind":           {strings.Replace(testVariablesModule, "kind: variables", "kind: module", 1), "import: [grafana]", "kind must be variables"},
			"bad module name":      {strings.Replace(testVariablesModule, "name: grafana", "name: Grafana-1", 1), "import: [grafana]", "invalid module name"},
			"empty values":         {"kind: variables\nname: grafana\nvalues: {}\n", "import: [grafana]", "non-empty map"},
			"bad value name":       {strings.Replace(testVariablesModule, "  windows:", "  Windows:", 1), "import: [grafana]", "invalid value name"},
			"unknown member":       {testVariablesModule + "checks: {}\n", "import: [grafana]", "checks"},
		}
		for name, c := range cases {
			t.Run(name, func(t *testing.T) {
				root := t.TempDir()
				writeFixture(t, root, "variables/grafana.yaml", c.module)
				writeFixture(t, root, "processes/enrich.yaml", importingProcess(c.importLine))
				_, err := LoadDefinitions(root, LoadOptions{})
				if err == nil || !strings.Contains(err.Error(), c.want) {
					t.Fatalf("error %v, want %q", err, c.want)
				}
			})
		}
		root := t.TempDir()
		writeFixture(t, root, "variables/a.yaml", testVariablesModule)
		writeFixture(t, root, "variables/b.yaml", testVariablesModule)
		if _, err := LoadVariables(root); err == nil || !strings.Contains(err.Error(), "collides") {
			t.Fatalf("two files with one module name must collide: %v", err)
		}
	})
	t.Run("shipped variables modules load", func(t *testing.T) {
		modules, err := LoadVariables("../../procedures")
		if err != nil {
			t.Fatal(err)
		}
		grafana := modules["grafana"]
		datasources, _ := grafana["datasources"].(map[string]any)
		if datasources["alerts"] != "vm" {
			t.Fatalf("shipped grafana module = %#v", grafana)
		}
		if _, err := os.Stat("../../docs/v2/examples/variables.example.yaml"); err != nil {
			t.Fatalf("documented example: %v", err)
		}
		raw, err := os.ReadFile("../../docs/v2/examples/variables.example.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := ParseVariables(raw, "variables.example.yaml"); err != nil {
			t.Fatalf("the documented example must parse: %v", err)
		}
	})
}

// TestE40RegisteredVariablesValidatorRejectsLoad verifies that module validation runs at load and
// identifies the file. No active OpenSpec ID defines the variables diagnostic.
func TestE40RegisteredVariablesValidatorRejectsLoad(t *testing.T) {
	RegisterVariablesValidator(func(module string, values map[string]any) error {
		if _, ok := values["datasources"]; !ok {
			return errors.New("variables " + module + ": datasources missing")
		}
		return nil
	})
	t.Cleanup(func() { RegisterVariablesValidator(nil) })
	root := t.TempDir()
	writeFixture(t, root, "variables/grafana.yaml", "kind: variables\nname: grafana\nvalues:\n  windows: {last_1h: {from: now-1h, to: now}}\n")
	_, err := LoadVariables(root)
	if err == nil || !strings.Contains(err.Error(), "datasources missing") || !strings.Contains(err.Error(), "grafana.yaml") {
		t.Fatalf("validator error must fail the load naming the file: %v", err)
	}
	if _, err := LoadVariables("../../procedures"); err != nil {
		t.Fatalf("the shipped module must pass: %v", err)
	}
}
