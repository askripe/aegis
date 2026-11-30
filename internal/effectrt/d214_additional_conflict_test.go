package effectrt

import (
	"strings"
	"testing"
)

func additionalModule(name, uid string) string {
	return "kind: variables\nname: " + name + "\nvalues:\n  datasources:\n    prom2: {type: prometheus, uid: " + uid + "}\n"
}

// This test checks load-time validation of conflicting additional datasource aliases at the
// EFR-22 and EFC-15 boundaries. No active OpenSpec ID defines the exact variables diagnostic.
func TestD214AdditionalDatasourceConflict(t *testing.T) {
	t.Run("different uids fail the load naming both modules", func(t *testing.T) {
		for range 5 {
			root := t.TempDir()
			writeFixture(t, root, "variables/one.yaml", additionalModule("one", "u1"))
			writeFixture(t, root, "variables/two.yaml", additionalModule("two", "u2"))
			_, err := LoadVariables(root)
			if err == nil || err.Error() != "variables modules one and two give datasource prom2 different uids" {
				t.Fatalf("load error = %v", err)
			}
			writeFixture(t, root, "processes/enrich.yaml", importingProcess("import: [one]"))
			if _, err := LoadDefinitions(root, LoadOptions{}); err == nil || !strings.Contains(err.Error(), "datasource prom2 different uids") {
				t.Fatalf("definitions load error = %v", err)
			}
		}
	})
	t.Run("equal uids load", func(t *testing.T) {
		root := t.TempDir()
		writeFixture(t, root, "variables/one.yaml", additionalModule("one", "u1"))
		writeFixture(t, root, "variables/two.yaml", additionalModule("two", "u1"))
		modules, err := LoadVariables(root)
		if err != nil || len(modules) != 2 {
			t.Fatalf("modules = %v, err = %v", modules, err)
		}
	})
}
