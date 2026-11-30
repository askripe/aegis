package aggregate

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

func TestAggregateDefinitionLoads(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "processes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "settings"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"processes/aggregate.yaml", "settings/aggregate.yaml"} {
		raw, err := os.ReadFile(filepath.Join("../../../procedures", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	definition := loaded.Definitions["aggregate"]
	if definition == nil {
		t.Fatal("aggregate definition was not loaded")
	}
	if reason, disabled := loaded.Disabled["aggregate"]; disabled {
		t.Fatalf("aggregate settings: %s", reason)
	}
	if definition.States[definition.Initial].Start == "" && definition.Transitions.Start == "" {
		t.Fatal("aggregate declares no start transition")
	}
}
