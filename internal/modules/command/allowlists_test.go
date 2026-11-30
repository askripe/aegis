package command

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// TestCMD15HostAllowListsAtLoad covers CMD-15 as amended by P-46 (owner
// answer E-35, F-536 option (a)): the registered settings validator checks
// settings/commands.yaml against the host's configured allow lists, not
// against built-in ones; a list without the configured state fails the
// load, and a wider list admits a state the built-in list lacks.
func TestCMD15HostAllowListsAtLoad(t *testing.T) {
	t.Cleanup(func() { SetAllowedLists(nil, nil) })
	load := func(t *testing.T, mutate func(map[string]any)) map[string]any {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "settings", "commands.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		var native any
		if err := yaml.Unmarshal(raw, &native); err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(native)
		if err != nil {
			t.Fatal(err)
		}
		var document map[string]any
		if err := json.Unmarshal(encoded, &document); err != nil {
			t.Fatal(err)
		}
		if mutate != nil {
			mutate(document)
		}
		return document
	}
	t.Run("host list without Duplicate fails the shipped relink.state", func(t *testing.T) {
		SetAllowedLists([]string{"Done"}, []string{"Relates", "duplicates"})
		err := ValidateLoadedSettings(load(t, nil))
		if err == nil || !strings.Contains(err.Error(), "relink.state") {
			t.Fatalf("relink.state Duplicate outside the host list must fail load: %v", err)
		}
	})
	t.Run("host list without duplicates fails the shipped link type", func(t *testing.T) {
		SetAllowedLists([]string{"Done", "Duplicate"}, []string{"Relates"})
		err := ValidateLoadedSettings(load(t, nil))
		if err == nil || !strings.Contains(err.Error(), "relink.link_type") {
			t.Fatalf("relink.link_type duplicates outside the host list must fail load: %v", err)
		}
	})
	t.Run("wider host list admits a configured state", func(t *testing.T) {
		SetAllowedLists([]string{"Done", "Duplicate", "Fixed"}, []string{"Relates", "duplicates"})
		err := ValidateLoadedSettings(load(t, func(document map[string]any) {
			document["close"].(map[string]any)["state"] = "Fixed"
		}))
		if err != nil {
			t.Fatalf("close.state Fixed in the host list must load: %v", err)
		}
		SetAllowedLists(nil, nil)
		err = ValidateLoadedSettings(load(t, func(document map[string]any) {
			document["close"].(map[string]any)["state"] = "Fixed"
		}))
		if err == nil || !strings.Contains(err.Error(), "close.state") {
			t.Fatalf("without host lists the effector defaults apply and Fixed must fail: %v", err)
		}
	})
}
