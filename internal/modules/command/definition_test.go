package command

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

const (
	commandProcessPath  = "../../../procedures/processes/command.yaml"
	commandSettingsPath = "../../../procedures/settings/commands.yaml"
)

func readCommandFile(t *testing.T, relative string) []byte {
	t.Helper()
	raw, err := os.ReadFile(relative)
	if err != nil {
		t.Fatalf("read %s: %v", relative, err)
	}
	return raw
}

func commandTestDir(t *testing.T, settings string) string {
	t.Helper()
	dir := t.TempDir()
	for _, part := range []string{"processes", "settings"} {
		if err := os.Mkdir(filepath.Join(dir, part), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "processes", "command.yaml"), readCommandFile(t, commandProcessPath), 0o600); err != nil {
		t.Fatal(err)
	}
	if settings == "" {
		settings = string(readCommandFile(t, commandSettingsPath))
	}
	if err := os.WriteFile(filepath.Join(dir, "settings", "commands.yaml"), []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestProcessDefinitionCompiles(t *testing.T) {
	loaded, err := effectrt.LoadDefinitions(commandTestDir(t, ""), effectrt.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	definition := loaded.Definitions["command"]
	if definition == nil {
		t.Fatal("command definition was not loaded")
	}
	if definition.Initial != "new" || definition.MaxSlots != 4 || definition.MaxTransitions != 1000 {
		t.Fatalf("unexpected process limits: %+v", definition)
	}
	if reason, disabled := loaded.Disabled["command"]; disabled {
		t.Fatalf("default command settings rejected: %s", reason)
	}
}

// TestCMD15LoadDefinitionsUsesHostAllowLists runs CMD-15 through the complete
// schema and domain-validation path (F-602, F-603, F-604). Custom values pass
// only when the host lists contain them; the effector defaults reject them.
func TestCMD15LoadDefinitionsUsesHostAllowLists(t *testing.T) {
	t.Cleanup(func() { SetAllowedLists(nil, nil) })
	cases := []struct {
		name   string
		member string
		mutate func(map[string]any)
	}{
		{
			name:   "close.state Fixed",
			member: "close.state",
			mutate: func(document map[string]any) {
				document["close"].(map[string]any)["state"] = "Fixed"
			},
		},
		{
			name:   "relink.link_type custom",
			member: "relink.link_type",
			mutate: func(document map[string]any) {
				document["relink"].(map[string]any)["link_type"] = "is blocked by"
			},
		},
		{
			name:   "relink.state Fixed",
			member: "relink.state",
			mutate: func(document map[string]any) {
				document["relink"].(map[string]any)["state"] = "Fixed"
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := commandTestDir(t, "")
			path := filepath.Join(root, "settings", "commands.yaml")
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var document map[string]any
			if err := json.Unmarshal(raw, &document); err != nil {
				t.Fatal(err)
			}
			tc.mutate(document)
			raw, err = json.MarshalIndent(document, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatal(err)
			}

			SetAllowedLists(
				[]string{"Done", "Duplicate", "Fixed"},
				[]string{"Relates", "duplicates", "is blocked by"},
			)
			loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
			if err != nil {
				t.Fatalf("LoadDefinitions with expanded host lists: %v", err)
			}
			if reason, disabled := loaded.Disabled["command"]; disabled {
				t.Fatalf("%s in the expanded host lists must load: %s", tc.member, reason)
			}

			SetAllowedLists(nil, nil)
			loaded, err = effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
			if err != nil {
				t.Fatalf("LoadDefinitions with default host lists: %v", err)
			}
			reason, disabled := loaded.Disabled["command"]
			if !disabled || !strings.Contains(reason, tc.member) || !strings.Contains(reason, "not writable") {
				t.Fatalf("%s outside the default host lists must be rejected by domain validation: disabled=%t reason=%q", tc.member, disabled, reason)
			}
		})
	}
}
