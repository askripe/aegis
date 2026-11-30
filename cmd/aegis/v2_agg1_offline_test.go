package main

import (
	"slices"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

// TestAGG1OfflineLoadKeepsOnlyKnownSinks checks the offline administrative
// load of F-597 (F-884), which aegis migrate and aegis replay use: with the
// explicit known-operation set (youtrack.comment, grafana.render_panel) the
// aggregate type stays enabled and keeps exactly the three shipped families;
// with no operation registered every family is removed. The set equals
// "everything registered" for any settings that load at all: the settings
// schema and validateFamily admit only these two sinks.
func TestAGG1OfflineLoadKeepsOnlyKnownSinks(t *testing.T) {
	cfg := roleTestConfig(t, "nats://127.0.0.1:1", writeAGG1Procedures(t))
	familyKeys := func(t *testing.T, registered func(target, op string) bool) []string {
		t.Helper()
		load := func() (*effectrt.LoadResult, error) { return loadV2Definitions(cfg) }
		if registered != nil {
			load = func() (*effectrt.LoadResult, error) { return loadV2DefinitionsWithOperations(cfg, registered) }
		}
		offline, err := load()
		if err != nil {
			t.Fatal(err)
		}
		if reason := offline.Disabled["aggregate"]; reason != "" {
			t.Fatalf("aggregate disabled offline: %s", reason)
		}
		families := offline.Definitions["aggregate"].Settings.(map[string]any)["families"].(map[string]any)
		keys := make([]string, 0, len(families))
		for key := range families {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		return keys
	}
	if got, want := familyKeys(t, nil), []string{"render_coalesce", "yt_repeat", "yt_slices"}; !slices.Equal(got, want) {
		t.Fatalf("offline families = %v, want %v", got, want)
	}
	if got := familyKeys(t, func(string, string) bool { return false }); len(got) != 0 {
		t.Fatalf("families with nothing registered = %v, want none", got)
	}
}
