package effectrt

import (
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// duplicatedTriggerMismatches returns, for one process file, every subject
// that is both a start and a signal trigger, and the subjects among them whose
// signal entry does not carry the same key text (key and keys) as the start
// entry.
func duplicatedTriggerMismatches(t *testing.T, raw []byte) (duplicated, mismatched []string) {
	t.Helper()
	var file struct {
		Start   []Trigger `yaml:"start"`
		Signals []Trigger `yaml:"signals"`
	}
	if err := yaml.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	starts := map[string]Trigger{}
	for _, trigger := range file.Start {
		starts[trigger.Subject] = trigger
	}
	for _, signal := range file.Signals {
		start, ok := starts[signal.Subject]
		if !ok {
			continue
		}
		duplicated = append(duplicated, signal.Subject)
		if signal.Key != start.Key || signal.Keys != start.Keys {
			mismatched = append(mismatched, signal.Subject)
		}
	}
	return duplicated, mismatched
}

// TestF1088SignalKeyCopiesEqualStartKeys guards the signal entries whose
// subject is also a start subject (F-1088, F-1089, F-1090, F-1091): an event on
// such a subject is routed by the start trigger (Engine.triggerFor checks the
// starts first), so the signal entry's key is not evaluated for it and the
// entry only marks the subject as a signal for an existing record
// (process.go, the start-on-existing-record branch). Removing the entry would
// drop such an event as already_started; editing only its key would silently
// do nothing. For every shipped process file the signal entry of such a
// subject must therefore carry the same key text as its start entry. The
// recurring timer aegis.timer.reconcile_gate is held to the same rule: its
// signal key is evaluated for recurring timer payloads and must agree with the
// start key.
func TestF1088SignalKeyCopiesEqualStartKeys(t *testing.T) {
	t.Run("a differing copy is reported", func(t *testing.T) {
		raw := []byte("start:\n  - subject: a.b\n    key: '\"x\"'\nsignals:\n  - subject: a.b\n    key: '\"y\"'\n  - subject: a.c\n    key: '\"z\"'\n")
		duplicated, mismatched := duplicatedTriggerMismatches(t, raw)
		if !slices.Equal(duplicated, []string{"a.b"}) || !slices.Equal(mismatched, []string{"a.b"}) {
			t.Fatalf("duplicated %v, mismatched %v; want [a.b] and [a.b]", duplicated, mismatched)
		}
	})
	t.Run("shipped process files", func(t *testing.T) {
		paths, err := filepath.Glob("../../procedures/processes/*.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) == 0 {
			t.Fatal("no shipped process files found")
		}
		found := []string{}
		for _, path := range paths {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			duplicated, mismatched := duplicatedTriggerMismatches(t, raw)
			name := strings.TrimSuffix(filepath.Base(path), ".yaml")
			for _, subject := range duplicated {
				found = append(found, name+":"+subject)
			}
			if len(mismatched) != 0 {
				t.Errorf("%s: signal entries %v carry a key text different from their start entries", path, mismatched)
			}
		}
		sort.Strings(found)
		// Positive control: the copies named by F-1088…F-1091 and the
		// recurring timer of reconcile_gate are all checked.
		for _, want := range []string{
			"closure:aegis.in.youtrack.state", "closure:aegis.ticket", "link:aegis.alert",
			"reconcile_gate:aegis.host.started", "reconcile_gate:aegis.reconcile.request",
			"reconcile_gate:aegis.timer.reconcile_gate", "ticket:aegis.link",
		} {
			if !slices.Contains(found, want) {
				t.Errorf("duplicated trigger %s was not found among %v", want, found)
			}
		}
	})
}
