package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeCheckerFile(t *testing.T, root, relative, content string) {
	t.Helper()
	path := filepath.Join(root, relative)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func captureCheckerOutput(t *testing.T, fn func()) string {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	defer func() { os.Stdout = old }()
	fn()
	_ = w.Close()
	os.Stdout = old
	raw, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	return string(raw)
}

func TestProcessLayerCheckerAcceptsV2Graph(t *testing.T) {
	for module, layer := range grafanaLayers {
		t.Run(module, func(t *testing.T) {
			root := t.TempDir()
			calls := []string{}
			for target := range grafanaAllowedCalls[module] {
				calls = append(calls, target)
			}
			// Keep calls and targets in the same deterministic order for readable fixtures.
			calls = sortedStrings(calls)
			content := fmt.Sprintf("kind: process\nname: %s\nlayer: %s\ncalls: [%s]\ntargets: [%s]\n", module, layer, strings.Join(calls, ", "), strings.Join(calls, ", "))
			writeCheckerFile(t, root, "processes/"+module+".yaml", content)
			failed := 0
			checkProcesses(root, &failed)
			if failed != 0 {
				t.Fatalf("valid graph failed %d checks", failed)
			}
		})
	}
}

func sortedStrings(in []string) []string {
	out := append([]string(nil), in...)
	for i := 0; i < len(out); i++ {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

func TestProcessLayerCheckerRejectsForbiddenEdges(t *testing.T) {
	for _, tc := range []struct {
		name, module, target string
	}{
		{"high level to primitive", "context_alert", "grafana.render_panel"},
		{"root to low level", "enrich", "panel_render_attach"},
		{"root to comment writer", "enrich", "ticket_comment_once"},
		{"high level to aggregate", "ticket_note", "aggregate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			layer := grafanaLayers[tc.module]
			writeCheckerFile(t, root, "processes/"+tc.module+".yaml", fmt.Sprintf("kind: process\nname: %s\nlayer: %s\ncalls: [%s]\ntargets: [%s]\n", tc.module, layer, tc.target, tc.target))
			failed := 0
			output := captureCheckerOutput(t, func() { checkProcesses(root, &failed) })
			want := fmt.Sprintf("layer violation: %s -> %s", tc.module, tc.target)
			if failed == 0 || !strings.Contains(output, want) {
				t.Fatalf("failure = %d, output %q; want %q", failed, output, want)
			}
		})
	}
}

func TestProcessLayerCheckerRequiresCallsTargetsEquality(t *testing.T) {
	root := t.TempDir()
	writeCheckerFile(t, root, "processes/panel_resolve.yaml", "kind: process\nname: panel_resolve\nlayer: low\ncalls: [grafana.dashboard]\ntargets: [grafana.search]\n")
	failed := 0
	checkProcesses(root, &failed)
	if failed == 0 {
		t.Fatal("calls/targets mismatch was accepted")
	}
}

func TestProcessLayerCheckerUsesRootTargetsWithoutCallsMetadata(t *testing.T) {
	root := t.TempDir()
	writeCheckerFile(t, root, "processes/enrich.yaml", "kind: process\nname: enrich\ntargets: [panel_render_attach]\n")
	failed := 0
	output := captureCheckerOutput(t, func() { checkProcesses(root, &failed) })
	if failed == 0 || !strings.Contains(output, "layer violation: enrich -> panel_render_attach") {
		t.Fatalf("failure = %d, output = %q", failed, output)
	}
}

// The ledger equality tests moved to the single repository copy of the
// ITI-A-448 child list: internal/grafanalib (E-26 / F-140 removed this
// checker's second frozen copy, which had drifted).
