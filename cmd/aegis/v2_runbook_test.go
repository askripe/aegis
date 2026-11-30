package main

import (
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRunbookAegisCommandLinesParse pins F-92: every aegis command line the
// runbook shows an operator in an sh code block is accepted by the binary's
// own invocation grammar. The assertion lives here, next to
// parseV2Invocation, so no production API is exported for a deploy-side test.
func TestRunbookAegisCommandLinesParse(t *testing.T) {
	lines := runbookAegisCommandLines(t)
	if len(lines) < 5 {
		t.Fatalf("runbook aegis command lines = %d, want the documented operator commands", len(lines))
	}
	accepted := 0
	for _, line := range lines {
		args := strings.Fields(line)
		if args[0] != "aegis" {
			t.Errorf("runbook command line %q does not start with aegis", line)
			continue
		}
		// The runbook's flag placement is main's: global flags before the
		// subcommand, command-local flags after it.
		fs := flag.NewFlagSet("aegis", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		fs.String("config", "", "path of aegis.yaml")
		fs.String("roles", "", "comma-separated v2 roles")
		if err := fs.Parse(args[1:]); err != nil {
			t.Errorf("runbook command line %q: %v", line, err)
			continue
		}
		if _, _, _, err := parseV2Invocation("", fs.Args()); err != nil {
			t.Errorf("runbook command line %q: %v", line, err)
			continue
		}
		accepted++
	}
	if accepted != len(lines) {
		t.Fatalf("accepted %d of %d runbook command lines", accepted, len(lines))
	}
}

// runbookAegisCommandLines extracts every line that starts with the aegis
// binary inside an sh code block of docs/v2/runbook.md.
func runbookAegisCommandLines(t *testing.T) []string {
	t.Helper()
	path, err := filepath.Abs(filepath.Join("..", "..", "docs", "v2", "runbook.md"))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	inBlock := false
	for _, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "```sh"):
			inBlock = true
		case strings.HasPrefix(trimmed, "```"):
			inBlock = false
		case inBlock && strings.HasPrefix(trimmed, "aegis"):
			out = append(out, trimmed)
		}
	}
	return out
}
