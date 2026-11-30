package effectrt

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/procedure"
	"gopkg.in/yaml.v3"
)

// useProcessYAML is a root process that lists use: [helpers].
func useProcessYAML(use string) string {
	return strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"),
		"targets: [grafana.render_panel]", "use: "+use+"\ntargets: [grafana.render_panel]", 1)
}

// TestPRC3ProcessUseRejected covers PRC-3 as amended by the owner's answer
// E-34 (F-312 option (d), amendment P-41): a process definition SHALL NOT
// declare use, in any form, and fails to load naming the member, on both the
// loader the binary runs and the single-document parser; the shipped
// process definitions declare no use and load; procedures keep use.
func TestPRC3ProcessUseRejected(t *testing.T) {
	for name, use := range map[string]string{
		"list of one module": "[helpers]",
		"empty list":         "[]",
		"scalar":             "helpers",
		"duplicated entries": "[helpers, helpers]",
		"null value":         "null",
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			writeFixture(t, root, "processes/enrich.yaml", useProcessYAML(use))
			writeFixture(t, root, "modules/helpers.yaml", "module: helpers\nchecks:\n  ok:\n    all:\n      - that: 'true'\n        error: '\"bad\"'\n")
			_, err := LoadDefinitions(root, LoadOptions{})
			if err == nil || !strings.Contains(err.Error(), "member use is not allowed") || !strings.Contains(err.Error(), "enrich.yaml") {
				t.Fatalf("LoadDefinitions must refuse use naming the member and the file: %v", err)
			}
			_, err = ParseDefinition([]byte(useProcessYAML(use)), "enrich.yaml")
			if err == nil || !strings.Contains(err.Error(), "member use is not allowed") {
				t.Fatalf("ParseDefinition must refuse use naming the member: %v", err)
			}
		})
	}
	t.Run("the same definition without use loads", func(t *testing.T) {
		root := t.TempDir()
		writeFixture(t, root, "processes/enrich.yaml", rootYAML("  start: '{\"state\":\"idle\"}'"))
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil || loaded.Definitions["enrich"] == nil {
			t.Fatalf("a process without use must load: %v", err)
		}
	})
	t.Run("shipped process definitions declare no use and load", func(t *testing.T) {
		entries, err := os.ReadDir("../../procedures/processes")
		if err != nil {
			t.Fatal(err)
		}
		checked := 0
		for _, entry := range entries {
			if filepath.Ext(entry.Name()) != ".yaml" {
				continue
			}
			raw, err := os.ReadFile(filepath.Join("../../procedures/processes", entry.Name()))
			if err != nil {
				t.Fatal(err)
			}
			var doc map[string]any
			if err := yaml.Unmarshal(raw, &doc); err != nil {
				t.Fatalf("%s: %v", entry.Name(), err)
			}
			if _, has := doc["use"]; has {
				t.Errorf("shipped process %s declares use", entry.Name())
			}
			checked++
		}
		if checked == 0 {
			t.Fatal("no shipped process definition was checked")
		}
	})
	t.Run("procedures keep use", func(t *testing.T) {
		root := t.TempDir()
		writeFixture(t, root, "modules/helpers.yaml", "module: helpers\nchecks:\n  ok:\n    all:\n      - that: 'true'\n        error: '\"bad\"'\n")
		writeFixture(t, root, "procedure.yaml", "name: p\nlisten: {subject: aegis.in.x}\nuse: [helpers]\nrequire:\n  - check: helpers.ok\nsteps:\n  - do: stop\n    message: done\n    fields: '{\"x\": 1}'\n")
		if _, err := procedure.Load(root); err != nil {
			t.Fatalf("a procedure listing use must still load: %v", err)
		}
	})
}

// reorderedProcessYAML is the root fixture with every top-level key in a
// different order and a comment; canonically it is the same definition.
const reorderedProcessYAML = `# REG-7: key order and comments are not part of the definition
states:
  idle: {}
  working: {}
  failed: {}
  done: {terminal: true}
transitions:
  start: '{"state":"idle"}'
max_transitions: 1000
max_lifetime: 1h
max_slots: 8
targets: [grafana.render_panel]
signals:
  - {subject: aegis.ticket, key: 'data.ticket'}
  - {subject: aegis.ticket.repeat, key: 'data.ticket'}
  - {subject: aegis.ticket.closed, key: 'data.ticket'}
start: [{subject: aegis.ticket, key: 'data.ticket'}]
initial: idle
name: enrich
kind: process
`

// TestREG7CanonicalDefinitionRevision checks REG-7: def_rev is the first 16
// hex characters of SHA-256 of the canonical definition (EFR-11 canonical
// JSON of the parsed document), so two files differing only in comments or
// key order give the same def_rev while a changed transition gives another.
func TestREG7CanonicalDefinitionRevision(t *testing.T) {
	base := rootYAML("  start: '{\"state\":\"idle\"}'")
	commented := "# REG-7: a comment changes nothing\n" +
		strings.Replace(base, "kind: process", "kind: process    # nor does a trailing one", 1)
	changed := rootYAML("  start: '{\"state\":\"working\"}'")
	rev := func(text string) string {
		def, err := ParseDefinition([]byte(text), "enrich.yaml")
		if err != nil {
			t.Fatalf("ParseDefinition: %v", err)
		}
		return def.DefinitionRev
	}
	baseRev := rev(base)
	if rev(commented) != baseRev {
		t.Fatal("a comment edit changed def_rev")
	}
	if rev(reorderedProcessYAML) != baseRev {
		t.Fatal("a key-order edit changed def_rev")
	}
	if rev(changed) == baseRev {
		t.Fatal("a changed transition left def_rev unchanged")
	}
	hexRE := regexp.MustCompile(`^[0-9a-f]{16}$`)
	if !hexRE.MatchString(baseRev) {
		t.Fatalf("def_rev %q is not the first 16 lowercase hex characters", baseRev)
	}
	var doc any
	if err := yaml.Unmarshal([]byte(base), &doc); err != nil {
		t.Fatal(err)
	}
	full, err := canonicalRevision(doc)
	if err != nil {
		t.Fatal(err)
	}
	if baseRev != full[:16] {
		t.Fatalf("def_rev %q is not the canonical hash prefix %q", baseRev, full[:16])
	}
	// Exact values (F-455): the EFR-11 canonical JSON of the base document and
	// its SHA-256 (checked independently with sha256sum over these bytes).
	const wantCanonical = `{"initial":"idle","kind":"process","max_lifetime":"1h","max_slots":8,"max_transitions":1000,"name":"enrich",` +
		`"signals":[{"key":"data.ticket","subject":"aegis.ticket"},{"key":"data.ticket","subject":"aegis.ticket.repeat"},{"key":"data.ticket","subject":"aegis.ticket.closed"}],` +
		`"start":[{"key":"data.ticket","subject":"aegis.ticket"}],"states":{"done":{"terminal":true},"failed":{},"idle":{},"working":{}},` +
		`"targets":["grafana.render_panel"],"transitions":{"start":"{\"state\":\"idle\"}"}}`
	canonical, err := normalizedJSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	if string(canonical) != wantCanonical {
		t.Fatalf("canonical JSON = %s, want %s", canonical, wantCanonical)
	}
	if full != "8fc633ab151958b27ddd0f5f53e1d22f41d2aa7ee0478a6bdd9204214bca5b28" {
		t.Fatalf("canonical SHA-256 = %s", full)
	}
	if baseRev != "8fc633ab151958b2" {
		t.Fatalf("def_rev = %q, want 8fc633ab151958b2", baseRev)
	}
	// The file load of the reordered document yields the same revision.
	root := t.TempDir()
	writeFixture(t, root, "processes/enrich.yaml", reorderedProcessYAML)
	set, err := LoadDefinitions(root, LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	if len(set.Definitions) != 1 || set.Definitions["enrich"].DefinitionRev != baseRev {
		t.Fatalf("file load disagrees on def_rev: %+v", set.Definitions)
	}
}
