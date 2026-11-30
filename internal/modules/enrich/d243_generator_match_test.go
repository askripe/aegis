package enrich

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// TestEnrichDefinitionMatchesGenerator pins the owner answer E-80 to blocker
// F-1219 (option (a) of D-243, F-1220, P-163): procedures/processes/enrich.yaml is exactly
// what gen_definition.py writes. The test copies the generator into a
// temporary tree with the layout internal/modules/enrich/ and
// procedures/processes/, runs it with python3 -I and compares the written
// definition with the shipped one byte for byte. It writes nothing into the
// repository. Without python3 on PATH the check is skipped.
func TestEnrichDefinitionMatchesGenerator(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skipf("python3 is not on PATH, the generator check is skipped: %v", err)
	}
	generator, err := os.ReadFile("gen_definition.py")
	if err != nil {
		t.Fatal(err)
	}
	shipped, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "processes", "enrich.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	script := filepath.Join(root, "internal", "modules", "enrich", "gen_definition.py")
	target := filepath.Join(root, "procedures", "processes", "enrich.yaml")
	for _, dir := range []string{filepath.Dir(script), filepath.Dir(target)} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(script, generator, 0o600); err != nil {
		t.Fatal(err)
	}
	command := exec.Command(python, "-I", script)
	command.Dir = root
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("generator failed: %v\n%s", err, output)
	}
	generated, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("generator wrote no definition: %v", err)
	}
	if !bytes.Equal(generated, shipped) {
		line, offset := 1, 0
		for offset < len(generated) && offset < len(shipped) && generated[offset] == shipped[offset] {
			if generated[offset] == '\n' {
				line++
			}
			offset++
		}
		t.Fatalf("procedures/processes/enrich.yaml differs from the output of gen_definition.py at byte %d (line %d; generated %d bytes, shipped %d bytes); regenerate it with the generator", offset, line, len(generated), len(shipped))
	}
}
