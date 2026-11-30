package core

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/askripe/aegis/internal/procedure"
)

// nowDir is procedures/now, which every core test uses as procedures.dir.
const nowDir = "../../procedures/now"

// Test constants mirror the names, subjects, paths, and limits declared by the
// active procedures.
const (
	linkingName  = "linking"        // linker.ConsumerName
	ticketName   = "ticket"         // ticket.ConsumerName
	closureName  = "closure"        // closure.ConsumerName
	youtrackName = "youtrack"       // the HTTP procedure of youtrack.yaml
	youtrackPath = "/v1/youtrack"   // youtrack.Path
	linkSubject  = "aegis.link"     // linker.Subject
	closeSubject = "aegis.youtrack" // youtrack.Subject
	maxBody      = 4 << 20          // youtrack.MaxBody
)

// loadNow loads procedures/now directly through the loader without copying it.
func loadNow(t testing.TB) *procedure.Set {
	t.Helper()
	set, err := procedure.Load(nowDir)
	if err != nil {
		t.Fatalf("load %s: %v", nowDir, err)
	}
	for _, n := range []string{linkingName, ticketName, closureName, youtrackName} {
		if set.Procedure(n) == nil {
			t.Fatalf("%s has no procedure %q", nowDir, n)
		}
	}
	return set
}

// writeProcs writes a procedures directory of the test: files by file name
// (a name with "modules/" goes to the modules subdirectory).
func writeProcs(t testing.TB, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}
