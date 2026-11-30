package celenv

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

// Whole-procedure CEL tests need the procedure loader and runner, both of which
// import celenv. To avoid an import cycle, this file declares hooks in package
// celenv; rig_test.go, in package celenv_test within the same test binary,
// fills them during init. Package celenv itself never imports those packages.

// TestRig runs procedures loaded from a directory over memory fakes.
type TestRig interface {
	// Run runs the bus procedure name on payload with stream sequence seq.
	Run(name, payload string, seq uint64) error
	// Value is the bytes stored under key k of the data store.
	Value(k string) string
	// Events are the published event payloads in order.
	Events() []string
	// Logs is the log output so far; ResetLogs empties it.
	Logs() string
	ResetLogs()
	// HTTPHandler is the handler of the HTTP-triggered procedure name.
	HTTPHandler(name string) http.Handler
}

// Hooks set by rig_test.go.
var (
	NewTestRig       func(t *testing.T, dir string) TestRig
	LoadProcedures   func(dir string) error
	NowLinkingValues func(dir string) ([]*Program, error)
)

func newTestRig(t *testing.T, files map[string]string) TestRig {
	t.Helper()
	if NewTestRig == nil {
		t.Fatal("NewTestRig hook not set")
	}
	return NewTestRig(t, writeDir(t, files))
}

func loadProcedures(t *testing.T, dir string) error {
	t.Helper()
	if LoadProcedures == nil {
		t.Fatal("LoadProcedures hook not set")
	}
	return LoadProcedures(dir)
}

func nowLinkingValues(t *testing.T, dir string) ([]*Program, error) {
	t.Helper()
	if NowLinkingValues == nil {
		t.Fatal("NowLinkingValues hook not set")
	}
	return NowLinkingValues(dir)
}

// writeDir writes files (relative path -> text) into a temporary directory.
func writeDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for rel, text := range files {
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}
