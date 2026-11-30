package scheduler_test

import (
	"log/slog"
	"os"
	"testing"
)

// TestMain discards the process-wide default logger for this test binary
// (F-595). Components built by these tests without a logger fall back to
// slog.Default(); their records are not under test here (tests that assert log
// records pass their own logger), and as default text lines they would bury
// the output of a failing test.
func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.DiscardHandler))
	os.Exit(m.Run())
}
