package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/testnats"
)

// lockedBuffer is a goroutine-safe log sink: the NATS client logs from its
// own callbacks while the test reads.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// requireJSONRecords asserts that every line written to the sink is one JSON
// object and that each of the wanted messages appears at least once
// (openspec/specs/process-lifecycle/spec.md: «Every process log record SHALL be
// one JSON object on one line»).
func requireJSONRecords(t *testing.T, sink *lockedBuffer, want ...string) {
	t.Helper()
	seen := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(sink.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line is not one JSON object: %q (%v)", line, err)
		}
		if msg, ok := record["msg"].(string); ok {
			seen[msg] = true
		}
	}
	for _, msg := range want {
		if !seen[msg] {
			t.Fatalf("record %q did not reach the role logger; got:\n%s", msg, sink.String())
		}
	}
}

// TestF593RoleConnectionsLogThroughTheRoleLogger pins F-593: the NATS
// connections the host role, the effector role and the administrative
// commands open write their records («NATS connected», «store ready») to the
// logger the process passes in, the JSON logger of main, and not to the
// process-wide default text logger.
func TestF593RoleConnectionsLogThroughTheRoleLogger(t *testing.T) {
	server := testnats.Start(t)
	t.Run("host connection", func(t *testing.T) {
		sink := &lockedBuffer{}
		conn, err := openV2Host(context.Background(), roleTestConfig(t, server.URL(), t.TempDir()), false, slog.New(slog.NewJSONHandler(sink, nil)))
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		requireJSONRecords(t, sink, "NATS connected", "store ready")
	})
	t.Run("effector connection", func(t *testing.T) {
		sink := &lockedBuffer{}
		conn, err := openV2Effector(context.Background(), roleTestConfig(t, server.URL(), t.TempDir()), zzObservability(t).role("effector"), slog.New(slog.NewJSONHandler(sink, nil)))
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		requireJSONRecords(t, sink, "NATS connected", "store ready")
	})
	t.Run("administrative command", func(t *testing.T) {
		cfg := roleTestConfig(t, server.URL(), t.TempDir())
		creator, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		creator.Close()
		sink := &lockedBuffer{}
		if err := runV2Inventory(context.Background(), cfg, io.Discard, slog.New(slog.NewJSONHandler(sink, nil))); err != nil {
			t.Fatal(err)
		}
		requireJSONRecords(t, sink, "NATS connected", "store ready")
	})
	t.Run("default logger receives nothing", func(t *testing.T) {
		previous := slog.Default()
		defaultSink := &lockedBuffer{}
		slog.SetDefault(slog.New(slog.NewTextHandler(defaultSink, nil)))
		t.Cleanup(func() { slog.SetDefault(previous) })
		conn, err := openV2Host(context.Background(), roleTestConfig(t, server.URL(), t.TempDir()), false, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		effector, err := openV2Effector(context.Background(), roleTestConfig(t, server.URL(), t.TempDir()), zzObservability(t).role("effector"), slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		effector.Close()
		if got := defaultSink.String(); got != "" {
			t.Fatalf("role connections wrote to the default logger:\n%s", got)
		}
	})
}
