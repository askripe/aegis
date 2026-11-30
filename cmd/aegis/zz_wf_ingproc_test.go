package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/testnats"
)

// wfInvalidHTTPProcedure is an HTTP-triggered procedure whose body would fail
// validation if the host compiled it: the step type is not in the closed set.
// The host must retire the file before compiling, so the invalid body must
// never become a load error (PRC-1 / PRC-18 / F-198).
const wfInvalidHTTPProcedure = `name: youtrack
listen: {http: /v1/youtrack}
steps:
  - do: transmogrify
`

// wfBusProcedure is one valid bus-triggered procedure the host must keep.
const wfBusProcedure = `name: ticket
listen: {subject: aegis.in.ticket}
steps:
  - do: compute
    value: '"ok"'
`

// wfWriteProcedureFile writes one procedure file into the procedures dir.
func wfWriteProcedureFile(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// wfRetiredRecords decodes the captured JSON log and keeps the WARN
// `procedure retired` records.
func wfRetiredRecords(t *testing.T, output string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line %q is not one JSON object: %v", line, err)
		}
		if record["msg"] == "procedure retired" {
			records = append(records, record)
		}
	}
	return records
}

// TestF198HostRetiresHTTPProcedureWithoutLoading proves the PRC-1 THEN at the
// loader boundary: with an HTTP-triggered file whose body is invalid, the host
// load logs exactly one WARN `procedure retired` naming the file, does not
// load the procedure into the set and keeps the bus procedures.
func TestF198HostRetiresHTTPProcedureWithoutLoading(t *testing.T) {
	dir := t.TempDir()
	httpFile := wfWriteProcedureFile(t, dir, "youtrack.yaml", wfInvalidHTTPProcedure)
	wfWriteProcedureFile(t, dir, "ticket.yaml", wfBusProcedure)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	cfg := config.V2Config{Host: &config.HostConfig{ProceduresDir: dir}}
	set, err := loadOrderedProcedures(cfg, logger)
	if err != nil {
		t.Fatalf("host load failed on a retired HTTP file: %v\nlogs: %s", err, logs.String())
	}
	if set.Procedure("youtrack") != nil || len(set.HTTPProcedures()) != 0 {
		t.Fatalf("HTTP-triggered procedure was loaded into the set: %+v", set.Procedures)
	}
	if set.Procedure("ticket") == nil {
		t.Fatalf("bus procedure missing after retirement: %+v", set.Procedures)
	}
	retired := wfRetiredRecords(t, logs.String())
	if len(retired) != 1 {
		t.Fatalf("procedure retired records = %d, want exactly 1: %s", len(retired), logs.String())
	}
	if retired[0]["level"] != "WARN" {
		t.Errorf("retirement level = %v, want WARN", retired[0]["level"])
	}
	if retired[0]["file"] != httpFile {
		t.Errorf("retirement file = %v, want %s", retired[0]["file"], httpFile)
	}
	if logs.String() != "" && strings.Contains(logs.String(), "unknown step type") {
		t.Errorf("the invalid body of the retired file was compiled: %s", logs.String())
	}
}

// TestF198HostStartsUpWithRetiredHTTPFile proves the PRC-1 THEN through the
// real role composition: a host whose procedures dir holds an HTTP-triggered
// file with an invalid body starts up, becomes ready, logs exactly one WARN
// `procedure retired` naming the file and stops cleanly.
func TestF198HostStartsUpWithRetiredHTTPFile(t *testing.T) {
	server := testnats.Start(t)
	dir := writeRoleProcess(t)
	httpFile := wfWriteProcedureFile(t, dir, "youtrack.yaml", wfInvalidHTTPProcedure)
	cfg := roleTestConfig(t, server.URL(), dir)
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.RoleHost}, logger) }()
	admin := waitAdminAddress(t, &output, "admin", result)
	response := getEventually(t, "http://"+admin+"/readyz")
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("host with a retired HTTP file is not ready: readyz = %d\n%s", response.StatusCode, output.String())
	}
	retired := wfRetiredRecords(t, output.String())
	if len(retired) != 1 {
		t.Fatalf("procedure retired records = %d, want exactly 1: %s", len(retired), output.String())
	}
	if retired[0]["file"] != httpFile {
		t.Errorf("retirement file = %v, want %s", retired[0]["file"], httpFile)
	}
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatalf("host did not stop cleanly: %v\n%s", err, output.String())
	}
}
