package procedure

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
)

// TestPRC1HostRetiresInvalidHTTPBody proves the PRC-1 retirement happens
// before validation: a bus-invalid body of an HTTP-triggered file must not
// stop LoadHost, the file must not be loaded, and the one WARN
// `procedure retired` record must name it. The same body stays fatal for the
// v1 migration loader, which still compiles HTTP files.
func TestPRC1HostRetiresInvalidHTTPBody(t *testing.T) {
	// "transmogrify" is not in the closed step set, so the body would fail
	// validation the moment the host compiled it.
	httpProcedure := "name: youtrack\nlisten: {http: /v1/youtrack}\nsteps:\n  - do: transmogrify\n"
	root := writeProcedureTree(t, map[string]string{
		"youtrack.yaml": httpProcedure,
		"ticket.yaml":   busProcedure("ticket", "aegis.in.ticket", computeStep),
	})
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	set, err := LoadHost(root, logger)
	if err != nil {
		t.Fatalf("invalid body of an HTTP-triggered file stopped the host load: %v", err)
	}
	if set.Procedure("youtrack") != nil || len(set.HTTPProcedures()) != 0 {
		t.Fatalf("HTTP-triggered procedure was loaded into the host set: %+v", set.Procedures)
	}
	if set.Procedure("ticket") == nil {
		t.Fatalf("bus procedure missing after retirement: %+v", set.Procedures)
	}
	var retired []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var record map[string]any
		if line == "" {
			continue
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line %q is not one JSON object: %v", line, err)
		}
		if record["msg"] == "procedure retired" {
			retired = append(retired, record)
		}
	}
	if len(retired) != 1 {
		t.Fatalf("procedure retired records = %d, want exactly 1: %s", len(retired), logs.String())
	}
	if retired[0]["level"] != "WARN" {
		t.Errorf("retirement level = %v, want WARN", retired[0]["level"])
	}
	if retired[0]["file"] != filepath.Join(root, "youtrack.yaml") {
		t.Errorf("retirement file = %v, want %s", retired[0]["file"], filepath.Join(root, "youtrack.yaml"))
	}
	// The body really is invalid: the v1 migration loader, which still compiles
	// HTTP files, rejects it.
	if _, err := Load(root); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "unknown step type") {
		t.Fatalf("v1 loader accepted a bus-invalid body: %v", err)
	}
	// A nil logger must not panic on retirement (LoadHost default).
	if _, err := LoadHost(root, nil); err != nil {
		t.Fatalf("retirement with the default logger failed: %v", err)
	}
}
