package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effectors/youtrack"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
)

// TestYTE_14_LiveDuplicateIssuesCounted runs the real host and YouTrack
// effector role composition against a YouTrack double that already holds two
// own issues with the create marker: the create_issue result reuses the oldest
// and reports the other in duplicates, which the effector SHALL log as
// duplicate_issues and SHALL count by a metric (YTE-14), read here from the
// admin /metrics endpoint of the process.
func TestYTE_14_LiveDuplicateIssuesCounted(t *testing.T) {
	marker := "aegis2i" + strings.Repeat("0", 64) + "e42"
	ownIssue := func(issue string, created int64) map[string]any {
		return map[string]any{"id": "id-" + issue, "idReadable": issue, "summary": "created by aegis", "created": created,
			"resolved": nil, "reporter": map[string]any{"login": "aegis-bot"}, "project": map[string]any{"shortName": "SRE"},
			"customFields": []any{map[string]any{"name": youtrack.AegisIDField, "value": marker}}}
	}
	found, err := json.Marshal([]any{ownIssue("SRE-8", 2), ownIssue("SRE-7", 1)})
	if err != nil {
		t.Fatal(err)
	}
	var created atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ytToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case r.URL.Path == "/api/admin/projects/SRE/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Aegis ID"}}]`)
		case r.URL.Path == "/api/admin/projects/SRE":
			_, _ = io.WriteString(w, `{"id":"project-1"}`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodGet:
			if r.URL.Query().Get("$skip") != "0" {
				_, _ = io.WriteString(w, `[]`)
				return
			}
			_, _ = w.Write(found)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodPost:
			created.Add(1)
			_, _ = io.WriteString(w, `{"id":"9","idReadable":"SRE-9"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	server := testnats.Start(t)
	dir := t.TempDir()
	writeProcess(t, dir, "dupwriter", `kind: process
name: dupwriter
initial: creating
start:
  - subject: aegis.test.dupwriter
    key: 'event.data.key'
targets: [youtrack.create_issue]
max_slots: 1
states:
  creating: {}
  done:
    terminal: true
transitions:
  start: '{"state":"creating","data":{},"calls":[{"slot":"create","target":"youtrack.create_issue","args":{"project":"SRE","summary":"dup","description":"dup","marker":"`+marker+`"},"timeout":duration("1m")}]}'
  result: 'slot == "create" && result.status == "ok" ? {"state":"done","data":{},"result":{"outcome":"accepted"}} : {"state":"done","data":{},"result":{"outcome":"failed"}}'
`)
	cfg := roleTestConfig(t, server.URL(), dir)
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"SRE"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- runV2Roles(ctx, cfg, []config.Role{config.RoleHost, config.EffectorRole("youtrack")}, logger)
	}()
	admin := waitAdminAddress(t, &output, "admin", result)
	readyResponse := getEventually(t, "http://"+admin+"/readyz")
	readyResponse.Body.Close()
	before := scrapeMetrics(t, admin)
	if value, ok := seriesValue(before, `aegis_youtrack_duplicate_issues_total{op="create_issue",target="youtrack"}`); ok && value != 0 {
		t.Fatalf("duplicate counter = %v before any create", value)
	}
	if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{
		Subject: "aegis.test.dupwriter", MsgID: "dup-1", Data: []byte(`{"key":"one"}`),
	}); err != nil {
		t.Fatal(err)
	}
	waitSeries(t, admin, []seriesCheck{
		{`aegis_results_total{kind="effector",op="create_issue",status="ok",target="youtrack"}`, equal(1), "1"},
		{`aegis_youtrack_duplicate_issues_total{op="create_issue",target="youtrack"}`, equal(1), "1 (one create result with duplicates)"},
	})
	if created.Load() != 0 {
		t.Fatalf("YouTrack create calls = %d, want 0 (the oldest own issue is reused)", created.Load())
	}
	lines := logcheck.Find(output.String(), "duplicate_issues")
	if len(lines) != 1 {
		t.Fatalf("duplicate_issues records = %d, want 1:\n%s", len(lines), output.String())
	}
	sum := sha256.Sum256([]byte(marker))
	if issues := lines[0].String("issues"); issues != `["SRE-8"]` || lines[0].String("marker_hash") != hex.EncodeToString(sum[:])[:40] || lines[0].Level != "WARN" {
		t.Fatalf("duplicate_issues record = %+v, want WARN with issues [SRE-8] and the marker hash", lines[0])
	}
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}
