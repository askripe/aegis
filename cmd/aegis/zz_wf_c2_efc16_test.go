package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// writeBlockedCallerProcess writes one procedures directory with two process
// types: fanon has no targets and runs immediately, caller declares
// youtrack.create_issue, so it is blocked until a YouTrack effector registers.
func writeBlockedCallerProcess(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	fanon := `kind: process
name: fanon
initial: ready
start:
  - subject: aegis.test.fanon
    key: 'event.data.key'
targets: []
states:
  ready: {}
  done:
    terminal: true
transitions:
  start: '{"state":"done","data":{},"result":{"outcome":"ok"}}'
`
	caller := `kind: process
name: caller
initial: ready
start:
  - subject: aegis.test.caller
    key: 'event.data.key'
targets: [youtrack.create_issue]
max_slots: 1
states:
  ready: {}
  waiting: {}
  done:
    terminal: true
transitions:
  start: '{"state":"waiting","data":{},"calls":[{"slot":"create","target":"youtrack.create_issue","args":{"project":"OPS","summary":"on the fly","description":"on the fly","marker":"aegis2i0000000000000000000000000000000000000000000000000000000000000001e42"},"timeout":duration("1m")}]}'
  result: '{"state":"done","data":{},"result":{"outcome":"ok"}}'
`
	for name, text := range map[string]string{"fanon": fanon, "caller": caller} {
		if err := os.WriteFile(filepath.Join(dir, "processes", name+".yaml"), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// TestWFC2_EffectorOnTheFlyUnblocksTheType pins EFC-16's "New effector on the
// fly" on the production composition: with no YouTrack effector, the host
// blocks the caller type and never fetches it; once the production effector
// role registers, the caller type starts within one registry heartbeat and the
// already-running type is left running.
func TestWFC2_EffectorOnTheFlyUnblocksTheType(t *testing.T) {
	var created atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ytToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case r.URL.Path == "/api/admin/projects/OPS/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Aegis ID"}}]`)
		case r.URL.Path == "/api/admin/projects/OPS":
			_, _ = io.WriteString(w, `{"id":"project-1"}`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodGet:
			_, _ = io.WriteString(w, `[]`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodPost:
			created.Add(1)
			_, _ = io.WriteString(w, `{"id":"1","idReadable":"OPS-1"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), writeBlockedCallerProcess(t))
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	proc, err := checkConn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}

	var output, effOutput lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.RoleHost}, logger) }()
	admin := waitAdminAddress(t, &output, "admin", result)
	response := getEventually(t, "http://"+admin+"/readyz")
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("host readyz = %d: %s", response.StatusCode, output.String())
	}

	// fanon has no targets and starts; caller is blocked on its target.
	if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.test.fanon", MsgID: "fanon-1", Data: []byte(`{"key":"fanon-1"}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.test.caller", MsgID: "caller-1", Data: []byte(`{"key":"blocked-1"}`)}); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 5*time.Second, func() bool {
		_, err := proc.Get(context.Background(), "proc.fanon."+effectrt.ProcessID("fanon", "fanon-1"))
		return err == nil
	}, "target-less type did not start")
	if _, err := proc.Get(context.Background(), "proc.caller."+effectrt.ProcessID("caller", "blocked-1")); err == nil {
		t.Fatal("blocked caller type fetched its queued start event without any effector")
	}
	if !strings.Contains(output.String(), `"msg":"process blocked"`) {
		t.Fatalf("host did not log the blocked type: %s", output.String())
	}

	// The YouTrack effector role starts; within one heartbeat the host starts
	// the caller type and its queued start event commits. The role logs into
	// its own buffer, so the wait below is the effector's own admin listener
	// and its stop cannot race its startup.
	effCtx, effCancel := context.WithCancelCause(context.Background())
	effResult := make(chan error, 1)
	go func() {
		effResult <- runV2Roles(effCtx, cfg, []config.Role{config.EffectorRole("youtrack")}, slog.New(slog.NewJSONHandler(&effOutput, nil)))
	}()
	waitAdminAddress(t, &effOutput, "admin", effResult)
	waitCondition(t, 10*time.Second, func() bool {
		_, err := proc.Get(context.Background(), "proc.caller."+effectrt.ProcessID("caller", "blocked-1"))
		return err == nil
	}, "caller type did not start within one heartbeat after the effector registered")
	waitCondition(t, 10*time.Second, func() bool { return created.Load() == 1 },
		"the queued call was not executed against the effector upstream")

	// Nothing else was restarted: the target-less type still commits new events.
	if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.test.fanon", MsgID: "fanon-2", Data: []byte(`{"key":"fanon-2"}`)}); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 5*time.Second, func() bool {
		_, err := proc.Get(context.Background(), "proc.fanon."+effectrt.ProcessID("fanon", "fanon-2"))
		return err == nil
	}, "the running type stopped when the effector registered")
	if strings.Contains(output.String(), `"msg":"module halted"`) {
		t.Fatalf("effector registration halted a running type: %s", output.String())
	}

	effCancel(core.Stop{Signal: "SIGTERM"})
	if err := <-effResult; err != nil {
		t.Fatalf("effector stop: %v; output=%s", err, output.String())
	}
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatalf("host stop: %v; output=%s", err, output.String())
	}
}
