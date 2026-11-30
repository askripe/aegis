package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
)

type expectedPreflightCheck struct {
	name   string
	state  string
	reason string
}

// TestF673YouTrackPreflightCheckReportsLoggedAtStartupAndPeriodically runs the
// production YouTrack role. Its startup report and a later ticker report must
// each emit one record per check, WARN for a failed check and INFO otherwise
// (E-56, F-672 option a'), with no configured token in the output.
func TestF673YouTrackPreflightCheckReportsLoggedAtStartupAndPeriodically(t *testing.T) {
	const token = "test-youtrack-preflight-token-not-secret"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case "/api/admin/projects/SRE":
			_, _ = io.WriteString(w, `{"id":"project-1"}`)
		case "/api/admin/projects/SRE/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Other"}}]`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Effector = &config.EffectorConfig{
		Target: "youtrack", Operations: map[string]config.OperationConfig{},
		YouTrack:  &config.YouTrackConfig{BaseURL: upstream.URL, Token: token, Projects: []string{"SRE"}, CreateGrace: 10 * time.Second, RepeatMax: 1},
		Preflight: config.PreflightConfig{Interval: 40 * time.Millisecond},
	}
	var output lockedBuf
	startPreflightLogRole(t, cfg, "youtrack", &output)
	awaitTwoPreflightCheckSets(t, &output, "youtrack", token, []expectedPreflightCheck{
		{name: "aegis_id_field.SRE", state: "failed", reason: "create_gate_closed"},
		{name: "own_user", state: "passed"},
		{name: "read", state: "not configured"},
	})
}

// TestF674GrafanaPreflightCheckReportsLoggedAtStartupAndPeriodically covers
// the Grafana-family call site, including a failed report's allowlisted reason
// and the not-configured renderer report.
func TestF674GrafanaPreflightCheckReportsLoggedAtStartupAndPeriodically(t *testing.T) {
	const token = "test-grafana-preflight-token-not-secret"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/health":
			_, _ = io.WriteString(w, `{}`)
		case "/api/dashboards/uid/missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Effector = &config.EffectorConfig{
		Target: "grafana", Operations: map[string]config.OperationConfig{},
		Grafana:   &config.GrafanaConfig{BaseURL: upstream.URL, Token: token},
		Preflight: config.PreflightConfig{Interval: 40 * time.Millisecond, DashboardUID: "missing"},
	}
	var output lockedBuf
	startPreflightLogRole(t, cfg, "grafana", &output)
	awaitTwoPreflightCheckSets(t, &output, "grafana", token, []expectedPreflightCheck{
		{name: "dashboard", state: "failed", reason: "not_found"},
		{name: "health", state: "passed"},
		{name: "renderer", state: "not configured"},
		{name: "token", state: "passed"},
	})
}

func startPreflightLogRole(t *testing.T, cfg config.V2Config, target string, output *lockedBuf) {
	t.Helper()
	logger := slog.New(slog.NewJSONHandler(output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.EffectorRole(target)}, logger) }()
	waitAdminAddress(t, output, "admin", result)
	t.Cleanup(func() {
		cancel(core.Stop{Signal: "SIGTERM"})
		select {
		case err := <-result:
			if err != nil {
				t.Errorf("%s role stopped with %v; output:\n%s", target, err, output.String())
			}
		case <-time.After(15 * time.Second):
			t.Errorf("%s role did not stop; output:\n%s", target, output.String())
		}
	})
}

// awaitTwoPreflightCheckSets observes the startup set and then bounded-polls
// the concurrent log sink for a second complete set from the periodic ticker.
// Exact ordered comparison rejects duplicated, missing, or interleaved checks.
func awaitTwoPreflightCheckSets(t *testing.T, output *lockedBuf, target, token string, want []expectedPreflightCheck) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		text := output.String()
		all := logcheck.Find(text, "preflight check")
		records := make([]logcheck.Line, 0, len(all))
		for _, record := range all {
			if record.Fields["target"] == target {
				records = append(records, record)
			}
		}
		if len(records) >= 2*len(want) {
			for i := 0; i < 2*len(want); i++ {
				record := records[i]
				expected := want[i%len(want)]
				level := preflightLevel(expected.state)
				if record.Level != level || record.Fields["check"] != expected.name ||
					record.Fields["state"] != expected.state || record.Fields["reason"] != expected.reason {
					t.Fatalf("preflight record %d = %s %+v, want %s target=%s check=%s state=%s reason=%q; output:\n%s",
						i, record.Level, record.Fields, level, target, expected.name, expected.state, expected.reason, text)
				}
				for _, key := range []string{"target", "check", "state", "reason"} {
					if _, present := record.Fields[key]; !present {
						t.Fatalf("preflight record %d has no %q: %+v", i, key, record.Fields)
					}
				}
			}
			if strings.Contains(text, token) {
				t.Fatalf("preflight output contains the configured token %q:\n%s", token, text)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("got %d preflight records for %s, want two complete sets of %d; output:\n%s",
				len(records), target, len(want), text)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// preflightLevel is the level of a `preflight check` record by its state:
// WARN for failed, INFO for passed and not configured (E-56, F-672 a').
func preflightLevel(state string) string {
	if state == "failed" {
		return "WARN"
	}
	return "INFO"
}
