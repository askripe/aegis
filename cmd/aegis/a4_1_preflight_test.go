package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
)

// preflightYouTrackUpstream answers the YouTrack preflight probes of the
// production role; attachments answers GET /api/issues/OPS-1/attachments and
// counts it.
func preflightYouTrackUpstream(t *testing.T, token string, attachments func(http.ResponseWriter), calls *atomic.Int32) *httptest.Server {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case "/api/admin/projects/OPS":
			_, _ = io.WriteString(w, `{"id":"project-1"}`)
		case "/api/admin/projects/OPS/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Other"}}]`)
		case "/api/issues/OPS-1/attachments":
			calls.Add(1)
			attachments(w)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)
	return upstream
}

func youtrackPreflightConfig(t *testing.T, upstreamURL, token, issue string, interval time.Duration) config.V2Config {
	t.Helper()
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Effector = &config.EffectorConfig{
		Target: "youtrack", Operations: map[string]config.OperationConfig{},
		YouTrack:  &config.YouTrackConfig{BaseURL: upstreamURL, Token: token, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1},
		Preflight: config.PreflightConfig{Interval: interval, YouTrackIssue: issue},
	}
	return cfg
}

// TestF608PreflightIssueKeyReachesTheReadProbe proves the production wiring of
// preflight.youtrack_issue (F-880): the configured issue reaches the YouTrack
// read probe of the running role, which lists its attachments and reports
// passed, or failed with the code of the answer.
func TestF608PreflightIssueKeyReachesTheReadProbe(t *testing.T) {
	const token = "test-youtrack-preflight-issue-token-not-secret"
	for _, test := range []struct {
		name        string
		attachments func(http.ResponseWriter)
		read        expectedPreflightCheck
	}{
		{name: "Attachment list answers 200", attachments: func(w http.ResponseWriter) { _, _ = io.WriteString(w, `[]`) },
			read: expectedPreflightCheck{name: "read", state: "passed"}},
		{name: "Attachment list answers 404", attachments: func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":"not_found"}`)
		}, read: expectedPreflightCheck{name: "read", state: "failed", reason: "not_found"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			upstream := preflightYouTrackUpstream(t, token, test.attachments, &calls)
			cfg := youtrackPreflightConfig(t, upstream.URL, token, "OPS-1", 40*time.Millisecond)
			var output lockedBuf
			startPreflightLogRole(t, cfg, "youtrack", &output)
			awaitTwoPreflightCheckSets(t, &output, "youtrack", token, []expectedPreflightCheck{
				{name: "aegis_id_field.OPS", state: "failed", reason: "create_gate_closed"},
				{name: "own_user", state: "passed"},
				test.read,
			})
			deadline := time.Now().Add(5 * time.Second)
			for calls.Load() < 1 {
				if time.Now().After(deadline) {
					t.Fatal("no attachment-list request for the configured preflight issue")
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

// awaitFirstPreflightSet bounded-polls the log for the first complete set of
// preflight records of target and fails when it has not arrived within bound.
func awaitFirstPreflightSet(t *testing.T, output *lockedBuf, target, token string, want []expectedPreflightCheck, bound time.Duration) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		text := output.String()
		var records []logcheck.Line
		for _, record := range logcheck.Find(text, "preflight check") {
			if record.Fields["target"] == target {
				records = append(records, record)
			}
		}
		if len(records) >= len(want) {
			for i, expected := range want {
				record := records[i]
				level := preflightLevel(expected.state)
				if record.Level != level || record.Fields["check"] != expected.name ||
					record.Fields["state"] != expected.state || record.Fields["reason"] != expected.reason {
					t.Fatalf("preflight record %d = %s %+v, want %s check=%s state=%s reason=%q; output:\n%s",
						i, record.Level, record.Fields, level, expected.name, expected.state, expected.reason, text)
				}
			}
			if strings.Contains(text, token) {
				t.Fatalf("preflight output contains the configured token %q:\n%s", token, text)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("got %d preflight records for %s within %s, want the startup set of %d; output:\n%s",
				len(records), target, bound, len(want), text)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestF881PreflightStartupSetPrecedesTheFirstTick proves the startup half of
// D-141 (F-881): with a preflight interval far longer than the poll bound, a
// complete report set appears before the first ticker run, so it can only come
// from the startup call.
func TestF881PreflightStartupSetPrecedesTheFirstTick(t *testing.T) {
	t.Run("YouTrack", func(t *testing.T) {
		const token = "test-youtrack-preflight-startup-token-not-secret"
		var calls atomic.Int32
		upstream := preflightYouTrackUpstream(t, token, func(w http.ResponseWriter) { _, _ = io.WriteString(w, `[]`) }, &calls)
		cfg := youtrackPreflightConfig(t, upstream.URL, token, "", time.Hour)
		var output lockedBuf
		startPreflightLogRole(t, cfg, "youtrack", &output)
		awaitFirstPreflightSet(t, &output, "youtrack", token, []expectedPreflightCheck{
			{name: "aegis_id_field.OPS", state: "failed", reason: "create_gate_closed"},
			{name: "own_user", state: "passed"},
			{name: "read", state: "not configured"},
		}, 5*time.Second)
	})
	t.Run("Grafana", func(t *testing.T) {
		const token = "test-grafana-preflight-startup-token-not-secret"
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+token {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			switch r.URL.Path {
			case "/api/health":
				_, _ = io.WriteString(w, `{}`)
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
			Preflight: config.PreflightConfig{Interval: time.Hour, DashboardUID: "missing"},
		}
		var output lockedBuf
		startPreflightLogRole(t, cfg, "grafana", &output)
		awaitFirstPreflightSet(t, &output, "grafana", token, []expectedPreflightCheck{
			{name: "dashboard", state: "failed", reason: "not_found"},
			{name: "health", state: "passed"},
			{name: "renderer", state: "not configured"},
			{name: "token", state: "passed"},
		}, 5*time.Second)
	})
}
