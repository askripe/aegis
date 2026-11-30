package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/testnats"
)

// TestIF22EffectorConnectionFailureStopsRole checks IF-22 on the production
// effector role (F-978): after readiness the NATS server is restarted with
// another password, the role's connection is closed for good by the repeated
// authorization error, and runV2Roles returns *host.RunError naming the
// connection and the authorization error. Before the fix the single
// connection failure went to a discarded merge of effectorRole.Errors and the
// role kept running with a dead connection.
func TestIF22EffectorConnectionFailureStopsRole(t *testing.T) {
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
		case r.URL.Path == "/api/issues":
			_, _ = io.WriteString(w, `[]`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"SRE"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.EffectorRole("youtrack")}, logger) }()
	admin := waitAdminAddress(t, &output, "admin", result)
	response := getEventually(t, "http://"+admin+"/readyz")
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("readyz = %d before the password change", response.StatusCode)
	}

	server.RestartWith(testnats.Users("another-password-not-secret", nil))
	select {
	case err := <-result:
		var runErr *host.RunError
		if !errors.As(err, &runErr) {
			t.Fatalf("runV2Roles = %T %v, want *host.RunError; output=%s", err, err, output.String())
		}
		text := strings.ToLower(err.Error())
		if !strings.Contains(text, "connection") || !strings.Contains(text, "authorization") {
			t.Fatalf("run error %q does not name the connection and the authorization error", err)
		}
	case <-time.After(60 * time.Second):
		t.Fatalf("the effector role kept running after its connection was closed for good: %s", output.String())
	}
}
