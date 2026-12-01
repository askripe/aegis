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

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
	"github.com/askripe/aegis/internal/testnats"
)

// The OBS-6 canaries of the traceability row. Each one is fed through a
// production code path of the effector role: the token is the credential the
// upstream client bears, the body canaries are the payloads of a comment and a
// create command, and the Authorization header rides the command publication.
var obs6Canaries = []string{"secret-token", "comment body canary", "description canary", "Authorization", "query-label-canary"}

// TestOBS6CanariesTraverseProductionPathsWithoutReachingSpans runs the
// production YouTrack effector role with an in-memory span exporter and feeds
// every OBS-6 canary through the real paths: a comment command whose text and
// a create_issue command whose description carry the canaries, a publication
// that carries an Authorization header, and a token equal to the canary. None
// of the canaries may appear in any exported span's name, attribute key or
// value, or event (F-269).
func TestOBS6CanariesTraverseProductionPathsWithoutReachingSpans(t *testing.T) {
	const canaryToken = "secret-token"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") != "Bearer "+canaryToken {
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
			_, _ = io.WriteString(w, `{"id":"1","idReadable":"OPS-1"}`)
		case r.URL.Path == "/api/issues/OPS-1/comments" && r.Method == http.MethodGet:
			_, _ = io.WriteString(w, `[]`)
		case r.URL.Path == "/api/issues/OPS-1/comments" && r.Method == http.MethodPost:
			_, _ = io.WriteString(w, `{"id":"c1","text":"created","created":1,"deleted":false,"author":{"login":"aegis-bot"}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Telemetry = config.TelemetryConfig{Exporter: "otlp", Protocol: "grpc", SampleRatio: 1, ServiceName: "aegis"}
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{},
		YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: canaryToken, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	results := make(chan bus.Message, 8)
	if err := checkConn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "obs6-canary-results", Subject: "aegis.res.ticket"}, func(_ context.Context, message bus.Message) error {
		select {
		case results <- message:
		default:
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	exporter := &recordingExporter{}
	productionTelemetry := v2RoleTelemetry
	v2RoleTelemetry = func(ctx context.Context, opts telemetry.Options) (*telemetry.Telemetry, error) {
		return telemetry.NewWithExporter(ctx, opts, exporter)
	}
	t.Cleanup(func() { v2RoleTelemetry = productionTelemetry })

	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.EffectorRole("youtrack")}, logger) }()
	waitAdminAddress(t, &output, "admin", result)
	registryStore, err := checkConn.Store(store.KindRegistry)
	if err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 10*time.Second, func() bool {
		entries, err := store.List(context.Background(), registryStore, "eff.youtrack.")
		return err == nil && len(entries) == 1
	}, "the youtrack effector did not register")

	now := time.Now().UTC()
	commands := []effector.Command{
		{
			V: 1, Kind: "command", CmdID: "obs6-canary-comment", EffectKey: "obs6-canary-effect", Corr: "obs6-canary-corr",
			Target: "youtrack", Op: "comment", Caller: effector.Caller{Type: "ticket", PID: "obs6-pid", Slot: "comment", Gen: 1},
			ReplyTo: "aegis.res.ticket",
			Args: map[string]any{
				"issue": "OPS-1", "text": "comment body canary with query-label-canary",
				"marker": "v2:cmd:obs6c", "marker_kind": "Comment",
			},
			IssuedAt: now, NotAfter: now.Add(time.Hour),
			Retry: effector.Retry{MaxAttempts: 2, Backoff: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond},
		},
		{
			V: 1, Kind: "command", CmdID: "obs6-canary-create", EffectKey: "obs6-canary-effect-2", Corr: "obs6-canary-corr-2",
			Target: "youtrack", Op: "create_issue", Caller: effector.Caller{Type: "ticket", PID: "obs6-pid-2", Slot: "create", Gen: 1},
			ReplyTo: "aegis.res.ticket",
			Args: map[string]any{
				"project": "OPS", "summary": "canary run", "description": "description canary",
				"marker": "aegis2i0000000000000000000000000000000000000000000000000000000000000001e42",
			},
			IssuedAt: now, NotAfter: now.Add(time.Hour),
			Retry: effector.Retry{MaxAttempts: 2, Backoff: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond},
		},
	}
	for _, command := range commands {
		encoded, err := effector.EncodeCommand(command)
		if err != nil {
			t.Fatal(err)
		}
		publication := bus.Publication{Subject: "aegis.cmd.youtrack." + command.Op, MsgID: "cmd:" + command.CmdID, Data: encoded}
		// The Authorization header rides the publication into the delivery;
		// a span that copied delivery headers would expose it.
		publication.Headers = map[string]string{"Authorization": "Bearer " + canaryToken}
		if _, err := checkConn.BusV2().PublishMessage(context.Background(), publication); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		select {
		case <-results:
		case <-time.After(20 * time.Second):
			t.Fatalf("commands did not settle; output=%s", output.String())
		}
	}
	// Both operations produced their execute and upstream spans.
	spanDeadline := time.Now().Add(10 * time.Second)
	for {
		execute, upstream := 0, 0
		for _, stub := range exporter.snapshot() {
			switch stub.Name {
			case "effector.execute youtrack.comment", "effector.execute youtrack.create_issue":
				execute++
			case "upstream youtrack.comment", "upstream youtrack.create_issue":
				upstream++
			}
		}
		if execute >= 2 && upstream >= 2 {
			break
		}
		if time.Now().After(spanDeadline) {
			names := map[string]int{}
			for _, stub := range exporter.snapshot() {
				names[stub.Name]++
			}
			t.Logf("SPAN NAMES %v; output=%s", names, output.String())
			t.Fatal("the canary-bearing operations did not produce execute and upstream spans")
		}
		time.Sleep(10 * time.Millisecond)
	}

	spans := exporter.snapshot()
	if len(spans) == 0 {
		t.Fatal("no spans were exported from the production role")
	}
	for _, stub := range spans {
		if containsCanary(stub.Name) {
			t.Errorf("span name %q exposes a canary", stub.Name)
		}
		for _, attribute := range stub.Attributes {
			if containsCanary(string(attribute.Key)) || containsCanary(attribute.Value.AsString()) {
				t.Errorf("span %s attribute %s leaks a canary", stub.Name, attribute.Key)
			}
		}
		for _, event := range stub.Events {
			if containsCanary(event.Name) {
				t.Errorf("span %s event %q exposes a canary", stub.Name, event.Name)
			}
			for _, attribute := range event.Attributes {
				if containsCanary(string(attribute.Key)) || containsCanary(attribute.Value.AsString()) {
					t.Errorf("span %s event %s attribute %s leaks a canary", stub.Name, event.Name, attribute.Key)
				}
			}
		}
	}

	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatalf("effector stop: %v; output=%s", err, output.String())
	}
}

func containsCanary(value string) bool {
	for _, canary := range obs6Canaries {
		if strings.Contains(value, canary) {
			return true
		}
	}
	return false
}
