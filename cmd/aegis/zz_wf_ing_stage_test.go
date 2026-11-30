package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// TestIF15IngressStartupFailsNamingStageIngest pins IF-15's "ingress startup
// SHALL fail naming stage-ingest when it is absent": against a stream with no
// stage-ingest consumer, the production ingress role process fails at open
// with an error that names the consumer, before any listener opens (F-244).
func TestIF15IngressStartupFailsNamingStageIngest(t *testing.T) {
	server := testnats.Start(t)
	// Seed only the AEGIS stream with a plain NATS client: a fresh
	// installation where aegis provision has not run yet has no stage-ingest
	// consumer for the ingress role to find.
	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	manager, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := manager.CreateStream(ctx, jetstream.StreamConfig{
		Name: "AEGIS", Subjects: []string{"aegis.>"}, Storage: jetstream.FileStorage,
		MaxAge: 30 * 24 * time.Hour, MaxBytes: 6 << 30, Discard: jetstream.DiscardNew,
		Duplicates: 10 * time.Minute, Replicas: 1,
	}); err != nil {
		t.Fatal(err)
	}

	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	runCtx, stop := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(runCtx, cfg, []config.Role{config.RoleIngress}, logger) }()
	err = <-result
	stop(core.Stop{Signal: "SIGTERM"})
	if err == nil {
		t.Fatalf("the ingress role started against a stream without stage-ingest: %s", output.String())
	}
	if !strings.Contains(err.Error(), "stage-ingest") {
		t.Fatalf("the ingress startup error must name stage-ingest: %v", err)
	}
	if strings.Contains(output.String(), `"msg":"listening"`) {
		t.Fatalf("the ingress role opened a listener despite the missing stage-ingest: %s", output.String())
	}
}
