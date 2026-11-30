package host

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestF611ResolverCarriesManifestRetry covers the production wiring of F-611
// (F-911): the host's registry resolver hands the retry limits of the live
// manifest to the effect runtime, and an unregistered target resolves with the
// zero policy.
func TestF611ResolverCarriesManifestRetry(t *testing.T) {
	server := testnats.Start(t)
	conn := openIntegrationHost(t, server.URL(), 1)
	registryStore, err := conn.Store(store.KindRegistry)
	if err != nil {
		t.Fatal(err)
	}
	catalogStore, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	view, err := registry.NewView(registryStore, catalogStore, registry.Config{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	manifest := reg11YouTrackManifest("eff-a", "2.0.0", `{"type":"object"}`)
	op := manifest.Ops["create_issue"]
	op.Limits.MaxAttempts = 7
	op.Limits.Backoff = registry.NewDuration(3 * time.Second)
	op.Limits.BackoffMax = registry.NewDuration(90 * time.Second)
	manifest.Ops["create_issue"] = op
	live, err := json.Marshal(registry.LiveManifest{Manifest: manifest, HeartbeatSeq: 1, Heartbeat: 10000})
	if err != nil {
		t.Fatal(err)
	}
	view.ObserveRegistry(store.Entry{Key: "eff.youtrack.eff-a", Value: live, Revision: 1, Created: time.Now().UTC(), Operation: store.OperationPut})
	resolver := registryRuntimeResolver{view: view}
	resolution, err := resolver.ResolveTarget(context.Background(), "youtrack.create_issue")
	if err != nil {
		t.Fatal(err)
	}
	if resolution.Status != string(registry.Available) {
		t.Fatalf("resolution = %+v, want available", resolution)
	}
	if want := (effectrt.RetryPolicy{MaxAttempts: 7, Backoff: 3 * time.Second, BackoffMax: 90 * time.Second}); resolution.Retry != want {
		t.Fatalf("resolved retry = %+v, want the manifest's %+v", resolution.Retry, want)
	}
	unknown, err := resolver.ResolveTarget(context.Background(), "youtrack.link_issues")
	if err != nil {
		t.Fatal(err)
	}
	if unknown.Retry != (effectrt.RetryPolicy{}) {
		t.Fatalf("an unregistered target resolved retry %+v, want zero", unknown.Retry)
	}
}
