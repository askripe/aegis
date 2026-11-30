package host

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestAGG1FacadeOperationRegisteredAndReplaceTypes checks the two F-597
// facade additions (F-912): OperationRegistered admits an operation only when
// the catalog manifest under manifest.<target> decodes, names that target and
// declares the operation; ReplaceTypes swaps the projections the facade
// decides on, so a type rejected by the registry-backed reload blocks its
// dependents target_disabled.
func TestAGG1FacadeOperationRegisteredAndReplaceTypes(t *testing.T) {
	server := testnats.Start(t)
	conn := openIntegrationHost(t, server.URL(), 1)
	enrich := testType("enrich")
	enrich.Targets = []string{"closure"}
	closure := testType("closure")
	facade, err := NewRegistryFacade(conn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: 100 * time.Millisecond, Logger: slog.New(slog.DiscardHandler),
	}, "host-a", "2.0.0", time.Now().UTC(), effectrt.NewHaltSet(), []Type{enrich, closure})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(grafanaRenderManifest("eff-g"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.DecodeManifest(encoded); err != nil {
		t.Fatalf("the test manifest does not decode: %v", err)
	}
	for key, value := range map[string][]byte{
		"manifest.grafana":  encoded,
		"manifest.grafana3": encoded,
		"manifest.broken":   []byte(`{"v":1,"target":"broken"`),
	} {
		if _, err := catalog.Create(ctx, key, value); err != nil {
			t.Fatalf("write %s: %v", key, err)
		}
	}
	registered := facade.OperationRegistered(ctx)
	for _, test := range []struct {
		target, op string
		want       bool
	}{
		{"grafana", "render_panel", true},
		{"grafana", "dashboard", false},
		{"grafana2", "render_panel", false},
		{"grafana3", "render_panel", false},
		{"broken", "render_panel", false},
	} {
		if got := registered(test.target, test.op); got != test.want {
			t.Errorf("OperationRegistered(%s, %s) = %v, want %v", test.target, test.op, got, test.want)
		}
	}

	if got := facade.Admission("enrich").UnknownTargets; slices.Contains(got, "target_disabled:closure") {
		t.Fatalf("enrich is target_disabled before the reload: %v", got)
	}
	rejected := closure
	rejected.SettingsError = errors.New("settings: rejected by the catalog-backed load")
	facade.ReplaceTypes([]Type{enrich, rejected})
	if got := facade.Admission("enrich").UnknownTargets; !slices.Contains(got, "target_disabled:closure") {
		t.Fatalf("after ReplaceTypes enrich unknown targets = %v, want target_disabled:closure", got)
	}
	facade.ReplaceTypes([]Type{enrich, closure})
	if got := facade.Admission("enrich").UnknownTargets; slices.Contains(got, "target_disabled:closure") {
		t.Fatalf("ReplaceTypes kept the stale rejected projection: %v", got)
	}
}
