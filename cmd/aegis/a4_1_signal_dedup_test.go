package main

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestF979GrafanaDeliveryEndForgetsWaitingDedup proves the Grafana-family
// wiring of F-979: a render delivery deferred by the shared limiter publishes
// its waiting signal, and when the delivery ends the limiter holds no
// per-delivery deduplication entry for it.
func TestF979GrafanaDeliveryEndForgetsWaitingDedup(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Effector(context.Background(), cfg, zzObservability(t).role("effector"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rate, err := conn.Store(store.KindRate)
	if err != nil {
		t.Fatal(err)
	}
	effects, err := conn.Store(store.KindEffects)
	if err != nil {
		t.Fatal(err)
	}
	assembly, err := buildGrafanaEffector(conn, &config.EffectorConfig{Target: "grafana", Operations: map[string]config.OperationConfig{},
		Grafana: &config.GrafanaConfig{BaseURL: "http://127.0.0.1:1", Token: "grafana-test-token", OrgID: 1}},
		cfg.Registry, "gf-dedup", slog.New(slog.NewTextHandler(io.Discard, nil)), zzObservability(t))
	if err != nil {
		t.Fatal(err)
	}
	target := assembly.implementation.(*grafanaTarget)
	zzSeedRateRecord(t, rate, "grafana.render_panel", limiter.BucketRecord{V: 1, TokensMilli: -3500, TSMS: time.Now().UnixMilli(),
		RateMilli: 500, Burst: 2, Writer: "gf-dedup"})
	command := zzRenderCommand("r-dedup", nil, "render")
	delivery := newSettleDelivery(&settleLog{}, command, 1)
	if err := assembly.handlers["render_panel"].Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	if _, _, _, naks := delivery.state(); len(naks) != 1 {
		t.Fatalf("naks = %v, want one deferral", naks)
	}
	entry, err := effects.Get(context.Background(), "defer.r-dedup")
	if err != nil {
		t.Fatal(err)
	}
	record, err := effector.DecodeDefer(entry.Value)
	if err != nil {
		t.Fatal(err)
	}
	if record.Signals != 1 {
		t.Fatalf("defer record signals = %d, want 1 (the deferral published its waiting signal)", record.Signals)
	}
	if got := target.limiter.TrackedSignalDeliveries(); got != 0 {
		t.Fatalf("tracked waiting-signal deliveries after the delivery ended = %d, want 0", got)
	}
}
