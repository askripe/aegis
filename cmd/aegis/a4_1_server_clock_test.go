package main

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/testnats"
)

// TestF879ProductionProcessorsRunGraceOnServerTime proves the F-728 wiring of
// the Grafana family and the core targets (F-879): every processor that the
// production builders return judges STR-5 grace and liveness on the
// connection's server clock (SetServerNow(conn.ServerTime)), not on the local
// clock.
func TestF879ProductionProcessorsRunGraceOnServerTime(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Effector(context.Background(), cfg, zzObservability(t).role("effector"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	for _, target := range []string{"grafana", "metrics", "logs", "alerts"} {
		t.Run("Grafana family "+target, func(t *testing.T) {
			assembly, err := buildGrafanaEffector(conn, &config.EffectorConfig{Target: target, Operations: map[string]config.OperationConfig{},
				Grafana: &config.GrafanaConfig{BaseURL: "http://127.0.0.1:1", Token: "grafana-test-token", OrgID: 1,
					Datasources: map[string]string{"metrics": "prom_uid", "logs": "loki_uid"}}},
				cfg.Registry, "gf-clock", slog.New(slog.NewTextHandler(io.Discard, nil)), zzObservability(t))
			if err != nil {
				t.Fatal(err)
			}
			if len(assembly.handlers) == 0 {
				t.Fatalf("%s assembly has no handlers", target)
			}
			for name, handler := range assembly.handlers {
				processor, ok := handler.(*effector.Processor)
				if !ok {
					t.Fatalf("%s.%s handler is %T, want *effector.Processor", target, name, handler)
				}
				if !processor.ServerClockSeparated() {
					t.Fatalf("%s.%s processor judges grace on the local clock, want conn.ServerTime", target, name)
				}
			}
		})
	}

	t.Run("Core targets", func(t *testing.T) {
		hostConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		defer hostConn.Close()
		service, err := newCoreTargetService(hostConn, "core-clock", time.Now().UTC(), slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		if len(service.processors) == 0 {
			t.Fatal("core service has no processors")
		}
		for name, processor := range service.processors {
			if !processor.ServerClockSeparated() {
				t.Fatalf("core %s processor judges grace on the local clock, want conn.ServerTime", name)
			}
		}
	})
}
