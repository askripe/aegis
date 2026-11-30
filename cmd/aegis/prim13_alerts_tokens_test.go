package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestPRIM_13_AlertsSnapshotTokensPerUpstreamRequest runs the production
// alerts effector composition over a live JetStream: one alerts.snapshot
// attempt sends two upstream requests (ALERTS and ALERTS_FOR_STATE), so it
// takes one metrics.query token for each of them from the shared bucket
// before its first request (PRIM-13: every upstream request is preceded by
// tokens of all its limiter keys; F-574).
func TestPRIM_13_AlertsSnapshotTokensPerUpstreamRequest(t *testing.T) {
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
	var requests atomic.Int32
	var forState atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/datasources/proxy/uid/prom_uid/api/v1/query" {
			t.Errorf("unexpected upstream path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		labels := `{"alertname":"HighLatency","team":"sre","kubernetes_cluster_name":"prod"}`
		if strings.HasPrefix(r.URL.Query().Get("query"), "ALERTS_FOR_STATE{") {
			forState.Add(1)
			_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":`+labels+`,"value":[1700000000,"1699999000"]}]}}`)
			return
		}
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":`+labels+`,"value":[1700000000,"1"]}]}}`)
	}))
	defer upstream.Close()

	alerts, err := buildGrafanaEffector(conn, &config.EffectorConfig{Target: "alerts", Operations: map[string]config.OperationConfig{},
		Grafana: &config.GrafanaConfig{BaseURL: upstream.URL, Token: "grafana-test-token", OrgID: 1, Datasources: map[string]string{"metrics": "prom_uid"}}},
		cfg.Registry, "al-1", slog.New(slog.NewTextHandler(io.Discard, nil)), zzObservability(t))
	if err != nil {
		t.Fatal(err)
	}
	seededAt := time.Now().UnixMilli()
	zzSeedRateRecord(t, rate, "metrics.query", limiter.BucketRecord{V: 1, TokensMilli: 5000, TSMS: seededAt, RateMilli: 10000, Burst: 20, Writer: "al-1"})

	command := effector.Command{V: 1, Kind: "command", CmdID: "snap-1", EffectKey: "effect-snapshot", Corr: "corr-snapshot",
		Target: "alerts", Op: "snapshot", Caller: effector.Caller{Type: "ticket", PID: "p1", Slot: "1", Gen: 1, Depth: 1},
		ReplyTo: "aegis.res.ticket",
		Args: map[string]any{"matchers": map[string]string{"team": "sre", "kubernetes_cluster_name": "prod"},
			"datasource": "metrics", "window": map[string]any{"time_ms": int64(1700000000000)}},
		IssuedAt: time.Now().Add(-time.Second), NotAfter: time.Now().Add(time.Hour),
		Retry: effector.Retry{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}}
	delivery := newSettleDelivery(&settleLog{}, command, 1)
	if err := alerts.handlers["snapshot"].Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	acks, terms, _, naks := delivery.state()
	if acks != 1 || terms != 0 || len(naks) != 0 {
		t.Fatalf("snapshot settlement acks=%d terms=%d naks=%v", acks, terms, naks)
	}
	if requests.Load() != 2 || forState.Load() != 1 {
		t.Fatalf("upstream requests = %d (ALERTS_FOR_STATE %d), want ALERTS and ALERTS_FOR_STATE", requests.Load(), forState.Load())
	}
	entry, err := rate.Get(context.Background(), "rl.metrics.query")
	if err != nil {
		t.Fatal(err)
	}
	var record limiter.BucketRecord
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	// The bucket refills at 10 tokens per second (10 milli-tokens per ms)
	// between the seed and the grant; the grant itself took two tokens.
	refilled := min(int64(20000), 5000+(record.TSMS-seededAt)*10)
	if taken := refilled - record.TokensMilli; taken != 2000 {
		t.Fatalf("snapshot took %d milli-tokens of metrics.query for two upstream requests, want 2000 (record %+v)", taken, record)
	}
}
