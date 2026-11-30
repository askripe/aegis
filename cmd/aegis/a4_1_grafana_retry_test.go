package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

// TestPRIM22GrafanaRetryUsesCurrentOperationToken runs the production alerts
// effector composition over a live JetStream (F-882; D-149, owner answer E-55
// to the token group). The upstream rotates the Grafana token file and answers
// the first request 401. With a metrics.query token in the shared bucket the
// production retry admission takes one more token and sends the retry with the
// new token; with the bucket empty after admission the retry is not sent and
// the command ends unauthorized http_401.
func TestPRIM22GrafanaRetryUsesCurrentOperationToken(t *testing.T) {
	for _, test := range []struct {
		name         string
		seedMilli    int64
		wantRequests int32
		wantTaken    int64
		wantCode     string
	}{
		{name: "Token available retries with the new token", seedMilli: 5000, wantRequests: 2, wantTaken: 3000},
		{name: "No token ends http_401 without a retry", seedMilli: 2000, wantRequests: 1, wantTaken: 2000, wantCode: "http_401"},
	} {
		t.Run(test.name, func(t *testing.T) {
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
			tokenFile := filepath.Join(t.TempDir(), "grafana.token")
			if err := os.WriteFile(tokenFile, []byte("old-grafana-test-token\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			var requests atomic.Int32
			var bodies atomic.Value
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				body, _ := io.ReadAll(r.Body)
				if previous, ok := bodies.Load().(string); ok && previous != r.URL.RawQuery+"|"+string(body) {
					t.Errorf("retry request differs from the first one")
				}
				bodies.Store(r.URL.RawQuery + "|" + string(body))
				if r.Header.Get("Authorization") != "Bearer new-grafana-test-token" {
					if err := os.WriteFile(tokenFile, []byte("new-grafana-test-token\n"), 0o600); err != nil {
						t.Errorf("rotate token: %v", err)
					}
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
			}))
			defer upstream.Close()

			alerts, err := buildGrafanaEffector(conn, &config.EffectorConfig{Target: "alerts", Operations: map[string]config.OperationConfig{},
				Grafana: &config.GrafanaConfig{BaseURL: upstream.URL, TokenFile: tokenFile, OrgID: 1, Datasources: map[string]string{"metrics": "prom_uid"}}},
				cfg.Registry, "al-1", slog.New(slog.NewTextHandler(io.Discard, nil)), zzObservability(t))
			if err != nil {
				t.Fatal(err)
			}
			seededAt := time.Now().UnixMilli()
			zzSeedRateRecord(t, rate, "metrics.query", limiter.BucketRecord{V: 1, TokensMilli: test.seedMilli, TSMS: seededAt, RateMilli: 10000, Burst: 20, Writer: "al-1"})

			command := effector.Command{V: 1, Kind: "command", CmdID: "snap-rotate", EffectKey: "effect-snapshot-rotate", Corr: "corr-snapshot-rotate",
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
			if got := requests.Load(); got != test.wantRequests {
				t.Fatalf("upstream requests = %d, want %d", got, test.wantRequests)
			}
			entry, err := rate.Get(context.Background(), "rl.metrics.query")
			if err != nil {
				t.Fatal(err)
			}
			var record limiter.BucketRecord
			if err := json.Unmarshal(entry.Value, &record); err != nil {
				t.Fatal(err)
			}
			refilled := min(int64(20000), test.seedMilli+(record.TSMS-seededAt)*10)
			if taken := refilled - record.TokensMilli; taken != test.wantTaken {
				t.Fatalf("metrics.query milli-tokens taken = %d, want %d (record %+v)", taken, test.wantTaken, record)
			}
			done, err := effects.Get(context.Background(), "done."+command.CmdID)
			if err != nil {
				t.Fatalf("done record: %v", err)
			}
			text := string(done.Value)
			if test.wantCode == "" {
				if !strings.Contains(text, `"ok"`) {
					t.Fatalf("done record = %s, want an ok result", text)
				}
				return
			}
			if !strings.Contains(text, `"unauthorized"`) || !strings.Contains(text, `"`+test.wantCode+`"`) {
				t.Fatalf("done record = %s, want unauthorized %s", text, test.wantCode)
			}
		})
	}
}
