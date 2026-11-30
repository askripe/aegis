package main

import (
	"context"
	"encoding/json"
	"errors"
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
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

// TestPRIM_18_GrafanaFailureCarriesRoute checks that the Grafana adapter's
// conversion keeps the allowlisted route template, method and status of an
// upstream failure, so the shared processor's "effect upstream failure" record
// can name them, while the message stays the bare code.
func TestPRIM_18_GrafanaFailureCarriesRoute(t *testing.T) {
	response := &primitive.HTTPResponse{Status: http.StatusForbidden, Header: http.Header{}}
	upstream := primitive.ClassifyHTTP(response, http.MethodGet, "/api/dashboards/uid/{uid}", time.Now())
	converted := convertPrimitiveError(upstream)
	if converted.Class != effector.ClassUnauthorized || converted.Code != primitive.CodeHTTP403 || converted.Message != primitive.CodeHTTP403 {
		t.Fatalf("converted = %#v, want unauthorized http_403 with the code as message", converted)
	}
	if converted.Method != http.MethodGet || converted.Route != "/api/dashboards/uid/{uid}" || converted.Status != http.StatusForbidden {
		t.Fatalf("converted transport metadata = %q %q %d, want GET /api/dashboards/uid/{uid} 403", converted.Method, converted.Route, converted.Status)
	}
	if plain := convertPrimitiveError(primitive.Failure(primitive.ClassInvalid, primitive.CodeBadArgs)); plain.Route != "" || plain.Status != 0 {
		t.Fatalf("a failure without an upstream call gained a route: %#v", plain)
	}
}

// TestPRIM_3_GrafanaRateLimitsOnTheEffectorPath runs the production Grafana
// effector composition (buildGrafanaEffector: the shared limiter, the Grafana
// adapter and the effector processor) over a live JetStream and asserts the
// two rate-limit scenarios of PRIM-3 on that path (F-540).
func TestPRIM_3_GrafanaRateLimitsOnTheEffectorPath(t *testing.T) {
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
	var limited atomic.Bool
	var renders atomic.Int32
	picture := grafanaPNG(t, 800, 400)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/render/d-solo/dash-1/_" {
			t.Errorf("unexpected upstream path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		renders.Add(1)
		if limited.Load() {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(picture)
	}))
	defer upstream.Close()
	grafana, err := buildGrafanaEffector(conn, &config.EffectorConfig{Target: "grafana", Operations: map[string]config.OperationConfig{},
		Grafana: &config.GrafanaConfig{BaseURL: upstream.URL, Token: "grafana-test-token"}}, cfg.Registry, "gf-3",
		slog.New(slog.NewTextHandler(io.Discard, nil)), zzObservability(t))
	if err != nil {
		t.Fatal(err)
	}
	readBucket := func(t *testing.T, key string) limiter.BucketRecord {
		t.Helper()
		entry, err := rate.Get(context.Background(), "rl."+key)
		if err != nil {
			t.Fatalf("rl.%s: %v", key, err)
		}
		var record limiter.BucketRecord
		if err := json.Unmarshal(entry.Value, &record); err != nil {
			t.Fatal(err)
		}
		return record
	}
	// GIVEN an upstream 429 with Retry-After: 7, backoff 2 s, backoff_max 60 s
	// and not_after an hour away: every limiter key of the request
	// (grafana.read and grafana.render_panel) is paused for 7 s in the shared
	// rate store and the delivery is negatively acknowledged after exactly
	// 7 s, without a result.
	t.Run("Rate limited with hint", func(t *testing.T) {
		limited.Store(true)
		defer func() {
			limited.Store(false)
			clearRateRecord(t, rate, "grafana.read")
			clearRateRecord(t, rate, "grafana.render_panel")
		}()
		before := renders.Load()
		delivery := newSettleDelivery(&settleLog{}, zzRenderCommand("r-429", nil, "ticket"), 1)
		startedMS := time.Now().UnixMilli()
		if err := grafana.handlers["render_panel"].Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		endedMS := time.Now().UnixMilli()
		acks, terms, _, naks := delivery.state()
		if acks != 0 || terms != 0 || len(naks) != 1 || naks[0] != 7*time.Second {
			t.Fatalf("429 settlement acks=%d terms=%d naks=%v, want one NAK of 7s", acks, terms, naks)
		}
		if renders.Load() != before+1 {
			t.Fatalf("upstream renders = %d, want one", renders.Load()-before)
		}
		// The limiter writes the record in its corrected writer clock (RLM-4:
		// wall clock minus the skew it measures on its own writes), not in the
		// test's host clock, so the pause is asserted in the record's own time
		// base: it ends 7 s after the corrected now the pause was written at
		// (TSMS is that now, or a slightly later TSMS of the token grant just
		// before it when the skew estimate moved between the two writes). The
		// host clock bounds it only coarsely, with 1 s of tolerance (F-1264).
		for _, key := range []string{"grafana.read", "grafana.render_panel"} {
			record := readBucket(t, key)
			pause := record.BlockUntilMS - record.TSMS
			if pause > 7000 || pause < 6000 ||
				record.BlockUntilMS < startedMS+7000-1000 || record.BlockUntilMS > endedMS+7000+1000 || record.TokensMilli != 0 ||
				record.BlockReason == nil || *record.BlockReason != "retry_after" {
				t.Fatalf("rl.%s = %+v, want a retry_after pause ending 7 s after the answer with no tokens", key, record)
			}
		}
		if result, published := lastEffectorResult(t, conn, "ticket"); published {
			t.Fatalf("a retried 429 published a result: %+v", result)
		}
	})

	// GIVEN a render command whose shared grafana.render_panel bucket refuses
	// with a 9 s wait (4.5 tokens short at 0.5 tokens per second, beyond its
	// reserve_max 2), hold_max 2 s and no deferral recorded: the delivery is
	// deferred under RLM-5 without an upstream request and the next delivery
	// still counts as attempt 1.
	t.Run("Local refusal is not an attempt", func(t *testing.T) {
		before := renders.Load()
		zzSeedRateRecord(t, rate, "grafana.render_panel", limiter.BucketRecord{V: 1, TokensMilli: -3500, TSMS: time.Now().UnixMilli(),
			RateMilli: 500, Burst: 2, Writer: "gf-3"})
		command := zzRenderCommand("r-local", nil, "render")
		first := newSettleDelivery(&settleLog{}, command, 1)
		if err := grafana.handlers["render_panel"].Handle(context.Background(), first); err != nil {
			t.Fatal(err)
		}
		acks, terms, _, naks := first.state()
		// The deferral delay is the 9 s wait (less the few milliseconds of
		// refill before the acquire) plus a jitter of at most a tenth of it.
		if acks != 0 || terms != 0 || len(naks) != 1 || naks[0] < 8900*time.Millisecond || naks[0] > 9900*time.Millisecond {
			t.Fatalf("deferred settlement acks=%d terms=%d naks=%v, want one NAK of 9s..9.9s", acks, terms, naks)
		}
		if renders.Load() != before {
			t.Fatal("a limiter refusal sent an upstream request")
		}
		if result, published := lastEffectorResult(t, conn, "render"); published {
			t.Fatalf("a deferred delivery published a result: %+v", result)
		}
		entry, err := effects.Get(context.Background(), "defer.r-local")
		if err != nil {
			t.Fatal(err)
		}
		record, err := effector.DecodeDefer(entry.Value)
		if err != nil {
			t.Fatal(err)
		}
		if record.Count != 1 || record.LockCount != 0 || record.ReconcileCount != 0 || len(record.Reservations) != 0 {
			t.Fatalf("defer record = %+v, want one limiter deferral without a reservation", record)
		}
		if attempt, err := effector.AttemptNumber(2, record); err != nil || attempt != 1 {
			t.Fatalf("second delivery is attempt %d (%v), want 1", attempt, err)
		}

		// The bucket refills (the record is removed, so the next acquire starts
		// at a full burst); the redelivery renders once and its result counts
		// one attempt.
		clearRateRecord(t, rate, "grafana.render_panel")
		second := newSettleDelivery(&settleLog{}, command, 2)
		if err := grafana.handlers["render_panel"].Handle(context.Background(), second); err != nil {
			t.Fatal(err)
		}
		acks, terms, _, naks = second.state()
		if acks != 1 || terms != 0 || len(naks) != 0 || renders.Load() != before+1 {
			t.Fatalf("redelivery settlement acks=%d terms=%d naks=%v renders=%d", acks, terms, naks, renders.Load()-before)
		}
		result, published := lastEffectorResult(t, conn, "render")
		if !published || result.CmdID != "r-local" || result.Status != effector.StatusOK || result.Attempts != 1 {
			t.Fatalf("redelivery result = %+v (published %v), want ok with attempts 1", result, published)
		}
	})
}

// lastEffectorResult reads the newest result published on aegis.res.<caller
// type>; false means no result was published.
func lastEffectorResult(t *testing.T, conn *natsx.Conn, callerType string) (effector.Result, bool) {
	t.Helper()
	stream, err := conn.JetStream().Stream(context.Background(), "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	message, err := stream.GetLastMsgForSubject(context.Background(), "aegis.res."+callerType)
	if err != nil {
		if errors.Is(err, jetstream.ErrMsgNotFound) || errors.Is(err, jetstream.ErrNoMessages) || strings.Contains(err.Error(), "message not found") {
			return effector.Result{}, false
		}
		t.Fatal(err)
	}
	result, err := effector.DecodeResult(message.Data)
	if err != nil {
		t.Fatalf("result %s: %v", message.Data, err)
	}
	return result, true
}

// TestPRIM_2_GrafanaInvalidArgumentOnTheEffectorPath runs the PRIM-2 scenario
// "Invalid argument" on the production Grafana effector composition: a
// grafana.dashboard command with args.uid "../admin" finishes with status
// failed, class invalid and code bad_uid, and no request reaches Grafana.
func TestPRIM_2_GrafanaInvalidArgumentOnTheEffectorPath(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Effector(context.Background(), cfg, zzObservability(t).role("effector"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var requests atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer upstream.Close()
	grafana, err := buildGrafanaEffector(conn, &config.EffectorConfig{Target: "grafana", Operations: map[string]config.OperationConfig{},
		Grafana: &config.GrafanaConfig{BaseURL: upstream.URL, Token: "grafana-test-token"}}, cfg.Registry, "gf-4",
		slog.New(slog.NewTextHandler(io.Discard, nil)), zzObservability(t))
	if err != nil {
		t.Fatal(err)
	}
	command := effector.Command{V: 1, Kind: "command", CmdID: "d-bad-uid", EffectKey: "effect-dashboard", Corr: "corr-dashboard",
		Target: "grafana", Op: "dashboard", Caller: effector.Caller{Type: "ticket", PID: "p1", Slot: "1", Gen: 1, Depth: 1},
		ReplyTo: "aegis.res.ticket", Args: map[string]any{"uid": "../admin"},
		IssuedAt: time.Now().Add(-time.Second), NotAfter: time.Now().Add(time.Hour),
		Retry: effector.Retry{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}}
	delivery := newSettleDelivery(&settleLog{}, command, 1)
	if err := grafana.handlers["dashboard"].Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	result, published := lastEffectorResult(t, conn, "ticket")
	if !published || result.CmdID != "d-bad-uid" || result.Status != effector.StatusFailed || result.Error == nil ||
		result.Error.Class != effector.ClassInvalid || result.Error.Code != primitive.CodeBadUID || result.Output != nil {
		t.Fatalf("result = %+v error = %+v (published %v), want failed invalid bad_uid", result, result.Error, published)
	}
	acks, terms, _, naks := delivery.state()
	if acks+terms != 1 || len(naks) != 0 {
		t.Fatalf("settlement acks=%d terms=%d naks=%v, want one final settlement", acks, terms, naks)
	}
	if requests.Load() != 0 {
		t.Fatalf("upstream requests = %d, want 0", requests.Load())
	}
}
