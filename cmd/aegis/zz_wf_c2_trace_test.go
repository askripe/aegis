package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// wfc2ClosedPort returns a loopback address whose listener is already closed,
// so every OTLP export fails to connect immediately.
func wfc2ClosedPort(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

// wfc2MetricValue fetches one counter value from the admin /metrics endpoint.
func wfc2MetricValue(t *testing.T, admin, name string) float64 {
	t.Helper()
	response, err := http.Get("http://" + admin + "/metrics")
	if err != nil {
		return -1
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, name) {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				value, _ := strconv.ParseFloat(fields[len(fields)-1], 64)
				return value
			}
		}
	}
	return 0
}

func wfc2RecordCount(t *testing.T, ctx context.Context, kv jetstream.KeyValue) int {
	t.Helper()
	keys, err := kv.Keys(ctx)
	if err != nil {
		return -1
	}
	return len(keys)
}

// TestWFC2_CollectorDownCommitsEveryTransition pins OBS-2's "Collector down"
// on the production composition: a host whose telemetry.traces.exporter otlp
// points at a closed loopback port processes a burst of alerts, every
// transition still commits, /readyz stays 200 and the dropped-span counter
// increases.
func TestWFC2_CollectorDownCommitsEveryTransition(t *testing.T) {
	const burst = 40
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), copyShippedProcessSet(t, "link"))
	cfg.Telemetry = config.TelemetryConfig{Exporter: "otlp", Protocol: "grpc", SampleRatio: 1, ServiceName: "aegis", Endpoint: wfc2ClosedPort(t)}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()

	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.RoleHost}, logger) }()
	admin := waitAdminAddress(t, &output, "admin", result)

	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	records := wfc2KV(t, ctx, js, "aegis_records")
	data := wfc2KV(t, ctx, js, "aegis")

	// A burst of alerts, each a distinct hook and link, published while the
	// OTLP exporter cannot reach its collector.
	for index := range burst {
		alertname := fmt.Sprintf("WFC2CollectorDown%d", index)
		// The hook body is the raw Alertmanager webhook: the stage derives the
		// link event's members from alerts[].labels / startsAt / annotations.
		body, _ := json.Marshal(map[string]any{
			"externalURL": "http://127.0.0.1/am",
			"alerts": []any{map[string]any{
				"status": "firing", "labels": map[string]any{"alertname": alertname},
				"startsAt":    "2026-11-24T00:00:00.000Z",
				"annotations": map[string]any{"runbook_url": "https://127.0.0.1/runbook"},
			}},
		})
		hook, _ := json.Marshal(map[string]any{
			"v": 1, "kind": "hook", "source": "alertmanager", "type": "notification",
			"dedup_key": fmt.Sprintf("wfc2-down-%d", index), "received_at": "2026-11-24T12:00:00Z",
			"ingress": "trace-test", "principal": "none", "body": json.RawMessage(body),
		})
		if _, err := checkConn.BusV2().PublishMessage(ctx, bus.Publication{
			Subject: "aegis.in.alertmanager.notification", MsgID: "in:am:wfc2-down-" + strconv.Itoa(index), Data: hook,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Every transition commits: one record per hook and one committed link
	// record per alert, with every link reading state open.
	linkKeys := 0
	committed := func() bool {
		recordKeys, err := records.Keys(ctx)
		if err != nil || len(recordKeys) != burst {
			return false
		}
		keys, err := data.Keys(ctx)
		if err != nil {
			return false
		}
		linkKeys = 0
		for _, key := range keys {
			if !strings.HasPrefix(key, "link.") {
				continue
			}
			entry, err := data.Get(ctx, key)
			if err != nil {
				continue
			}
			var record struct {
				State string `json:"state"`
			}
			if json.Unmarshal(entry.Value(), &record) != nil || record.State != "open" {
				continue
			}
			linkKeys++
		}
		return linkKeys == burst
	}
	waitCondition(t, 45*time.Second, committed, fmt.Sprintf("committed links = %d of %d with the collector down; records=%d; host=%s", linkKeys, burst, wfc2RecordCount(t, ctx, records), output.String()))

	// /readyz stays 200 while spans are dropped.
	response, err := http.Get("http://" + admin + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("readyz with the collector down = %d: %s", response.StatusCode, output.String())
	}
	dropped := wfc2MetricValue(t, admin, "aegis_trace_spans_dropped_total")
	waitCondition(t, 45*time.Second, func() bool { return wfc2MetricValue(t, admin, "aegis_trace_spans_dropped_total") > 0 },
		fmt.Sprintf("aegis_trace_spans_dropped_total = %v, want spans dropped after failed exports", dropped))

	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatalf("host stop: %v; output=%s", err, output.String())
	}
}
