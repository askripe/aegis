package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// wfc2ShadowAlert is one element of a mirrored Alertmanager notification's
// alerts member, in the shape ingest.alertEvents derives the aegis.alert
// payload from: alertname inside labels, startsAt in Alertmanager's camelCase,
// runbook_url among the annotations.
func wfc2ShadowAlert(alertname string) []byte {
	raw, _ := json.Marshal(map[string]any{
		"status":      "firing",
		"labels":      map[string]any{"alertname": alertname},
		"annotations": map[string]any{"runbook_url": "https://127.0.0.1/runbook"},
		"startsAt":    "2026-11-23T23:00:00Z",
	})
	return raw
}

// wfc2ShippedDefinitions records the byte content of the shipped definition
// files the test copies, so the run can prove shadow loading changed nothing.
func wfc2ShippedDefinitions(t *testing.T, names ...string) map[string]string {
	t.Helper()
	root := filepath.Clean(filepath.Join(".", "..", ".."))
	out := map[string]string{}
	settingsOf := map[string]string{"link": "linking.yaml", "ticket": "ticket.yaml", "aggregate": "aggregate.yaml"}
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(root, "procedures", "processes", name+".yaml"))
		if err != nil {
			t.Fatal(err)
		}
		out["processes/"+name+".yaml"] = string(data)
		if settings, ok := settingsOf[name]; ok {
			data, err := os.ReadFile(filepath.Join(root, "procedures", "settings", settings))
			if err != nil {
				t.Fatal(err)
			}
			out["settings/"+settings] = string(data)
		}
	}
	return out
}

// TestWFC2_ShadowCompositionRunsLinkAndTicketToDryRun pins MIG-4's shadow
// ticket-creation scenario on the production composition: a shadow host with
// the shipped link and ticket definitions consumes aegis.shadow.alert, its
// ticket process calls youtrack.create_issue on the shadow command subject, the
// dry-run effector role records the command in aegis_shadow_effects, and the
// shadow link record reads the dry-run ticket SHADOW-1. No YouTrack request is
// made after the roles are up, production buckets stay untouched, the
// shadow-link consumer filters aegis.shadow.alert, and the shipped definition
// files are byte-identical after the run.
func TestWFC2_ShadowCompositionRunsLinkAndTicketToDryRun(t *testing.T) {
	var upstreamCalls atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+ytToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/api/users/me":
			_, _ = w.Write([]byte(`{"login":"aegis-bot"}`))
		case r.URL.Path == "/api/admin/projects/OPS/customFields":
			_, _ = w.Write([]byte(`[{"field":{"name":"Aegis ID"}}]`))
		case r.URL.Path == "/api/admin/projects/OPS":
			_, _ = w.Write([]byte(`{"id":"project-1"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	grafanaUpstream := httptest.NewServer(http.NotFoundHandler())
	defer grafanaUpstream.Close()

	const alertname = "WFC2ShadowRoute"
	before := wfc2ShippedDefinitions(t, "link", "ticket", "aggregate")

	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), copyShippedProcessSet(t, "link", "ticket", "aggregate"))
	cfg.Host.Mode = host.ShadowMode
	// Test mechanics only: this composition creates the production and the
	// shadow store set on one embedded server, and the server sizes JetStream
	// storage from the free disk of the host running the tests. On a nearly
	// full disk two full IF-14 capacity tables exceed the free space and the
	// last store create fails with "bucket not found" (see
	// TestV2ShadowHostRunsThroughProductionComposition); the shadow behaviour
	// under test does not depend on the reserved capacities, so both hosts
	// reserve 1 MiB per kind instead of the IF-14 defaults.
	shrinkReserved := func(value int64) int64 {
		if value < (1 << 20) {
			return value
		}
		return 1 << 20
	}
	for kind, value := range cfg.Host.MaxBytes {
		cfg.Host.MaxBytes[kind] = shrinkReserved(value)
	}
	// The ticket type of the shadow host resolves its targets against the
	// production registry, so live youtrack and grafana effectors must exist.
	// Neither is called on the shadow path: the shadow command subject
	// aegis.shadow.cmd.youtrack.create_issue is answered by the dry-run role.
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	cfg.Effectors = map[string]*config.EffectorConfig{
		"grafana": {Target: "grafana", Grafana: &config.GrafanaConfig{BaseURL: grafanaUpstream.URL, Token: "test-grafana-token-not-secret"}},
	}

	// The shadow host opens the production registry and catalog of a normal
	// host; this connection also publishes the mirrored hook.
	productionCfg := cfg
	productionHost := *cfg.Host
	productionHost.Mode = host.NormalMode
	productionCfg.Host = &productionHost
	publisher, err := openV2Host(context.Background(), productionCfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("create production stores: %v", err)
	}
	defer publisher.Close()

	var hostOutput, dryOutput, effOutput, prodOutput lockedBuf
	ctx, cancel := context.WithCancelCause(context.Background())
	hostResult := make(chan error, 1)
	go func() {
		hostResult <- runV2Roles(ctx, cfg, []config.Role{config.RoleHost}, slog.New(slog.NewJSONHandler(&hostOutput, nil)))
	}()
	waitAdminAddress(t, &hostOutput, "admin", hostResult)
	waitHostReady := func(output *lockedBuf, ch chan error) {
		response := getEventually(t, "http://"+wfc2AdminAddress(output.String())+"/readyz")
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("host readyz = %d: %s", response.StatusCode, output.String())
		}
		select {
		case err := <-ch:
			t.Fatalf("host ended early: %v", err)
		default:
		}
	}
	// Both hosts must finish their startup before the stop, or the stop races
	// the start sentinel and reports "stopped before start completed".
	waitHostReady(&hostOutput, hostResult)
	// The shadow host resolves module targets (ticket declares the aggregate
	// module) against the production registry, so a production host must run
	// the same definitions and register mod.aggregate there. It receives no
	// production hook, so its link and ticket types stay idle.
	//
	// Test mechanics only: the roles start one after another, each waiting for
	// the previous role's consumers. Two hosts (and the effectors) ensuring
	// the same shared durable consumers concurrently race inside the embedded
	// nats-server library (consumer updateConfig vs. an unlocked config read
	// of a second create request), which the race detector of AT-6 reports;
	// with the startups serialized the ensure of a shared durable never
	// overlaps another ensure of the same durable in this test.
	prodResult := make(chan error, 1)
	go func() {
		prodResult <- runV2Roles(ctx, productionCfg, []config.Role{config.RoleHost}, slog.New(slog.NewJSONHandler(&prodOutput, nil)))
	}()
	waitAdminAddress(t, &prodOutput, "admin", prodResult)
	waitHostReady(&prodOutput, prodResult)
	dryCtx, dryCancel := context.WithCancelCause(context.Background())
	dryResult := make(chan error, 1)
	go func() {
		dryResult <- runV2Roles(dryCtx, cfg, []config.Role{config.EffectorRole("dryrun")}, slog.New(slog.NewJSONHandler(&dryOutput, nil)))
	}()
	waitAdminAddress(t, &dryOutput, "admin", dryResult)
	effCtx, effCancel := context.WithCancelCause(context.Background())
	effResult := make(chan error, 1)
	go func() {
		effResult <- runV2Roles(effCtx, cfg, []config.Role{config.EffectorRole("youtrack"), config.EffectorRole("grafana")}, slog.New(slog.NewJSONHandler(&effOutput, nil)))
	}()
	waitAdminAddress(t, &effOutput, "admin", effResult)

	// The production effectors preflight their upstreams at startup; that
	// traffic precedes the shadow run and is excluded from the assertion.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(effOutput.String(), `"msg":"registered"`) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	baseline := upstreamCalls.Load()

	hook, err := json.Marshal(map[string]any{
		"v": 1, "kind": "hook", "source": "alertmanager", "type": "notification",
		"dedup_key": "wfc2-shadow-1", "received_at": "2026-11-24T12:00:00Z",
		"ingress": "shadow-test", "principal": "none",
		"body": map[string]any{"externalURL": "http://127.0.0.1/am", "alerts": []any{json.RawMessage(wfc2ShadowAlert(alertname))}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publisher.BusV2().PublishMessage(ctx, bus.Publication{
		Subject: "aegis.shadow.in.alertmanager.notification", MsgID: "in:am:wfc2-shadow-1", Data: hook,
	}); err != nil {
		t.Fatal(err)
	}

	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	// The shipped link and ticket processes run the whole chain in the shadow
	// host: the runtime consumer restores each definition's own subject from
	// the wire subject of its delivery (host.deliverySubjectMap applies the
	// same HST-9 unmapping the legacy runtimeHandler applies), so
	// aegis.shadow.alert reaches the link engine, the ticket process calls
	// aegis.shadow.cmd.youtrack.create_issue, the dry-run effector role records
	// the command in aegis_shadow_effects and answers aegis.shadow.res.ticket
	// with the dry-run issue SHADOW-1, and the shadow link record reads ticket
	// SHADOW-1 end to end — with no YouTrack request beyond the preflight.
	shadowData := wfc2KV(t, ctx, js, "aegis_shadow")
	linkKey := "link." + wfc2Sha256Hex(alertname)
	var linkTicket any
	chainDeadline := time.Now().Add(60 * time.Second)
	for {
		entry, err := shadowData.Get(ctx, linkKey)
		if err == nil {
			var record struct {
				State string         `json:"state"`
				Data  map[string]any `json:"data"`
			}
			if json.Unmarshal(entry.Value(), &record) == nil {
				linkTicket = record.Data["ticket"]
				if linkTicket == "SHADOW-1" {
					break
				}
			}
		}
		if time.Now().After(chainDeadline) {
			t.Fatalf("the shadow link record %s never read the dry-run ticket SHADOW-1 (last ticket %#v); host=%s dry=%s", linkKey, linkTicket, hostOutput.String(), dryOutput.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The chain's create_issue settled: its done record exists in
	// aegis_shadow_effects.
	shadowEffects := wfc2KV(t, ctx, js, "aegis_shadow_effects")
	effectKeys, err := shadowEffects.Keys(ctx)
	if err != nil {
		t.Fatalf("aegis_shadow_effects keys: %v", err)
	}
	settled := false
	for _, key := range effectKeys {
		if strings.HasPrefix(key, "done.") {
			settled = true
			break
		}
	}
	if !settled {
		t.Fatalf("no done command in aegis_shadow_effects: %v", effectKeys)
	}

	// No request reached the YouTrack upstream during the shadow run.
	if calls := upstreamCalls.Load(); calls != baseline {
		t.Fatalf("shadow execution made %d YouTrack requests (baseline %d)", calls, baseline)
	}
	// The consumer shadow-link filters aegis.shadow.alert.
	var consumer struct {
		Config struct {
			FilterSubjects []string `json:"filter_subjects"`
		} `json:"config"`
	}
	if err := server.JS("CONSUMER.INFO.AEGIS.shadow-link", nil, &consumer); err != nil {
		t.Fatalf("shadow-link consumer info: %v", err)
	}
	foundAlert := false
	for _, subject := range consumer.Config.FilterSubjects {
		if !strings.HasPrefix(subject, "aegis.shadow.") {
			t.Fatalf("shadow-link retained production filter %q", subject)
		}
		if subject == "aegis.shadow.alert" {
			foundAlert = true
		}
	}
	if !foundAlert {
		t.Fatalf("shadow-link filters %v lack aegis.shadow.alert", consumer.Config.FilterSubjects)
	}
	// Production data and records buckets stay empty.
	for _, bucket := range []string{"aegis", "aegis_records"} {
		production := wfc2KV(t, ctx, js, bucket)
		productionKeys, err := production.Keys(ctx)
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "no keys") {
				continue
			}
			t.Fatalf("production bucket %s keys: %v", bucket, err)
		}
		if len(productionKeys) != 0 {
			t.Fatalf("shadow run wrote %v to production bucket %s", productionKeys, bucket)
		}
	}
	// The shipped definition files are byte-identical after the run.
	after := wfc2ShippedDefinitions(t, "link", "ticket", "aggregate")
	for name, content := range before {
		if after[name] != content || strings.Contains(after[name], "aegis.shadow.") {
			t.Fatalf("shadow loading changed %s", name)
		}
	}

	dryCancel(core.Stop{Signal: "SIGTERM"})
	effCancel(core.Stop{Signal: "SIGTERM"})
	cancel(core.Stop{Signal: "SIGTERM"})
	for _, stopped := range []struct {
		name   string
		ch     chan error
		output *lockedBuf
	}{{"dryrun", dryResult, &dryOutput}, {"effector", effResult, &effOutput}, {"production host", prodResult, &prodOutput}, {"shadow host", hostResult, &hostOutput}} {
		if err := <-stopped.ch; err != nil {
			t.Fatalf("%s stop: %v; output=%s", stopped.name, err, stopped.output.String())
		}
	}
}

// wfc2KV waits for the role to create the bucket (the embedded server sizes
// storage from free disk, so creations can trail the ready answer briefly).
func wfc2KV(t *testing.T, ctx context.Context, js jetstream.JetStream, bucket string) jetstream.KeyValue {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		kv, err := js.KeyValue(ctx, bucket)
		if err == nil {
			return kv
		}
		if !strings.Contains(err.Error(), "bucket not found") {
			t.Fatalf("bucket %s: %v", bucket, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("bucket %s was not created in time", bucket)
	return nil
}

func wfc2Sha256Hex(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// wfc2AdminAddress returns the admin address the role logged.
func wfc2AdminAddress(output string) string {
	for _, line := range logcheck.Find(output, "listening") {
		if line.String("role") == "admin" {
			return line.String("address")
		}
	}
	return ""
}
