package main

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// shadowHookEnvelope is one mirrored Alertmanager notification as the shadow
// ingress would publish it.
const shadowHookEnvelope = `{"v":1,"kind":"hook","source":"alertmanager","type":"notification",` +
	`"dedup_key":"shadow-live-1","received_at":"2026-11-24T12:00:00Z","ingress":"shadow-test","principal":"none",` +
	`"body":{"alerts":[]}}`

// TestV2ShadowHostRunsThroughProductionComposition pins MIG-4 and F-39: a
// host started with host.mode shadow through the production composition opens
// its connection (the shadow Object Store name is not a KV override), reaches
// ready, consumes shadow-stage-ingest, and writes only shadow buckets while
// the production buckets stay untouched.
func TestV2ShadowHostRunsThroughProductionComposition(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), writeRoleProcess(t))
	cfg.Host.Mode = host.ShadowMode
	// Test mechanics only: this composition creates the production and the
	// shadow store set on one embedded server, and the server sizes JetStream
	// storage from the free disk of the host running the tests. On a nearly
	// full disk the two full IF-14 capacity tables exceed the free space and
	// the last Object Store create fails with "bucket not found"; the shadow
	// behaviour under test does not depend on the reserved capacities, so both
	// hosts reserve the minimum table instead of the IF-14 defaults.
	shrinkReserved := func(value int64) int64 {
		if value < (1 << 20) {
			return value
		}
		return 1 << 20
	}
	for kind, value := range cfg.Host.MaxBytes {
		cfg.Host.MaxBytes[kind] = shrinkReserved(value)
	}

	// The shadow host resolves targets against the production registry, so the
	// production stores must exist; this connection also publishes the mirrored
	// hook below.
	productionCfg := cfg
	productionHost := *cfg.Host
	productionHost.Mode = host.NormalMode
	productionCfg.Host = &productionHost
	publisher, err := openV2Host(context.Background(), productionCfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("create production stores: %v", err)
	}
	defer publisher.Close()

	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.RoleHost}, logger) }()
	admin := waitAdminAddress(t, &output, "admin", result)
	response := getEventually(t, "http://"+admin+"/readyz")
	response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatalf("shadow host readyz = %d: %s", response.StatusCode, output.String())
	}

	if !server.ConsumerExists("AEGIS", "shadow-stage-ingest") {
		t.Fatalf("shadow-stage-ingest missing: %s", output.String())
	}
	var stage struct {
		Config struct {
			Durable       string `json:"durable_name"`
			FilterSubject string `json:"filter_subject"`
		} `json:"config"`
	}
	if err := server.JS("CONSUMER.INFO.AEGIS.shadow-stage-ingest", nil, &stage); err != nil {
		t.Fatalf("shadow stage consumer info: %v", err)
	}
	if stage.Config.Durable != "shadow-stage-ingest" || stage.Config.FilterSubject != "aegis.shadow.in.alertmanager.notification" {
		t.Fatalf("shadow stage consumer = %+v", stage.Config)
	}

	if _, err := publisher.BusV2().PublishMessage(ctx, bus.Publication{
		Subject: "aegis.shadow.in.alertmanager.notification", MsgID: "in:am:shadow-live-1", Data: []byte(shadowHookEnvelope),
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
	shadowRecords, err := js.KeyValue(ctx, "aegis_records_shadow")
	if err != nil {
		t.Fatalf("shadow records bucket: %v", err)
	}
	waitCondition(t, 10*time.Second, func() bool {
		keys, err := shadowRecords.Keys(ctx)
		return err == nil && len(keys) == 1 && len(keys[0]) > len("record.")
	}, "shadow host did not consume shadow-stage-ingest into the shadow records bucket")
	if keys, err := shadowRecords.Keys(ctx); err != nil || len(keys) != 1 {
		t.Fatalf("shadow records keys = %v, %v", keys, err)
	}

	// Every shadow bucket of the host role exists, and the production data and
	// records buckets the shadow host must not write stay empty.
	for _, bucket := range []string{
		"aegis_shadow", "aegis_proc_shadow", "aegis_shadow_effects", "aegis_outbox_shadow",
		"aegis_timers_shadow", "aegis_locks_shadow", "aegis_registry_shadow", "aegis_catalog_shadow",
	} {
		if _, err := js.KeyValue(ctx, bucket); err != nil {
			t.Errorf("shadow bucket %s: %v", bucket, err)
		}
	}
	if _, err := js.ObjectStore(ctx, "aegis_blobs_shadow"); err != nil {
		t.Errorf("shadow object store aegis_blobs_shadow: %v", err)
	}
	for _, bucket := range []string{"aegis", "aegis_records"} {
		production, err := js.KeyValue(ctx, bucket)
		if err != nil {
			t.Fatalf("production bucket %s: %v", bucket, err)
		}
		keys, err := production.Keys(ctx)
		if err != nil && !errors.Is(err, jetstream.ErrNoKeysFound) {
			t.Fatalf("production bucket %s keys: %v", bucket, err)
		}
		if len(keys) != 0 {
			t.Errorf("shadow host wrote %d keys to production bucket %s: %v", len(keys), bucket, keys)
		}
	}

	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatalf("shadow host stop: %v; output=%s", err, output.String())
	}
}
