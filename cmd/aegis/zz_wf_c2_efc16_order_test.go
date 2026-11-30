package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestWFC2_EffectorStartOrderEFC16 pins the EFC-16 start order on the
// production effector role: create or update the consumers, then update the
// catalog (REG-4), load registrations (EFC-15), heartbeat (REG-5) and only
// then fetch. The metrics target is the composition whose role owns a real
// registration manager, so every step of the ordered start runs in production
// form (F-209).
//
// The order is observed through the one clock every participant shares: the
// embedded NATS server assigns each durable consumer and each KV revision a
// Created timestamp, the ordered log stream of the role records the catalog
// registration and the fetch start, and the test process reads both. The
// registration load itself writes nothing; its completion is witnessed by the
// heartbeat value, which carries the EFC-15 registration reports only because
// SetRegistrations reads the loaded statuses before the heartbeat is written.
func TestWFC2_EffectorStartOrderEFC16(t *testing.T) {
	upstream := httptest.NewServer(http.NotFoundHandler())
	defer upstream.Close()
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Effectors = map[string]*config.EffectorConfig{}
	cfg.Effectors["metrics"] = &config.EffectorConfig{Target: "metrics", Operations: map[string]config.OperationConfig{},
		Grafana: &config.GrafanaConfig{BaseURL: upstream.URL, Token: "test-metrics-token-not-secret", Datasources: map[string]string{"vm": "vm-uid-1"}}}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	catalogStore, err := checkConn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	// One registration record of a host type exists before the effector
	// starts, so the EFC-15 load has real work whose report the heartbeat
	// must carry.
	registration := `{"type":"enrich","settings_revision":"order-r1","entries":{` +
		`"enrich.lp.q-order":{"id":"enrich.lp.q-order","kind":"metrics","datasource":"vm","template":"up{}"}}}`
	if _, err := catalogStore.Create(context.Background(), "reg.metrics.enrich", []byte(registration)); err != nil {
		t.Fatal(err)
	}

	watchCtx, watchCancel := context.WithCancel(context.Background())
	defer watchCancel()
	type kvUpdate struct {
		Revision uint64
		Created  time.Time
		Value    []byte
	}
	collect := func(kind string, prefix string) func() []kvUpdate {
		var mu sync.Mutex
		updates := []kvUpdate{}
		watch, err := store.StartWatch(watchCtx, mustStore(t, checkConn, kind), prefix)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			for entry := range watch.Updates() {
				if entry == nil {
					continue
				}
				mu.Lock()
				updates = append(updates, kvUpdate{Revision: entry.Revision, Created: entry.Created, Value: entry.Value})
				mu.Unlock()
			}
		}()
		return func() []kvUpdate {
			mu.Lock()
			defer mu.Unlock()
			return append([]kvUpdate(nil), updates...)
		}
	}
	snapshotOf := func(updates func() []kvUpdate) []kvUpdate { return updates() }
	effUpdates := collect(store.KindRegistry, "eff.metrics.")
	manifestUpdates := collect(store.KindCatalog, "manifest.metrics")

	var output lockedBuf
	logger := newTraceRigLogger(&output)
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.EffectorRole("metrics")}, logger) }()
	admin := waitAdminAddress(t, &output, "admin", result)
	response := getEventually(t, "http://"+admin+"/readyz")
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("metrics effector readyz = %d: %s", response.StatusCode, output.String())
	}

	// The fetch start is the role's own ordered "consumer started" record.
	records := parseJSONLogLines(t, output.String())
	firstIndex := func(message string) int {
		for index, record := range records {
			if record["msg"] == message {
				return index
			}
		}
		return -1
	}
	registeredAt := firstIndex("registered")
	fetchAt := firstIndex("consumer started")
	if registeredAt < 0 || fetchAt < 0 {
		t.Fatalf("missing ordered records registered=%d consumer started=%d: %s", registeredAt, fetchAt, output.String())
	}
	if registeredAt > fetchAt {
		t.Fatalf("catalog registration (log index %d) came after the fetch start (index %d)", registeredAt, fetchAt)
	}

	// The heartbeat is the first eff.<target>.<instance> revision whose value
	// carries the registration reports; it proves the EFC-15 load completed
	// before the heartbeat was written.
	var heartbeat *kvUpdate
	for index, update := range snapshotOf(effUpdates) {
		var live struct {
			Registrations map[string]json.RawMessage `json:"registrations"`
		}
		if json.Unmarshal(update.Value, &live) == nil && len(live.Registrations) != 0 {
			current := snapshotOf(effUpdates)
			heartbeat = &current[index]
			break
		}
	}
	if heartbeat == nil {
		t.Fatalf("no heartbeat revision carries the registration reports: %+v", snapshotOf(effUpdates))
	}
	manifests := snapshotOf(manifestUpdates)
	if len(manifests) == 0 {
		t.Fatal("the effector did not write the manifest.metrics catalog entry")
	}
	catalogWritten := manifests[0].Created

	// Every durable consumer of the role was created by the server strictly
	// before any registry write of the instance, and the catalog entry was
	// written before the heartbeat revision.
	consumers := roleConsumerCreatedTimes(t, checkConn, "eff-metrics-")
	if len(consumers) == 0 {
		t.Fatal("the metrics effector created no consumers")
	}
	for name, created := range consumers {
		for _, update := range snapshotOf(effUpdates) {
			if created.After(update.Created) {
				t.Fatalf("consumer %s (created %s) was created after a registry write (%s): the catalog must never name a target without its consumers",
					name, created.Format(time.RFC3339Nano), update.Created.Format(time.RFC3339Nano))
			}
		}
		if catalogWritten.Before(created) {
			t.Fatalf("catalog entry written at %s before consumer %s was created at %s",
				catalogWritten.Format(time.RFC3339Nano), name, created.Format(time.RFC3339Nano))
		}
	}
	if heartbeat.Created.Before(catalogWritten) {
		t.Fatalf("heartbeat revision at %s precedes the catalog write at %s", heartbeat.Created.Format(time.RFC3339Nano), catalogWritten.Format(time.RFC3339Nano))
	}

	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatalf("metrics effector stop: %v; output=%s", err, output.String())
	}
}

func mustStore(t *testing.T, conn *natsx.Conn, kind string) store.Store {
	t.Helper()
	opened, err := conn.Store(kind)
	if err != nil {
		t.Fatal(err)
	}
	return opened
}

// roleConsumerCreatedTimes returns the server-assigned creation time of every
// durable consumer on the AEGIS stream whose name carries the prefix.
func roleConsumerCreatedTimes(t *testing.T, conn *natsx.Conn, prefix string) map[string]time.Time {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out := map[string]time.Time{}
	stream, err := conn.JetStream().Stream(ctx, "AEGIS")
	if err != nil {
		t.Fatalf("opening stream: %v", err)
	}
	iterator := stream.ListConsumers(ctx)
	for info := range iterator.Info() {
		if strings.HasPrefix(info.Config.Durable, prefix) {
			out[info.Config.Durable] = info.Created
		}
	}
	if err := iterator.Err(); err != nil {
		t.Fatalf("listing stream consumers: %v", err)
	}
	return out
}
