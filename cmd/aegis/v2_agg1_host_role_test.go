package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effectors/youtrack"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestAGG1HostRoleResolvesSinksAgainstTheCatalog checks F-597 through the
// binary's own host path (runV2Roles -> buildV2Host, F-883): with
// manifest.youtrack in the catalog and no manifest.grafana, the host role's
// registry-backed reload drops the render_coalesce family, so a render
// command to the aggregate module is answered failed / precondition /
// unknown_family and no grafana.render_panel command is issued. The offline
// administrative load keeps that family (TestAGG1OfflineLoadKeepsOnlyKnownSinks),
// so the answer proves the host does not run on the offline load.
func TestAGG1HostRoleResolvesSinksAgainstTheCatalog(t *testing.T) {
	ctx := context.Background()
	server := testnats.Start(t)
	root := writeAGG1Procedures(t)
	cfg := roleTestConfig(t, server.URL(), root)
	quiet := slog.New(slog.DiscardHandler)
	conn, err := openV2Host(ctx, cfg, false, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	effects, err := conn.Store(store.KindEffects)
	if err != nil {
		t.Fatal(err)
	}
	locks, err := conn.Store(store.KindLocks)
	if err != nil {
		t.Fatal(err)
	}
	external, err := youtrack.New(youtrack.Config{
		BaseURL: "http://127.0.0.1:1", Effects: effects, Locks: locks,
		Projects: []string{"ITI"}, CreateGrace: 10 * time.Second, RepeatMax: 1, RepeatMaxSet: true,
		Instance: "yt-agg1", Version: "2.0.0", Logger: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal(registryManifest(external.Manifest()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Create(ctx, "manifest.youtrack", manifest); err != nil {
		t.Fatal(err)
	}
	messages := make(chan bus.Message, 64)
	if err := conn.Bus().Consume(ctx, bus.ConsumerSpec{Name: "agg1-role-observer", Subject: "aegis.>", Concurrency: 4, MaxAckPending: 64}, func(_ context.Context, message bus.Message) error {
		messages <- message
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var output lockedBuf
	roleCtx, cancel := context.WithCancelCause(ctx)
	result := make(chan error, 1)
	go func() {
		result <- runV2Roles(roleCtx, cfg, []config.Role{config.RoleHost}, slog.New(slog.NewJSONHandler(&output, nil)))
	}()
	defer func() {
		cancel(core.Stop{Signal: "SIGTERM"})
		select {
		case <-result:
		case <-time.After(30 * time.Second):
			t.Error("the host role did not stop")
		}
	}()
	admin := waitAdminAddress(t, &output, "admin", result)
	deadline := time.Now().Add(adminAddressWait(t))
	for {
		response, err := (&http.Client{Timeout: 500 * time.Millisecond}).Get("http://" + admin + "/readyz")
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the host role did not become ready: %s", output.String())
		}
		time.Sleep(20 * time.Millisecond)
	}

	at := time.Now().UTC()
	render := aggregateTestCommand("render_coalesce", "panel-1", "render:1", map[string]any{}, map[string]any{
		"uid": "dashboard", "panel_id": 7, "from_ms": 1000, "to_ms": 2000, "vars": map[string]any{}, "size": "m", "theme": "light",
	}, at)
	data, err := json.Marshal(render)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.BusV2().PublishMessage(ctx, bus.Publication{Subject: "aegis.cmd.proc.aggregate", MsgID: "cmd:agg1-render:1", Data: data}); err != nil {
		t.Fatal(err)
	}
	var unknown *effectrt.Result
	timeout := time.After(15 * time.Second)
	for unknown == nil {
		select {
		case message := <-messages:
			if message.Subject() == "aegis.cmd.grafana.render_panel" {
				t.Fatal("the host role issued a render command for a family without a registered sink")
			}
			if message.Subject() != "aegis.res.ticket" {
				continue
			}
			var reply effectrt.Result
			if json.Unmarshal(message.Data(), &reply) == nil && reply.CmdID == "agg1-render:1" {
				unknown = &reply
			}
		case <-timeout:
			t.Fatalf("no reply to the render command: %s", output.String())
		}
	}
	if unknown.Status != "failed" || unknown.Error == nil || unknown.Error.Class != "precondition" || unknown.Error.Code != "unknown_family" {
		t.Fatalf("render reply = %#v", unknown)
	}
}
