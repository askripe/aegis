package host

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func assertThreeHostStartGate(t *testing.T) {
	t.Helper()
	_, source, _, _ := runtime.Caller(0)
	root := filepath.Clean(filepath.Join(filepath.Dir(source), "..", ".."))
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "settings"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{"processes/reconcile_gate.yaml", "processes/reconcile_gate.yaml"}, {"settings/reconcile.yaml", "settings/reconcile.yaml"}} {
		data, err := os.ReadFile(filepath.Join(root, "procedures", pair[0]))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, pair[1]), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	loaded, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	definition := loaded.Definitions["reconcile_gate"]
	definition.Settings.(map[string]any)["on_start"] = true
	server := testnats.Start(t)
	conn := openIntegrationHost(t, server.URL(), 1)
	proc, err := conn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	publisher := newFakePublisher()
	engine, err := effectrt.New(definition, effectrt.Dependencies{
		Proc: proc, Data: conn.Data(), Catalog: catalog,
		Publisher: effectrt.PublisherFunc(func(ctx context.Context, publication effectrt.Publication) error {
			_, err := publisher.PublishMessage(ctx, bus.Publication{Subject: publication.Subject, MsgID: publication.MsgID, Data: publication.Data})
			return err
		}),
		Scheduler: noOpScheduler(),
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available"}, nil
		}),
		Clock:  func() time.Time { return time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC) },
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, instance := range []string{"host-a", "host-b", "host-c"} {
		data := []byte(`{"v":1,"instance":"` + instance + `","at":"2026-11-24T01:00:00.000Z"}`)
		if err := engine.Handle(context.Background(), effectrt.Delivery{
			Type: "reconcile_gate", Subject: "aegis.host.started", Data: data,
			MsgID: "host-started:" + instance, StreamTime: time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC),
		}); err != nil {
			t.Fatal(err)
		}
	}
	publications, _ := publisher.snapshot()
	runs := 0
	for _, publication := range publications {
		if publication.publication.Subject == "aegis.reconcile.run" {
			runs++
			if publication.publication.MsgID != "rcn-run:all:host-started:host-a" {
				t.Errorf("reconciliation run ID = %s", publication.publication.MsgID)
			}
		}
	}
	if runs != 1 {
		t.Fatalf("three host starts produced %d reconciliation runs, want at most one", runs)
	}
}
