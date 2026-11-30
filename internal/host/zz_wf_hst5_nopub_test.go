package host

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// hst5ShippedProcedures copies the shipped link and ticket definitions with
// everything they reference (aggregate and the linking/ticket settings).
func hst5ShippedProcedures(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "processes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "settings"), 0o755); err != nil {
		t.Fatal(err)
	}
	processes := []string{"link", "ticket", "aggregate"}
	settings := []string{"linking.yaml", "linking.schema.json", "ticket.yaml", "ticket.schema.json", "aggregate.yaml"}
	for _, name := range processes {
		data, err := os.ReadFile(filepath.Join("..", "..", "procedures", "processes", name+".yaml"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "processes", name+".yaml"), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range settings {
		data, err := os.ReadFile(filepath.Join("..", "..", "procedures", "settings", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "settings", name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// hst5YouTrackManifest registers every youtrack operation the shipped link,
// ticket and aggregate definitions declare.
func hst5YouTrackManifest() registry.Manifest {
	operation := registry.Operation{
		Class:        registry.ClassWriteNonidempotent,
		ArgsSchema:   json.RawMessage(`{"type":"object"}`),
		OutputSchema: json.RawMessage(`{"type":"object"}`),
		Outcomes:     []string{"ok"},
		Errors:       []registry.ErrorDeclaration{},
		Limits: registry.Limits{Concurrency: 4, MaxInFlight: 32, AttemptTimeout: registry.NewDuration(20 * time.Second),
			MaxAttempts: 5, Backoff: registry.NewDuration(2 * time.Second), BackoffMax: registry.NewDuration(60 * time.Second),
			DeferMax: 3, RateKeys: []string{}},
		Reconcile: &registry.Reconcile{Grace: registry.NewDuration(30 * time.Second)},
	}
	read := operation
	read.Class = registry.ClassRead
	read.Reconcile = nil
	ops := map[string]registry.Operation{"create_issue": operation, "get_issue": read}
	for _, name := range []string{"comment", "append_comment", "delete_comments"} {
		ops[name] = operation
	}
	for _, name := range []string{"count_comments"} {
		ops[name] = read
	}
	return registry.Manifest{
		V: 1, Target: "youtrack", Version: "1.0.0", Instance: "youtrack-hst5", StartedAt: time.Now().UTC(),
		ReplicasMax: 3, Gates: map[string]string{},
		Ops: ops,
	}
}

// hst5GrafanaManifest registers the grafana target aggregate declares.
func hst5GrafanaManifest() registry.Manifest {
	read := registry.Operation{
		Class:        registry.ClassRead,
		ArgsSchema:   json.RawMessage(`{"type":"object"}`),
		OutputSchema: json.RawMessage(`{"type":"object"}`),
		Outcomes:     []string{"ok"},
		Errors:       []registry.ErrorDeclaration{},
		Limits: registry.Limits{Concurrency: 4, MaxInFlight: 32, AttemptTimeout: registry.NewDuration(20 * time.Second),
			MaxAttempts: 5, Backoff: registry.NewDuration(2 * time.Second), BackoffMax: registry.NewDuration(60 * time.Second),
			DeferMax: 3, RateKeys: []string{}},
	}
	return registry.Manifest{
		V: 1, Target: "grafana", Version: "1.0.0", Instance: "grafana-hst5", StartedAt: time.Now().UTC(),
		ReplicasMax: 3, Gates: map[string]string{},
		Ops: map[string]registry.Operation{"render_panel": read},
	}
}

// TestHST5KVWriteWithoutPublicationRunsNoTransition runs the no-publication
// half of the HST-5 trigger rule on a host built from the shipped link and
// ticket definitions, connected to the same NATS whose data and object stores
// the test writes: link.<H> and an aegis_blobs object are created behind the
// engine's back with no stream publication, and repeated samples prove no
// process delivery or transition of either type occurs within the window. The
// control publications afterwards prove the same consumers do run transitions
// for real deliveries, so the absence is not vacuous (F-237, F-713).
func TestHST5KVWriteWithoutPublicationRunsNoTransition(t *testing.T) {
	server := testnats.Start(t)
	conn := openIntegrationHost(t, server.URL(), 1)
	logs := &lockedBuffer{}
	logger := newHST5Logger(logs)
	root := hst5ShippedProcedures(t)
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	for _, name := range []string{"link", "ticket", "aggregate"} {
		if reason, disabled := loaded.Disabled[name]; disabled {
			t.Fatalf("shipped %s disabled at load: %s", name, reason)
		}
	}
	procStore, err := conn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	// A youtrack manifest makes ticket's targets known (an unavailable target
	// with a catalog manifest queues; an unknown one blocks).
	youtrackAgent, err := registry.NewAgentFromNATS(conn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, Clock: store.NewServerClock(), Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, done := context.WithTimeout(context.Background(), time.Second)
		defer done()
		_ = youtrackAgent.Close(cleanupCtx)
	}()
	if err := youtrackAgent.RegisterEffector(context.Background(), hst5YouTrackManifest()); err != nil {
		t.Fatalf("register youtrack: %v", err)
	}
	if err := youtrackAgent.RegisterEffector(context.Background(), hst5GrafanaManifest()); err != nil {
		t.Fatalf("register grafana: %v", err)
	}
	halts := effectrt.NewHaltSet()
	definitions := RegistryTypes(loaded)
	facade, err := NewRegistryFacade(conn, registry.Config{
		Heartbeat: 2 * time.Second, TTL: 6 * time.Second, LoadGrace: time.Second, Logger: logger,
	}, "host-a", "2.0.0", time.Now().UTC(), halts, definitions)
	if err != nil {
		t.Fatal(err)
	}
	runtimeSet, err := BuildRuntime(loaded, RuntimeEnvironment{
		ProceduresDir: root, Proc: procStore, Data: conn.Data(), Catalog: catalog, Bus: conn.BusV2(),
		Scheduler: SchedulerFuncs{
			ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
			CancelFunc: func(context.Context, string) error { return nil },
		},
		Registry: facade.RuntimeView(), Halts: halts, Logger: logger, Instance: "host-a",
	})
	if err != nil {
		t.Fatalf("BuildRuntime: %v", err)
	}
	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	manager, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	driver := NewEffectConsumerDriver(manager, "AEGIS", conn.Bus(), runtimeSet.Consumers, logger)
	defer driver.Close()
	service, err := NewService(Options{
		Instance: "host-a", Host: config.HostConfig{Enable: []string{"*"}, Drain: time.Second, RegistryLoadGrace: time.Second},
		Registry: facade, Driver: driver, Publisher: conn.BusV2(), Types: runtimeSet.Types,
		Ingest:    &Consumer{Spec: ConsumerSpec{Subjects: []string{"aegis.in.alertmanager.notification"}, AckWait: 30 * time.Second, MaxDeliver: -1, MaxAckPending: 32}, Handler: noopHandler},
		Bridge:    &fakeComponent{name: "bridge", log: &eventLog{}, failures: make(chan error)},
		Scheduler: &fakeComponent{name: "scheduler", log: &eventLog{}, failures: make(chan error)},
		Sweep:     &fakeComponent{name: "sweep", log: &eventLog{}, failures: make(chan error)},
		Failures:  conn.Failed(), Logger: logger, RetryInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := service.Start(ctx); err != nil {
		t.Fatalf("host start: %v; logs=%s", err, logs.String())
	}
	if err := service.Activate(); err != nil {
		t.Fatalf("host activate: %v", err)
	}
	defer stopService(t, service)
	if !service.Ready() {
		t.Fatal("the shipped host did not become ready")
	}
	// Both shipped types are admitted and fetching on this host: their
	// durable consumers exist and ticket's callable target module is live.
	waitCondition(t, 10*time.Second, func() bool {
		return facade.RuntimeView().Resolve("aggregate").State == registry.Available
	}, "ticket's callable target module did not become available")
	nc2, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc2.Close()
	infoManager, err := jetstream.New(nc2)
	if err != nil {
		t.Fatal(err)
	}
	infoCtx, infoCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer infoCancel()
	infoStream, err := infoManager.Stream(infoCtx, "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	processConsumers := make(map[string]jetstream.Consumer, 2)
	for _, name := range []string{"proc-link", "proc-ticket"} {
		consumer, err := infoStream.Consumer(infoCtx, name)
		if err != nil {
			t.Fatalf("consumer %s was not created: %v", name, err)
		}
		processConsumers[name] = consumer
	}
	baseline := hst5DeliverySnapshot(t, ctx, processConsumers)

	// Raw data-bucket and Object Store writes behind the engine's back: no
	// publication on either process subject, so no process delivery or
	// transition of either type may occur. Both shipped types keep their records
	// in the data bucket (link.<sha> mirrors and member.* puts for link, tkr.*
	// for ticket), so any transition leaves a key beside the one written here.
	if _, err := conn.Data().Create(ctx, "link.hst5", []byte(`{"state":"open","episode":"7"}`)); err != nil {
		t.Fatal(err)
	}
	blob := []byte("hst5 object-store write without a process publication")
	objectInfo, err := conn.Blobs().PutBytes(ctx, "hst5/no-publication", blob)
	if err != nil {
		t.Fatalf("put the HST-5 object into %s: %v", natsx.DefaultBlobBucket, err)
	}
	if objectInfo.Bucket != natsx.DefaultBlobBucket || objectInfo.Name != "hst5/no-publication" || objectInfo.Size != uint64(len(blob)) || objectInfo.Deleted {
		t.Fatalf("unexpected Object Store put result: %+v", objectInfo)
	}
	hst5RequireQuietWindow(t, ctx, processConsumers, baseline, procStore, conn.Data())
	if !service.Ready() {
		t.Fatal("the KV/Object Store-only writes disturbed the host")
	}

	// Control: the same host runs a link transition for a real publication
	// (whose engine writes are the mirrored link.<sha> record and the
	// member.* put of the definition).
	if _, err := conn.BusV2().PublishMessage(ctx, bus.Publication{
		Subject: "aegis.alert", MsgID: "hst5-alert-2",
		Data: []byte(`{"schema_version":2,"record":"hst5-rec","alert":0,"status":"firing","starts_at":"2026-11-24T00:00:00.000Z",` +
			`"labels":{"alertname":"HstFiveControl"},"alertname":"HstFiveControl"}`),
	}); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 10*time.Second, func() bool {
		members, err := store.List(ctx, conn.Data(), "member.")
		return err == nil && len(members) == 1 && hst5ConsumerAdvanced(ctx, processConsumers["proc-link"], baseline["proc-link"])
	}, "the control publication did not deliver to proc-link and run a link transition")
	// Control: the same host runs a ticket transition for a real publication.
	if _, err := conn.BusV2().PublishMessage(ctx, bus.Publication{
		Subject: "aegis.link", MsgID: "hst5-link-1",
		Data: []byte(`{"link":"link.hst5c","episode":"1","alertname":"HstFiveControl","record":"hst5-rec","alert":0,` +
			`"opened":true,"ticket":"","status":"firing","runbook_url":"","externalURL":"","labels":{"alertname":"HstFiveControl"},"starts_at":"2026-11-24T00:00:00.000Z"}`),
	}); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 10*time.Second, func() bool {
		tickets, err := store.List(ctx, conn.Data(), "tkr.")
		return err == nil && len(tickets) >= 1 && hst5ConsumerAdvanced(ctx, processConsumers["proc-ticket"], baseline["proc-ticket"])
	}, "the control publication did not deliver to proc-ticket and run a ticket transition")
}

type hst5DeliveryPosition struct {
	stream   uint64
	consumer uint64
}

func hst5DeliverySnapshot(t *testing.T, ctx context.Context, consumers map[string]jetstream.Consumer) map[string]hst5DeliveryPosition {
	t.Helper()
	positions := make(map[string]hst5DeliveryPosition, len(consumers))
	for name, consumer := range consumers {
		info, err := consumer.Info(ctx)
		if err != nil {
			t.Fatalf("read the initial %s delivery position: %v", name, err)
		}
		positions[name] = hst5DeliveryPosition{stream: info.Delivered.Stream, consumer: info.Delivered.Consumer}
	}
	return positions
}

// hst5RequireQuietWindow repeatedly samples both process consumers and both
// record stores. A single delayed read could miss a late delivery; ten samples
// over at least 900 ms instead assert the THEN behavior throughout a bounded
// quiet window after the raw KV and Object Store writes.
func hst5RequireQuietWindow(t *testing.T, ctx context.Context, consumers map[string]jetstream.Consumer, baseline map[string]hst5DeliveryPosition, procStore, dataStore store.Store) {
	t.Helper()
	quietCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for sample := 0; sample < 10; sample++ {
		if sample > 0 {
			select {
			case <-ticker.C:
			case <-quietCtx.Done():
				t.Fatalf("HST-5 quiet-window sampling did not finish: %v", quietCtx.Err())
			}
		}
		dataEntries, err := store.List(quietCtx, dataStore, "")
		if err != nil {
			t.Fatalf("quiet-window sample %d could not list data records: %v", sample, err)
		}
		if len(dataEntries) != 1 || dataEntries[0].Key != "link.hst5" {
			keys := make([]string, 0, len(dataEntries))
			for _, entry := range dataEntries {
				keys = append(keys, entry.Key)
			}
			t.Fatalf("quiet-window sample %d found transition records: data keys = %v", sample, keys)
		}
		procEntries, err := store.List(quietCtx, procStore, "proc.")
		if err != nil {
			t.Fatalf("quiet-window sample %d could not list process records: %v", sample, err)
		}
		if len(procEntries) != 0 {
			t.Fatalf("quiet-window sample %d found %d process records", sample, len(procEntries))
		}
		for name, consumer := range consumers {
			info, err := consumer.Info(quietCtx)
			if err != nil {
				t.Fatalf("quiet-window sample %d could not inspect %s: %v", sample, name, err)
			}
			want := baseline[name]
			if info.Delivered.Stream != want.stream || info.Delivered.Consumer != want.consumer || info.NumPending != 0 || info.NumAckPending != 0 || info.NumRedelivered != 0 {
				t.Fatalf("quiet-window sample %d observed a %s delivery: delivered=%+v baseline=%+v pending=%d ack-pending=%d redelivered=%d",
					sample, name, info.Delivered, want, info.NumPending, info.NumAckPending, info.NumRedelivered)
			}
		}
	}
}

func hst5ConsumerAdvanced(ctx context.Context, consumer jetstream.Consumer, baseline hst5DeliveryPosition) bool {
	info, err := consumer.Info(ctx)
	return err == nil && info.Delivered.Stream > baseline.stream && info.Delivered.Consumer > baseline.consumer
}

func newHST5Logger(logs *lockedBuffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(logs, nil))
}
