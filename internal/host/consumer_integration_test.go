package host

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestEffectConsumerDriverSharedAndShadow(t *testing.T) {
	server := testnats.Start(t)
	conn := openIntegrationHost(t, server.URL(), 1)
	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	manager, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	definition, err := effectrt.ParseDefinition([]byte(`kind: process
name: probe
initial: ready
start:
  - subject: aegis.test.probe
    key: 'event.data.key'
targets: []
states:
  ready: {}
  done:
    terminal: true
transitions:
  start: '{"state":"done","data":{},"result":{"outcome":"ok"}}'
`), "probe.yaml")
	if err != nil {
		t.Fatal(err)
	}
	proc, err := conn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	publisher := effectrt.PublisherFunc(func(ctx context.Context, publication effectrt.Publication) error {
		_, err := conn.BusV2().PublishMessage(ctx, bus.Publication{Subject: publication.Subject, MsgID: publication.MsgID, Data: publication.Data})
		return err
	})
	scheduler := SchedulerFuncs{
		ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
		CancelFunc: func(context.Context, string) error { return nil },
	}
	engine, err := effectrt.New(definition, effectrt.Dependencies{
		Proc: proc, Data: conn.Data(), Catalog: catalog, Publisher: publisher, Scheduler: scheduler,
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available"}, nil
		}),
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	driver := NewEffectConsumerDriver(manager, "AEGIS", conn.Bus(), map[string]RuntimeConsumer{
		"probe": {Definition: definition, Engine: engine, RegisteredDefRev: func() string { return definition.DefinitionRev }},
	}, slog.New(slog.DiscardHandler))
	mapper, _ := NewSubjectMapper(NormalMode)
	spec, err := ProcessConsumer(mapper, Type{Name: "probe", Subjects: []string{"aegis.test.probe"}, Handler: noopHandler}, config.HostTypeConfig{Concurrency: 2, MaxInFlight: 7})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := driver.Ensure(context.Background(), spec); err != nil {
			t.Fatal(err)
		}
	}
	consumer, err := manager.Consumer(context.Background(), "AEGIS", "proc-probe")
	if err != nil {
		t.Fatal(err)
	}
	info, err := consumer.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.Durable != "proc-probe" || info.Config.MaxAckPending != 7 || len(info.Config.FilterSubjects) != 5 || info.Config.AckWait != 30*time.Second || info.Config.MaxDeliver != 20 {
		t.Fatalf("consumer config = %+v", info.Config)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := driver.Start(ctx, spec, noopHandler); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.test.probe", MsgID: "probe-1", Data: []byte(`{"key":"all"}`)}); err != nil {
		t.Fatal(err)
	}
	pid := effectrt.ProcessID("probe", "all")
	waitCondition(t, 3*time.Second, func() bool {
		_, err := proc.Get(context.Background(), "proc.probe."+pid)
		return err == nil
	}, "process consumer did not commit record")
	cancel()
	driver.Close()

	shadowMapper, _ := NewSubjectMapper(ShadowMode)
	shadowSpec, err := ProcessConsumer(shadowMapper, Type{Name: "probe", Subjects: []string{"aegis.test.probe"}, Handler: noopHandler}, config.HostTypeConfig{Concurrency: 1, MaxInFlight: 9})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := driver.Ensure(context.Background(), shadowSpec); err != nil {
			t.Fatal(err)
		}
	}
	shadowConsumer, err := manager.Consumer(context.Background(), "AEGIS", "shadow-probe")
	if err != nil {
		t.Fatal(err)
	}
	shadowInfo, err := shadowConsumer.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if shadowInfo.Config.Durable != "shadow-probe" || shadowInfo.Config.MaxAckPending != 9 {
		t.Fatalf("shadow config = %+v", shadowInfo.Config)
	}
	for _, subject := range shadowInfo.Config.FilterSubjects {
		if subject[:13] != "aegis.shadow." {
			t.Errorf("shadow filter = %q", subject)
		}
	}
}
