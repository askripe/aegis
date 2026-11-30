package host

import (
	"context"
	"errors"
	"log/slog"
	"strings"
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

// TestF1138ProcessConsumerDeletedFailsTheHostService proves the IF-22
// outcome of F-1136 through the production wiring (cmd/aegis/v2_host.go): a
// host.Service whose Driver is the EffectConsumerDriver and whose Failures
// carry driver.Failures() returns *RunError wrapping `host: consumer
// proc-probe ended` and the consumer-deleted or consumer-not-found error
// within a bounded wait after the type's process consumer is deleted, and its
// readiness drops (main then exits 1 with `stopped on error`).
func TestF1138ProcessConsumerDeletedFailsTheHostService(t *testing.T) {
	server := testnats.Start(t)
	conn := openIntegrationHost(t, server.URL(), 1)
	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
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
	procStore, err := conn.Store(store.KindProc)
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
	engine, err := effectrt.New(definition, effectrt.Dependencies{
		Proc: procStore, Data: conn.Data(), Catalog: catalog, Publisher: publisher,
		Scheduler: SchedulerFuncs{
			ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
			CancelFunc: func(context.Context, string) error { return nil },
		},
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available"}, nil
		}),
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	driver := NewEffectConsumerDriver(js, "AEGIS", conn.Bus(), map[string]RuntimeConsumer{
		"probe": {Definition: definition, Engine: engine, RegisteredDefRev: func() string { return definition.DefinitionRev }},
	}, slog.New(slog.DiscardHandler))
	t.Cleanup(driver.Close)
	service, err := NewService(Options{
		Instance: "host-f1138",
		Host: config.HostConfig{Enable: []string{"*"}, Drain: time.Second, RegistryLoadGrace: time.Second,
			Types: map[string]config.HostTypeConfig{"probe": {Concurrency: 1, MaxInFlight: 4}}},
		Registry: newFakeRegistry(&eventLog{}), Driver: driver, Publisher: conn.BusV2(),
		Types:     []Type{{Name: "probe", Subjects: []string{"aegis.test.probe"}, Handler: noopHandler}},
		Ingest:    &Consumer{Spec: ConsumerSpec{Subjects: []string{"aegis.in.alertmanager.notification"}, AckWait: 30 * time.Second, MaxDeliver: -1, MaxAckPending: 32}, Handler: noopHandler},
		Bridge:    &fakeComponent{name: "bridge", log: &eventLog{}, failures: make(chan error)},
		Scheduler: &fakeComponent{name: "scheduler", log: &eventLog{}, failures: make(chan error)},
		Sweep:     &fakeComponent{name: "sweep", log: &eventLog{}, failures: make(chan error)},
		// As cmd/aegis/v2_host.go wires it: mergeFailures(conn.Failed(),
		// driver.Failures()); the connection does not fail here.
		Failures: driver.Failures(), Logger: slog.New(slog.DiscardHandler), RetryInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	runDone := make(chan error, 1)
	go func() { runDone <- service.Run(runCtx) }()
	waitCondition(t, 10*time.Second, service.Ready, "the host did not become ready")
	waitCondition(t, 5*time.Second, func() bool {
		consumer, err := js.Consumer(context.Background(), "AEGIS", "proc-probe")
		if err != nil {
			return false
		}
		info, err := consumer.Info(context.Background())
		return err == nil && info.NumWaiting > 0
	}, "the process consumer had no pull outstanding")
	if err := js.DeleteConsumer(context.Background(), "AEGIS", "proc-probe"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-runDone:
		var runErr *RunError
		if !errors.As(err, &runErr) {
			t.Fatalf("Run = %v, want *host.RunError", err)
		}
		if !strings.Contains(err.Error(), "host: consumer proc-probe ended") {
			t.Fatalf("Run = %v, want host: consumer proc-probe ended", err)
		}
		if !errors.Is(err, jetstream.ErrConsumerDeleted) && !errors.Is(err, jetstream.ErrConsumerNotFound) {
			t.Fatalf("Run = %v, want the consumer-deleted or consumer-not-found terminal error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the deletion of the process consumer did not end Service.Run")
	}
	if service.Ready() {
		t.Fatal("the host stayed ready after the process consumer was deleted")
	}
}
