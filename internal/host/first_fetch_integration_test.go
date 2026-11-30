package host

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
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

// TestHST6FirstFetchTimeoutReleasesConsumer checks the real driver side of
// HST-6 as amended by P-62 (F-995, F-996): while the REG-5 fetch gate is
// closed the server holds no first pull, so Start fails after 5 s with a
// *FirstFetchError and ends the consumer's fetch loop; once the gate opens, a
// new Start of the same type succeeds instead of being refused as already
// fetching.
func TestHST6FirstFetchTimeoutReleasesConsumer(t *testing.T) {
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
	engine, err := effectrt.New(definition, effectrt.Dependencies{
		Proc: proc, Data: conn.Data(), Catalog: catalog,
		Publisher: effectrt.PublisherFunc(func(ctx context.Context, publication effectrt.Publication) error {
			_, err := conn.BusV2().PublishMessage(ctx, bus.Publication{Subject: publication.Subject, MsgID: publication.MsgID, Data: publication.Data})
			return err
		}),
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
	driver := NewEffectConsumerDriver(manager, "AEGIS", conn.Bus(), map[string]RuntimeConsumer{
		"probe": {Definition: definition, Engine: engine, RegisteredDefRev: func() string { return definition.DefinitionRev }},
	}, slog.New(slog.DiscardHandler))
	var open atomic.Bool
	driver.SetCanFetch(open.Load)
	mapper, _ := NewSubjectMapper(NormalMode)
	spec, err := ProcessConsumer(mapper, Type{Name: "probe", Subjects: []string{"aegis.test.probe"}, Handler: noopHandler}, config.HostTypeConfig{Concurrency: 1, MaxInFlight: 4})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		driver.Close()
	}()
	began := time.Now()
	err = driver.Start(ctx, spec, noopHandler)
	var fetchErr *FirstFetchError
	if !errors.As(err, &fetchErr) {
		t.Fatalf("Start with the fetch gate closed = %T %v, want *FirstFetchError", err, err)
	}
	if elapsed := time.Since(began); elapsed < 4900*time.Millisecond || elapsed > 8*time.Second {
		t.Fatalf("first fetch wait = %s, want about 5 s", elapsed)
	}
	open.Store(true)
	if err := driver.Start(ctx, spec, noopHandler); err != nil {
		t.Fatalf("Start after the gate opened = %v", err)
	}
	if _, err := conn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.test.probe", MsgID: "probe-ff-1", Data: []byte(`{"key":"ff"}`)}); err != nil {
		t.Fatal(err)
	}
	pid := effectrt.ProcessID("probe", "ff")
	waitCondition(t, 5*time.Second, func() bool {
		_, err := proc.Get(context.Background(), "proc.probe."+pid)
		return err == nil
	}, "the retried consumer did not process a delivery")
	waitCondition(t, time.Second, func() bool { return driver.InFlight() == 0 }, "the driver still counts a settled delivery in flight")
}
