package host

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// holdingProcStore holds the first Get of the process store until release
// is closed, so the only slot of the process consumer holds a handler.
type holdingProcStore struct {
	store.Store
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (s *holdingProcStore) Get(ctx context.Context, key string) (store.Entry, error) {
	first := false
	s.once.Do(func() { first = true })
	if first {
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
			return store.Entry{}, context.Cause(ctx)
		}
	}
	return s.Store.Get(ctx, key)
}

// TestF1136ProcessConsumerDeletedFailsTheHost proves IF-22 for the process
// consumers of a host (F-1136) on a real NATS server: when a running type's
// process consumer is deleted, RunNamedProcessConsumer returns the terminal
// error once its fetched deliveries settled, and the EffectConsumerDriver
// reports `host: consumer proc-probe ended` on its failure channel within a
// bounded wait, both with a pull outstanding at the deletion ("409 Consumer
// Deleted") and while its only slot holds a handler (no pull outstanding; the
// next pull is answered "503 No Responders").
func TestF1136ProcessConsumerDeletedFailsTheHost(t *testing.T) {
	type rig struct {
		driver *EffectConsumerDriver
		js     jetstream.JetStream
		conn   *natsx.Conn
		proc   *holdingProcStore
	}
	start := func(t *testing.T) rig {
		t.Helper()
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
		proc := &holdingProcStore{Store: procStore, entered: make(chan struct{}), release: make(chan struct{})}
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
		driver := NewEffectConsumerDriver(js, "AEGIS", conn.Bus(), map[string]RuntimeConsumer{
			"probe": {Definition: definition, Engine: engine, RegisteredDefRev: func() string { return definition.DefinitionRev }},
		}, slog.New(slog.DiscardHandler))
		mapper, _ := NewSubjectMapper(NormalMode)
		spec, err := ProcessConsumer(mapper, Type{Name: "probe", Subjects: []string{"aegis.test.probe"}, Handler: noopHandler}, config.HostTypeConfig{Concurrency: 1, MaxInFlight: 4})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(func() {
			cancel()
			driver.Close()
		})
		if err := driver.Start(ctx, spec, noopHandler); err != nil {
			t.Fatal(err)
		}
		return rig{driver: driver, js: js, conn: conn, proc: proc}
	}
	expectFailure := func(t *testing.T, r rig) {
		t.Helper()
		select {
		case err := <-r.driver.Failures():
			if !strings.Contains(err.Error(), "host: consumer proc-probe ended") {
				t.Fatalf("failure = %v, want host: consumer proc-probe ended", err)
			}
			if !errors.Is(err, jetstream.ErrConsumerDeleted) && !errors.Is(err, jetstream.ErrConsumerNotFound) {
				t.Fatalf("failure = %v, want the consumer-deleted or consumer-not-found terminal error", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the deletion of the process consumer was not reported as a host failure")
		}
	}
	numWaiting := func(r rig) func() int {
		return func() int {
			consumer, err := r.js.Consumer(context.Background(), "AEGIS", "proc-probe")
			if err != nil {
				return -1
			}
			info, err := consumer.Info(context.Background())
			if err != nil {
				return -1
			}
			return info.NumWaiting
		}
	}

	t.Run("pull_outstanding", func(t *testing.T) {
		r := start(t)
		waiting := numWaiting(r)
		waitCondition(t, 5*time.Second, func() bool { return waiting() > 0 }, "the idle process consumer had no pull outstanding")
		if err := r.js.DeleteConsumer(context.Background(), "AEGIS", "proc-probe"); err != nil {
			t.Fatal(err)
		}
		expectFailure(t, r)
	})

	t.Run("every_slot_holds_a_handler", func(t *testing.T) {
		r := start(t)
		if _, err := r.conn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.test.probe", MsgID: "f1136-1", Data: []byte(`{"key":"all"}`)}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-r.proc.entered:
		case <-time.After(10 * time.Second):
			t.Fatal("the delivery was not handled")
		}
		// The only slot holds the handler: the fetch loop waits for it and
		// has no pull outstanding once the last one expired (1 s).
		waiting := numWaiting(r)
		waitCondition(t, 5*time.Second, func() bool { return waiting() == 0 }, "a pull stayed outstanding while the slot held a handler")
		if err := r.js.DeleteConsumer(context.Background(), "AEGIS", "proc-probe"); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-r.driver.Failures():
			t.Fatalf("the host failed before the fetched delivery settled: %v", err)
		case <-time.After(200 * time.Millisecond):
		}
		close(r.proc.release)
		expectFailure(t, r)
	})
}
