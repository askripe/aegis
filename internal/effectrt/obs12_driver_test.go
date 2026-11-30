package effectrt_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// consumerMetricLog records the consumer-labelled metrics of one engine.
type consumerMetricLog struct {
	mu     sync.Mutex
	events []string
}

func (l *consumerMetricLog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *consumerMetricLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

func (l *consumerMetricLog) metrics() effectrt.MetricsFuncs {
	return effectrt.MetricsFuncs{
		ConsumedFunc: func(consumer, outcome string) { l.add("consumed " + consumer + " " + outcome) },
		QueueWaitFunc: func(consumer string, delivered uint64, _, _ time.Time) {
			l.add(fmt.Sprintf("queue %s %d", consumer, delivered))
		},
		InFlightLimitFunc: func(processType string, limit int) { l.add(fmt.Sprintf("limit %s %d", processType, limit)) },
	}
}

const obs12ProbeYAML = `kind: process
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
`

// TestOBS12_ProcessConsumerLabelsOnProductionDriver runs the process consumer
// through host.EffectConsumerDriver, the fetch path cmd/aegis uses (F-346), and
// asserts the OBS-12 consumer label and in-flight limit of a normal and a
// shadow host: aegis_consumed_total and the queue wait carry the durable name
// of the derived spec, and the in-flight limit is the type's max_in_flight.
func TestOBS12_ProcessConsumerLabelsOnProductionDriver(t *testing.T) {
	for _, tc := range []struct {
		mode, subject, label string
		maxInFlight          int
	}{
		{mode: host.NormalMode, subject: "aegis.test.probe", label: "proc-probe", maxInFlight: 7},
		{mode: host.ShadowMode, subject: "aegis.shadow.test.probe", label: "shadow-probe", maxInFlight: 9},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			server := testnats.Start(t)
			conn, err := natsx.OpenRole(context.Background(), natsx.Config{
				URL: server.URL(), User: testnats.User, Password: testnats.Password,
				Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records",
				Replicas: 1, DuplicateWindow: 10 * time.Minute, Logger: slog.New(slog.DiscardHandler),
			}, natsx.RoleHost)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(conn.Close)
			nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(nc.Close)
			manager, err := jetstream.New(nc)
			if err != nil {
				t.Fatal(err)
			}
			definition, err := effectrt.ParseDefinition([]byte(obs12ProbeYAML), "probe.yaml")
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
			metrics := &consumerMetricLog{}
			engine, err := effectrt.New(definition, effectrt.Dependencies{
				Proc: proc, Data: conn.Data(), Catalog: catalog,
				Publisher: effectrt.PublisherFunc(func(context.Context, effectrt.Publication) error { return nil }),
				Scheduler: SchedulerFuncs{
					ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
					CancelFunc: func(context.Context, string) error { return nil },
				},
				Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
					return effectrt.TargetResolution{Status: "available"}, nil
				}),
				Metrics: metrics.metrics(), Logger: slog.New(slog.DiscardHandler),
			})
			if err != nil {
				t.Fatal(err)
			}
			driver := host.NewEffectConsumerDriver(manager, "AEGIS", conn.Bus(), map[string]host.RuntimeConsumer{
				"probe": {Definition: definition, Engine: engine},
			}, slog.New(slog.DiscardHandler))
			mapper, err := host.NewSubjectMapper(tc.mode)
			if err != nil {
				t.Fatal(err)
			}
			noop := func(context.Context, bus.Message) error { return nil }
			spec, err := host.ProcessConsumer(mapper, host.Type{Name: "probe", Subjects: []string{"aegis.test.probe"}, Handler: noop},
				config.HostTypeConfig{Concurrency: 2, MaxInFlight: tc.maxInFlight})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(func() {
				cancel()
				driver.Close()
			})
			if err := driver.Start(ctx, spec, noop); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.BusV2().PublishMessage(ctx, bus.Publication{Subject: tc.subject, MsgID: "obs12-" + tc.mode, Data: []byte(`{"key":"all"}`)}); err != nil {
				t.Fatal(err)
			}
			wantAck := "consumed " + tc.label + " ack"
			deadline := time.Now().Add(5 * time.Second)
			for !slices.Contains(metrics.snapshot(), wantAck) {
				if time.Now().After(deadline) {
					t.Fatalf("no %q event; events %v", wantAck, metrics.snapshot())
				}
				time.Sleep(10 * time.Millisecond)
			}
			cancel()
			driver.Close()
			events := metrics.snapshot()
			want := []string{fmt.Sprintf("limit probe %d", tc.maxInFlight), "queue " + tc.label + " 1", wantAck}
			if fmt.Sprint(events) != fmt.Sprint(want) {
				t.Fatalf("consumer metric events = %v, want %v", events, want)
			}
		})
	}
}
