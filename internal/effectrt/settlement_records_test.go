package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// failFirstGetStore fails the first Get and records the time of every Get, so
// a test can measure when the failed delivery was handled again.
type failFirstGetStore struct {
	*memStore
	mu    sync.Mutex
	calls []time.Time
}

func (s *failFirstGetStore) Get(ctx context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	s.calls = append(s.calls, time.Now())
	first := len(s.calls) == 1
	s.mu.Unlock()
	if first {
		return store.Entry{}, errors.New("loopback store unavailable")
	}
	return s.memStore.Get(ctx, key)
}

func (s *failFirstGetStore) snapshot() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.calls...)
}

// onlyRecord returns the single log line with msg, checked against the
// closed IF-20 vocabulary.
func onlyRecord(t *testing.T, output, msg string) logcheck.Line {
	t.Helper()
	lines := logcheck.Find(output, msg)
	if len(lines) != 1 {
		t.Fatalf("%d %q records in %s", len(lines), msg, output)
	}
	raw, _ := json.Marshal(lines[0].Fields)
	if err := logcheck.Check(raw); err != nil {
		t.Fatalf("%q is not the IF-20 record: %v", msg, err)
	}
	return lines[0]
}

func TestIF11ProcessHandlerFailureRedeliveredAfterAckWait(t *testing.T) {
	t.Run("Failure leaves the delivery unsettled and logs it", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		engine, err := New(r.def, Dependencies{Proc: failingGetStore{memStore: newMemStore(), err: errors.New("loopback store unavailable")},
			Data: r.data, Catalog: r.catalog, Publisher: r.publisher, Scheduler: r.scheduler, Modules: r.modules, Clock: r.clock.Now,
			Logger: slog.New(slog.NewJSONHandler(r.logger, nil)), Group: GroupOptions{StepWait: time.Minute, HaltAfter: 3}, Halts: r.halts})
		if err != nil {
			t.Fatal(err)
		}
		msg := &fakeJSMsg{subject: "aegis.ticket", data: []byte(`{"ticket":"OPS-12"}`), headers: nats.Header{},
			metadata: &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: 9}, NumDelivered: 3}}
		settleProcessMessage(context.Background(), engine, "proc-enrich", msg, nil)
		if msg.acks != 0 || msg.naks != 0 || msg.terms != 0 {
			t.Fatalf("failed delivery was settled: ack=%d nak=%d term=%d", msg.acks, msg.naks, msg.terms)
		}
		line := onlyRecord(t, r.logger.String(), "handler failed, message will be redelivered")
		if line.Level != "WARN" || line.String("consumer") != "proc-enrich" || line.String("seq") != "9" || line.String("delivery") != "3" ||
			!strings.Contains(line.String("error"), "loopback store unavailable") {
			t.Fatalf("failure record %v", line.Fields)
		}
	})
	t.Run("JetStream redelivers after AckWait without an explicit NAK", func(t *testing.T) {
		const ackWait = 400 * time.Millisecond
		server := testnats.Start(t)
		nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
		if err != nil {
			t.Fatal(err)
		}
		defer nc.Close()
		js, err := jetstream.New(nc)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "AEGIS", Subjects: []string{"aegis.>"}}); err != nil {
			t.Fatal(err)
		}
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		proc := &failFirstGetStore{memStore: r.proc}
		engine, err := New(r.def, Dependencies{Proc: proc, Data: r.data, Catalog: r.catalog, Publisher: r.publisher,
			Scheduler: r.scheduler, Modules: r.modules, Clock: r.clock.Now,
			Logger: slog.New(slog.NewJSONHandler(r.logger, nil)), Group: GroupOptions{StepWait: time.Minute, HaltAfter: 3}, Halts: r.halts})
		if err != nil {
			t.Fatal(err)
		}
		cfg := ProcessConsumerConfig(r.def, 32)
		cfg.AckWait = ackWait
		consumer, err := js.CreateConsumer(ctx, "AEGIS", cfg)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		// The options the host's EffectConsumerDriver passes for this durable.
		go func() {
			done <- RunNamedProcessConsumer(ctx, consumer, engine, 1, ProcessConsumerOptions{Name: cfg.Durable, MaxInFlight: cfg.MaxAckPending})
		}()
		if _, err := js.PublishMsg(ctx, &nats.Msg{Subject: "aegis.ticket", Data: []byte(`{"ticket":"OPS-12"}`),
			Header: nats.Header{"Nats-Msg-Id": []string{"if11:start"}}}); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			info, err := consumer.Info(ctx)
			if err != nil {
				t.Fatal(err)
			}
			location, _ := engine.locationFor("OPS-12", ProcessID("enrich", "OPS-12"))
			if _, getErr := r.proc.Get(ctx, location.key); getErr == nil && info.NumAckPending == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("delivery was not committed after AckWait redelivery; calls %v, log %s", proc.snapshot(), r.logger.String())
			}
			time.Sleep(20 * time.Millisecond)
		}
		calls := proc.snapshot()
		if len(calls) < 2 {
			t.Fatalf("store was read %d times", len(calls))
		}
		if gap := calls[1].Sub(calls[0]); gap < ackWait-75*time.Millisecond {
			t.Fatalf("redelivery gap = %s, want AckWait %s with no explicit NAK", gap, ackWait)
		}
		line := onlyRecord(t, r.logger.String(), "handler failed, message will be redelivered")
		if line.String("consumer") != "proc-enrich" || line.String("delivery") != "1" || !strings.Contains(line.String("error"), "loopback store unavailable") {
			t.Fatalf("failure record %v", line.Fields)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("consumer ended with %v", err)
		}
	})
}

func TestIF12ProcessConsumerAbandonmentRecord(t *testing.T) {
	r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
	msg := &fakeJSMsg{subject: "aegis.ticket", data: []byte(`not-json`), headers: nats.Header{},
		metadata: &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: 44}, NumDelivered: 20}}
	settleProcessMessage(context.Background(), r.engine, "proc-enrich", msg, nil)
	if msg.terms != 1 || msg.acks != 0 || msg.naks != 0 {
		t.Fatalf("exhausted delivery not terminated: ack=%d nak=%d term=%d", msg.acks, msg.naks, msg.terms)
	}
	// The same record a procedure consumer emits (internal/natsx loop): consumer,
	// seq, delivery and error, nothing else.
	line := onlyRecord(t, r.logger.String(), "message abandoned")
	if line.Level != "ERROR" || fmt.Sprint(line.Keys()) != "[consumer delivery error seq]" || line.String("consumer") != "proc-enrich" ||
		line.String("seq") != "44" || line.String("delivery") != "20" || line.String("error") == "" {
		t.Fatalf("abandonment record %v", line.Fields)
	}
	if len(r.publisher.bySubject("aegis.dlq.proc.enrich")) != 1 {
		t.Fatal("exhausted process delivery was not dead-lettered")
	}
}
