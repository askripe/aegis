package scheduler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

const testTraceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"

func bridgeFixture(t *testing.T, id string) (*memoryStore, *fakePublisher, *fakeBridgeBackend, *fakeClock, scheduler.Advisory) {
	t.Helper()
	clock := newFakeClock()
	effects := newMemoryStore(clock.Now)
	publisher := newFakePublisher(clock.Now)
	backend := &fakeBridgeBackend{loaded: scheduler.LoadedCommand{Subject: "aegis.cmd.youtrack.comment", Data: commandBytes(t, id),
		Headers: map[string]string{"Aegis-Hook-At": "12345", "Nats-Msg-Id": "cmd:" + id, "Nats-Msg-TTL": "1h"},
		Trace:   bus.TraceContext{Traceparent: testTraceparent, Tracestate: "vendor=value"}}, ackWait: 17 * time.Second}
	return effects, publisher, backend, clock, scheduler.Advisory{Stream: "AEGIS", Consumer: "eff-youtrack-comment", StreamSeq: 44, Deliveries: 20}
}

func TestSCH_6_ExhaustedDeliveryBridge(t *testing.T) {
	t.Run("Effector_crashed_on_every_attempt", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "C")
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		done, err := effects.Get(context.Background(), "done.C")
		if err != nil {
			t.Fatal(err)
		}
		result := decodeResult(t, done.Value)
		if result.Status != "exhausted" || result.Error == nil || result.Error.Class != "exhausted" || result.Error.Code != "no_outcome" || result.Attempts != 20 {
			t.Fatalf("wrong exhausted outcome: %+v", result)
		}
		accepted := publisher.Accepted()
		if len(accepted) != 2 || accepted[0].MsgID != "res:C" || accepted[0].Subject != "aegis.res.ticket" || accepted[1].MsgID != "dlq:C" || accepted[1].Subject != "aegis.dlq.youtrack.comment" {
			t.Fatalf("missing result or dead letter: %+v", accepted)
		}
		for _, publication := range accepted {
			if publication.Headers["Aegis-Hook-At"] != "12345" || publication.Trace.Traceparent != testTraceparent {
				t.Fatalf("exhausted outcome lost deferred command headers: %+v", publication)
			}
			if _, exists := publication.Headers["Nats-Msg-Id"]; exists {
				t.Fatal("original command header could override an exhausted outcome id")
			}
			if _, exists := publication.Headers["Nats-Msg-TTL"]; exists {
				t.Fatal("original command header introduced delayed delivery")
			}
		}
		var deadLetter map[string]json.RawMessage
		if err := json.Unmarshal(accepted[1].Data, &deadLetter); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(deadLetter["command"], backend.loaded.Data) || !bytes.Equal(deadLetter["result"], done.Value) {
			t.Fatal("dead letter does not contain original command and stored result")
		}
	})

	t.Run("Advisory_reaches_three_hosts", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "race")
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		var wg sync.WaitGroup
		errs := make(chan error, 3)
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := bridge.Handle(context.Background(), advisory); err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Error(err)
		}
		if _, err := effects.Get(context.Background(), "done.race"); err != nil {
			t.Fatal(err)
		}
		accepted := publisher.Accepted()
		var results, deadLetters int
		for _, publication := range accepted {
			switch publication.MsgID {
			case "res:race":
				results++
			case "dlq:race":
				deadLetters++
			}
		}
		if results != 1 || deadLetters != 1 {
			t.Fatalf("three hosts stored %d results and %d dead letters, want one each", results, deadLetters)
		}
	})

	t.Run("Sent_write_handed_back_for_reconciliation", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "write")
		seed(t, effects, "sent.write", map[string]any{"send_seq": 1, "reply_to": "aegis.res.ticket"})
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		if _, err := effects.Get(context.Background(), "bridge.write.1"); err != nil {
			t.Fatal(err)
		}
		if _, err := effects.Get(context.Background(), "done.write"); err == nil {
			t.Fatal("first hand-back created a result")
		}
		calls := publisher.Calls()
		if len(calls) != 1 || calls[0].Publication.MsgID != "cmd:write:b1" || !bytes.Equal(calls[0].Publication.Data, backend.loaded.Data) {
			t.Fatalf("first hand-back changed command or ID: %+v", calls)
		}
		if calls[0].Publication.Trace.Traceparent != testTraceparent || calls[0].Publication.Headers["Aegis-Hook-At"] != "12345" {
			t.Fatal("hand-back did not preserve deferred command headers")
		}

		backend.loaded.Headers["Nats-Msg-Id"] = "cmd:write:b1"
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		if _, err := effects.Get(context.Background(), "bridge.write.2"); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Calls()) != 2 || publisher.Calls()[1].Publication.MsgID != "cmd:write:b2" {
			t.Fatal("second hand-back did not use b2")
		}
		backend.loaded.Headers["Nats-Msg-Id"] = "cmd:write:b2"
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		done, err := effects.Get(context.Background(), "done.write")
		if err != nil {
			t.Fatal(err)
		}
		result := decodeResult(t, done.Value)
		if result.Error.Code != "write_sent" {
			t.Fatalf("post-hand-back exhausted code = %q, want write_sent", result.Error.Code)
		}
		if len(publisher.Calls()) != 4 {
			t.Fatalf("hand-back sequence produced %d publications, want b1,b2,res,dlq", len(publisher.Calls()))
		}
	})

	t.Run("Message_id_header_name_is_case_insensitive", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "write")
		delete(backend.loaded.Headers, "Nats-Msg-Id")
		backend.loaded.Headers["nats-msg-id"] = "cmd:write"
		seed(t, effects, "sent.write", map[string]any{"send_seq": 1, "reply_to": "aegis.res.ticket"})
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		accepted := publisher.Accepted()
		if len(accepted) != 1 || accepted[0].MsgID != "cmd:write:b1" {
			t.Fatalf("lower-case message id header produced %+v, want one cmd:write:b1", accepted)
		}
	})

	t.Run("Lost_handback_marker_race_stops_without_advancing", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "race")
		seed(t, effects, "sent.race", map[string]any{"send_seq": 1})
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		effects.before = func(op, key string, revision uint64) error {
			if op == "create" && key == "bridge.race.1" {
				return store.ErrExists
			}
			return nil
		}
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatalf("a lost marker create race returned %v, want nil", err)
		}
		effects.before = nil
		calls := publisher.Calls()
		if len(calls) != 1 || calls[0].Publication.MsgID != "cmd:race:b1" {
			t.Fatalf("lost marker race published %+v, want only b1", calls)
		}
		for _, key := range []string{"done.race", "bridge.race.2"} {
			if _, err := effects.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("lost marker race left %s: %v, want ErrNotFound", key, err)
			}
		}
	})

	t.Run("Group_operation_write_item_is_handed_back_like_a_command", func(t *testing.T) {
		// EFR-28 publishes a group operation's write item with the message id
		// grp:<op>:w<n> (EFC-1 as amended by P-49); its exhaustion must reach
		// the same hand-back and exhausted result as any other sent write.
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "group-write")
		backend.loaded.Headers["Nats-Msg-Id"] = "grp:grp:2f4a1c:res:71ce36:w0"
		seed(t, effects, "sent.group-write", map[string]any{"send_seq": 1, "reply_to": "aegis.res.command"})
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		if _, err := effects.Get(context.Background(), "bridge.group-write.1"); err != nil {
			t.Fatal(err)
		}
		if calls := publisher.Calls(); len(calls) != 1 || calls[0].Publication.MsgID != "cmd:group-write:b1" || !bytes.Equal(calls[0].Publication.Data, backend.loaded.Data) {
			t.Fatalf("group write hand-back = %+v", calls)
		}
		backend.loaded.Headers["Nats-Msg-Id"] = "cmd:group-write:b1"
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		backend.loaded.Headers["Nats-Msg-Id"] = "cmd:group-write:b2"
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		done, err := effects.Get(context.Background(), "done.group-write")
		if err != nil {
			t.Fatal(err)
		}
		if result := decodeResult(t, done.Value); result.Error == nil || result.Error.Code != "write_sent" {
			t.Fatalf("group write exhausted result = %+v, want write_sent", result)
		}
		if calls := publisher.Calls(); len(calls) != 4 || calls[3].Publication.Subject != "aegis.dlq.youtrack.comment" {
			t.Fatalf("group write sequence = %+v, want b1,b2,res,dlq", calls)
		}
	})

	t.Run("Unknown_message_id_is_refused_without_a_handback", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "foreign")
		backend.loaded.Headers["Nats-Msg-Id"] = "res:some-other-command"
		seed(t, effects, "sent.foreign", map[string]any{"send_seq": 1})
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		if err := bridge.Handle(context.Background(), advisory); err == nil {
			t.Fatal("an unknown message id was handed back")
		}
		if calls := publisher.Calls(); len(calls) != 0 {
			t.Fatalf("refused advisory published %+v", calls)
		}
		if _, err := effects.Get(context.Background(), "bridge.foreign.1"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("refused advisory left a marker: %v", err)
		}
	})

	t.Run("Sent_write_one_advisory_sequential_three_hosts", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "sequential")
		seed(t, effects, "sent.sequential", map[string]any{"send_seq": 1})
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		for host := 0; host < 3; host++ {
			if err := bridge.Handle(context.Background(), advisory); err != nil {
				t.Fatal(err)
			}
		}
		assertOneOriginalHandback(t, effects, publisher, "sequential")
	})

	t.Run("Sent_write_one_advisory_parallel_three_hosts", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "parallel")
		seed(t, effects, "sent.parallel", map[string]any{"send_seq": 1})
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		var wg sync.WaitGroup
		errs := make(chan error, 3)
		for host := 0; host < 3; host++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := bridge.Handle(context.Background(), advisory); err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Error(err)
		}
		assertOneOriginalHandback(t, effects, publisher, "parallel")
	})

	t.Run("Late_attempt_finished_during_grace", func(t *testing.T) {
		effects, publisher, backend, _, advisory := bridgeFixture(t, "late")
		seed(t, effects, "sent.late", map[string]any{"send_seq": 1})
		logger, _ := testLogger()
		bridge, err := scheduler.NewBridge(scheduler.BridgeConfig{Effects: effects, Publisher: publisher, Backend: backend, Logger: logger,
			Wait: func(ctx context.Context, grace time.Duration) error {
				if grace != 17*time.Second {
					t.Fatalf("grace = %s, want consumer AckWait", grace)
				}
				ok := []byte(`{"v":1,"kind":"result","cmd_id":"late","status":"ok","output":{"outcome":"ok"},"error":null}`)
				_, err := effects.Create(ctx, "done.late", ok)
				return err
			}})
		if err != nil {
			t.Fatal(err)
		}
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Calls()) != 0 {
			t.Fatal("bridge published after late effector outcome")
		}
		if backend.ackReads != 1 {
			t.Fatal("bridge did not read AckWait from consumer info")
		}
	})

	t.Run("Crash_after_done_recovers_stored_outcome", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "crash")
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			if publication.MsgID == "res:crash" {
				return false, errInjected
			}
			return true, nil
		}
		if err := bridge.Handle(context.Background(), advisory); err == nil {
			t.Fatal("expected publication crash after done")
		}
		publisher.hook = nil
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Accepted()) != 2 {
			t.Fatal("existing exhausted done was not republished after crash")
		}
	})

	t.Run("Loaded_trace_headers_are_used_without_adapter_trace", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "headers")
		backend.loaded.Trace = bus.TraceContext{}
		backend.loaded.Headers["traceparent"] = testTraceparent
		backend.loaded.Headers["tracestate"] = "vendor=loaded"
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		accepted := publisher.Accepted()
		if len(accepted) != 2 {
			t.Fatalf("missing exhausted publications: %+v", accepted)
		}
		for _, publication := range accepted {
			if publication.Trace.Traceparent != testTraceparent || publication.Trace.Tracestate != "vendor=loaded" || publication.Headers["Aegis-Hook-At"] != "12345" {
				t.Fatalf("loaded headers were not preserved: %+v", publication)
			}
		}
	})

	t.Run("Other_consumer_only_logged_and_no_process_state", func(t *testing.T) {
		effects, publisher, backend, _, _ := bridgeFixture(t, "ignored")
		logger, logs := testLogger()
		bridge, err := scheduler.NewBridge(scheduler.BridgeConfig{Effects: effects, Publisher: publisher, Backend: backend, Logger: logger,
			Wait: func(context.Context, time.Duration) error { return nil }})
		if err != nil {
			t.Fatal(err)
		}
		if err := bridge.Handle(context.Background(), scheduler.Advisory{Stream: "AEGIS", Consumer: "proc-ticket", StreamSeq: 1}); err != nil {
			t.Fatal(err)
		}
		if backend.loads != 0 || len(publisher.Calls()) != 0 {
			t.Fatal("non-effector advisory loaded a command or published")
		}
		entries, err := effects.List(context.Background(), "")
		if err != nil || len(entries) != 0 {
			t.Fatalf("bridge wrote process/effect state for other consumer: %+v %v", entries, err)
		}
		if !strings.Contains(logs.String(), "advisory ignored") {
			t.Fatal("ignored advisory was not logged")
		}
	})

	t.Run("Default_grace_timer_and_cancellation", func(t *testing.T) {
		effects, publisher, backend, _, advisory := bridgeFixture(t, "timer")
		backend.ackWait = time.Millisecond
		logger, _ := testLogger()
		bridge, err := scheduler.NewBridge(scheduler.BridgeConfig{Effects: effects, Publisher: publisher, Backend: backend, Logger: logger})
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		if time.Since(started) < time.Millisecond {
			t.Fatal("default bridge did not wait the consumer AckWait")
		}
		effects2, publisher2, backend2, _, advisory2 := bridgeFixture(t, "cancelled")
		backend2.ackWait = time.Hour
		bridge2, err := scheduler.NewBridge(scheduler.BridgeConfig{Effects: effects2, Publisher: publisher2, Backend: backend2, Logger: logger})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := bridge2.Handle(ctx, advisory2); err == nil {
			t.Fatal("cancelled AckWait grace still finished the command")
		}
	})

	t.Run("Crash_before_handback_ack_repeats_same_attempt", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "before_ack")
		seed(t, effects, "sent.before_ack", map[string]any{"send_seq": 1})
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		publisher.hook = func(call int, publication bus.Publication) (bool, error) { return false, errInjected }
		if err := bridge.Handle(context.Background(), advisory); err == nil {
			t.Fatal("expected lost hand-back acknowledgement")
		}
		if _, err := effects.Get(context.Background(), "bridge.before_ack.1"); err == nil {
			t.Fatal("unacknowledged hand-back created its marker")
		}
		publisher.hook = nil
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		calls := publisher.Calls()
		if len(calls) != 2 || calls[0].Publication.MsgID != "cmd:before_ack:b1" || calls[1].Publication.MsgID != "cmd:before_ack:b1" {
			t.Fatalf("retry skipped or changed b1: %+v", calls)
		}
		backend.loaded.Headers["Nats-Msg-Id"] = "cmd:before_ack:b1"
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		if publisher.Calls()[2].Publication.MsgID != "cmd:before_ack:b2" {
			t.Fatal("acknowledged b1 marker did not permit b2")
		}
	})

	t.Run("Crash_after_handback_before_marker_repeats_same_attempt", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "before_marker")
		seed(t, effects, "sent.before_marker", map[string]any{"send_seq": 1})
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		effects.before = func(op, key string, revision uint64) error {
			if op == "create" && key == "bridge.before_marker.1" {
				return errInjected
			}
			return nil
		}
		if err := bridge.Handle(context.Background(), advisory); err == nil {
			t.Fatal("expected crash between hand-back and marker create")
		}
		effects.before = nil
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		backend.loaded.Headers["Nats-Msg-Id"] = "cmd:before_marker:b1"
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		calls := publisher.Calls()
		if len(calls) != 3 || calls[0].Publication.MsgID != "cmd:before_marker:b1" || calls[1].Publication.MsgID != "cmd:before_marker:b1" || calls[2].Publication.MsgID != "cmd:before_marker:b2" {
			t.Fatalf("post-publication crash consumed the wrong hand-back: %+v", calls)
		}
		var acceptedB1 int
		for _, publication := range publisher.Accepted() {
			if publication.MsgID == "cmd:before_marker:b1" {
				acceptedB1++
			}
		}
		if acceptedB1 != 1 {
			t.Fatal("stream did not deduplicate repeated b1 inside its window")
		}
	})

	t.Run("Handback_reuses_loaded_subject", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "shadow")
		backend.loaded.Subject = "shadow.aegis.cmd.youtrack.comment"
		seed(t, effects, "sent.shadow", map[string]any{"send_seq": 1})
		bridge := newTestBridge(t, effects, publisher, backend, clock)
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		calls := publisher.Calls()
		if len(calls) != 1 || calls[0].Publication.Subject != backend.loaded.Subject {
			t.Fatalf("hand-back did not reuse unchanged command subject: %+v", calls)
		}
	})

	t.Run("Command_payload_never_reaches_bridge_logs", func(t *testing.T) {
		effects, publisher, backend, clock, advisory := bridgeFixture(t, "secret")
		var command map[string]any
		if err := json.Unmarshal(backend.loaded.Data, &command); err != nil {
			t.Fatal(err)
		}
		command["args"] = map[string]any{"comment": "PRIVATE-COMMENT", "description": "PRIVATE-DESCRIPTION"}
		var err error
		backend.loaded.Data, err = json.Marshal(command)
		if err != nil {
			t.Fatal(err)
		}
		logger, logs := testLogger()
		bridge, err := scheduler.NewBridge(scheduler.BridgeConfig{Effects: effects, Publisher: publisher, Backend: backend, Logger: logger,
			Now: clock.Now, Wait: func(context.Context, time.Duration) error { return nil }})
		if err != nil {
			t.Fatal(err)
		}
		if err := bridge.Handle(context.Background(), advisory); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(logs.String(), "PRIVATE-COMMENT") || strings.Contains(logs.String(), "PRIVATE-DESCRIPTION") {
			t.Fatalf("bridge logged command payload material: %s", logs.String())
		}
		if !strings.Contains(logs.String(), "command exhausted") {
			t.Fatal("secret-safety fixture did not emit its expected outcome log")
		}
	})

	t.Run("Every_host_subscribes_to_max_deliveries", func(t *testing.T) {
		effects, publisher, backend, _, _ := bridgeFixture(t, "source")
		source := &fakeAdvisorySource{}
		bridge, err := scheduler.NewBridge(scheduler.BridgeConfig{Effects: effects, Publisher: publisher, Backend: backend,
			Source: source, Stream: "AEGIS", Wait: func(context.Context, time.Duration) error { return nil }})
		if err != nil {
			t.Fatal(err)
		}
		if err := bridge.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		if source.subject != "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.AEGIS.*" || source.handler == nil {
			t.Fatalf("wrong advisory subscription %q", source.subject)
		}
		if err := source.handler(context.Background(), []byte(`{"stream":"AEGIS","consumer":"proc-ticket","stream_seq":1}`)); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Calls()) != 0 {
			t.Fatal("subscription handler published for non-effector advisory")
		}
	})
}

func assertOneOriginalHandback(t *testing.T, effects *memoryStore, publisher *fakePublisher, id string) {
	t.Helper()
	accepted := publisher.Accepted()
	if len(accepted) != 1 || accepted[0].MsgID != "cmd:"+id+":b1" {
		t.Fatalf("one advisory produced publications %+v, want only b1", accepted)
	}
	if _, err := effects.Get(context.Background(), "bridge."+id+".1"); err != nil {
		t.Fatalf("b1 marker was not created: %v", err)
	}
	if _, err := effects.Get(context.Background(), "bridge."+id+".2"); err == nil {
		t.Fatal("one advisory advanced to b2")
	}
	if _, err := effects.Get(context.Background(), "done."+id); err == nil {
		t.Fatal("one advisory created an exhausted result")
	}
}
