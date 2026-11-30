package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// unreadableMsg is a delivery whose JetStream metadata does not parse; it
// counts its settlements and passes Term on to the wrapped message, if any.
type unreadableMsg struct {
	jetstream.Msg
	subject string
	terms   atomic.Int64
	naks    atomic.Int64
}

func (m *unreadableMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return nil, jetstream.ErrNotJSMessage
}
func (m *unreadableMsg) Subject() string { return m.subject }
func (m *unreadableMsg) Term() error {
	m.terms.Add(1)
	if m.Msg != nil {
		return m.Msg.Term()
	}
	return nil
}
func (m *unreadableMsg) Nak() error { m.naks.Add(1); return nil }

// readableMsg is a minimal delivery with metadata.
type readableMsg struct {
	jetstream.Msg
	seq uint64
}

func (m *readableMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: m.seq}, NumDelivered: 1}, nil
}
func (m *readableMsg) Subject() string      { return "aegis.cmd.youtrack.get_issue" }
func (m *readableMsg) Headers() nats.Header { return nats.Header{} }
func (m *readableMsg) Data() []byte         { return []byte(`{}`) }

type listBatch struct{ messages chan jetstream.Msg }

func (b listBatch) Messages() <-chan jetstream.Msg { return b.messages }
func (b listBatch) Error() error                   { return nil }

type listConsumer struct {
	jetstream.Consumer
	messages []jetstream.Msg
}

func (c listConsumer) Fetch(int, ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	out := make(chan jetstream.Msg, len(c.messages))
	for _, message := range c.messages {
		out <- message
	}
	close(out)
	return listBatch{messages: out}, nil
}

// countRecords counts the records with the given message and level.
func (h *recordingHandler) countRecords(message string, level slog.Level) (int, []slog.Record) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var matched []slog.Record
	for _, record := range h.records {
		if record.Message == message && record.Level == level {
			matched = append(matched, record)
		}
	}
	return len(matched), matched
}

func recordAttr(record slog.Record, key string) string {
	value := ""
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key == key {
			value = attr.Value.String()
		}
		return true
	})
	return value
}

// TestF1147ReceiveTerminatesDeliveryWithoutMetadata checks P-153
// (owner answer E-72 (a') to blocker F-1146, D-233) in jetStreamSource.Receive: a delivery
// whose metadata does not parse between two good ones is terminated and
// logged once, takes no slot, and Receive returns both good deliveries with
// no error.
func TestF1147ReceiveTerminatesDeliveryWithoutMetadata(t *testing.T) {
	bad := &unreadableMsg{subject: "aegis.cmd.youtrack.get_issue"}
	source := &jetStreamSource{consumer: listConsumer{messages: []jetstream.Msg{&readableMsg{seq: 1}, bad, &readableMsg{seq: 3}}},
		tokens: make(chan struct{}, 3)}
	logs := &recordingHandler{}
	source.logger = slog.New(logs)
	source.name = "eff-youtrack-get_issue"
	deliveries, err := source.Receive(context.Background(), 3)
	if err != nil {
		t.Fatalf("Receive = %v, want no error", err)
	}
	if len(deliveries) != 2 || deliveries[0].Seq() != 1 || deliveries[1].Seq() != 3 {
		t.Fatalf("Receive returned %d deliveries, want the two good ones", len(deliveries))
	}
	if bad.terms.Load() != 1 || bad.naks.Load() != 0 {
		t.Fatalf("bad delivery terms=%d naks=%d, want 1 and 0", bad.terms.Load(), bad.naks.Load())
	}
	if got := len(source.tokens); got != 2 {
		t.Fatalf("%d slots held, want 2 (one per good delivery)", got)
	}
	count, records := logs.countRecords("consumer message without metadata", slog.LevelError)
	if count != 1 || recordAttr(records[0], "consumer") != "eff-youtrack-get_issue" || recordAttr(records[0], "subject") != bad.subject {
		t.Fatalf("%d ERROR records `consumer message without metadata` %v, want 1 with consumer and subject", count, records)
	}
}

// unreadableSecondConsumer wraps a real consumer and replaces the second
// message it ever delivers with an unreadableMsg around it.
type unreadableSecondConsumer struct {
	jetstream.Consumer
	seen *atomic.Int64
	bad  chan *unreadableMsg
}

func (c unreadableSecondConsumer) Fetch(batch int, opts ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	inner, err := c.Consumer.Fetch(batch, opts...)
	if err != nil {
		return nil, err
	}
	out := make(chan jetstream.Msg)
	go func() {
		defer close(out)
		for message := range inner.Messages() {
			if c.seen.Add(1) == 2 {
				bad := &unreadableMsg{Msg: message, subject: message.Subject()}
				c.bad <- bad
				out <- bad
				continue
			}
			out <- message
		}
	}()
	return &passBatch{inner: inner, messages: out}, nil
}

type passBatch struct {
	inner    jetstream.MessageBatch
	messages chan jetstream.Msg
}

func (b *passBatch) Messages() <-chan jetstream.Msg { return b.messages }
func (b *passBatch) Error() error                   { return b.inner.Error() }

// TestF1147EffectorDeliveryWithoutMetadataTerminated checks P-153
// (owner answer E-72 (a') to blocker F-1146, D-233) on the production youtrack effector
// role: of three commands the second arrives without readable metadata; it
// is terminated and logged once, both others are handled and acknowledged,
// and no `effector consumer pull failed` record is written.
func TestF1147EffectorDeliveryWithoutMetadataTerminated(t *testing.T) {
	seen := &atomic.Int64{}
	badCh := make(chan *unreadableMsg, 4)
	previous := sourceConsumerHook
	sourceConsumerHook = func(consumer jetstream.Consumer) jetstream.Consumer {
		return unreadableSecondConsumer{Consumer: consumer, seen: seen, bad: badCh}
	}
	t.Cleanup(func() { sourceConsumerHook = previous })
	logs := &recordingHandler{}
	var mu sync.Mutex
	handled := map[string]int{}
	var acked atomic.Int64
	rig, runDone := runEffectorProcess(t, funcHandler(func(ctx context.Context, delivery effector.Delivery) error {
		command, err := effector.DecodeCommand(delivery.Data())
		if err != nil {
			return errors.Join(err, delivery.Term(ctx))
		}
		mu.Lock()
		handled[command.CmdID]++
		mu.Unlock()
		if err := delivery.Ack(ctx); err != nil {
			return err
		}
		acked.Add(1)
		return nil
	}), 500*time.Millisecond, slog.New(logs))
	for _, id := range []string{"f1147-0", "f1147-1", "f1147-2"} {
		rig.publish(id)
	}
	waitCondition(t, 5*time.Second, func() bool { return acked.Load() == 2 },
		"the two good deliveries were not handled and acknowledged")
	var bad *unreadableMsg
	select {
	case bad = <-badCh:
	case <-time.After(5 * time.Second):
		t.Fatal("no delivery was replaced by one without metadata")
	}
	waitCondition(t, 5*time.Second, func() bool {
		count, _ := logs.countRecords("consumer message without metadata", slog.LevelError)
		return count == 1
	}, "the delivery without metadata was not logged")
	if bad.terms.Load() != 1 || bad.naks.Load() != 0 {
		t.Fatalf("bad delivery terms=%d naks=%d, want 1 and 0", bad.terms.Load(), bad.naks.Load())
	}
	_, records := logs.countRecords("consumer message without metadata", slog.LevelError)
	if recordAttr(records[0], "consumer") != "eff-youtrack-get_issue" || !strings.HasPrefix(recordAttr(records[0], "subject"), "aegis.cmd.youtrack") {
		t.Fatalf("record %v lacks consumer or subject", records[0])
	}
	mu.Lock()
	if handled["f1147-0"] != 1 || handled["f1147-2"] != 1 || handled["f1147-1"] != 0 {
		mu.Unlock()
		t.Fatalf("handled %v, want f1147-0 and f1147-2 once each and f1147-1 never", handled)
	}
	mu.Unlock()
	if failures := logs.pullFailures(); len(failures) != 0 {
		t.Fatalf("pull failures logged %v, want none", failures)
	}
	select {
	case err := <-runDone:
		t.Fatalf("the process stopped: %v", err)
	default:
	}
}
