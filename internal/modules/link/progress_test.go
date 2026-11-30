package link

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type consumerMessage struct {
	subject     string
	data        []byte
	msgID       string
	seq         uint64
	streamTime  time.Time
	acks        atomic.Int64
	progress    atomic.Int64
	progressErr error
	onAck       func()
	onProgress  func()
}

func (m *consumerMessage) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{
		Sequence: jetstream.SequencePair{Stream: m.seq}, NumDelivered: 1, Timestamp: m.streamTime,
	}, nil
}

func (m *consumerMessage) Data() []byte                     { return m.data }
func (m *consumerMessage) Headers() nats.Header             { return nats.Header{"Nats-Msg-Id": []string{m.msgID}} }
func (m *consumerMessage) Subject() string                  { return m.subject }
func (m *consumerMessage) Reply() string                    { return "" }
func (m *consumerMessage) Nak() error                       { return nil }
func (m *consumerMessage) NakWithDelay(time.Duration) error { return nil }
func (m *consumerMessage) Term() error                      { return nil }
func (m *consumerMessage) TermWithReason(string) error      { return nil }

func (m *consumerMessage) Ack() error {
	m.acks.Add(1)
	if m.onAck != nil {
		m.onAck()
	}
	return nil
}

func (m *consumerMessage) DoubleAck(context.Context) error { return m.Ack() }

func (m *consumerMessage) InProgress() error {
	m.progress.Add(1)
	if m.onProgress != nil {
		m.onProgress()
	}
	return m.progressErr
}

type consumerBatch struct{ messages <-chan jetstream.Msg }

func (b consumerBatch) Messages() <-chan jetstream.Msg { return b.messages }
func (b consumerBatch) Error() error                   { return nil }

type processConsumer struct {
	jetstream.Consumer
	batch consumerBatch
}

func (c processConsumer) Fetch(int, ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	return c.batch, nil
}

func newConsumerMessage(t *testing.T, payload map[string]any) *consumerMessage {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return &consumerMessage{
		subject: "aegis.alert", data: raw, msgID: "consumer-42", seq: 42,
		streamTime: time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC),
	}
}

func runConsumerDelivery(ctx context.Context, engine *effectrt.Engine, message *consumerMessage) error {
	messages := make(chan jetstream.Msg, 1)
	messages <- message
	close(messages)
	consumer := processConsumer{batch: consumerBatch{messages: messages}}
	// The fetch loop and options the host's EffectConsumerDriver runs for a
	// normal-mode link consumer (internal/host/consumer.go).
	return effectrt.RunNamedProcessConsumer(ctx, consumer, engine, 1, effectrt.ProcessConsumerOptions{Name: "proc-link", MaxInFlight: 32})
}

func TestLNK14_LinkingProgressPoints(t *testing.T) {
	t.Run("no procedure progress", func(t *testing.T) {
		rig := newLinkRig(t)
		message := newConsumerMessage(t, alertEvent("AegisRoute", "firing", 0))
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		message.onAck = cancel
		if err := runConsumerDelivery(ctx, rig.engine(t), message); !errors.Is(err, context.Canceled) {
			t.Fatalf("consumer stopped with %v, want cancellation after ACK", err)
		}
		if message.acks.Load() != 1 || message.progress.Load() != 0 {
			t.Fatalf("ACK/progress calls = %d/%d, want 1/0", message.acks.Load(), message.progress.Load())
		}
		requireRecordState(t, rig.data, "link."+aegisRouteHash, "open", "42")
		for _, publication := range rig.publisher.all() {
			if strings.Contains(strings.ToLower(publication.subject), "progress") {
				t.Fatalf("link emitted its own progress: %+v", publication)
			}
		}
	})

	t.Run("progress fails before membership", func(t *testing.T) {
		rig := newLinkRig(t)
		message := newConsumerMessage(t, alertEvent("AegisRoute", "firing", 0))
		message.progressErr = errors.New("host InProgress failed")
		memberStarted := make(chan struct{})
		progressCalled := make(chan struct{})
		releaseMember := make(chan struct{})
		var memberOnce, progressOnce, releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseMember) }) }
		defer release()
		rig.data.beforeCreate = func(key string, _ []byte) error {
			if strings.HasPrefix(key, "member.") {
				memberOnce.Do(func() { close(memberStarted) })
				<-releaseMember
			}
			return nil
		}
		message.onProgress = func() { progressOnce.Do(func() { close(progressCalled) }) }
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		message.onAck = cancel
		errCh := make(chan error, 1)
		go func() { errCh <- runConsumerDelivery(ctx, rig.engine(t), message) }()
		select {
		case <-memberStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("membership write was not reached")
		}
		if keys := rig.data.keys(t, "member."); len(keys) != 0 {
			t.Fatalf("membership escaped the gated write: %v", keys)
		}
		select {
		case <-progressCalled:
		case <-time.After(15 * time.Second):
			t.Fatal("host did not send InProgress during the blocked transition")
		}
		if keys := rig.data.keys(t, "member."); len(keys) != 0 {
			t.Fatalf("link applied a membership progress side effect: %v", keys)
		}
		release()
		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("consumer stopped with %v, want cancellation after ACK", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("consumer did not finish after the membership gate opened")
		}
		if message.acks.Load() != 1 || message.progress.Load() == 0 {
			t.Fatalf("ACK/host progress calls = %d/%d", message.acks.Load(), message.progress.Load())
		}
		requireMember(t, rig.data, aegisRouteHash, "42", "record.R", 0)
		for _, publication := range rig.publisher.all() {
			if strings.Contains(strings.ToLower(publication.subject), "progress") {
				t.Fatalf("link emitted its own progress: %+v", publication)
			}
		}
	})
}
