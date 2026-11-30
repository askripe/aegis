package migrate

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/ingress"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// replayHookEnvelope builds one hook envelope as ingress publishes it.
func replayHookEnvelope(t *testing.T, source, hookType, dedupKey, body string) []byte {
	t.Helper()
	raw, err := json.Marshal(ingress.HookEnvelope{
		Version: 1, Kind: "hook", Source: source, Type: hookType, DedupKey: dedupKey,
		ReceivedAt: "2026-11-24T12:00:00.000Z", Ingress: "replay-test", Principal: "none",
		Body: json.RawMessage(body),
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// replayTestPoster captures the hook deliveries of a replay run.
type replayTestPoster struct {
	mu         sync.Mutex
	deliveries []struct {
		source   string
		hookType string
		body     string
	}
}

func (p *replayTestPoster) PostHook(_ context.Context, source, hookType string, body []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deliveries = append(p.deliveries, struct {
		source   string
		hookType string
		body     string
	}{source, hookType, string(body)})
	return nil
}

// replayTestPublisher imitates the stream duplicate window: a repeated message
// id is answered as a duplicate and not recorded again.
type replayTestPublisher struct {
	mu        sync.Mutex
	seen      map[string]bool
	published []bus.Publication
}

func newReplayTestPublisher() *replayTestPublisher {
	return &replayTestPublisher{seen: map[string]bool{}}
}

func (p *replayTestPublisher) PublishMessage(_ context.Context, publication bus.Publication) (bus.PublishResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	duplicate := p.seen[publication.MsgID]
	p.seen[publication.MsgID] = true
	published := publication
	published.Data = append([]byte(nil), publication.Data...)
	p.published = append(p.published, published)
	return bus.PublishResult{Sequence: uint64(len(p.published)), Duplicate: duplicate}, nil
}

// replayTestStream is a fresh AEGIS stream on a loopback server.
func replayTestStream(t *testing.T) (*testnats.Server, jetstream.JetStream) {
	t.Helper()
	server := testnats.Start(t)
	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(context.Background(), jetstream.StreamConfig{
		Name: "AEGIS", Subjects: []string{"aegis.>"}, Storage: jetstream.FileStorage,
	}); err != nil {
		t.Fatal(err)
	}
	return server, js
}

// replayAckFirst consumes and acknowledges the first pending message of a
// durable consumer, leaving the ack floor on that message.
func replayAckFirst(t *testing.T, ctx context.Context, js jetstream.JetStream, durable, subject string) {
	t.Helper()
	consumer, err := js.CreateConsumer(ctx, "AEGIS", jetstream.ConsumerConfig{
		Durable: durable, FilterSubject: subject, AckPolicy: jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	ackCtx, cancelAck := context.WithTimeout(ctx, 5*time.Second)
	defer cancelAck()
	acked := false
	for message := range batch.Messages() {
		if err := message.DoubleAck(ackCtx); err != nil {
			t.Fatal(err)
		}
		acked = true
	}
	if err := batch.Error(); err != nil {
		t.Fatal(err)
	}
	if !acked {
		t.Fatalf("consumer %s delivered nothing", durable)
	}
}

func TestMIG8_ReplayHooksPostsUnconsumedHooksToV1Routes(t *testing.T) {
	ctx := context.Background()
	_, js := replayTestStream(t)
	if _, err := js.Publish(ctx, "aegis.in.alertmanager.notification",
		replayHookEnvelope(t, "alertmanager", "notification", "am-1", `{"alerts":[1]}`), jetstream.WithMsgID("am-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish(ctx, "aegis.in.alertmanager.notification",
		replayHookEnvelope(t, "alertmanager", "notification", "am-2", `{"alerts":[2]}`), jetstream.WithMsgID("am-2")); err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish(ctx, "aegis.in.youtrack.state",
		replayHookEnvelope(t, "youtrack", "state", "yts-1", `{"issue":"SRE-1","resolved":true,"changed_at":4711}`), jetstream.WithMsgID("yts-1")); err != nil {
		t.Fatal(err)
	}
	// The stage consumer consumed and acknowledged the first hook only.
	replayAckFirst(t, ctx, js, "stage-ingest", "aegis.in.alertmanager.notification")
	if _, err := js.CreateConsumer(ctx, "AEGIS", jetstream.ConsumerConfig{
		Durable: "proc-closure", FilterSubject: "aegis.in.youtrack.state",
		AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy,
	}); err != nil {
		t.Fatal(err)
	}
	poster := &replayTestPoster{}
	result, err := ReplayHooks(ctx, ReplayHooksOptions{
		Stream: "AEGIS",
		Sources: []HookReplaySource{
			{Subject: "aegis.in.youtrack.state", Consumer: "proc-closure"},
			{Subject: "aegis.in.alertmanager.notification", Consumer: "stage-ingest"},
		},
		Consumers: js, Messages: StreamReader{JS: js, Stream: "AEGIS"}, Poster: poster,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Posted != 2 {
		t.Fatalf("posted = %d, want the two messages above the ack floors", result.Posted)
	}
	poster.mu.Lock()
	defer poster.mu.Unlock()
	if len(poster.deliveries) != 2 {
		t.Fatalf("deliveries = %d, want 2", len(poster.deliveries))
	}
	// Subjects are visited in sorted order, so the alertmanager hook is first.
	if poster.deliveries[0].source != "alertmanager" || poster.deliveries[0].hookType != "notification" || poster.deliveries[0].body != `{"alerts":[2]}` {
		t.Fatalf("first delivery = %+v, want the unconsumed alertmanager body", poster.deliveries[0])
	}
	if poster.deliveries[1].source != "youtrack" || poster.deliveries[1].hookType != "state" || poster.deliveries[1].body != `{"issue":"SRE-1","resolved":true,"changed_at":4711}` {
		t.Fatalf("second delivery = %+v, want the youtrack state body", poster.deliveries[1])
	}
}

func TestV1HookRoute(t *testing.T) {
	for _, tc := range []struct {
		source, hookType, want string
	}{
		{"alertmanager", "notification", "/v1/alertmanager"},
		{"youtrack", "state", "/v1/youtrack"},
		{"youtrack", "comment", "/v1/youtrack/comment"},
	} {
		got, err := V1HookRoute(tc.source, tc.hookType)
		if err != nil || got != tc.want {
			t.Fatalf("route(%s, %s) = %q, %v, want %q", tc.source, tc.hookType, got, err, tc.want)
		}
	}
	if _, err := V1HookRoute("grafana", "render"); err == nil {
		t.Fatal("unknown hook source accepted")
	}
}

func TestMIG8_ReplayLinksPublishesOneEventPerUnticketedOpenLink(t *testing.T) {
	ctx := context.Background()
	data := newTestStore()
	data.seed("link.aaaa", `{"state":"open","ticket":"","episode":"4711"}`)
	data.seed("member.aaaa.4711.record.01AAAA.0", `{"link":"link.aaaa","episode":"4711","record":"record.01AAAA","alert":0}`)
	data.seed("member.aaaa.4711.record.01BBBB.1", `{"link":"link.aaaa","episode":"4711","record":"record.01BBBB","alert":1}`)
	data.seed("link.bbbb", `{"state":"open","ticket":"SRE-9","episode":"8"}`)
	data.seed("member.bbbb.8.record.01CCCC.0", `{"link":"link.bbbb","episode":"8","record":"record.01CCCC","alert":0}`)
	data.seed("link.cccc", `{"state":"closed","ticket":"","episode":"5"}`)
	data.seed("member.cccc.5.record.01DDDD.0", `{"link":"link.cccc","episode":"5","record":"record.01DDDD","alert":0}`)
	data.seed("link.eeee", `{"state":"open","ticket":"","episode":"3"}`)

	publisher := newReplayTestPublisher()
	result, err := ReplayLinks(ctx, ReplayLinksOptions{Data: data, Publisher: publisher})
	if err != nil {
		t.Fatal(err)
	}
	if result.Published != 1 || result.Duplicate != 0 || result.Skipped != 1 {
		t.Fatalf("result = %+v, want one published link and one skipped membership-less link", result)
	}
	if len(publisher.published) != 1 {
		t.Fatalf("publications = %d, want one aegis.link event", len(publisher.published))
	}
	publication := publisher.published[0]
	if publication.Subject != "aegis.link" || publication.MsgID != "replay-link:aaaa:4711" {
		t.Fatalf("publication subject/id = %s/%s", publication.Subject, publication.MsgID)
	}
	var event map[string]any
	if err := json.Unmarshal(publication.Data, &event); err != nil {
		t.Fatal(err)
	}
	// E-25 / F-88 mandatory fix: the replayed event is exactly the v1 LNK-9
	// form {link, record, alert}; the v1 ticket procedure rejects a payload
	// with more than three members.
	if len(event) != 3 || event["link"] != "link.aaaa" || event["record"] != "record.01BBBB" || event["alert"] != float64(1) {
		t.Fatalf("event = %+v, want exactly the v1 three-member form of the latest membership of episode 4711", event)
	}

	// A re-run is a duplicate through the fixed message id.
	again, err := ReplayLinks(ctx, ReplayLinksOptions{Data: data, Publisher: publisher})
	if err != nil {
		t.Fatal(err)
	}
	if again.Published != 0 || again.Duplicate != 1 {
		t.Fatalf("re-run = %+v, want the fixed message id deduplicated", again)
	}
}

func TestMIG6_MIG8_ReplayClosureRepublishesV1MessagesAsStateHooks(t *testing.T) {
	ctx := context.Background()
	_, js := replayTestStream(t)
	if _, err := js.Publish(ctx, V1ClosureSubject, []byte(`{"issue":"SRE-7","resolved":false}`), jetstream.WithMsgID("v1-closure-1")); err != nil {
		t.Fatal(err)
	}
	second, err := js.Publish(ctx, V1ClosureSubject, []byte(`{"issue":"SRE-8","resolved":true,"changed_at":4712}`), jetstream.WithMsgID("v1-closure-2"))
	if err != nil {
		t.Fatal(err)
	}
	// The v1 closure consumer acknowledged the first message only.
	replayAckFirst(t, ctx, js, V1ClosureConsumer, V1ClosureSubject)

	publisher := newReplayTestPublisher()
	now := time.Date(2026, 11, 24, 13, 0, 0, 0, time.UTC)
	result, err := ReplayClosure(ctx, ReplayClosureOptions{
		Stream: "AEGIS", Consumers: js, Messages: StreamReader{JS: js, Stream: "AEGIS"},
		Publisher: publisher, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Published != 1 || result.Duplicate != 0 {
		t.Fatalf("result = %+v, want the one message above the v1 ack floor", result)
	}
	publication := publisher.published[0]
	dedupKey := fmt.Sprintf("yts-req:v1seq:%d", second.Sequence)
	if publication.Subject != "aegis.in.youtrack.state" || publication.MsgID != dedupKey {
		t.Fatalf("publication subject/id = %s/%s, want a state hook keyed %s", publication.Subject, publication.MsgID, dedupKey)
	}
	var envelope ingress.HookEnvelope
	if err := json.Unmarshal(publication.Data, &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Version != 1 || envelope.Kind != "hook" || envelope.Source != "youtrack" || envelope.Type != "state" {
		t.Fatalf("envelope header = v%d %s %s %s", envelope.Version, envelope.Kind, envelope.Source, envelope.Type)
	}
	if string(envelope.Body) != `{"issue":"SRE-8","resolved":true,"changed_at":4712}` {
		t.Fatalf("envelope body = %s, want the unchanged v1 payload", envelope.Body)
	}
	if envelope.DedupKey != dedupKey || envelope.Ingress != "migrate" {
		t.Fatalf("envelope identity = %q %q", envelope.DedupKey, envelope.Ingress)
	}
	if envelope.ReceivedAt != "2026-11-24T13:00:00.000Z" {
		t.Fatalf("envelope received_at = %q", envelope.ReceivedAt)
	}

	// A re-run is a duplicate through the fixed message id.
	again, err := ReplayClosure(ctx, ReplayClosureOptions{
		Stream: "AEGIS", Consumers: js, Messages: StreamReader{JS: js, Stream: "AEGIS"},
		Publisher: publisher, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if again.Published != 0 || again.Duplicate != 1 {
		t.Fatalf("re-run = %+v, want the fixed message id deduplicated", again)
	}
}
