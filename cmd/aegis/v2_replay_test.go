package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/migrate"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// writeReplayConfig writes a host-role aegis.yaml pointing at the loopback
// server with an empty procedures tree, so the replay commands see only the
// stage consumer as a hook source.
func writeReplayConfig(t *testing.T, url string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "aegis.yaml")
	text := "nats:\n  url: " + url + "\n  user: core\n  stream: AEGIS\n  replicas: 1\n  kv_bucket: aegis\n  records_bucket: aegis_records\n" +
		"admin:\n  listen: 127.0.0.1:0\nprocedures:\n  dir: " + dir + "\n"
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func replayTestEnv(name string) string {
	if name == "NATS_PASSWORD" {
		return testnats.Password
	}
	return ""
}

// replayV1Endpoint is a stand-in v1 ingress: it records every hook POST.
type replayV1Endpoint struct {
	server *httptest.Server
	mu     sync.Mutex
	posts  []struct {
		path string
		body string
	}
}

func newReplayV1Endpoint(t *testing.T) *replayV1Endpoint {
	t.Helper()
	endpoint := &replayV1Endpoint{}
	endpoint.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if request.Method != http.MethodPost || request.Header.Get("Content-Type") != "application/json" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		endpoint.mu.Lock()
		endpoint.posts = append(endpoint.posts, struct {
			path string
			body string
		}{request.URL.Path, string(body)})
		endpoint.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(endpoint.server.Close)
	return endpoint
}

// TestV2ReplayHooksReachesV1HTTPEndpoint pins the MIG-8 rollback command
// end to end: the unconsumed aegis.in.* hook bodies above the stage
// consumer's ack floor are POSTed to the v1 HTTP routes of their sources
// under --v1-url, and the one-shot command exits 0.
func TestV2ReplayHooksReachesV1HTTPEndpoint(t *testing.T) {
	server := testnats.Start(t)
	path := writeReplayConfig(t, server.URL())
	cfg, err := config.LoadV2(path, []config.Role{config.RoleHost}, replayTestEnv)
	if err != nil {
		t.Fatal(err)
	}
	creator, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("create stores: %v", err)
	}
	AMBody := `{"alerts":[{"status":"firing"}]}`
	YTSBody := `{"issue":"SRE-1","resolved":true,"changed_at":4711}`
	amEnvelope := fmt.Sprintf(`{"v":1,"kind":"hook","source":"alertmanager","type":"notification","dedup_key":"am-1","received_at":"2026-11-24T12:00:00.000Z","ingress":"replay-test","principal":"none","body":%s}`, AMBody)
	ytsEnvelope := fmt.Sprintf(`{"v":1,"kind":"hook","source":"youtrack","type":"state","dedup_key":"yts-1","received_at":"2026-11-24T12:00:01.000Z","ingress":"replay-test","principal":"none","body":%s}`, YTSBody)
	for _, publication := range []struct {
		subject string
		msgID   string
		data    string
	}{
		{"aegis.in.alertmanager.notification", "am-1", amEnvelope},
		{"aegis.in.alertmanager.notification", "yts-1", ytsEnvelope},
	} {
		if _, err := creator.BusV2().PublishMessage(context.Background(), bus.Publication{
			Subject: publication.subject, MsgID: publication.msgID, Data: []byte(publication.data),
		}); err != nil {
			t.Fatal(err)
		}
	}
	creator.Close()

	v1 := newReplayV1Endpoint(t)
	var output lockedBuf
	code := runV2CLI("", []string{"migrate", "replay-hooks", "--v1-url", v1.server.URL}, path, replayTestEnv, &output, slog.New(slog.DiscardHandler))
	if code != 0 {
		t.Fatalf("replay-hooks exit = %d, output = %s", code, output.String())
	}
	var result migrate.ReplayHooksResult
	if err := json.Unmarshal([]byte(output.String()), &result); err != nil {
		t.Fatalf("output %q: %v", output.String(), err)
	}
	if result.Posted != 2 {
		t.Fatalf("posted = %d, want both unconsumed hooks, result %+v", result.Posted, result)
	}
	v1.mu.Lock()
	defer v1.mu.Unlock()
	if len(v1.posts) != 2 {
		t.Fatalf("v1 posts = %+v, want two", v1.posts)
	}
	if v1.posts[0].path != "/v1/alertmanager" || v1.posts[0].body != AMBody {
		t.Fatalf("alertmanager post = %+v", v1.posts[0])
	}
	if v1.posts[1].path != "/v1/youtrack" || v1.posts[1].body != YTSBody {
		t.Fatalf("youtrack post = %+v", v1.posts[1])
	}
}

// TestV2ReplayLinksPublishesAndDeduplicates pins the MIG-8 rollback command
// end to end: one aegis.link event per unticketed open link reaches the
// stream with the fixed message id, and a re-run inside the stream duplicate
// window adds no second message.
func TestV2ReplayLinksPublishesAndDeduplicates(t *testing.T) {
	server := testnats.Start(t)
	path := writeReplayConfig(t, server.URL())
	cfg, err := config.LoadV2(path, []config.Role{config.RoleHost}, replayTestEnv)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("create stores: %v", err)
	}
	data := conn.Data()
	replaySeed(t, data, "link.aaaa", `{"state":"open","ticket":"","episode":"4711"}`)
	replaySeed(t, data, "member.aaaa.4711.record.01AAAA.0", `{"link":"link.aaaa","episode":"4711","record":"record.01AAAA","alert":0}`)
	replaySeed(t, data, "link.bbbb", `{"state":"open","ticket":"SRE-9","episode":"8"}`)
	replaySeed(t, data, "member.bbbb.8.record.01BBBB.0", `{"link":"link.bbbb","episode":"8","record":"record.01BBBB","alert":0}`)
	conn.Close()

	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	var first lockedBuf
	if code := runV2CLI("", []string{"migrate", "replay-links"}, path, replayTestEnv, &first, slog.New(slog.DiscardHandler)); code != 0 {
		t.Fatalf("replay-links exit = %d, output = %s", code, first.String())
	}
	var result migrate.ReplayLinksResult
	if err := json.Unmarshal([]byte(first.String()), &result); err != nil {
		t.Fatalf("output %q: %v", first.String(), err)
	}
	if result.Published != 1 || result.Duplicate != 0 || result.Skipped != 0 {
		t.Fatalf("first run = %+v, want exactly the unticketed link published", result)
	}

	var second lockedBuf
	if code := runV2CLI("", []string{"migrate", "replay-links"}, path, replayTestEnv, &second, slog.New(slog.DiscardHandler)); code != 0 {
		t.Fatalf("replay-links re-run exit = %d, output = %s", code, second.String())
	}
	var rerun migrate.ReplayLinksResult
	if err := json.Unmarshal([]byte(second.String()), &rerun); err != nil {
		t.Fatalf("output %q: %v", second.String(), err)
	}
	if rerun.Published != 0 || rerun.Duplicate != 1 {
		t.Fatalf("re-run = %+v, want the fixed message id deduplicated by the stream", rerun)
	}

	messages := fetchSubject(t, context.Background(), js, "aegis.link")
	if len(messages) != 1 {
		t.Fatalf("aegis.link messages = %d, want the single replayed event", len(messages))
	}
	if got := messages[0].Headers().Get("Nats-Msg-Id"); got != "replay-link:aaaa:4711" {
		t.Fatalf("aegis.link message id = %q", got)
	}
	var event map[string]any
	if err := json.Unmarshal(messages[0].Data(), &event); err != nil {
		t.Fatal(err)
	}
	if event["link"] != "link.aaaa" || event["record"] != "record.01AAAA" {
		t.Fatalf("aegis.link event = %v", event)
	}
}

// TestV2ReplayClosurePublishesAndDeduplicates pins the MIG-6 crossover end to
// end: the v1 aegis.youtrack messages above the v1 closure consumer's ack
// floor are republished as state hooks on aegis.in.youtrack.state with the
// fixed message id, and a re-run inside the stream duplicate window adds no
// second message.
func TestV2ReplayClosurePublishesAndDeduplicates(t *testing.T) {
	server := testnats.Start(t)
	path := writeReplayConfig(t, server.URL())
	cfg, err := config.LoadV2(path, []config.Role{config.RoleHost}, replayTestEnv)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("create stores: %v", err)
	}
	if _, err := conn.BusV2().PublishMessage(context.Background(), bus.Publication{
		Subject: migrate.V1ClosureSubject, MsgID: "v1-closure-1", Data: []byte(`{"issue":"SRE-7","resolved":false}`),
	}); err != nil {
		t.Fatal(err)
	}
	second, err := conn.BusV2().PublishMessage(context.Background(), bus.Publication{
		Subject: migrate.V1ClosureSubject, MsgID: "v1-closure-2", Data: []byte(`{"issue":"SRE-8","resolved":true,"changed_at":4712}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	// The v1 closure consumer consumed and acknowledged the first message.
	consumer, err := conn.JetStream().CreateConsumer(context.Background(), cfg.NATS.Stream, jetstream.ConsumerConfig{
		Durable: migrate.V1ClosureConsumer, FilterSubject: migrate.V1ClosureSubject,
		AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	ackCtx, cancelAck := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelAck()
	for message := range batch.Messages() {
		if err := message.DoubleAck(ackCtx); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Error(); err != nil {
		t.Fatal(err)
	}
	conn.Close()

	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	var first lockedBuf
	if code := runV2CLI("", []string{"migrate", "replay-closure"}, path, replayTestEnv, &first, slog.New(slog.DiscardHandler)); code != 0 {
		t.Fatalf("replay-closure exit = %d, output = %s", code, first.String())
	}
	var result migrate.ReplayClosureResult
	if err := json.Unmarshal([]byte(first.String()), &result); err != nil {
		t.Fatalf("output %q: %v", first.String(), err)
	}
	if result.Published != 1 || result.Duplicate != 0 {
		t.Fatalf("first run = %+v, want the one message above the v1 ack floor", result)
	}

	var rerunOutput lockedBuf
	if code := runV2CLI("", []string{"migrate", "replay-closure"}, path, replayTestEnv, &rerunOutput, slog.New(slog.DiscardHandler)); code != 0 {
		t.Fatalf("replay-closure re-run exit = %d, output = %s", code, rerunOutput.String())
	}
	var rerun migrate.ReplayClosureResult
	if err := json.Unmarshal([]byte(rerunOutput.String()), &rerun); err != nil {
		t.Fatalf("output %q: %v", rerunOutput.String(), err)
	}
	if rerun.Published != 0 || rerun.Duplicate != 1 {
		t.Fatalf("re-run = %+v, want the fixed message id deduplicated by the stream", rerun)
	}

	messages := fetchSubject(t, context.Background(), js, "aegis.in.youtrack.state")
	if len(messages) != 1 {
		t.Fatalf("state hook messages = %d, want the single replayed closure", len(messages))
	}
	if got := messages[0].Headers().Get("Nats-Msg-Id"); got != migrate.ReplayClosureDedupKey(second.Sequence) {
		t.Fatalf("state hook message id = %q, want %q", got, migrate.ReplayClosureDedupKey(second.Sequence))
	}
	if got := messages[0].Headers().Get("Aegis-Hook-Source"); got != "youtrack" {
		t.Fatalf("state hook source header = %q", got)
	}
	var envelope struct {
		Source string          `json:"source"`
		Type   string          `json:"type"`
		Body   json.RawMessage `json:"body"`
	}
	if err := json.Unmarshal(messages[0].Data(), &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Source != "youtrack" || envelope.Type != "state" || string(envelope.Body) != `{"issue":"SRE-8","resolved":true,"changed_at":4712}` {
		t.Fatalf("state hook envelope = %+v %s", envelope, envelope.Body)
	}
}

// replaySeed writes one KV value of the rollback fixture.
func replaySeed(t *testing.T, data store.Store, key, value string) {
	t.Helper()
	if _, err := data.Create(context.Background(), key, []byte(value)); err != nil {
		t.Fatal(err)
	}
}

// fetchSubject reads every retained message of one subject.
func fetchSubject(t *testing.T, ctx context.Context, js jetstream.JetStream, subject string) []jetstream.Msg {
	t.Helper()
	consumer, err := js.CreateConsumer(ctx, "AEGIS", jetstream.ConsumerConfig{
		FilterSubject: subject, DeliverPolicy: jetstream.DeliverAllPolicy,
		AckPolicy: jetstream.AckExplicitPolicy, InactiveThreshold: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	var out []jetstream.Msg
	for {
		batch, err := consumer.Fetch(64, jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		read := 0
		for message := range batch.Messages() {
			out = append(out, message)
			read++
		}
		if err := batch.Error(); err != nil {
			t.Fatal(err)
		}
		if read == 0 {
			return out
		}
	}
}
