package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/ingest"
	"github.com/askripe/aegis/internal/ingress"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

var errGAP1SecondPublication = errors.New("test interruption before publishing alert index 1")

type gap1PartialPublisher struct {
	bus.V2
	first bus.PublishResult
}

func (p *gap1PartialPublisher) PublishMessage(ctx context.Context, publication bus.Publication) (bus.PublishResult, error) {
	if publication.Subject == "aegis.alert" && strings.HasSuffix(publication.MsgID, ":1") {
		return bus.PublishResult{}, errGAP1SecondPublication
	}
	result, err := p.V2.PublishMessage(ctx, publication)
	if err == nil && publication.Subject == "aegis.alert" {
		p.first = result
	}
	return result, err
}

type gap1HookDelivery struct {
	jetstream.Msg
	metadata *jetstream.MsgMetadata
}

func (m gap1HookDelivery) Seq() uint64                      { return m.metadata.Sequence.Stream }
func (m gap1HookDelivery) NumDelivered() uint64             { return m.metadata.NumDelivered }
func (m gap1HookDelivery) InProgress(context.Context) error { return m.Msg.InProgress() }

func TestReproduceGAP1AfterDuplicateWindow(t *testing.T) {
	if os.Getenv("AEGIS_REPRO_GAP1") != "1" {
		t.Skip("set AEGIS_REPRO_GAP1=1 to observe the current ING-9 discrepancy")
	}
	const window = 250 * time.Millisecond
	server := testnats.Start(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	yt := &cleanWorkflowYouTrack{issues: make(map[string]map[string]any), comments: make(map[string][]map[string]any), respondToFirstCreate: true}
	upstream := httptest.NewServer(yt)
	t.Cleanup(upstream.Close)
	cfg := roleTestConfig(t, server.URL(), filepath.Join("..", "..", "procedures"))
	cfg.Host.Enable = []string{"aggregate", "closure", "link", "ticket"}
	cfg.Host.GrafanaBaseURL = "https://grafana.example"
	cfg.Host.GrafanaDatasources = map[string]string{"vm": "metrics-test", "loki": "logs-test"}
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", YouTrack: &config.YouTrackConfig{
		BaseURL: upstream.URL, Token: ytToken, Projects: []string{"SRE"}, CreateGrace: 10 * time.Second, RepeatMax: 1,
	}}
	logger := slog.New(slog.DiscardHandler)
	conn, err := openV2Host(ctx, cfg, false, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js := conn.JetStream()
	stream, err := js.Stream(ctx, cfg.NATS.Stream)
	if err != nil {
		t.Fatal(err)
	}
	durable, err := stream.Consumer(ctx, "stage-ingest")
	if err != nil {
		t.Fatal(err)
	}
	address, _ := startCleanInstallRole(t, cfg, config.RoleIngress)
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	streamConfig := info.Config
	streamConfig.Duplicates = window
	if _, err := js.UpdateStream(ctx, streamConfig); err != nil {
		t.Fatal(err)
	}
	const alertName = "Gap1Firing"
	start := time.Now().UTC().Format(time.RFC3339Nano)
	body := fmt.Sprintf(`{"externalURL":"https://alerts.example","alerts":[{"status":"firing","labels":{"alertname":%q},"startsAt":%q},{"status":"resolved","labels":{"alertname":"Gap1Other"},"startsAt":%q}]}`, alertName, start, start)
	post := func() string {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, address+ingress.AlertmanagerPath, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var answer struct {
			Accepted  string `json:"accepted"`
			Duplicate bool   `json:"duplicate"`
		}
		if err := json.NewDecoder(response.Body).Decode(&answer); err != nil || response.StatusCode != http.StatusOK || answer.Duplicate || answer.Accepted == "" {
			t.Fatalf("webhook response = %d %+v, decode error = %v", response.StatusCode, answer, err)
		}
		return answer.Accepted
	}
	accepted := post()
	message, err := durable.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := message.Metadata()
	if err != nil || metadata.NumDelivered != 1 {
		t.Fatalf("initial delivery metadata = %+v, err = %v", metadata, err)
	}
	startCleanInstallRole(t, cfg, config.EffectorRole("youtrack"))
	startCleanInstallRole(t, cfg, config.RoleHost)
	if info, err := stream.Info(ctx); err != nil || info.Config.Duplicates != window {
		t.Fatalf("test duplicate window was not applied: %+v, err = %v", info, err)
	}
	if err := message.InProgress(); err != nil {
		t.Fatal(err)
	}
	publisher := &gap1PartialPublisher{V2: conn.BusV2()}
	stage, err := ingest.New(conn.Records(), publisher, ingest.Options{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.Handle(ctx, gap1HookDelivery{Msg: message, metadata: metadata}); !errors.Is(err, errGAP1SecondPublication) || publisher.first.Sequence == 0 || publisher.first.Duplicate {
		t.Fatalf("partial fan-out: returned %v, first PubAck %+v", err, publisher.first)
	}
	first, err := stream.GetMsg(ctx, publisher.first.Sequence)
	if err != nil {
		t.Fatal(err)
	}
	linkKey := fmt.Sprintf("link.%x", sha256.Sum256([]byte(alertName)))
	var link struct {
		cleanLink
		Data struct {
			Members int `json:"members"`
		} `json:"data"`
	}
	readLink := func() bool {
		entry, err := conn.Data().Get(ctx, linkKey)
		return err == nil && json.Unmarshal(entry.Value, &link) == nil
	}
	counts := func() (int, int) {
		yt.mu.Lock()
		defer yt.mu.Unlock()
		return yt.creates, len(yt.comments["SRE-1"])
	}
	nextProgress := time.Now().Add(5 * time.Second)
	waitFor := func(timeout time.Duration, condition func() bool, failure string) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			if condition() {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		issues, comments := counts()
		t.Fatalf("%s: issues=%d comments=%d data=%s", failure, issues, comments, dumpCmdStore(conn.Data(), ""))
	}
	waitFor(65*time.Second, func() bool {
		if time.Now().After(nextProgress) {
			if err := message.InProgress(); err != nil {
				t.Fatal(err)
			}
			nextProgress = time.Now().Add(5 * time.Second)
		}
		return readLink() && link.State == "open" && link.Ticket == "SRE-1" && link.Data.Members == 1
	}, "first firing did not attach exactly one ticket and member before redelivery")
	firstEpisode := link.Episode
	if err := message.InProgress(); err != nil {
		t.Fatal(err)
	}
	if remaining := window - time.Since(first.Time); remaining > 0 {
		time.Sleep(remaining + window)
	}
	before, err := durable.Info(ctx)
	if err != nil || before.AckFloor.Stream >= metadata.Sequence.Stream || before.NumAckPending != 1 {
		t.Fatalf("hook was not outstanding before retry: %+v, err = %v", before, err)
	}
	if err := message.Nak(); err != nil {
		t.Fatal(err)
	}
	linkConsumer, err := stream.Consumer(ctx, "proc-link")
	if err != nil {
		t.Fatal(err)
	}
	var settled *jetstream.ConsumerInfo
	waitFor(15*time.Second, func() bool {
		var err error
		settled, err = durable.Info(ctx)
		if err != nil || settled.AckFloor.Stream != metadata.Sequence.Stream || settled.Delivered.Consumer != before.Delivered.Consumer+1 {
			return false
		}
		lastAlert, err := stream.GetLastMsgForSubject(ctx, "aegis.alert")
		if err != nil {
			return false
		}
		linkInfo, err := linkConsumer.Info(ctx)
		return err == nil && linkInfo.AckFloor.Stream >= lastAlert.Sequence
	}, "the stage and link durables did not settle the replayed alerts")
	issues, comments := counts()
	if !readLink() || link.State != "open" || link.Episode != firstEpisode || link.Ticket != "SRE-1" || link.Data.Members != 1 || issues != 1 || comments != 0 {
		t.Fatalf("redelivery changed the open episode or ticket: %+v", link)
	}
	verifyGAP1Stream(t, ctx, stream, conn.Records(), metadata.Sequence.Stream, first, false)
	t.Logf("redelivery after %s window: hook stream=%d, consumer sequence %d -> %d, episode=%s, members=1, issues=1, comments=0", window, metadata.Sequence.Stream, before.Delivered.Consumer, settled.Delivered.Consumer, firstEpisode)
	if got := post(); got != accepted {
		t.Fatalf("same HTTP body changed message id: %q -> %q", accepted, got)
	}
	waitFor(55*time.Second, func() bool {
		issues, comments := counts()
		return issues == 1 && comments == 1 && readLink() && link.Data.Members == 2 && link.Episode == firstEpisode && link.Ticket == "SRE-1"
	}, "new HTTP delivery outside the window did not produce its legitimate repeat")
	verifyGAP1Stream(t, ctx, stream, conn.Records(), metadata.Sequence.Stream, first, true)
	t.Logf("new HTTP notification: unchanged episode=%s, members 1 -> 2, issues=1, comments 0 -> 1", link.Episode)
}

func verifyGAP1Stream(t *testing.T, ctx context.Context, stream jetstream.Stream, records store.Store, hookSequence uint64, first *jetstream.RawStreamMsg, withControl bool) {
	t.Helper()
	type projection struct {
		Record string `json:"record"`
		Alert  int    `json:"alert"`
	}
	var original projection
	if err := json.Unmarshal(first.Data, &original); err != nil || original.Record == "" || original.Alert != 0 {
		t.Fatalf("first alert projection = %+v, err = %v", original, err)
	}
	firstID := first.Header.Get("Nats-Msg-Id")
	if firstID != "alertmanager:"+strings.TrimPrefix(original.Record, "record.")+":0" {
		t.Fatalf("first alert message id = %q for record %s", firstID, original.Record)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var hooks, repeats, originalLinks []uint64
	var originalSecond, controlAlerts int
	controlRecords := map[string]bool{}
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		msg, err := stream.GetMsg(ctx, seq)
		if err != nil {
			t.Fatal(err)
		}
		switch msg.Subject {
		case ingest.NotificationSubject:
			hooks = append(hooks, msg.Sequence)
		case "aegis.alert", "aegis.link":
			var payload projection
			if err := json.Unmarshal(msg.Data, &payload); err != nil {
				t.Fatal(err)
			}
			if msg.Subject == "aegis.link" {
				if payload == original {
					originalLinks = append(originalLinks, msg.Sequence)
				}
				continue
			}
			if payload == original {
				if msg.Header.Get("Nats-Msg-Id") != firstID {
					t.Fatal("redelivered alert changed message id")
				}
				repeats = append(repeats, msg.Sequence)
			} else if payload.Record == original.Record && payload.Alert == 1 {
				originalSecond++
			} else {
				controlAlerts++
				controlRecords[payload.Record] = true
			}
		}
	}
	stored, err := store.List(ctx, records, "record.")
	if err != nil {
		t.Fatal(err)
	}
	wantHooks, wantControl, wantControlRecords := 1, 0, 0
	if withControl {
		wantHooks, wantControl, wantControlRecords = 2, 2, 1
	}
	if len(hooks) != wantHooks || hooks[0] != hookSequence || len(stored) != wantHooks ||
		len(repeats) != 2 || repeats[0] != first.Sequence || repeats[1] <= repeats[0] || len(originalLinks) != 1 ||
		originalSecond != 1 || controlAlerts != wantControl || len(controlRecords) != wantControlRecords {
		t.Fatalf("hooks=%v records=%d original alert sequences=%v original links=%v original index 1=%d control alerts=%d control records=%v", hooks, len(stored), repeats, originalLinks, originalSecond, controlAlerts, controlRecords)
	}
	t.Logf("hooks=%v records=%d original record/index=%s/%d alert sequences=%v link sequences=%v recovered index 1=%d control alerts=%d", hooks, len(stored), original.Record, original.Alert, repeats, originalLinks, originalSecond, controlAlerts)
}
