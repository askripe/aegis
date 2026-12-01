package ingest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

type interruptedAlertPublisher struct {
	bus.StreamPublisher
	before  bool
	request bus.Publication
	ack     bus.PublishResult
}

var errInterruptedAlert = errors.New("test interruption of alert publication")

func (p *interruptedAlertPublisher) PublishMessage(ctx context.Context, request bus.Publication) (bus.PublishResult, error) {
	p.request = request
	if p.before {
		return bus.PublishResult{}, errInterruptedAlert
	}
	ack, err := p.StreamPublisher.PublishMessage(ctx, request)
	if err != nil {
		return bus.PublishResult{}, err
	}
	p.ack = ack
	return bus.PublishResult{}, errInterruptedAlert
}

func TestING9ReplicatedFanoutRecovery(t *testing.T) {
	cluster := testnats.StartThreeNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := natsx.Config{URL: cluster.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records", Replicas: 3, Logger: logger}
	first, err := natsx.OpenRole(ctx, cfg, natsx.RoleHost)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	second, err := natsx.OpenRole(ctx, cfg, natsx.RoleHost)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	stream, err := first.JetStream().Stream(ctx, "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	const window = 250 * time.Millisecond
	config := stream.CachedInfo().Config
	config.Duplicates = window
	if _, err := first.JetStream().UpdateStream(ctx, config); err != nil {
		t.Fatal(err)
	}
	recovery, err := New(second.Records(), second.Data(), second.StreamPublisher(), Options{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	interrupt := func(t *testing.T, name string, before bool) (*fakeMessage, *interruptedAlertPublisher) {
		t.Helper()
		hook := makeHook(t, 0, name, testReceived, []byte(`{"alerts":[{},{}]}`))
		ack, err := first.BusV2().PublishMessage(ctx, bus.Publication{Subject: hook.Subject(), Data: hook.Data(), MsgID: name})
		if err != nil {
			t.Fatal(err)
		}
		hook.sequence = ack.Sequence
		publisher := &interruptedAlertPublisher{StreamPublisher: first.StreamPublisher(), before: before}
		stage, err := New(first.Records(), first.Data(), publisher, Options{}, logger)
		if err != nil {
			t.Fatal(err)
		}
		if err := stage.Handle(ctx, hook); !errors.Is(err, errInterruptedAlert) {
			t.Fatalf("interrupted delivery returned %v", err)
		}
		return hook, publisher
	}
	assertAlerts := func(t *testing.T, after uint64, expected int) {
		t.Helper()
		info, err := stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for seq := after + 1; seq <= info.State.LastSeq; seq++ {
			message, err := stream.GetMsg(ctx, seq)
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			if message.Subject == "aegis.alert" {
				count++
			}
		}
		if count != expected {
			t.Fatalf("stored %d alerts after %d, want %d", count, after, expected)
		}
	}
	t.Run("lost PubAck across leader change", func(t *testing.T) {
		hook, publisher := interrupt(t, "am:lost-ack", false)
		if publisher.ack.Sequence != hook.Seq()+1 {
			t.Fatalf("first alert acknowledgement = %+v after hook %d", publisher.ack, hook.Seq())
		}
		info, err := stream.Info(ctx)
		if err != nil || info.Cluster == nil || info.Cluster.Leader == "" {
			t.Fatalf("old stream leader: %+v, %v", info, err)
		}
		leader := info.Cluster.Leader
		var stopped *testnats.Server
		for _, node := range cluster.Servers {
			if node.Name() == leader {
				stopped = node
				break
			}
		}
		if stopped == nil {
			t.Fatalf("leader %s is absent from the cluster fixture", leader)
		}
		stopped.Stop()
		defer stopped.Restart()
		deadline := time.Now().Add(15 * time.Second)
		for {
			poll, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
			info, err = stream.Info(poll)
			cancel()
			if err == nil && info.Cluster != nil && info.Cluster.Leader != "" && info.Cluster.Leader != leader {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("no new stream leader after %s: %+v, %v", leader, info, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
		time.Sleep(2 * window)
		if err := recovery.Handle(ctx, hook); err != nil {
			t.Fatal(err)
		}
		if err := recovery.Handle(ctx, hook); err != nil {
			t.Fatalf("repeat after all confirmations: %v", err)
		}
		assertAlerts(t, hook.Seq(), 2)
	})
	t.Run("occupied position fences delayed request", func(t *testing.T) {
		hook, publisher := interrupt(t, "am:delayed", true)
		if _, err := first.BusV2().PublishMessage(ctx, bus.Publication{Subject: "aegis.other", MsgID: "competing-writer"}); err != nil {
			t.Fatal(err)
		}
		if err := recovery.Handle(ctx, hook); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * window)
		if _, err := first.StreamPublisher().PublishMessage(ctx, publisher.request); err == nil {
			t.Fatal("an obsolete guarded request passed after the duplicate window")
		}
		assertAlerts(t, hook.Seq(), 2)
	})

	t.Run("record expiry preserves the alert journal", func(t *testing.T) {
		hook, publisher := interrupt(t, "am:record-expiry", false)
		if err := recovery.Handle(ctx, hook); err != nil {
			t.Fatal(err)
		}
		parts := strings.Split(publisher.request.MsgID, ":")
		key := "record." + parts[1]
		bucket, err := first.JetStream().KeyValue(ctx, cfg.RecordsBucket)
		if err != nil {
			t.Fatal(err)
		}
		if err := bucket.Purge(ctx, key); err != nil {
			t.Fatal(err)
		}
		if _, err := second.Records().Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("record should be absent before replay: %v", err)
		}
		time.Sleep(2 * window)
		if err := recovery.Handle(ctx, hook); err != nil {
			t.Fatal(err)
		}
		if _, err := second.Records().Get(ctx, key); err != nil {
			t.Fatalf("record was not restored under its original key: %v", err)
		}
		assertAlerts(t, hook.Seq(), 2)
	})
	t.Run("missing position stops recovery", func(t *testing.T) {
		hook, publisher := interrupt(t, "am:deleted", false)
		if err := stream.DeleteMsg(ctx, publisher.ack.Sequence); err != nil {
			t.Fatal(err)
		}
		if err := recovery.Handle(ctx, hook); err == nil {
			t.Fatal("recovery acknowledged an indeterminate position")
		}
		assertAlerts(t, hook.Seq(), 0)
	})
}
