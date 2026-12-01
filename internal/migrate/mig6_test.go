package migrate

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestMIG6_ConsumerCutover(t *testing.T) {
	t.Run("message_in_flight_starts_at_ack_floor_plus_one_and_processes_once", func(t *testing.T) {
		ctx := context.Background()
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
		if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name: "AEGIS", Subjects: []string{"aegis.>"}, Storage: jetstream.FileStorage,
		}); err != nil {
			t.Fatal(err)
		}
		for sequence := 1; sequence <= 1001; sequence++ {
			payload := []byte(`{}`)
			if sequence == 1001 {
				payload = testAlert("cutover", 0)
			}
			if _, err := js.Publish(ctx, "aegis.alert", payload, jetstream.WithMsgID(fmt.Sprintf("alert-%d", sequence))); err != nil {
				t.Fatalf("publish %d: %v", sequence, err)
			}
		}
		definition := testLinkDefinition(t)
		config, err := TakeoverConsumerConfig(definition, 32, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if config.Durable != "proc-link" || config.DeliverPolicy != jetstream.DeliverByStartSequencePolicy || config.OptStartSeq != 1001 {
			t.Fatalf("takeover config = %+v", config)
		}
		consumer, err := js.CreateConsumer(ctx, "AEGIS", config)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		var messages []jetstream.Msg
		for message := range batch.Messages() {
			messages = append(messages, message)
		}
		if err := batch.Error(); err != nil {
			t.Fatal(err)
		}
		if len(messages) != 1 {
			t.Fatalf("deliveries after floor = %d, want one", len(messages))
		}
		metadata, err := messages[0].Metadata()
		if err != nil {
			t.Fatal(err)
		}
		if metadata.Sequence.Stream != 1001 || metadata.NumDelivered != 1 {
			t.Fatalf("first takeover metadata = %+v", metadata)
		}

		raw := newTestStore()
		raw.seed("link."+testHash("cutover"), `{"state":"open","ticket":"DEMO-12","episode":"4711"}`)
		engine, _ := testLinkEngine(t, newTestStore(), raw)
		delivery := effectrt.Delivery{
			Type: "link", Subject: messages[0].Subject(), Data: messages[0].Data(),
			MsgID: messages[0].Headers().Get("Nats-Msg-Id"), Seq: metadata.Sequence.Stream, NumDelivered: 1,
		}
		if err := engine.Handle(ctx, delivery); err != nil {
			t.Fatalf("process takeover message: %v", err)
		}
		beforeReplay := raw.raw(t, "link."+testHash("cutover"))
		delivery.NumDelivered = 2
		if err := engine.Handle(ctx, delivery); err != nil {
			t.Fatalf("redelivered takeover message: %v", err)
		}
		afterReplay := raw.raw(t, "link."+testHash("cutover"))
		if afterReplay.Revision != beforeReplay.Revision {
			t.Fatalf("duplicate delivery performed another CAS: %d -> %d", beforeReplay.Revision, afterReplay.Revision)
		}
		members, err := raw.List(ctx, "member."+testHash("cutover")+".4711.")
		if err != nil {
			t.Fatal(err)
		}
		if len(members) != 1 {
			t.Fatalf("takeover memberships = %d, want exactly one", len(members))
		}
		if err := messages[0].Ack(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for {
			info, err := consumer.Info(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if info.AckFloor.Stream == 1001 && info.NumPending == 0 && info.NumAckPending == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("takeover settlement = floor %d pending %d ack %d", info.AckFloor.Stream, info.NumPending, info.NumAckPending)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})

	t.Run("closure_replay_identity_is_stable", func(t *testing.T) {
		if got := ReplayClosureDedupKey(1001); got != "yts-req:v1seq:1001" {
			t.Fatalf("closure replay key = %q", got)
		}
		if ReplayClosureDedupKey(1001) != ReplayClosureDedupKey(1001) {
			t.Fatal("closure replay key changed across reruns")
		}
	})

	t.Run("ack_floor_overflow_is_rejected", func(t *testing.T) {
		_, err := TakeoverConsumerConfig(testLinkDefinition(t), 0, ^uint64(0))
		if err == nil || errors.Is(err, jetstream.ErrConsumerNotFound) {
			t.Fatalf("overflow error = %v", err)
		}
	})
}
