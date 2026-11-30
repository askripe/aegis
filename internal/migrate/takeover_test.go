package migrate

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func shippedDefinition(t *testing.T, name string) *effectrt.Definition {
	t.Helper()
	path := filepath.Join("..", "..", "procedures", "processes", name+".yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	def, err := effectrt.ParseDefinition(raw, path)
	if err != nil {
		t.Fatal(err)
	}
	return def
}

// TestMIG6TakeoverCommand covers aegis migrate takeover (MIG-6 as amended by
// P-44, owner answer E-35, F-321 option (d)): it reads the ack floor F of the
// v1 durables linking and ticket itself, creates proc-link and proc-ticket
// create-only at F + 1, reports the F it used, refuses an existing takeover
// consumer or a missing v1 durable naming it and then creates nothing, and a
// host ensuring the process consumer afterwards keeps its start position.
func TestMIG6TakeoverCommand(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T, withTicket bool) (jetstream.JetStream, effectrt.Catalog) {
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
		if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "AEGIS", Subjects: []string{"aegis.>"}, Storage: jetstream.FileStorage}); err != nil {
			t.Fatal(err)
		}
		for n := 1; n <= 5; n++ {
			if _, err := js.Publish(ctx, "aegis.alert", []byte(`{}`), jetstream.WithMsgID(fmt.Sprintf("alert-%d", n))); err != nil {
				t.Fatal(err)
			}
		}
		for n := 1; n <= 2; n++ {
			if _, err := js.Publish(ctx, "aegis.link", []byte(`{}`), jetstream.WithMsgID(fmt.Sprintf("link-%d", n))); err != nil {
				t.Fatal(err)
			}
		}
		ack := func(name, subject string, count int) {
			consumer, err := js.CreateConsumer(ctx, "AEGIS", jetstream.ConsumerConfig{Durable: name, FilterSubject: subject, AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatal(err)
			}
			batch, err := consumer.Fetch(count, jetstream.FetchMaxWait(2*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			for message := range batch.Messages() {
				if err := message.DoubleAck(ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		ack("linking", "aegis.alert", 3)
		if withTicket {
			ack("ticket", "aegis.link", 1)
		}
		return js, effectrt.Catalog{"link": shippedDefinition(t, "link"), "ticket": shippedDefinition(t, "ticket")}
	}
	t.Run("creates both takeover consumers at the v1 ack floor plus one", func(t *testing.T) {
		js, catalog := setup(t, true)
		result, err := Takeover(ctx, TakeoverOptions{Stream: "AEGIS", Consumers: js, Definitions: catalog})
		if err != nil {
			t.Fatal(err)
		}
		want := map[string][2]uint64{"proc-link": {3, 4}, "proc-ticket": {6, 7}}
		if len(result.Created) != 2 {
			t.Fatalf("report = %+v", result)
		}
		for _, created := range result.Created {
			w, ok := want[created.Consumer]
			if !ok || created.AckFloor != w[0] || created.StartSequence != w[1] {
				t.Fatalf("report entry %+v, want ack floor and start %v", created, w)
			}
			consumer, err := js.Consumer(ctx, "AEGIS", created.Consumer)
			if err != nil {
				t.Fatal(err)
			}
			info, err := consumer.Info(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if info.Config.DeliverPolicy != jetstream.DeliverByStartSequencePolicy || info.Config.OptStartSeq != w[1] {
				t.Fatalf("%s config = %+v", created.Consumer, info.Config)
			}
		}
		link, err := js.Consumer(ctx, "AEGIS", "proc-link")
		if err != nil {
			t.Fatal(err)
		}
		batch, err := link.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for message := range batch.Messages() {
			metadata, err := message.Metadata()
			if err != nil {
				t.Fatal(err)
			}
			if metadata.Sequence.Stream != 4 {
				t.Fatalf("first proc-link delivery is stream sequence %d, want 4", metadata.Sequence.Stream)
			}
		}
		_, err = Takeover(ctx, TakeoverOptions{Stream: "AEGIS", Consumers: js, Definitions: catalog})
		if err == nil || !strings.Contains(err.Error(), "proc-link already exists") {
			t.Fatalf("a second run must fail naming proc-link: %v", err)
		}
		// A host ensuring the shared consumer keeps the takeover position (P-44).
		info, err := link.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		consumer, err := effectrt.EnsureProcessConsumer(ctx, js, "AEGIS", catalog["link"], 0, catalog["link"].DefinitionRev, nil)
		if err != nil {
			t.Fatalf("host ensure over the takeover consumer: %v", err)
		}
		after, err := consumer.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if after.Config.DeliverPolicy != jetstream.DeliverByStartSequencePolicy || after.Config.OptStartSeq != 4 || !after.Created.Equal(info.Created) {
			t.Fatalf("host changed the takeover consumer: %+v", after.Config)
		}
	})
	t.Run("missing v1 durable fails naming it and creates nothing", func(t *testing.T) {
		js, catalog := setup(t, false)
		_, err := Takeover(ctx, TakeoverOptions{Stream: "AEGIS", Consumers: js, Definitions: catalog})
		if err == nil || !strings.Contains(err.Error(), "v1 consumer ticket") {
			t.Fatalf("missing v1 ticket durable must fail naming it: %v", err)
		}
		for _, name := range []string{"proc-link", "proc-ticket"} {
			if _, err := js.Consumer(ctx, "AEGIS", name); !errors.Is(err, jetstream.ErrConsumerNotFound) {
				t.Fatalf("%s exists after a failed takeover: %v", name, err)
			}
		}
	})
}
