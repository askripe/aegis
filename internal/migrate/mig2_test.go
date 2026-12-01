package migrate

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestMIG2_InventoryBeforeCutover(t *testing.T) {
	t.Run("index_without_link_and_complete_read_only_baseline", func(t *testing.T) {
		ctx := context.Background()
		server := testnats.Start(t)
		conn, err := natsx.OpenRole(ctx, natsx.Config{
			URL: server.URL(), User: testnats.User, Password: testnats.Password,
			Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records", Replicas: 1,
		}, natsx.RoleHost)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		data := conn.Data()
		proc, err := conn.Store(store.KindProc)
		if err != nil {
			t.Fatal(err)
		}
		for key, value := range map[string]string{
			"link.a":           `{"state":"open","episode":"1"}`,
			"link.b":           `{"state":"open","ticket":"DEMO-OK","episode":"2"}`,
			"link.c":           `{"state":"closed","ticket":"DEMO-MISSING","episode":"3"}`,
			"link.d":           `{"state":"open","ticket":"DEMO-OTHER","episode":"4"}`,
			"link.e":           `{"state":"open","ticket":"DEMO-MULTI","episode":"5"}`,
			"link.f":           `{"state":"closed","ticket":"DEMO-MULTI","episode":"6"}`,
			"ticket.DEMO-OK":    `{"link":"link.b"}`,
			"ticket.DEMO-WRONG": `{"link":"link.d"}`,
			"ticket.DEMO-9":     `{"link":"link.absent"}`,
			"ticket.DEMO-MULTI": `{"link":"link.e","links":["link.e","link.f"]}`,
			"member.a.1.R.0":   `{"link":"link.a","episode":"1","record":"R","alert":0}`,
		} {
			if _, err := data.Create(ctx, key, []byte(value)); err != nil {
				t.Fatalf("seed %s: %v", key, err)
			}
		}
		deadline := time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC)
		// STR-7: the ticket type keeps its record at tkr.<H>.<E> in the data
		// bucket; a type without a record location (command) keeps it at
		// proc.<type>.<pid> in aegis_proc. Both armed slots are abandoned work
		// the rollback inventory reports (MIG-8, E-59 / F-999 option (b)).
		const ticketRecord = "tkr.H1.4868"
		armed, err := json.Marshal(effectrt.Record{
			Type: "ticket", PID: "p1", State: "creating", Data: map[string]any{},
			StartAt: time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC),
			Slots: map[string]*effectrt.Slot{
				"create": {Status: "armed", Target: "youtrack.create_issue", CmdID: "cmd-1", Deadline: deadline},
				"poll":   {Status: "idle"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := data.Create(ctx, ticketRecord, armed); err != nil {
			t.Fatal(err)
		}
		armedCommand, err := json.Marshal(effectrt.Record{
			Type: "command", PID: "p2", State: "reading", Data: map[string]any{},
			StartAt: time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC),
			Slots: map[string]*effectrt.Slot{
				"read": {Status: "armed", Target: "youtrack.get_issue", CmdID: "cmd-2", Deadline: deadline},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := proc.Create(ctx, "proc.command.p2", armedCommand); err != nil {
			t.Fatal(err)
		}

		nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
		if err != nil {
			t.Fatal(err)
		}
		defer nc.Close()
		js, err := jetstream.New(nc)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range []struct{ name, subject string }{
			{"linking", "aegis.alert"}, {"ticket", "aegis.link"}, {"closure", "aegis.youtrack"},
		} {
			if _, err := js.CreateConsumer(ctx, "AEGIS", jetstream.ConsumerConfig{
				Durable: spec.name, FilterSubject: spec.subject, AckPolicy: jetstream.AckExplicitPolicy,
				DeliverPolicy: jetstream.DeliverAllPolicy,
			}); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < 3; i++ {
			if _, err := js.Publish(ctx, "aegis.alert", []byte(`{"seq":1}`)); err != nil {
				t.Fatal(err)
			}
		}
		consumer, err := js.Consumer(ctx, "AEGIS", "linking")
		if err != nil {
			t.Fatal(err)
		}
		batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for message := range batch.Messages() {
			if err := message.Ack(); err != nil {
				t.Fatal(err)
			}
		}
		if err := batch.Error(); err != nil {
			t.Fatal(err)
		}
		inFlight, err := consumer.Fetch(1, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for message := range inFlight.Messages() {
			metadata, err := message.Metadata()
			if err != nil {
				t.Fatal(err)
			}
			if metadata.Sequence.Stream != 2 {
				t.Fatalf("unacknowledged sequence = %d, want two", metadata.Sequence.Stream)
			}
			// Deliberately leave this delivery unacknowledged so inventory must
			// distinguish NumAckPending from the messages still NumPending.
		}
		if err := inFlight.Error(); err != nil {
			t.Fatal(err)
		}

		beforeData := snapshotStore(t, ctx, data)
		beforeProc := snapshotStore(t, ctx, proc)
		stream, err := js.Stream(ctx, "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		streamInfo, err := stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		beforeConfig := streamInfo.Config
		beforeConsumer, err := consumer.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		report, err := Inventory(ctx, InventoryOptions{
			Data: data, Proc: proc, Consumers: js, Stream: "AEGIS", V1Consumers: []string{"closure", "linking", "ticket"},
		})
		if err != nil {
			t.Fatalf("non-empty inconsistencies blocked inventory: %v", err)
		}
		if !reflect.DeepEqual(report.LinksByState, map[string]int{"open": 4, "closed": 2}) {
			t.Fatalf("links by state = %+v", report.LinksByState)
		}
		if !slices.Equal(report.IndexWithoutLink, []string{"DEMO-9"}) {
			t.Fatalf("index_without_link = %v", report.IndexWithoutLink)
		}
		if !slices.Equal(report.TicketedWithoutIndex, []string{"link.c", "link.d"}) || !slices.Equal(report.OpenWithoutTicket, []string{"link.a"}) {
			t.Fatalf("missing index/open ticket lists = %v/%v", report.TicketedWithoutIndex, report.OpenWithoutTicket)
		}
		if len(report.IndexTicketMismatch) != 1 || report.IndexTicketMismatch[0] != (IndexMismatch{Issue: "DEMO-WRONG", Link: "link.d", Ticket: "DEMO-OTHER"}) {
			t.Fatalf("index mismatches = %+v", report.IndexTicketMismatch)
		}
		if len(report.MultiLinkIndexes) != 1 || report.MultiLinkIndexes[0].Issue != "DEMO-MULTI" || !slices.Equal(report.MultiLinkIndexes[0].Links, []string{"link.e", "link.f"}) {
			t.Fatalf("multi-link indexes = %+v", report.MultiLinkIndexes)
		}
		wantArmed := []ArmedSlot{
			{Record: "proc.command.p2", Type: "command", PID: "p2", Slot: "read", Target: "youtrack.get_issue", CmdID: "cmd-2", Deadline: deadline},
			{Record: ticketRecord, Type: "ticket", PID: "p1", Slot: "create", Target: "youtrack.create_issue", CmdID: "cmd-1", Deadline: deadline},
		}
		if len(report.ArmedSlots) != len(wantArmed) {
			t.Fatalf("armed slots = %+v, want %+v", report.ArmedSlots, wantArmed)
		}
		for index, want := range wantArmed {
			got := report.ArmedSlots[index]
			if got.Record != want.Record || got.Type != want.Type || got.PID != want.PID || got.Slot != want.Slot ||
				got.Target != want.Target || got.CmdID != want.CmdID || !got.Deadline.Equal(want.Deadline) {
				t.Fatalf("armed slot %d = %+v, want %+v", index, got, want)
			}
		}
		if len(report.Consumers) != 3 {
			t.Fatalf("consumer report = %+v", report.Consumers)
		}
		if got := report.Consumers[1]; got.Name != "linking" || got.AckFloor != 1 || got.Pending != 1 || got.AckPending != 1 {
			t.Fatalf("linking floor/pending = %+v, want 1/1/1", got)
		}
		if !reflect.DeepEqual(beforeData, snapshotStore(t, ctx, data)) || !reflect.DeepEqual(beforeProc, snapshotStore(t, ctx, proc)) {
			t.Fatal("inventory changed a KV value or revision")
		}
		streamInfo, err = stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(beforeConfig, streamInfo.Config) {
			t.Fatal("inventory changed stream settings")
		}
		afterConsumer, err := consumer.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		beforeConsumerState, afterConsumerState := *beforeConsumer, *afterConsumer
		beforeConsumerState.TimeStamp, afterConsumerState.TimeStamp = time.Time{}, time.Time{}
		if !reflect.DeepEqual(beforeConsumerState, afterConsumerState) {
			t.Fatalf("inventory changed consumer delivery state:\nbefore %+v\nafter %+v", beforeConsumerState, afterConsumerState)
		}

		var stdout bytes.Buffer
		if err := WriteInventory(ctx, &stdout, InventoryOptions{Data: data, Proc: proc}); err != nil {
			t.Fatal(err)
		}
		var decoded InventoryReport
		if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &decoded); err != nil {
			t.Fatalf("stdout is not one clean JSON report: %v\n%s", err, stdout.String())
		}
		if !slices.Equal(decoded.IndexWithoutLink, []string{"DEMO-9"}) || !bytes.HasSuffix(stdout.Bytes(), []byte("\n")) {
			t.Fatalf("stdout report lost baseline: %s", stdout.String())
		}
	})

	t.Run("missing_v1_consumers_remain_absent_after_cleanup", func(t *testing.T) {
		data := newTestStore()
		data.seed("link.a", `{"state":"open","episode":"1"}`)
		report, err := Inventory(context.Background(), InventoryOptions{Data: data})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Consumers) != 0 {
			t.Fatalf("invented v1 consumers: %+v", report.Consumers)
		}
	})
}

func snapshotStore(t *testing.T, ctx context.Context, s store.Store) map[string]store.Entry {
	t.Helper()
	entries, err := store.List(ctx, s, "")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]store.Entry{}
	for _, entry := range entries {
		out[entry.Key] = entry
	}
	return out
}
