package migrate

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// The ordered step sequence of the rollout (tasks.md 10-18) is an operator
// procedure, not code; the migrate.Gate model of that order was removed (F-230).
// The code part of MIG-3 is provision, covered by the subtests below.
func TestMIG3_RolloutOrder(t *testing.T) {
	t.Run("provision_sets_no_store_limits", func(t *testing.T) {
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
		stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name: "AEGIS", Subjects: []string{"aegis.>"}, Storage: jetstream.FileStorage,
			MaxAge: 30 * 24 * time.Hour, MaxBytes: 6 << 30, Discard: jetstream.DiscardNew, Duplicates: 10 * time.Minute,
		})
		if err != nil {
			t.Fatal(err)
		}
		beforeInfo, err := stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		before := beforeInfo.Config
		checks := 0
		options := ProvisionOptions{
			Stream: "AEGIS",
			Definitions: effectrt.Catalog{
				"link":    {Name: "link", Start: []effectrt.Trigger{{Subject: "aegis.alert"}}},
				"ticket":  {Name: "ticket", Start: []effectrt.Trigger{{Subject: "aegis.link"}}},
				"closure": {Name: "closure", Start: []effectrt.Trigger{{Subject: "aegis.in.youtrack.state"}}},
			},
			CheckStores: func(context.Context) error { checks++; return nil },
		}
		result, err := Provision(ctx, js, options)
		if err != nil {
			t.Fatal(err)
		}
		if checks != 1 || !slices.Equal(result.Created, []string{"proc-closure", "stage-ingest"}) || !slices.Equal(result.Skipped, []string{"proc-link", "proc-ticket"}) {
			t.Fatalf("provision result/checks = %+v/%d", result, checks)
		}
		for _, name := range []string{"stage-ingest", "proc-closure"} {
			consumer, err := js.Consumer(ctx, "AEGIS", name)
			if err != nil {
				t.Fatal(err)
			}
			info, err := consumer.Info(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if info.Config.DeliverPolicy != jetstream.DeliverNewPolicy || info.Config.OptStartSeq != 0 {
				t.Fatalf("provision created takeover policy for %s: %+v", name, info.Config)
			}
			if name == "stage-ingest" && (info.Config.FilterSubject != "aegis.in.alertmanager.notification" || info.Config.MaxAckPending != 32) {
				t.Fatalf("stage settings = %+v", info.Config)
			}
		}
		for _, name := range []string{"proc-link", "proc-ticket"} {
			if _, err := js.Consumer(ctx, "AEGIS", name); !errors.Is(err, jetstream.ErrConsumerNotFound) {
				t.Fatalf("takeover consumer %s exists before cutover: %v", name, err)
			}
		}
		afterInfo, err := stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(before, afterInfo.Config) || afterInfo.Config.MaxBytes != 6<<30 {
			t.Fatalf("provision mutated stream settings:\nbefore %+v\nafter %+v", before, afterInfo.Config)
		}
		second, err := Provision(ctx, js, options)
		if err != nil {
			t.Fatal(err)
		}
		if len(second.Created) != 0 || !slices.Equal(second.Existing, []string{"proc-closure", "stage-ingest"}) {
			t.Fatalf("idempotent provision = %+v", second)
		}
	})

	t.Run("store_check_failure_creates_no_consumers", func(t *testing.T) {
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
		if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "AEGIS", Subjects: []string{"aegis.>"}, Storage: jetstream.FileStorage}); err != nil {
			t.Fatal(err)
		}
		_, err = Provision(ctx, js, ProvisionOptions{
			Stream: "AEGIS", Definitions: effectrt.Catalog{"closure": {Name: "closure"}},
			CheckStores: func(context.Context) error { return errors.New("incompatible store") },
		})
		if err == nil || !strings.Contains(err.Error(), "incompatible store") {
			t.Fatalf("store check error = %v", err)
		}
		if _, err := js.Consumer(ctx, "AEGIS", StageConsumer); !errors.Is(err, jetstream.ErrConsumerNotFound) {
			t.Fatalf("stage created after failed store check: %v", err)
		}
	})
}
