package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"sort"
	"testing"

	"github.com/askripe/aegis/internal/testnats"
)

// provisionStoreStreams are the streams of every store the host role ensures.
// KV and Object Store buckets are streams, so one snapshot call covers all of
// them.
var provisionStoreStreams = []string{
	"AEGIS",
	"KV_aegis", "KV_aegis_records", "KV_aegis_proc", "KV_aegis_effects",
	"KV_aegis_outbox", "KV_aegis_timers", "KV_aegis_locks", "KV_aegis_registry",
	"KV_aegis_catalog", "OBJ_aegis_blobs",
}

func provisionStreamConfigs(t *testing.T, server *testnats.Server) map[string]string {
	t.Helper()
	out := make(map[string]string, len(provisionStoreStreams))
	for _, name := range provisionStoreStreams {
		var info struct {
			Config json.RawMessage `json:"config"`
		}
		if err := server.JS("STREAM.INFO."+name, nil, &info); err != nil {
			t.Fatalf("stream info %s: %v", name, err)
		}
		compact, err := json.Marshal(info.Config)
		if err != nil {
			t.Fatalf("compact config of %s: %v", name, err)
		}
		out[name] = string(compact)
	}
	return out
}

func provisionConsumerNames(t *testing.T, server *testnats.Server) []string {
	t.Helper()
	var reply struct {
		Consumers []struct {
			Name string `json:"name"`
		} `json:"consumers"`
	}
	if err := server.JS("CONSUMER.LIST.AEGIS", nil, &reply); err != nil {
		t.Fatalf("list consumers: %v", err)
	}
	names := make([]string, 0, len(reply.Consumers))
	for _, consumer := range reply.Consumers {
		names = append(names, consumer.Name)
	}
	sort.Strings(names)
	return names
}

// TestV2ProvisionFromStoresWithoutConsumers pins IF-15 and MIG-3 step 5: on
// the state where every store exists and no consumer does (the fresh
// installation state the platform values leave behind), aegis provision exits
// successfully, creates stage-ingest and proc-<type> through migrate.Provision,
// and changes no stream or bucket setting.
func TestV2ProvisionFromStoresWithoutConsumers(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), writeRoleProcess(t))
	creator, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("create stores: %v", err)
	}
	creator.Close()
	for _, name := range provisionConsumerNames(t, server) {
		if err := server.DeleteConsumer("AEGIS", name); err != nil {
			t.Fatalf("delete consumer %s: %v", name, err)
		}
	}
	if names := provisionConsumerNames(t, server); len(names) != 0 {
		t.Fatalf("fixture still holds consumers %v", names)
	}
	before := provisionStreamConfigs(t, server)

	if err := runV2Provision(context.Background(), cfg, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("provision from every store present and no consumer: %v", err)
	}

	for _, name := range []string{"stage-ingest", "proc-writer"} {
		if !server.ConsumerExists("AEGIS", name) {
			t.Errorf("provision did not create consumer %s", name)
		}
	}
	var stage struct {
		Config struct {
			Durable       string `json:"durable_name"`
			FilterSubject string `json:"filter_subject"`
			AckPolicy     string `json:"ack_policy"`
			MaxAckPending int    `json:"max_ack_pending"`
		} `json:"config"`
	}
	if err := server.JS("CONSUMER.INFO.AEGIS.stage-ingest", nil, &stage); err != nil {
		t.Fatalf("stage consumer info: %v", err)
	}
	if stage.Config.Durable != "stage-ingest" || stage.Config.FilterSubject != "aegis.in.alertmanager.notification" ||
		stage.Config.AckPolicy != "explicit" || stage.Config.MaxAckPending != 32 {
		t.Fatalf("provisioned stage consumer = %+v", stage.Config)
	}

	after := provisionStreamConfigs(t, server)
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("provision changed store configuration:\nbefore=%s\nafter=%s", mustMarshalJSON(t, before), mustMarshalJSON(t, after))
	}
}

func mustMarshalJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}
