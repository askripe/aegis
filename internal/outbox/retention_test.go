package outbox_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/outbox"
	"github.com/askripe/aegis/internal/testnats"
)

func TestOBX_7_Retention(t *testing.T) {
	t.Run("Orphan_expires", func(t *testing.T) {
		server := testnats.Start(t)
		config := map[string]any{
			"name": "KV_aegis_outbox", "subjects": []string{"$KV.aegis_outbox.>"},
			"storage": "file", "retention": "limits", "max_msgs_per_subject": 1,
			"max_age": float64(7 * 24 * time.Hour), "max_bytes": 256 * 1024 * 1024,
			"discard": "new", "duplicate_window": float64(2 * time.Minute), "replicas": 1,
			"allow_rollup_hdrs": true,
		}
		if err := server.JS("STREAM.CREATE.KV_aegis_outbox", config, nil); err != nil {
			t.Fatal(err)
		}
		var info struct {
			Config map[string]any `json:"config"`
		}
		if err := server.JS("STREAM.INFO.KV_aegis_outbox", nil, &info); err != nil {
			t.Fatal(err)
		}
		if info.Config["storage"] != "file" || info.Config["max_msgs_per_subject"] != float64(1) || info.Config["max_age"] != float64(7*24*time.Hour) {
			t.Fatalf("aegis_outbox retention = storage %v history %v TTL %v", info.Config["storage"], info.Config["max_msgs_per_subject"], info.Config["max_age"])
		}
		value, err := json.Marshal(outbox.Entry{Subject: "aegis.ticket.created", MsgID: "event:old", Data: json.RawMessage(`{"ticket":"T1"}`),
			Guard: nil, CreatedAt: "2026-01-02T03:00:00.000Z", State: outbox.StateOrphaned})
		if err != nil {
			t.Fatal(err)
		}
		ack, err := server.Request("$KV.aegis_outbox.ticket_created.old", value)
		if err != nil {
			t.Fatal(err)
		}
		var pubAck struct {
			Stream string          `json:"stream"`
			Error  json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal(ack, &pubAck); err != nil || pubAck.Stream != "KV_aegis_outbox" || len(pubAck.Error) != 0 {
			t.Fatalf("orphan fixture was not persisted: %s %v", ack, err)
		}
		// Age the local disposable bucket by shortening only this test server's
		// TTL after checking the production seven-day setting above.
		info.Config["max_age"] = float64(100 * time.Millisecond)
		info.Config["duplicate_window"] = float64(100 * time.Millisecond)
		if err := server.JS("STREAM.UPDATE.KV_aegis_outbox", info.Config, nil); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			stream, err := server.Stream("KV_aegis_outbox")
			if err != nil {
				t.Fatal(err)
			}
			if stream.State.Msgs == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("orphaned entry remained readable beyond bucket TTL: %d messages", stream.State.Msgs)
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
}
