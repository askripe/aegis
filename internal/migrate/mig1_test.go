package migrate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

func TestMIG1_DataStaysInPlace(t *testing.T) {
	t.Run("link_unchanged_by_migration", func(t *testing.T) {
		ctx := context.Background()
		raw := newTestStore()
		original := []byte(`{"state":"open","ticket":"DEMO-12","episode":"4711"}`)
		revision := raw.seed("link."+testHash("h"), string(original))
		engine, _ := testLinkEngine(t, newTestStore(), raw)

		// A delivery that only reads the hydrated record and ends without a
		// transition: a result for a slot the v1 link never armed is dropped.
		if err := engine.Handle(ctx, effectrt.Delivery{
			Type: "link", Subject: "aegis.res.link",
			Data:  []byte(`{"v":1,"kind":"result","cmd_id":"unknown","corr":"unknown","target":"youtrack","op":"comment","caller":{"type":"link","pid":"` + effectrt.ProcessID("link", testHash("h")) + `","slot":"create","gen":1},"status":"ok","finished_at":"2026-11-24T00:00:00.000Z"}`),
			MsgID: "res-unknown", Seq: 99, NumDelivered: 1,
		}); err != nil {
			t.Fatal(err)
		}
		unchanged := raw.raw(t, "link."+testHash("h"))
		if unchanged.Revision != revision || !bytes.Equal(unchanged.Value, original) {
			t.Fatalf("hydration rewrote migration data: revision %d value %s", unchanged.Revision, unchanged.Value)
		}
		for _, operation := range raw.operationSnapshot() {
			if !strings.HasPrefix(operation, "get:") && !strings.HasPrefix(operation, "list:") {
				t.Fatalf("read-only hydration performed the write operation %q", operation)
			}
		}
	})

	t.Run("v2_repeat_on_a_v1_link", func(t *testing.T) {
		ctx := context.Background()
		raw := newTestStore()
		proc := newTestStore()
		alertname := "h"
		key := "link." + testHash(alertname)
		revision := raw.seed(key, `{"state":"open","ticket":"DEMO-12","episode":"4711"}`)
		data := raw
		engine, _ := testLinkEngine(t, proc, data)

		if err := engine.Handle(ctx, effectrt.Delivery{
			Type: "link", Subject: "aegis.alert", Data: testAlert(alertname, 0),
			MsgID: "alert-1002", Seq: 1002, NumDelivered: 1,
		}); err != nil {
			t.Fatalf("v2 repeat through link engine: %v", err)
		}
		updated := raw.raw(t, key)
		if updated.Revision <= revision {
			t.Fatalf("link revision = %d, want a CAS transition after %d", updated.Revision, revision)
		}
		var value map[string]any
		if err := json.Unmarshal(updated.Value, &value); err != nil {
			t.Fatal(err)
		}
		if value["state"] != "open" || value["ticket"] != "DEMO-12" || value["episode"] != "4711" {
			t.Fatalf("v1 fields were not preserved: %+v", value)
		}
		if len(raw.updateRevisions) == 0 || raw.updateRevisions[0] != revision {
			t.Fatalf("first v2 update revisions = %v, want legacy revision %d", raw.updateRevisions, revision)
		}
		memberKey := "member." + testHash(alertname) + ".4711.record.R.0"
		member, err := raw.Get(ctx, memberKey)
		if err != nil {
			entries, _ := raw.List(ctx, "")
			for _, entry := range entries {
				t.Logf("stored %s: %s", entry.Key, entry.Value)
			}
			t.Fatalf("membership was not created at %s: %v", memberKey, err)
		}
		var membership map[string]any
		if err := json.Unmarshal(member.Value, &membership); err != nil {
			t.Fatal(err)
		}
		if membership["link"] != key || membership["episode"] != "4711" || membership["record"] != "record.R" || membership["alert"].(float64) != 0 {
			t.Fatalf("wrong v1 membership format: %+v", membership)
		}
		requireNotFound(t, ctx, proc, "proc.link."+effectrt.ProcessID("link", testHash(alertname)))
		if _, err := raw.Create(ctx, memberKey, []byte(`{"replacement":true}`)); !errors.Is(err, store.ErrExists) {
			t.Fatalf("create-only membership overwrite = %v, want ErrExists", err)
		}
	})

	t.Run("legacy_first_read_cas_conflict_does_not_replace_newer_value", func(t *testing.T) {
		ctx := context.Background()
		raw := newTestStore()
		raw.seed("link."+testHash("race"), `{"state":"open","ticket":"DEMO-12","episode":"4711"}`)
		data := raw
		engine, _ := testLinkEngine(t, newTestStore(), data)
		raw.beforeUpdate = func(_ string, _ uint64) {
			// Simulate another writer winning after every read but before CAS.
			raw.rev++
			entry := raw.entries["link."+testHash("race")]
			entry.rev = raw.rev
			entry.value = []byte(`{"state":"open","ticket":"DEMO-99","episode":"4711","winner":true}`)
			raw.entries["link."+testHash("race")] = entry
		}
		err := engine.Handle(ctx, effectrt.Delivery{Type: "link", Subject: "aegis.alert", Data: testAlert("race", 0), MsgID: "alert-9", Seq: 9})
		if err == nil {
			t.Fatal("CAS race unexpectedly succeeded")
		}
		var casRetry *effectrt.CASRetryError
		if !errors.As(err, &casRetry) {
			t.Fatalf("CAS race error = %T %v, want CASRetryError", err, err)
		}
		var current map[string]any
		if err := json.Unmarshal(raw.raw(t, "link."+testHash("race")).Value, &current); err != nil {
			t.Fatal(err)
		}
		if current["ticket"] != "DEMO-99" || current["winner"] != true {
			t.Fatalf("stale legacy transition replaced the CAS winner: %+v", current)
		}
	})

	t.Run("ticket_attach_on_a_v1_link_uses_cas_and_v1_index_format", func(t *testing.T) {
		ctx := context.Background()
		raw := newTestStore()
		proc := newTestStore()
		hash := testHash("legacy-attach")
		key := "link." + hash
		revision := raw.seed(key, `{"state":"open","episode":"4711","legacy_note":"preserve"}`)
		engine, publisher := testLinkEngine(t, proc, raw)

		var alert map[string]any
		if err := json.Unmarshal(testAlert("legacy-attach", 0), &alert); err != nil {
			t.Fatal(err)
		}
		attach, err := json.Marshal(map[string]any{
			"signal": "attach", "from": "ticket", "ticket": "DEMO-13", "episode": "4711", "key": hash, "alert": alert,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := engine.Handle(ctx, effectrt.Delivery{
			Type: "link", Subject: "aegis.sig.link", Data: attach, MsgID: "ticket-attach:legacy", Seq: 5000, NumDelivered: 1,
		}); err != nil {
			t.Fatalf("attach through link engine: %v", err)
		}

		updated := raw.raw(t, key)
		var value map[string]any
		if err := json.Unmarshal(updated.Value, &value); err != nil {
			t.Fatal(err)
		}
		if value["state"] != "open" || value["ticket"] != "DEMO-13" || value["episode"] != "4711" || value["legacy_note"] != "preserve" {
			t.Fatalf("attach did not preserve the v1 superset: %+v", value)
		}
		if len(raw.updateRevisions) == 0 || raw.updateRevisions[0] != revision {
			t.Fatalf("attach update revisions = %v, want legacy revision %d", raw.updateRevisions, revision)
		}
		index, err := raw.Get(ctx, "ticket.DEMO-13")
		if err != nil {
			t.Fatal(err)
		}
		var ticket map[string]any
		if err := json.Unmarshal(index.Value, &ticket); err != nil {
			t.Fatal(err)
		}
		links, ok := ticket["links"].([]any)
		if ticket["link"] != key || !ok || len(links) != 1 || links[0] != key {
			t.Fatalf("attach index is not v1-readable: %+v", ticket)
		}
		requireNotFound(t, ctx, proc, "proc.link."+effectrt.ProcessID("link", hash))
		subjects := make(map[string]int)
		for _, publication := range publisher.all() {
			subjects[publication.Subject]++
		}
		if subjects["aegis.ticket"] != 1 || subjects["aegis.sig.ticket"] != 1 {
			t.Fatalf("attach publications = %+v, want one created event and one answer", subjects)
		}
	})
}
