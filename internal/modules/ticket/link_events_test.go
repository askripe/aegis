package ticket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

func newLinkRig(t *testing.T, ticket string) *rig {
	t.Helper()
	r := newRig(t, "link", map[string]any{"compact_membership": false})
	data := map[string]any{
		"link": "link." + testHash, "episode": "4868", "opened_seq": 4868,
		"last_seq": 4868, "members": 1,
	}
	if ticket != "" {
		data["ticket"] = ticket
	}
	r.seedRecord(t, "link."+testHash, effectrt.Record{
		Type: "link", PID: effectrt.ProcessID("link", testHash), Key: testHash,
		Status: "running", State: "open", Data: data, StartAt: r.now,
	})
	return r
}

func attachSignal(ticket string) map[string]any {
	return map[string]any{
		"signal": "attach", "from": "ticket", "ticket": ticket,
		"episode": "4868", "key": testHash,
		"alert": map[string]any{
			"record": "R", "alert": 0, "alertname": "CbRtOrderExecLatency",
			"status": "firing", "labels": map[string]any{"alertname": "CbRtOrderExecLatency", "team": "example"},
			"starts_at": "2026-11-22T10:00:00Z", "runbook_url": "https://yt.example/articles/example-latency",
		},
	}
}

func seedIndex(t *testing.T, r *rig, ticket string, value any) {
	t.Helper()
	raw := mustJSON(t, value)
	if _, err := r.data.Create(context.Background(), "ticket."+ticket, raw); err != nil {
		t.Fatal(err)
	}
}

func indexValue(t *testing.T, r *rig, ticket string) map[string]any {
	t.Helper()
	entry, err := r.data.Get(context.Background(), "ticket."+ticket)
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]any
	if err := json.Unmarshal(entry.Value, &value); err != nil {
		t.Fatal(err)
	}
	return value
}

func TestTEV_1_TicketCreatedEvent(t *testing.T) {
	t.Run("Attach emits", func(t *testing.T) {
		r := newLinkRig(t, "")
		r.mustDeliver("aegis.sig.link", attachSignal("OPS-12"), "attach:1")
		pubs := r.publications("aegis.ticket")
		if len(pubs) != 1 || pubs[0].MsgID != "ticket-created:OPS-12" {
			t.Fatalf("created publications = %+v", pubs)
		}
		var event map[string]any
		if err := json.Unmarshal(pubs[0].Data, &event); err != nil {
			t.Fatal(err)
		}
		for key, want := range map[string]any{
			"schema_version": float64(1), "ticket": "OPS-12", "link": "link." + testHash,
			"episode": "4868", "record": "R", "alert": float64(0),
			"alertname": "CbRtOrderExecLatency", "labels_truncated": false,
			"starts_at": "2026-11-22T10:00:00Z", "runbook_url": "https://yt.example/articles/example-latency",
			// TEV-1's labels are the attach alert's labels verbatim, and
			// created_at is the attach commit's event.at (string(event.at) of
			// the delivery that committed the attach).
			"labels":     map[string]any{"alertname": "CbRtOrderExecLatency", "team": "example"},
			"created_at": r.now.Format(time.RFC3339),
		} {
			if !reflect.DeepEqual(event[key], want) {
				t.Fatalf("event[%s] = %#v, want %#v", key, event[key], want)
			}
		}
		if len(event) != 12 {
			t.Fatalf("created event has wrong members: %+v", event)
		}
	})
	t.Run("Oversized label value", func(t *testing.T) {
		r := newLinkRig(t, "")
		signal := attachSignal("OPS-12")
		signal["alert"].(map[string]any)["labels"].(map[string]any)["description"] = strings.Repeat("x", 3*1024)
		r.mustDeliver("aegis.sig.link", signal, "attach:2")
		var event map[string]any
		if err := json.Unmarshal(r.publications("aegis.ticket")[0].Data, &event); err != nil {
			t.Fatal(err)
		}
		if _, exists := event["labels"].(map[string]any)["description"]; exists || event["labels_truncated"] != true {
			t.Fatalf("oversized label was not elided: %+v", event)
		}
	})
	t.Run("Oversized label set is cut to 16 KiB of UTF-8 JSON", func(t *testing.T) {
		r := newLinkRig(t, "")
		signal := attachSignal("OPS-12")
		labels := map[string]any{"alertname": "CbRtOrderExecLatency", "a_owner": "\u043f\u0440\u0438\u043c\u0435\u0440", "team": "example"}
		for i := 0; i < 20; i++ {
			labels[fmt.Sprintf("l%02d", i)] = strings.Repeat("v", 1000)
		}
		signal["alert"].(map[string]any)["labels"] = labels
		r.mustDeliver("aegis.sig.link", signal, "attach:oversized-set")
		pubs := r.publications("aegis.ticket")
		if len(pubs) != 1 || pubs[0].MsgID != "ticket-created:OPS-12" {
			t.Fatalf("created publications = %+v", pubs)
		}
		// 23 labels of about 20 KiB: the largest prefix in ascending key
		// order that fits 16384 bytes is kept, l14 being the last one.
		// The Cyrillic value travels as raw UTF-8, not as \u escapes.
		if size := len(pubs[0].Data); size != 15553 || !utf8.Valid(pubs[0].Data) || !strings.Contains(string(pubs[0].Data), "\"a_owner\":\"\u043f\u0440\u0438\u043c\u0435\u0440\"") {
			t.Fatalf("created event is %d bytes (valid UTF-8 %v): %.80s; want 15553 bytes of valid UTF-8", size, utf8.Valid(pubs[0].Data), pubs[0].Data)
		}
		var event map[string]any
		if err := json.Unmarshal(pubs[0].Data, &event); err != nil {
			t.Fatal(err)
		}
		kept := event["labels"].(map[string]any)
		keys := make([]string, 0, len(kept))
		for key := range kept {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		want := []string{"a_owner", "alertname", "l00", "l01", "l02", "l03", "l04", "l05", "l06", "l07", "l08", "l09", "l10", "l11", "l12", "l13", "l14"}
		if !reflect.DeepEqual(keys, want) || event["labels_truncated"] != true || kept["a_owner"] != "\u043f\u0440\u0438\u043c\u0435\u0440" {
			t.Fatalf("kept labels = %v (a_owner %q), labels_truncated %v; want %v", keys, kept["a_owner"], event["labels_truncated"], want)
		}
	})
}

func TestTEV_2_TicketCreatedPendingItem(t *testing.T) {
	t.Run("Crash after attach commit", func(t *testing.T) {
		r := newLinkRig(t, "")
		r.publishHook = func(p effectrt.Publication) error {
			if p.Subject == "aegis.ticket" {
				return errors.New("crash before flush")
			}
			return nil
		}
		if err := r.deliver("aegis.sig.link", attachSignal("OPS-12"), "attach:crash"); err == nil {
			t.Fatal("publication crash was not surfaced")
		}
		if len(r.record("link."+testHash).Pending) == 0 {
			t.Fatal("created event was not persisted with the attach commit")
		}
		r.publishHook = nil
		r.clearPublications()
		r.engine = r.newEngine()
		r.mustDeliver("aegis.sig.link", attachSignal("OPS-12"), "attach:crash")
		if len(r.publications("aegis.ticket")) != 1 {
			t.Fatal("pending sweep did not publish exactly once")
		}
	})
}

func TestTEV_6_TicketClosedEvent(t *testing.T) {
	t.Run("Close emits", func(t *testing.T) {
		r := newLinkRig(t, "OPS-12")
		r.mustDeliver("aegis.sig.link", map[string]any{
			"signal": "close", "from": "closure", "ticket": "OPS-12",
			"episode": "4868", "key": testHash,
		}, "close:1")
		pubs := r.publications("aegis.ticket.closed")
		if len(pubs) != 1 || pubs[0].MsgID != "ticket-closed:OPS-12:4868" {
			t.Fatalf("closed publications = %+v", pubs)
		}
		var event map[string]any
		if err := json.Unmarshal(pubs[0].Data, &event); err != nil {
			t.Fatal(err)
		}
		// TEV-6's created_at is the close commit's event.at (string(event.at)
		// of the delivery that committed the close), asserted exactly.
		if len(event) != 5 || event["schema_version"] != float64(1) || event["ticket"] != "OPS-12" || event["link"] != "link."+testHash || event["episode"] != "4868" || event["created_at"] != r.now.Format(time.RFC3339) {
			t.Fatalf("closed event = %+v", event)
		}
	})
}

func TestYT_5_TicketIndex(t *testing.T) {
	t.Run("Index exists", func(t *testing.T) {
		r := newLinkRig(t, "OPS-12")
		want := map[string]any{"link": "link." + testHash, "links": []any{"link." + testHash}}
		seedIndex(t, r, "OPS-12", want)
		r.mustDeliver("aegis.sig.link", attachSignal("OPS-12"), "attach:replay")
		if got := indexValue(t, r, "OPS-12"); !reflect.DeepEqual(got, want) {
			t.Fatalf("replay changed the index: %+v", got)
		}
	})
	t.Run("Index already exists on redelivery", func(t *testing.T) {
		r := newLinkRig(t, "")
		want := map[string]any{"link": "link." + testHash, "links": []any{"link." + testHash}}
		seedIndex(t, r, "OPS-12", want)
		r.mustDeliver("aegis.sig.link", attachSignal("OPS-12"), "attach:index")
		if got := indexValue(t, r, "OPS-12"); !reflect.DeepEqual(got, want) {
			t.Fatalf("existing membership was duplicated: %+v", got)
		}
	})
	t.Run("Second link bound by relink", func(t *testing.T) {
		r := newLinkRig(t, "OPS-12")
		seedIndex(t, r, "OPS-40", map[string]any{"link": "link.K", "links": []any{"link.K"}})
		r.mustDeliver("aegis.sig.link", map[string]any{
			"signal": "relink", "from": "command", "ticket": "OPS-12", "to": "OPS-40",
			"episode": "4868", "key": testHash, "by": "ivanov",
		}, "relink:1")
		want := map[string]any{"link": "link.K", "links": []any{"link.K", "link." + testHash}}
		if got := indexValue(t, r, "OPS-40"); !reflect.DeepEqual(got, want) {
			t.Fatalf("relink index = %+v, want %+v", got, want)
		}
	})
}

func TestYT_6_TicketCreationCommitOrder(t *testing.T) {
	t.Run("Link commit fails", func(t *testing.T) {
		r := newLinkRig(t, "")
		r.data.fail = func(op, key string) error {
			if op == "update" && key == "link."+testHash {
				return store.ErrRevision
			}
			return nil
		}
		if err := r.deliver("aegis.sig.link", attachSignal("OPS-12"), "attach:conflict"); !errors.Is(err, effectrt.ErrCASExhausted) {
			t.Fatalf("commit conflict error = %v", err)
		}
		if len(r.publications("aegis.ticket")) != 0 || len(r.record("link."+testHash).Pending) != 0 {
			t.Fatal("losing evaluation emitted TEV-1")
		}
		if _, err := r.data.Get(context.Background(), "ticket.OPS-12"); err == nil {
			t.Fatal("losing evaluation wrote the index")
		}
		if _, exists := r.record("link." + testHash).Data["ticket"]; exists {
			t.Fatal("losing evaluation attached the ticket")
		}
		r.data.fail = nil
		r.mustDeliver("aegis.sig.link", attachSignal("OPS-12"), "attach:conflict")
		if len(r.publications("aegis.ticket")) != 1 {
			t.Fatal("signal was not re-evaluated after the conflict")
		}
	})
	t.Run("Index write fails", func(t *testing.T) {
		// YT-6: the index put is an item of the link attach commit (EFR-8), so
		// "the commit carrying the index put fails" is a failure of that write.
		r := newLinkRig(t, "")
		r.data.fail = func(op, key string) error {
			if op == "update" && key == "link."+testHash {
				return errors.New("link commit failed")
			}
			return nil
		}
		if err := r.deliver("aegis.sig.link", attachSignal("OPS-12"), "attach:index-failure"); err == nil {
			t.Fatal("index-carrying commit unexpectedly succeeded")
		}
		if len(r.publications("aegis.ticket")) != 0 {
			t.Fatal("failed index-carrying commit published TEV-1")
		}
		if _, exists := r.record("link." + testHash).Data["ticket"]; exists {
			t.Fatal("failed index-carrying commit attached the ticket")
		}
		if _, err := r.data.Get(context.Background(), "ticket.OPS-12"); err == nil {
			t.Fatal("failed index-carrying commit wrote the index")
		}
		r.data.fail = nil
		r.mustDeliver("aegis.sig.link", attachSignal("OPS-12"), "attach:index-failure")
		if len(r.publications("aegis.ticket")) != 1 || r.record("link." + testHash).Data["ticket"] != "OPS-12" {
			t.Fatal("redelivery after the failed commit did not attach and publish once")
		}
		if got := indexValue(t, r, "OPS-12"); got["link"] != "link."+testHash {
			t.Fatalf("index after redelivery = %+v", got)
		}
	})
	t.Run("Committed index item is applied before TEV-1", func(t *testing.T) {
		r := newLinkRig(t, "")
		r.data.fail = func(op, key string) error {
			if op == "create" && key == "ticket.OPS-12" {
				return errors.New("index write failed")
			}
			return nil
		}
		if err := r.deliver("aegis.sig.link", attachSignal("OPS-12"), "attach:pending-index"); err == nil {
			t.Fatal("failed index item was acknowledged")
		}
		if len(r.publications("aegis.ticket")) != 0 {
			t.Fatal("TEV-1 was published before the index item applied")
		}
		r.data.fail = nil
		r.engine = r.newEngine()
		r.mustDeliver("aegis.sig.link", attachSignal("OPS-12"), "attach:pending-index")
		if len(r.publications("aegis.ticket")) != 1 {
			t.Fatalf("TEV-1 publications after recovery = %d, want one", len(r.publications("aegis.ticket")))
		}
		if got := indexValue(t, r, "OPS-12"); got["link"] != "link."+testHash {
			t.Fatalf("index after recovery = %+v", got)
		}
	})
}
