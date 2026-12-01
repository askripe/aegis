package effectrt

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// TestSyntheticHookReceivedAtStamp covers the runtime normalization of the
// received_at member (ING-3): a synthetic hook envelope published through the
// pending path carries the RFC 3339 UTC form with milliseconds, whatever
// CEL-supplied form the transition produced.
func TestSyntheticHookReceivedAtStamp(t *testing.T) {
	t.Run("engine stamps the pending publication", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"done","result":{},"publish":[{"subject":"aegis.in.youtrack.state","data":{"v":1,"kind":"hook","source":"youtrack","type":"state","dedup_key":"yts:1","received_at":"2026-11-22T10:00:00Z","ingress":"","principal":"aegis","body":{"issue":"OPS-12"}},"msg_id":"in:yts:1"}]}'`),
			"targets:", "publishes: [aegis.in.youtrack.state]\ntargets:", 1)
		r := newRig(t, text)
		r.clock.Set(time.Date(2026, 11, 22, 12, 34, 56, 123456789, time.UTC))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m2", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		publications := r.publisher.bySubject("aegis.in.youtrack.state")
		if len(publications) != 1 {
			t.Fatalf("synthetic publications = %d", len(publications))
		}
		var envelope map[string]any
		if err := json.Unmarshal(publications[0].Data, &envelope); err != nil {
			t.Fatal(err)
		}
		// CEL string(timestamp) of 10:00:00Z trims the fraction; the runtime
		// rewrites it to the publication time in the ingress form.
		if envelope["received_at"] != "2026-11-22T12:34:56.123Z" {
			t.Fatalf("received_at = %#v", envelope["received_at"])
		}
	})

	t.Run("trailing zeros keep three milliseconds", func(t *testing.T) {
		raw := []byte(`{"v":1,"kind":"hook","source":"youtrack","received_at":"2026-11-22T12:34:56.12Z","body":{"issue":"OPS-12"}}`)
		out, err := stampHookReceivedAt("aegis.in.youtrack.state", raw, time.Date(2026, 11, 22, 12, 34, 56, 120000000, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		var envelope map[string]any
		if err := json.Unmarshal(out, &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope["received_at"] != "2026-11-22T12:34:56.120Z" {
			t.Fatalf("received_at = %#v", envelope["received_at"])
		}
	})

	t.Run("stamp is independent of the instance id", func(t *testing.T) {
		raw := []byte(`{"kind":"hook","received_at":"x","ingress":"kept"}`)
		out, err := stampSyntheticHook("aegis.in.youtrack.state", raw, "", time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		var envelope map[string]any
		if err := json.Unmarshal(out, &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope["received_at"] != "2026-11-22T10:00:00.000Z" || envelope["ingress"] != "kept" {
			t.Fatalf("stamped = %#v", envelope)
		}
	})

	t.Run("non-hook payloads pass through unchanged", func(t *testing.T) {
		for _, tc := range []struct {
			subject string
			data    string
		}{
			{"aegis.in.youtrack.state", `{"kind":"command","received_at":"x"}`},
			{"aegis.in.youtrack.state", `not json`},
			{"aegis.sig.link", `{"kind":"hook","received_at":"x"}`},
		} {
			out, err := stampHookReceivedAt(tc.subject, []byte(tc.data), time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC))
			if err != nil {
				t.Fatal(err)
			}
			if string(out) != tc.data {
				t.Fatalf("stampSyntheticHook(%s) = %s, want unchanged", tc.subject, out)
			}
		}
	})

	t.Run("ingress member still stamped together with received_at", func(t *testing.T) {
		raw := []byte(`{"kind":"hook","received_at":"2026-11-22T10:00:00Z","ingress":"reconcile"}`)
		out, err := stampSyntheticHook("aegis.in.youtrack.state", raw, "host-7", time.Date(2026, 11, 22, 10, 0, 1, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		var envelope map[string]any
		if err := json.Unmarshal(out, &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope["ingress"] != "host-7" || envelope["received_at"] != "2026-11-22T10:00:01.000Z" {
			t.Fatalf("stamped = %#v", envelope)
		}
	})
}
