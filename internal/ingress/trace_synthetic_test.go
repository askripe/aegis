package ingress

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/telemetry"
)

// TestING_10_YouTrackHookConsumers covers the ingress side of ING-10: the
// workflow hook of a YouTrack resolution. The synthetic resolution of the same
// change is published by the ticket process through the runtime
// (internal/modules/ticket.TestRV_19_SyntheticClosureEvent asserts the same
// literal message id and dedup key on aegis.in.youtrack.state, and that the
// stream keeps one message when both arrive).
func TestING_10_YouTrackHookConsumers(t *testing.T) {
	t.Run("Two closure inputs one path", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		// SRE-12 resolved at 2026-11-22T10:00:00.123Z (epoch ms 1795430400123).
		body := []byte(`{"issue":"SRE-12","resolved":true,"changed_at":1795430400123}`)
		for range 2 {
			if w := performRequest(s, "POST", YouTrackPath, body, nil); w.Code != 200 {
				t.Fatalf("workflow hook = %d: %s", w.Code, w.Body.String())
			}
		}
		stored, attempts := b.snapshot()
		if len(stored) != 1 || len(attempts) != 2 {
			t.Fatalf("closure messages = %d attempts = %d", len(stored), len(attempts))
		}
		for _, attempt := range attempts {
			if attempt.Subject != "aegis.in.youtrack.state" || attempt.MsgID != "in:yts:9bdcb46547fb0120d2520626ca970db610bb08ba" {
				t.Fatalf("workflow hook subject/id = %s %s", attempt.Subject, attempt.MsgID)
			}
		}
		envelope := decodeStoredHook(t, stored[0])
		if envelope.DedupKey != "yts:9bdcb46547fb0120d2520626ca970db610bb08ba" || envelope.Source != "youtrack" || envelope.Type != "state" {
			t.Fatalf("workflow envelope = %+v", envelope)
		}
		// Ingress keeps the workflow body bytes as received.
		if string(envelope.Body) != string(body) {
			t.Fatalf("workflow body = %s", envelope.Body)
		}
	})
}

func TestING_13_TraceContextOnHookMessages(t *testing.T) {
	t.Run("Hook without incoming trace", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		if w := performRequest(s, "POST", AlertmanagerPath, []byte(`{}`), nil); w.Code != 200 {
			t.Fatalf("status = %d", w.Code)
		}
		stored, _ := b.snapshot()
		trace := stored[0].Trace
		if !bus.ValidTraceparent(trace.Traceparent) || trace.TraceID() == "" {
			t.Fatalf("new trace = %+v", trace)
		}
		parts := strings.Split(trace.Traceparent, "-")
		if len(parts) != 4 || len(parts[2]) != 16 {
			t.Fatalf("ingress span id missing from %q", trace.Traceparent)
		}
	})

	t.Run("Valid incoming parent and tracestate", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		w := performRequest(s, "POST", AlertmanagerPath, []byte(`{}`), map[string]string{"traceparent": parent, "tracestate": "vendor=value"})
		if w.Code != 200 {
			t.Fatalf("status = %d", w.Code)
		}
		stored, _ := b.snapshot()
		trace := stored[0].Trace
		if trace.TraceID() != "4bf92f3577b34da6a3ce929d0e0e4736" || trace.Traceparent == parent || trace.Tracestate != "vendor=value" {
			t.Fatalf("child context = %+v", trace)
		}
	})

	t.Run("Export-disabled ingress span propagates", func(t *testing.T) {
		runtime, err := telemetry.New(context.Background(), telemetry.Options{Config: telemetry.Config{Exporter: "none", Protocol: "grpc", SampleRatio: 1, ServiceName: "aegis"}, Kind: "ingress", InstanceID: "ingress-test"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = runtime.Shutdown(context.Background()) })
		b := newFakeBus()
		opts := testOptions(noneSources())
		opts.Telemetry = runtime
		s, err := New(b, opts, nil)
		if err != nil {
			t.Fatal(err)
		}
		const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		w := performRequest(s, "POST", AlertmanagerPath, []byte(`{}`), map[string]string{"traceparent": parent, "tracestate": "vendor=value"})
		if w.Code != 200 {
			t.Fatalf("status = %d", w.Code)
		}
		stored, _ := b.snapshot()
		trace := stored[0].Trace
		if trace.TraceID() != "4bf92f3577b34da6a3ce929d0e0e4736" || trace.Traceparent == parent || trace.Tracestate != "vendor=value" {
			t.Fatalf("telemetry child context = %+v", trace)
		}
	})

	t.Run("Retried hook keeps one message", func(t *testing.T) {
		b := newFakeBus()
		a, replicaB := newTestServer(t, b, noneSources()), newTestServer(t, b, noneSources())
		const parentA = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-aaaaaaaaaaaaaaaa-01"
		const parentB = "00-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-bbbbbbbbbbbbbbbb-01"
		first := performRequest(a, "POST", AlertmanagerPath, []byte(`{}`), map[string]string{"traceparent": parentA})
		second := performRequest(replicaB, "POST", AlertmanagerPath, []byte(`{}`), map[string]string{"traceparent": parentB})
		if first.Code != 200 || second.Code != 200 || !strings.Contains(second.Body.String(), `"duplicate":true`) {
			t.Fatalf("responses = %d %d %s", first.Code, second.Code, second.Body.String())
		}
		stored, attempts := b.snapshot()
		if len(stored) != 1 || stored[0].Trace.TraceID() != strings.Repeat("a", 32) || attempts[1].Trace.TraceID() != strings.Repeat("b", 32) {
			t.Fatalf("stored trace = %+v attempts = %+v", stored[0].Trace, attempts)
		}
		if attempts[0].MsgID != attempts[1].MsgID {
			t.Fatal("trace affected message identity")
		}
	})

	t.Run("Malformed incoming traceparent", func(t *testing.T) {
		var logs bytes.Buffer
		b := newFakeBus()
		s, err := New(b, testOptions(noneSources()), slog.New(slog.NewJSONHandler(&logs, nil)))
		if err != nil {
			t.Fatal(err)
		}
		w := performRequest(s, "POST", CommentPath, []byte(`{"issue":"I","comment_id":"C"}`), map[string]string{"traceparent": "garbage"})
		if w.Code != 200 {
			t.Fatalf("status = %d", w.Code)
		}
		stored, _ := b.snapshot()
		if !bus.ValidTraceparent(stored[0].Trace.Traceparent) || stored[0].Trace.Traceparent == "garbage" {
			t.Fatalf("replacement trace = %+v", stored[0].Trace)
		}
		if strings.Contains(logs.String(), "garbage") {
			t.Fatalf("invalid trace value logged: %s", logs.String())
		}
	})
}

func TestMOD_21_SuccessResponse(t *testing.T) {
	t.Run("Accepted notification", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		w := performRequest(s, "POST", AlertmanagerPath, []byte(`{"alerts":[]}`), nil)
		if w.Code != 200 {
			t.Fatalf("status = %d", w.Code)
		}
		answer := exactKeys(t, w.Body.Bytes(), "accepted", "duplicate")
		stored, _ := b.snapshot()
		if answer["accepted"] != stored[0].MsgID || answer["duplicate"] != false {
			t.Fatalf("answer = %v, id %q", answer, stored[0].MsgID)
		}
	})

	t.Run("Successful two-alert request", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		w := performRequest(s, "POST", AlertmanagerPath, []byte(`{"alerts":[{},{}]}`), nil)
		if w.Code != 200 {
			t.Fatalf("status = %d", w.Code)
		}
		exactKeys(t, w.Body.Bytes(), "accepted", "duplicate")
		if strings.Contains(w.Body.String(), "record") || strings.Contains(w.Body.String(), "events") || strings.Contains(w.Body.String(), "sequences") {
			t.Fatalf("asynchronous results leaked into answer: %s", w.Body.String())
		}
	})
}
