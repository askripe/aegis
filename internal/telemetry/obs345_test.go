package telemetry

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/trace"
)

func TestOBS3OneTracePerHookPath(t *testing.T) {
	exporter := &testExporter{}
	ingress, err := NewWithExporter(context.Background(), testOptions("ingress", nil), exporter)
	if err != nil {
		t.Fatal(err)
	}
	host, err := NewWithExporter(context.Background(), testOptions("host", nil), exporter)
	if err != nil {
		t.Fatal(err)
	}
	effector, err := NewWithExporter(context.Background(), testOptions("effector", nil), exporter)
	if err != nil {
		t.Fatal(err)
	}

	ingressCtx, ingressSpan := ingress.StartSpan(context.Background(), IngressReceive())
	ingressCtx = WithHookAccepted(ingressCtx, time.UnixMilli(1_800_000_000_123))
	hookMetadata := Capture(ingressCtx)
	stageCtx, stageSpan := host.StartSpan(Restore(context.Background(), hookMetadata), StageIngest())
	stageMetadata := Capture(stageCtx)
	hookTrace := ingressSpan.SpanContext().TraceID()
	for i := 0; i < 2; i++ {
		linkCtx, linkSpan := host.StartSpan(Restore(context.Background(), stageMetadata), Transition("link", "start"))
		ticketCtx, ticketSpan := host.StartSpan(linkCtx, Transition("ticket", "start"))
		commandMetadata := Capture(ticketCtx)
		effectorCtx, effectorSpan := effector.StartSpan(Restore(context.Background(), commandMetadata), EffectorExecute("youtrack", "create_issue"))
		resultMetadata := Capture(effectorCtx)
		_, resultSpan := host.StartSpan(Restore(context.Background(), resultMetadata), Transition("ticket", "result"))
		for _, span := range []trace.Span{linkSpan, ticketSpan, effectorSpan, resultSpan} {
			span.End()
		}
	}
	stageSpan.End()
	ingressSpan.End()

	_, cronSpan := host.StartSpan(context.Background(), Transition("ticket", "timer"))
	cronTrace := cronSpan.SpanContext().TraceID()
	if cronTrace == hookTrace || cronSpan.SpanContext().IsValid() == false {
		t.Fatalf("cron did not start an independent root: %s", cronTrace)
	}
	cronSpan.End()
	for _, telemetry := range []*Telemetry{ingress, host, effector} {
		flushTelemetry(t, telemetry)
	}
	for _, telemetry := range []*Telemetry{ingress, host, effector} {
		shutdownTelemetry(t, telemetry)
	}
	spans, _ := exporter.snapshot()
	if len(spans) != 11 { // ingress, stage, two four-hop branches, and cron
		t.Fatalf("recorded spans = %d, want 11", len(spans))
	}
	var ingressRecorded, stageRecorded, cronRecorded int
	for _, span := range spans {
		if span.SpanContext().TraceID() == hookTrace {
			if !span.Parent().IsValid() {
				ingressRecorded++
				if span.Name() != "ingress.receive" {
					t.Errorf("unexpected second hook root %q", span.Name())
				}
			}
			switch span.Name() {
			case "stage.ingest":
				stageRecorded++
				if span.Parent().SpanID() != ingressSpan.SpanContext().SpanID() {
					t.Errorf("stage is not ingress child")
				}
			case "proc.transition link", "proc.transition ticket", "effector.execute youtrack.create_issue":
				if !span.Parent().IsValid() {
					t.Errorf("%s lost its parent", span.Name())
				}
			}
		} else {
			cronRecorded++
			if span.SpanContext().TraceID() != cronTrace || span.Parent().IsValid() {
				t.Errorf("unexpected non-hook span %s with parent %v", span.Name(), span.Parent())
			}
		}
	}
	if ingressRecorded != 1 || stageRecorded != 1 || cronRecorded != 1 {
		t.Fatalf("root counts: ingress %d, stage %d, cron %d", ingressRecorded, stageRecorded, cronRecorded)
	}
}

func TestOBS4W3CTraceContextInNATSHeaders(t *testing.T) {
	exporter := &testExporter{}
	opts := testOptions("effector", nil)
	opts.Config.Exporter = "none"
	telemetry, err := NewWithExporter(context.Background(), opts, exporter)
	if err != nil {
		t.Fatal(err)
	}
	ctx, publishSpan := telemetry.StartSpan(context.Background(), BusPublish("aegis.shadow.cmd.youtrack.comment", "cmd:c1"))
	headers := nats.Header{}
	headers.Set("Nats-Msg-Id", "cmd:c1")
	payload := []byte(`{"v":1,"kind":"command"}`)
	originalPayload := append([]byte(nil), payload...)
	telemetry.Inject(ctx, headers)
	originalTraceparent := headers.Get(TraceparentHeader)
	if originalTraceparent == "" || headers.Get("Nats-Msg-Id") != "cmd:c1" || string(payload) != string(originalPayload) {
		t.Fatalf("trace injection changed message identity: headers %+v, payload %q", headers, payload)
	}

	firstCtx := telemetry.Extract(context.Background(), headers)
	_, firstSpan := telemetry.StartSpan(firstCtx, EffectorExecute("youtrack", "comment"))
	secondCtx := telemetry.Extract(context.Background(), headers) // NAK redelivery reuses stored headers
	_, secondSpan := telemetry.StartSpan(secondCtx, EffectorExecute("youtrack", "comment"))
	if firstSpan.SpanContext().TraceID() != publishSpan.SpanContext().TraceID() || secondSpan.SpanContext().TraceID() != publishSpan.SpanContext().TraceID() {
		t.Fatalf("redelivery changed trace: publish %s, first %s, second %s", publishSpan.SpanContext().TraceID(), firstSpan.SpanContext().TraceID(), secondSpan.SpanContext().TraceID())
	}
	if headers.Get(TraceparentHeader) != originalTraceparent {
		t.Fatalf("stored redelivery headers changed: %q", headers.Get(TraceparentHeader))
	}

	for _, tc := range []struct {
		name        string
		traceparent string
	}{
		{"missing", ""},
		{"malformed", "00-not-a-valid-traceparent"},
		{"wrong version", "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{"zero trace", "00-00000000000000000000000000000000-00f067aa0ba902b7-01"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			incoming := nats.Header{}
			if tc.traceparent != "" {
				incoming.Set(TraceparentHeader, tc.traceparent)
			}
			processed := 0
			ctx := telemetry.Extract(context.Background(), incoming)
			_, span := telemetry.StartSpan(ctx, Transition("ticket", "signal"))
			processed++
			if processed != 1 || !span.SpanContext().IsValid() || span.SpanContext().TraceID() == publishSpan.SpanContext().TraceID() {
				t.Fatalf("legacy message did not start a new root: %+v", span.SpanContext())
			}
			span.End()
		})
	}

	t.Run("malformed context does not retain a stale parent", func(t *testing.T) {
		staleCtx, staleSpan := telemetry.StartSpan(context.Background(), Transition("ticket", "start"))
		defer staleSpan.End()
		incoming := nats.Header{}
		incoming.Set(TraceparentHeader, "not-a-traceparent")
		for _, restore := range []struct {
			name string
			call func(context.Context) context.Context
		}{
			{"header extraction", func(ctx context.Context) context.Context { return telemetry.Extract(ctx, incoming) }},
			{"deferred restore", func(ctx context.Context) context.Context {
				return Restore(ctx, Metadata{Traceparent: "not-a-traceparent"})
			}},
		} {
			t.Run(restore.name, func(t *testing.T) {
				_, span := telemetry.StartSpan(restore.call(staleCtx), Transition("ticket", "signal"))
				defer span.End()
				if !span.SpanContext().IsValid() || span.SpanContext().TraceID() == staleSpan.SpanContext().TraceID() {
					t.Fatalf("malformed input retained stale trace %s", staleSpan.SpanContext().TraceID())
				}
			})
		}
	})
}

func TestOBS5TraceContextSurvivesDeferredPublication(t *testing.T) {
	exporter := &testExporter{}
	opts := testOptions("host", nil)
	opts.Config.Exporter = "none"
	original, err := NewWithExporter(context.Background(), opts, exporter)
	if err != nil {
		t.Fatal(err)
	}
	incoming := http.Header{}
	incoming.Set(TraceparentHeader, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	incoming.Set(TracestateHeader, "vendor=deferred")
	ctx := original.Extract(context.Background(), incoming)
	ctx, transition := original.StartSpan(ctx, Transition("ticket", "signal"))
	ctx = WithHookAccepted(ctx, time.UnixMilli(1_800_000_000_123))
	metadata := Capture(ctx)
	encoded, err := json.Marshal(metadata)
	if err != nil {
		t.Fatal(err)
	}
	var stored Metadata
	if err := json.Unmarshal(encoded, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Traceparent == "" || stored.Tracestate != "vendor=deferred" || stored.HookAtMS != 1_800_000_000_123 {
		t.Fatalf("stored metadata = %+v", stored)
	}
	headers := stored.Headers()
	if headers[HookAtHeader] != "1800000000123" || headers[TracestateHeader] != "vendor=deferred" {
		t.Fatalf("deferred headers = %+v", headers)
	}

	restarted, err := NewWithExporter(context.Background(), opts, exporter)
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range []SpanSpec{BusPublish("aegis.timer.ticket", "timer:t1"), Transition("ticket", "timer"), BusPublish("aegis.res.ticket", "res:c1")} {
		restored := Restore(context.Background(), stored)
		restored, span := restarted.StartSpan(restored, spec)
		if span.SpanContext().TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
			t.Errorf("%s lost original trace: %s", spec.Name, span.SpanContext().TraceID())
		}
		if accepted, ok := HookAccepted(restored); !ok || accepted != stored.HookAtMS {
			t.Errorf("%s lost hook time: %d, %v", spec.Name, accepted, ok)
		}
		carrier := nats.Header{}
		restarted.Inject(restored, carrier)
		if carrier.Get(TracestateHeader) != "vendor=deferred" {
			t.Errorf("%s lost tracestate: %q", spec.Name, carrier.Get(TracestateHeader))
		}
		span.End()
	}
	transition.End()

	t.Run("invalid deferred headers are nonfatal", func(t *testing.T) {
		header := nats.Header{}
		header.Set(TraceparentHeader, "invalid-secret-free-value")
		header.Set(HookAtHeader, "not-a-number")
		metadata := MetadataFromHeaders(header)
		if metadata.HookAtMS != 0 {
			t.Fatalf("invalid hook time was accepted: %+v", metadata)
		}
		_, span := restarted.StartSpan(Restore(context.Background(), metadata), Transition("ticket", "timer"))
		if !span.SpanContext().IsValid() {
			t.Fatal("invalid deferred traceparent did not produce a new valid root")
		}
		span.End()
	})
}
