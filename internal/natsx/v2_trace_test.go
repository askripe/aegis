package natsx

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestIF25TraceContextHeadersOnEveryBusMessage(t *testing.T) {
	t.Run("command_and_result_continue_caller_trace", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		type outcome struct {
			trace bus.TraceContext
			seq   uint64
			err   error
		}
		commandOutcome := make(chan outcome, 1)
		resultOutcome := make(chan outcome, 1)
		linkSpec := bus.ConsumerSpec{Name: "proc-ticket-trace", Subject: "aegis.link"}
		consume(t, c, linkSpec, func(ctx context.Context, m bus.Message) error {
			trace := bus.TraceFromContext(ctx)
			result, err := c.BusV2().PublishMessage(ctx, bus.Publication{Subject: "aegis.cmd.youtrack.create_issue", MsgID: "trace:command", Data: []byte("command")})
			commandOutcome <- outcome{trace: trace, seq: result.Sequence, err: err}
			return err
		})
		commandSpec := bus.ConsumerSpec{Name: "eff-youtrack-trace", Subject: "aegis.cmd.youtrack.create_issue"}
		consume(t, c, commandSpec, func(ctx context.Context, m bus.Message) error {
			trace := bus.TraceFromContext(ctx)
			result, err := c.BusV2().PublishMessage(ctx, bus.Publication{Subject: "aegis.res.ticket", MsgID: "trace:result", Data: []byte("result")})
			resultOutcome <- outcome{trace: trace, seq: result.Sequence, err: err}
			return err
		})
		parent := validTestTrace(3)
		initial := publishV2(t, c, bus.Publication{Subject: "aegis.link", MsgID: "trace:link", Data: []byte("link"), Trace: parent})
		var command, result outcome
		select {
		case command = <-commandOutcome:
		case <-time.After(5 * time.Second):
			t.Fatal("link handler did not publish command")
		}
		select {
		case result = <-resultOutcome:
		case <-time.After(5 * time.Second):
			t.Fatal("effector did not publish result")
		}
		if command.err != nil || result.err != nil {
			t.Fatalf("command error %v result error %v", command.err, result.err)
		}
		if command.trace.TraceID() != parent.TraceID() || result.trace.TraceID() != parent.TraceID() {
			t.Fatalf("handling traces = %s, %s; want %s", command.trace.TraceID(), result.trace.TraceID(), parent.TraceID())
		}
		if command.trace.Traceparent == parent.Traceparent || result.trace.Traceparent == command.trace.Traceparent {
			t.Fatal("handling spans were not children with fresh span IDs")
		}
		stream, err := c.js.Stream(context.Background(), "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			seq  uint64
		}{{"link", initial.Sequence}, {"command", command.seq}, {"result", result.seq}} {
			message, err := stream.GetMsg(context.Background(), tc.seq)
			if err != nil {
				t.Fatal(err)
			}
			got := bus.TraceContext{Traceparent: message.Header.Get("traceparent"), Tracestate: message.Header.Get("tracestate")}
			if !bus.ValidTraceparent(got.Traceparent) || got.TraceID() != parent.TraceID() || got.Tracestate != parent.Tracestate {
				t.Errorf("%s trace headers = %+v, want valid trace %s and state", tc.name, got, parent.TraceID())
			}
		}
	})

	t.Run("timer_event_continues_trace_and_legacy_publish_is_traced", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		parent := validTestTrace(22)
		timer := publishV2(t, c, bus.Publication{Subject: "aegis.timer.link", MsgID: "trace:timer", Data: []byte("timer"), Trace: parent})
		legacySeq, err := c.Bus().Publish(context.Background(), "aegis.wait.ticket", "trace:legacy-method", []byte("wait"))
		if err != nil {
			t.Fatal(err)
		}
		stream, err := c.js.Stream(context.Background(), "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			seq     uint64
			traceID string
		}{{timer.Sequence, parent.TraceID()}, {legacySeq, ""}} {
			message, err := stream.GetMsg(context.Background(), tc.seq)
			if err != nil {
				t.Fatal(err)
			}
			got := bus.TraceContext{Traceparent: message.Header.Get("traceparent")}
			if !bus.ValidTraceparent(got.Traceparent) {
				t.Fatalf("message %d has invalid traceparent %q", tc.seq, got.Traceparent)
			}
			if tc.traceID != "" && got.TraceID() != tc.traceID {
				t.Fatalf("timer trace = %s, want %s", got.TraceID(), tc.traceID)
			}
		}
	})

	t.Run("v1_missing_and_invalid_headers_start_new_trace", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			traceparent string
		}{{"missing", ""}, {"malformed", "garbage"}} {
			t.Run(tc.name, func(t *testing.T) {
				c, _, lb := openV2Test(t, RoleHost, nil)
				handled := make(chan bus.TraceContext, 1)
				spec := bus.ConsumerSpec{Name: "proc-legacy-" + tc.name, Subject: "aegis.alert." + tc.name}
				consume(t, c, spec, func(ctx context.Context, m bus.Message) error {
					handled <- bus.TraceFromContext(ctx)
					return nil
				})
				message := nats.NewMsg(spec.Subject)
				message.Data = []byte("v1")
				if tc.traceparent != "" {
					message.Header.Set("traceparent", tc.traceparent)
				}
				if _, err := c.js.PublishMsg(context.Background(), message, jetstream.WithMsgID("legacy:"+tc.name)); err != nil {
					t.Fatal(err)
				}
				select {
				case trace := <-handled:
					if !bus.ValidTraceparent(trace.Traceparent) || trace.TraceID() == "" || trace.Traceparent == tc.traceparent {
						t.Fatalf("legacy handling trace = %+v, want a new valid trace", trace)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("legacy message was not processed")
				}
				if strings.Contains(lb.String(), "garbage") {
					t.Fatalf("malformed trace value was logged:\n%s", lb.String())
				}
			})
		}
	})

	t.Run("duplicate_retains_first_headers_and_trace_not_identity", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		firstTrace := validTestTrace(31)
		secondTrace := validTestTrace(47)
		first := publishV2(t, c, bus.Publication{Subject: "aegis.alert", MsgID: "trace:dedup", Data: []byte("first"), Trace: firstTrace})
		second := publishV2(t, c, bus.Publication{Subject: "aegis.alert", MsgID: "trace:dedup", Data: []byte("second"), Trace: secondTrace})
		if !second.Duplicate || second.Sequence != first.Sequence {
			t.Fatalf("duplicate result = %+v", second)
		}
		stream, err := c.js.Stream(context.Background(), "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		stored, err := stream.GetMsg(context.Background(), first.Sequence)
		if err != nil {
			t.Fatal(err)
		}
		if got := stored.Header.Get("traceparent"); got != firstTrace.Traceparent || got == secondTrace.Traceparent || string(stored.Data) != "first" {
			t.Fatalf("duplicate changed identity or trace: parent %q data %q", got, stored.Data)
		}
		if got := stored.Header.Get(jetstream.MsgIDHeader); got != "trace:dedup" {
			t.Fatalf("message id = %q", got)
		}
	})

	t.Run("reserved_header_override_rejected", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		before := streamInfo(t, c.js, "AEGIS").State.Msgs
		_, err := c.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.alert", MsgID: "header:owned", Headers: map[string]string{"traceparent": "forged"}, Data: []byte("x")})
		if err == nil {
			t.Fatal("bus accepted caller-owned traceparent override")
		}
		if after := streamInfo(t, c.js, "AEGIS").State.Msgs; after != before {
			t.Fatalf("rejected header wrote a message: %d -> %d", before, after)
		}
	})
}
