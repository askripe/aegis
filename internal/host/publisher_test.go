package host

import (
	"context"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effectrt"
)

func TestRuntimePublisherPreservesIdentityWithoutBusOwnedHeaders(t *testing.T) {
	publisher := newFakePublisher()
	mapper, _ := NewSubjectMapper(NormalMode)
	trace := bus.NewTraceContext(bus.TraceContext{})
	err := runtimePublisher(publisher, mapper).Publish(context.Background(), effectrt.Publication{
		Subject: "aegis.cmd.youtrack.create_issue", MsgID: "cmd:stable", Data: []byte(`{}`),
		Headers: map[string]string{
			"Nats-Msg-Id": "original", "traceparent": trace.Traceparent, "tracestate": "vendor=1", "Aegis-Hook-At": "42",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	publications, _ := publisher.snapshot()
	if len(publications) != 1 {
		t.Fatalf("publications = %+v", publications)
	}
	publication := publications[0].publication
	if publication.MsgID != "cmd:stable" {
		t.Fatalf("message ID = %q, want stable replay identity", publication.MsgID)
	}
	if _, present := publication.Headers["Nats-Msg-Id"]; present {
		t.Fatal("bus-owned Nats-Msg-Id was forwarded as a user header")
	}
	if publication.Headers["Aegis-Hook-At"] != "42" || publication.Trace.Traceparent != trace.Traceparent || publication.Trace.Tracestate != "vendor=1" {
		t.Fatalf("trace/hook metadata was not preserved: %+v", publication)
	}
}
