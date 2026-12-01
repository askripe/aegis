package e2e

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/testnats"
)

type bridgeBackend struct {
	command []byte
	trace   bus.TraceContext
	msgID   string
}

func (b bridgeBackend) LoadCommand(context.Context, string, uint64) (scheduler.LoadedCommand, error) {
	headers := map[string]string{}
	if b.msgID != "" {
		headers["Nats-Msg-Id"] = b.msgID
	}
	return scheduler.LoadedCommand{Subject: "aegis.cmd.youtrack.create_issue", Data: b.command, Headers: headers, Trace: b.trace}, nil
}
func (bridgeBackend) AckWait(context.Context, string, string) (time.Duration, error) {
	return time.Millisecond, nil
}

func TestTask92BridgeCrashLoop(t *testing.T) {
	server := testnats.Start(t)
	conn := openE2EHost(t, server.URL(), 1)
	now := time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC)
	command := effector.Command{
		V: 1, Kind: "command", CmdID: "crash", EffectKey: "effect-crash", Corr: "pid.create.1",
		Target: "youtrack", Op: "create_issue", Caller: effector.Caller{Type: "ticket", PID: "pid", Slot: "create", Gen: 1},
		ReplyTo: "aegis.res.ticket", Args: map[string]any{"project": "OPS"},
		IssuedAt: now.Add(-time.Second), NotAfter: now.Add(time.Hour),
		Retry: effector.Retry{MaxAttempts: 5, Backoff: time.Millisecond, BackoffMax: time.Millisecond},
	}
	encoded, err := effector.EncodeCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	trace := bus.NewTraceContext(bus.TraceContext{})
	backend := bridgeBackend{command: encoded, trace: trace, msgID: "cmd:crash"}
	effects := newMemoryStore()
	if _, err := effects.Create(context.Background(), "sent.crash", []byte(`{"target":"youtrack"}`)); err != nil {
		t.Fatal(err)
	}
	bridge, err := scheduler.NewBridge(scheduler.BridgeConfig{
		Effects: effects, Publisher: conn.BusV2(), Backend: &backend, Stream: "AEGIS",
		Logger: nil, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	advisory := scheduler.Advisory{Stream: "AEGIS", Consumer: "eff-youtrack-create_issue", StreamSeq: 1, Deliveries: 20}
	// Crash after PubAck but before bridge.C.1. The retry uses the same b1 ID;
	// JetStream deduplication retains one hand-back message.
	effects.createErr["bridge.crash.1"] = errTestInjected
	if err := bridge.Handle(context.Background(), advisory); err == nil {
		t.Fatal("crash-before-marker was not surfaced")
	}
	first := streamLast(t, server)
	if first.subject != "aegis.cmd.youtrack.create_issue" || !strings.Contains(first.headers, "Nats-Msg-Id: cmd:crash:b1") {
		t.Fatalf("first hand-back = %+v", first)
	}
	if !strings.Contains(first.headers, trace.Traceparent) {
		t.Fatalf("hand-back lost original trace: %q", first.headers)
	}
	if err := bridge.Handle(context.Background(), advisory); err != nil {
		t.Fatal(err)
	}
	if got := streamLast(t, server).sequence; got != first.sequence {
		t.Fatalf("duplicate b1 created stream sequence %d after %d", got, first.sequence)
	}
	if _, err := effects.Get(context.Background(), "bridge.crash.1"); err != nil {
		t.Fatal(err)
	}
	backend.msgID = "cmd:crash:b1"
	if err := bridge.Handle(context.Background(), advisory); err != nil {
		t.Fatal(err)
	}
	second := streamLast(t, server)
	if second.subject != "aegis.cmd.youtrack.create_issue" || !strings.Contains(second.headers, "Nats-Msg-Id: cmd:crash:b2") {
		t.Fatalf("second hand-back = %+v", second)
	}
	if _, err := effects.Get(context.Background(), "bridge.crash.2"); err != nil {
		t.Fatal(err)
	}
	backend.msgID = "cmd:crash:b2"
	if err := bridge.Handle(context.Background(), advisory); err != nil {
		t.Fatal(err)
	}
	entry, err := effects.Get(context.Background(), "done.crash")
	if err != nil {
		t.Fatal(err)
	}
	var result scheduler.Result
	if err := json.Unmarshal(entry.Value, &result); err != nil {
		t.Fatal(err)
	}
	if result.Status != "exhausted" || result.Error == nil || result.Error.Code != "write_sent" {
		t.Fatalf("bridge result = %+v", result)
	}
	last := streamLast(t, server)
	if last.subject != "aegis.dlq.youtrack.create_issue" || !strings.Contains(last.headers, "Nats-Msg-Id: dlq:crash") {
		t.Fatalf("dead letter = %+v", last)
	}
}

type streamMessage struct {
	sequence uint64
	subject  string
	data     []byte
	headers  string
}

func streamLast(t *testing.T, server *testnats.Server) streamMessage {
	t.Helper()
	var info testnats.StreamInfo
	if err := server.JS("STREAM.INFO.AEGIS", nil, &info); err != nil {
		t.Fatal(err)
	}
	var response struct {
		Message struct {
			Subject string `json:"subject"`
			Data    string `json:"data"`
			Headers string `json:"hdrs"`
		} `json:"message"`
	}
	if err := server.JS("STREAM.MSG.GET.AEGIS", map[string]any{"seq": info.State.LastSeq}, &response); err != nil {
		t.Fatal(err)
	}
	data, err := base64.StdEncoding.DecodeString(response.Message.Data)
	if err != nil {
		t.Fatal(err)
	}
	headers, err := base64.StdEncoding.DecodeString(response.Message.Headers)
	if err != nil {
		t.Fatal(err)
	}
	return streamMessage{sequence: info.State.LastSeq, subject: response.Message.Subject, data: data, headers: string(headers)}
}
