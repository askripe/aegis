package dryrun_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectrt"
)

// captureBus records every runtime publication without rewriting subjects, so
// the assertions see the exact production grammar the effect runtime emits.
type captureBus struct {
	publications []effectrt.Publication
}

func (b *captureBus) publish(publication effectrt.Publication) error {
	publication.Data = append([]byte(nil), publication.Data...)
	b.publications = append(b.publications, publication)
	return nil
}

func (b *captureBus) on(subject string) []effectrt.Publication {
	out := []effectrt.Publication{}
	for _, publication := range b.publications {
		if publication.Subject == subject {
			out = append(out, publication)
		}
	}
	return out
}

// runtimeCallDefinition is a minimal caller of youtrack.create_issue whose
// args and opts come from the start event, so one definition serves both
// identity and limit scenarios on the effect runtime path.
const runtimeCallDefinition = `kind: process
name: caller
initial: ready
start:
  - subject: aegis.test.caller
    key: 'type(event.data) == map && has(event.data.key) && type(event.data.key) == string ? event.data.key : ""'
targets: [youtrack.create_issue]
max_slots: 2
states:
  ready: {}
  waiting: {}
  done:
    terminal: true
transitions:
  start: '{"state":"waiting","data":{"summary":event.data.summary},"calls":[{"slot":"create","target":"youtrack.create_issue","args":{"project":"SRE","summary":event.data.summary},"opts":event.data.opts,"timeout":duration("1m")}]}'
  result: '{"state":"done","data":{},"result":{"outcome": result.status == "ok" ? "accepted" : "failed"}}'
`

func newCallEngine(t *testing.T, bus *captureBus, resolver ResolverFunc) *effectrt.Engine {
	t.Helper()
	definition, err := effectrt.ParseDefinition([]byte(runtimeCallDefinition), "caller.yaml")
	if err != nil {
		t.Fatal(err)
	}
	engine, err := effectrt.New(definition, effectrt.Dependencies{
		Proc: newMemoryStore(), Data: newMemoryStore(), Catalog: newMemoryStore(), Publisher: publisherFunc(bus.publish),
		Scheduler: SchedulerFuncs{
			ArmFunc: func(context.Context, effectrt.Timer) error { return nil }, CancelFunc: func(context.Context, string) error { return nil },
		},
		Resolver: resolver,
		Clock:    func() time.Time { return dryRunNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	return engine
}

func publisherFunc(publish func(effectrt.Publication) error) effectrt.Publisher {
	return publisherFuncAdapter{publish: publish}
}

type publisherFuncAdapter struct {
	publish func(effectrt.Publication) error
}

func (a publisherFuncAdapter) Publish(_ context.Context, publication effectrt.Publication) error {
	return a.publish(publication)
}

func startCallEvent(t *testing.T, summary string, opts map[string]any) []byte {
	t.Helper()
	data := map[string]any{"key": "all", "summary": summary, "opts": opts}
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestWFC2_RuntimeCommandPublication pins EFC-1 on the publication the effect
// runtime itself makes for a call: subject aegis.cmd.<target>.<op>, message id
// cmd:<cmd_id>, and the command envelope decodable by the production processor.
func TestWFC2_RuntimeCommandPublication(t *testing.T) {
	bus := &captureBus{}
	engine := newCallEngine(t, bus, ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
		return effectrt.TargetResolution{Status: "available", Queue: true}, nil
	}))
	if err := engine.Handle(context.Background(), effectrt.Delivery{
		Type: "caller", Subject: "aegis.test.caller", Data: startCallEvent(t, "first", map[string]any{"wait_signal_after_ms": 500}),
		MsgID: "start-1", Seq: 1, StreamTime: dryRunNow, NumDelivered: 1,
	}); err != nil {
		t.Fatal(err)
	}
	commands := bus.on("aegis.cmd.youtrack.create_issue")
	if len(commands) != 1 {
		t.Fatalf("runtime publications on aegis.cmd.youtrack.create_issue = %d (%+v), want exactly one", len(commands), bus.publications)
	}
	publication := commands[0]
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(publication.Data, &envelope); err != nil {
		t.Fatal(err)
	}
	var cmdID string
	if err := json.Unmarshal(envelope["cmd_id"], &cmdID); err != nil || cmdID == "" {
		t.Fatalf("command cmd_id = %q, %v", cmdID, err)
	}
	if publication.MsgID != "cmd:"+cmdID {
		t.Fatalf("command message id = %q, want cmd:%s (EFC-1)", publication.MsgID, cmdID)
	}
	// The production processor consumes the runtime's envelope with the closed
	// command codec, so it must decode and carry the same identity.
	command, err := effector.DecodeCommand(publication.Data)
	if err != nil {
		t.Fatalf("runtime command does not decode with the production codec: %v", err)
	}
	if command.CmdID != cmdID || command.Target != "youtrack" || command.Op != "create_issue" {
		t.Fatalf("decoded command = %+v", command)
	}
	if len(bus.on("aegis.res.caller")) != 0 {
		t.Fatal("admitted call published a result without an effect")
	}
}

// TestWFC2_RuntimeCommandIdentityIgnoresOpts pins EFC-2's "opts does not change
// the command id" on the runtime: two identical calls (same pid, slot,
// generation and args) that differ only in opts publish commands that carry
// their opts and the same literal cmd_id and effect_key (the identities the
// runtime derives, EFR-11), so the message id of the second publication
// equals the first.
func TestWFC2_RuntimeCommandIdentityIgnoresOpts(t *testing.T) {
	const wantCmdID = "88a4ddfdb68ad47c23ec2e4ff9077c790feccf43"
	const wantEffectKey = "5438b2741abcf213c779114c997bd179eab510d5"
	build := func(opts map[string]any) (string, string, string) {
		bus := &captureBus{}
		engine := newCallEngine(t, bus, ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available", Queue: true}, nil
		}))
		if err := engine.Handle(context.Background(), effectrt.Delivery{
			Type: "caller", Subject: "aegis.test.caller", Data: startCallEvent(t, "same", opts),
			MsgID: "start-opts", Seq: 7, StreamTime: dryRunNow, NumDelivered: 1,
		}); err != nil {
			t.Fatal(err)
		}
		commands := bus.on("aegis.cmd.youtrack.create_issue")
		if len(commands) != 1 {
			t.Fatalf("call with opts %v published %d commands", opts, len(commands))
		}
		command, err := effector.DecodeCommand(commands[0].Data)
		if err != nil {
			t.Fatalf("runtime command does not decode with the production codec: %v", err)
		}
		if command.Opts == nil || command.Opts.WaitSignalAfterMS != opts["wait_signal_after_ms"] {
			t.Fatalf("command opts = %#v, want %v", command.Opts, opts)
		}
		return command.CmdID, command.EffectKey, commands[0].MsgID
	}
	firstID, firstEffect, firstMsgID := build(map[string]any{"wait_signal_after_ms": 0})
	secondID, secondEffect, secondMsgID := build(map[string]any{"wait_signal_after_ms": 5000})
	if firstID != wantCmdID || secondID != wantCmdID || firstEffect != wantEffectKey || secondEffect != wantEffectKey {
		t.Fatalf("calls differing only in opts derived cmd_id %q/%q and effect_key %q/%q, want %s and %s for both",
			firstID, secondID, firstEffect, secondEffect, wantCmdID, wantEffectKey)
	}
	if firstMsgID != "cmd:"+wantCmdID || secondMsgID != firstMsgID {
		t.Fatalf("message ids %q/%q, want cmd:%s for both", firstMsgID, secondMsgID, wantCmdID)
	}
}

// TestWFC2_RuntimeOversizedArguments pins EFC-2's "Oversized arguments" on the
// runtime: a call whose args exceed 64 KiB commits the record as failed with
// transition_error and publishes no command.
func TestWFC2_RuntimeOversizedArguments(t *testing.T) {
	bus := &captureBus{}
	proc := newMemoryStore()
	definition, err := effectrt.ParseDefinition([]byte(runtimeCallDefinition), "caller.yaml")
	if err != nil {
		t.Fatal(err)
	}
	engine, err := effectrt.New(definition, effectrt.Dependencies{
		Proc: proc, Data: newMemoryStore(), Catalog: newMemoryStore(), Publisher: publisherFunc(bus.publish),
		Scheduler: SchedulerFuncs{
			ArmFunc: func(context.Context, effectrt.Timer) error { return nil }, CancelFunc: func(context.Context, string) error { return nil },
		},
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available", Queue: true}, nil
		}),
		Clock: func() time.Time { return dryRunNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	oversized := strings.Repeat("x", 64*1024)
	if err := engine.Handle(context.Background(), effectrt.Delivery{
		Type: "caller", Subject: "aegis.test.caller", Data: startCallEvent(t, oversized, map[string]any{"wait_signal_after_ms": 500}),
		MsgID: "start-big", Seq: 3, StreamTime: dryRunNow, NumDelivered: 1,
	}); err != nil {
		t.Fatalf("oversized call returned a delivery error: %v", err)
	}
	for _, publication := range bus.publications {
		if strings.HasPrefix(publication.Subject, "aegis.cmd.") {
			t.Fatalf("oversized call published a command on %s", publication.Subject)
		}
	}
	entries, err := proc.List(context.Background(), "proc.caller.")
	if err != nil || len(entries) != 1 {
		t.Fatalf("caller records = %d, %v; want one failed record", len(entries), err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entries[0].Value, &record); err != nil {
		t.Fatal(err)
	}
	if record.Status != "failed" || record.Class != "transition_error" {
		t.Fatalf("oversized call record status/class = %s/%s, want failed/transition_error", record.Status, record.Class)
	}
}

// TestWFC2_RuntimeUnknownTargetDenial pins EFC-1's registry denial on the
// runtime: a target no effector declares (unknown) publishes no command and
// finishes the call with a failed result addressed to the caller's result
// subject, carrying the runtime result message id res:<cmd_id>.
func TestWFC2_RuntimeUnknownTargetDenial(t *testing.T) {
	bus := &captureBus{}
	engine := newCallEngine(t, bus, ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
		return effectrt.TargetResolution{Status: "unknown"}, nil
	}))
	if err := engine.Handle(context.Background(), effectrt.Delivery{
		Type: "caller", Subject: "aegis.test.caller", Data: startCallEvent(t, "denied", map[string]any{"wait_signal_after_ms": 500}),
		MsgID: "start-denied", Seq: 5, StreamTime: dryRunNow, NumDelivered: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if len(bus.on("aegis.cmd.youtrack.create_issue")) != 0 {
		t.Fatal("unknown target published a command")
	}
	results := bus.on("aegis.res.caller")
	if len(results) != 1 {
		t.Fatalf("denial results = %d (%+v), want one", len(results), bus.publications)
	}
	var result struct {
		CmdID string `json:"cmd_id"`
		Error struct {
			Class string `json:"class"`
			Code  string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(results[0].Data, &result); err != nil {
		t.Fatal(err)
	}
	if result.Error.Code != "target_unknown" || result.Error.Class != "precondition" {
		t.Fatalf("denial result error = %+v, want precondition/target_unknown", result.Error)
	}
	if results[0].MsgID != "res:"+result.CmdID {
		t.Fatalf("denial result message id = %q, want res:%s", results[0].MsgID, result.CmdID)
	}
}
