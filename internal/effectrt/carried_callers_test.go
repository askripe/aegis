package effectrt

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// carriedKeyedTransitions is a transparent keyed module whose item calls
// either stay attached, answer at once (args.reply), or arm a sink call in the
// slot named by args.slot, naming the carried callers with args.carried, or
// without the callers member when args.plain is set.
const carriedKeyedTransitions = `  start: &item '{"state":"working",
    "replies":("reply" in event.data.args) ? [{"cmd_id":event.data.cmd_id,"status":"ok","output":{"outcome":"complete"}}] : [],
    "calls":("carried" in event.data.args) ? [{"slot":event.data.args.slot,"target":"grafana.render_panel","args":{"value":event.data.cmd_id},"timeout":"1m","callers":event.data.args.carried}] :
      (("plain" in event.data.args) ? [{"slot":event.data.args.slot,"target":"grafana.render_panel","args":{"value":event.data.cmd_id},"timeout":"1m"}] : [])}'
  call: *item`

// cc is one entry of the call member callers, as a transition output holds it.
func cc(cmdID string, depth int) map[string]any {
	return map[string]any{"cmd_id": cmdID, "depth": depth}
}

func carriedCommand(def *Definition, cmdID string, depth int, args map[string]any) Command {
	command := moduleCommand(def, cmdID, "family:key", depth)
	command.Args = args
	return command
}

func carriedRecord(t *testing.T, r *rig) *Record {
	t.Helper()
	location, err := r.engine.locationFor("", KeyedModuleID(r.def.Name, "family:key"))
	if err != nil {
		t.Fatal(err)
	}
	record, err := r.engine.loadAt(context.Background(), location)
	if err != nil || record == nil {
		t.Fatalf("keyed record: %v %#v", err, record)
	}
	return record
}

func sinkCommandFor(t *testing.T, r *rig, cmdID string) Command {
	t.Helper()
	for _, publication := range r.publisher.bySubject("aegis.cmd.grafana.render_panel") {
		command := decodePublication[Command](t, publication)
		if command.Args["value"] == cmdID {
			return command
		}
	}
	t.Fatalf("no sink command armed by %s", cmdID)
	return Command{}
}

// TestEFR16CarriedCallersDepth covers EFR-16 for a transparent keyed module:
// each call it makes SHALL carry the largest depth among the callers whose
// items it carries, plus one; a caller whose item the call does not carry
// SHALL NOT raise it.
func TestEFR16CarriedCallersDepth(t *testing.T) {
	newCarriedRig := func(t *testing.T) *rig {
		r := newRig(t, keyedYAML("collector", "grafana.render_panel", carriedKeyedTransitions, true))
		return r
	}
	deliver := func(t *testing.T, r *rig, seq uint64, command Command) {
		t.Helper()
		if err := deliverCommand(r.engine, command, seq); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("A caller whose item waits in the open batch does not raise the depth", func(t *testing.T) {
		r := newCarriedRig(t)
		deliver(t, r, 1, carriedCommand(r.def, "C1", 1, map[string]any{}))
		deliver(t, r, 2, carriedCommand(r.def, "C2", 3, map[string]any{}))
		deliver(t, r, 3, carriedCommand(r.def, "C3", 1, map[string]any{"slot": "flush", "carried": []any{cc("C1", 0), cc("C3", 0), cc("C1", 0)}}))
		sink := sinkCommandFor(t, r, "C3")
		if sink.Caller.Depth != 2 {
			t.Fatalf("sink depth = %d, want 2 (carried callers at depth 1; C2 at depth 3 is not carried)", sink.Caller.Depth)
		}
		slot := carriedRecord(t, r).Slots["flush"]
		if slot.Depth != 2 || slot.Callers == nil || strings.Join(*slot.Callers, ",") != "C1,C3" {
			t.Fatalf("stored slot depth/callers = %d/%v, want 2/[C1 C3]", slot.Depth, slot.Callers)
		}
	})

	t.Run("The deepest carried caller sets the depth", func(t *testing.T) {
		r := newCarriedRig(t)
		deliver(t, r, 1, carriedCommand(r.def, "C1", 1, map[string]any{}))
		deliver(t, r, 2, carriedCommand(r.def, "C2", 3, map[string]any{"slot": "flush", "carried": []any{cc("C1", 0), cc("C2", 0)}}))
		if depth := sinkCommandFor(t, r, "C2").Caller.Depth; depth != 4 {
			t.Fatalf("sink depth = %d, want 4", depth)
		}
	})

	t.Run("An answered caller whose item the call carries still counts", func(t *testing.T) {
		r := newCarriedRig(t)
		deliver(t, r, 1, carriedCommand(r.def, "C1", 3, map[string]any{"reply": true}))
		if len(carriedRecord(t, r).Callers) != 0 {
			t.Fatal("answered caller C1 is still attached")
		}
		deliver(t, r, 2, carriedCommand(r.def, "C2", 1, map[string]any{"slot": "flush", "carried": []any{cc("C1", 0), cc("C2", 0)}}))
		if depth := sinkCommandFor(t, r, "C2").Caller.Depth; depth != 4 {
			t.Fatalf("sink depth = %d, want 4 from the answered caller at depth 3", depth)
		}
	})

	t.Run("An unknown carried cmd_id counts only with the depth the module names", func(t *testing.T) {
		r := newCarriedRig(t)
		deliver(t, r, 1, carriedCommand(r.def, "C1", 3, map[string]any{}))
		deliver(t, r, 2, carriedCommand(r.def, "C2", 1, map[string]any{"slot": "flush", "carried": []any{cc("C2", 0), cc("missing", 0)}}))
		if depth := sinkCommandFor(t, r, "C2").Caller.Depth; depth != 2 {
			t.Fatalf("sink depth = %d, want 2", depth)
		}
		deliver(t, r, 3, carriedCommand(r.def, "C3", 1, map[string]any{"slot": "other", "carried": []any{cc("C3", 0), cc("evicted", 3)}}))
		if depth := sinkCommandFor(t, r, "C3").Caller.Depth; depth != 4 {
			t.Fatalf("sink depth = %d, want 4 from the depth the module stored for a caller the record no longer holds", depth)
		}
	})

	t.Run("The record's depth is a floor the module cannot lower", func(t *testing.T) {
		r := newCarriedRig(t)
		deliver(t, r, 1, carriedCommand(r.def, "C1", 3, map[string]any{}))
		deliver(t, r, 2, carriedCommand(r.def, "C2", 1, map[string]any{"slot": "flush", "carried": []any{cc("C1", 1), cc("C2", 1)}}))
		if depth := sinkCommandFor(t, r, "C2").Caller.Depth; depth != 4 {
			t.Fatalf("sink depth = %d, want 4 from the attached caller C1 at depth 3", depth)
		}
	})

	t.Run("Duplicate entries keep the largest depth", func(t *testing.T) {
		callers, err := parseCallCallers([]any{cc("B", 2), cc("A", 1), cc("B", 3), cc("B", 1)})
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(callers) != "[{A 1} {B 3}]" {
			t.Fatalf("parsed callers = %v, want [{A 1} {B 3}]", callers)
		}
	})

	t.Run("A call without callers counts every attached caller", func(t *testing.T) {
		r := newCarriedRig(t)
		deliver(t, r, 1, carriedCommand(r.def, "C1", 3, map[string]any{}))
		deliver(t, r, 2, carriedCommand(r.def, "C2", 1, map[string]any{"slot": "flush", "plain": true}))
		if depth := sinkCommandFor(t, r, "C2").Caller.Depth; depth != 4 {
			t.Fatalf("sink depth = %d, want 4", depth)
		}
		if slot := carriedRecord(t, r).Slots["flush"]; slot.Callers != nil {
			t.Fatalf("slot without callers member stored callers %v", *slot.Callers)
		}
	})

	t.Run("Malformed callers member is a transition error", func(t *testing.T) {
		for _, bad := range []any{"C1", []any{"C1"}, []any{cc("", 1)}, []any{map[string]any{"cmd_id": "C1"}},
			[]any{cc("C1", -1)}, []any{cc("C1", 5)}, []any{map[string]any{"cmd_id": "C1", "depth": 1.5}},
			[]any{map[string]any{"cmd_id": "C1", "depth": 1, "slot": "x"}}} {
			if _, err := parseCallList([]any{map[string]any{"slot": "flush", "target": "grafana.render_panel", "timeout": "1m", "callers": bad}}, false); err == nil {
				t.Fatalf("callers %#v accepted", bad)
			}
		}
	})

	t.Run("Callers outside a keyed module is a transition error", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m","callers":[{"cmd_id":"C1","depth":1}]}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if record := currentRecord(t, r, "SRE-12"); record.Class != "transition_error" {
			t.Fatalf("root process accepted callers: status %s class %s", record.Status, record.Class)
		}
		if len(r.publisher.bySubject("aegis.cmd.grafana.render_panel")) != 0 {
			t.Fatal("rejected transition published a command")
		}
	})
}

// TestEFR25KeyedForwardsToCarriedCallers covers EFR-25: a keyed module SHALL
// forward a waiting signal to every caller whose item the waiting call
// carries, and to no other attached caller.
func TestEFR25KeyedForwardsToCarriedCallers(t *testing.T) {
	text := keyedYAML("collector", "grafana.render_panel", carriedKeyedTransitions, true)
	text = strings.Replace(text, "max_slots: 8", "on_waiting: '{\"state\":state,\"wait\":true}'\nmax_slots: 8", 1)
	waitOn := func(t *testing.T, r *rig, command Command, seq int, msgSeq uint64) {
		t.Helper()
		payload := map[string]any{"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
			"target": command.Target, "op": command.Op, "caller": command.Caller, "seq": seq,
			"at": formatTime(r.clock.Now()), "reason": "local_limit", "effect_key": command.EffectKey}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.wait.collector", Data: mustJSONDirect(payload),
			MsgID: fmt.Sprintf("wait:%s:%d", command.CmdID, seq), Seq: msgSeq}); err != nil {
			t.Fatal(err)
		}
	}
	forwardedIDs := func(t *testing.T, r *rig) []string {
		t.Helper()
		ids := []string{}
		for _, publication := range r.publisher.bySubject("aegis.wait.caller") {
			body := decodePublication[map[string]any](t, publication)
			if publication.MsgID != fmt.Sprintf("wait:%v:%v", body["cmd_id"], body["seq"]) {
				t.Fatalf("forwarded message id %s does not match frame %#v", publication.MsgID, body)
			}
			ids = append(ids, fmt.Sprint(body["cmd_id"]))
		}
		return ids
	}

	t.Run("Only carried callers receive the waiting signal", func(t *testing.T) {
		r := newRig(t, text)
		for i, command := range []Command{
			carriedCommand(r.def, "C1", 1, map[string]any{}),
			carriedCommand(r.def, "C2", 1, map[string]any{}),
			carriedCommand(r.def, "C3", 1, map[string]any{"slot": "flush", "carried": []any{cc("C1", 0), cc("C3", 0)}}),
		} {
			if err := deliverCommand(r.engine, command, uint64(i+1)); err != nil {
				t.Fatal(err)
			}
		}
		waitOn(t, r, sinkCommandFor(t, r, "C3"), 1, 10)
		if got := strings.Join(forwardedIDs(t, r), ","); got != "C1,C3" {
			t.Fatalf("waiting forwarded to %q, want C1,C3 only (C2's item is not carried)", got)
		}
	})

	t.Run("A carried caller answered meanwhile gets nothing", func(t *testing.T) {
		r := newRig(t, text)
		if err := deliverCommand(r.engine, carriedCommand(r.def, "C1", 1, map[string]any{"reply": true}), 1); err != nil {
			t.Fatal(err)
		}
		if err := deliverCommand(r.engine, carriedCommand(r.def, "C2", 1, map[string]any{}), 2); err != nil {
			t.Fatal(err)
		}
		if err := deliverCommand(r.engine, carriedCommand(r.def, "C3", 1, map[string]any{"slot": "flush", "carried": []any{cc("C1", 0)}}), 3); err != nil {
			t.Fatal(err)
		}
		waitOn(t, r, sinkCommandFor(t, r, "C3"), 1, 10)
		if got := forwardedIDs(t, r); len(got) != 0 {
			t.Fatalf("waiting forwarded to %v, want none (the only carried caller was answered)", got)
		}
	})

	t.Run("An explicit empty list forwards to nobody", func(t *testing.T) {
		r := newRig(t, text)
		if err := deliverCommand(r.engine, carriedCommand(r.def, "C1", 1, map[string]any{}), 1); err != nil {
			t.Fatal(err)
		}
		if err := deliverCommand(r.engine, carriedCommand(r.def, "C2", 1, map[string]any{"slot": "flush", "carried": []any{}}), 2); err != nil {
			t.Fatal(err)
		}
		if slot := carriedRecord(t, r).Slots["flush"]; slot.Callers == nil || len(*slot.Callers) != 0 {
			t.Fatalf("explicit empty callers not kept on the stored slot: %#v", slot.Callers)
		}
		waitOn(t, r, sinkCommandFor(t, r, "C2"), 1, 10)
		if got := forwardedIDs(t, r); len(got) != 0 {
			t.Fatalf("waiting forwarded to %v, want none", got)
		}
	})

	t.Run("Without callers every attached caller receives it", func(t *testing.T) {
		r := newRig(t, text)
		if err := deliverCommand(r.engine, carriedCommand(r.def, "C1", 1, map[string]any{}), 1); err != nil {
			t.Fatal(err)
		}
		if err := deliverCommand(r.engine, carriedCommand(r.def, "C2", 1, map[string]any{"slot": "flush", "plain": true}), 2); err != nil {
			t.Fatal(err)
		}
		waitOn(t, r, sinkCommandFor(t, r, "C2"), 1, 10)
		if got := strings.Join(forwardedIDs(t, r), ","); got != "C1,C2" {
			t.Fatalf("waiting forwarded to %q, want C1,C2", got)
		}
	})
}
