package effectrt

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func rawModuleCommand(t *testing.T, command Command, args any, omitArgs bool) []byte {
	t.Helper()
	data, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err := json.Unmarshal(data, &object); err != nil {
		t.Fatal(err)
	}
	if omitArgs {
		delete(object, "args")
	} else {
		object["args"] = args
	}
	data, err = json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func deliverRawModuleCommand(engine *Engine, command Command, data []byte, seq uint64) error {
	return engine.Handle(context.Background(), Delivery{Subject: "aegis.cmd.proc." + engine.def.Name,
		Data: data, MsgID: "cmd:" + command.CmdID, Seq: seq})
}

func TestModuleCommandArgsBecomeTerminalInvalidResult(t *testing.T) {
	cases := []struct {
		name string
		args any
		omit bool
	}{
		{name: "missing", omit: true},
		{name: "null", args: nil},
		{name: "scalar", args: float64(7)},
		{name: "list", args: []any{"value"}},
		{name: "string", args: "value"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'`))
			command := moduleCommand(r.def, "args-"+tc.name, "", 1)
			data := rawModuleCommand(t, command, tc.args, tc.omit)
			if err := deliverRawModuleCommand(r.engine, command, data, 1); err != nil {
				t.Fatalf("invalid args must be acknowledged with a terminal result: %v", err)
			}
			record := moduleRecord(t, r, command)
			if record.Status != "failed" || record.Class != "invalid" {
				t.Fatalf("child record = %#v, want failed invalid", record)
			}
			errorMap, _ := record.Result["error"].(map[string]any)
			if errorMap["class"] != "invalid" || errorMap["code"] != "args_schema" {
				t.Fatalf("child error = %#v", errorMap)
			}
			if calls := r.publisher.bySubject("aegis.cmd.grafana.render_panel"); len(calls) != 0 {
				t.Fatalf("invalid args made a child call: %#v", calls)
			}
			results := r.publisher.bySubject("aegis.res.caller")
			if len(results) != 1 {
				t.Fatalf("results = %d, want one", len(results))
			}
			result := decodePublication[Result](t, results[0])
			if result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
				t.Fatalf("result = %#v", result)
			}
			if err := deliverRawModuleCommand(r.engine, command, data, 2); err != nil {
				t.Fatalf("idempotent replay failed: %v", err)
			}
			replayed := r.publisher.bySubject("aegis.res.caller")
			if len(replayed) != 2 || replayed[0].MsgID != replayed[1].MsgID || !bytes.Equal(replayed[0].Data, replayed[1].Data) {
				t.Fatalf("replay created a second distinct result: %#v", replayed)
			}
		})
	}
}

func TestKeyedModuleInvalidArgsKeepDirectResultConvention(t *testing.T) {
	for _, tc := range []struct {
		name string
		args any
		omit bool
	}{{name: "missing", omit: true}, {name: "list", args: []any{}}, {name: "string", args: "bad"}} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working"}'`, false))
			command := moduleCommand(r.def, "keyed-args-"+tc.name, "family:ITI-1", 1)
			data := rawModuleCommand(t, command, tc.args, tc.omit)
			if err := deliverRawModuleCommand(r.engine, command, data, 1); err != nil {
				t.Fatal(err)
			}
			entries, err := r.proc.List(context.Background(), "proc.aggregate.")
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Fatalf("keyed invalid args created a child record: %#v", entries)
			}
			results := r.publisher.bySubject("aegis.res.caller")
			if len(results) != 1 {
				t.Fatalf("keyed invalid results = %#v", results)
			}
			result := decodePublication[Result](t, results[0])
			if result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
				t.Fatalf("keyed invalid result = %#v", result)
			}
		})
	}
}

func TestModuleCommandOtherEnvelopeChecksRemain(t *testing.T) {
	r := newRig(t, callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"working"}'`))
	command := moduleCommand(r.def, "bad-envelope", "", 1)
	command.Corr = ""
	data := rawModuleCommand(t, command, nil, true)
	err := deliverRawModuleCommand(r.engine, command, data, 1)
	if err == nil || !strings.Contains(err.Error(), "incomplete command envelope") {
		t.Fatalf("missing corr with missing args bypassed envelope validation: %v", err)
	}
	if results := r.publisher.bySubject("aegis.res.caller"); len(results) != 0 {
		t.Fatalf("invalid envelope produced a result: %#v", results)
	}
}
