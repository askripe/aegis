package effectrt

import (
	"context"
	"fmt"
	"testing"
)

func moduleRecord(t *testing.T, r *rig, command Command) *Record {
	t.Helper()
	pid := ModuleID(command.CmdID)
	if r.def.Keyed {
		pid = KeyedModuleID(r.def.Name, command.Key)
	}
	location, err := r.engine.locationFor(command.Key, pid)
	if err != nil {
		t.Fatal(err)
	}
	record, err := r.engine.loadAt(context.Background(), location)
	if err != nil {
		t.Fatal(err)
	}
	if record == nil {
		t.Fatalf("module record %s is absent", pid)
	}
	return record
}

func TestEFC3OrdinaryModuleRejectsMalformedResults(t *testing.T) {
	cases := map[string]string{
		"unknown status":       `{"status":"bogus"}`,
		"failed without error": `{"status":"failed"}`,
		"ok with error":        `{"status":"ok","error":{"class":"permanent","code":"failed"}}`,
		"unknown error class":  `{"status":"failed","error":{"class":"not-a-class","code":"failed"}}`,
		"non snake case code":  `{"status":"failed","error":{"class":"permanent","code":"Bad Code"}}`,
		"invalid ok outcome":   `{"status":"ok","output":{"outcome":"bogus"}}`,
		"non-map ok output":    `{"status":"ok","output":"partial"}`,
		// F-907: an unknown status is rejected by the status check itself,
		// even when the error member alone would agree with it.
		"unknown status with agreeing error":  `{"status":"bogus","error":{"class":"permanent","code":"failed"}}`,
		"unknown status with agreeing output": `{"status":"okish","output":{"outcome":"complete"}}`,
	}
	for name, result := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"done","result":`+result+`}'`))
			command := moduleCommand(r.def, "bad-result", "", 1)
			if err := deliverCommand(r.engine, command, 1); err != nil {
				t.Fatalf("malformed module output must be settled as a transition error: %v", err)
			}
			record := moduleRecord(t, r, command)
			if record.Status != "failed" || record.Class != "transition_error" {
				t.Fatalf("record = %#v, want failed transition_error", record)
			}
			publications := r.publisher.bySubject("aegis.res.caller")
			if len(publications) != 1 {
				t.Fatalf("caller results = %d, want exactly one", len(publications))
			}
			published := decodePublication[Result](t, publications[0])
			if published.Status != "failed" || published.Error == nil || published.Error.Class != "transition_error" || published.Error.Code != "transition_error" {
				t.Fatalf("published result = %#v, want failed transition_error", published)
			}
		})
	}
}

func TestEFC3OrdinaryModuleValidStatusesAndDefaults(t *testing.T) {
	cases := []struct {
		name, result, status, outcome, class, code string
	}{
		{name: "default output", result: `{"status":"ok"}`, status: "ok", outcome: "complete"},
		{name: "default outcome", result: `{"status":"ok","output":{"rendered":2}}`, status: "ok", outcome: "complete"},
		{name: "default status with output", result: `{"output":{"echo_of":"panel.png"}}`, status: "ok", outcome: "complete"},
		{name: "default status and output", result: `{}`, status: "ok", outcome: "complete"},
		{name: "complete", result: `{"status":"ok","output":{"outcome":"complete"}}`, status: "ok", outcome: "complete"},
		{name: "partial", result: `{"status":"ok","output":{"outcome":"partial"}}`, status: "ok", outcome: "partial"},
		{name: "skipped", result: `{"status":"ok","output":{"outcome":"skipped"}}`, status: "ok", outcome: "skipped"},
		{name: "failed outcome", result: `{"status":"ok","output":{"outcome":"failed"}}`, status: "ok", outcome: "failed"},
		{name: "failed", result: `{"status":"failed","error":{"class":"permanent","code":"failed"}}`, status: "failed", class: "permanent", code: "failed"},
		{name: "expired", result: `{"status":"expired","error":{"class":"expired","code":"expired"}}`, status: "expired", class: "expired", code: "expired"},
		{name: "exhausted", result: `{"status":"exhausted","error":{"class":"exhausted","code":"retries_exhausted"}}`, status: "exhausted", class: "exhausted", code: "retries_exhausted"},
		{name: "cancelled", result: `{"status":"cancelled","error":{"class":"precondition","code":"cancelled"}}`, status: "cancelled", class: "precondition", code: "cancelled"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"done","result":`+tc.result+`}'`))
			command := moduleCommand(r.def, "valid-"+tc.name, "", 1)
			if err := deliverCommand(r.engine, command, 1); err != nil {
				t.Fatal(err)
			}
			publications := r.publisher.bySubject("aegis.res.caller")
			if len(publications) != 1 {
				t.Fatalf("caller results = %d, want one", len(publications))
			}
			result := decodePublication[Result](t, publications[0])
			if result.Status != tc.status {
				t.Fatalf("status = %q, want %q (result %#v)", result.Status, tc.status, result)
			}
			if tc.status == "ok" {
				if result.Error != nil || result.Output["outcome"] != tc.outcome {
					t.Fatalf("valid ok result changed: %#v", result)
				}
			} else if result.Error == nil || result.Error.Class != tc.class || result.Error.Code != tc.code {
				t.Fatalf("valid error result changed: %#v", result)
			}
			if moduleRecord(t, r, command).Class == "transition_error" {
				t.Fatal("valid module result became a transition error")
			}
		})
	}
}

func TestEFC3ModuleFinishedPartly(t *testing.T) {
	r := newRig(t, callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"partial","rendered":2,"total":3}}}'`))
	command := moduleCommand(r.def, "partly", "", 1)
	// Engine.Handle flushes the pending result before returning, so no
	// asynchronous read or sleep is needed for this assertion.
	if err := deliverCommand(r.engine, command, 1); err != nil {
		t.Fatal(err)
	}
	publications := r.publisher.bySubject("aegis.res.caller")
	if len(publications) != 1 || publications[0].MsgID != "res:partly" {
		t.Fatalf("publications = %#v", publications)
	}
	var envelope map[string]any
	decode := decodePublication[map[string]any](t, publications[0])
	envelope = decode
	if envelope["status"] != "ok" || envelope["error"] != nil {
		t.Fatalf("result envelope = %#v", envelope)
	}
	output, _ := envelope["output"].(map[string]any)
	if output["outcome"] != "partial" || number(output["rendered"]) != 2 || number(output["total"]) != 3 {
		t.Fatalf("partial output = %#v", output)
	}
}

func TestEFC3KeyedModuleRejectsMalformedReplies(t *testing.T) {
	cases := map[string]string{
		"unknown class": `"status":"failed","error":{"class":"not-a-class","code":"failed"}`,
		"bad code":      `"status":"failed","error":{"class":"permanent","code":"Bad Code"}`,
		// F-907: the status check of a keyed reply.
		"unknown status with agreeing error":  `"status":"bogus","error":{"class":"permanent","code":"failed"}`,
		"unknown status with agreeing output": `"status":"okish","output":{"outcome":"complete"}`,
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			transitions := `  start: '{"state":"working","replies":[{"cmd_id":event.data.cmd_id,` + reply + `}]}'`
			r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", transitions, false))
			command := moduleCommand(r.def, "keyed-bad", "family:ITI-1", 1)
			if err := deliverCommand(r.engine, command, 1); err != nil {
				t.Fatal(err)
			}
			if record := moduleRecord(t, r, command); record.Status != "failed" || record.Class != "transition_error" {
				t.Fatalf("keyed record = %#v", record)
			}
			results := r.publisher.bySubject("aegis.res.caller")
			if len(results) != 1 || decodePublication[Result](t, results[0]).Error.Class != "transition_error" {
				t.Fatalf("keyed malformed reply results = %#v", results)
			}
		})
	}
	t.Run("invalid ok outcome", func(t *testing.T) {
		transitions := `  start: '{"state":"working","replies":[{"cmd_id":event.data.cmd_id,"status":"ok","output":{"outcome":"bogus"}}]}'`
		r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", transitions, false))
		command := moduleCommand(r.def, "keyed-bad-outcome", "family:ITI-1", 1)
		if err := deliverCommand(r.engine, command, 1); err != nil {
			t.Fatal(err)
		}
		if record := moduleRecord(t, r, command); record.Status != "failed" || record.Class != "transition_error" {
			t.Fatalf("keyed record = %#v", record)
		}
	})
}

func TestEFC3KeyedModuleValidReplies(t *testing.T) {
	for _, outcome := range []string{"complete", "partial", "skipped", "failed"} {
		t.Run("outcome "+outcome, func(t *testing.T) {
			transitions := fmt.Sprintf(`  start: '{"state":"working","replies":[{"cmd_id":event.data.cmd_id,"status":"ok","output":{"outcome":%q}}]}'`, outcome)
			r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", transitions, false))
			command := moduleCommand(r.def, "keyed-"+outcome, "family:ITI-1", 1)
			if err := deliverCommand(r.engine, command, 1); err != nil {
				t.Fatal(err)
			}
			results := r.publisher.bySubject("aegis.res.caller")
			if len(results) != 1 || decodePublication[Result](t, results[0]).Output["outcome"] != outcome {
				t.Fatalf("valid keyed outcome = %#v", results)
			}
		})
	}
	for _, tc := range []struct{ status, class, code string }{
		{"failed", "permanent", "failed"},
		{"expired", "expired", "expired"},
		{"exhausted", "exhausted", "retries_exhausted"},
		{"cancelled", "precondition", "cancelled"},
	} {
		t.Run(tc.status, func(t *testing.T) {
			transitions := fmt.Sprintf(`  start: '{"state":"working","replies":[{"cmd_id":event.data.cmd_id,"status":%q,"error":{"class":%q,"code":%q}}]}'`, tc.status, tc.class, tc.code)
			r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", transitions, false))
			command := moduleCommand(r.def, "keyed-"+tc.status, "family:ITI-1", 1)
			if err := deliverCommand(r.engine, command, 1); err != nil {
				t.Fatal(err)
			}
			results := r.publisher.bySubject("aegis.res.caller")
			if len(results) != 1 {
				t.Fatalf("valid keyed error results = %#v", results)
			}
			result := decodePublication[Result](t, results[0])
			if result.Status != tc.status || result.Error == nil || result.Error.Class != tc.class || result.Error.Code != tc.code {
				t.Fatalf("valid keyed error = %#v", result)
			}
		})
	}
}
