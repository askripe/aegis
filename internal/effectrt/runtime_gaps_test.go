package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestRuntimeEventSequenceAndSlotProjection(t *testing.T) {
	r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"seq":event.seq},"calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working","data":{"seq":data.seq,"status":slots.q.status,"gen":slots.q.gen,"cmd":slots.q.cmd_id}}'`))
	startEvent(t, r.engine, "SRE-12", "sequence", nil)
	if err := respondToCommand(t, r.engine, latestCommand(t, r), "ok", 2); err != nil {
		t.Fatal(err)
	}
	record := currentRecord(t, r, "SRE-12")
	if number(record.Data["seq"]) != 1 || number(record.Data["gen"]) != 1 || record.Data["status"] != "completed" || record.Data["cmd"] == "" {
		t.Fatalf("event sequence or slot projection is wrong: %#v", record.Data)
	}
}

func TestRuntimeZeroSlotsStaysZero(t *testing.T) {
	text := strings.Replace(rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`), "max_slots: 8", "max_slots: 0", 1)
	r := newRig(t, text)
	if r.def.MaxSlots != 0 {
		t.Fatalf("max_slots zero became %d", r.def.MaxSlots)
	}
	startEvent(t, r.engine, "SRE-12", "zero", nil)
	if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "call", 2); err != nil {
		t.Fatal(err)
	}
	if record := currentRecord(t, r, "SRE-12"); record.Class != "transition_error" || len(r.publisher.bySubject("aegis.cmd.grafana.render_panel")) != 0 {
		t.Fatalf("zero-slot process accepted a call: %#v", record)
	}
}

func TestRuntimeMirrorOmitsOnlyAbsentValues(t *testing.T) {
	text := strings.Replace(rootYAML(`  start: '{"state":"working","data":{}}'
  signal: '{"state":"working","data":{"ticket":null,"episode":"42"}}'`), "name: enrich", "name: link", 1)
	text = strings.Replace(text, "max_slots: 8", "record: {bucket: data, key: 'link.{key}', mirror: [ticket, episode]}\nmax_slots: 8", 1)
	r := newRig(t, text)
	startEvent(t, r.engine, "H", "create", nil)
	entry, err := r.data.Get(context.Background(), "link.H")
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]any
	_ = json.Unmarshal(entry.Value, &value)
	if _, present := value["ticket"]; present {
		t.Fatalf("absent ticket was mirrored: %#v", value)
	}
	if _, present := value["episode"]; present {
		t.Fatalf("absent episode was mirrored: %#v", value)
	}
	if err := signalEvent(r.engine, "aegis.ticket", "H", "explicit-null", 2); err != nil {
		t.Fatal(err)
	}
	entry, _ = r.data.Get(context.Background(), "link.H")
	_ = json.Unmarshal(entry.Value, &value)
	if ticket, present := value["ticket"]; !present || ticket != nil || value["episode"] != "42" {
		t.Fatalf("explicit null and present episode were not mirrored: %#v", value)
	}
}

func TestRuntimeV1LinkHydrationIsLazyAndComplete(t *testing.T) {
	text := strings.Replace(rootYAML(`  start: '{"state":state,"data":data}'
  signal: '{"state":state,"data":{"link":data.link,"episode":data.episode,"ticket":data.ticket,"opened_seq":data.opened_seq,"last_seq":event.seq,"members":data.members+1}}'`), "name: enrich", "name: link", 1)
	text = strings.Replace(text, "max_slots: 8", "record: {bucket: data, key: 'link.{key}', mirror: [ticket, episode]}\nmax_slots: 0", 1)
	text = strings.ReplaceAll(text, "key: 'data.ticket'", `key: '"H"'`)
	text = strings.Replace(text, "states:\n", "states:\n  open: {}\n", 1)
	r := newRig(t, text)
	original := []byte(`{"state":"open","ticket":"SRE-12","episode":"42"}`)
	revision, err := r.data.Create(context.Background(), "link.H", original)
	if err != nil {
		t.Fatal(err)
	}
	location, _ := r.engine.locationFor("H", ProcessID("link", "H"))
	record, err := r.engine.loadAt(context.Background(), location)
	if err != nil {
		t.Fatal(err)
	}
	if record.Revision() != revision || record.Data["link"] != "link.H" || number(record.Data["opened_seq"]) != 42 || number(record.Data["last_seq"]) != 42 || number(record.Data["members"]) != 0 || record.Data["ticket"] != "SRE-12" || record.Data["episode"] != "42" {
		t.Fatalf("v1 hydration = %#v", record)
	}
	entry, _ := r.data.Get(context.Background(), "link.H")
	if string(entry.Value) != string(original) || entry.Revision != revision {
		t.Fatalf("load rewrote the v1 record: %s revision %d", entry.Value, entry.Revision)
	}
	if err := signalEvent(r.engine, "aegis.ticket", "H", "repeat", 43); err != nil {
		t.Fatal(err)
	}
	record = currentRecord(t, r, "H")
	if record.State != "open" || record.Data["ticket"] != "SRE-12" || record.Data["episode"] != "42" || number(record.Data["last_seq"]) != 43 || number(record.Data["members"]) != 1 {
		t.Fatalf("hydrated transition lost v1 identity: %#v", record)
	}
	entry, _ = r.data.Get(context.Background(), "link.H")
	var mirrored map[string]any
	_ = json.Unmarshal(entry.Value, &mirrored)
	if mirrored["state"] != "open" || mirrored["episode"] != "42" || mirrored["ticket"] != "SRE-12" {
		t.Fatalf("v1 mirrors changed: %#v", mirrored)
	}
	if entries, _ := r.proc.List(context.Background(), "proc.link."); len(entries) != 0 {
		t.Fatalf("hydrated link gained a process-bucket copy: %#v", entries)
	}
}

func TestRuntimeCancelTimersIsReplaySafe(t *testing.T) {
	r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}],"timers":[{"name":"run_watch","after":"1h"}]}'
  signal: '{"state":"working","cancel_timers":["run_watch"]}'`))
	startEvent(t, r.engine, "SRE-12", "start", nil)
	record := currentRecord(t, r, "SRE-12")
	watch := record.Timers["run_watch"]
	slotTimer := record.Slots["q"].TimerID
	if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "finish", 2); err != nil {
		t.Fatal(err)
	}
	record = currentRecord(t, r, "SRE-12")
	if record.Timers["run_watch"].Status != "cancelled" || record.Slots["q"].Status != "armed" {
		t.Fatalf("cancel_timers changed the wrong work: %#v", record)
	}
	_, cancels := r.scheduler.snapshot()
	if fmt.Sprint(cancels) != fmt.Sprint([]string{watch.TimerID}) || slotTimer == watch.TimerID {
		t.Fatalf("timer cancellations = %v", cancels)
	}
	before := record.Revision()
	if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "finish", 2); err != nil {
		t.Fatal(err)
	}
	_, cancels = r.scheduler.snapshot()
	if len(cancels) != 1 || currentRecord(t, r, "SRE-12").Revision() != before {
		t.Fatalf("redelivery repeated cancellation or transition: %v", cancels)
	}
	if err := r.engine.Handle(context.Background(), timerDelivery(t, r, *watch)); err != nil {
		t.Fatal(err)
	}
	assertLogContains(t, r, "event dropped", "stale_timer")
}

func TestRuntimeWaitingCanUpdateDataTimersAndForward(t *testing.T) {
	text := callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"working","calls":[{"slot":"send","target":"grafana.render_panel","args":{},"timeout":"10m"}]}'`)
	text = strings.Replace(text, "max_slots: 8", "on_waiting: '{\"state\":state,\"data\":{\"expected\":event.waiting.expected_start},\"timers\":[{\"name\":\"followup\",\"after\":\"1s\"}],\"wait\":true,\"note\":\"waiting\"}'\nmax_slots: 8", 1)
	r := newRig(t, text)
	invocation := moduleCommand(r.def, "invoke", "", 1)
	if err := deliverCommand(r.engine, invocation, 1); err != nil {
		t.Fatal(err)
	}
	command := latestCommand(t, r)
	payload := map[string]any{"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
		"target": command.Target, "op": command.Op, "caller": command.Caller, "seq": 4,
		"at": formatTime(r.clock.Now()), "expected_start": "2026-11-22T10:03:00.000Z", "effect_key": command.EffectKey}
	if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.wait.context_alert", Data: mustJSONDirect(payload), MsgID: "wait:child:4", Seq: 2}); err != nil {
		t.Fatal(err)
	}
	location, _ := r.engine.locationFor("", ModuleID("invoke"))
	record, _ := r.engine.loadAt(context.Background(), location)
	if record.Data["expected"] != "2026-11-22T10:03:00.000Z" || record.Timers["followup"] == nil || len(r.publisher.bySubject("aegis.wait.caller")) != 1 {
		t.Fatalf("waiting update = data %#v timers %#v publications %#v", record.Data, record.Timers, r.publisher.snapshot())
	}
}

func TestRuntimeOpenKeyedLifetimeAndIncarnationRace(t *testing.T) {
	text := keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working","data":{"inc":event.data._record_revision},"calls":[{"slot":"sink","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  call: '{"state":"working","data":{"inc":data.inc}}'`, true)
	text = strings.Replace(text, "max_lifetime: 1h\nmax_transitions: 1000", "lifetime: open\nidle_timeout: 1h", 1)
	r := newRig(t, text)
	key := "yt_slices:ITI-42"
	pid := KeyedModuleID("aggregate", key)
	location, _ := r.engine.locationFor("", pid)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i, id := range []string{"C1", "C2"} {
		command := moduleCommand(r.def, id, key, 2)
		wg.Add(1)
		go func(seq uint64) {
			defer wg.Done()
			errs <- retryCAS(func() error { return deliverCommand(r.engine, command, seq) })
		}(uint64(i + 1))
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	record, err := r.engine.loadAt(context.Background(), location)
	if err != nil {
		t.Fatal(err)
	}
	if number(record.Data["inc"]) != 1 || len(record.Callers) != 2 || record.Timers["sys:lifetime"] != nil {
		t.Fatalf("concurrent incarnation = data %#v callers %#v timers %#v", record.Data, record.Callers, record.Timers)
	}
	if latestCommand(t, r).Caller.Depth != 3 {
		t.Fatalf("open transparent module changed depth: %#v", latestCommand(t, r).Caller)
	}
	record.Transitions = 1500
	if err := r.engine.saveRecord(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	if err := deliverCommand(r.engine, moduleCommand(r.def, "C3", key, 2), 3); err != nil {
		t.Fatal(err)
	}
	record, _ = r.engine.loadAt(context.Background(), location)
	if record.Status != "running" || record.Transitions != 1501 {
		t.Fatalf("open keyed process hit a bounded limit: %#v", record)
	}
	before := record.Revision()
	if err := deliverCommand(r.engine, moduleCommand(r.def, "C1", key, 2), 4); err != nil {
		t.Fatal(err)
	}
	record, _ = r.engine.loadAt(context.Background(), location)
	if record.Revision() != before {
		t.Fatal("redelivered caller changed the incarnation")
	}
	record.Status = "completed"
	if err := r.engine.saveRecord(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	oldRevision := record.Revision()
	if err := deliverCommand(r.engine, moduleCommand(r.def, "C4", key, 2), 5); err != nil {
		t.Fatal(err)
	}
	record, _ = r.engine.loadAt(context.Background(), location)
	if number(record.Data["inc"]) != int64(oldRevision+1) {
		t.Fatalf("replacement incarnation = %v, want create-reservation revision %d", record.Data["inc"], oldRevision+1)
	}
}

func TestRuntimeProductionGroupCloseAndCommit(t *testing.T) {
	group := `"op":"grp:"+sha256("closure\n"+event.data.ticket).substring(0,32)+":"+event.id,"kind":"close","ticket":event.data.ticket,"steps":[{"key":"H","signal":{"signal":"close","key":"H","ticket":event.data.ticket,"episode":"42","from":"closure"}}]`
	r := newRig(t, `kind: process
name: closure
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
signals: [{subject: aegis.sig.closure, key: 'data.ticket'}]
targets: []
max_slots: 0
max_lifetime: 1h
max_transitions: 1000
states:
  idle: {}
  working: {}
transitions:
  start: '{"state":"working","group":{`+group+`}}'
  signal: '{"state":"working"}'
  group: '{"state":"working","data":{"groups":data.groups,"last":event.data}}'`)
	rawLink, err := os.ReadFile(filepath.Join("..", "..", "procedures", "processes", "link.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	links := newRig(t, string(rawLink))
	links.def.Settings = map[string]any{"compact_membership": false}
	location, _ := links.engine.locationFor("H", ProcessID("link", "H"))
	link := links.engine.newRecord(Event{PID: ProcessID("link", "H"), Key: "H", At: links.clock.Now()}, location)
	link.State = "open"
	link.Data = map[string]any{"link": "link.H", "episode": "42", "ticket": "SRE-40", "opened_seq": int64(42), "last_seq": int64(42), "members": int64(1)}
	if err := links.engine.saveRecord(context.Background(), link); err != nil {
		t.Fatal(err)
	}
	startEvent(t, r.engine, "SRE-40", "production-close", nil)
	closePublication := r.publisher.bySubject("aegis.sig.link")[0]
	request := decodePublication[map[string]any](t, closePublication)
	if request["op"] == "" || request["signal"] != "close" {
		t.Fatalf("close payload = %#v", request)
	}
	if err := links.engine.Handle(context.Background(), Delivery{Type: "link", Subject: "aegis.sig.link", Data: closePublication.Data, MsgID: closePublication.MsgID, Seq: 2, StreamTime: links.clock.Now()}); err != nil {
		t.Fatal(err)
	}
	answers := links.publisher.bySubject("aegis.sig.closure")
	if len(answers) != 1 || len(links.publisher.bySubject("aegis.ticket.closed")) != 0 {
		t.Fatalf("link did not hold its close for commit: answers %#v", answers)
	}
	if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.sig.closure", Data: answers[0].Data, MsgID: answers[0].MsgID, Seq: 3}); err != nil {
		t.Fatal(err)
	}
	commits := r.publisher.bySubject("aegis.sig.link")
	if len(commits) != 2 {
		t.Fatalf("group did not commit after the real link answer: %#v", commits)
	}
	commit := decodePublication[map[string]any](t, commits[1])
	for key, want := range map[string]any{"key": "H", "signal": "commit", "from": "closure", "reply_key": "SRE-40", "op": request["op"]} {
		if commit[key] != want {
			t.Fatalf("commit %s = %#v, want %#v; payload %#v", key, commit[key], want, commit)
		}
	}
	if err := links.engine.Handle(context.Background(), Delivery{Type: "link", Subject: "aegis.sig.link", Data: commits[1].Data, MsgID: commits[1].MsgID, Seq: 4, StreamTime: links.clock.Now()}); err != nil {
		t.Fatal(err)
	}
	if len(links.publisher.bySubject("aegis.ticket.closed")) != 1 {
		t.Fatalf("commit did not release exactly one close event: %#v", links.publisher.snapshot())
	}
}

func TestRuntimeGroupFinalWriteResolutionAndTimerContext(t *testing.T) {
	t.Run("final write resolution reaches CEL", func(t *testing.T) {
		h := newGroupHarness(t, "close", []string{"K"}, []string{writeSetState})
		op := startGroupOperation(t, h, "SRE-40", "resolution")
		answerGroup(t, h, op, "K", "closed", "", 1)
		command := latestCommand(t, h.r)
		result := Result{V: 1, Kind: "result", CmdID: command.CmdID, Corr: command.Corr, Target: command.Target, Op: command.Op,
			Caller: command.Caller, Status: "ok", Output: map[string]any{"resolved": int64(1795430400123), "state": "Done"}, FinishedAt: formatTime(h.r.clock.Now())}
		if err := h.r.engine.Handle(context.Background(), Delivery{Subject: command.ReplyTo, Data: mustJSONDirect(result), MsgID: "res:write", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		last := lastGroupEvent(t, h, op)
		if number(last["changed_at"]) != 1795430400123 || last["write_output"].(map[string]any)["state"] != "Done" {
			t.Fatalf("final write output = %#v", last)
		}
	})
	t.Run("timer context reaches final group publication", func(t *testing.T) {
		text := groupYAML("close", []string{"K"}, nil)
		text = strings.Replace(text, `"data":{"groups":data.groups,"last":event.data}}'`, `"data":{"groups":data.groups,"last":event.data},"publish":[{"subject":"aegis.group.done","data":event.data,"msg_id":"group-final"}]}'`, 1)
		h := newGroupHarness(t, "close", []string{"K"}, nil)
		h.r = newRig(t, text)
		h.r.publisher.hook = h.observe
		h.ticket = "SRE-40"
		h.op = "grp:" + ProcessID("closure", h.ticket) + ":timer-context"
		headers := map[string]string{"traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01", "tracestate": "vendor=value"}
		if err := h.r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: mustJSONDirect(map[string]any{"ticket": h.ticket, "new_ticket": "SRE-40"}), MsgID: "timer-context", Seq: 1, Headers: headers}); err != nil {
			t.Fatal(err)
		}
		fireGroupWait(t, h, h.op)
		fireGroupWait(t, h, h.op)
		publications := h.r.publisher.bySubject("aegis.group.done")
		if len(publications) != 1 || publications[0].Headers["traceparent"] != headers["traceparent"] || publications[0].Headers["tracestate"] != "vendor=value" {
			t.Fatalf("timer-derived group publication lost context: %#v", publications)
		}
	})
}

func TestRuntimeDomainOutcomeLevelsAndFields(t *testing.T) {
	find := func(r *rig, message string) map[string]any {
		t.Helper()
		var found map[string]any
		for _, line := range strings.Split(strings.TrimSpace(r.logger.String()), "\n") {
			var entry map[string]any
			if json.Unmarshal([]byte(line), &entry) == nil && entry["msg"] == message {
				found = entry
			}
		}
		if found == nil {
			t.Fatalf("outcome %q absent: %s", message, r.logger.String())
		}
		return found
	}
	t.Run("link fields", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"open","data":{"link":"link.H","episode":"42","opened_seq":event.seq,"last_seq":event.seq,"members":1},"outcome":"alert linked","note":"opened"}'`), "name: enrich", "name: link", 1)
		text = strings.Replace(text, "states:\n", "states:\n  open: {}\n", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "H", "open", nil)
		entry := find(r, "alert linked")
		if entry["level"] != "INFO" || entry["link"] != "link.H" || entry["episode"] != "42" || number(entry["seq"]) != 1 || entry["opened"] != true {
			t.Fatalf("link outcome = %#v", entry)
		}
	})
	t.Run("ticket creation fields", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"attaching","data":{"base":{"link":"link.H","episode":"42"}},"calls":[{"slot":"create","target":"grafana.render_panel","args":{},"timeout":"1m"}],"outcome":"ticket created"}'
  result: '{"state":"attaching","data":data,"outcome":"ticket created"}'`), "name: enrich", "name: ticket", 1)
		text = strings.Replace(text, "states:\n", "states:\n  attaching: {}\n", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "H:42", "create", nil)
		command := latestCommand(t, r)
		result := Result{V: 1, Kind: "result", CmdID: command.CmdID, Corr: command.Corr, Caller: command.Caller,
			Status: "ok", Output: map[string]any{"issue": "SRE-12", "reused": true, "body": "secret-response"}, FinishedAt: formatTime(r.clock.Now())}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.res.ticket", Data: mustJSONDirect(result), MsgID: "created", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		entry := find(r, "ticket created")
		if entry["level"] != "INFO" || entry["link"] != "link.H" || entry["episode"] != "42" || entry["ticket"] != "SRE-12" || entry["created"] != false || entry["reused"] != true || strings.Contains(r.logger.String(), "secret-response") {
			t.Fatalf("ticket outcome = %#v; logs %s", entry, r.logger.String())
		}
	})
	t.Run("closure warning fields are sanitized", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"closing","data":{"ticket":"SRE-40","source":"workflow","link":"link.H","episode":"42"},"outcome":"closure failed","note":"no_answer"}'`), "name: enrich", "name: closure", 1)
		text = strings.Replace(text, "states:\n", "states:\n  closing: {}\n", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "SRE-40", "failed", nil)
		entry := find(r, "closure failed")
		if entry["level"] != "WARN" || entry["ticket"] != "SRE-40" || entry["source"] != "workflow" || entry["link"] != "link.H" || entry["reason"] != "no_answer" {
			t.Fatalf("closure outcome = %#v", entry)
		}
	})
}

func TestLoadDefinitionsSemanticSettingsValidator(t *testing.T) {
	root := t.TempDir()
	text := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "max_slots: 8", "settings: {file: enrichment.yaml, schema: enrichment.schema.json}\nmax_slots: 8", 1)
	writeFixture(t, root, "processes/enrich.yaml", text)
	writeFixture(t, root, "settings/enrichment.yaml", "{}\n")
	writeFixture(t, root, "settings/enrichment.schema.json", `{"type":"object"}`)
	called := 0
	loaded, err := LoadDefinitions(root, LoadOptions{SettingsValidator: func(definition *Definition, settings any) error {
		called++
		settings.(map[string]any)["window"] = int64(10)
		return nil
	}})
	if err != nil || called != 1 {
		t.Fatalf("semantic validator: called %d err %v", called, err)
	}
	def := loaded.Definitions["enrich"]
	wantRevision, _ := settingsRevision(def.Settings)
	if def.Settings.(map[string]any)["window"] != int64(10) || def.SettingsRevision != wantRevision {
		t.Fatalf("validated defaults were not retained: %#v revision %s", def.Settings, def.SettingsRevision)
	}
	loaded, err = LoadDefinitions(root, LoadOptions{SettingsValidator: func(*Definition, any) error { return errors.New("semantic rejection") }})
	if err != nil || !strings.Contains(loaded.Disabled["enrich"], "semantic rejection") {
		t.Fatalf("semantic rejection did not disable only the type: %#v %v", loaded.Disabled, err)
	}
}

func TestShippedAlertsQueryAndSettingsSchemas(t *testing.T) {
	for _, test := range []struct {
		name, process, settings, schema string
	}{
		{"enrich", "enrich.yaml", "enrichment.yaml", "enrichment.schema.json"},
		{"link", "link.yaml", "linking.yaml", "linking.schema.json"},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			for target, source := range map[string]string{
				"processes/" + test.process: filepath.Join("..", "..", "procedures", "processes", test.process),
				"settings/" + test.settings: filepath.Join("..", "..", "procedures", "settings", test.settings),
				"settings/" + test.schema:   filepath.Join("..", "..", "procedures", "settings", test.schema),
				"variables/grafana.yaml":    filepath.Join("..", "..", "procedures", "variables", "grafana.yaml"),
			} {
				raw, err := os.ReadFile(source)
				if err != nil {
					t.Fatal(err)
				}
				writeFixture(t, root, target, string(raw))
			}
			loaded, err := LoadDefinitions(root, LoadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if reason, disabled := loaded.Disabled[test.name]; disabled && strings.HasPrefix(reason, "settings:") {
				t.Fatalf("shipped settings were rejected: %s", reason)
			}
			if loaded.Definitions[test.name].Settings == nil || loaded.Definitions[test.name].SettingsRevision == "" {
				t.Fatalf("shipped settings were not loaded: %#v", loaded.Definitions[test.name])
			}
		})
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "procedures", "processes", "alerts_query.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseDefinition(raw, "alerts_query.yaml"); err != nil {
		t.Fatalf("alerts_query does not conform to the closed loader: %v", err)
	}
}
