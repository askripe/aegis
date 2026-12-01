package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

type groupSpec struct {
	name        string
	kind        string
	ticket      string
	from        string
	keys        []string
	write       []string
	failWrite   map[string]bool
	dropKey     string
	dropUndo    string
	overrideKey string
}

type groupRig struct {
	t        *testing.T
	spec     groupSpec
	proc     *memoryStore
	data     *memoryStore
	catalog  *memoryStore
	halts    *effectrt.HaltSet
	engines  map[string]*effectrt.Engine
	timers   map[string]effectrt.Timer
	queue    []effectrt.Publication
	attempts []effectrt.Publication
	sequence uint64
	now      time.Time
	defs     *effectrt.LoadResult
}

func newGroupRig(t *testing.T, spec groupSpec) *groupRig {
	t.Helper()
	loaded := groupDefinitions(t)
	rig := &groupRig{
		t: t, spec: spec, proc: newMemoryStore(), data: newMemoryStore(), catalog: newMemoryStore(),
		halts: effectrt.NewHaltSet(), engines: make(map[string]*effectrt.Engine), timers: make(map[string]effectrt.Timer),
		now: time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC), defs: loaded,
	}
	scheduler := SchedulerFuncs{
		ArmFunc: func(_ context.Context, timer effectrt.Timer) error {
			timer.Data = bytes.Clone(timer.Data)
			rig.timers[timer.TimerID] = timer
			return nil
		},
		CancelFunc: func(_ context.Context, timerID string) error {
			delete(rig.timers, timerID)
			return nil
		},
	}
	resolver := ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
		return effectrt.TargetResolution{Status: "available"}, nil
	})
	for _, name := range []string{"link", "ticket"} {
		engine, err := effectrt.New(loaded.Definitions[name], effectrt.Dependencies{
			Proc: rig.proc, Data: rig.data, Catalog: rig.catalog, Publisher: rig, Scheduler: scheduler,
			Resolver: resolver, Modules: loaded.Definitions, Halts: rig.halts, Clock: func() time.Time { return rig.now },
			Logger: slog.Default(), Group: effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
		})
		if err != nil {
			t.Fatal(err)
		}
		rig.engines[name] = engine
	}
	callerDefinition := makeGroupCaller(t, spec)
	caller, err := effectrt.New(callerDefinition, effectrt.Dependencies{
		Proc: rig.proc, Data: rig.data, Catalog: rig.catalog, Publisher: rig, Scheduler: scheduler,
		Resolver: resolver, Modules: loaded.Definitions, Halts: rig.halts, Clock: func() time.Time { return rig.now },
		Logger: slog.New(slog.DiscardHandler), Group: effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	rig.engines[spec.name] = caller
	return rig
}

func makeGroupCaller(t *testing.T, spec groupSpec) *effectrt.Definition {
	t.Helper()
	steps := make([]string, len(spec.keys))
	for i, key := range spec.keys {
		if spec.kind == "relink" {
			steps[i] = fmt.Sprintf(`{"key":%q,"signal":{"signal":"relink","key":%q,"ticket":%q,"to":"OPS-40","episode":"42","from":%q,"by":"tester","reply_key":event.data.key}}`, key, key, spec.ticket, spec.from)
		} else {
			steps[i] = fmt.Sprintf(`{"key":%q,"signal":{"signal":"close","key":%q,"ticket":%q,"episode":"42","from":%q,"reply_key":event.data.key}}`, key, key, spec.ticket, spec.from)
		}
	}
	write := ""
	if len(spec.write) > 0 {
		calls := make([]string, len(spec.write))
		for i, operation := range spec.write {
			slot := "write_state"
			args := fmt.Sprintf(`{"issue":%q,"state":"Done"}`, spec.ticket)
			if operation == "link_issues" {
				slot = "write_link"
				args = fmt.Sprintf(`{"issue":%q,"other":"OPS-40","link_type":"duplicates"}`, spec.ticket)
			}
			calls[i] = fmt.Sprintf(`{"slot":%q,"target":%q,"args":%s,"timeout":duration("1m")}`, slot, "youtrack."+operation, args)
		}
		write = `,"write":[` + strings.Join(calls, ",") + `]`
	}
	start := fmt.Sprintf(`{"state":"ready","data":{},"group":{"op":"grp:"+sha256(%q+event.data.key).substring(0,32)+":"+event.id,"kind":%q,"ticket":%q,"steps":[%s],"step_wait":duration("1m")%s}}`,
		spec.name+"\n", spec.kind, spec.ticket, strings.Join(steps, ","), write)
	yaml := fmt.Sprintf(`kind: process
name: %s
initial: ready
start:
  - subject: aegis.test.group
    key: 'event.data.key'
signals:
  - subject: aegis.sig.%s
    key: 'has(event.data.reply_key) && type(event.data.reply_key) == string ? event.data.reply_key : event.data.key'
targets: [youtrack.set_state, youtrack.link_issues]
max_slots: 4
states:
  ready: {}
  done:
    terminal: true
transitions:
  start: >-
    %s
  group: >-
    {"state":"done","data":{},"result":{"outcome":event.data.outcome,"done":has(event.data.done) ? event.data.done : [],"failed_step":has(event.data.failed_step) ? event.data.failed_step : "","reason":has(event.data.reason) ? event.data.reason : "","not_undone":has(event.data.not_undone) ? event.data.not_undone : []}}
`, spec.name, spec.name, start)
	definition, err := effectrt.ParseDefinition([]byte(yaml), "group-caller-test.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return definition
}

func (r *groupRig) Publish(_ context.Context, publication effectrt.Publication) error {
	publication.Data = bytes.Clone(publication.Data)
	r.queue = append(r.queue, publication)
	r.attempts = append(r.attempts, publication)
	return nil
}

func (r *groupRig) start(key string) error {
	data, _ := json.Marshal(map[string]any{"key": key})
	r.sequence++
	return r.engines[r.spec.name].Handle(context.Background(), effectrt.Delivery{
		Type: r.spec.name, Subject: "aegis.test.group", Data: data, MsgID: "event-" + key,
		Seq: r.sequence, StreamTime: r.now,
	})
}

func (r *groupRig) drain() error {
	for steps := 0; len(r.queue) > 0; steps++ {
		if steps > 1000 {
			return errors.New("group message router did not become idle")
		}
		publication := r.queue[0]
		r.queue = r.queue[1:]
		var payload map[string]any
		_ = json.Unmarshal(publication.Data, &payload)
		key, _ := payload["key"].(string)
		if key == r.spec.dropKey && strings.HasSuffix(publication.MsgID, ":do") {
			continue
		}
		if strings.HasSuffix(publication.MsgID, ":undo") && strings.Contains(publication.MsgID, ":"+r.spec.dropUndo+":undo") {
			continue
		}
		if key == r.spec.overrideKey && strings.HasSuffix(publication.MsgID, ":do") {
			answer := map[string]any{
				"signal": r.spec.kind + "_result", "outcome": "rejected", "status": "rejected", "reason": "conflict",
				"key": key, "reply_key": payload["reply_key"], "op": payload["op"], "link": "link." + key,
			}
			data, _ := json.Marshal(answer)
			if err := r.deliver(effectrt.Publication{Subject: "aegis.sig." + r.spec.name, MsgID: "override-conflict", Data: data}); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(publication.Subject, "aegis.cmd.") {
			if err := r.answerCommand(publication); err != nil {
				return err
			}
			continue
		}
		if err := r.deliver(publication); err != nil {
			return err
		}
	}
	return nil
}

func (r *groupRig) deliver(publication effectrt.Publication) error {
	var engine *effectrt.Engine
	switch publication.Subject {
	case "aegis.sig.link":
		engine = r.engines["link"]
	case "aegis.sig." + r.spec.name:
		engine = r.engines[r.spec.name]
	case "aegis.res." + r.spec.name:
		engine = r.engines[r.spec.name]
	case "aegis.link", "aegis.res.ticket":
		engine = r.engines["ticket"]
	case "aegis.alert":
		engine = r.engines["link"]
	default:
		return nil
	}
	if engine == nil {
		return nil
	}
	r.sequence++
	data := publication.Data
	return engine.Handle(context.Background(), effectrt.Delivery{
		Subject: publication.Subject, Data: data, MsgID: publication.MsgID,
		Seq: r.sequence, StreamTime: r.now, Headers: publication.Headers,
	})
}

func (r *groupRig) answerCommand(publication effectrt.Publication) error {
	var command effectrt.Command
	if err := json.Unmarshal(publication.Data, &command); err != nil {
		return err
	}
	status := "ok"
	var resultError *effectrt.Error
	if r.spec.failWrite[command.Op] {
		status = "failed"
		resultError = &effectrt.Error{Class: "permanent", Code: "operation_failed"}
	}
	result := effectrt.Result{
		V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey, Corr: command.Corr,
		Target: command.Target, Op: command.Op, Caller: command.Caller, Status: status,
		Output: map[string]any{"outcome": "ok", "issue": "OPS-1"}, Error: resultError,
		Attempts: 1, FinishedAt: r.now.UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return r.deliver(effectrt.Publication{Subject: command.ReplyTo, MsgID: "res:" + command.CmdID, Data: data})
}

func (r *groupRig) fireGroupTimer() bool {
	for id, timer := range r.timers {
		if !strings.Contains(string(timer.Data), "group:") {
			continue
		}
		delete(r.timers, id)
		r.sequence++
		if err := r.engines[r.spec.name].Handle(context.Background(), effectrt.Delivery{
			Type: r.spec.name, Subject: timer.Subject, Data: timer.Data, MsgID: timer.MsgID,
			Seq: r.sequence, StreamTime: r.now, Headers: timer.Headers,
		}); err != nil {
			r.t.Fatal(err)
		}
		if err := r.drain(); err != nil {
			r.t.Fatal(err)
		}
		return true
	}
	return false
}

func (r *groupRig) seedLink(key, state, ticket string) {
	data := map[string]any{
		"link": "link." + key, "episode": "42", "ticket": ticket,
		"opened_seq": 42, "last_seq": 42, "members": 1,
	}
	record := effectrt.Record{
		Type: "link", PID: effectrt.ProcessID("link", key), Key: key,
		Status: "running", State: state, Data: data, StartAt: r.now,
		Slots: map[string]*effectrt.Slot{}, Timers: map[string]*effectrt.Timer{},
		Pending: []effectrt.PendingItem{}, EventIDs: []string{},
		Foreign: map[string]json.RawMessage{
			"state":   json.RawMessage(fmt.Sprintf("%q", state)),
			"ticket":  json.RawMessage(fmt.Sprintf("%q", ticket)),
			"episode": json.RawMessage(`"42"`),
		},
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.data.Create(context.Background(), "link."+key, encoded); err != nil {
		r.t.Fatal(err)
	}
}

func (r *groupRig) linkState(key string) (string, string) {
	entry, err := r.data.Get(context.Background(), "link."+key)
	if err != nil {
		r.t.Fatal(err)
	}
	var record map[string]any
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		r.t.Fatal(err)
	}
	state, _ := record["state"].(string)
	ticket, _ := record["ticket"].(string)
	return state, ticket
}

func (r *groupRig) callerResult(key string) map[string]any {
	pid := effectrt.ProcessID(r.spec.name, key)
	entry, err := r.proc.Get(context.Background(), "proc."+r.spec.name+"."+pid)
	if err != nil {
		r.t.Fatal(err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		r.t.Fatal(err)
	}
	return record.Result
}

func (r *groupRig) count(subject string) int {
	count := 0
	for _, publication := range r.attempts {
		if publication.Subject == subject {
			count++
		}
	}
	return count
}

func (r *groupRig) countSuffix(suffix string) int {
	count := 0
	for _, publication := range r.attempts {
		if strings.HasSuffix(publication.MsgID, suffix) {
			count++
		}
	}
	return count
}

func (r *groupRig) halt() effectrt.HaltState { return r.halts.State(r.spec.name) }

var _ effectrt.Publisher = (*groupRig)(nil)
var _ store.Store = (*memoryStore)(nil)
