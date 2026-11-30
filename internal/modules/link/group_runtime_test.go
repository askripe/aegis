package link

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

type runtimeGroupPublisher struct {
	base     *capturePublisher
	steps    []string
	ownerKey string
}

func (p *runtimeGroupPublisher) Publish(ctx context.Context, publication effectrt.Publication) error {
	if publication.Subject == "aegis.sig.link" {
		var data map[string]any
		if err := json.Unmarshal(publication.Data, &data); err != nil {
			return err
		}
		parts := strings.Split(publication.MsgID, ":")
		if len(parts) >= 3 {
			index, err := strconv.Atoi(parts[len(parts)-2])
			if err != nil || index < 0 || index >= len(p.steps) {
				return fmt.Errorf("invalid group step message id %q", publication.MsgID)
			}
			data["key"] = p.steps[index]
			action := parts[len(parts)-1]
			if action == "commit" || action == "undo" {
				data["signal"] = action
				data["from"] = "closure"
			}
			data["reply_key"] = p.ownerKey
			raw, err := json.Marshal(data)
			if err != nil {
				return err
			}
			publication.Data = raw
		}
	}
	return p.base.Publish(ctx, publication)
}

type runtimeGroupFlow struct {
	t         *testing.T
	rig       *linkRig
	owner     *effectrt.Engine
	link      *effectrt.Engine
	publisher *runtimeGroupPublisher
	halts     *effectrt.HaltSet
	cursor    int
	runKey    string
}

func newRuntimeGroupFlow(t *testing.T, steps []string) *runtimeGroupFlow {
	t.Helper()
	rig := newLinkRig(t)
	halts := effectrt.NewHaltSet()
	capture := &capturePublisher{}
	publisher := &runtimeGroupPublisher{base: capture, steps: steps}
	ownerDef := runtimeOwnerDefinition(t, steps)
	owner, err := effectrt.New(ownerDef, effectrt.Dependencies{
		Proc: rig.proc, Data: rig.data, Catalog: rig.catalog, Publisher: publisher,
		Scheduler: SchedulerFuncs{ArmFunc: rig.scheduler.arm, CancelFunc: rig.scheduler.cancel},
		Clock:     func() time.Time { return rig.now }, Halts: halts,
		Group: effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	link, err := effectrt.New(rig.def, effectrt.Dependencies{
		Proc: rig.proc, Data: rig.data, Catalog: rig.catalog, Publisher: publisher,
		Scheduler: SchedulerFuncs{ArmFunc: rig.scheduler.arm, CancelFunc: rig.scheduler.cancel},
		Clock:     func() time.Time { return rig.now }, Logger: nil, Halts: halts,
		Group: effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &runtimeGroupFlow{t: t, rig: rig, owner: owner, link: link, publisher: publisher, halts: halts}
}

func runtimeOwnerDefinition(t *testing.T, steps []string) *effectrt.Definition {
	t.Helper()
	stepValues := make([]map[string]any, len(steps))
	for i, hash := range steps {
		stepValues[i] = map[string]any{"key": hash, "signal": map[string]any{
			"signal": "close", "from": "closure", "ticket": "SRE-40", "episode": "42",
		}}
	}
	encodedSteps, err := json.Marshal(stepValues)
	if err != nil {
		t.Fatal(err)
	}
	start := `{"state":"running","data":{},"group":{"op":"grp:" + sha256("closure\n" + event.data.key).substring(0, 32) + ":" + event.id,"kind":"close","ticket":"SRE-40","steps":` + string(encodedSteps) + `,"step_wait":"1m"}}`
	yaml := `kind: process
name: closure
initial: idle
start:
  - subject: aegis.test.closure
    key: event.data.key
signals:
  - subject: aegis.sig.closure
    key: event.data.reply_key
max_slots: 4
max_lifetime: 1h
max_transitions: 1000
targets: []
states:
  idle: {}
  running: {}
transitions:
  start: ` + strconv.Quote(start) + `
  group: '{"state":"running","data":data,"note":event.data.outcome}'
`
	def, err := effectrt.ParseDefinition([]byte(yaml), "runtime-group-owner.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return def
}

func (f *runtimeGroupFlow) start(runKey string) error {
	f.runKey = runKey
	f.publisher.ownerKey = runKey
	raw, _ := json.Marshal(map[string]any{"key": runKey})
	if err := f.owner.Handle(context.Background(), effectrt.Delivery{
		Type: "closure", Subject: "aegis.test.closure", Data: raw, MsgID: runKey, Seq: 1,
		StreamTime: f.rig.now,
	}); err != nil {
		return err
	}
	return f.drive()
}

func (f *runtimeGroupFlow) drive() error {
	for {
		all := f.publisher.base.all()
		if f.cursor >= len(all) {
			return nil
		}
		item := all[f.cursor]
		f.cursor++
		delivery := effectrt.Delivery{Subject: item.subject, Data: item.raw, MsgID: item.msgID, Seq: uint64(f.cursor), StreamTime: f.rig.now}
		var err error
		switch item.subject {
		case "aegis.sig.link":
			var payload map[string]any
			if err := json.Unmarshal(item.raw, &payload); err != nil {
				return err
			}
			hash, _ := payload["key"].(string)
			err = f.rig.signal(f.t, f.link, item.msgID, hash, payload)
		case "aegis.sig.closure":
			delivery.Type = "closure"
			err = f.owner.Handle(context.Background(), delivery)
		}
		if err != nil {
			return err
		}
	}
}

func (f *runtimeGroupFlow) fireLatestGroupTimer() error {
	f.rig.scheduler.mu.Lock()
	var timer *effectrt.Timer
	for i := len(f.rig.scheduler.armed) - 1; i >= 0; i-- {
		candidate := f.rig.scheduler.armed[i]
		if strings.HasPrefix(candidate.Name, "group:") {
			copy := candidate
			timer = &copy
			break
		}
	}
	f.rig.scheduler.mu.Unlock()
	if timer == nil {
		return errors.New("no group timer armed")
	}
	payload, _ := json.Marshal(map[string]any{
		"v": 1, "kind": "timer", "timer_id": timer.TimerID, "name": timer.Name,
		"pid": effectrt.ProcessID("closure", f.runKey), "type": "closure", "gen": timer.Gen, "due": timer.Due,
	})
	if err := f.owner.Handle(context.Background(), effectrt.Delivery{
		Type: "closure", Subject: "aegis.timer.closure", Data: payload,
		MsgID: "timer:" + timer.TimerID, Seq: 1, StreamTime: timer.Due,
	}); err != nil {
		return err
	}
	return f.drive()
}

func requireRuntimeGroup(t *testing.T, flow *runtimeGroupFlow, runKey, outcome string) map[string]any {
	t.Helper()
	record := flow.rig.proc.getJSON(t, "proc.closure."+effectrt.ProcessID("closure", runKey))
	groups := record["data"].(map[string]any)["groups"].(map[string]any)
	if len(groups) != 1 {
		t.Fatalf("owner groups = %+v, want one", groups)
	}
	for _, raw := range groups {
		group := raw.(map[string]any)
		if group["outcome"] != outcome {
			t.Fatalf("owner group = %+v, want outcome %s", group, outcome)
		}
		return group
	}
	t.Fatal("unreachable")
	return nil
}

func TestRuntimeGroup91A(t *testing.T) {
	t.Run("serial close and commit through effectrt", func(t *testing.T) {
		flow := newRuntimeGroupFlow(t, []string{"H", "K"})
		for _, hash := range []string{"H", "K"} {
			flow.rig.seedLink(t, hash, "open", "42", "SRE-40", 42, 1)
		}
		if err := flow.start("commit-run"); err != nil {
			t.Fatal(err)
		}
		for _, hash := range []string{"H", "K"} {
			requireRecordState(t, flow.rig.data, "link."+hash, "closed", "42")
		}
		closed := requireSubjects(t, flow.publisher.base, "aegis.ticket.closed", 2)
		for _, event := range closed {
			if event.data["ticket"] != "SRE-40" || event.data["episode"] != "42" {
				t.Fatalf("wrong committed event: %+v", event)
			}
		}
		var actions []string
		for _, item := range flow.publisher.base.all() {
			if item.subject == "aegis.sig.link" {
				parts := strings.Split(item.msgID, ":")
				actions = append(actions, parts[len(parts)-1]+":"+item.data["key"].(string))
			}
		}
		want := []string{"do:H", "do:K", "commit:H", "commit:K"}
		if strings.Join(actions, ",") != strings.Join(want, ",") {
			t.Fatalf("group action order = %v, want %v", actions, want)
		}
	})

	t.Run("stale close is skipped and only done link commits", func(t *testing.T) {
		flow := newRuntimeGroupFlow(t, []string{"H", "K"})
		flow.rig.seedLink(t, "H", "open", "42", "SRE-40", 42, 1)
		flow.rig.seedLink(t, "K", "open", "42", "SRE-12", 42, 1)
		if err := flow.start("stale-skip"); err != nil {
			t.Fatal(err)
		}
		requireRecordState(t, flow.rig.data, "link.H", "closed", "42")
		peer := requireRecordState(t, flow.rig.data, "link.K", "open", "42")
		if peer["ticket"] != "SRE-12" {
			t.Fatalf("stale link changed ticket: %+v", peer)
		}
		closed := requireSubjects(t, flow.publisher.base, "aegis.ticket.closed", 1)
		if closed[0].data["link"] != "link.H" {
			t.Fatalf("committed event names stale link: %+v", closed[0])
		}
		group := requireRuntimeGroup(t, flow, "stale-skip", "committed")
		steps := group["steps"].([]any)
		if steps[0].(map[string]any)["status"] != "done" || steps[1].(map[string]any)["status"] != "skipped" ||
			steps[1].(map[string]any)["reason"] != "stale" {
			t.Fatalf("stale group steps = %+v", steps)
		}
		var actions []string
		for _, item := range flow.publisher.base.all() {
			if item.subject == "aegis.sig.link" {
				parts := strings.Split(item.msgID, ":")
				actions = append(actions, parts[len(parts)-1]+":"+item.data["key"].(string))
			}
		}
		if strings.Join(actions, ",") != "do:H,do:K,commit:H" {
			t.Fatalf("stale group action order = %v", actions)
		}
	})

	t.Run("every closed step skips without commit or closed event", func(t *testing.T) {
		flow := newRuntimeGroupFlow(t, []string{"K"})
		flow.rig.seedLink(t, "K", "closed", "42", "SRE-40", 42, 1)
		if err := flow.start("closed-skip"); err != nil {
			t.Fatal(err)
		}
		requireRecordState(t, flow.rig.data, "link.K", "closed", "42")
		requireSubjects(t, flow.publisher.base, "aegis.ticket.closed", 0)
		group := requireRuntimeGroup(t, flow, "closed-skip", "skipped")
		if group["reason"] != "closed" {
			t.Fatalf("all-skipped reason = %+v", group)
		}
		steps := group["steps"].([]any)
		if len(steps) != 1 || steps[0].(map[string]any)["status"] != "skipped" || steps[0].(map[string]any)["reason"] != "closed" {
			t.Fatalf("all-skipped steps = %+v", steps)
		}
		for _, item := range flow.publisher.base.all() {
			if item.subject == "aegis.sig.link" && !strings.HasSuffix(item.msgID, ":do") {
				t.Fatalf("all-skipped group sent commit or undo: %+v", item)
			}
		}
	})

	t.Run("reverse compensation halt and resume", func(t *testing.T) {
		flow := newRuntimeGroupFlow(t, []string{"H", "K", "M"})
		for _, hash := range []string{"H", "K"} {
			flow.rig.seedLink(t, hash, "open", "42", "SRE-40", 42, 1)
		}
		for run := 1; run <= 3; run++ {
			if err := flow.start("compensate-" + strconv.Itoa(run)); err != nil {
				t.Fatal(err)
			}
			if err := flow.fireLatestGroupTimer(); err != nil {
				t.Fatal(err)
			}
			if err := flow.fireLatestGroupTimer(); err != nil {
				t.Fatal(err)
			}
			for _, hash := range []string{"H", "K"} {
				requireRecordState(t, flow.rig.data, "link."+hash, "open", "42")
			}
			requireSubjects(t, flow.publisher.base, "aegis.ticket.closed", 0)
		}
		state := flow.halts.State("closure")
		if !state.Halted || state.Failures != 3 {
			t.Fatalf("halt state = %+v", state)
		}
		if err := flow.start("held-after-halt"); !errors.Is(err, effectrt.ErrHalted) {
			t.Fatalf("start after third failure = %v, want ErrHalted", err)
		}
		if err := flow.rig.alert(t, flow.link, "link-during-halt-900", 900, alertEvent("OtherAlert", "firing", 0)); err != nil {
			t.Fatalf("link was halted with closure: %v", err)
		}
		var undoOrder []string
		for _, item := range flow.publisher.base.all() {
			if item.subject == "aegis.sig.link" && strings.HasSuffix(item.msgID, ":undo") && item.data["op"] != nil {
				undoOrder = append(undoOrder, item.data["key"].(string))
			}
		}
		if len(undoOrder) < 2 || undoOrder[0] != "K" || undoOrder[1] != "H" {
			t.Fatalf("undo order = %v, want K then H", undoOrder)
		}
		if err := effectrt.ResumeModule(context.Background(), flow.rig.catalog, flow.publisher, flow.halts, "closure", "resume-1", effectrt.ForceValues{}); err != nil {
			t.Fatal(err)
		}
		if flow.halts.Halted("closure") {
			t.Fatal("resume did not clear the halt")
		}
		requests := requireSubjects(t, flow.publisher.base, "aegis.reconcile.request", 1)
		if requests[0].data["scope"] != "all" || requests[0].data["mode"] != "force" {
			t.Fatalf("resume reconciliation = %+v", requests[0])
		}
		if err := flow.start("after-resume"); err != nil {
			t.Fatal(err)
		}
		if err := flow.fireLatestGroupTimer(); err != nil {
			t.Fatal(err)
		}
		if err := flow.fireLatestGroupTimer(); err != nil {
			t.Fatal(err)
		}
		if flow.halts.State("closure").Failures != 1 {
			t.Fatalf("post-resume counter = %+v", flow.halts.State("closure"))
		}
	})
}
