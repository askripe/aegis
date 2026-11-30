package effectrt

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func groupYAML(kind string, steps []string, write []string) string {
	stepJSON := []string{}
	for _, key := range steps {
		stepJSON = append(stepJSON, fmt.Sprintf(`{"key":%q,"signal":{"key":%q,"ticket":event.data.ticket,"new_ticket":event.data.new_ticket}}`, key, key))
	}
	group := fmt.Sprintf(`"op":"grp:"+sha256("closure\n"+event.data.ticket).substring(0,32)+":"+event.id,"kind":%q,"ticket":event.data.ticket,"steps":[%s]`, kind, strings.Join(stepJSON, ","))
	if len(write) != 0 {
		group += `,"write":[` + strings.Join(write, ",") + `]`
	}
	return `kind: process
name: closure
initial: idle
start: [{subject: aegis.ticket, key: 'data.ticket'}]
signals: [{subject: aegis.sig.closure, key: 'data.ticket'}]
targets: [youtrack.set_state, youtrack.link_issues]
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
states:
  idle: {}
  working: {}
  done: {terminal: true}
transitions:
  start: '{"state":"working","group":{` + group + `}}'
  signal: '{"state":"working"}'
  group: '{"state":"working","data":{"groups":data.groups,"last":event.data}}'
  result: '{"state":"working"}'`
}

const (
	writeSetState = `{"slot":"group","target":"youtrack.set_state","args":{"issue":"SRE-40","state":"Done"},"timeout":"1m"}`
	writeLink     = `{"slot":"group","target":"youtrack.link_issues","args":{"issue":"SRE-12","other":"SRE-7","link_type":"duplicates"},"timeout":"1m"}`
	writeSecond   = `{"slot":"group","target":"youtrack.set_state","args":{"issue":"SRE-12","state":"Duplicate"},"timeout":"1m"}`
)

type linkState struct {
	Ticket string
	Open   bool
	Op     string
}

type groupHarness struct {
	r        *rig
	op       string
	kind     string
	ticket   string
	steps    []string
	links    map[string]*linkState
	ytWrites []Command
}

func newGroupHarness(t *testing.T, kind string, steps []string, write []string) *groupHarness {
	r := newRig(t, groupYAML(kind, steps, write))
	h := &groupHarness{r: r, kind: kind, steps: append([]string(nil), steps...), links: map[string]*linkState{}}
	for _, key := range steps {
		h.links[key] = &linkState{Ticket: "SRE-12", Open: true}
	}
	r.publisher.hook = h.observe
	return h
}

func (h *groupHarness) stepIndex(msgID, verb string) int {
	var index int
	if _, err := fmt.Sscanf(msgID, "grp:"+h.op+":%d:"+verb, &index); err != nil || index < 0 || index >= len(h.steps) {
		return -1
	}
	return index
}

func (h *groupHarness) observe(publication Publication) error {
	if publication.Subject != "aegis.sig.link" {
		return nil
	}
	var payload map[string]any
	_ = json.Unmarshal(publication.Data, &payload)
	key, _ := payload["key"].(string)
	verb := ""
	switch {
	case strings.HasSuffix(publication.MsgID, ":do"):
		verb = "do"
	case strings.HasSuffix(publication.MsgID, ":undo"):
		verb = "undo"
		if key == "" {
			if index := h.stepIndex(publication.MsgID, "undo"); index >= 0 {
				key = h.steps[index]
			}
		}
	case strings.HasSuffix(publication.MsgID, ":commit"):
		verb = "commit"
		if index := h.stepIndex(publication.MsgID, "commit"); index >= 0 {
			key = h.steps[index]
		}
	}
	if key == "" || h.links[key] == nil {
		return nil
	}
	switch verb {
	case "do":
		h.links[key].Open = false
		h.links[key].Op = h.op
		if h.kind == "relink" {
			h.links[key].Ticket = "SRE-40"
		}
	case "undo":
		h.links[key].Open = true
		h.links[key].Ticket = "SRE-12"
		h.links[key].Op = ""
	case "commit":
		h.links[key].Op = ""
		h.links[key].Open = h.kind == "relink"
		if h.kind == "relink" {
			h.links[key].Ticket = "SRE-40"
		}
	}
	return nil
}

func startGroupOperation(t *testing.T, h *groupHarness, ticket, msgID string) string {
	t.Helper()
	h.ticket = ticket
	h.op = "grp:" + ProcessID("closure", ticket) + ":" + msgID
	startEvent(t, h.r.engine, ticket, msgID, map[string]any{"new_ticket": "SRE-40"})
	return h.op
}

func answerGroup(t *testing.T, h *groupHarness, op, key, status, reason string, seq uint64) {
	t.Helper()
	payload := map[string]any{"ticket": h.ticket, "op": op, "key": key, "status": status}
	if reason != "" {
		payload["reason"] = reason
	}
	if err := h.r.engine.Handle(context.Background(), Delivery{Subject: "aegis.sig.closure", Data: mustJSONDirect(payload), MsgID: fmt.Sprintf("answer:%d", seq), Seq: seq}); err != nil {
		t.Fatal(err)
	}
}

func fireGroupWait(t *testing.T, h *groupHarness, op string) {
	t.Helper()
	timers, _ := h.r.scheduler.snapshot()
	var selected Timer
	for _, timer := range timers {
		if timer.Name == "group:"+op {
			selected = timer
		}
	}
	if selected.TimerID == "" {
		t.Fatal("group wait timer is absent")
	}
	if err := h.r.engine.Handle(context.Background(), timerDelivery(t, h.r, selected)); err != nil {
		t.Fatal(err)
	}
}

func groupPublications(h *groupHarness, suffix string) []Publication {
	out := []Publication{}
	for _, publication := range h.r.publisher.bySubject("aegis.sig.link") {
		if strings.HasSuffix(publication.MsgID, suffix) {
			out = append(out, publication)
		}
	}
	return out
}

func lastGroupEvent(t *testing.T, h *groupHarness, op string) map[string]any {
	t.Helper()
	record := currentRecord(t, h.r, h.ticket)
	last, _ := record.Data["last"].(map[string]any)
	if last == nil {
		t.Fatalf("group final event absent for %s: record=%#v logs=%s", op, record, h.r.logger.String())
	}
	return last
}

func TestEFR28AllOrNothingGroupOperation(t *testing.T) {
	t.Run("All links close", func(t *testing.T) {
		h := newGroupHarness(t, "close", []string{"K", "H"}, nil)
		op := startGroupOperation(t, h, "SRE-40", "g1")
		if got := groupPublications(h, ":do"); len(got) != 1 || got[0].MsgID != "grp:"+op+":0:do" {
			t.Fatalf("first step %#v", got)
		}
		answerGroup(t, h, op, "K", "closed", "", 1)
		if got := groupPublications(h, ":do"); len(got) != 2 || got[1].MsgID != "grp:"+op+":1:do" {
			t.Fatalf("second step did not follow first: %#v", got)
		}
		answerGroup(t, h, op, "H", "closed", "", 2)
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "committed" || fmt.Sprint(last["done"]) != "[K H]" || len(groupPublications(h, ":commit")) != 2 {
			t.Fatalf("group outcome %#v commits %#v", last, groupPublications(h, ":commit"))
		}
		if h.links["K"].Open || h.links["H"].Open {
			t.Fatal("links were not closed together")
		}
		if len(h.r.groupOutcomes) != 1 || h.r.groupOutcomes[0] != "closure:close:committed" {
			t.Fatalf("group metrics %v", h.r.groupOutcomes)
		}
	})
	t.Run("One link fails and compensation reopens", func(t *testing.T) {
		h := newGroupHarness(t, "close", []string{"K", "H", "M"}, nil)
		op := startGroupOperation(t, h, "SRE-40", "g2")
		answerGroup(t, h, op, "K", "closed", "", 1)
		answerGroup(t, h, op, "H", "closed", "", 2)
		fireGroupWait(t, h, op) // resend M
		fireGroupWait(t, h, op) // no_answer
		if got := groupPublications(h, ":undo"); len(got) != 1 || got[0].MsgID != "grp:"+op+":1:undo" {
			t.Fatalf("reverse undo did not start at H: %#v", got)
		}
		answerGroup(t, h, op, "H", "undone", "", 3)
		answerGroup(t, h, op, "K", "undone", "", 4)
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "compensated" || last["failed_step"] != "M" || last["reason"] != "no_answer" {
			t.Fatalf("compensation outcome %#v", last)
		}
		if len(groupPublications(h, ":commit")) != 0 || !h.links["K"].Open || !h.links["H"].Open {
			t.Fatal("failed group committed or left links closed")
		}
	})
	t.Run("Unanswered undo ends compensation failed", func(t *testing.T) {
		h := newGroupHarness(t, "close", []string{"K", "H"}, nil)
		op := startGroupOperation(t, h, "SRE-40", "g3")
		answerGroup(t, h, op, "K", "closed", "", 1)
		answerGroup(t, h, op, "H", "rejected", "fatal", 2)
		fireGroupWait(t, h, op)
		fireGroupWait(t, h, op)
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "compensation_failed" || fmt.Sprint(last["not_undone"]) != "[K]" {
			t.Fatalf("unanswered undo outcome %#v", last)
		}
	})
	t.Run("Stale link is skipped", func(t *testing.T) {
		h := newGroupHarness(t, "close", []string{"K", "H"}, nil)
		op := startGroupOperation(t, h, "SRE-40", "g4")
		answerGroup(t, h, op, "K", "closed", "", 1)
		answerGroup(t, h, op, "H", "rejected", "stale", 2)
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "committed" || fmt.Sprint(last["skipped"]) != "[H]" || len(groupPublications(h, ":commit")) != 1 {
			t.Fatalf("stale skip outcome %#v", last)
		}
	})
	t.Run("Relink of two links compensates in reverse", func(t *testing.T) {
		h := newGroupHarness(t, "relink", []string{"A", "B"}, nil)
		op := startGroupOperation(t, h, "SRE-12", "g5")
		answerGroup(t, h, op, "A", "relinked", "", 1)
		answerGroup(t, h, op, "B", "rejected", "conflict", 2)
		answerGroup(t, h, op, "A", "undone", "", 3)
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "compensated" || h.links["A"].Ticket != "SRE-12" || !h.links["A"].Open {
			t.Fatalf("relink compensation %#v links %#v", last, h.links["A"])
		}
	})
	t.Run("Close write fails finally", func(t *testing.T) {
		h := newGroupHarness(t, "close", []string{"K"}, []string{writeSetState})
		op := startGroupOperation(t, h, "SRE-40", "g6")
		answerGroup(t, h, op, "K", "closed", "", 1)
		writes := h.r.publisher.bySubject("aegis.cmd.youtrack.set_state")
		if len(writes) != 1 || writes[0].MsgID != "grp:"+op+":w0" {
			t.Fatalf("group write publication = %#v, want message id grp:%s:w0", writes, op)
		}
		command := latestCommand(t, h.r)
		if err := respondToCommand(t, h.r.engine, command, "failed", 2); err != nil {
			t.Fatal(err)
		}
		answerGroup(t, h, op, "K", "undone", "", 3)
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "compensated" || last["failed_step"] != "write" || len(groupPublications(h, ":commit")) != 0 || !h.links["K"].Open {
			t.Fatalf("write failure outcome %#v", last)
		}
		if len(h.r.publisher.bySubject("aegis.ticket.closed")) != 0 {
			t.Fatal("ticket close event escaped before group commit")
		}
	})
	t.Run("Relink write fails before later item", func(t *testing.T) {
		h := newGroupHarness(t, "relink", []string{"A", "B"}, []string{writeLink, writeSecond})
		op := startGroupOperation(t, h, "SRE-12", "g7")
		answerGroup(t, h, op, "A", "relinked", "", 1)
		answerGroup(t, h, op, "B", "relinked", "", 2)
		if err := respondToCommand(t, h.r.engine, latestCommand(t, h.r), "failed", 3); err != nil {
			t.Fatal(err)
		}
		answerGroup(t, h, op, "B", "undone", "", 4)
		answerGroup(t, h, op, "A", "undone", "", 5)
		if len(h.r.publisher.bySubject("aegis.cmd.youtrack.set_state")) != 0 {
			t.Fatal("later write was published after failure")
		}
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "compensated" || h.links["A"].Ticket != "SRE-12" || h.links["B"].Ticket != "SRE-12" || len(groupPublications(h, ":commit")) != 0 {
			t.Fatalf("relink write compensation %#v", last)
		}
	})
	t.Run("Write failure after written item preserves external write", func(t *testing.T) {
		h := newGroupHarness(t, "relink", []string{"A"}, []string{writeLink, writeSecond})
		op := startGroupOperation(t, h, "SRE-12", "g8")
		answerGroup(t, h, op, "A", "relinked", "", 1)
		first := latestCommand(t, h.r)
		if err := respondToCommand(t, h.r.engine, first, "ok", 2); err != nil {
			t.Fatal(err)
		}
		h.ytWrites = append(h.ytWrites, first)
		if err := respondToCommand(t, h.r.engine, latestCommand(t, h.r), "failed", 3); err != nil {
			t.Fatal(err)
		}
		answerGroup(t, h, op, "A", "undone", "", 4)
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "compensation_failed" || last["failed_step"] != "write" || len(h.ytWrites) != 1 {
			t.Fatalf("partial write outcome %#v", last)
		}
		notUndone, _ := last["not_undone"].([]any)
		if len(notUndone) != 1 {
			t.Fatalf("not_undone %#v", last["not_undone"])
		}
		entry := notUndone[0].(map[string]any)
		if entry["item"] != "write:0" || entry["target"] != "youtrack.link_issues" {
			t.Fatalf("written residue %#v", entry)
		}
	})
	t.Run("Every step skipped performs no write", func(t *testing.T) {
		h := newGroupHarness(t, "close", []string{"K"}, []string{writeSetState})
		op := startGroupOperation(t, h, "SRE-40", "g9")
		answerGroup(t, h, op, "K", "rejected", "closed", 1)
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "skipped" || last["reason"] != "closed" || len(h.r.publisher.bySubject("aegis.cmd.youtrack.set_state")) != 0 {
			t.Fatalf("all-skipped outcome %#v", last)
		}
	})
	t.Run("Two links relink and commit after final write", func(t *testing.T) {
		h := newGroupHarness(t, "relink", []string{"A", "B"}, []string{writeLink})
		op := startGroupOperation(t, h, "SRE-12", "g10")
		answerGroup(t, h, op, "A", "relinked", "", 1)
		answerGroup(t, h, op, "B", "relinked", "", 2)
		if err := respondToCommand(t, h.r.engine, latestCommand(t, h.r), "ok", 3); err != nil {
			t.Fatal(err)
		}
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "committed" || h.links["A"].Ticket != "SRE-40" || h.links["B"].Ticket != "SRE-40" || len(groupPublications(h, ":commit")) != 2 {
			t.Fatalf("relink commit %#v", last)
		}
	})
	t.Run("Group write deadline compensates instead of ordinary result transition", func(t *testing.T) {
		h := newGroupHarness(t, "close", []string{"K"}, []string{writeSetState})
		op := startGroupOperation(t, h, "SRE-40", "write-deadline")
		answerGroup(t, h, op, "K", "closed", "", 1)
		timers, _ := h.r.scheduler.snapshot()
		var deadline Timer
		for _, timer := range timers {
			if timer.Name == "slot:group" {
				deadline = timer
			}
		}
		if deadline.TimerID == "" {
			t.Fatal("group write deadline is absent")
		}
		if err := h.r.engine.Handle(context.Background(), timerDelivery(t, h.r, deadline)); err != nil {
			t.Fatal(err)
		}
		undos := groupPublications(h, ":undo")
		if len(undos) != 1 || undos[0].MsgID != "grp:"+op+":0:undo" {
			t.Fatalf("expired write did not start compensation: %#v", undos)
		}
		answerGroup(t, h, op, "K", "undone", "", 2)
		last := lastGroupEvent(t, h, op)
		if last["outcome"] != "compensated" || last["failed_step"] != "write" || last["reason"] != "expired.expired" {
			t.Fatalf("expired write outcome %#v", last)
		}
		if len(groupPublications(h, ":commit")) != 0 || !h.links["K"].Open {
			t.Fatal("expired write committed or left link closed")
		}
	})
	t.Run("Crash after group signal publish replays pending before answer", func(t *testing.T) {
		h := newGroupHarness(t, "close", []string{"K", "H"}, nil)
		h.ticket = "SRE-40"
		h.op = "grp:" + ProcessID("closure", h.ticket) + ":group-crash"
		attempts := []string{}
		originalHook := h.r.publisher.hook
		crashed := false
		h.r.publisher.hook = func(p Publication) error {
			if p.Subject == "aegis.sig.link" && strings.HasSuffix(p.MsgID, ":0:do") {
				attempts = append(attempts, p.MsgID)
				if err := originalHook(p); err != nil {
					return err
				}
				if !crashed {
					crashed = true
					return fmt.Errorf("crash after signal publication")
				}
			}
			return originalHook(p)
		}
		delivery := Delivery{Subject: "aegis.ticket", Data: mustJSONDirect(map[string]any{"ticket": h.ticket, "new_ticket": "SRE-40"}), MsgID: "group-crash", Seq: 1, StreamTime: time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)}
		if err := h.r.engine.Handle(context.Background(), delivery); err == nil {
			t.Fatal("injected crash did not reach the delivery")
		}
		record := currentRecord(t, h.r, h.ticket)
		if len(record.Pending) == 0 {
			t.Fatal("group signal was not retained after committed crash")
		}
		answerGroup(t, h, h.op, "K", "closed", "", 2)
		if len(attempts) != 2 || attempts[0] != attempts[1] {
			t.Fatalf("pending group signal was not replayed with its original ID: %v", attempts)
		}
		answerGroup(t, h, h.op, "H", "closed", "", 3)
		if last := lastGroupEvent(t, h, h.op); last["outcome"] != "committed" || fmt.Sprint(last["done"]) != "[K H]" {
			t.Fatalf("replayed group outcome %#v", last)
		}
	})
}

func TestEFR29HaltAndResume(t *testing.T) {
	t.Run("Repeated failure halts module and resume reconciles", func(t *testing.T) {
		var shared *groupHarness
		for i, id := range []string{"h1", "h2", "h3"} {
			h := newGroupHarness(t, "close", []string{"K"}, nil)
			if shared == nil {
				shared = h
			} else {
				// All hosts share catalog and halt watch state, while their process
				// records remain independent operations of the same type.
				h.r.catalog = shared.r.catalog
				h.r.engine.catalog = shared.r.catalog
				h.r.halts = shared.r.halts
				h.r.engine.halts = shared.r.halts
				h.r.haltedGauge = shared.r.haltedGauge
			}
			op := startGroupOperation(t, h, fmt.Sprintf("SRE-%d", i+1), id)
			answerGroup(t, h, op, "K", "rejected", "fatal", 1)
			if lastGroupEvent(t, h, op)["outcome"] != "compensated" {
				t.Fatal("group did not compensate")
			}
		}
		state := shared.r.halts.State("closure")
		if !state.Halted || state.Failures != 3 || !shared.r.haltedGauge["closure"] {
			t.Fatalf("halt state %#v gauge %#v", state, shared.r.haltedGauge)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		if err := shared.r.halts.BeforeFetch(ctx, "closure"); err == nil {
			t.Fatal("halted closure continued fetching")
		}
		if err := shared.r.halts.BeforeFetch(context.Background(), "link"); err != nil {
			t.Fatal("halt stopped unrelated link type")
		}
		if err := shared.r.halts.BeforeFetch(context.Background(), "ticket"); err != nil {
			t.Fatal("halt stopped unrelated ticket type")
		}
		if err := ResumeModule(context.Background(), shared.r.catalog, shared.r.publisher, shared.r.halts, "closure", "req-1", ForceValues{}); err != nil {
			t.Fatal(err)
		}
		if shared.r.halts.Halted("closure") {
			t.Fatal("resume did not open fetch gate")
		}
		requests := shared.r.publisher.bySubject("aegis.reconcile.request")
		if len(requests) != 1 || requests[0].MsgID != "rcnreq:op:req-1" {
			t.Fatalf("reconcile requests %#v", requests)
		}
		body := decodePublication[map[string]any](t, requests[0])
		if body["scope"] != "all" || body["mode"] != "force" || body["by"] != "resume:closure" || body["request_id"] != "req-1" {
			t.Fatalf("resume request %#v", body)
		}
	})
	t.Run("Success resets counter", func(t *testing.T) {
		h := newGroupHarness(t, "close", []string{"K"}, nil)
		h.r.engine.applyHalt(context.Background(), HaltOperation{Type: "closure", Op: "old-1", Outcome: "compensated"})
		h.r.engine.applyHalt(context.Background(), HaltOperation{Type: "closure", Op: "old-2", Outcome: "compensation_failed"})
		op := startGroupOperation(t, h, "SRE-40", "success")
		answerGroup(t, h, op, "K", "closed", "", 1)
		entry, err := h.r.catalog.Get(context.Background(), "halt.closure")
		if err != nil {
			t.Fatal(err)
		}
		var state HaltRecord
		_ = json.Unmarshal(entry.Value, &state)
		if state.Failures != 0 || state.Halted {
			t.Fatalf("success did not reset failures: %#v", state)
		}
	})
	t.Run("Halt watch propagates resume", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- r.halts.WatchHalts(ctx, r.catalog) }()
		_, _ = r.catalog.Create(ctx, "halt.enrich", mustJSONDirect(HaltRecord{Failures: 3, Halted: true, LastOp: "op"}))
		deadline := time.Now().Add(2 * time.Second)
		for !r.halts.Halted("enrich") && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if !r.halts.Halted("enrich") {
			t.Fatal("watch did not propagate halt")
		}
		entry, _ := r.catalog.Get(ctx, "halt.enrich")
		_, _ = r.catalog.Update(ctx, "halt.enrich", mustJSONDirect(HaltRecord{Failures: 0, Halted: false, LastOp: "resume"}), entry.Revision)
		for r.halts.Halted("enrich") && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if r.halts.Halted("enrich") {
			t.Fatal("watch did not propagate resume")
		}
		cancel()
		if err := <-done; err == nil {
			t.Fatal("watch returned nil instead of context cancellation")
		}
	})
	t.Run("Remote halt watch emits log and metric", func(t *testing.T) {
		text := strings.ReplaceAll(rootYAML("  start: '{\"state\":\"idle\"}'"), "enrich", "closure")
		local := newRig(t, text)
		remote := newRig(t, text)
		remote.catalog = local.catalog
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- remote.halts.WatchHalts(ctx, remote.catalog) }()
		for _, op := range []string{"remote-1", "remote-2", "remote-3"} {
			if _, err := local.engine.applyHalt(ctx, HaltOperation{Type: "closure", Op: op, Outcome: "compensated"}); err != nil {
				t.Fatal(err)
			}
		}
		deadline := time.Now().Add(2 * time.Second)
		for !remote.haltedMetric("closure") && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if !remote.haltedMetric("closure") || !remote.halts.Halted("closure") {
			t.Fatal("remote watch did not export the halt gate and gauge")
		}
		assertLogContains(t, remote, "module halted", "")
		if !strings.Contains(remote.logger.String(), `"last_op":"remote-3"`) {
			t.Fatalf("remote halt log lacks operation: %s", remote.logger.String())
		}
		cancel()
		if err := <-done; err == nil {
			t.Fatal("remote watch returned nil instead of context cancellation")
		}
	})
	t.Run("Concurrent outcomes are idempotent per operation", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"idle\"}'"))
		for i := 0; i < 2; i++ {
			changed, err := r.engine.applyHalt(context.Background(), HaltOperation{Type: "enrich", Op: "same-op", Outcome: "compensated"})
			if err != nil {
				t.Fatal(err)
			}
			if i == 1 && changed {
				t.Fatal("replayed pending halt incremented twice")
			}
		}
		entry, _ := r.catalog.Get(context.Background(), "halt.enrich")
		var state HaltRecord
		_ = json.Unmarshal(entry.Value, &state)
		if state.Failures != 1 {
			t.Fatalf("replay failures %d", state.Failures)
		}
	})
	// F-950, F-951: the caller's group transition fails, yet the operation is
	// counted and reported (EFR-28, EFR-29): the failed record flushes the
	// halt item and the control signals, keeps the final group state, and the
	// group line and aegis_group_ops_total are emitted.
	const groupLine = `  group: '{"state":"working","data":{"groups":data.groups,"last":event.data}}'`
	failingGroups := map[string]string{
		"CEL error":                 `  group: '{"state":"working","data":{"bad":int("nope")}}'`,
		"no group transition":       "",
		"terminal without a result": `  group: '{"state":"done"}'`,
	}
	haltFailures := func(t *testing.T, h *groupHarness) int {
		t.Helper()
		entry, err := h.r.catalog.Get(context.Background(), "halt.closure")
		if err != nil {
			t.Fatalf("halt.closure absent: %v", err)
		}
		var state HaltRecord
		if err := json.Unmarshal(entry.Value, &state); err != nil {
			t.Fatal(err)
		}
		return state.Failures
	}
	failedGroupHarness := func(t *testing.T, steps []string, group string) *groupHarness {
		t.Helper()
		text := groupYAML("close", steps, nil)
		patched := strings.Replace(text, groupLine, group, 1)
		if patched == text {
			t.Fatal("group transition patch did not apply")
		}
		r := newRig(t, patched)
		h := &groupHarness{r: r, kind: "close", steps: append([]string(nil), steps...), links: map[string]*linkState{}}
		for _, key := range steps {
			h.links[key] = &linkState{Ticket: "SRE-12", Open: true}
		}
		r.publisher.hook = h.observe
		return h
	}
	assertFailedWithGroup := func(t *testing.T, h *groupHarness, op, outcome, level, line string) {
		t.Helper()
		record := currentRecord(t, h.r, h.ticket)
		if record.Status != "failed" || record.Class != "transition_error" {
			t.Fatalf("record = %s/%s, want failed transition_error", record.Status, record.Class)
		}
		groups, _ := record.Data["groups"].(map[string]any)
		stored, _ := groups[op].(map[string]any)
		if stored == nil || stored["outcome"] != outcome || stored["state"] != outcome {
			t.Fatalf("stored group = %#v, want final %s", stored, outcome)
		}
		if len(record.Pending) != 0 {
			t.Fatalf("pending items were not flushed: %#v", record.Pending)
		}
		if len(h.r.groupOutcomes) != 1 || h.r.groupOutcomes[0] != "closure:close:"+outcome {
			t.Fatalf("group metrics %v", h.r.groupOutcomes)
		}
		found := false
		for _, entry := range strings.Split(h.r.logger.String(), "\n") {
			if strings.Contains(entry, `"msg":"`+line+`"`) && strings.Contains(entry, `"level":"`+level+`"`) && strings.Contains(entry, `"op":"`+op+`"`) {
				found = true
			}
		}
		if !found {
			t.Fatalf("no %s %q line for %s: %s", level, line, op, h.r.logger.String())
		}
	}
	for name, group := range failingGroups {
		t.Run("compensated with "+name+" is counted", func(t *testing.T) {
			h := failedGroupHarness(t, []string{"K"}, group)
			op := startGroupOperation(t, h, "SRE-40", "fail-comp")
			answerGroup(t, h, op, "K", "rejected", "fatal", 1)
			if got := haltFailures(t, h); got != 1 {
				t.Fatalf("halt.closure failures = %d, want 1", got)
			}
			assertFailedWithGroup(t, h, op, "compensated", "WARN", "group compensated")
			stored := currentRecord(t, h.r, h.ticket).Data["groups"].(map[string]any)[op].(map[string]any)
			if stored["failed_step"] != "K" || stored["reason"] != "fatal" {
				t.Fatalf("stored group lost failed_step and reason: %#v", stored)
			}
		})
	}
	t.Run("compensation_failed with a CEL error is counted", func(t *testing.T) {
		h := failedGroupHarness(t, []string{"K", "H"}, failingGroups["CEL error"])
		op := startGroupOperation(t, h, "SRE-40", "fail-undo")
		answerGroup(t, h, op, "K", "closed", "", 1)
		answerGroup(t, h, op, "H", "rejected", "fatal", 2)
		fireGroupWait(t, h, op)
		fireGroupWait(t, h, op)
		if got := haltFailures(t, h); got != 1 {
			t.Fatalf("halt.closure failures = %d, want 1", got)
		}
		assertFailedWithGroup(t, h, op, "compensation_failed", "ERROR", "group compensation failed")
	})
	t.Run("committed with a CEL error sends commit and resets the counter", func(t *testing.T) {
		h := failedGroupHarness(t, []string{"K"}, failingGroups["CEL error"])
		if _, err := h.r.catalog.Create(context.Background(), "halt.closure", mustJSONDirect(HaltRecord{Failures: 2, LastOp: "old", RecentOps: []string{"old"}})); err != nil {
			t.Fatal(err)
		}
		op := startGroupOperation(t, h, "SRE-40", "fail-commit")
		answerGroup(t, h, op, "K", "closed", "", 1)
		if commits := groupPublications(h, ":commit"); len(commits) != 1 || commits[0].MsgID != "grp:"+op+":0:commit" {
			t.Fatalf("commit control signal = %#v, want one", commits)
		}
		if got := haltFailures(t, h); got != 0 {
			t.Fatalf("halt.closure failures = %d, want the reset of a committed operation", got)
		}
		assertFailedWithGroup(t, h, op, "committed", "INFO", "group committed")
	})
}
