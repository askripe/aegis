package effectrt

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// The tests in this file pin SCH-4, SCH-5 and SCH-9 on the effect runtime the
// binary runs: the deadline-timer and stale-timer decisions of applyTimer
// (SCH-4), the commit+after due time and its bounds (SCH-5), and the routing of
// the scheduler's recurring timer publication (SCH-9) through engine.Handle.
// The scheduler package keeps only the timer construction and firing; it no
// longer carries pure helpers that nothing in the binary called.

func cronDelivery(t *testing.T, processType, name, key string, due time.Time, msgID string) Delivery {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"v": 1, "kind": "timer", "name": name, "type": processType,
		"key": key, "due": due.UTC().Format("2006-01-02T15:04:05.000Z07:00"), "recurring": true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if msgID == "" {
		msgID = fmt.Sprintf("cron:%s:%s:%d", processType, name, due.UnixMilli())
	}
	return Delivery{Subject: "aegis.timer." + processType, Data: payload, MsgID: msgID, Seq: 900, StreamTime: due}
}

func rawTimerDelivery(r *rig, timer Timer) Delivery {
	return Delivery{Subject: "aegis.timer." + r.def.Name, Data: timer.Data, MsgID: timer.MsgID, Seq: 100, StreamTime: timer.Due}
}

func armedDomainTimer(r *rig, name string) Timer {
	timers, _ := r.scheduler.snapshot()
	for _, timer := range timers {
		if timer.Name == name {
			return timer
		}
	}
	return Timer{}
}

func recordRevision(t *testing.T, r *rig, key string) uint64 {
	t.Helper()
	return currentRecord(t, r, key).Revision()
}

func TestWFSCH4DeadlineAfterCompletion(t *testing.T) {
	t.Run("Deadline_timer_after_completion_is_dropped_not_armed", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"10m"}]}'
  result: '{"state":"working"}'`))
		commitAt := r.clock.Now()
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		timers, _ := r.scheduler.snapshot()
		var deadline Timer
		for _, timer := range timers {
			if strings.HasPrefix(timer.Name, "slot:") {
				deadline = timer
			}
		}
		if deadline.TimerID == "" {
			t.Fatal("slot deadline timer absent")
		}
		// SCH-4 / F-309: the data of the slot deadline timer the engine hands
		// to Scheduler.Arm is exactly the eight-member timer event.
		pid := currentRecord(t, r, "SRE-12").PID
		wantDue := commitAt.Add(10 * time.Minute).UTC().Format("2006-01-02T15:04:05.000Z")
		var fields map[string]any
		if err := json.Unmarshal(deadline.Data, &fields); err != nil {
			t.Fatalf("slot deadline data is not a JSON object: %v: %s", err, deadline.Data)
		}
		want := map[string]any{
			"v": float64(1), "kind": "timer", "timer_id": TimerID(pid, "slot:q", 1), "name": "slot:q",
			"pid": pid, "type": r.def.Name, "gen": float64(1), "due": wantDue,
		}
		if len(fields) != 8 || len(want) != 8 {
			t.Fatalf("slot deadline payload has %d members, want exactly 8: %s", len(fields), deadline.Data)
		}
		for member, value := range want {
			if fields[member] != value {
				t.Fatalf("slot deadline payload member %s = %#v, want %#v (data %s)", member, fields[member], value, deadline.Data)
			}
		}
		if deadline.TimerID != want["timer_id"] || deadline.MsgID != "timer:"+deadline.TimerID || deadline.Subject != "aegis.timer."+r.def.Name || !deadline.Due.Equal(commitAt.Add(10*time.Minute)) {
			t.Fatalf("slot deadline identity: %#v", deadline)
		}
		if err := respondToCommand(t, r.engine, latestCommand(t, r), "ok", 2); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "SRE-12")
		if record.Slots["q"].Status != "completed" {
			t.Fatalf("slot did not complete: %#v", record.Slots["q"])
		}
		revision := record.Revision()
		r.clock.Advance(11 * time.Minute)
		if err := r.engine.Handle(context.Background(), rawTimerDelivery(r, deadline)); err != nil {
			t.Fatal(err)
		}
		after := currentRecord(t, r, "SRE-12")
		if after.Revision() != revision || after.Transitions != record.Transitions {
			t.Fatalf("completed-slot deadline changed the record: revision %d -> %d", revision, after.Revision())
		}
		if after.Slots["q"].Status != "completed" {
			t.Fatalf("completed slot was mutated: %#v", after.Slots["q"])
		}
		assertLogContains(t, r, "event dropped", "not_armed")
	})

	t.Run("Armed_slot_deadline_still_times_the_slot_out", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"10m"}]}'
  result: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		deadline := armedDomainTimer(r, "slot:q")
		if deadline.TimerID == "" {
			t.Fatal("slot deadline timer absent")
		}
		r.clock.Advance(11 * time.Minute)
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, deadline)); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "SRE-12")
		if record.Slots["q"].Status != "timed_out" {
			t.Fatalf("deadline did not time out the armed slot: %#v", record.Slots["q"])
		}
	})

	t.Run("Stale_and_duplicate_domain_timers_are_dropped", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","timers":[{"name":"repeat","after":"1h"}]}'
  signal: '{"state":"working","timers":[{"name":"repeat","after":"1h"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		stale := armedDomainTimer(r, "repeat")
		if stale.TimerID == "" || stale.Gen != 1 {
			t.Fatalf("first generation absent: %#v", stale)
		}
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		if armed := currentRecord(t, r, "SRE-12").Timers["repeat"]; armed == nil || armed.Gen != 2 {
			t.Fatalf("re-arm did not advance the generation: %#v", armed)
		}
		revision := recordRevision(t, r, "SRE-12")
		// The stale generation arrives after its timer was superseded.
		if err := r.engine.Handle(context.Background(), rawTimerDelivery(r, stale)); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != revision {
			t.Fatal("stale generation changed the record")
		}
		assertLogContains(t, r, "event dropped", "stale_timer")
		// The matching generation fires exactly once; the duplicate is dropped.
		fired := armedDomainTimer(r, "repeat")
		if fired.Gen != 2 {
			t.Fatalf("second generation absent: %#v", fired)
		}
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, fired)); err != nil {
			t.Fatal(err)
		}
		afterFire := recordRevision(t, r, "SRE-12")
		if afterFire == revision {
			t.Fatal("matching timer did not transition")
		}
		if err := r.engine.Handle(context.Background(), rawTimerDelivery(r, fired)); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != afterFire {
			t.Fatal("duplicate timer changed the record")
		}
		assertLogContains(t, r, "event dropped", "stale_timer")
	})
}

func TestWFSCH5DomainTimerDueAndBounds(t *testing.T) {
	commit := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	t.Run("Due_is_commit_plus_after", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","timers":[{"name":"repeat","after":"10m"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		stored := armedDomainTimer(r, "repeat")
		if stored.TimerID == "" {
			t.Fatal("domain timer absent")
		}
		if want := commit.Add(10 * time.Minute); !stored.Due.Equal(want) {
			t.Fatalf("timer due %s, want commit+10m %s", stored.Due, want)
		}
		record := currentRecord(t, r, "SRE-12")
		if timer := record.Timers["repeat"]; timer == nil || !timer.Due.Equal(commit.Add(10*time.Minute)) {
			t.Fatalf("record timer due %#v", timer)
		}
		var event map[string]any
		if err := json.Unmarshal(stored.Data, &event); err != nil {
			t.Fatal(err)
		}
		if event["kind"] != "timer" || event["name"] != "repeat" || event["pid"] != record.PID || event["gen"] != float64(1) {
			t.Fatalf("transition timer payload: %#v", event)
		}
		if event["due"] != "2026-11-22T10:10:00.000Z" {
			t.Fatalf("timer payload due = %v", event["due"])
		}
	})

	t.Run("Delay_below_one_second_is_a_transition_error", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","timers":[{"name":"repeat","after":"999ms"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		record := currentRecord(t, r, "SRE-12")
		if record.Status != "failed" || record.Class != "transition_error" {
			t.Fatalf("sub-second delay was not a transition error: %#v", record)
		}
		if message, _ := record.Result["error"].(map[string]any); message["class"] != "transition_error" || message["code"] != "transition_error" {
			t.Fatalf("error envelope = %v", message)
		}
		if timers, _ := r.scheduler.snapshot(); len(timers) != 0 {
			t.Fatalf("timer armed after failure: %#v", timers)
		}
		assertLogContains(t, r, "process failed", "transition_error")
	})

	t.Run("Delay_above_max_lifetime_is_a_transition_error", func(t *testing.T) {
		// rootYAML declares max_lifetime: 1h; 90m exceeds the bounded bound.
		r := newRig(t, rootYAML(`  start: '{"state":"working","timers":[{"name":"repeat","after":"90m"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		record := currentRecord(t, r, "SRE-12")
		if record.Status != "failed" || record.Class != "transition_error" {
			t.Fatalf("over-bound delay was not a transition error: %#v", record)
		}
	})

	t.Run("Open_lifetime_bounds_at_six_days", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","timers":[{"name":"repeat","after":"144h"}]}'`), "max_slots: 8\nmax_lifetime: 1h\nmax_transitions: 1000", "lifetime: open\nmax_slots: 8", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if stored := armedDomainTimer(r, "repeat"); stored.TimerID == "" {
			t.Fatal("six-day open delay was rejected")
		}
		over := strings.Replace(rootYAML(`  start: '{"state":"working","timers":[{"name":"repeat","after":"144h1s"}]}'`), "max_slots: 8\nmax_lifetime: 1h\nmax_transitions: 1000", "lifetime: open\nmax_slots: 8", 1)
		r2 := newRig(t, over)
		startEvent(t, r2.engine, "SRE-12", "m1", nil)
		if record := currentRecord(t, r2, "SRE-12"); record.Status != "failed" || record.Class != "transition_error" {
			t.Fatalf("open delay above six days was accepted: %#v", record)
		}
	})

	t.Run("Reserved_names_are_rejected_at_load", func(t *testing.T) {
		for _, name := range []string{"slot:q", "sys:idle"} {
			r := newRig(t, rootYAML(`  start: '{"state":"working","timers":[{"name":"`+name+`","after":"1h"}]}'`))
			startEvent(t, r.engine, "SRE-12", "m1", nil)
			record := currentRecord(t, r, "SRE-12")
			if record.Status != "failed" || record.Class != "transition_error" {
				t.Fatalf("reserved name %q was accepted: %#v", name, record)
			}
		}
	})
}

func TestWFSCH9RecurringTimerRouting(t *testing.T) {
	t.Run("Second_night_after_a_finished_run", func(t *testing.T) {
		yaml := `kind: process
name: lost_check
initial: fresh
start: [{subject: aegis.ticket, key: 'data.ticket'}]
signals:
  - {subject: aegis.ticket, key: 'data.ticket'}
targets: [grafana.render_panel]
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
schedules:
  - {name: nightly, cron: "0 3 * * *", key: nightly}
states:
  fresh: {}
  failed: {}
  done: {terminal: true}
transitions:
  start: '{"state":"done","data":{"run":event.id},"result":{"status":"ok","output":{"outcome":"complete"}}}'
`
		r := newRig(t, yaml)
		night1 := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
		night2 := night1.Add(24 * time.Hour)
		if err := r.engine.Handle(context.Background(), cronDelivery(t, "lost_check", "nightly", "nightly", night1, "")); err != nil {
			t.Fatal(err)
		}
		firstPID := ProcessID("lost_check", fmt.Sprintf("nightly:%d", night1.UnixMilli()))
		first, err := r.engine.loadForPID(context.Background(), firstPID, "")
		if err != nil {
			t.Fatal(err)
		}
		if first == nil || first.Status != "completed" || first.Data["run"] != fmt.Sprintf("cron:lost_check:nightly:%d", night1.UnixMilli()) {
			t.Fatalf("night one root: %#v", first)
		}
		if err := r.engine.Handle(context.Background(), cronDelivery(t, "lost_check", "nightly", "nightly", night2, "")); err != nil {
			t.Fatal(err)
		}
		secondPID := ProcessID("lost_check", fmt.Sprintf("nightly:%d", night2.UnixMilli()))
		second, err := r.engine.loadForPID(context.Background(), secondPID, "")
		if err != nil {
			t.Fatal(err)
		}
		if second == nil || second.Status != "completed" || second.Key != fmt.Sprintf("nightly:%d", night2.UnixMilli()) {
			t.Fatalf("night two root did not start: %#v", second)
		}
		assertLogContains(t, r, "process started", "")
		for _, line := range strings.Split(strings.TrimSpace(r.logger.String()), "\n") {
			if strings.Contains(line, "event dropped") {
				t.Fatalf("night two was dropped: %s", line)
			}
		}
	})

	t.Run("Cron_is_delivered_as_a_signal_to_the_open_gate_root", func(t *testing.T) {
		yaml := `kind: process
name: gate
initial: idle
lifetime: open
start:
  - {subject: aegis.host.started, key: '"all"'}
signals:
  - {subject: aegis.timer.gate, key: '"all"'}
  - {subject: aegis.host.started, key: '"all"'}
targets: [grafana.render_panel]
max_slots: 8
schedules:
  - {name: cron, cron: "17 */6 * * *", key: all}
states:
  idle: {}
  working: {}
transitions:
  start: '{"state":"working","data":{"runs":0}}'
  signal: '{"state":"working","data":{"runs":(has(data.runs) ? data.runs : 0) + 1,"last":event.data.name}}'
`
		r := newRig(t, yaml)
		started := time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.host.started",
			Data: []byte(`{"v":1,"instance":"host-a"}`), MsgID: "host-started:host-a", Seq: 1, StreamTime: started}); err != nil {
			t.Fatal(err)
		}
		root := currentRecord(t, r, "all")
		if root.Status != "running" || root.PID != ProcessID("gate", "all") {
			t.Fatalf("gate root: %#v", root)
		}
		due := time.Date(2026, 1, 3, 6, 17, 0, 0, time.UTC)
		if err := r.engine.Handle(context.Background(), cronDelivery(t, "gate", "cron", "all", due, "")); err != nil {
			t.Fatal(err)
		}
		after := currentRecord(t, r, "all")
		if after.PID != root.PID {
			t.Fatalf("cron started a new root instead of signalling: %s -> %s", root.PID, after.PID)
		}
		if number(after.Data["runs"]) != 1 || after.Data["last"] != "cron" {
			t.Fatalf("gate root did not receive the cron signal: %#v", after.Data)
		}
		if _, err := r.engine.loadForPID(context.Background(), ProcessID("gate", fmt.Sprintf("all:%d", due.UnixMilli())), ""); err != nil {
			t.Fatal(err)
		}
		if extra, _ := r.engine.loadForPID(context.Background(), ProcessID("gate", fmt.Sprintf("all:%d", due.UnixMilli())), ""); extra != nil {
			t.Fatalf("cron also started keyed root: %#v", extra)
		}
	})

	t.Run("Terminal_gate_root_gets_a_new_epoch_ms_root", func(t *testing.T) {
		yaml := `kind: process
name: gate
initial: idle
lifetime: open
start:
  - {subject: aegis.host.started, key: '"all"'}
signals:
  - {subject: aegis.timer.gate, key: '"all"'}
  - {subject: aegis.ticket.closed, key: '"all"'}
targets: [grafana.render_panel]
max_slots: 8
schedules:
  - {name: cron, cron: "17 */6 * * *", key: all}
states:
  idle: {}
  working: {}
  done: {terminal: true}
transitions:
  start: '{"state":"working","data":{"runs":0}}'
  signal: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'
`
		r := newRig(t, yaml)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.host.started",
			Data: []byte(`{"v":1,"instance":"host-a"}`), MsgID: "host-started:host-a", Seq: 1,
			StreamTime: time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)}); err != nil {
			t.Fatal(err)
		}
		if err := signalEvent(r.engine, "aegis.ticket.closed", "all", "finish", 2); err != nil {
			t.Fatal(err)
		}
		if root := currentRecord(t, r, "all"); root.Status != "completed" {
			t.Fatalf("gate root did not finish: %#v", root)
		}
		due := time.Date(2026, 1, 3, 12, 17, 0, 0, time.UTC)
		if err := r.engine.Handle(context.Background(), cronDelivery(t, "gate", "cron", "all", due, "")); err != nil {
			t.Fatal(err)
		}
		next, err := r.engine.loadForPID(context.Background(), ProcessID("gate", fmt.Sprintf("all:%d", due.UnixMilli())), "")
		if err != nil {
			t.Fatal(err)
		}
		if next == nil || next.Status != "running" || next.Key != fmt.Sprintf("all:%d", due.UnixMilli()) {
			t.Fatalf("terminal gate did not get a new epoch-ms root: %#v", next)
		}
	})

	t.Run("Recurring_payload_without_key_is_an_infrastructure_error", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'`))
		payload := []byte(`{"v":1,"kind":"timer","name":"nightly","type":"enrich","recurring":true,"due":"2026-01-02T03:00:00Z"}`)
		err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.timer.enrich", Data: payload, MsgID: "cron:enrich:nightly:1", Seq: 1})
		if err == nil || !strings.Contains(err.Error(), "no key") {
			t.Fatalf("keyless recurring event error = %v", err)
		}
	})
}
