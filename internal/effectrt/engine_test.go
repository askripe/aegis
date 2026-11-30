package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
)

// SchemaValidatorFunc adapts a validation function in runtime tests.
type SchemaValidatorFunc func(any) error

// Validate implements SchemaValidator.
func (f SchemaValidatorFunc) Validate(v any) error { return f(v) }

func retryCAS(operation func() error) error {
	var last error
	for delivery := 0; delivery < 20; delivery++ {
		last = operation()
		if last == nil {
			return nil
		}
		var retry *CASRetryError
		if !errors.As(last, &retry) {
			return last
		}
		time.Sleep(retry.Delay)
	}
	return last
}

func number(v any) int64 {
	n, _ := asInt(v)
	return n
}

func signalEvent(engine *Engine, subject, key, msgID string, seq uint64) error {
	return engine.Handle(context.Background(), Delivery{Subject: subject, Data: []byte(`{"ticket":"` + key + `"}`), MsgID: msgID, Seq: seq})
}

func moduleCommand(def *Definition, cmdID, key string, depth int) Command {
	caller := Caller{Type: "caller", PID: "caller-pid-" + cmdID, Slot: "child", Gen: 1, Depth: depth}
	cmd := Command{V: 1, Kind: "command", CmdID: cmdID, EffectKey: "effect-" + cmdID,
		Corr: "corr-" + cmdID, Target: "proc", Op: def.Name, Caller: caller,
		ReplyTo: "aegis.res.caller", Args: map[string]any{"value": cmdID}, Key: key,
		IssuedAt: "2026-11-22T10:00:00.000Z", NotAfter: "2026-11-22T11:00:00.000Z",
		Retry: RetryPolicy{MaxAttempts: 3, Backoff: time.Second, BackoffMax: 30 * time.Second}}
	return cmd
}

func mustJSONDirect(value any) []byte {
	data, _ := json.Marshal(value)
	return data
}

func deliverCommand(engine *Engine, command Command, seq uint64) error {
	return engine.Handle(context.Background(), Delivery{Subject: "aegis.cmd.proc." + engine.def.Name,
		Data: mustJSONDirect(command), MsgID: "cmd:" + command.CmdID, Seq: seq, StreamTime: time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)})
}

func TestEFR06StartAndSignalHandling(t *testing.T) {
	t.Run("Cancel arrives before the start command", func(t *testing.T) {
		r := newRig(t, callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'`))
		command := moduleCommand(r.def, "C", "", 1)
		pid := ModuleID("C")
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.sig.context_alert", Data: []byte(`{"pid":"` + pid + `","op":"cancel"}`), MsgID: "cancel", Seq: 1}); err != nil {
			t.Fatal(err)
		}
		if err := deliverCommand(r.engine, command, 2); err != nil {
			t.Fatal(err)
		}
		results := r.publisher.bySubject("aegis.res.caller")
		if len(results) != 1 || decodePublication[Result](t, results[0]).Status != "cancelled" {
			t.Fatalf("cancelled start results %#v", results)
		}
		location, _ := r.engine.locationFor("", pid)
		record, _ := r.engine.loadAt(context.Background(), location)
		if record.Status != "cancelled" || record.Transitions != 0 {
			t.Fatalf("cancel tombstone started a transition: %#v", record)
		}
	})
	t.Run("Signal for finished process", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'
  signal: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		before := currentRecord(t, r, "SRE-12").Revision()
		if err := signalEvent(r.engine, "aegis.ticket.closed", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("terminal signal changed record")
		}
		assertLogContains(t, r, "event dropped", "terminal_process")
	})
	t.Run("Repeat arrives before created event", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","data":{"seen":[event.subject]}}'
  signal: '{"state":"working","data":{"seen":data.seen+[event.subject]}}'`), "start: [{subject: aegis.ticket, key: 'data.ticket'}]", "start: [{subject: aegis.ticket, key: 'data.ticket'}, {subject: aegis.ticket.repeat, key: 'data.ticket'}]", 1)
		r := newRig(t, text)
		if err := signalEvent(r.engine, "aegis.ticket.repeat", "SRE-12", "repeat", 1); err != nil {
			t.Fatal(err)
		}
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "created", 2); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "SRE-12")
		if fmt.Sprint(record.Data["seen"]) != "[aegis.ticket.repeat aegis.ticket]" {
			t.Fatalf("event order/state %#v", record.Data)
		}
		entries, _ := r.proc.List(context.Background(), "proc.enrich.")
		if len(entries) != 1 {
			t.Fatalf("created %d records", len(entries))
		}
	})
	t.Run("Start subject not among signals", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working"}'`), "start: [{subject: aegis.ticket,", "start: [{subject: aegis.ticket.new,", 1)
		r := newRig(t, text)
		delivery := Delivery{Subject: "aegis.ticket.new", Data: []byte(`{"ticket":"SRE-12"}`), MsgID: "start-1", Seq: 1}
		if err := r.engine.Handle(t.Context(), delivery); err != nil {
			t.Fatal(err)
		}
		before := currentRecord(t, r, "SRE-12").Revision()
		delivery.MsgID, delivery.Seq = "start-2", 2
		if err := r.engine.Handle(t.Context(), delivery); err != nil {
			t.Fatalf("duplicate start was not acknowledged: %v", err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("duplicate start changed the existing record")
		}
		drops := logcheck.Find(r.logger.String(), "event dropped")
		if len(drops) != 1 || drops[0].Level != "WARN" || drops[0].String("reason") != "already_started" {
			t.Fatalf("duplicate start drop records = %v", drops)
		}
	})
}

func TestEFR07CompareAndSetCommit(t *testing.T) {
	t.Run("Two results race for one process", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"count":0},"calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"},{"slot":"r","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working","data":{"count":data.count+1}}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		commands := r.publisher.bySubject("aegis.cmd.grafana.render_panel")
		if len(commands) != 2 {
			t.Fatal("two calls not armed")
		}
		first := decodePublication[Command](t, commands[0])
		second := decodePublication[Command](t, commands[1])
		blocked := make(chan struct{})
		release := make(chan struct{})
		var paused atomic.Bool
		var updates atomic.Int32
		r.proc.beforeUpdate = func(key string, revision uint64) {
			if !strings.HasPrefix(key, "proc.enrich.") {
				return
			}
			updates.Add(1)
			if paused.CompareAndSwap(false, true) {
				close(blocked)
				select {
				case <-release:
				case <-time.After(2 * time.Second):
					t.Error("timed out waiting to release the second result")
				}
			}
		}
		secondErr := make(chan error, 1)
		go func() {
			// No retryCAS wrapper: the engine itself must observe the conflict,
			// re-read the first result, and commit on top of it.
			secondErr <- respondToCommand(t, r.engine, second, "ok", 3)
		}()
		select {
		case <-blocked:
		case <-time.After(2 * time.Second):
			t.Fatal("second result did not reach its first commit")
		}
		firstErr := respondToCommand(t, r.engine, first, "ok", 2)
		close(release)
		select {
		case err := <-secondErr:
			if err != nil {
				t.Fatalf("second result did not recover from its forced conflict: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("second result did not finish after the forced conflict")
		}
		if firstErr != nil {
			t.Fatal(firstErr)
		}
		if !paused.Load() || updates.Load() != 5 {
			t.Fatalf("conflict schedule paused=%v updates=%d, want true and 5", paused.Load(), updates.Load())
		}
		// Five updates are the second result's stale commit, the first result's
		// commit and pending removal, then the second result's fresh commit and
		// pending removal. The forced conflict therefore caused exactly one re-read.
		record := currentRecord(t, r, "SRE-12")
		if number(record.Data["count"]) != 2 || record.Slots["q"].Status != "completed" || record.Slots["r"].Status != "completed" {
			t.Fatalf("racing results lost: %#v", record)
		}
	})
	t.Run("Six results fan in at once", func(t *testing.T) {
		calls := []string{}
		for i := 0; i < 6; i++ {
			calls = append(calls, fmt.Sprintf(`{"slot":"render.%d","target":"grafana.render_panel","args":{"n":%d},"timeout":"1m"}`, i, i))
		}
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"count":0},"calls":[`+strings.Join(calls, ",")+`]}'
  result: '{"state":"working","data":{"count":data.count+1}}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		commands := r.publisher.bySubject("aegis.cmd.grafana.render_panel")
		var wg sync.WaitGroup
		errs := make(chan error, 6)
		for i, publication := range commands {
			cmd := decodePublication[Command](t, publication)
			wg.Add(1)
			go func(seq int) {
				defer wg.Done()
				// F-952: count the deliveries of each result; the THEN of
				// EFR-7 is that none reaches MaxDeliver (20).
				deliveries := 0
				err := retryCAS(func() error {
					deliveries++
					return respondToCommand(t, r.engine, cmd, "ok", uint64(seq+1))
				})
				if err == nil && deliveries >= 20 {
					err = fmt.Errorf("result %s needed %d deliveries, reaching MaxDeliver 20", cmd.CmdID, deliveries)
				}
				errs <- err
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		if number(currentRecord(t, r, "SRE-12").Data["count"]) != 6 || len(r.publisher.bySubject("aegis.dlq.proc.enrich")) != 0 {
			t.Fatalf("fan-in lost answers: %#v", currentRecord(t, r, "SRE-12").Data)
		}
	})
	t.Run("Revision conflict exhausts with bounded delay", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		attempts := 0
		r.proc.beforeUpdate = func(key string, revision uint64) {
			attempts++
		}
		r.proc.failUpdates = 100
		err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 2)
		var retry *CASRetryError
		if !errors.As(err, &retry) || retry.Delay < 100*time.Millisecond || retry.Delay > 500*time.Millisecond {
			t.Fatalf("conflict outcome %v", err)
		}
		if attempts != 4 {
			t.Fatalf("commit attempts = %d, want initial plus three re-evaluations", attempts)
		}
	})
}

func TestEFR08AtomicPendingOutbox(t *testing.T) {
	t.Run("Concurrent flushes remove exact ids", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		record := currentRecord(t, r, "SRE-12")
		record.Pending = []PendingItem{{ID: "3.0", Kind: "publish", Subject: "aegis.one", MsgID: "one", Data: []byte(`{}`)}, {ID: "3.1", Kind: "publish", Subject: "aegis.two", MsgID: "two", Data: []byte(`{}`)}, {ID: "4.0", Kind: "publish", Subject: "aegis.three", MsgID: "three", Data: []byte(`{}`)}}
		if err := r.engine.saveRecord(context.Background(), record); err != nil {
			t.Fatal(err)
		}
		r.proc.failUpdates = 1
		if err := r.engine.removePending(context.Background(), record.location, []string{"3.0", "3.1"}); err != nil {
			t.Fatal(err)
		}
		record = currentRecord(t, r, "SRE-12")
		if len(record.Pending) != 1 || record.Pending[0].ID != "4.0" {
			t.Fatalf("wrong pending removed: %#v", record.Pending)
		}
	})
	t.Run("Crash after commit before publish", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"},{"slot":"r","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  signal: '{"state":"working"}'`))
		r.publisher.hook = func(p Publication) error {
			if strings.HasPrefix(p.Subject, "aegis.cmd.") {
				return fmt.Errorf("injected crash")
			}
			return nil
		}
		_ = signalEvent(r.engine, "aegis.ticket", "SRE-12", "m1", 1)
		record := currentRecord(t, r, "SRE-12")
		if len(record.Pending) < 2 {
			t.Fatalf("commands were not committed pending: %#v", record.Pending)
		}
		original := []string{}
		for _, item := range record.Pending {
			if item.Kind == "publish" {
				original = append(original, item.MsgID)
			}
		}
		r.publisher.hook = nil
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		commands := r.publisher.bySubject("aegis.cmd.grafana.render_panel")
		if len(commands) != 2 || commands[0].MsgID != original[0] || commands[1].MsgID != original[1] {
			t.Fatalf("pending replay changed order/ids: %#v original %v", commands, original)
		}
		if len(currentRecord(t, r, "SRE-12").Pending) != 0 {
			t.Fatal("pending not removed after replay")
		}
	})
}

func TestEFR09WaitingSlotLifecycle(t *testing.T) {
	t.Run("Re-arm after failure", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"render.0","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'
  signal: '{"state":"working","calls":[{"slot":"render.0","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		first := latestCommand(t, r)
		if err := respondToCommand(t, r.engine, first, "failed", 2); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Slots["render.0"].Status != "failed" {
			t.Fatal("failure did not complete generation 1")
		}
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 3); err != nil {
			t.Fatal(err)
		}
		slot := currentRecord(t, r, "SRE-12").Slots["render.0"]
		if slot.Status != "armed" || slot.Gen != 2 || slot.CmdID == first.CmdID {
			t.Fatalf("re-arm slot %#v", slot)
		}
	})
	t.Run("Slot count boundary", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"a","target":"grafana.render_panel","args":{},"timeout":"1m"},{"slot":"b","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`), "max_slots: 8", "max_slots: 1", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if currentRecord(t, r, "SRE-12").Class != "transition_error" || len(r.publisher.bySubject("aegis.cmd.grafana.render_panel")) != 0 {
			t.Fatal("max_slots violation was not atomic")
		}
	})
}

func TestEFR10MandatoryCallDeadline(t *testing.T) {
	t.Run("Call issued after a backlog", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`))
		r.clock.Set(time.Date(2026, 11, 22, 10, 30, 0, 0, time.UTC))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		if command.NotAfter != "2026-11-22T10:31:00.000Z" {
			t.Fatalf("not_after %s", command.NotAfter)
		}
		slot := currentRecord(t, r, "SRE-12").Slots["q"]
		if formatTime(slot.Deadline) != command.NotAfter || formatTime(slot.CommitAt) != "2026-11-22T10:30:00.000Z" {
			t.Fatalf("slot times %#v", slot)
		}
	})
	t.Run("Effector never answers", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working","data":{"status":result.status,"class":result.error.class}}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		timers, _ := r.scheduler.snapshot()
		var deadline Timer
		for _, timer := range timers {
			if timer.Name == "slot:q" {
				deadline = timer
			}
		}
		if deadline.TimerID == "" {
			t.Fatal("deadline not armed")
		}
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, deadline)); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "SRE-12")
		if record.Slots["q"].Status != "timed_out" || record.Data["status"] != "expired" || record.Data["class"] != "expired" {
			t.Fatalf("timeout result %#v", record)
		}
	})
	t.Run("Timeout boundaries", func(t *testing.T) {
		for _, timeout := range []string{"1s", "24h"} {
			raw := []any{map[string]any{"slot": "q", "target": "grafana.render_panel", "args": map[string]any{}, "timeout": timeout}}
			if _, err := parseCalls(raw); err != nil {
				t.Fatalf("valid timeout %s rejected: %v", timeout, err)
			}
		}
		for _, timeout := range []string{"0s", "24h1s"} {
			raw := []any{map[string]any{"slot": "q", "target": "grafana.render_panel", "args": map[string]any{}, "timeout": timeout}}
			if _, err := parseCalls(raw); err == nil {
				t.Fatalf("invalid timeout %s accepted", timeout)
			}
		}
	})
	t.Run("Millisecond deadline and not_after are the same instant", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`))
		r.clock.Set(time.Date(2026, 11, 22, 10, 0, 0, 123456789, time.UTC))
		startEvent(t, r.engine, "SRE-12", "nanos", nil)
		command := latestCommand(t, r)
		notAfter, ok := parseTime(command.NotAfter)
		if !ok {
			t.Fatalf("invalid not_after %q", command.NotAfter)
		}
		slot := currentRecord(t, r, "SRE-12").Slots["q"]
		if !slot.Deadline.Equal(notAfter) || slot.CommitAt.Nanosecond() != 123000000 {
			t.Fatalf("deadline %s and not_after %s differ; commit %s", slot.Deadline, notAfter, slot.CommitAt)
		}
	})
}

func TestEFR11DeterministicCommandIdentifier(t *testing.T) {
	t.Run("Re-arm keeps effect key", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"att.0","target":"grafana.render_panel","args":{"x":1},"timeout":"1m"}]}'
  result: '{"state":"working"}'
  signal: '{"state":"working","calls":[{"slot":"att.0","target":"grafana.render_panel","args":{"x":1},"timeout":"1m"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		first := latestCommand(t, r)
		if err := respondToCommand(t, r.engine, first, "failed", 2); err != nil {
			t.Fatal(err)
		}
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 3); err != nil {
			t.Fatal(err)
		}
		second := latestCommand(t, r)
		if first.CmdID == second.CmdID || first.EffectKey != second.EffectKey {
			t.Fatalf("identities first=%#v second=%#v", first, second)
		}
	})
	t.Run("Transition re-evaluated after lost commit acknowledgement", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{"unicode":"✓","nested":{"b":2,"a":1}},"timeout":"1m"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		ids := []string{}
		r.proc.beforeUpdate = func(key string, revision uint64) {
			ids = append(ids, "attempt")
		}
		r.proc.failUpdates = 1
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		if len(ids) < 2 {
			t.Fatal("event was not re-evaluated")
		}
		command := latestCommand(t, r)
		pid := ProcessID("enrich", "SRE-12")
		want, effect, err := CommandIdentity(pid, "q", 1, "grafana.render_panel", command.Args)
		if err != nil || command.CmdID != want || command.EffectKey != effect {
			t.Fatalf("re-evaluation identity mismatch: %#v want %s", command, want)
		}
	})
	t.Run("Spec formula known-answer vector", func(t *testing.T) {
		// EFR-11: cmd_id is the first 40 hex characters of SHA-256 over
		// "<pid>\n<slot>\n<gen>\n<suffix>\n<canonical args>", where canonical args
		// is the compact JSON encoding with recursively sorted map keys, lists in
		// their declared order and raw UTF-8. The digest below was computed
		// independently of this package (python3 hashlib over that exact
		// preimage), so a drifted formula or canonical encoding fails here even
		// when CommandIdentity agrees with itself.
		const pid = "1faba1080e796c76f6881344d86ad728" // ProcessID("enrich", "SRE-12")
		args := map[string]any{"unicode": "✓", "nested": map[string]any{"b": 2, "a": 1}, "list": []any{3, 1, 2}}
		cmdID, _, err := CommandIdentity(pid, "q", 2, "grafana.render_panel", args)
		if err != nil {
			t.Fatal(err)
		}
		const want = "be85ba023aea1e4641637baba362cc628e15fcc6"
		if cmdID != want {
			t.Fatalf("cmd_id %s, want the spec-formula digest %s", cmdID, want)
		}
	})
	t.Run("Opts never change the published cmd_id", func(t *testing.T) {
		publishWithOpts := func(opts string) Command {
			r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{"x":1},"timeout":"1m"`+opts+`}]}'`))
			startEvent(t, r.engine, "SRE-12", "m1", nil)
			return latestCommand(t, r)
		}
		first := publishWithOpts(`,"opts":{"wait_signal_after_ms":500}`)
		second := publishWithOpts(`,"opts":{"wait_signal_after_ms":5000}`)
		if first.CmdID != second.CmdID || first.EffectKey != second.EffectKey {
			t.Fatalf("opts changed the command identity: %q/%q vs %q/%q", first.CmdID, first.EffectKey, second.CmdID, second.EffectKey)
		}
		if first.Opts["wait_signal_after_ms"] == second.Opts["wait_signal_after_ms"] {
			t.Fatalf("test build error: both calls carried opts %#v", first.Opts)
		}
	})
}

func TestEFR12ResultMatching(t *testing.T) {
	t.Run("Late result previous generation and duplicate after completion", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"render.0","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'
  signal: '{"state":"working","calls":[{"slot":"render.0","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		first := latestCommand(t, r)
		if err := respondToCommand(t, r.engine, first, "failed", 2); err != nil {
			t.Fatal(err)
		}
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 3); err != nil {
			t.Fatal(err)
		}
		before := currentRecord(t, r, "SRE-12").Revision()
		if err := respondToCommand(t, r.engine, first, "ok", 4); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("stale generation changed record")
		}
		assertLogContains(t, r, "result dropped", "stale_generation")
		second := latestCommand(t, r)
		if err := respondToCommand(t, r.engine, second, "ok", 5); err != nil {
			t.Fatal(err)
		}
		before = currentRecord(t, r, "SRE-12").Revision()
		if err := respondToCommand(t, r.engine, second, "ok", 6); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("duplicate completion changed record")
		}
		assertLogContains(t, r, "result dropped", "not_armed")
	})
	t.Run("Result on terminal process is acknowledged and dropped", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		record := currentRecord(t, r, "SRE-12")
		before := record.Revision()
		late := Command{CmdID: "late", Corr: "late-corr", ReplyTo: "aegis.res.enrich",
			Caller: Caller{Type: "enrich", PID: record.PID, Slot: "q", Gen: 1}}
		if err := respondToCommand(t, r.engine, late, "ok", 2); err != nil {
			t.Fatalf("terminal result was not acknowledged: %v", err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("terminal result changed the record")
		}
		drops := logcheck.Find(r.logger.String(), "result dropped")
		if len(drops) != 1 || drops[0].Level != "WARN" || drops[0].String("reason") != "terminal_process" {
			t.Fatalf("terminal result drops = %v", drops)
		}
	})
	t.Run("Unknown slot is acknowledged and dropped", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		command.Caller.Slot = "missing"
		before := currentRecord(t, r, "SRE-12").Revision()
		if err := respondToCommand(t, r.engine, command, "ok", 2); err != nil {
			t.Fatalf("unknown-slot result was not acknowledged: %v", err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("unknown-slot result changed the record")
		}
		drops := logcheck.Find(r.logger.String(), "result dropped")
		if len(drops) != 1 || drops[0].Level != "WARN" || drops[0].String("reason") != "unknown_slot" {
			t.Fatalf("unknown-slot drops = %v", drops)
		}
	})
	t.Run("Command identity mismatch is acknowledged and dropped", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		command.CmdID = "different-command"
		before := currentRecord(t, r, "SRE-12").Revision()
		if err := respondToCommand(t, r.engine, command, "ok", 2); err != nil {
			t.Fatalf("mismatched result was not acknowledged: %v", err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("mismatched result changed the record")
		}
		drops := logcheck.Find(r.logger.String(), "result dropped")
		if len(drops) != 1 || drops[0].Level != "WARN" || drops[0].String("reason") != "id_mismatch" {
			t.Fatalf("identity-mismatch drops = %v", drops)
		}
	})
	t.Run("Mismatch truth table", func(t *testing.T) {
		r := newRig(t, rootYAML("  start: '{\"state\":\"working\"}'"))
		record := eRecordForSize(r, "SRE-12")
		record.Slots["q"] = &Slot{Status: "armed", Gen: 2, CmdID: "C", Corr: "corr"}
		for name, tc := range map[string]struct {
			slot, cmd, corr string
			gen             int
			want            string
		}{
			"unknown":     {"x", "C", "corr", 2, "unknown_slot"},
			"generation":  {"q", "C", "corr", 1, "stale_generation"},
			"command":     {"q", "other", "corr", 2, "id_mismatch"},
			"correlation": {"q", "C", "other", 2, "id_mismatch"},
		} {
			t.Run(name, func(t *testing.T) {
				_, reason := matchSlot(record, tc.slot, tc.cmd, tc.corr, tc.gen)
				if reason != tc.want {
					t.Fatalf("reason %q, want %q", reason, tc.want)
				}
			})
		}
	})
}

func TestEFR13EventDeduplication(t *testing.T) {
	t.Run("Timer fired twice and re-armed", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"count":0},"timers":[{"name":"repeat","after":"1s"}]}'
  timer: '{"state":"working","data":{"count":data.count+1}}'
  signal: '{"state":"working","timers":[{"name":"repeat","after":"1s"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		timers, _ := r.scheduler.snapshot()
		var first Timer
		for _, timer := range timers {
			if timer.Name == "repeat" {
				first = timer
			}
		}
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, first)); err != nil {
			t.Fatal(err)
		}
		before := currentRecord(t, r, "SRE-12").Revision()
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, first)); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before || number(currentRecord(t, r, "SRE-12").Data["count"]) != 1 {
			t.Fatal("fired timer was applied twice")
		}
		assertLogContains(t, r, "event dropped", "stale_timer")
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		timers, _ = r.scheduler.snapshot()
		var second Timer
		for _, timer := range timers {
			if timer.Name == "repeat" && timer.Gen == 2 {
				second = timer
			}
		}
		if second.TimerID == "" || second.TimerID == first.TimerID {
			t.Fatal("timer generation did not advance")
		}
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, second)); err != nil {
			t.Fatal(err)
		}
		if number(currentRecord(t, r, "SRE-12").Data["count"]) != 2 {
			t.Fatal("re-armed timer did not apply once")
		}
	})
	t.Run("Retained event window evicts sixty fifth", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "event-0", nil)
		for i := 1; i <= 64; i++ {
			if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", fmt.Sprintf("event-%d", i), uint64(i+1)); err != nil {
				t.Fatal(err)
			}
		}
		record := currentRecord(t, r, "SRE-12")
		if len(record.EventIDs) != 64 || record.EventIDs[0] != "event-1" || containsString(record.EventIDs, "event-0") {
			t.Fatalf("event window %#v", record.EventIDs)
		}
		before := record.Revision()
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "event-64", 100); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("retained event was re-evaluated")
		}
	})
}

func TestEFR14TransitionErrorsTerminal(t *testing.T) {
	t.Run("CEL error in result handler", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":slots["missing"].state}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		if err := respondToCommand(t, r.engine, command, "ok", 2); err != nil {
			t.Fatalf("CEL error caused redelivery: %v", err)
		}
		record := currentRecord(t, r, "SRE-12")
		if record.Status != "failed" || record.Class != "transition_error" || record.Slots["q"].Status != "cancelled" {
			t.Fatalf("CEL error outcome %#v", record)
		}
		assertLogContains(t, r, "process failed", "transition_error")
	})
	t.Run("Transition failure does not echo secret values", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":event.data.secret}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: mustJSONDirect(map[string]any{"ticket": "SRE-12", "secret": "canary-token"}), MsgID: "m2", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "SRE-12")
		errorValue, _ := record.Result["error"].(map[string]any)
		if message, _ := errorValue["message"].(string); strings.Contains(message, "canary-token") || message != "transition_error" {
			t.Fatalf("terminal error echoed a transition value: %#v", errorValue)
		}
		if strings.Contains(r.logger.String(), "canary-token") {
			t.Fatalf("failure log echoed a transition value: %s", r.logger.String())
		}
	})
}

func TestEFR15ProcessModuleCalls(t *testing.T) {
	t.Run("High-level module calls lower module", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"render","target":"panel_render_attach","args":{},"timeout":"1m"}]}'
  result: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'`), "targets: [grafana.render_panel]", "targets: [panel_render_attach]", 1)
		r := newRig(t, text)
		child := newRig(t, callableYAML("panel_render_attach", "grafana.render_panel", `  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'`))
		r.modules[child.def.Name] = child.def
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		invocation := latestCommand(t, r)
		if invocation.Target != "proc" || invocation.Op != "panel_render_attach" {
			t.Fatalf("module command frame %#v", invocation)
		}
		if err := deliverCommand(child.engine, invocation, 2); err != nil {
			t.Fatal(err)
		}
		results := child.publisher.bySubject("aegis.res.enrich")
		if len(results) != 1 {
			t.Fatalf("child results %#v", child.publisher.snapshot())
		}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.res.enrich", Data: results[0].Data, MsgID: results[0].MsgID, Seq: 3}); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "SRE-12")
		if record.Status != "completed" || record.Slots["render"].Status != "completed" {
			t.Fatalf("parent did not finish: %#v", record)
		}
	})
	t.Run("Pure level declared as module", func(t *testing.T) {
		_, err := ParseDefinition([]byte(callableYAML("pure", "", "  start: '{\"state\":\"idle\"}'")), "pure.yaml")
		if err == nil || !strings.Contains(err.Error(), "helper") {
			t.Fatalf("pure module accepted: %v", err)
		}
	})
	t.Run("Target becomes unknown", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"legacy","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working","data":{"code":result.error.code}}'`))
		r.engine.resolver = ResolverFunc(func(context.Context, string) (TargetResolution, error) {
			return TargetResolution{Status: "unknown"}, nil
		})
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if len(r.publisher.bySubject("aegis.cmd.grafana.render_panel")) != 0 {
			t.Fatal("unknown target command published")
		}
		results := r.publisher.bySubject("aegis.res.enrich")
		if len(results) != 1 {
			t.Fatalf("synthetic result absent: %#v", r.publisher.snapshot())
		}
		result := decodePublication[Result](t, results[0])
		if result.Attempts != 0 || result.Error.Class != "precondition" || result.Error.Code != "target_unknown" {
			t.Fatalf("synthetic result %#v", result)
		}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.res.enrich", Data: results[0].Data, MsgID: results[0].MsgID, Seq: 2}); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "SRE-12")
		if record.Status != "running" || record.Data["code"] != "target_unknown" {
			t.Fatalf("type did not continue: %#v", record)
		}
	})
}

func TestEFR16ProcessLimits(t *testing.T) {
	t.Run("Lifetime expires while waiting", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		timers, _ := r.scheduler.snapshot()
		var lifetime Timer
		for _, timer := range timers {
			if timer.Name == "sys:lifetime" {
				lifetime = timer
			}
		}
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, lifetime)); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "SRE-12")
		if record.Status != "failed" || record.Class != "expired" || record.Slots["q"].Status != "cancelled" {
			t.Fatalf("lifetime outcome %#v", record)
		}
	})
	t.Run("Depth 4 accepted and depth exceeded", func(t *testing.T) {
		r := newRig(t, callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`))
		if err := deliverCommand(r.engine, moduleCommand(r.def, "depth4", "", 4), 1); err != nil {
			t.Fatal(err)
		}
		if latestCommand(t, r).Caller.Depth != 5 {
			t.Fatalf("outgoing depth %d", latestCommand(t, r).Caller.Depth)
		}
		other := newRig(t, callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"working"}'`))
		if err := deliverCommand(other.engine, moduleCommand(other.def, "depth5", "", 5), 2); err != nil {
			t.Fatal(err)
		}
		result := decodePublication[Result](t, other.publisher.bySubject("aegis.res.caller")[0])
		if result.Status != "failed" || result.Error.Class != "invalid" {
			t.Fatalf("over-depth result %#v", result)
		}
		if err := deliverCommand(other.engine, moduleCommand(other.def, "depth5", "", 5), 3); err != nil {
			t.Fatal(err)
		}
		if len(other.publisher.bySubject("aegis.res.caller")) != 2 {
			t.Fatal("duplicate over-depth command did not republish")
		}
	})
	t.Run("Maximum transitions boundary", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		record := currentRecord(t, r, "SRE-12")
		record.Transitions = 1000
		if err := r.engine.saveRecord(context.Background(), record); err != nil {
			t.Fatal(err)
		}
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Class != "transition_error" {
			t.Fatal("transition 1001 was accepted for a bounded process")
		}
	})
	t.Run("Aggregator is not a level", func(t *testing.T) {
		middle := newRig(t, callableYAML("middle", "aggregate", `  start: '{"state":"working","calls":[{"slot":"agg","target":"aggregate","args":{},"timeout":"1m","key":"family"}]}'`))
		aggregate := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working","calls":[{"slot":"sink","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  call: '{"state":"working"}'`, true))
		middle.modules[aggregate.def.Name] = aggregate.def
		aggregate.modules[aggregate.def.Name] = aggregate.def
		if err := deliverCommand(middle.engine, moduleCommand(middle.def, "middle", "", 2), 1); err != nil {
			t.Fatal(err)
		}
		invocation := latestCommand(t, middle)
		if invocation.Caller.Depth != 2 {
			t.Fatalf("transparent invocation depth %d", invocation.Caller.Depth)
		}
		if err := deliverCommand(aggregate.engine, invocation, 2); err != nil {
			t.Fatal(err)
		}
		if latestCommand(t, aggregate).Caller.Depth != 3 {
			t.Fatalf("aggregator sink depth %d", latestCommand(t, aggregate).Caller.Depth)
		}
	})
}

func TestEFR17IsolationBetweenProcesses(t *testing.T) {
	t.Run("Two processes render same panel", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"render","target":"grafana.render_panel","args":{"panel":7},"timeout":"1m"}]}'
  result: '{"state":"working"}'`))
		startEvent(t, r.engine, "P1", "m1", nil)
		startEvent(t, r.engine, "P2", "m2", nil)
		commands := r.publisher.bySubject("aegis.cmd.grafana.render_panel")
		first := decodePublication[Command](t, commands[0])
		second := decodePublication[Command](t, commands[1])
		if first.CmdID == second.CmdID || first.EffectKey == second.EffectKey {
			t.Fatal("process identities collided")
		}
		if err := respondToCommand(t, r.engine, first, "ok", 3); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "P1").Slots["render"].Status != "completed" || currentRecord(t, r, "P2").Slots["render"].Status != "armed" {
			t.Fatal("result crossed process isolation")
		}
	})
}

func TestEFR18Cancellation(t *testing.T) {
	t.Run("Module slot times out", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"ctx","target":"context_alert","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`), "targets: [grafana.render_panel]", "targets: [context_alert]", 1)
		r := newRig(t, text)
		child := newRig(t, callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"working"}'`))
		r.modules[child.def.Name] = child.def
		r.publisher.hook = func(p Publication) error {
			if p.Subject == "aegis.sig.context_alert" {
				if currentRecord(t, r, "SRE-12").Slots["ctx"].Status != "timed_out" {
					t.Fatal("cancel published before timeout commit")
				}
			}
			return nil
		}
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		timers, _ := r.scheduler.snapshot()
		var deadline Timer
		for _, timer := range timers {
			if timer.Name == "slot:ctx" {
				deadline = timer
			}
		}
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, deadline)); err != nil {
			t.Fatal(err)
		}
		cancels := r.publisher.bySubject("aegis.sig.context_alert")
		if len(cancels) != 1 {
			t.Fatalf("child cancel absent: %#v", r.publisher.snapshot())
		}
		payload := decodePublication[map[string]any](t, cancels[0])
		if payload["pid"] != ModuleID(latestCommand(t, r).CmdID) || payload["op"] != "cancel" || cancels[0].MsgID != "sig:"+ModuleID(latestCommand(t, r).CmdID)+":cancel" {
			t.Fatalf("cancel payload %#v", payload)
		}
	})
	t.Run("Result after cancel", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"snap","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'
  signal: '{"state":"working","cancel":["snap"]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		before := currentRecord(t, r, "SRE-12").Revision()
		if err := respondToCommand(t, r.engine, command, "ok", 3); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("late result changed cancelled slot")
		}
		assertLogContains(t, r, "result dropped", "not_armed")
	})
}

func TestEFR21OpenLifetimeRootProcess(t *testing.T) {
	openYAML := func(options, transitions string) string {
		text := rootYAML(transitions)
		// An open process declares no bounded limits.
		text = strings.Replace(text, "max_lifetime: 1h\nmax_transitions: 1000\n", "", 1)
		return strings.Replace(text, "max_slots: 8", "lifetime: open\n"+options+"max_slots: 8", 1)
	}
	t.Run("Transition arms reserved idle timer", func(t *testing.T) {
		r := newRig(t, openYAML("", `  start: '{"state":"working","timers":[{"name":"sys:idle","after":"1h"}]}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if currentRecord(t, r, "SRE-12").Class != "transition_error" {
			t.Fatal("reserved timer was accepted")
		}
		for _, timer := range currentRecord(t, r, "SRE-12").Timers {
			if timer.Status == "pending" {
				t.Fatalf("timer armed after failure: %#v", timer)
			}
		}
	})
	t.Run("Ticket closes", func(t *testing.T) {
		r := newRig(t, openYAML("close_on: [aegis.ticket.closed]\n", `  start: '{"state":"working","calls":[{"slot":"snap","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  signal: '{"state":"working"}'
  result: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if err := signalEvent(r.engine, "aegis.ticket.closed", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "SRE-12")
		if record.Status != "closed" || record.Slots["snap"].Status != "cancelled" {
			t.Fatalf("close outcome %#v", record)
		}
	})
	t.Run("Process without close_on finishes plan", func(t *testing.T) {
		r := newRig(t, openYAML("", `  start: '{"state":"working","calls":[{"slot":"ctx","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  signal: '{"state":"working"}'
  result: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if err := signalEvent(r.engine, "aegis.ticket.closed", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Status != "running" {
			t.Fatal("closing signal forced termination without close_on")
		}
		if err := respondToCommand(t, r.engine, latestCommand(t, r), "ok", 3); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Status != "completed" {
			t.Fatal("terminal result did not finish plan")
		}
	})
	t.Run("Idle expiry and restart preserve generations", func(t *testing.T) {
		text := openYAML("", `  start: '{"state":"working","data":{"restarted":event.restarted},"calls":[{"slot":"ctx","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  signal: '{"state":"working"}'
  result: '{"state":"working"}'`)
		text = strings.Replace(text, "start: [{subject: aegis.ticket, key: 'data.ticket'}]", "start: [{subject: aegis.ticket, key: 'data.ticket'}, {subject: aegis.ticket.repeat, key: 'data.ticket'}]", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		firstGen := currentRecord(t, r, "SRE-12").Slots["ctx"].Gen
		timers, _ := r.scheduler.snapshot()
		var idle Timer
		for _, timer := range timers {
			if timer.Name == "sys:idle" {
				idle = timer
			}
		}
		if idle.TimerID == "" {
			t.Fatal("idle timer absent")
		}
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, idle)); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Status != "expired" {
			t.Fatal("idle did not expire process")
		}
		if err := signalEvent(r.engine, "aegis.ticket.repeat", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "SRE-12")
		if record.Data["restarted"] != true || record.Slots["ctx"].Gen != firstGen+1 || record.Status != "running" {
			t.Fatalf("restart outcome %#v", record)
		}
	})
	t.Run("Idle timer re-armed while slot armed", func(t *testing.T) {
		r := newRig(t, openYAML("", `  start: '{"state":"working","calls":[{"slot":"ctx","target":"grafana.render_panel","args":{},"timeout":"24h"}]}'
  signal: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		r.clock.Advance(time.Hour)
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		timer := currentRecord(t, r, "SRE-12").Timers["sys:idle"]
		if timer == nil || !timer.Due.Equal(r.clock.Now().Add(6*24*time.Hour)) {
			t.Fatalf("idle due %#v", timer)
		}
	})
	t.Run("Open process ignores transition cap", func(t *testing.T) {
		r := newRig(t, openYAML("", `  start: '{"state":"working"}'
  signal: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		record := currentRecord(t, r, "SRE-12")
		record.Transitions = 1500
		if err := r.engine.saveRecord(context.Background(), record); err != nil {
			t.Fatal(err)
		}
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "m2", 2); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Transitions != 1501 {
			t.Fatal("open process hit max_transitions")
		}
	})
	t.Run("Open ticketed link does not expire and none needs location", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","data":{"ticket":"SRE-12"}}'`), "name: enrich", "name: link", 1)
		text = strings.Replace(text, "max_slots: 8\nmax_lifetime: 1h\nmax_transitions: 1000", "lifetime: open\nidle_timeout: none\nrecord: {bucket: data, key: 'link.{key}'}\nmax_slots: 8", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "H", "m1", nil)
		entryBefore, _ := r.data.Get(context.Background(), "link.H")
		r.clock.Advance(30 * 24 * time.Hour)
		entryAfter, _ := r.data.Get(context.Background(), "link.H")
		if string(entryBefore.Value) != string(entryAfter.Value) || currentRecord(t, r, "H").Timers["sys:idle"] != nil {
			t.Fatal("idle_timeout none changed or expired link")
		}
		invalid := openYAML("idle_timeout: none\n", "  start: '{\"state\":\"working\"}'")
		// PRC-1 startup failure names the process type (and the file).
		_, err := ParseDefinition([]byte(invalid), "invalid.yaml")
		if err == nil || !strings.Contains(err.Error(), `process type "enrich"`) || !strings.Contains(err.Error(), "idle_timeout none requires a record location") ||
			!strings.Contains(err.Error(), "invalid.yaml") {
			t.Fatalf("idle_timeout none without record: %v", err)
		}
	})
	t.Run("Old created event after close", func(t *testing.T) {
		r := newRig(t, openYAML("close_on: [aegis.ticket.closed]\n", `  start: '{"state":"working"}'
  signal: '{"state":"working"}'`))
		startEvent(t, r.engine, "SRE-12", "created", nil)
		if err := signalEvent(r.engine, "aegis.ticket.closed", "SRE-12", "close", 2); err != nil {
			t.Fatal(err)
		}
		before := currentRecord(t, r, "SRE-12").Revision()
		// The duplicate-window is not relied on: a different delivery sequence
		// still carries the retained event ID, while an old non-retained start
		// on a default-location closed record is terminal and cannot restart.
		if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "old-after-window", 3); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("old created event restarted default-location closed record")
		}
		assertLogContains(t, r, "event dropped", "terminal_process")
	})
	t.Run("Closed link reopens with data", func(t *testing.T) {
		// The start transition reads the carried member: the second start event
		// carries no episode, so episode 3 can only appear if the runtime kept
		// the first incarnation's data across the closed-link restart.
		text := strings.Replace(rootYAML(`  start: '{"state":"working","data":{"episode":(has(data.episode) ? data.episode+1 : event.data.episode+1),"restarted":event.restarted}}'
  signal: '{"state":"working"}'`), "name: enrich", "name: link", 1)
		text = strings.Replace(text, "max_slots: 8\nmax_lifetime: 1h\nmax_transitions: 1000", "lifetime: open\nidle_timeout: none\nrecord: {bucket: data, key: 'link.{key}'}\nmax_slots: 8", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "H", "m1", map[string]any{"episode": 1})
		if got := number(currentRecord(t, r, "H").Data["episode"]); got != 2 {
			t.Fatalf("first incarnation episode = %d, want 2", got)
		}
		record := currentRecord(t, r, "H")
		record.Status = "closed"
		if err := r.engine.saveRecord(context.Background(), record); err != nil {
			t.Fatal(err)
		}
		startEvent(t, r.engine, "H", "m2", nil)
		record = currentRecord(t, r, "H")
		if record.Data["restarted"] != true || number(record.Data["episode"]) != 3 || record.Status != "running" {
			t.Fatalf("closed location restart %#v", record)
		}
	})
}

func TestEFR24ReplicaIndependence(t *testing.T) {
	t.Run("Two replicas handle one process", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"count":0},"calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"},{"slot":"r","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working","data":{"count":data.count+1}}'`))
		second := r.newEngine(t)
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		commands := r.publisher.bySubject("aegis.cmd.grafana.render_panel")
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for i, publication := range commands {
			engine := r.engine
			if i == 1 {
				engine = second
			}
			cmd := decodePublication[Command](t, publication)
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs <- retryCAS(func() error { return respondToCommand(t, engine, cmd, "ok", uint64(i+1)) })
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		if number(currentRecord(t, r, "SRE-12").Data["count"]) != 2 {
			t.Fatal("independent replicas lost an event")
		}
	})
}

func TestEFR25WaitingSignalDelivery(t *testing.T) {
	waitingYAML := rootYAML(`  start: '{"state":"working","calls":[{"slot":"send","target":"grafana.render_panel","args":{},"timeout":"10m"}]}'
  result: '{"state":"working"}'
  waiting: '{"state":"working","note":"waiting_seen"}'`)
	waitingYAML = strings.Replace(waitingYAML, "max_slots: 8", "on_waiting: '{\"state\":\"working\",\"note\":\"waiting_seen\"}'\nmax_slots: 8", 1)
	waitingSignal := func(r *rig, command Command, seq int, expected string) Delivery {
		payload := map[string]any{"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
			"target": command.Target, "op": command.Op, "caller": command.Caller, "seq": seq,
			"at": "2026-11-22T10:02:00.000Z", "reason": "local_limit",
			"limiter_keys": []string{"grafana.render_panel"}, "expected_start": expected,
			"wait_ms": 60000, "deferrals": 1, "queued_ahead": 2,
			"rate":      map[string]any{"per_second": 0.5, "burst": 2},
			"not_after": command.NotAfter, "effect_key": command.EffectKey}
		return Delivery{Subject: "aegis.wait.enrich", Data: mustJSONDirect(payload), MsgID: fmt.Sprintf("wait:%s:%d", command.CmdID, seq), Seq: uint64(seq + 10)}
	}
	t.Run("Waiting before deadline", func(t *testing.T) {
		r := newRig(t, waitingYAML)
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		deadline := currentRecord(t, r, "SRE-12").Slots["send"].Deadline
		if err := r.engine.Handle(context.Background(), waitingSignal(r, command, 1, "2026-11-22T10:03:00.000Z")); err != nil {
			t.Fatal(err)
		}
		slot := currentRecord(t, r, "SRE-12").Slots["send"]
		if slot.Status != "armed" || slot.Gen != 1 || !slot.Deadline.Equal(deadline) || slot.Waiting["expected_start"] != "2026-11-22T10:03:00.000Z" {
			t.Fatalf("waiting changed bound: %#v", slot)
		}
		assertLogContains(t, r, "process transition", "waiting_seen")
	})
	t.Run("Waiting beyond deadline and stale sequence", func(t *testing.T) {
		r := newRig(t, waitingYAML)
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		deadline := time.Date(2026, 11, 22, 10, 10, 0, 0, time.UTC)
		if slot := currentRecord(t, r, "SRE-12").Slots["send"]; !slot.Deadline.Equal(deadline) {
			t.Fatalf("slot deadline = %s, want 10:10", slot.Deadline)
		}
		if err := r.engine.Handle(context.Background(), waitingSignal(r, command, 2, "2026-11-22T10:25:00.000Z")); err != nil {
			t.Fatal(err)
		}
		slot := currentRecord(t, r, "SRE-12").Slots["send"]
		if slot.Waiting["beyond_deadline"] != true || latestCommand(t, r).NotAfter != command.NotAfter {
			t.Fatalf("beyond deadline not flagged or bound changed: %#v", slot)
		}
		if !slot.Deadline.Equal(deadline) || slot.Status != "armed" {
			t.Fatalf("beyond-deadline wait moved the slot bound: %#v", slot)
		}
		before := currentRecord(t, r, "SRE-12").Revision()
		if err := r.engine.Handle(context.Background(), waitingSignal(r, command, 1, "2026-11-22T10:03:00.000Z")); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("stale waiting sequence changed record")
		}
		assertLogContains(t, r, "wait dropped", "stale_seq")
		// THEN the slot ends by its deadline timer under EFR-10: nothing
		// cancelled it, so firing the timer at 10:10 must settle it.
		r.clock.Set(deadline)
		timers, _ := r.scheduler.snapshot()
		timer, armed := timers[slot.TimerID]
		if !armed {
			t.Fatalf("deadline timer %s was cancelled while the slot stayed armed", slot.TimerID)
		}
		if err := r.engine.Handle(context.Background(), timerDelivery(t, r, timer)); err != nil {
			t.Fatal(err)
		}
		if ended := currentRecord(t, r, "SRE-12").Slots["send"]; ended.Status != "timed_out" {
			t.Fatalf("slot status after deadline timer = %s, want timed_out", ended.Status)
		}
	})
	t.Run("Late waiting after result", func(t *testing.T) {
		r := newRig(t, waitingYAML)
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		if err := respondToCommand(t, r.engine, command, "ok", 2); err != nil {
			t.Fatal(err)
		}
		before := currentRecord(t, r, "SRE-12").Revision()
		if err := r.engine.Handle(context.Background(), waitingSignal(r, command, 3, "2026-11-22T10:03:00.000Z")); err != nil {
			t.Fatal(err)
		}
		if currentRecord(t, r, "SRE-12").Revision() != before {
			t.Fatal("late waiting changed completed slot")
		}
		assertLogContains(t, r, "wait dropped", "not_armed")
	})
	t.Run("Callable module forwards waiting", func(t *testing.T) {
		text := callableYAML("context_alert", "grafana.render_panel", `  start: '{"state":"working","calls":[{"slot":"send","target":"grafana.render_panel","args":{},"timeout":"10m"}]}'`)
		text = strings.Replace(text, "max_slots: 8", "on_waiting: '{\"state\":state,\"wait\":true}'\nmax_slots: 8", 1)
		r := newRig(t, text)
		invocation := moduleCommand(r.def, "invoke", "", 1)
		if err := deliverCommand(r.engine, invocation, 1); err != nil {
			t.Fatal(err)
		}
		command := latestCommand(t, r)
		payload := map[string]any{"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
			"target": command.Target, "op": command.Op, "caller": command.Caller, "seq": 7,
			"at": formatTime(r.clock.Now()), "reason": "limited", "effect_key": command.EffectKey}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.wait.context_alert", Data: mustJSONDirect(payload), MsgID: "wait:child:7", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		forwarded := r.publisher.bySubject("aegis.wait.caller")
		if len(forwarded) != 1 || forwarded[0].MsgID != "wait:invoke:7" {
			t.Fatalf("forwarded waits %#v", forwarded)
		}
		body := decodePublication[map[string]any](t, forwarded[0])
		if body["cmd_id"] != "invoke" || body["reason"] != "limited" || body["seq"] != float64(7) {
			t.Fatalf("forwarded frame %#v", body)
		}
	})
}

func keyedYAML(name, target, transitions string, transparent bool) string {
	depth := ""
	if transparent {
		depth = "depth: transparent\n"
	}
	return `kind: process
name: ` + name + `
initial: idle
callable: true
keyed: true
` + depth + `targets: [` + target + `]
max_slots: 8
max_lifetime: 1h
max_transitions: 1000
states:
  idle: {}
  working: {}
  done: {terminal: true}
transitions:
` + transitions
}

func TestEFR27KeyedModuleCalls(t *testing.T) {
	t.Run("Two callers reach one aggregator", func(t *testing.T) {
		transitions := `  start: '{"state":"working","replies":[{"cmd_id":event.data.cmd_id,"status":"ok","output":{"outcome":"complete","caller":event.data.cmd_id}}]}'
  call: '{"state":"working","replies":[{"cmd_id":event.data.cmd_id,"status":"ok","output":{"outcome":"complete","caller":event.data.cmd_id}}]}'`
		r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", transitions, false))
		first := moduleCommand(r.def, "C1", "yt_repeat:ITI-42", 1)
		second := moduleCommand(r.def, "C2", "yt_repeat:ITI-42", 1)
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for i, command := range []Command{first, second} {
			wg.Add(1)
			go func(seq int) {
				defer wg.Done()
				errs <- retryCAS(func() error { return deliverCommand(r.engine, command, uint64(seq+1)) })
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		entries, _ := r.proc.List(context.Background(), "proc.aggregate.")
		results := r.publisher.bySubject("aegis.res.caller")
		if len(entries) != 1 {
			t.Fatalf("shared instance records=%d, want exactly 1", len(entries))
		}
		// EFR-27: each caller SHALL receive exactly one result. A CAS replay of
		// an answer republishes with the same stream message id ("res:<cmd_id>")
		// and the same bytes, which the bus collapses into the one message the
		// caller sees, so exactly-one is asserted per message identity: one
		// distinct result per caller cmd_id, every replay byte-identical, and
		// no result for any other caller.
		distinct := map[string]map[string]int{}
		for _, publication := range results {
			result := decodePublication[Result](t, publication)
			if result.Output["caller"] != result.CmdID {
				t.Fatalf("result crossed callers: %#v", result)
			}
			if publication.MsgID != "res:"+result.CmdID {
				t.Fatalf("result %s published under message id %s", result.CmdID, publication.MsgID)
			}
			if distinct[result.CmdID] == nil {
				distinct[result.CmdID] = map[string]int{}
			}
			distinct[result.CmdID][string(publication.Data)]++
		}
		for _, id := range []string{"C1", "C2"} {
			payloads, ok := distinct[id]
			if !ok {
				location, _ := r.engine.locationFor("", KeyedModuleID("aggregate", "yt_repeat:ITI-42"))
				record, _ := r.engine.loadAt(context.Background(), location)
				t.Fatalf("caller %s received no result; record=%#v; publications=%#v", id, record, r.publisher.snapshot())
			}
			if len(payloads) != 1 {
				t.Fatalf("caller %s received %d distinct results, want exactly one", id, len(payloads))
			}
		}
		if len(distinct) != 2 {
			ids := make([]string, 0, len(distinct))
			for id := range distinct {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			t.Fatalf("results published for callers %v, want exactly C1 and C2", ids)
		}
	})
	t.Run("Missing key", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"agg","target":"aggregate","args":{},"timeout":"1m"}]}'
  result: '{"state":"working","data":{"code":result.error.code}}'`), "targets: [grafana.render_panel]", "targets: [aggregate]", 1)
		r := newRig(t, text)
		aggregate := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working"}'`, false))
		r.modules[aggregate.def.Name] = aggregate.def
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if len(r.publisher.bySubject("aegis.cmd.proc.aggregate")) != 0 {
			t.Fatal("missing-key command published")
		}
		results := r.publisher.bySubject("aegis.res.enrich")
		if len(results) != 1 || decodePublication[Result](t, results[0]).Error.Code != "args_schema" {
			t.Fatalf("missing-key result %#v", results)
		}
	})
	t.Run("Reply for unknown caller", func(t *testing.T) {
		r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working","replies":[{"cmd_id":"unknown","status":"ok","output":{"outcome":"complete"}}]}'`, false))
		if err := deliverCommand(r.engine, moduleCommand(r.def, "real", "key", 1), 1); err != nil {
			t.Fatal(err)
		}
		results := r.publisher.bySubject("aegis.res.caller")
		if len(results) != 1 {
			t.Fatalf("unknown reply or duplicate result published: %#v", results)
		}
		result := decodePublication[Result](t, results[0])
		if result.CmdID != "real" || result.Error.Class != "transition_error" {
			t.Fatalf("error result %#v", result)
		}
	})
	t.Run("Cancel removes only its caller", func(t *testing.T) {
		r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working"}'
  call: '{"state":"working"}'
  call_cancelled: '{"state":"working"}'`, false))
		pid := KeyedModuleID("aggregate", "key")
		if err := deliverCommand(r.engine, moduleCommand(r.def, "C1", "key", 1), 1); err != nil {
			t.Fatal(err)
		}
		if err := deliverCommand(r.engine, moduleCommand(r.def, "C2", "key", 1), 2); err != nil {
			t.Fatal(err)
		}
		payload := map[string]any{"pid": pid, "op": "cancel", "cmd_id": "C1"}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.sig.aggregate", Data: mustJSONDirect(payload), MsgID: "cancel:C1", Seq: 3}); err != nil {
			t.Fatal(err)
		}
		location, _ := r.engine.locationFor("", pid)
		record, _ := r.engine.loadAt(context.Background(), location)
		if _, exists := record.Callers["C1"]; exists {
			t.Fatal("cancelled caller remains")
		}
		if _, exists := record.Callers["C2"]; !exists || record.Status != "running" {
			t.Fatal("cancel ended shared instance or other caller")
		}
	})
	t.Run("Terminal instance closes callers and preserves answered replay", func(t *testing.T) {
		r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working","replies":[{"cmd_id":event.data.cmd_id,"status":"ok","output":{"outcome":"complete"}}]}'
  call: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'`, false))
		first := moduleCommand(r.def, "first", "key", 1)
		if err := deliverCommand(r.engine, first, 1); err != nil {
			t.Fatal(err)
		}
		second := moduleCommand(r.def, "second", "key", 1)
		if err := deliverCommand(r.engine, second, 2); err != nil {
			t.Fatal(err)
		}
		results := r.publisher.bySubject("aegis.res.caller")
		if len(results) != 2 || decodePublication[Result](t, results[1]).Error.Code != "keyed_closed" {
			t.Fatalf("remaining caller was not closed: %#v", results)
		}
		// A new generation keeps no caller/generation state, but the answered
		// history allows an old duplicate to receive its original result.
		third := moduleCommand(r.def, "third", "key", 1)
		if err := deliverCommand(r.engine, third, 3); err != nil {
			t.Fatal(err)
		}
		if err := deliverCommand(r.engine, first, 4); err != nil {
			t.Fatal(err)
		}
		if len(r.publisher.bySubject("aegis.res.caller")) != 4 {
			t.Fatal("answered duplicate was not republished")
		}
		replayed := decodePublication[Result](t, r.publisher.bySubject("aegis.res.caller")[3])
		if replayed.CmdID != "first" || replayed.Status != "ok" {
			t.Fatalf("replayed answered result %#v", replayed)
		}
	})
	t.Run("Answered history and key boundaries", func(t *testing.T) {
		r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working"}'`, false))
		record := eRecordForSize(r, "key")
		record.Callers = map[string]Command{}
		for i := 0; i < 257; i++ {
			id := fmt.Sprintf("C%03d", i)
			record.Callers[id] = moduleCommand(r.def, id, "key", 1)
		}
		replies := []Reply{}
		for i := 0; i < 257; i++ {
			replies = append(replies, Reply{CmdID: fmt.Sprintf("C%03d", i), Status: "ok", Output: map[string]any{"outcome": "complete"}})
		}
		if err := r.engine.applyReplies(record, replies, r.clock.Now(), nil); err != nil {
			t.Fatal(err)
		}
		if len(record.Answered) != 256 || record.Answered[0].CmdID != "C001" {
			t.Fatalf("answered bound first=%s len=%d", record.Answered[0].CmdID, len(record.Answered))
		}
		for _, length := range []int{1, 128} {
			call := []any{map[string]any{"slot": "q", "target": "aggregate", "args": map[string]any{}, "timeout": "1m", "key": strings.Repeat("k", length)}}
			if _, err := parseCalls(call); err != nil {
				t.Fatalf("valid key length %d rejected: %v", length, err)
			}
		}
		call := []any{map[string]any{"slot": "q", "target": "aggregate", "args": map[string]any{}, "timeout": "1m", "key": strings.Repeat("k", 129)}}
		if _, err := parseCalls(call); err == nil {
			t.Fatal("129-character key accepted")
		}
	})
	t.Run("Every caller command is validated without shared record mutation", func(t *testing.T) {
		r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working"}'
  call: '{"state":"working"}'`, false))
		r.def.ArgsValidator = SchemaValidatorFunc(func(v any) error {
			args, _ := v.(map[string]any)
			if args["value"] == "bad" {
				return errors.New("invalid argument")
			}
			return nil
		})
		if err := deliverCommand(r.engine, moduleCommand(r.def, "valid", "key", 1), 1); err != nil {
			t.Fatal(err)
		}
		pid := KeyedModuleID("aggregate", "key")
		location, _ := r.engine.locationFor("", pid)
		before, _ := r.engine.loadAt(context.Background(), location)
		bad := moduleCommand(r.def, "bad", "key", 1)
		bad.Args["value"] = "bad"
		if err := deliverCommand(r.engine, bad, 2); err != nil {
			t.Fatal(err)
		}
		after, _ := r.engine.loadAt(context.Background(), location)
		if after.Revision() != before.Revision() {
			t.Fatal("invalid subsequent caller mutated shared record")
		}
		results := r.publisher.bySubject("aegis.res.caller")
		if len(results) != 1 || decodePublication[Result](t, results[0]).Error.Code != "args_schema" {
			t.Fatalf("invalid subsequent caller result %#v", results)
		}
		overDepth := moduleCommand(r.def, "deep", "key", 5)
		if err := deliverCommand(r.engine, overDepth, 3); err != nil {
			t.Fatal(err)
		}
		afterDepth, _ := r.engine.loadAt(context.Background(), location)
		if afterDepth.Revision() != before.Revision() {
			t.Fatal("over-depth subsequent caller mutated shared record")
		}
		results = r.publisher.bySubject("aegis.res.caller")
		if len(results) != 2 || decodePublication[Result](t, results[1]).Error.Code != "depth_exceeded" {
			t.Fatalf("over-depth subsequent caller result %#v", results)
		}
		missingRig := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working"}'`, false))
		missing := moduleCommand(missingRig.def, "missing", "", 1)
		if err := deliverCommand(missingRig.engine, missing, 1); err != nil {
			t.Fatal(err)
		}
		if entries, _ := missingRig.proc.List(context.Background(), "proc.aggregate."); len(entries) != 0 {
			t.Fatal("missing-key command created a shared record")
		}
		missingResults := missingRig.publisher.bySubject("aegis.res.caller")
		if len(missingResults) != 1 || decodePublication[Result](t, missingResults[0]).Error.Code != "args_schema" {
			t.Fatalf("missing-key direct command result %#v", missingResults)
		}
	})
	t.Run("Cancel before start is isolated per keyed caller", func(t *testing.T) {
		r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working"}'
  call: '{"state":"working"}'`, false))
		pid := KeyedModuleID("aggregate", "key")
		cancel := map[string]any{"pid": pid, "op": "cancel", "cmd_id": "cancelled"}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.sig.aggregate", Data: mustJSONDirect(cancel), MsgID: "cancel:cancelled", Seq: 1}); err != nil {
			t.Fatal(err)
		}
		if err := deliverCommand(r.engine, moduleCommand(r.def, "other", "key", 1), 2); err != nil {
			t.Fatal(err)
		}
		location, _ := r.engine.locationFor("", pid)
		record, _ := r.engine.loadAt(context.Background(), location)
		if record.Status != "running" {
			t.Fatalf("one caller's tombstone blocked another caller: %#v", record)
		}
		if _, exists := record.Callers["other"]; !exists {
			t.Fatal("other caller did not start shared instance")
		}
		if err := deliverCommand(r.engine, moduleCommand(r.def, "cancelled", "key", 1), 3); err != nil {
			t.Fatal(err)
		}
		results := r.publisher.bySubject("aegis.res.caller")
		if len(results) != 1 {
			t.Fatalf("cancelled caller results %#v", results)
		}
		result := decodePublication[Result](t, results[0])
		if result.CmdID != "cancelled" || result.Status != "cancelled" || result.Error.Code != "cancelled" {
			t.Fatalf("cancel-before-start result %#v", result)
		}
		record, _ = r.engine.loadAt(context.Background(), location)
		if _, exists := record.Callers["cancelled"]; exists || record.Transitions != 1 {
			t.Fatalf("cancelled caller ran a transition or joined callers: %#v", record)
		}
	})
	t.Run("Keyed cancellations have distinct stream identities", func(t *testing.T) {
		child := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working"}'`, false))
		text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"agg","target":"aggregate","args":{},"timeout":"1m","key":"shared"}]}'
  signal: '{"state":"working","cancel":["agg"]}'`), "targets: [grafana.render_panel]", "targets: [aggregate]", 1)
		r := newRig(t, text)
		r.modules[child.def.Name] = child.def
		startEvent(t, r.engine, "P1", "p1", nil)
		startEvent(t, r.engine, "P2", "p2", nil)
		if err := signalEvent(r.engine, "aegis.ticket", "P1", "cancel-p1", 3); err != nil {
			t.Fatal(err)
		}
		if err := signalEvent(r.engine, "aegis.ticket", "P2", "cancel-p2", 4); err != nil {
			t.Fatal(err)
		}
		cancels := r.publisher.bySubject("aegis.sig.aggregate")
		if len(cancels) != 2 || cancels[0].MsgID == cancels[1].MsgID {
			t.Fatalf("shared keyed child cancellations would be deduplicated: %#v", cancels)
		}
		seen := map[string]bool{}
		for _, publication := range cancels {
			payload := decodePublication[map[string]any](t, publication)
			cmdID, _ := payload["cmd_id"].(string)
			seen[cmdID] = true
			if !strings.HasPrefix(publication.MsgID, "sig:"+KeyedModuleID("aggregate", "shared")+":cancel:") || cmdID == "" {
				t.Fatalf("keyed cancellation identity %#v payload %#v", publication, payload)
			}
		}
		if len(seen) != 2 {
			t.Fatalf("cancellation payloads identify only %v", seen)
		}
	})
	t.Run("Successful keyed reply requires an output object", func(t *testing.T) {
		raw := []any{map[string]any{"cmd_id": "C", "status": "ok"}}
		if _, err := parseReplies(raw); err == nil {
			t.Fatal("ok reply with null output was accepted")
		}
	})
}
