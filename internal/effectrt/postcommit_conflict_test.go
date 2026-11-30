package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
)

func TestPostCommitPendingRemovalRetriesWithoutReevaluation(t *testing.T) {
	r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`))
	startEvent(t, r.engine, "SRE-12", "m1", nil)
	command := latestCommand(t, r)
	var updates atomic.Int32
	r.proc.beforeUpdate = func(key string, revision uint64) {
		if !strings.HasPrefix(key, "proc.enrich.") {
			return
		}
		// The first update is the result commit. Fail only the following
		// pending-removal updates, never the commit itself.
		if updates.Add(1) == 2 {
			r.proc.failUpdates = 3
		}
	}
	if err := respondToCommand(t, r.engine, command, "ok", 2); err != nil {
		t.Fatalf("post-commit conflicts re-entered transition evaluation: %v", err)
	}
	if got := updates.Load(); got != 5 {
		t.Fatalf("process updates = %d, want one commit, three conflicts and one removal", got)
	}
	record := currentRecord(t, r, "SRE-12")
	if record.Slots["q"].Status != "completed" || len(record.Pending) != 0 {
		t.Fatalf("committed result or pending removal was lost: %#v", record)
	}
	if dropped := logcheck.Find(r.logger.String(), "result dropped"); len(dropped) != 0 {
		t.Fatalf("applied result was falsely dropped: %v", dropped)
	}
	if transitions := logcheck.Find(r.logger.String(), "process transition"); len(transitions) != 2 {
		t.Fatalf("transition was re-evaluated: %v", transitions)
	}
}

func TestPostCommitPendingRemovalStopsAtContext(t *testing.T) {
	r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`))
	startEvent(t, r.engine, "SRE-12", "m1", nil)
	command := latestCommand(t, r)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var updates atomic.Int32
	r.proc.beforeUpdate = func(key string, revision uint64) {
		if !strings.HasPrefix(key, "proc.enrich.") {
			return
		}
		attempt := updates.Add(1)
		if attempt == 2 {
			r.proc.failUpdates = 1000
		}
		// Past the former bound of MaxCASReevaluations+1 removal attempts
		// (F-904): only an unbounded loop reaches this update.
		if attempt == MaxCASReevaluations+4 {
			cancel()
		}
	}
	result := Result{V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey,
		Corr: command.Corr, Target: command.Target, Op: command.Op, Caller: command.Caller,
		Status: "ok", Output: map[string]any{"outcome": "ok"}, Attempts: 1, FinishedAt: formatTime(r.clock.Now())}
	err := r.engine.Handle(ctx, Delivery{Subject: command.ReplyTo, Data: mustJSONDirect(result), MsgID: "res:" + command.CmdID, Seq: 2})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("persistent post-commit conflict = %v, want context cancellation", err)
	}
	if got := updates.Load(); got < MaxCASReevaluations+4 {
		t.Fatalf("pending removal stopped after %d updates, before the cancellation", got)
	}
	var retry *CASRetryError
	if errors.As(err, &retry) || errors.Is(err, store.ErrRevision) {
		t.Fatalf("post-commit error was treated as a commit conflict: %v", err)
	}
	if transitions := logcheck.Find(r.logger.String(), "process transition"); len(transitions) != 2 {
		t.Fatalf("cancelled flush re-evaluated the transition: %v", transitions)
	}
	if dropped := logcheck.Find(r.logger.String(), "result dropped"); len(dropped) != 0 {
		t.Fatalf("committed result was falsely dropped: %v", dropped)
	}
}

func TestPostCommitAddLinkRetriesFreshRecord(t *testing.T) {
	r := newRig(t, rootYAML(`  start: '{"state":"working","puts":[{"bucket_alias":"data","key":"ticket.ITI-1","value":{"link":"link-2"},"mode":"add_link"}]}'`))
	if _, err := r.data.Create(context.Background(), "ticket.ITI-1", mustJSONDirect(map[string]any{"link": "link-1", "links": []string{"link-1"}})); err != nil {
		t.Fatal(err)
	}
	var raced atomic.Bool
	var updates atomic.Int32
	r.data.beforeUpdate = func(key string, revision uint64) {
		if key != "ticket.ITI-1" {
			return
		}
		updates.Add(1)
		if raced.CompareAndSwap(false, true) {
			entry, err := r.data.Get(context.Background(), key)
			if err != nil {
				t.Errorf("read before competing write: %v", err)
				return
			}
			var current map[string]any
			if err := json.Unmarshal(entry.Value, &current); err != nil {
				t.Errorf("decode before competing write: %v", err)
				return
			}
			current["links"] = []any{"link-1", "concurrent"}
			current["concurrent"] = true
			if _, err := r.data.Put(context.Background(), key, mustJSONDirect(current)); err != nil {
				t.Errorf("competing write: %v", err)
			}
		}
	}
	startEvent(t, r.engine, "SRE-12", "m1", nil)
	if !raced.Load() || updates.Load() < 2 {
		t.Fatalf("add_link did not retry its deterministic conflict: raced=%v updates=%d", raced.Load(), updates.Load())
	}
	entry, err := r.data.Get(context.Background(), "ticket.ITI-1")
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]any
	if err := json.Unmarshal(entry.Value, &value); err != nil {
		t.Fatal(err)
	}
	links, _ := value["links"].([]any)
	if value["concurrent"] != true || len(links) != 3 || links[0] != "link-1" || links[1] != "concurrent" || links[2] != "link-2" {
		t.Fatalf("fresh add_link value = %#v", value)
	}
	put := Put{Key: "ticket.ITI-1", Value: map[string]any{"link": "link-2"}, Mode: "add_link"}
	if err := r.engine.applyPut(context.Background(), put); err != nil {
		t.Fatal(err)
	}
	entry, _ = r.data.Get(context.Background(), "ticket.ITI-1")
	_ = json.Unmarshal(entry.Value, &value)
	if links, _ := value["links"].([]any); len(links) != 3 {
		t.Fatalf("idempotent replay duplicated the link: %#v", links)
	}
	if transitions := logcheck.Find(r.logger.String(), "process transition"); len(transitions) != 1 {
		t.Fatalf("add_link conflict re-evaluated the transition: %v", transitions)
	}
}

func TestAddLinkAndHaltRetryUntilContextCancellation(t *testing.T) {
	t.Run("add_link", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"idle"}'`))
		if _, err := r.data.Create(context.Background(), "ticket.ITI-1", mustJSONDirect(map[string]any{"link": "link-1"})); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		r.data.failUpdates = 1000
		var attempts atomic.Int32
		r.data.beforeUpdate = func(string, uint64) {
			// Past the former bound of MaxCASReevaluations+1 attempts (F-903).
			if attempts.Add(1) == MaxCASReevaluations+3 {
				cancel()
			}
		}
		err := r.engine.applyPut(ctx, Put{Key: "ticket.ITI-1", Value: map[string]any{"link": "link-2"}, Mode: "add_link"})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("add_link persistent conflict = %v", err)
		}
		if got := attempts.Load(); got < MaxCASReevaluations+2 {
			t.Fatalf("add_link stopped after %d updates, inside the former bound", got)
		}
	})

	t.Run("halt", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"idle"}'`))
		if _, err := r.catalog.Create(context.Background(), "halt.enrich", mustJSONDirect(HaltRecord{})); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		r.catalog.failUpdates = 1000
		var attempts atomic.Int32
		r.catalog.beforeUpdate = func(string, uint64) {
			// Past the former bound of MaxCASReevaluations+1 attempts (F-903).
			if attempts.Add(1) == MaxCASReevaluations+3 {
				cancel()
			}
		}
		_, err := r.engine.applyHalt(ctx, HaltOperation{Type: "enrich", Op: "group-1", Outcome: "compensated"})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("halt persistent conflict = %v", err)
		}
		if got := attempts.Load(); got < MaxCASReevaluations+2 {
			t.Fatalf("halt stopped after %d updates, inside the former bound", got)
		}
	})
}

func TestHaltConflictUsesFreshRecordAndPreservesIdempotence(t *testing.T) {
	r := newRig(t, rootYAML(`  start: '{"state":"idle"}'`))
	if _, err := r.catalog.Create(context.Background(), "halt.enrich", mustJSONDirect(HaltRecord{})); err != nil {
		t.Fatal(err)
	}
	var raced atomic.Bool
	r.catalog.beforeUpdate = func(key string, revision uint64) {
		if key == "halt.enrich" && raced.CompareAndSwap(false, true) {
			if _, err := r.catalog.Put(context.Background(), key, mustJSONDirect(HaltRecord{Failures: 1, LastOp: "other", RecentOps: []string{"other"}})); err != nil {
				t.Errorf("competing halt write: %v", err)
			}
		}
	}
	operation := HaltOperation{Type: "enrich", Op: "group-1", Outcome: "compensated"}
	changed, err := r.engine.applyHalt(context.Background(), operation)
	if err != nil || !changed {
		t.Fatalf("halt conflict retry changed=%v err=%v", changed, err)
	}
	entry, err := r.catalog.Get(context.Background(), "halt.enrich")
	if err != nil {
		t.Fatal(err)
	}
	var state HaltRecord
	if err := json.Unmarshal(entry.Value, &state); err != nil {
		t.Fatal(err)
	}
	if state.Failures != 2 || state.LastOp != "group-1" || !haltOpApplied(state, "other") {
		t.Fatalf("halt did not re-read the fresh record: %#v", state)
	}
	changed, err = r.engine.applyHalt(context.Background(), operation)
	if err != nil || changed {
		t.Fatalf("halt replay changed=%v err=%v", changed, err)
	}
	entry, _ = r.catalog.Get(context.Background(), "halt.enrich")
	_ = json.Unmarshal(entry.Value, &state)
	if state.Failures != 2 {
		t.Fatalf("halt replay counted the operation twice: %#v", state)
	}
}

func TestPostCommitErrorKeepsCauseButHidesCASsentinels(t *testing.T) {
	cause := errors.New("publish failed")
	var err error = &postCommitError{err: cause}
	if !errors.Is(err, cause) {
		t.Fatalf("post-commit error lost its cause: %v", err)
	}
	if !strings.Contains(err.Error(), cause.Error()) {
		t.Fatalf("post-commit error text omits the cause: %v", err)
	}
	for _, sentinel := range []error{store.ErrRevision, store.ErrExists} {
		hidden := &postCommitError{err: fmt.Errorf("remove pending: %w", sentinel)}
		if errors.Is(hidden, sentinel) {
			t.Fatalf("post-commit error exposed %v: %v", sentinel, hidden)
		}
		if !strings.Contains(hidden.Error(), sentinel.Error()) {
			t.Fatalf("post-commit error text omits the conflict: %v", hidden)
		}
	}
}
