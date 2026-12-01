package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
)

const postCommitCallYAML = `  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`

// TestPostCommitNonCASFlushFailureIsPostCommitError proves the F-781 call
// site of the commit path (F-905): a post-commit flush that fails with a
// non-CAS store error returns a *postCommitError that keeps the cause, is
// never a commit conflict, and leaves the committed result in place without
// re-evaluating the transition.
func TestPostCommitNonCASFlushFailureIsPostCommitError(t *testing.T) {
	r := newRig(t, rootYAML(postCommitCallYAML))
	startEvent(t, r.engine, "OPS-12", "m1", nil)
	command := latestCommand(t, r)
	boom := errors.New("boom")
	var updates atomic.Int32
	r.proc.updateErr = func(key string) error {
		if strings.HasPrefix(key, "proc.enrich.") && updates.Add(1) == 2 {
			return boom
		}
		return nil
	}
	err := respondToCommand(t, r.engine, command, "ok", 2)
	if err == nil || !errors.Is(err, boom) {
		t.Fatalf("non-CAS flush failure = %v, want the cause", err)
	}
	var postCommit *postCommitError
	if !errors.As(err, &postCommit) {
		t.Fatalf("non-CAS flush failure is not a post-commit error: %T %v", err, err)
	}
	var retry *CASRetryError
	if errors.As(err, &retry) || errors.Is(err, store.ErrRevision) {
		t.Fatalf("non-CAS flush failure was treated as a commit conflict: %v", err)
	}
	r.proc.updateErr = nil
	if record := currentRecord(t, r, "OPS-12"); record.Slots["q"].Status != "completed" {
		t.Fatalf("the committed result was lost: %#v", record.Slots["q"])
	}
	if transitions := logcheck.Find(r.logger.String(), "process transition"); len(transitions) != 2 {
		t.Fatalf("the failed flush re-evaluated the transition: %v", transitions)
	}
}

// TestPostCommitAddLinkCreateRaceRetriesFreshRecord covers the Create-race
// branch of add_link (F-906): a create that loses to a competitor re-reads
// the record instead of failing, and a later add keeps both links.
func TestPostCommitAddLinkCreateRaceRetriesFreshRecord(t *testing.T) {
	r := newRig(t, rootYAML(`  start: '{"state":"idle"}'`))
	r.data.failCreates = 1
	if err := r.engine.applyPut(context.Background(), Put{Key: "ticket.ITI-1", Value: map[string]any{"link": "link-2"}, Mode: "add_link"}); err != nil {
		t.Fatalf("a lost create race must be retried: %v", err)
	}
	read := func() map[string]any {
		t.Helper()
		entry, err := r.data.Get(context.Background(), "ticket.ITI-1")
		if err != nil {
			t.Fatal(err)
		}
		var value map[string]any
		if err := json.Unmarshal(entry.Value, &value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	if links, _ := read()["links"].([]any); len(links) != 1 || links[0] != "link-2" {
		t.Fatalf("retried create value = %#v", read())
	}
	r.data.beforeCreate = func(key string) {
		if key != "ticket.ITI-2" || r.data.failCreates == 0 {
			return
		}
		// The competitor's record is in place when this create reports the race.
		r.data.entries[key] = memEntry{value: mustJSONDirect(map[string]any{"link": "link-1", "links": []string{"link-1"}}), revision: r.data.nextRevision()}
	}
	r.data.failCreates = 1
	if err := r.engine.applyPut(context.Background(), Put{Key: "ticket.ITI-2", Value: map[string]any{"link": "link-3"}, Mode: "add_link"}); err != nil {
		t.Fatalf("a create race against a real competitor must be retried: %v", err)
	}
	entry, err := r.data.Get(context.Background(), "ticket.ITI-2")
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]any
	if err := json.Unmarshal(entry.Value, &value); err != nil {
		t.Fatal(err)
	}
	if links, _ := value["links"].([]any); len(links) != 2 || links[0] != "link-1" || links[1] != "link-3" || value["link"] != "link-1" {
		t.Fatalf("the competitor's link was not kept: %#v", value)
	}
}

// TestPostCommitPendingRemovalVanishedRecord covers F-914 (1): a record that
// disappears while its pending items are removed ends the flush with a plain
// error naming it, never a revision conflict that would steer the caller back
// into commit evaluation.
func TestPostCommitPendingRemovalVanishedRecord(t *testing.T) {
	r := newRig(t, rootYAML(postCommitCallYAML))
	startEvent(t, r.engine, "OPS-12", "m1", nil)
	command := latestCommand(t, r)
	var updates atomic.Int32
	r.proc.beforeUpdate = func(key string, revision uint64) {
		if !strings.HasPrefix(key, "proc.enrich.") || updates.Add(1) != 2 {
			return
		}
		entry, err := r.proc.Get(context.Background(), key)
		if err != nil {
			t.Errorf("read before delete: %v", err)
			return
		}
		if err := r.proc.Delete(context.Background(), key, entry.Revision); err != nil {
			t.Errorf("delete before removal: %v", err)
		}
	}
	err := respondToCommand(t, r.engine, command, "ok", 2)
	if err == nil || !strings.Contains(err.Error(), "vanished") {
		t.Fatalf("vanished record = %v, want an error naming it", err)
	}
	if errors.Is(err, store.ErrRevision) {
		t.Fatalf("a vanished record must not read as a revision conflict: %v", err)
	}
}

// TestKeyedCommandWithoutArgsIsInvalid covers F-914 (2): the keyed command
// check itself rejects a command without args (class invalid, code
// args_schema), independent of the transition-level check that masks it.
func TestKeyedCommandWithoutArgsIsInvalid(t *testing.T) {
	r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", `  start: '{"state":"working"}'`, false))
	failure := r.engine.validateKeyedCommand(Command{Key: "k1"})
	if failure == nil || failure.Class != "invalid" || failure.Code != "args_schema" {
		t.Fatalf("keyed command without args = %#v", failure)
	}
	if failure := r.engine.validateKeyedCommand(Command{Key: "k1", Args: map[string]any{}}); failure != nil {
		t.Fatalf("keyed command with empty args = %#v, want accepted", failure)
	}
}
