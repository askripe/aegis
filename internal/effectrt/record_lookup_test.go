package effectrt

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
	"log/slog"
)

// emptyFirstListStore hides the wrapped store's prefix listing exactly once,
// simulating the partial KV watcher replay a pid lookup can meet while other
// writers commit (the "result dropped: no_process" race of F-285).
type emptyFirstListStore struct {
	store.Store
	missed bool
}

func (s *emptyFirstListStore) List(ctx context.Context, prefix string) ([]store.Entry, error) {
	if !s.missed {
		s.missed = true
		return nil, nil
	}
	return store.List(ctx, s.Store, prefix)
}

// TestResultLookupReListsBeforeNoProcessDrop pins the guard of runAttempt: a
// result frame whose pid lookup meets one partial prefix listing still finds
// the just-committed record and applies the result, and a result for a truly
// absent record is still dropped no_process.
func TestResultLookupReListsBeforeNoProcessDrop(t *testing.T) {
	text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"render","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"done","result":{"ok":true}}'`), "name: enrich", "name: link", 1)
	text = strings.Replace(text, "max_slots: 8", "record: {bucket: data, key: 'link.{key}'}\nmax_slots: 8", 1)
	r := newRig(t, text)
	flaky := &emptyFirstListStore{Store: r.data}
	engine, err := New(r.def, Dependencies{Proc: r.proc, Data: flaky, Catalog: r.catalog,
		Publisher: r.publisher, Scheduler: r.scheduler, Modules: r.modules, Clock: r.clock.Now,
		Logger: slog.New(slog.NewJSONHandler(r.logger, &slog.HandlerOptions{Level: slog.LevelDebug})), Metrics: r.metrics(), Halts: r.halts})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	startEvent(t, engine, "abc", "m1", nil)
	command := latestCommand(t, r)
	if command.Caller.PID == "" {
		t.Fatalf("armed command carries no caller pid: %#v", command)
	}
	result := Result{V: 1, Kind: "result", CmdID: command.CmdID, Corr: command.Corr, Caller: command.Caller, Status: "ok", FinishedAt: formatTime(r.clock.Now())}
	if err := engine.Handle(context.Background(), Delivery{Subject: "aegis.res.link", Data: mustJSON(t, result), MsgID: "res1", Seq: 3, StreamTime: time.Date(2026, 11, 22, 10, 0, 1, 0, time.UTC)}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(r.logger.String(), "no_process") {
		t.Fatalf("a live result was dropped over one partial listing: %s", r.logger.String())
	}
	entry, err := r.data.Get(context.Background(), "link.abc")
	if err != nil {
		t.Fatal(err)
	}
	var record Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	if record.State != "done" || record.Slots["render"] == nil || record.Slots["render"].Status != "completed" {
		t.Fatalf("record = %s, slot render = %#v", record.State, record.Slots["render"])
	}

	// A result whose record is genuinely absent is dropped after the re-list,
	// keeping the no_process semantics of EFR-12.
	flaky.missed = false
	ghost := Result{V: 1, Kind: "result", CmdID: "ghost-cmd", Corr: command.Corr,
		Caller: Caller{Type: "link", PID: ProcessID("link", "no-such-key"), Slot: "render", Gen: 1},
		Status: "ok", FinishedAt: formatTime(r.clock.Now())}
	if err := engine.Handle(context.Background(), Delivery{Subject: "aegis.res.link", Data: mustJSON(t, ghost), MsgID: "res2", Seq: 4, StreamTime: time.Date(2026, 11, 22, 10, 0, 2, 0, time.UTC)}); err != nil {
		t.Fatal(err)
	}
	assertLogContains(t, r, "result dropped", "no_process")
}
