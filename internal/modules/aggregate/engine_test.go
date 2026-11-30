package aggregate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

type aggregateSuite struct {
	conn *natsx.Conn
	proc *incarnationStore
}

func newAggregateSuite(t *testing.T) *aggregateSuite {
	t.Helper()
	server := testnats.Start(t)
	conn, err := natsx.Open(context.Background(), natsx.Config{
		URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Role: natsx.RoleHost, Replicas: 1,
	})
	if err != nil {
		t.Fatalf("open embedded NATS: %v", err)
	}
	t.Cleanup(conn.Close)
	proc, err := conn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	return &aggregateSuite{conn: conn, proc: &incarnationStore{Store: proc, starts: map[string][]uint64{}}}
}

type aggregateRig struct {
	t       *testing.T
	suite   *aggregateSuite
	def     *effectrt.Definition
	engine  *effectrt.Engine
	now     time.Time
	seq     int
	pubs    []effectrt.Publication
	timers  map[string]effectrt.Timer
	ignored map[string]bool
	logs    *bytes.Buffer
	// publishErr injects a post-commit publication failure in crash tests.
	publishErr error
}

type aggregateEffects struct {
	commands []effectrt.Command
	results  []effectrt.Result
	raw      []effectrt.Publication
}

func (s *aggregateSuite) rig(t *testing.T, mutate ...func(map[string]any)) *aggregateRig {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "processes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "settings"), 0o755); err != nil {
		t.Fatal(err)
	}
	process, err := os.ReadFile("../../../procedures/processes/aggregate.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "processes", "aggregate.yaml"), process, 0o600); err != nil {
		t.Fatal(err)
	}
	settingsRaw, err := os.ReadFile("../../../procedures/settings/aggregate.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var settings map[string]any
	if err := json.Unmarshal(settingsRaw, &settings); err != nil {
		t.Fatal(err)
	}
	for _, change := range mutate {
		change(settings)
	}
	settingsRaw, err = json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "settings", "aggregate.yaml"), settingsRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	def := loaded.Definitions["aggregate"]
	if def == nil || loaded.Disabled["aggregate"] != "" {
		t.Fatalf("aggregate load disabled: %v", loaded.Disabled)
	}
	r := &aggregateRig{
		t: t, suite: s, def: def, now: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		timers: map[string]effectrt.Timer{}, ignored: map[string]bool{}, logs: &bytes.Buffer{},
	}
	r.newEngine()
	return r
}

func (r *aggregateRig) newEngine() {
	r.t.Helper()
	r.pubs = nil
	engine, err := effectrt.New(r.def, effectrt.Dependencies{
		Proc: r.suite.proc,
		Publisher: effectrt.PublisherFunc(func(_ context.Context, p effectrt.Publication) error {
			if r.publishErr != nil {
				return r.publishErr
			}
			r.pubs = append(r.pubs, p)
			return nil
		}),
		Scheduler: SchedulerFuncs{
			ArmFunc: func(_ context.Context, timer effectrt.Timer) error {
				delete(r.ignored, timer.TimerID)
				r.timers[timer.TimerID] = timer
				return nil
			},
			CancelFunc: func(_ context.Context, timerID string) error {
				r.ignored[timerID] = true
				return nil
			},
		},
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available", Queue: true}, nil
		}),
		Modules: effectrt.Catalog{"aggregate": r.def},
		Clock:   func() time.Time { return r.now },
		Logger:  slog.New(slog.NewJSONHandler(r.logs, nil)),
	})
	if err != nil {
		r.t.Fatalf("new aggregate engine: %v", err)
	}
	r.engine = engine
}

func (r *aggregateRig) advance(d time.Duration) {
	r.now = r.now.Add(d)
}

func (r *aggregateRig) unique(prefix string) string {
	sum := sha256.Sum256([]byte(r.t.Name() + prefix))
	return prefix + hex.EncodeToString(sum[:])[:12]
}

func (r *aggregateRig) item(family, aggregationKey, itemKey, text string) map[string]any {
	return map[string]any{
		"family": family, "key": family + ":" + aggregationKey, "item_key": itemKey,
		"payload": map[string]any{"text": text}, "sink_args": map[string]any{"issue": aggregationKey},
	}
}

func (r *aggregateRig) add(args map[string]any) aggregateEffects {
	r.t.Helper()
	r.seq++
	id := fmt.Sprintf("%040x", r.seq)
	at := r.now
	command := map[string]any{
		"v": 1, "kind": "command", "cmd_id": id, "effect_key": fmt.Sprintf("%040x", r.seq+10000),
		"corr": "caller." + id, "target": "proc", "op": "aggregate",
		"caller":   map[string]any{"type": "ticket", "pid": fmt.Sprintf("%032x", r.seq+20000), "slot": "comment.0", "gen": 1, "depth": 2},
		"reply_to": "aegis.res.ticket", "args": args, "issued_at": at.Format(time.RFC3339Nano),
		"not_after": at.Add(time.Hour).Format(time.RFC3339Nano),
		"retry":     map[string]any{"max_attempts": 3, "backoff": "1s", "backoff_max": "30s"},
		"key":       args["key"],
	}
	return r.deliver("aegis.cmd.proc.aggregate", "cmd:"+id, command)
}

func (r *aggregateRig) deliver(subject, id string, value any) aggregateEffects {
	r.t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		r.t.Fatal(err)
	}
	r.pubs = nil
	r.seq++
	err = r.engine.Handle(context.Background(), effectrt.Delivery{
		Type: "aggregate", Subject: subject, Data: data, MsgID: id,
		Seq: uint64(r.seq + 1000), StreamTime: r.now,
	})
	if err != nil {
		r.t.Fatalf("apply %s: %v\nrecord: %s\nlogs: %s", subject, err, r.recordJSON(fmt.Sprint(value)), r.logs.String())
	}
	return r.effects()
}

func (r *aggregateRig) effects() aggregateEffects {
	r.t.Helper()
	out := aggregateEffects{raw: append([]effectrt.Publication(nil), r.pubs...)}
	for _, publication := range r.pubs {
		switch {
		case strings.HasPrefix(publication.Subject, "aegis.cmd."):
			var command effectrt.Command
			if err := json.Unmarshal(publication.Data, &command); err != nil {
				r.t.Fatalf("decode command on %s: %v", publication.Subject, err)
			}
			out.commands = append(out.commands, command)
		case strings.HasPrefix(publication.Subject, "aegis.res."):
			var result effectrt.Result
			if err := json.Unmarshal(publication.Data, &result); err != nil {
				r.t.Fatalf("decode result on %s: %v", publication.Subject, err)
			}
			out.results = append(out.results, result)
		}
	}
	return out
}

func (r *aggregateRig) answer(command effectrt.Command, status string, output map[string]any, failure *effectrt.Error) aggregateEffects {
	r.t.Helper()
	if output == nil {
		output = map[string]any{}
	}
	value := map[string]any{
		"v": 1, "kind": "result", "cmd_id": command.CmdID, "effect_key": command.EffectKey,
		"corr": command.Corr, "target": command.Target, "op": command.Op, "caller": command.Caller,
		"status": status, "output": output, "attempts": 1, "finished_at": r.now.Format(time.RFC3339Nano),
	}
	if failure != nil {
		value["error"] = map[string]any{"class": failure.Class, "code": failure.Code, "message": failure.Message}
	}
	return r.deliver("aegis.res.aggregate", "res:"+command.CmdID, value)
}

func (r *aggregateRig) fire(name string) aggregateEffects {
	r.t.Helper()
	candidates := []effectrt.Timer{}
	for id, timer := range r.timers {
		if timer.Name == name && !r.ignored[id] {
			candidates = append(candidates, timer)
		}
	}
	if len(candidates) == 0 {
		r.t.Fatalf("no armed timer %q; timers: %#v; cancelled: %#v; logs: %s", name, r.timers, r.ignored, r.logs.String())
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Due.Equal(candidates[j].Due) {
			return candidates[i].Gen > candidates[j].Gen
		}
		return candidates[i].Due.Before(candidates[j].Due)
	})
	timer := candidates[0]
	r.ignored[timer.TimerID] = true
	var frame map[string]any
	if err := json.Unmarshal(timer.Data, &frame); err != nil {
		r.t.Fatal(err)
	}
	if frame["name"] != name {
		r.t.Fatalf("timer %q payload has name %v: %s", name, frame["name"], timer.Data)
	}
	r.now = timer.Due
	return r.deliver("aegis.timer.aggregate", timer.MsgID, frame)
}

func (r *aggregateRig) wait(command effectrt.Command, seq int, expected time.Time) aggregateEffects {
	r.t.Helper()
	// A full RLM-9 content frame, as the youtrack effector would publish it.
	value := map[string]any{
		"v": 1, "kind": "waiting", "cmd_id": command.CmdID, "corr": command.Corr,
		"target": command.Target, "op": command.Op, "caller": command.Caller,
		"seq": seq, "at": r.now.Format(time.RFC3339Nano),
		"reason": "local_limit", "limiter_keys": []string{"youtrack.write"},
		"expected_start": expected.Format(time.RFC3339Nano), "wait_ms": expected.Sub(r.now).Milliseconds(),
		"deferrals": 1, "queued_ahead": 2, "rate": map[string]any{"per_second": 2, "burst": 4},
		"not_after": command.NotAfter, "effect_key": command.EffectKey,
	}
	return r.deliver("aegis.wait.aggregate", fmt.Sprintf("wait:%s:%d", command.CmdID, seq), value)
}

func (r *aggregateRig) record(key string) effectrt.Record {
	r.t.Helper()
	pid := effectrt.KeyedModuleID("aggregate", key)
	entry, err := r.suite.proc.Get(context.Background(), "proc.aggregate."+pid)
	if err != nil {
		r.t.Fatalf("get aggregate record %s: %v", key, err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		r.t.Fatal(err)
	}
	return record
}

func (r *aggregateRig) mutateRecord(key string, change func(*effectrt.Record)) {
	r.t.Helper()
	pid := effectrt.KeyedModuleID("aggregate", key)
	recordKey := "proc.aggregate." + pid
	entry, err := r.suite.proc.Get(context.Background(), recordKey)
	if err != nil {
		r.t.Fatalf("get record for setup %s: %v", key, err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		r.t.Fatal(err)
	}
	change(&record)
	encoded, err := json.Marshal(record)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.suite.proc.Update(context.Background(), recordKey, encoded, entry.Revision); err != nil {
		r.t.Fatalf("update record for setup %s: %v", key, err)
	}
}

func (r *aggregateRig) timerArmed(name string) bool {
	for id, timer := range r.timers {
		if timer.Name == name && !r.ignored[id] {
			return true
		}
	}
	return false
}

func (r *aggregateRig) recordJSON(_ string) string {
	entries, err := store.List(context.Background(), r.suite.proc, "proc.aggregate.")
	if err != nil {
		return err.Error()
	}
	var out strings.Builder
	for _, entry := range entries {
		out.Write(entry.Value)
		out.WriteByte('\n')
	}
	return out.String()
}

func requireOneCommand(t *testing.T, effects aggregateEffects, target string) effectrt.Command {
	t.Helper()
	matches := []effectrt.Command{}
	for _, command := range effects.commands {
		if command.Target+"."+command.Op == target {
			matches = append(matches, command)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("got %d %s commands, want one; all: %#v", len(matches), target, effects.commands)
	}
	return matches[0]
}

func requireNoCommands(t *testing.T, effects aggregateEffects) {
	t.Helper()
	if len(effects.commands) != 0 {
		t.Fatalf("unexpected commands: %#v", effects.commands)
	}
}

// incarnationStore records, per record key, the KV revision of every write
// that reserves a new incarnation (a record written with status "starting").
// AGG-5 defines the incarnation as exactly that revision, so tests compare the
// marker against it instead of assuming a fixed number.
type incarnationStore struct {
	store.Store
	mu     sync.Mutex
	starts map[string][]uint64
}

func (s *incarnationStore) note(key string, value []byte, revision uint64) {
	var head struct {
		Status string `json:"status"`
	}
	if json.Unmarshal(value, &head) != nil || head.Status != "starting" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.starts[key] = append(s.starts[key], revision)
}

func (s *incarnationStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	revision, err := s.Store.Create(ctx, key, value)
	if err == nil {
		s.note(key, value, revision)
	}
	return revision, err
}

func (s *incarnationStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	next, err := s.Store.Update(ctx, key, value, revision)
	if err == nil {
		s.note(key, value, next)
	}
	return next, err
}

func (s *incarnationStore) List(ctx context.Context, prefix string) ([]store.Entry, error) {
	return store.List(ctx, s.Store, prefix)
}

// incarnations returns the reservation revisions of the aggregator of key,
// oldest first.
func (r *aggregateRig) incarnations(key string) []uint64 {
	r.t.Helper()
	recordKey := "proc.aggregate." + effectrt.KeyedModuleID("aggregate", key)
	r.suite.proc.mu.Lock()
	defer r.suite.proc.mu.Unlock()
	return append([]uint64(nil), r.suite.proc.starts[recordKey]...)
}

// inc returns the incarnation stored in the aggregator record of key and
// checks it is the decimal revision of the write that reserved the current
// incarnation (AGG-5).
func (r *aggregateRig) inc(key string) string {
	r.t.Helper()
	stored, _ := r.record(key).Data["inc"].(string)
	starts := r.incarnations(key)
	if len(starts) == 0 {
		r.t.Fatalf("no incarnation reservation recorded for %s", key)
	}
	if want := fmt.Sprint(starts[len(starts)-1]); stored != want {
		r.t.Fatalf("record inc = %q, want the reservation revision %s", stored, want)
	}
	return stored
}
