package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

var testBaseTime = time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)

type testMemoryEntry struct {
	value    []byte
	revision uint64
}

type testMemoryStore struct {
	mu      sync.Mutex
	entries map[string]testMemoryEntry
	nextRev uint64
}

func newTestMemoryStore() *testMemoryStore {
	return &testMemoryStore{entries: map[string]testMemoryEntry{}}
}

func (s *testMemoryStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.nextRev++
	s.entries[key] = testMemoryEntry{value: bytes.Clone(value), revision: s.nextRev}
	return s.nextRev, nil
}

func (s *testMemoryStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Created: testBaseTime}, nil
}

func (s *testMemoryStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextRev++
	s.entries[key] = testMemoryEntry{value: bytes.Clone(value), revision: s.nextRev}
	return s.nextRev, nil
}

func (s *testMemoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists || entry.revision != revision {
		return 0, store.ErrRevision
	}
	s.nextRev++
	s.entries[key] = testMemoryEntry{value: bytes.Clone(value), revision: s.nextRev}
	return s.nextRev, nil
}

func (s *testMemoryStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.ErrNotFound
	}
	if entry.revision != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	s.nextRev++
	return nil
}

func (s *testMemoryStore) List(_ context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []store.Entry{}
	for key, entry := range s.entries {
		if strings.HasPrefix(key, prefix) {
			out = append(out, store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Created: testBaseTime})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

type testEffectResult struct {
	status string
	output map[string]any
	err    *effectrt.Error
	hold   bool
}

type testObject struct {
	name      string
	content   map[string]any
	createdAt time.Time
	expiresAt time.Time
}

type testFixtures struct {
	buckets       map[string]map[string]any
	issues        map[string]map[string]any
	searchItems   []any
	searchPartial bool
	results       map[string][]testEffectResult
	objects       map[string]testObject
	links         map[string]bool
	states        map[string]string
	changes       []bool
	scanHook      func(effectrt.Command, *testRig) (testEffectResult, bool)
	objectPutHook func(effectrt.Command, *testRig) (testEffectResult, bool)
}

func newTestFixtures() *testFixtures {
	return &testFixtures{
		buckets: map[string]map[string]any{"data": {}, "effects": {}, "proc": {}},
		issues:  map[string]map[string]any{}, results: map[string][]testEffectResult{},
		objects: map[string]testObject{}, links: map[string]bool{}, states: map[string]string{},
	}
}

func (f *testFixtures) put(bucket, key string, value any) {
	if f.buckets[bucket] == nil {
		f.buckets[bucket] = map[string]any{}
	}
	f.buckets[bucket][key] = value
}

type testPublication struct {
	subject string
	msgID   string
	data    []byte
}

type testRig struct {
	t          *testing.T
	name       string
	def        *effectrt.Definition
	proc       *testMemoryStore
	data       *testMemoryStore
	engine     *effectrt.Engine
	fixtures   *testFixtures
	now        time.Time
	fireDomain bool

	mu           sync.Mutex
	publications []testPublication
	commands     []effectrt.Command
	results      []effectrt.Result
	held         []effectrt.Result
	timers       map[string]effectrt.Timer
	logs         bytes.Buffer
}

func proceduresSourceDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.Abs("../../../procedures")
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func copyTestFile(t *testing.T, source, destination string) {
	t.Helper()
	raw, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(destination, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func loadTestDefinitions(t *testing.T, mutate func(map[string]any)) (*effectrt.LoadResult, string) {
	t.Helper()
	source := proceduresSourceDir(t)
	root := t.TempDir()
	for _, name := range []string{"reconcile_gate.yaml", "reconcile.yaml"} {
		copyTestFile(t, filepath.Join(source, "processes", name), filepath.Join(root, "processes", name))
	}
	settingsPath := filepath.Join(root, "settings", "reconcile.yaml")
	copyTestFile(t, filepath.Join(source, "settings", "reconcile.yaml"), settingsPath)
	if mutate != nil {
		raw, err := os.ReadFile(settingsPath)
		if err != nil {
			t.Fatal(err)
		}
		var settings map[string]any
		if err := json.Unmarshal(raw, &settings); err != nil {
			t.Fatal(err)
		}
		mutate(settings)
		raw, err = json.Marshal(settings)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(settingsPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// The package init registers the domain settings validator of both
	// reconciliation types, so the one loader applies it here too.
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	return loaded, root
}

func newTestRig(t *testing.T, name string, fixtures *testFixtures, mutate func(map[string]any)) *testRig {
	t.Helper()
	loaded, _ := loadTestDefinitions(t, mutate)
	def := loaded.Definitions[name]
	if def == nil {
		t.Fatalf("%s not loaded", name)
	}
	if reason, disabled := loaded.Disabled[name]; disabled {
		t.Fatalf("%s was disabled: %s", name, reason)
	}
	if fixtures == nil {
		fixtures = newTestFixtures()
	}
	r := &testRig{t: t, name: name, def: def, proc: newTestMemoryStore(), data: newTestMemoryStore(),
		fixtures: fixtures, now: testBaseTime, fireDomain: name == "reconcile", timers: map[string]effectrt.Timer{}}
	logger := slog.New(slog.NewJSONHandler(&r.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	engine, err := effectrt.New(def, effectrt.Dependencies{
		Proc: r.proc, Data: r.data, Publisher: effectrt.PublisherFunc(r.publish),
		Scheduler: SchedulerFuncs{ArmFunc: r.armTimer, CancelFunc: r.cancelTimer},
		Clock:     func() time.Time { return r.now }, Logger: logger,
	})
	if err != nil {
		t.Fatalf("effectrt.New: %v", err)
	}
	r.engine = engine
	return r
}

func (r *testRig) publish(_ context.Context, publication effectrt.Publication) error {
	r.mu.Lock()
	r.publications = append(r.publications, testPublication{subject: publication.Subject, msgID: publication.MsgID, data: bytes.Clone(publication.Data)})
	r.mu.Unlock()
	if !strings.HasPrefix(publication.Subject, "aegis.cmd.") {
		return nil
	}
	var command effectrt.Command
	if err := json.Unmarshal(publication.Data, &command); err != nil {
		return err
	}
	r.mu.Lock()
	r.commands = append(r.commands, command)
	r.mu.Unlock()
	result := r.answer(command)
	if result.hold {
		r.mu.Lock()
		r.held = append(r.held, resultFromCommand(command, result, r.now))
		r.mu.Unlock()
	} else {
		r.mu.Lock()
		r.results = append(r.results, resultFromCommand(command, result, r.now))
		r.mu.Unlock()
	}
	return nil
}

func resultFromCommand(command effectrt.Command, answer testEffectResult, at time.Time) effectrt.Result {
	status := answer.status
	if status == "" {
		status = "ok"
	}
	output := answer.output
	if status == "ok" && output == nil {
		output = map[string]any{"outcome": "ok"}
	}
	errValue := answer.err
	if status != "ok" && errValue == nil {
		if status == "expired" {
			errValue = &effectrt.Error{Class: "expired", Code: "not_after"}
		} else {
			errValue = &effectrt.Error{Class: "permanent", Code: "test_failure"}
		}
	}
	return effectrt.Result{V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey,
		Corr: command.Corr, Target: command.Target, Op: command.Op, Caller: command.Caller,
		Status: status, Output: output, Error: errValue, Attempts: 1, FinishedAt: at.UTC().Format(time.RFC3339Nano)}
}

func (r *testRig) answer(command effectrt.Command) testEffectResult {
	key := command.Target + "." + command.Op
	if queued := r.fixtures.results[key]; len(queued) > 0 {
		answer := queued[0]
		r.fixtures.results[key] = queued[1:]
		return answer
	}
	switch key {
	case "store.scan":
		if r.fixtures.scanHook != nil {
			if answer, handled := r.fixtures.scanHook(command, r); handled {
				return answer
			}
		}
		return testEffectResult{output: r.scan(command.Args)}
	case "store.get":
		alias, _ := command.Args["bucket_alias"].(string)
		recordKey, _ := command.Args["key"].(string)
		value, found := r.fixtures.buckets[alias][recordKey]
		if !found {
			return testEffectResult{output: map[string]any{"outcome": "absent"}}
		}
		return testEffectResult{output: map[string]any{"outcome": "found", "value": value, "revision": 1}}
	case "objects.put":
		if r.fixtures.objectPutHook != nil {
			if answer, handled := r.fixtures.objectPutHook(command, r); handled {
				return answer
			}
		}
		name, _ := command.Args["name"].(string)
		content, _ := command.Args["content"].(map[string]any)
		if previous, exists := r.fixtures.objects[name]; exists {
			if reflect.DeepEqual(previous.content, content) {
				return testEffectResult{output: map[string]any{"outcome": "stored", "ref": map[string]any{"bucket": "aegis_blobs", "name": name}}}
			}
			return testEffectResult{status: "failed", err: &effectrt.Error{Class: "precondition", Code: "name_conflict"}}
		}
		r.fixtures.objects[name] = testObject{name: name, content: content, createdAt: r.now, expiresAt: r.now.Add(7 * 24 * time.Hour)}
		return testEffectResult{output: map[string]any{"outcome": "stored", "ref": map[string]any{"bucket": "aegis_blobs", "name": name}}}
	case "youtrack.search_issues":
		return testEffectResult{output: map[string]any{"outcome": "ok", "items": r.fixtures.searchItems, "truncated": r.fixtures.searchPartial}}
	case "youtrack.get_issue":
		issue, _ := command.Args["issue"].(string)
		if output, found := r.fixtures.issues[issue]; found {
			return testEffectResult{output: output}
		}
		return testEffectResult{output: map[string]any{"outcome": "not_found"}}
	case "youtrack.comment":
		return testEffectResult{output: map[string]any{"outcome": "ok", "changed": true}}
	case "youtrack.set_state":
		issue, _ := command.Args["issue"].(string)
		state, _ := command.Args["state"].(string)
		if r.fixtures.states[issue] == state {
			r.fixtures.changes = append(r.fixtures.changes, false)
			return testEffectResult{output: map[string]any{"outcome": "ok", "changed": false}}
		}
		r.fixtures.states[issue] = state
		r.fixtures.changes = append(r.fixtures.changes, true)
		return testEffectResult{output: map[string]any{"outcome": "ok", "changed": true}}
	case "youtrack.link_issues":
		identity := fmt.Sprintf("%v|%v|%v|%v", command.Args["issue"], command.Args["other"], command.Args["link_type"], command.Args["direction"])
		if r.fixtures.links[identity] {
			r.fixtures.changes = append(r.fixtures.changes, false)
			return testEffectResult{output: map[string]any{"outcome": "ok", "changed": false}}
		}
		r.fixtures.links[identity] = true
		r.fixtures.changes = append(r.fixtures.changes, true)
		return testEffectResult{output: map[string]any{"outcome": "ok", "changed": true}}
	default:
		return testEffectResult{status: "failed", err: &effectrt.Error{Class: "invalid", Code: "unexpected_test_operation"}}
	}
}

func (r *testRig) scan(args map[string]any) map[string]any {
	alias, _ := args["bucket_alias"].(string)
	prefix, _ := args["prefix"].(string)
	limit := 100
	switch value := args["limit"].(type) {
	case int:
		limit = value
	case int64:
		limit = int(value)
	case float64:
		limit = int(value)
	}
	keys := []string{}
	for key := range r.fixtures.buckets[alias] {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	offset := 0
	if cursor, ok := args["cursor"].(string); ok && cursor != "" {
		if _, err := fmt.Sscan(cursor, &offset); err != nil {
			return map[string]any{"outcome": "page", "items": []any{}, "next_cursor": nil}
		}
	}
	if offset > len(keys) {
		offset = len(keys)
	}
	end := offset + limit
	if end > len(keys) {
		end = len(keys)
	}
	items := []any{}
	for _, key := range keys[offset:end] {
		items = append(items, map[string]any{"key": key, "value": r.fixtures.buckets[alias][key], "revision": 1})
	}
	var next any
	if end < len(keys) {
		next = fmt.Sprintf("%d", end)
	}
	return map[string]any{"outcome": "page", "items": items, "next_cursor": next}
}

func (r *testRig) armTimer(_ context.Context, timer effectrt.Timer) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.timers[timer.TimerID]; !exists {
		r.timers[timer.TimerID] = timer
	}
	return nil
}

func (r *testRig) cancelTimer(_ context.Context, timerID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.timers, timerID)
	return nil
}

func (r *testRig) deliver(subject, msgID string, data any, at time.Time) error {
	encoded, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return r.engine.Handle(context.Background(), effectrt.Delivery{Type: r.name, Subject: subject,
		Data: encoded, MsgID: msgID, StreamTime: at})
}

func (r *testRig) start(subject, msgID string, data any) error {
	if err := r.deliver(subject, msgID, data, r.now); err != nil {
		return err
	}
	return r.drain()
}

func (r *testRig) drain() error {
	for step := 0; step < 5000; step++ {
		r.mu.Lock()
		if len(r.results) > 0 {
			result := r.results[0]
			r.results = r.results[1:]
			r.mu.Unlock()
			if err := r.deliver("aegis.res."+r.name, "res:"+result.CmdID, result, r.now); err != nil {
				return err
			}
			continue
		}
		r.mu.Unlock()
		if r.fireDomain {
			if timer, ok := r.nextDomainTimer(); ok {
				r.now = timer.Due
				if err := r.deliver("aegis.timer."+r.name, timer.MsgID, json.RawMessage(timer.Data), timer.Due); err != nil {
					return err
				}
				continue
			}
		}
		return nil
	}
	return errors.New("test rig did not quiesce")
}

func (r *testRig) nextDomainTimer() (effectrt.Timer, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	timers := []effectrt.Timer{}
	for _, timer := range r.timers {
		if !strings.HasPrefix(timer.Name, "slot:") && !strings.HasPrefix(timer.Name, "sys:") {
			timers = append(timers, timer)
		}
	}
	if len(timers) == 0 {
		return effectrt.Timer{}, false
	}
	sort.Slice(timers, func(i, j int) bool {
		if timers[i].Due.Equal(timers[j].Due) {
			return timers[i].Name < timers[j].Name
		}
		return timers[i].Due.Before(timers[j].Due)
	})
	timer := timers[0]
	delete(r.timers, timer.TimerID)
	return timer, true
}

func (r *testRig) releaseHeld() error {
	r.mu.Lock()
	for _, result := range r.held {
		result.FinishedAt = r.now.UTC().Format(time.RFC3339Nano)
		r.results = append(r.results, result)
	}
	r.held = nil
	r.mu.Unlock()
	return r.drain()
}

func (r *testRig) fireTimer(name string, at time.Time) error {
	r.mu.Lock()
	var selected *effectrt.Timer
	for _, timer := range r.timers {
		if timer.Name == name {
			copy := timer
			selected = &copy
			break
		}
	}
	if selected != nil {
		delete(r.timers, selected.TimerID)
	}
	r.mu.Unlock()
	if selected == nil {
		return fmt.Errorf("timer %s is not armed", name)
	}
	r.now = at
	return r.deliver("aegis.timer."+r.name, selected.MsgID, json.RawMessage(selected.Data), at)
}

func (r *testRig) record(processKey string) effectrt.Record {
	r.t.Helper()
	entry, err := r.proc.Get(context.Background(), "proc."+r.name+"."+effectrt.ProcessID(r.name, processKey))
	if err != nil {
		r.t.Fatalf("load process record: %v", err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		r.t.Fatal(err)
	}
	return record
}

func (r *testRig) commandSnapshot() []effectrt.Command {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]effectrt.Command(nil), r.commands...)
}

func (r *testRig) publicationSnapshot() []testPublication {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]testPublication(nil), r.publications...)
}

func (r *testRig) commandsFor(operation string) []effectrt.Command {
	out := []effectrt.Command{}
	for _, command := range r.commandSnapshot() {
		if command.Target+"."+command.Op == operation {
			out = append(out, command)
		}
	}
	return out
}

func (r *testRig) publicationsFor(subject string) []testPublication {
	out := []testPublication{}
	for _, publication := range r.publicationSnapshot() {
		if publication.subject == subject {
			out = append(out, publication)
		}
	}
	return out
}

func decodeTestObject(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var value map[string]any
	if err := json.Unmarshal(data, &value); err != nil {
		t.Fatal(err)
	}
	return value
}

func testLink(state, episode, ticket string, opened time.Time) map[string]any {
	return map[string]any{
		"state": state, "episode": episode, "ticket": ticket, "start_at": opened.UTC().Format(time.RFC3339Nano),
		"data": map[string]any{"episode": episode, "ticket": ticket},
	}
}

func testIssue(resolved any, marker any) map[string]any {
	return map[string]any{"outcome": "found", "resolved": resolved, "state": "Open", "marker": marker, "reporter_own": true}
}

func testMarker(hash, episode string) string {
	return "aegis2i" + hash + "e" + episode
}

func testRun(mode string) map[string]any {
	run := map[string]any{"run": "all:req-1", "scope": "all", "mode": mode, "by": "test", "trigger": "req-1"}
	if mode == "force" {
		// E-25 / F-166 (P-32): a force run carries close_state, relink_state
		// and relink_link_type; the values here are the CMD-15 defaults.
		run["close_state"] = "Done"
		run["relink_state"] = "Duplicate"
		run["relink_link_type"] = "duplicates"
	}
	return run
}

func startTestRun(t *testing.T, rig *testRig, mode string) {
	t.Helper()
	if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun(mode)); err != nil {
		t.Fatalf("run failed: %v", err)
	}
	if record := rig.record("all:req-1"); record.State != "finished" {
		t.Fatalf("run ended in state %s status %s class %s result %#v data %#v\nlogs:\n%s", record.State, record.Status, record.Class, record.Result, record.Data, rig.logs.String())
	}
}
