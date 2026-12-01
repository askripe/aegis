package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

type memoryEntry struct {
	value    []byte
	revision uint64
}

type memoryStore struct {
	mu        sync.Mutex
	entries   map[string]memoryEntry
	revision  uint64
	createErr map[string]error
}

func newMemoryStore() *memoryStore {
	return &memoryStore{entries: make(map[string]memoryEntry), createErr: make(map[string]error)}
}

func (s *memoryStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.createErr[key]; err != nil {
		delete(s.createErr, key)
		return 0, err
	}
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.revision++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *memoryStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Operation: store.OperationPut}, nil
}

func (s *memoryStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revision++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *memoryStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return 0, store.ErrNotFound
	}
	if entry.revision != revision {
		return 0, store.ErrRevision
	}
	s.revision++
	s.entries[key] = memoryEntry{value: bytes.Clone(value), revision: s.revision}
	return s.revision, nil
}

func (s *memoryStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return store.ErrNotFound
	}
	if entry.revision != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	return nil
}

func (s *memoryStore) List(_ context.Context, prefix string) ([]store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.entries))
	for key := range s.entries {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	out := make([]store.Entry, 0, len(keys))
	for _, key := range keys {
		entry := s.entries[key]
		out = append(out, store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.revision, Operation: store.OperationPut})
	}
	return out, nil
}

func openE2EHost(t *testing.T, url string, replicas int) *natsx.Conn {
	t.Helper()
	conn, err := natsx.OpenRole(context.Background(), natsx.Config{
		URL: url, User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records",
		Replicas: replicas, DuplicateWindow: 10 * time.Minute, Logger: slog.Default(),
	}, natsx.RoleHost)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	return conn
}

type testDelivery struct {
	data      []byte
	seq       uint64
	delivered uint64
	ack       bool
	term      bool
	naks      []time.Duration
}

func (d *testDelivery) Data() []byte                     { return d.data }
func (d *testDelivery) Seq() uint64                      { return d.seq }
func (d *testDelivery) NumDelivered() uint64             { return d.delivered }
func (d *testDelivery) InProgress(context.Context) error { return nil }
func (d *testDelivery) Ack(context.Context) error        { d.ack = true; return nil }
func (d *testDelivery) Term(context.Context) error       { d.term = true; return nil }
func (d *testDelivery) Nak(_ context.Context, delay time.Duration) error {
	d.naks = append(d.naks, delay)
	return nil
}

// testRepeatMax is the manifest repeat budget of the rig's operation. The
// fault scenarios assert sends against it: one initial send plus at most this
// many repeats (YTE-8, PRIM-17).
const testRepeatMax = 1

type externalEffect struct {
	issue         string
	writes        int
	reconciles    int
	effectPresent bool
	alwaysMiss    bool
	initialMiss   bool
	identities    []effector.Identity
	repeats       []bool
}

func (e *externalEffect) Identify(cmd effector.Command) (effector.Identity, *effector.Error) {
	return effector.Identity{Project: "OPS", Marker: "v2:test:" + cmd.CmdID}, nil
}

func (e *externalEffect) Execute(_ context.Context, request effector.Request) effector.AttemptResult {
	e.writes++
	e.identities = append(e.identities, request.Identity)
	e.repeats = append(e.repeats, request.Repeat)
	if request.Repeat {
		if e.alwaysMiss {
			return effector.AttemptResult{Failure: effector.Failure(effector.ClassTimeout, effector.CodeTimeout)}
		}
		e.effectPresent = true
		return effector.AttemptResult{Output: map[string]any{"outcome": "ok", "issue": "OPS-1"}}
	}
	if e.alwaysMiss || e.initialMiss {
		return effector.AttemptResult{Failure: effector.Failure(effector.ClassTimeout, effector.CodeTimeout)}
	}
	e.effectPresent = true
	return effector.AttemptResult{Failure: effector.Failure(effector.ClassTimeout, effector.CodeTimeout)}
}

func (e *externalEffect) Reconcile(context.Context, effector.Request) effector.ReconcileResult {
	e.reconciles++
	if e.effectPresent {
		return effector.ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok", "issue": "OPS-1", "reused": true}}
	}
	if e.alwaysMiss || e.reconciles > 0 {
		return effector.ReconcileResult{ReliableMiss: true}
	}
	return effector.ReconcileResult{ReliableMiss: true}
}

type processorRig struct {
	processor *effector.Processor
	external  *externalEffect
	effects   store.Store
	now       time.Time
	results   chan []byte
	sequence  uint64
}

func newProcessorRig(t *testing.T, external *externalEffect) *processorRig {
	server := testnats.Start(t)
	conn := openE2EHost(t, server.URL(), 1)
	effects, err := conn.Store(store.KindEffects)
	if err != nil {
		t.Fatal(err)
	}
	rig := &processorRig{external: external, effects: effects, now: time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC), results: make(chan []byte, 8)}
	manifest := effector.OperationManifest{
		Class:      effector.WriteNonIdempotent,
		ArgsSchema: map[string]any{"type": "object"},
		Outcomes:   []string{"ok"},
		Limits: effector.Limits{
			Concurrency: 1, MaxInFlight: 1, AttemptTimeout: time.Second,
			MaxAttempts: 8, Backoff: time.Millisecond, BackoffMax: 2 * time.Millisecond, RepeatMax: testRepeatMax,
		},
		Reconcile: &effector.ReconcileSpec{Grace: 20 * time.Millisecond},
	}
	processor, err := effector.NewProcessor("youtrack", "create_issue", manifest, external, effects, conn.Bus(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	processor.SetNow(func() time.Time { return rig.now })
	// STR-5: the reconcile grace is measured from the sent revision's server
	// timestamp, as the binary wires it, not from the rig's event clock.
	processor.SetServerNow(conn.ServerTime)
	rig.processor = processor
	if err := conn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "test-effector-results", Subject: "aegis.res.ticket", MaxAckPending: 8}, func(_ context.Context, message bus.Message) error {
		rig.results <- bytes.Clone(message.Data())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return rig
}

func (r *processorRig) command(t *testing.T, id string) []byte {
	issued := r.now.Add(-time.Second)
	command := effector.Command{
		V: 1, Kind: "command", CmdID: id, EffectKey: "effect-" + id, Corr: "pid.create.1",
		Target: "youtrack", Op: "create_issue", Caller: effector.Caller{Type: "ticket", PID: "pid", Slot: "create", Gen: 1, Depth: 1},
		ReplyTo: "aegis.res.ticket", Args: map[string]any{"project": "OPS", "summary": "test"},
		IssuedAt: issued, NotAfter: r.now.Add(time.Hour),
		Retry: effector.Retry{MaxAttempts: 8, Backoff: time.Millisecond, BackoffMax: 2 * time.Millisecond},
	}
	encoded, err := effector.EncodeCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func (r *processorRig) run(t *testing.T, command []byte) effector.Result {
	t.Helper()
	// The grace after a lost answer runs on the server clock of the real
	// effects bucket, so the rig polls the result consumer in bounded real
	// time instead of reading once after each redelivery.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		r.sequence++
		delivery := &testDelivery{data: command, seq: r.sequence, delivered: r.sequence}
		if err := r.processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		select {
		case encoded := <-r.results:
			var result effector.Result
			if err := json.Unmarshal(encoded, &result); err != nil {
				t.Fatal(err)
			}
			return result
		default:
		}
		r.now = r.now.Add(50 * time.Millisecond)
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("effector did not produce a final result")
	return effector.Result{}
}

// assertSingleResult verifies EFC-3's THEN for a settled command: the results
// consumer received exactly one final message, the one run consumed, and no
// duplicate ever followed it.
func (r *processorRig) assertSingleResult(t *testing.T, id string, result effector.Result) {
	t.Helper()
	if result.CmdID != id {
		t.Fatalf("result cmd_id = %s, want %s", result.CmdID, id)
	}
	select {
	case extra := <-r.results:
		t.Fatalf("second result for %s reached the consumer: %s", id, extra)
	default:
	}
}

func (r *processorRig) assertDone(t *testing.T, id string, status effector.Status, code string) {
	t.Helper()
	entry, err := r.effects.Get(context.Background(), "done."+id)
	if err != nil {
		t.Fatal(err)
	}
	var result effector.Result
	if err := json.Unmarshal(entry.Value, &result); err != nil {
		t.Fatal(err)
	}
	if result.Status != status {
		t.Fatalf("done status = %s, want %s", result.Status, status)
	}
	if code != "" && (result.Error == nil || result.Error.Code != code) {
		t.Fatalf("done error = %+v, want %s", result.Error, code)
	}
	if result.Error != nil && result.Error.Class == effector.ClassUncertain {
		t.Fatal("v2 emitted uncertain outcome")
	}
}

func TestTask92EffectorFaults(t *testing.T) {
	t.Run("lost_create_answer_reconciles_one_write", func(t *testing.T) {
		external := &externalEffect{}
		rig := newProcessorRig(t, external)
		command := rig.command(t, "lost-create")
		result := rig.run(t, command)
		if result.Status != effector.StatusOK || result.Output["issue"] != "OPS-1" || result.Output["reused"] != true {
			t.Fatalf("result = %+v", result)
		}
		if external.writes != 1 {
			t.Fatalf("external writes = %d, want exactly one", external.writes)
		}
		rig.assertSingleResult(t, "lost-create", result)
		rig.assertDone(t, "lost-create", effector.StatusOK, "")
	})

	t.Run("reliable_miss_repeats_same_identity_once", func(t *testing.T) {
		external := &externalEffect{initialMiss: true}
		rig := newProcessorRig(t, external)
		// The first execution loses its answer before any external effect. The
		// reliable miss then repeats the same command identity, not a new marker.
		command := rig.command(t, "repeat-create")
		result := rig.run(t, command)
		if result.Status != effector.StatusOK || external.writes != 2 {
			t.Fatalf("result=%+v writes=%d, want one initial plus one repeat", result, external.writes)
		}
		if len(external.identities) != 2 || external.repeats[0] || !external.repeats[1] {
			t.Fatalf("sends=%d repeats=%v, want one initial plus the single repeat", len(external.identities), external.repeats)
		}
		if external.identities[0] != external.identities[1] {
			t.Fatalf("repeat identity %+v differs from the first send %+v", external.identities[1], external.identities[0])
		}
		rig.assertSingleResult(t, "repeat-create", result)
		rig.assertDone(t, "repeat-create", effector.StatusOK, "")
	})

	t.Run("repeated_reliable_miss_ends_write_not_confirmed", func(t *testing.T) {
		external := &externalEffect{alwaysMiss: true}
		rig := newProcessorRig(t, external)
		command := rig.command(t, "not-confirmed")
		result := rig.run(t, command)
		if result.Status != effector.StatusFailed || result.Error == nil || result.Error.Code != effector.CodeWriteNotConfirmed {
			t.Fatalf("result = %+v", result)
		}
		if sends := external.writes; sends != 1+testRepeatMax {
			t.Fatalf("external sends = %d, want 1 + repeat_max %d", sends, testRepeatMax)
		}
		rig.assertSingleResult(t, "not-confirmed", result)
		rig.assertDone(t, "not-confirmed", effector.StatusFailed, effector.CodeWriteNotConfirmed)
	})
}

var errTestInjected = errors.New("injected test failure")
