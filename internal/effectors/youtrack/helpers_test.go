package youtrack

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testyt"
)

type testEntry struct {
	value   []byte
	rev     uint64
	created time.Time
}

type testStore struct {
	mu      sync.Mutex
	entries map[string]testEntry
	rev     uint64
	now     func() time.Time
}

func newTestStore() *testStore {
	return &testStore{entries: make(map[string]testEntry), now: time.Now}
}

func (s *testStore) created() time.Time {
	if s.now == nil {
		return time.Now()
	}
	return s.now()
}

func (s *testStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[key]; exists {
		return 0, store.ErrExists
	}
	s.rev++
	s.entries[key] = testEntry{value: bytes.Clone(value), rev: s.rev, created: s.created()}
	return s.rev, nil
}

func (s *testStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(entry.value), Revision: entry.rev, Created: entry.created}, nil
}

func (s *testStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rev++
	s.entries[key] = testEntry{value: bytes.Clone(value), rev: s.rev, created: s.created()}
	return s.rev, nil
}

func (s *testStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return 0, store.ErrNotFound
	}
	if entry.rev != revision {
		return 0, store.ErrRevision
	}
	s.rev++
	s.entries[key] = testEntry{value: bytes.Clone(value), rev: s.rev, created: s.created()}
	return s.rev, nil
}

func (s *testStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.entries[key]
	if !exists {
		return store.ErrNotFound
	}
	if entry.rev != revision {
		return store.ErrRevision
	}
	delete(s.entries, key)
	s.rev++
	return nil
}

func (s *testStore) exists(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.entries[key]
	return exists
}

func (s *testStore) value(t *testing.T, key string) []byte {
	t.Helper()
	entry, err := s.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("store key %s: %v", key, err)
	}
	return entry.Value
}

type published struct {
	subject string
	id      string
	data    []byte
}

type testPublisher struct {
	mu       sync.Mutex
	messages []published
}

func (p *testPublisher) Publish(_ context.Context, subject, id string, data []byte) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, published{subject: subject, id: id, data: bytes.Clone(data)})
	return uint64(len(p.messages)), nil
}

func (p *testPublisher) results(t *testing.T) []effector.Result {
	t.Helper()
	p.mu.Lock()
	messages := append([]published(nil), p.messages...)
	p.mu.Unlock()
	results := make([]effector.Result, 0, len(messages))
	for _, message := range messages {
		if message.subject != "aegis.res.ticket" {
			continue
		}
		result, err := effector.DecodeResult(message.data)
		if err != nil {
			t.Fatalf("DecodeResult: %v", err)
		}
		if result.Error != nil && result.Error.Class == effector.ClassUncertain {
			t.Fatalf("uncertain result escaped: %#v", result)
		}
		results = append(results, result)
	}
	return results
}

type testDelivery struct {
	mu        sync.Mutex
	data      []byte
	delivered uint64
	acked     int
	termed    int
	naks      []time.Duration
}

func (d *testDelivery) Data() []byte                     { return bytes.Clone(d.data) }
func (d *testDelivery) Seq() uint64                      { return 1 }
func (d *testDelivery) NumDelivered() uint64             { return d.delivered }
func (d *testDelivery) InProgress(context.Context) error { return nil }
func (d *testDelivery) Ack(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.acked++
	return nil
}
func (d *testDelivery) Term(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.termed++
	return nil
}
func (d *testDelivery) Nak(_ context.Context, delay time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.naks = append(d.naks, delay)
	return nil
}
func (d *testDelivery) state() (int, int, []time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.acked, d.termed, append([]time.Duration(nil), d.naks...)
}

type testRig struct {
	server  *testyt.Server
	effects *testStore
	locks   *testStore
	rate    *testStore
	pub     *testPublisher
	now     *time.Time
}

func newTestRig(t *testing.T) *testRig {
	t.Helper()
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	rig := &testRig{server: testyt.Start(t), effects: newTestStore(), locks: newTestStore(), rate: newTestStore(),
		pub: &testPublisher{}, now: &now}
	clock := func() time.Time { return *rig.now }
	rig.effects.now, rig.locks.now, rig.rate.now = clock, clock, clock
	return rig
}

func (r *testRig) config() Config {
	return Config{BaseURL: r.server.URL(), Effects: r.effects, Locks: r.locks, CreateGrace: 10 * time.Second,
		RepeatMax: 3, RepeatMaxSet: true, Projects: []string{"ITI"}, WritableFields: []string{"Priority"},
		ReadableFields: []string{"Priority"}, AllowedTags: []string{"aegis"}, AttemptTimeout: 2 * time.Second,
		Now: func() time.Time { return *r.now }, Logger: slog.New(slog.DiscardHandler)}
}

func (r *testRig) effector(t *testing.T, mutate ...func(*Config)) *Effector {
	t.Helper()
	cfg := r.config()
	for _, change := range mutate {
		change(&cfg)
	}
	e, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	e.SetOwnLogin("aegis-bot")
	return e
}

func (r *testRig) processor(t *testing.T, e *Effector, op string) *Processor {
	t.Helper()
	processor, err := NewProcessor(e, op, r.pub, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	return processor
}

func (r *testRig) command(t *testing.T, op string, gen int, args map[string]any) effector.Command {
	t.Helper()
	// The command carries the identities the effect runtime derives for the
	// call (EFR-11): the production internal/effectrt CommandIdentity over
	// pid, slot, generation, youtrack.<op> and the canonical args.
	cmdID, effectKey, err := effectrt.CommandIdentity("process", "slot", gen, "youtrack."+op, args)
	if err != nil {
		t.Fatalf("CommandIdentity: %v", err)
	}
	corr := "process.slot." + itoa(gen)
	return effector.Command{V: 1, Kind: "command", CmdID: cmdID, EffectKey: effectKey, Corr: corr,
		Target: "youtrack", Op: op, Caller: effector.Caller{Type: "ticket", PID: "process", Slot: "slot", Gen: gen, Depth: 1},
		ReplyTo: "aegis.res.ticket", Args: args, IssuedAt: r.now.Add(-time.Second), NotAfter: r.now.Add(time.Hour),
		Retry: effector.Retry{MaxAttempts: 5, Backoff: 10 * time.Millisecond, BackoffMax: 50 * time.Millisecond}}
}

func (r *testRig) delivery(t *testing.T, cmd effector.Command, number uint64) *testDelivery {
	t.Helper()
	encoded, err := effector.EncodeCommand(cmd)
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	return &testDelivery{data: encoded, delivered: number}
}

func executeOperation(t *testing.T, e *Effector, cmd effector.Command) effector.AttemptResult {
	t.Helper()
	handler, ok := e.Operation(cmd.Op)
	if !ok {
		return UnknownOperation()
	}
	identity := effector.Identity{}
	if provider, ok := handler.(effector.IdentityProvider); ok {
		var identifyFailure *effector.Error
		identity, identifyFailure = provider.Identify(cmd)
		if identifyFailure != nil {
			return effector.AttemptResult{Failure: identifyFailure}
		}
	}
	return handler.Execute(context.Background(), effector.Request{Command: cmd, Attempt: 1, Identity: identity})
}

func requireFailure(t *testing.T, result effector.AttemptResult, class effector.ErrorClass, code string) {
	t.Helper()
	if result.Failure == nil || result.Failure.Class != class || result.Failure.Code != code {
		t.Fatalf("failure = %#v, want %s/%s; output=%#v", result.Failure, class, code, result.Output)
	}
	if result.Failure.Class == effector.ClassUncertain {
		t.Fatal("uncertain is forbidden")
	}
}

func requireOK(t *testing.T, result effector.AttemptResult) map[string]any {
	t.Helper()
	if result.Failure != nil {
		t.Fatalf("unexpected failure: %#v", result.Failure)
	}
	return result.Output
}

func uri(path string, query url.Values) string { return path + "?" + query.Encode() }

func fieldCheckPath(project string) string {
	return fieldCheckPagePath(project, 0)
}

func issuePath(issue string) string {
	return uri("/api/issues/"+issue, url.Values{"fields": {getIssueFields}})
}

func commentsPath(issue string, skip int) string {
	return uri("/api/issues/"+issue+"/comments", url.Values{"fields": {commentFields}, "$top": {"100"}, "$skip": {itoa(skip)}})
}

func searchPath(project, marker string, skip int) string {
	query := AegisIDField + ": " + marker
	if project != "" {
		query = "project: " + project + " " + query
	}
	return uri("/api/issues", url.Values{"query": {query}, "fields": {searchFields}, "$top": {"100"}, "$skip": {itoa(skip)}})
}

func ownSearchIssue(issue, marker string, created int64) map[string]any {
	return map[string]any{"id": "id-" + issue, "idReadable": issue, "summary": "created by aegis", "created": created,
		"resolved": nil, "reporter": map[string]any{"login": "aegis-bot"}, "project": map[string]any{"shortName": "ITI"},
		"customFields": []any{map[string]any{"name": AegisIDField, "value": marker}}}
}

func rawOwnComment(id, marker string, created int64) map[string]any {
	return map[string]any{"id": id, "text": "note\n" + primitive.MarkerLine("Comment", marker), "created": created,
		"updated": created, "deleted": false, "author": map[string]any{"login": "aegis-bot"}}
}

// recheckFrame is the EFC-19 recheck wire frame {v, kind, target, cmd_id, by,
// at} as the reconcile repair publishes it (F-305).
func recheckFrame(cmdID, by string, at time.Time) ([]byte, error) {
	return json.Marshal(map[string]any{"v": 1, "kind": "recheck", "target": "youtrack", "cmd_id": cmdID,
		"by": by, "at": at.UTC().Format("2006-01-02T15:04:05.000Z")})
}

func validMarker() string { return "aegis2i" + fmt.Sprintf("%064x", 1) + "e4868" }

func jsonBody[T any](t *testing.T, value T) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return string(encoded)
}

type testBlobStore struct{ object primitive.BlobObject }

func (s *testBlobStore) Get(_ context.Context, bucket, name string) (primitive.BlobObject, error) {
	if s == nil || bucket != s.object.Ref.Bucket || name != s.object.Ref.Name {
		return primitive.BlobObject{}, primitive.ErrObjectNotFound
	}
	return primitive.BlobObject{Ref: s.object.Ref, Data: bytes.Clone(s.object.Data)}, nil
}

func (s *testBlobStore) Put(_ context.Context, bucket, name, contentType string, data []byte) (primitive.BlobRef, error) {
	ref := primitive.MakeBlobRef(bucket, name, contentType, data)
	s.object = primitive.BlobObject{Ref: ref, Data: bytes.Clone(data)}
	return ref, nil
}

// UnknownOperation is the request-free failure used by closed-set test dispatch.
func UnknownOperation() effector.AttemptResult {
	return effector.AttemptResult{Failure: failure(effector.ClassInvalid, effector.CodeUnknownOperation)}
}

// fieldCheckPagePath is one page of the custom-field list of the create gate
// (D-202, F-1040: $top=100, $skip by 100).
func fieldCheckPagePath(project string, skip int) string {
	return uri("/api/admin/projects/"+project+"/customFields", url.Values{"fields": {"field(name)"},
		"$top": {"100"}, "$skip": {strconv.Itoa(skip)}})
}

// linkTypesPath is one page of the link-type list of link_issues (D-202,
// F-1040: $top=100, $skip by 100).
func linkTypesPath(skip int) string {
	return uri("/api/issueLinkTypes", url.Values{"fields": {"id,name,sourceToTarget,targetToSource"},
		"$top": {"100"}, "$skip": {strconv.Itoa(skip)}})
}
