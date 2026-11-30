package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/effectors/youtrack"
	"github.com/askripe/aegis/internal/testyt"
)

// The tests of this file hand the bytes the reconciliation run really
// publishes to the production YouTrack effector handlers that cmd/aegis wires
// to the command and recheck consumers (youtrack.NewProcessor and
// youtrack.NewRechecker in buildYouTrackEffector), so a wire mismatch between
// the run and its effector fails here instead of only in production.

type wirePublisher struct {
	mu       sync.Mutex
	messages []testPublication
}

func (p *wirePublisher) Publish(_ context.Context, subject, msgID string, data []byte) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, testPublication{subject: subject, msgID: msgID, data: bytes.Clone(data)})
	return uint64(len(p.messages)), nil
}

func (p *wirePublisher) on(subject string) []testPublication {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := []testPublication{}
	for _, message := range p.messages {
		if message.subject == subject {
			out = append(out, message)
		}
	}
	return out
}

type wireDelivery struct {
	mu    sync.Mutex
	data  []byte
	acked int
	termd int
	naks  []time.Duration
}

func (d *wireDelivery) Data() []byte                     { return bytes.Clone(d.data) }
func (d *wireDelivery) Seq() uint64                      { return 1 }
func (d *wireDelivery) NumDelivered() uint64             { return 1 }
func (d *wireDelivery) InProgress(context.Context) error { return nil }
func (d *wireDelivery) Ack(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.acked++
	return nil
}
func (d *wireDelivery) Term(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.termd++
	return nil
}
func (d *wireDelivery) Nak(_ context.Context, delay time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.naks = append(d.naks, delay)
	return nil
}

type wireEffector struct {
	server    *testyt.Server
	effects   *testMemoryStore
	effector  *youtrack.Effector
	publisher *wirePublisher
}

func newWireEffector(t *testing.T, now func() time.Time) *wireEffector {
	t.Helper()
	w := &wireEffector{server: testyt.Start(t), effects: newTestMemoryStore(), publisher: &wirePublisher{}}
	e, err := youtrack.New(youtrack.Config{BaseURL: w.server.URL(), Effects: w.effects, Locks: newTestMemoryStore(),
		CreateGrace: 10 * time.Second, RepeatMax: 3, RepeatMaxSet: true, Projects: []string{"ITI"},
		AttemptTimeout: 2 * time.Second, Now: now, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatalf("youtrack.New: %v", err)
	}
	e.SetOwnLogin("aegis-bot")
	w.effector = e
	return w
}

func (w *wireEffector) processor(t *testing.T, op string) *youtrack.Processor {
	t.Helper()
	processor, err := youtrack.NewProcessor(w.effector, op, w.publisher, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewProcessor(%s): %v", op, err)
	}
	return processor
}

// The exact upstream paths of the YouTrack REST calls the handlers make
// (YTE-5 search, comment listing of the marker reconciliation).
const (
	wireSearchFields  = "id,idReadable,summary,created,resolved,reporter(login),project(shortName),customFields(name,value)"
	wireCommentFields = "id,text,created,deleted,author(login)"
)

func wireSearchPath(query string) string {
	return "/api/issues?" + url.Values{"query": {query}, "fields": {wireSearchFields}, "$top": {"100"}, "$skip": {"0"}}.Encode()
}

func wireCommentsPath(issue string) string {
	return "/api/issues/" + issue + "/comments?" + url.Values{"fields": {wireCommentFields}, "$top": {"100"}, "$skip": {"0"}}.Encode()
}

func wireJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

// F-305, EFC-19 scenario "Recheck of a stuck comment write" reached through
// RCN-14: the recheck the force run publishes is decoded by the effector's own
// codec and handled by the production youtrack rechecker, which finds the
// marked comment, writes done.<cmd_id> and publishes one ok result on the
// stored reply_to without a new comment.
func TestEFC19ReconcileRecheckReachesTheEffector(t *testing.T) {
	now := testBaseTime
	wire := newWireEffector(t, func() time.Time { return now })
	marker := "v2:cmd:c7"
	args := map[string]any{"issue": "ITI-1", "text": "note", "marker": marker, "marker_kind": "Comment"}
	// The identities the effect runtime derives for this call (EFR-11,
	// internal/effectrt CommandIdentity over pid ticket-pid, slot comment,
	// generation 1, youtrack.comment and these args), pinned as literals.
	const cmdID = "4279ee216dd5defea04a7e27a1cb2e57927e7104"
	const effectKey = "1785516d821de8f2abca66fb7d9f25b2ec291940"
	const corr = "ticket-pid.comment.1"
	cmd := effector.Command{V: 1, Kind: "command", CmdID: cmdID, EffectKey: effectKey, Corr: corr,
		Target: "youtrack", Op: "comment", Caller: effector.Caller{Type: "ticket", PID: "ticket-pid", Slot: "comment", Gen: 1, Depth: 1},
		ReplyTo: "aegis.res.ticket", Args: args, IssuedAt: now.Add(-2*time.Hour - time.Second), NotAfter: now.Add(-time.Hour),
		Retry: effector.Retry{MaxAttempts: 5, Backoff: 10 * time.Millisecond, BackoffMax: 50 * time.Millisecond}}
	sent := effector.NewSentMarker(cmd, effector.Identity{Issue: "ITI-1", Marker: marker}, now.Add(-2*time.Hour))
	sent.CommandSeq = 1
	encodedSent, err := effector.EncodeSent(sent)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wire.effects.Create(context.Background(), "sent."+cmdID, encodedSent); err != nil {
		t.Fatal(err)
	}
	wire.server.Set(wireCommentsPath("ITI-1"), testyt.Answer{Body: wireJSON(t, []any{map[string]any{
		"id": "4-7", "text": "note\n" + primitive.MarkerLine("Comment", marker), "created": now.Add(-2 * time.Hour).UnixMilli(),
		"deleted": false, "author": map[string]any{"login": "aegis-bot"}}})})

	// The run reads the same sent marker bytes from the effects bucket.
	fixtures := newTestFixtures()
	fixtures.put("effects", "sent."+cmdID, decodeTestObject(t, encodedSent))
	rig := newTestRig(t, "reconcile", fixtures, nil)
	startTestRun(t, rig, "force")
	rechecks := rig.publicationsFor("aegis.effect.recheck.youtrack")
	if len(rechecks) != 1 || rechecks[0].msgID != "recheck:4279ee216dd5defea04a7e27a1cb2e57927e7104" {
		t.Fatalf("force run published %#v, want one recheck:4279ee216dd5defea04a7e27a1cb2e57927e7104", rechecks)
	}

	request, err := effector.DecodeRecheck(rechecks[0].data)
	if err != nil {
		t.Fatalf("the effector codec rejects the reconcile recheck %s: %v", rechecks[0].data, err)
	}
	if request.V != 1 || request.Kind != "recheck" || request.Target != "youtrack" || request.CmdID != cmdID ||
		request.By != "test" || request.At.IsZero() || request.At.Before(testBaseTime) {
		t.Fatalf("recheck request = %#v", request)
	}

	// cmd/aegis loads the original command by its stream sequence; the
	// loader here answers that sequence with the same command bytes.
	original, err := effector.EncodeCommand(cmd)
	if err != nil {
		t.Fatal(err)
	}
	loader := effector.CommandLoaderFunc(func(_ context.Context, sequence uint64) ([]byte, error) {
		if sequence != 1 {
			return nil, fmt.Errorf("unexpected command sequence %d", sequence)
		}
		return original, nil
	})
	rechecker, err := youtrack.NewRechecker(wire.effector, map[string]*youtrack.Processor{"comment": wire.processor(t, "comment")}, loader)
	if err != nil {
		t.Fatal(err)
	}
	// The sent record's revision was created at the initial fake server time.
	// Advance beyond create_grace so revision-based admission reconciles the
	// stuck write instead of deferring a still-fresh sent record.
	now = now.Add(11 * time.Second)
	delivery := &wireDelivery{data: rechecks[0].data}
	if err := rechecker.Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	if _, err := wire.effects.Get(context.Background(), "done."+cmdID); err != nil {
		t.Fatalf("recheck did not write done.%s: %v; naks=%v requests=%v", cmdID, err, delivery.naks, wire.server.Requests())
	}
	results := wire.publisher.on("aegis.res.ticket")
	if len(results) != 1 {
		t.Fatalf("got %d results on the stored reply_to, want one", len(results))
	}
	result, err := effector.DecodeResult(results[0].data)
	if err != nil || result.Status != effector.StatusOK || result.CmdID != cmdID || result.Output["comment_id"] != "4-7" {
		t.Fatalf("recheck result = %#v, %v", result, err)
	}
	for _, request := range wire.server.Requests() {
		if request.Method != "GET" {
			t.Fatalf("recheck wrote upstream: %s %s", request.Method, request.Path)
		}
	}
	if delivery.acked != 1 || delivery.termd != 0 || len(delivery.naks) != 0 {
		t.Fatalf("recheck settlement ack=%d term=%d naks=%v", delivery.acked, delivery.termd, delivery.naks)
	}
}

// F-586, RCN-3 issue-side facts through YTE-5: the search_issues command the
// run publishes passes the effector's own argument validation (updated_since is
// a YYYY-MM-DD date of started_at - lookback), and the effector's real result
// lets the run compute marked_no_link without ending partial.
func TestRCN3SearchIssuesPassesTheEffectorValidation(t *testing.T) {
	issueMarker := testMarker(testHashA, "4868")
	fixtures := newTestFixtures()
	// The first search answer is held: the effector below answers it instead.
	fixtures.results["youtrack.search_issues"] = []testEffectResult{{hold: true}}
	fixtures.issues["ITI-5"] = map[string]any{"outcome": "ok", "issue": "ITI-5", "resolved": nil, "state": "Open",
		"marker": issueMarker, "reporter_own": true}
	rig := newTestRig(t, "reconcile", fixtures, nil)
	if err := rig.start("aegis.reconcile.run", "rcn-run:all:req-1", testRun("report")); err != nil {
		t.Fatal(err)
	}
	var search []byte
	if commands := rig.publicationsFor("aegis.cmd.youtrack.search_issues"); len(commands) == 1 {
		search = commands[0].data
	} else {
		t.Fatalf("the run published %d search_issues commands, want one", len(commands))
	}

	wire := newWireEffector(t, func() time.Time { return rig.now })
	// started_at 2026-11-22T10:00Z minus the default lookback of 336h.
	query := "reporter: me updated: 2026-11-08 .. Today"
	wire.server.Set(wireSearchPath(query), testyt.Answer{Body: wireJSON(t, []any{map[string]any{
		"id": "2-5", "idReadable": "ITI-5", "summary": "created by aegis", "created": testBaseTime.Add(-time.Hour).UnixMilli(),
		"resolved": nil, "reporter": map[string]any{"login": "aegis-bot"}, "project": map[string]any{"shortName": "ITI"},
		"customFields": []any{map[string]any{"name": youtrack.AegisIDField, "value": issueMarker}}}})})
	delivery := &wireDelivery{data: search}
	if err := wire.processor(t, "search_issues").Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	if got := wire.server.RequestsOf(wireSearchPath(query)); len(got) != 1 {
		results := wire.publisher.on("aegis.res.reconcile")
		answer := ""
		if len(results) > 0 {
			answer = string(results[0].data)
		}
		t.Fatalf("effector did not search with %q: requests %v, term=%d, result %s", query, wire.server.Requests(), delivery.termd, answer)
	}
	results := wire.publisher.on("aegis.res.reconcile")
	if len(results) != 1 {
		t.Fatalf("got %d search results, want one", len(results))
	}
	result, err := effector.DecodeResult(results[0].data)
	if err != nil || result.Status != effector.StatusOK {
		t.Fatalf("the effector rejected the reconcile search: %#v, %v", result, err)
	}

	if err := rig.deliver("aegis.res.reconcile", "res:"+result.CmdID, json.RawMessage(results[0].data), rig.now); err != nil {
		t.Fatal(err)
	}
	if err := rig.drain(); err != nil {
		t.Fatal(err)
	}
	record := rig.record("all:req-1")
	if record.State != "finished" || record.Result["partial"] != false {
		t.Fatalf("run state %s result %#v\nlogs:\n%s", record.State, record.Result, rig.logs.String())
	}
	counts, _ := record.Result["counts"].(map[string]any)
	if fmt.Sprint(counts["marked_no_link"]) != "1" {
		t.Fatalf("the issue-side phase did not run on the real search result: %#v", counts)
	}
	if strings.Contains(rig.logs.String(), "search_failed") {
		t.Fatalf("search failed: %s", rig.logs.String())
	}
}
