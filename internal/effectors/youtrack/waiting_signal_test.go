package youtrack

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/testyt"
)

// waitingMessages returns the messages a rig publisher received on
// aegis.wait.<caller type> subjects.
func waitingMessages(t *testing.T, publisher *testPublisher) []published {
	t.Helper()
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	out := []published{}
	for _, message := range publisher.messages {
		if strings.HasPrefix(message.subject, "aegis.wait.") {
			out = append(out, message)
		}
	}
	return out
}

// eventLog records the settlement order of one delivery: waiting signals are
// published through the same log as the negative acknowledgement, so a test
// can assert the signal precedes the nak (RLM-8).
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) record(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// loggedPublisher mirrors the rig publisher and records message ids.
type loggedPublisher struct {
	inner *testPublisher
	log   *eventLog
}

func (p loggedPublisher) Publish(ctx context.Context, subject, id string, data []byte) (uint64, error) {
	seq, err := p.inner.Publish(ctx, subject, id, data)
	if err == nil {
		p.log.record("publish:" + subject + ":" + id)
	}
	return seq, err
}

// loggedDelivery mirrors a delivery and records its settlements.
type loggedDelivery struct {
	inner *testDelivery
	log   *eventLog
}

func (d loggedDelivery) Data() []byte         { return d.inner.Data() }
func (d loggedDelivery) Seq() uint64          { return d.inner.Seq() }
func (d loggedDelivery) NumDelivered() uint64 { return d.inner.NumDelivered() }
func (d loggedDelivery) InProgress(ctx context.Context) error {
	d.log.record("in_progress")
	return d.inner.InProgress(ctx)
}
func (d loggedDelivery) Ack(ctx context.Context) error {
	d.log.record("ack")
	return d.inner.Ack(ctx)
}
func (d loggedDelivery) Term(ctx context.Context) error {
	d.log.record("term")
	return d.inner.Term(ctx)
}
func (d loggedDelivery) Nak(ctx context.Context, delay time.Duration) error {
	d.log.record("nak")
	return d.inner.Nak(ctx, delay)
}

// waitingCommand builds a complete comment command frame with an explicit id.
func waitingCommand(rig *testRig, cmdID string, opts *effector.CommandOptions) effector.Command {
	return effector.Command{V: 1, Kind: "command", CmdID: cmdID, EffectKey: "effect-1", Corr: "corr-1",
		Target: "youtrack", Op: "comment", Caller: effector.Caller{Type: "ticket", PID: "p1", Slot: "1", Gen: 1, Depth: 1},
		ReplyTo: "aegis.res.ticket", Args: commentArgs("v2:cmd:waiting"), IssuedAt: rig.now.Add(-time.Second),
		NotAfter: rig.now.Add(time.Hour), Retry: effector.Retry{MaxAttempts: 5, Backoff: 10 * time.Millisecond, BackoffMax: 50 * time.Millisecond},
		Opts: opts}
}

// TestRLM_9_ProductionCommentDeferralSignal runs the production YouTrack
// processor: a comment command c7 deferred by a 35 s pause of rl.youtrack.write
// publishes wait:c7:1 on aegis.wait.ticket with the RLM-9 content before the
// negative acknowledgement (F-163, F-164).
func TestRLM_9_ProductionCommentDeferralSignal(t *testing.T) {
	rig := newTestRig(t)
	log := &eventLog{}
	pub := &loggedPublisher{inner: rig.pub, log: log}
	e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.Publisher = pub })
	processor := rig.processor(t, e, "comment")
	seedRateRecord(t, rig, WriteRateKey, 4000, 35*time.Second)
	cmd := waitingCommand(rig, "c7", nil)
	delivery := &loggedDelivery{inner: rig.delivery(t, cmd, 1), log: log}
	if err := processor.Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	events := log.snapshot()
	if len(events) != 2 || events[0] != "publish:aegis.wait.ticket:wait:c7:1" || events[1] != "nak" {
		t.Fatalf("settlement order = %v, want the waiting signal before the nak", events)
	}
	ack, term, naks := delivery.inner.state()
	if ack != 0 || term != 0 || len(naks) != 1 || naks[0] < 35*time.Second {
		t.Fatalf("deferred comment settlement ack=%d term=%d naks=%v", ack, term, naks)
	}
	if len(rig.pub.results(t)) != 0 || rig.effects.exists("sent.c7") {
		t.Fatal("deferred comment published a result or created sent")
	}
	messages := waitingMessages(t, pub.inner)
	if len(messages) != 1 || messages[0].id != "wait:c7:1" {
		t.Fatalf("waiting messages = %#v", messages)
	}
	if len(messages[0].data) > 4096 {
		t.Fatalf("waiting frame = %d bytes", len(messages[0].data))
	}
	var frame struct {
		V             int             `json:"v"`
		Kind          string          `json:"kind"`
		CommandID     string          `json:"cmd_id"`
		Corr          string          `json:"corr"`
		Target        string          `json:"target"`
		Op            string          `json:"op"`
		Caller        json.RawMessage `json:"caller"`
		Seq           int             `json:"seq"`
		At            string          `json:"at"`
		Reason        string          `json:"reason"`
		LimiterKeys   []string        `json:"limiter_keys"`
		ExpectedStart string          `json:"expected_start"`
		WaitMS        int64           `json:"wait_ms"`
		Deferrals     int             `json:"deferrals"`
		QueuedAhead   *int            `json:"queued_ahead"`
		Rate          struct {
			PerSecond float64 `json:"per_second"`
			Burst     int     `json:"burst"`
		} `json:"rate"`
		NotAfter  string `json:"not_after"`
		EffectKey string `json:"effect_key"`
	}
	if err := json.Unmarshal(messages[0].data, &frame); err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(messages[0].data, &fields); err != nil {
		t.Fatal(err)
	}
	required := []string{"v", "kind", "cmd_id", "corr", "target", "op", "caller", "seq", "at", "reason", "limiter_keys", "expected_start", "wait_ms", "deferrals", "queued_ahead", "rate", "not_after", "effect_key"}
	if len(fields) != len(required) {
		t.Fatalf("frame fields = %v", fields)
	}
	for _, field := range required {
		if _, present := fields[field]; !present {
			t.Errorf("missing frame field %s", field)
		}
	}
	for _, forbidden := range []string{"retry_at", "queue_depth"} {
		if _, present := fields[forbidden]; present {
			t.Errorf("forbidden frame field %s", forbidden)
		}
	}
	if frame.V != 1 || frame.Kind != "waiting" || frame.CommandID != "c7" || frame.Corr != "corr-1" ||
		frame.Target != "youtrack" || frame.Op != "comment" || frame.Seq != 1 || frame.At == "" {
		t.Fatalf("frame = %+v", frame)
	}
	var caller effector.Caller
	if err := json.Unmarshal(frame.Caller, &caller); err != nil || caller.Type != "ticket" || caller.PID != "p1" || caller.Slot != "1" {
		t.Fatalf("caller frame = %s", frame.Caller)
	}
	if frame.Reason != "upstream_pause" || len(frame.LimiterKeys) != 1 || frame.LimiterKeys[0] != "youtrack.write" {
		t.Fatalf("reason/keys = %+v", frame)
	}
	if frame.WaitMS != 35000 || frame.Deferrals != 1 || frame.QueuedAhead != nil {
		t.Fatalf("content = %+v (queued_ahead is null: no consumer depth is observed)", frame)
	}
	if frame.Rate.PerSecond != 2 || frame.Rate.Burst != 4 {
		t.Fatalf("rate = %+v", frame.Rate)
	}
	if frame.EffectKey != "effect-1" || frame.NotAfter != rig.now.Add(time.Hour).UTC().Format("2006-01-02T15:04:05.000Z") {
		t.Fatalf("effect_key/not_after = %q/%s", frame.EffectKey, frame.NotAfter)
	}
}

// TestRLM_8_ProductionWaitingSequenceAcrossInstances keeps the EFC-17 frame
// assertions on the production processor after the effector-side emitter was
// removed: the sequence strictly increases across instances and deliveries,
// and no signal is published once sent.<cmd_id> exists (F-165).
func TestRLM_8_ProductionWaitingSequenceAcrossInstances(t *testing.T) {
	rig := newTestRig(t)
	first := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.Instance = "yt-a"; cfg.Publisher = rig.pub })
	second := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.Instance = "yt-b"; cfg.Publisher = rig.pub })
	firstProcessor := rig.processor(t, first, "comment")
	secondProcessor := rig.processor(t, second, "comment")
	cmd := waitingCommand(rig, "c7", nil)

	seedRateRecord(t, rig, WriteRateKey, 4000, 35*time.Second)
	if err := firstProcessor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
		t.Fatal(err)
	}
	// The next signal needs an expected start five seconds later than the
	// last one (RLM-8), so the pause grows to fifty seconds for the second
	// delivery, handled by the other instance.
	reason := "http_429"
	updated := limiter.BucketRecord{V: 1, TokensMilli: 4000, TSMS: rig.now.UnixMilli(),
		BlockUntilMS: rig.now.Add(50 * time.Second).UnixMilli(), BlockReason: &reason, RateMilli: 2000, Burst: 4, Writer: "yt-a"}
	encoded, _ := json.Marshal(updated)
	if _, err := rig.rate.Put(context.Background(), "rl."+WriteRateKey, encoded); err != nil {
		t.Fatal(err)
	}
	if err := secondProcessor.Handle(context.Background(), rig.delivery(t, cmd, 2)); err != nil {
		t.Fatal(err)
	}
	messages := waitingMessages(t, rig.pub)
	if len(messages) != 2 || messages[0].id != "wait:c7:1" || messages[1].id != "wait:c7:2" {
		t.Fatalf("waiting messages = %#v", messages)
	}
	sequence := 0
	for _, message := range messages {
		if len(message.data) > 4096 {
			t.Fatalf("waiting frame %s = %d bytes", message.id, len(message.data))
		}
		var frame struct {
			Seq  int    `json:"seq"`
			Kind string `json:"kind"`
		}
		if err := json.Unmarshal(message.data, &frame); err != nil || frame.Kind != "waiting" {
			t.Fatalf("frame %s: %v", message.id, err)
		}
		if frame.Seq <= sequence {
			t.Fatalf("sequence did not strictly increase: %d after %d", frame.Seq, sequence)
		}
		sequence = frame.Seq
	}

	// Once sent.c7 exists no further signal may be published, even when the
	// delivery would otherwise defer again behind a longer pause.
	marker := effector.NewSentMarker(cmd, effector.Identity{Derived: "effect-1"}, rig.now.Add(-time.Second))
	sent, err := effector.EncodeSent(marker)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rig.effects.Create(context.Background(), "sent.c7", sent); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.rate.Put(context.Background(), "rl."+WriteRateKey, []byte(`{"v":1,"tokens_milli":4000,"block_until_ms":0,"rate_milli":2000,"burst":4,"writer":"yt-a"}`)); err != nil {
		t.Fatal(err)
	}
	if err := firstProcessor.Handle(context.Background(), rig.delivery(t, cmd, 3)); err != nil {
		t.Fatal(err)
	}
	if len(waitingMessages(t, rig.pub)) != 2 {
		t.Fatalf("a sent command published another waiting signal: %#v", waitingMessages(t, rig.pub))
	}
}

// TestRLM_8_ProductionConcurrencyWaitingSignal drives the production processor
// over a blocked local execution slot: a delivery that waits longer than its
// wait_signal_after for a free slot publishes the concurrency waiting signal
// (PRIM-13, RLM-8), and the deliveries that never waited publish none.
func TestRLM_8_ProductionConcurrencyWaitingSignal(t *testing.T) {
	rig := newTestRig(t)
	issue := testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Normal")))
	slow := testyt.Answer{Body: issue.Body, Delay: 600 * time.Millisecond}
	rig.server.Set(issuePath("ITI-1"), slow, slow, issue, issue)
	realTime := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.Publisher = rig.pub; cfg.Now = nil })
	processor := rig.processor(t, realTime, "get_issue")
	seedRateRecord(t, rig, ReadRateKey, 10000, 0)
	command := func(gen int, opts *effector.CommandOptions) effector.Command {
		return effector.Command{V: 1, Kind: "command", CmdID: "slot-" + strconv.Itoa(gen), EffectKey: "effect-1", Corr: "corr-1",
			Target: "youtrack", Op: "get_issue", Caller: effector.Caller{Type: "ticket", PID: "p1", Slot: strconv.Itoa(gen), Gen: gen, Depth: 1},
			ReplyTo: "aegis.res.ticket", Args: map[string]any{"issue": "ITI-1"}, IssuedAt: time.Now().Add(-time.Second),
			NotAfter: time.Now().Add(time.Hour), Retry: effector.Retry{MaxAttempts: 5, Backoff: 10 * time.Millisecond, BackoffMax: 50 * time.Millisecond},
			Opts: opts}
	}
	var wg sync.WaitGroup
	firstDone := make(chan struct{})
	occupy := func(gen int) *testDelivery {
		delivery := rig.delivery(t, command(gen, nil), 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if gen == 2 {
					close(firstDone)
				}
			}()
			if err := processor.Handle(context.Background(), delivery); err != nil {
				t.Errorf("delivery %d: %v", gen, err)
			}
		}()
		return delivery
	}
	occupy(1)
	occupy(2)
	deadline := time.Now().Add(5 * time.Second)
	for len(rig.server.Requests()) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(rig.server.Requests()) < 2 {
		t.Fatal("the first two deliveries did not occupy both execution slots")
	}
	threshold := 10
	third := rig.delivery(t, command(3, &effector.CommandOptions{WaitSignalAfterMS: threshold}), 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := processor.Handle(context.Background(), third); err != nil {
			t.Errorf("third delivery: %v", err)
		}
	}()
	wg.Wait()
	messages := waitingMessages(t, rig.pub)
	if len(messages) != 1 || messages[0].id != "wait:slot-3:1" {
		t.Fatalf("waiting messages = %#v", messages)
	}
	var frame struct {
		Reason string   `json:"reason"`
		Keys   []string `json:"limiter_keys"`
		Kind   string   `json:"kind"`
		CmdID  string   `json:"cmd_id"`
	}
	if err := json.Unmarshal(messages[0].data, &frame); err != nil {
		t.Fatal(err)
	}
	if frame.Kind != "waiting" || frame.CmdID != "slot-3" || frame.Reason != "concurrency" || len(frame.Keys) != 1 || frame.Keys[0] != "youtrack.read" {
		t.Fatalf("concurrency frame = %+v", frame)
	}
	if ack, _, _ := third.state(); ack != 1 {
		t.Fatal("the waiting delivery did not finish with its result")
	}
	select {
	case <-firstDone:
	default:
		t.Fatal("occupying deliveries did not settle")
	}
}
