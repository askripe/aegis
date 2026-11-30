package limiter

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRLM_9_WaitingSignalContent(t *testing.T) {
	t.Run("Content of a deferral signal", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		if _, err := l.RecordLimiterDeferral(context.Background(), "c7", 3, nil); err != nil {
			t.Fatal(err)
		}
		queued := 4
		input := testWaitingInput(clock, "c7")
		input.Reason = ReasonUpstreamPause
		input.LimiterKeys = []string{"youtrack.write"}
		input.ExpectedStart = clock.Now().Add(35 * time.Second)
		input.QueuedAhead = &queued
		input.QueuedAt = clock.Now()
		input.Policy = MustPolicy("youtrack.write", 2, 4)
		originalDeadline := input.NotAfter
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatal("waiting signal was not published")
		}
		messages := publisher.Messages()
		if len(messages) != 1 || messages[0].subject != "aegis.wait.ticket" || messages[0].id != "wait:c7:1" {
			t.Fatalf("publication = %+v", messages)
		}
		if len(messages[0].data) > 4096 {
			t.Fatalf("signal size = %d", len(messages[0].data))
		}
		var frame WaitingFrame
		if err := json.Unmarshal(messages[0].data, &frame); err != nil {
			t.Fatal(err)
		}
		if frame.V != 1 || frame.Kind != "waiting" || frame.CommandID != "c7" || frame.Seq != 1 || frame.Reason != ReasonUpstreamPause || frame.WaitMS != 35000 || frame.Deferrals != 1 || frame.QueuedAhead == nil || *frame.QueuedAhead != 4 {
			t.Fatalf("waiting frame = %+v", frame)
		}
		if len(frame.LimiterKeys) != 1 || frame.LimiterKeys[0] != "youtrack.write" || frame.Rate.PerSecond != 2 || frame.Rate.Burst != 4 || frame.EffectKey != "effect-1" || frame.NotAfter != formatTime(originalDeadline) {
			t.Fatalf("waiting content = %+v", frame)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(messages[0].data, &fields); err != nil {
			t.Fatal(err)
		}
		expectedFields := []string{"v", "kind", "cmd_id", "corr", "target", "op", "caller", "seq", "at", "reason", "limiter_keys", "expected_start", "wait_ms", "deferrals", "queued_ahead", "rate", "not_after", "effect_key"}
		if len(fields) != len(expectedFields) {
			t.Fatalf("frame fields = %s", messages[0].data)
		}
		for _, field := range expectedFields {
			if _, exists := fields[field]; !exists {
				t.Errorf("missing field %s", field)
			}
		}
		for _, forbidden := range []string{"retry_at", "queue_depth", "status", "result", "attempts"} {
			if _, exists := fields[forbidden]; exists {
				t.Errorf("forbidden field %s", forbidden)
			}
		}
		if !input.NotAfter.Equal(originalDeadline) || !effects.absent("done.c7") {
			t.Fatal("waiting changed deadline or became a result")
		}
	})

	t.Run("Signal does not touch the deadline", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		deadline := time.Date(2026, 11, 25, 10, 5, 0, 0, time.UTC)
		input := testWaitingInput(clock, "deadline")
		input.NotAfter = deadline
		input.Reason = ReasonUpstreamPause
		input.LimiterKeys = []string{"youtrack.write"}
		input.Policy = MustPolicy("youtrack.write", 2, 4)
		input.ExpectedStart = time.Date(2026, 11, 25, 10, 6, 0, 0, time.UTC)
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatal("deadline warning was not published")
		}
		var frame WaitingFrame
		if err := json.Unmarshal(publisher.Messages()[0].data, &frame); err != nil {
			t.Fatal(err)
		}
		if frame.NotAfter != "2026-11-25T10:05:00.000Z" || !input.NotAfter.Equal(deadline) {
			t.Fatalf("not_after moved: frame=%s input=%s", frame.NotAfter, input.NotAfter)
		}
		request := testAcquireRequest(clock, "deadline", KeyRequest{Key: "youtrack.write"})
		request.Limits.HoldMax = 0
		request.NotAfter = deadline
		refusal := Refusal{Key: "youtrack.write", Reason: ReasonUpstreamPause, Wait: input.ExpectedStart.Sub(clock.Now()), ExpectedStart: input.ExpectedStart}
		decision := Decide(request, NewDeferRecord(), refusal, clock.Now())
		if decision.Kind != DecisionExpired || decision.Code != "wait_exceeds_deadline" {
			t.Fatalf("deadline decision = %+v", decision)
		}
	})

	t.Run("Strictest rate and stale queue observation", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		manifest := testManifest(MustPolicy("grafana.read", 10, 20), MustPolicy("grafana.render_panel", 0.5, 2))
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, manifest)
		queued := 9
		input := testWaitingInput(clock, "rates")
		input.Target = "grafana"
		input.Op = "render_panel"
		input.Reason = ReasonLocalLimit
		input.LimiterKeys = []string{"grafana.read", "grafana.render_panel"}
		input.ExpectedStart = clock.Now().Add(9 * time.Second)
		input.QueuedAhead = &queued
		input.QueuedAt = clock.Now().Add(-6 * time.Second)
		input.Policy = MustPolicy("grafana.read", 10, 20)
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatal("multi-key signal not published")
		}
		var frame WaitingFrame
		if err := json.Unmarshal(publisher.Messages()[0].data, &frame); err != nil {
			t.Fatal(err)
		}
		if frame.Rate.PerSecond != 0.5 || frame.Rate.Burst != 2 || frame.QueuedAhead != nil {
			t.Fatalf("strict rate/stale queue = %+v", frame)
		}
		input.CommandID = "queue-boundary"
		input.QueuedAt = clock.Now().Add(-5 * time.Second)
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatal("five-second-old queue observation was treated as stale")
		}
		messages := publisher.Messages()
		if err := json.Unmarshal(messages[1].data, &frame); err != nil {
			t.Fatal(err)
		}
		if frame.QueuedAhead == nil || *frame.QueuedAhead != 9 {
			t.Fatalf("five-second queue boundary = %+v", frame.QueuedAhead)
		}
	})

	t.Run("Issue IDs use key form and raw issue text is rejected", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		manifest := testManifest(MustPolicy("youtrack.issue.<sub>", 2, 4))
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, manifest)
		const key = "youtrack.issue.iti-42"
		input := testWaitingInput(clock, "issue")
		input.Reason = ReasonLocalLimit
		input.LimiterKeys = []string{"ITI-42"}
		input.ExpectedStart = clock.Now().Add(9 * time.Second)
		if l.EmitWaiting(context.Background(), input) || len(publisher.Messages()) != 0 {
			t.Fatal("raw issue text leaked into limiter_keys")
		}
		input.LimiterKeys = []string{key}
		input.Policy = MustPolicy("youtrack.issue.<sub>", 2, 4)
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatal("canonical issue key was rejected")
		}
		if strings.Contains(string(publisher.Messages()[0].data), "ITI-42") {
			t.Fatal("original issue text leaked into signal")
		}
	})

	t.Run("Concurrency expected start is never in the past", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		input := testWaitingInput(clock, "slot-past")
		input.Reason = ReasonConcurrency
		input.LimiterKeys = []string{"youtrack.write"}
		input.Policy = MustPolicy("youtrack.write", 2, 4)
		input.SlotWait = 3 * time.Second
		input.ExpectedStart = clock.Now().Add(-time.Minute)
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatal("eligible local-slot wait was not published")
		}
		var frame WaitingFrame
		if err := json.Unmarshal(publisher.Messages()[0].data, &frame); err != nil {
			t.Fatal(err)
		}
		if frame.WaitMS != 0 || frame.ExpectedStart != frame.At {
			t.Fatalf("past concurrency expected_start = %+v", frame)
		}
	})

	t.Run("Caller frame is closed and cannot carry payload", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		input := testWaitingInput(clock, "caller-payload")
		input.Caller = json.RawMessage(`{"type":"ticket","pid":"p1","slot":"1","gen":1,"depth":1,"comment":"secret-comment-text"}`)
		input.Reason = ReasonLocalLimit
		input.LimiterKeys = []string{"youtrack.write"}
		input.Policy = MustPolicy("youtrack.write", 2, 4)
		input.ExpectedStart = clock.Now().Add(9 * time.Second)
		if l.EmitWaiting(context.Background(), input) {
			t.Fatal("waiting published a caller object outside EFC-2")
		}
		if len(publisher.Messages()) != 0 || !effects.absent("defer.caller-payload") {
			t.Fatal("invalid caller changed publication or signal state")
		}
		input.CommandID = "numeric-slot"
		input.Caller = json.RawMessage(`{"type":"ticket","pid":"p1","slot":1,"gen":1,"depth":1}`)
		if l.EmitWaiting(context.Background(), input) {
			t.Fatal("waiting accepted a non-string caller slot")
		}
	})

	t.Run("Four KiB bound and no done record", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		input := testWaitingInput(clock, "large")
		input.Corr = strings.Repeat("x", 5000)
		input.Reason = ReasonLocalLimit
		input.LimiterKeys = []string{"youtrack.write"}
		input.Policy = MustPolicy("youtrack.write", 2, 4)
		input.ExpectedStart = clock.Now().Add(9 * time.Second)
		if l.EmitWaiting(context.Background(), input) || len(publisher.Messages()) != 0 {
			t.Fatal("oversized signal was published")
		}
		if !effects.absent("done.large") {
			t.Fatal("waiting created a done result")
		}
	})

	t.Run("Exact 4096 byte boundary", func(t *testing.T) {
		clock := newFakeClock()
		effects := newMemoryStore(clock.Now)
		l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), effects, clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
		maxPublished := 0
		for size := 3300; size <= 3700; size++ {
			input := testWaitingInput(clock, "size-"+strconv.Itoa(size))
			input.Corr = strings.Repeat("x", size)
			input.Reason = ReasonLocalLimit
			input.LimiterKeys = []string{"youtrack.write"}
			input.Policy = MustPolicy("youtrack.write", 2, 4)
			input.ExpectedStart = clock.Now().Add(9 * time.Second)
			if l.EmitWaiting(context.Background(), input) {
				messages := publisher.Messages()
				maxPublished = len(messages[len(messages)-1].data)
			}
		}
		if maxPublished != 4096 {
			t.Fatalf("largest published frame = %d bytes, want exact 4096-byte boundary", maxPublished)
		}
	})
}
