package effector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type deadlineCheckingPublisher struct {
	*memoryPublisher
	unbounded atomic.Int32
}

func (p *deadlineCheckingPublisher) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	if _, bounded := ctx.Deadline(); !bounded {
		p.unbounded.Add(1)
	}
	return p.memoryPublisher.Publish(ctx, subject, msgID, data)
}

func testCommandWithID(id string) Command {
	cmd := testCommand()
	cmd.CmdID = id
	return cmd
}

func TestEFC_2_CommandEnvelope(t *testing.T) {
	t.Run("Oversized arguments", func(t *testing.T) {
		cmd := testCommand()
		cmd.Args = map[string]any{"text": strings.Repeat("x", MaxArgsBytes)}
		if _, err := EncodeCommand(cmd); err == nil {
			t.Fatal("oversized args encoded")
		}
		// The transition error with no command publication is asserted on the
		// effect runtime by internal/effectors/dryrun.TestWFC2_RuntimeOversizedArguments.
	})

	t.Run("Caller lowers the waiting threshold", func(t *testing.T) {
		cmd := testCommand()
		cmd.Opts = &CommandOptions{WaitSignalAfterMS: 500}
		encoded, err := EncodeCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := DecodeCommand(encoded)
		if err != nil || decoded.Opts == nil || decoded.Opts.WaitSignalAfterMS != 500 {
			t.Fatalf("opts %#v err=%v", decoded.Opts, err)
		}
		// The effector's threshold for the decoded command is the caller's
		// 500 ms (WaitSignalAfter is the threshold the production Grafana
		// composition hands to its limiter). The published waiting signal of
		// a youtrack.comment held 1.5 s at 500 ms is asserted on the production
		// composition by cmd/aegis.TestRLM_8_WaitingSignalsOfTheProductionCompositions
		// ("Held YouTrack comment").
		if got := WaitSignalAfter(decoded, testOperationManifest(WriteNonIdempotent)); got != 500*time.Millisecond {
			t.Fatalf("wait_signal_after = %s, want 500ms", got)
		}
	})

	t.Run("Default threshold", func(t *testing.T) {
		encoded, err := EncodeCommand(testCommand())
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := DecodeCommand(encoded)
		if err != nil || decoded.Opts != nil {
			t.Fatalf("opts %#v err=%v", decoded.Opts, err)
		}
		// No opts and no manifest limits.rate threshold: the 2 s default. No
		// signal after an 800 ms hold is asserted on the production composition
		// by cmd/aegis.TestRLM_8_WaitingSignalsOfTheProductionCompositions
		// ("Short hold publishes no signal").
		if got := WaitSignalAfter(decoded, testOperationManifest(Read)); got != 2*time.Second {
			t.Fatalf("default wait_signal_after = %s, want 2s", got)
		}
	})

	// "opts does not change the command id" is asserted on the commands the
	// effect runtime publishes by internal/effectors/dryrun.TestWFC2_RuntimeCommandIdentityIgnoresOpts.

	t.Run("Closed opts and timestamp boundaries", func(t *testing.T) {
		cmd := testCommand()
		encoded, _ := EncodeCommand(cmd)
		var object map[string]any
		if err := json.Unmarshal(encoded, &object); err != nil {
			t.Fatal(err)
		}
		for _, opts := range []map[string]any{{"wait_signal_after_ms": -1}, {"wait_signal_after_ms": 60001}, {"wait_signal_after_ms": 1, "extra": true}} {
			object["opts"] = opts
			data, _ := json.Marshal(object)
			_, err := DecodeCommand(data)
			var codecErr *CodecError
			if !errors.As(err, &codecErr) || codecErr.Code != CodeArgsSchema {
				t.Fatalf("opts %#v err=%v", opts, err)
			}
		}
		object["opts"] = map[string]any{"wait_signal_after_ms": 60000}
		data, _ := json.Marshal(object)
		if _, err := DecodeCommand(data); err != nil {
			t.Fatalf("maximum threshold rejected: %v", err)
		}
		delete(object, "opts")
		object["issued_at"] = "2026-11-24T10:00:00Z"
		data, _ = json.Marshal(object)
		if _, err := DecodeCommand(data); err == nil {
			t.Fatal("timestamp without milliseconds accepted")
		}
	})

	t.Run("Duplicate and oversized frames rejected", func(t *testing.T) {
		encoded, _ := EncodeCommand(testCommand())
		var object map[string]any
		_ = json.Unmarshal(encoded, &object)
		object["args"] = map[string]any{"text": strings.Repeat("x", MaxCommandBytes)}
		oversized, _ := json.Marshal(object)
		if _, err := DecodeCommand(oversized); err == nil {
			t.Fatal("oversized command accepted")
		}
		duplicate := append([]byte(nil), encoded[:len(encoded)-1]...)
		duplicate = append(duplicate, []byte(`,"cmd_id":"another"}`)...)
		if _, err := DecodeCommand(duplicate); err == nil {
			t.Fatal("duplicate cmd_id accepted")
		}
	})
}

func TestEFC_3_ResultEnvelope(t *testing.T) {
	t.Run("Failed result", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: &Error{Class: ClassPermanent, Code: CodeHTTP4xx, Message: CodeHTTP4xx, Definite: true}}
		}})
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassPermanent, CodeHTTP4xx)
		if result.Output != nil || result.Error == nil {
			t.Fatalf("result %#v", result)
		}
		ack, term, naks, _ := delivery.state()
		if ack != 0 || term != 1 || len(naks) != 0 {
			t.Fatalf("settlement ack=%d term=%d naks=%v", ack, term, naks)
		}
	})

	t.Run("Query without series", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Output: map[string]any{"outcome": "empty", "series": []any{}}}
		}})
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		if result.Output["outcome"] != "empty" {
			t.Fatalf("output %#v", result.Output)
		}
	})

	t.Run("Result publication identity and exact fields", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Output: map[string]any{"outcome": "ok"}}
		}})
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		messages := h.pub.bySubject(h.cmd.ReplyTo)
		if len(messages) != 1 || messages[0].id != "res:"+h.cmd.CmdID {
			t.Fatalf("messages %#v", messages)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(messages[0].data, &fields); err != nil {
			t.Fatal(err)
		}
		if len(fields) != len(resultFields) {
			t.Fatalf("result fields %v", fields)
		}
		for _, name := range resultFields {
			if _, present := fields[name]; !present {
				t.Errorf("missing result field %s", name)
			}
		}
	})

	t.Run("Oversized result becomes limit", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Output: map[string]any{"outcome": "ok", "text": strings.Repeat("x", MaxResultBytes)}}
		}})
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassLimit, CodeTooLarge)
		if len(h.pub.bySubject("aegis.dlq.youtrack.comment")) != 0 {
			t.Fatal("limit result was unexpectedly dead-lettered")
		}
	})

	t.Run("Unencodable output settles without repeating execution", func(t *testing.T) {
		var calls atomic.Int32
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			calls.Add(1)
			return AttemptResult{Output: map[string]any{"outcome": "ok", "invalid": func() {}}}
		}})
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassPermanent, CodeOperationFailed)
		if calls.Load() != 1 {
			t.Fatalf("external calls=%d, want 1", calls.Load())
		}
		_, term, naks, _ := delivery.state()
		if term != 1 || len(naks) != 0 {
			t.Fatalf("settlement term=%d naks=%v", term, naks)
		}
		if _, _, _, found, err := getDone(context.Background(), h.store, h.cmd.CmdID); err != nil || !found {
			t.Fatalf("done found=%v err=%v", found, err)
		}
	})
}

func TestEFC_4_ErrorClassesAndCodes(t *testing.T) {
	// These subtests assert how the processor settles a failure of a given
	// class and code. The HTTP status taxonomy itself (400, 401, 403, 429
	// with Retry-After, 3xx, 5xx) is the binary's primitive.ClassifyHTTP,
	// asserted by TestEFC_4_ProductionHTTPClassification (efc04_http_test.go),
	// and the settlement of real upstream answers through the production
	// YouTrack processor by internal/effectors/youtrack.TestEFC_4_ProductionErrorSettlement.
	// The upstream 401 refresh itself is primitive.HTTPClient's in-call token
	// reread, asserted by internal/effectors/primitive.TestPRIM_22 (EFC-4 row).
	t.Run("Unauthorized is not retried", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: &Error{Class: ClassUnauthorized, Code: CodeHTTP401, Message: CodeHTTP401, Definite: true}}
		}})
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassUnauthorized, CodeHTTP401)
		_, term, naks, _ := delivery.state()
		if term != 1 || len(naks) != 0 {
			t.Fatalf("term=%d naks=%v", term, naks)
		}
	})

	t.Run("Rate limited", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: &Error{Class: ClassTransient, Code: CodeRateLimited, Message: CodeRateLimited, RetryAfter: 7 * time.Second, Definite: true, Defer: true}}
		}})
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		ack, term, naks, _ := delivery.state()
		if ack != 0 || term != 0 || len(naks) != 1 || naks[0] != 7*time.Second {
			t.Fatalf("ack=%d term=%d naks=%v", ack, term, naks)
		}
		if len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatal("rate-limited attempt published a result")
		}
		record, _, found, err := getDefer(context.Background(), h.store, h.cmd.CmdID)
		if err != nil || !found || record.Count != 1 {
			t.Fatalf("defer record %#v found=%v err=%v", record, found, err)
		}
		if attempt, err := AttemptNumber(2, record); err != nil || attempt != 1 {
			t.Fatalf("next attempt=%d err=%v", attempt, err)
		}
	})

	t.Run("Precondition is terminal", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassPrecondition, "renderer_unavailable")}
		}})
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassPrecondition, "renderer_unavailable")
		_, term, naks, _ := delivery.state()
		if term != 1 || len(naks) != 0 {
			t.Fatalf("term=%d naks=%v", term, naks)
		}
	})

	t.Run("Permanent reconciliation failure is not retried", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			return ReconcileResult{Failure: Failure(ClassPermanent, CodeOperationFailed)}
		}})
		putSentForTest(t, h, 1, testNow.Add(-time.Minute))
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassPermanent, CodeOperationFailed)
		_, term, naks, _ := delivery.state()
		if term != 1 || len(naks) != 0 {
			t.Fatalf("term=%d naks=%v", term, naks)
		}
	})
}

func TestEFC_5_EffectorConsumer(t *testing.T) {
	t.Run("Two instances one consumer", func(t *testing.T) {
		manifest := testOperationManifest(Read)
		manifest.Limits.Concurrency = 2
		manifest.Limits.MaxInFlight = 4
		manifest.Limits.AttemptTimeout = 30 * time.Second
		spec := OperationConsumerSpec("grafana", "render_panel", manifest)
		if spec.Name != "eff-grafana-render_panel" || spec.MaxAckPending != 4 || spec.AckWait != 40*time.Second || len(spec.BackOff) != 0 {
			t.Fatalf("consumer spec %#v", spec)
		}
		if !spec.ExplicitAck || !spec.DeliverNew || spec.Concurrency != 2 {
			t.Fatalf("consumer policy %#v", spec)
		}
	})

	t.Run("Deferrals do not use up attempts", func(t *testing.T) {
		manifest := testOperationManifest(WriteNonIdempotent)
		spec := OperationConsumerSpec("youtrack", "comment", manifest)
		if spec.MaxDeliver != 30 {
			t.Fatalf("MaxDeliver=%d, want 30", spec.MaxDeliver)
		}
		var sends atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			sends.Add(1)
			return AttemptResult{Output: map[string]any{"outcome": "ok"}}
		}})
		record := DeferRecord{V: 1, Count: 3, LockCount: 4, Reservations: []Reservation{}}
		encoded, _ := EncodeDefer(record)
		if _, err := h.store.Create(context.Background(), deferKey(h.cmd.CmdID), encoded); err != nil {
			t.Fatal(err)
		}
		attempt, err := AttemptNumber(12, record)
		if err != nil || attempt != 5 {
			t.Fatalf("attempt=%d err=%v", attempt, err)
		}
		if err := h.proc.Handle(context.Background(), h.delivery(t, 12)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		if sends.Load() != 1 || result.Attempts != 5 {
			t.Fatalf("sends=%d attempts=%d", sends.Load(), result.Attempts)
		}
	})

	t.Run("Delivery bound of a YouTrack comment", func(t *testing.T) {
		// RLM-6 fixes youtrack.comment at max_attempts 5, repeat_max 3,
		// defer_max 3 and lock_max 30; the production spec derivation in
		// OperationConsumerSpec must publish the delivery bound MaxDeliver 50.
		manifest := testOperationManifest(WriteNonIdempotent)
		manifest.Limits.MaxAttempts = 5
		manifest.Limits.RepeatMax = 3
		manifest.Limits.DeferMax = 3
		manifest.Limits.LockMax = 30
		spec := OperationConsumerSpec("youtrack", "comment", manifest)
		if spec.MaxDeliver != 50 {
			t.Fatalf("MaxDeliver=%d, want 50", spec.MaxDeliver)
		}
	})

	t.Run("All execution slots busy", func(t *testing.T) {
		release := make(chan struct{})
		started := make(chan string, 4)
		var active, maximum atomic.Int32
		handler := OperationFuncs{ExecuteFunc: func(ctx context.Context, request Request) AttemptResult {
			current := active.Add(1)
			for {
				old := maximum.Load()
				if current <= old || maximum.CompareAndSwap(old, current) {
					break
				}
			}
			started <- request.Command.CmdID
			select {
			case <-release:
			case <-ctx.Done():
			}
			active.Add(-1)
			return AttemptResult{Output: map[string]any{"outcome": "ok"}}
		}}
		h := newHarness(t, Read, handler)
		h.proc.manifest.Limits.AttemptTimeout = time.Second
		var wg sync.WaitGroup
		deliveries := make([]*memoryDelivery, 3)
		for index := range deliveries {
			cmd := testCommandWithID(fmt.Sprintf("slot-%d", index))
			h.cmd = cmd
			deliveries[index] = h.delivery(t, uint64(index+1))
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = h.proc.Handle(context.Background(), deliveries[index])
			}()
		}
		<-started
		<-started
		if h.proc.FreeSlots() != 0 {
			t.Fatal("slots were not exhausted")
		}
		select {
		case id := <-started:
			t.Fatalf("third execution %s started without a free slot", id)
		case <-time.After(30 * time.Millisecond):
		}
		close(release)
		wg.Wait()
		if maximum.Load() != 2 {
			t.Fatalf("maximum concurrency=%d", maximum.Load())
		}
	})

	t.Run("Attempt timeout heartbeat and cancellation", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(ctx context.Context, request Request) AttemptResult {
			<-ctx.Done()
			return AttemptResult{Failure: Failure(ClassTimeout, CodeTimeout)}
		}})
		h.proc.manifest.Limits.AttemptTimeout = 35 * time.Millisecond
		h.proc.ackWait = 45 * time.Millisecond
		h.proc.effects = contextStore{h.store}
		h.proc.pub = contextPublisher{h.pub}
		h.cmd.Retry.MaxAttempts = 1
		h.proc.manifest.Limits.MaxAttempts = 1
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassTimeout, CodeTimeout)
		_, _, _, progress := delivery.state()
		if progress == 0 {
			t.Fatal("no InProgress heartbeat was sent")
		}
	})

	t.Run("Delivery accounting overflow is rejected", func(t *testing.T) {
		record := DeferRecord{V: 1, Count: int(^uint(0) >> 1), LockCount: int(^uint(0) >> 1), ReconcileCount: int(^uint(0) >> 1)}
		if _, err := AttemptNumber(1, record); err == nil {
			t.Fatal("overflowing counters were accepted")
		}
		encoded, _ := EncodeDefer(DeferRecord{V: 1, Reservations: []Reservation{}})
		var fields map[string]any
		_ = json.Unmarshal(encoded, &fields)
		fields["reservations"] = nil
		encoded, _ = json.Marshal(fields)
		if _, err := DecodeDefer(encoded); err == nil {
			t.Fatal("null reservations were accepted")
		}
	})

	t.Run("Consumer update version boundary", func(t *testing.T) {
		allowed, err := ConsumerUpdateAllowed("2.0.3", "2.1.0")
		if err != nil || allowed {
			t.Fatalf("old instance update allowed=%v err=%v", allowed, err)
		}
		allowed, err = ConsumerUpdateAllowed("2.1.0", "2.1.0")
		if err != nil || !allowed {
			t.Fatalf("equal version update allowed=%v err=%v", allowed, err)
		}
	})

	t.Run("Semantic version prerelease precedence", func(t *testing.T) {
		allowed, err := ConsumerUpdateAllowed("1.0.0-10", "1.0.0-2")
		if err != nil || !allowed {
			t.Fatalf("numeric prerelease precedence allowed=%v err=%v", allowed, err)
		}
		allowed, err = ConsumerUpdateAllowed("1.0.0-alpha", "1.0.0-alpha.1")
		if err != nil || allowed {
			t.Fatalf("shorter prerelease precedence allowed=%v err=%v", allowed, err)
		}
		if _, err := CompareVersions("1.0.0-alpha..1", "1.0.0"); err == nil {
			t.Fatal("malformed semantic version accepted")
		}
	})

	t.Run("Duplicate delivery does not execute concurrently", func(t *testing.T) {
		release := make(chan struct{})
		started := make(chan struct{})
		firstDone := make(chan error, 1)
		var calls atomic.Int32
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			if calls.Add(1) == 1 {
				close(started)
				<-release
			}
			return AttemptResult{Output: map[string]any{"outcome": "ok"}}
		}})
		go func() { firstDone <- h.proc.Handle(context.Background(), h.delivery(t, 1)) }()
		<-started
		second := h.delivery(t, 2)
		secondErr := h.proc.Handle(context.Background(), second)
		ack, term, naks, _ := second.state()
		if secondErr != nil || calls.Load() != 1 || ack != 0 || term != 0 || len(naks) != 1 || naks[0] < h.proc.manifest.Limits.AttemptTimeout {
			close(release)
			<-firstDone
			t.Fatalf("err=%v calls=%d ack=%d term=%d naks=%v", secondErr, calls.Load(), ack, term, naks)
		}
		close(release)
		if err := <-firstDone; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("Result publication retains a bounded context", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Output: map[string]any{"outcome": "ok"}}
		}})
		publisher := &deadlineCheckingPublisher{memoryPublisher: h.pub}
		h.proc.pub = publisher
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		if publisher.unbounded.Load() != 0 {
			t.Fatalf("unbounded publications=%d", publisher.unbounded.Load())
		}
	})
}
