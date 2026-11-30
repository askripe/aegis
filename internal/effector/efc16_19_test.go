package effector

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func processManifest(class OperationClass) Manifest {
	op := testOperationManifest(class)
	op.Limits.AttemptTimeout = time.Second
	return Manifest{V: 1, Target: "youtrack", Version: "2.1.0", Instance: "yt-1", StartedAt: testNow,
		ReplicasMax: 3, Identity: nil, Gates: map[string]string{}, Ops: map[string]OperationManifest{"comment": op}}
}

func TestEFC_18_EffectorOwnedEventualOutcome(t *testing.T) {
	t.Run("Caller forgets the write", func(t *testing.T) {
		var mu sync.Mutex
		external := make(map[string]bool)
		var sends atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
				call := sends.Add(1)
				if call == 1 {
					return AttemptResult{Failure: Failure(ClassTimeout, CodeTimeout)}
				}
				mu.Lock()
				external[request.Identity.Marker] = true
				mu.Unlock()
				if !request.Repeat || request.Identity.Marker != "v2:cmd:test" {
					t.Errorf("repeat did not retain marker: %#v", request)
				}
				return AttemptResult{Output: map[string]any{"outcome": "ok"}}
			},
			ReconcileFunc: func(_ context.Context, request Request) ReconcileResult {
				mu.Lock()
				found := external[request.Identity.Marker]
				mu.Unlock()
				if found {
					return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok", "reused": true}}
				}
				return ReconcileResult{ReliableMiss: true}
			},
		})
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		if len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatal("lost first answer produced an early final result")
		}
		h.setNow(testNow.Add(31 * time.Second))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 2)); err != nil {
			t.Fatal(err)
		}
		if sends.Load() != 2 || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("sends=%d results=%d", sends.Load(), len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
		h.setNow(testNow.Add(62 * time.Second))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 3)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		assertNoUncertain(t, result)
		if sends.Load() != 2 || len(h.pub.bySubject("aegis.cmd.youtrack.comment")) != 0 {
			t.Fatalf("caller repeated command or effector sends=%d", sends.Load())
		}
	})

	t.Run("No uncertain result", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			return ReconcileResult{ReliableMiss: true}
		}})
		putSentForTest(t, h, 4, testNow.Add(-time.Minute))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 8)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassPermanent, CodeWriteNotConfirmed)
		assertNoUncertain(t, result)
	})

	t.Run("Definite rejection remains final without uncertain", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: &Error{Class: ClassPermanent, Code: CodeHTTP4xx, Message: CodeHTTP4xx, Definite: true}}
		}})
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassPermanent, CodeHTTP4xx)
		assertNoUncertain(t, result)
		if _, _, found, _ := getSent(context.Background(), h.store, h.cmd.CmdID); found {
			t.Fatal("definitely rejected marker was not removed")
		}
	})

	t.Run("Idempotent write owns its lost-answer outcome", func(t *testing.T) {
		var sends, reconciles atomic.Int32
		h := newHarness(t, WriteIdempotent, OperationFuncs{
			ExecuteFunc: func(context.Context, Request) AttemptResult {
				sends.Add(1)
				return AttemptResult{Failure: Failure(ClassTimeout, CodeTimeout)}
			},
			ReconcileFunc: func(context.Context, Request) ReconcileResult {
				reconciles.Add(1)
				return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok", "reused": true}}
			},
		})
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		if len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatal("lost idempotent response produced an early final result")
		}
		h.setNow(testNow.Add(31 * time.Second))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 2)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		assertNoUncertain(t, result)
		if result.Output["reused"] != true || sends.Load() != 1 || reconciles.Load() != 1 {
			t.Fatalf("output=%#v sends=%d reconciles=%d", result.Output, sends.Load(), reconciles.Load())
		}
	})
}

func recheckDelivery(t *testing.T, cmdID string, delivered uint64) *memoryDelivery {
	t.Helper()
	// F-305: the frame is the EFC-19 wire shape the reconcile repair publishes
	// (internal/modules/reconcile.TestEFC19ReconcileRecheckReachesTheEffector).
	encoded, err := json.Marshal(map[string]any{"v": 1, "kind": "recheck", "target": "youtrack", "cmd_id": cmdID,
		"by": "reconcile-force", "at": testNow.UTC().Format("2006-01-02T15:04:05.000Z")})
	if err != nil {
		t.Fatal(err)
	}
	return &memoryDelivery{data: encoded, seq: delivered, delivered: delivered}
}

func TestEFC_19_RecheckRequest(t *testing.T) {
	t.Run("Recheck of a stuck comment write", func(t *testing.T) {
		var writes, lists atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(context.Context, Request) AttemptResult { writes.Add(1); return AttemptResult{} },
			ReconcileFunc: func(_ context.Context, request Request) ReconcileResult {
				lists.Add(1)
				if request.Identity.Marker != "v2:cmd:test" {
					t.Errorf("identity=%#v", request.Identity)
				}
				return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok", "comment_id": "c7"}}
			},
		})
		putSentForTest(t, h, 1, testNow.Add(-time.Minute))
		rechecker := Rechecker{Target: "youtrack", Effects: h.store, Ops: map[string]*Processor{"comment": h.proc}}
		delivery := recheckDelivery(t, h.cmd.CmdID, 1)
		if err := rechecker.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		if result.Output["comment_id"] != "c7" || writes.Load() != 0 || lists.Load() != 1 {
			t.Fatalf("output=%#v writes=%d lists=%d", result.Output, writes.Load(), lists.Load())
		}
		if _, _, _, found, _ := getDone(context.Background(), h.store, h.cmd.CmdID); !found {
			t.Fatal("recheck did not create done before publishing")
		}
		ack, term, _, _ := delivery.state()
		if ack != 1 || term != 0 {
			t.Fatalf("ack=%d term=%d", ack, term)
		}
	})

	t.Run("Recheck of a finished or unknown command", func(t *testing.T) {
		var upstream atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc:   func(context.Context, Request) AttemptResult { upstream.Add(1); return AttemptResult{} },
			ReconcileFunc: func(context.Context, Request) ReconcileResult { upstream.Add(1); return ReconcileResult{} },
		})
		finishedID := "c8"
		finished := Result{V: 1, Kind: "result", CmdID: finishedID, EffectKey: h.cmd.EffectKey, Corr: h.cmd.Corr,
			Target: h.cmd.Target, Op: h.cmd.Op, Caller: h.cmd.Caller, Status: StatusOK,
			Output: map[string]any{"outcome": "ok"}, Attempts: 1, FinishedAt: testNow}
		putDoneForTest(t, h, finished)
		rechecker := Rechecker{Target: "youtrack", Effects: h.store, Ops: map[string]*Processor{"comment": h.proc}}
		for _, cmdID := range []string{finishedID, "c9"} {
			delivery := recheckDelivery(t, cmdID, 1)
			if err := rechecker.Handle(context.Background(), delivery); err != nil {
				t.Fatal(err)
			}
			ack, term, naks, _ := delivery.state()
			if ack != 1 || term != 0 || len(naks) != 0 {
				t.Fatalf("cmd=%s ack=%d term=%d naks=%v", cmdID, ack, term, naks)
			}
		}
		if upstream.Load() != 0 || len(h.pub.allCalls()) != 0 {
			t.Fatalf("upstream=%d publications=%d", upstream.Load(), len(h.pub.allCalls()))
		}
	})

	t.Run("Concurrent rechecks never produce a second final result", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
		}})
		putSentForTest(t, h, 1, testNow.Add(-time.Minute))
		rechecker := Rechecker{Target: "youtrack", Effects: h.store, Ops: map[string]*Processor{"comment": h.proc}}
		var wg sync.WaitGroup
		for index := 0; index < 8; index++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := rechecker.Handle(context.Background(), recheckDelivery(t, h.cmd.CmdID, 1)); err != nil {
					t.Errorf("recheck: %v", err)
				}
			}()
		}
		wg.Wait()
		if len(h.pub.bySubject(h.cmd.ReplyTo)) != 1 {
			t.Fatalf("unique final results=%d", len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
	})

	t.Run("Recheck honours the same grace", func(t *testing.T) {
		var lists atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			lists.Add(1)
			return ReconcileResult{}
		}})
		putSentForTest(t, h, 1, testNow.Add(-2*time.Second))
		rechecker := Rechecker{Target: "youtrack", Effects: h.store, Ops: map[string]*Processor{"comment": h.proc}}
		delivery := recheckDelivery(t, h.cmd.CmdID, 1)
		if err := rechecker.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] < 28*time.Second || lists.Load() != 0 || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("naks=%v lists=%d results=%d", naks, lists.Load(), len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
	})

	t.Run("Recheck consumer and message identities", func(t *testing.T) {
		manifest := processManifest(WriteNonIdempotent)
		spec := RecheckConsumerSpec("youtrack", manifest)
		if spec.Name != "eff-youtrack-recheck" || spec.FilterSubject != "aegis.effect.recheck.youtrack" ||
			spec.MaxAckPending != 4 || spec.MaxDeliver != 8 || spec.AckWait != 11*time.Second || len(spec.BackOff) != 0 {
			t.Fatalf("recheck spec=%#v", spec)
		}
	})

	t.Run("Malformed recheck terminates without upstream", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{})
		rechecker := Rechecker{Target: "youtrack", Effects: h.store, Ops: map[string]*Processor{"comment": h.proc}, Log: slog.New(slog.NewJSONHandler(&syncBuffer{}, nil))}
		delivery := &memoryDelivery{data: []byte("bad"), seq: 9, delivered: 1}
		if err := rechecker.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		ack, term, _, _ := delivery.state()
		if ack != 0 || term != 1 || len(h.pub.allCalls()) != 0 {
			t.Fatalf("ack=%d term=%d calls=%d", ack, term, len(h.pub.allCalls()))
		}
	})

	t.Run("Recheck reliable miss repeats the original arguments", func(t *testing.T) {
		var writes, lists, loads atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
				writes.Add(1)
				if !request.Repeat || request.Command.Args["text"] != "comment body" || request.Command.Args["marker"] != "v2:cmd:test" {
					t.Errorf("repeat lost original arguments: %#v", request.Command.Args)
				}
				return AttemptResult{Output: map[string]any{"outcome": "ok"}}
			},
			ReconcileFunc: func(context.Context, Request) ReconcileResult {
				if lists.Add(1) == 1 {
					return ReconcileResult{ReliableMiss: true}
				}
				return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok", "reused": true}}
			},
		})
		h.cmd.Args = map[string]any{"marker": "v2:cmd:test", "text": "comment body"}
		putSentForTest(t, h, 1, testNow.Add(-time.Minute))
		rechecker := Rechecker{Target: "youtrack", Effects: h.store, Ops: map[string]*Processor{"comment": h.proc},
			Commands: CommandLoaderFunc(func(_ context.Context, sequence uint64) ([]byte, error) {
				loads.Add(1)
				if sequence != 17 {
					t.Errorf("command sequence=%d, want 17", sequence)
				}
				return EncodeCommand(h.cmd)
			})}
		first := recheckDelivery(t, h.cmd.CmdID, 1)
		if err := rechecker.Handle(context.Background(), first); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := first.state()
		if writes.Load() != 1 || loads.Load() != 1 || len(naks) != 1 || naks[0] != 30*time.Second || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("writes=%d loads=%d naks=%v results=%d", writes.Load(), loads.Load(), naks, len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
		stored, err := h.store.Get(context.Background(), sentKey(h.cmd.CmdID))
		if err != nil || strings.Contains(string(stored.Value), "comment body") {
			t.Fatalf("sent marker contains request text or is missing: %s err=%v", stored.Value, err)
		}
		h.setNow(testNow.Add(31 * time.Second))
		second := recheckDelivery(t, h.cmd.CmdID, 2)
		if err := rechecker.Handle(context.Background(), second); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		if result.Output["reused"] != true || writes.Load() != 1 || loads.Load() != 1 {
			t.Fatalf("output=%#v writes=%d loads=%d", result.Output, writes.Load(), loads.Load())
		}
	})

	t.Run("Recheck without original command cannot issue an empty repeat", func(t *testing.T) {
		var writes atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(context.Context, Request) AttemptResult {
				writes.Add(1)
				return AttemptResult{Output: map[string]any{"outcome": "ok"}}
			},
			ReconcileFunc: func(context.Context, Request) ReconcileResult { return ReconcileResult{ReliableMiss: true} },
		})
		putSentForTest(t, h, 1, testNow.Add(-time.Minute))
		rechecker := Rechecker{Target: "youtrack", Effects: h.store, Ops: map[string]*Processor{"comment": h.proc}}
		delivery := recheckDelivery(t, h.cmd.CmdID, 1)
		if err := rechecker.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		marker, _, _, _ := getSent(context.Background(), h.store, h.cmd.CmdID)
		if writes.Load() != 0 || marker.SendSeq != 1 || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("writes=%d send_seq=%d results=%d", writes.Load(), marker.SendSeq, len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 {
			t.Fatalf("missing loader settlement naks=%v", naks)
		}
	})

	t.Run("Recheck attempt has timeout and heartbeat", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(ctx context.Context, request Request) ReconcileResult {
			<-ctx.Done()
			return ReconcileResult{Failure: Failure(ClassTimeout, CodeTimeout)}
		}})
		h.proc.manifest.Limits.AttemptTimeout = 25 * time.Millisecond
		h.proc.ackWait = 45 * time.Millisecond
		putSentForTest(t, h, 1, testNow.Add(-time.Minute))
		rechecker := Rechecker{Target: "youtrack", Effects: h.store, Ops: map[string]*Processor{"comment": h.proc}}
		delivery := recheckDelivery(t, h.cmd.CmdID, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		started := time.Now()
		if err := rechecker.Handle(ctx, delivery); err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(started)
		ack, term, naks, progress := delivery.state()
		if elapsed >= 70*time.Millisecond || progress == 0 || ack != 0 || term != 0 || len(naks) != 1 {
			t.Fatalf("elapsed=%s progress=%d ack=%d term=%d naks=%v", elapsed, progress, ack, term, naks)
		}
	})
}

func TestEFC_19_ErrorPathsAreSettled(t *testing.T) {
	t.Run("Store failure negatively acknowledges recheck", func(t *testing.T) {
		effects := newMemoryStore()
		effects.hook = func(op, key string) error {
			if op == "get" {
				return errors.New("loopback store outage")
			}
			return nil
		}
		rechecker := Rechecker{Target: "youtrack", Effects: effects}
		delivery := recheckDelivery(t, "c10", 1)
		if err := rechecker.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		ack, term, naks, _ := delivery.state()
		if ack != 0 || term != 0 || len(naks) != 1 {
			t.Fatalf("ack=%d term=%d naks=%v", ack, term, naks)
		}
	})
}
