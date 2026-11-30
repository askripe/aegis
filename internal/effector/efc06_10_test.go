package effector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

func putSentForTest(t *testing.T, h *testHarness, sendSeq int, sentAt time.Time) store.Entry {
	t.Helper()
	marker := NewSentMarker(h.cmd, identityFromArgs(h.cmd), sentAt)
	marker.CommandSeq = 17
	marker.SendSeq = sendSeq
	encoded, err := EncodeSent(marker)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Create(context.Background(), sentKey(h.cmd.CmdID), encoded); err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	stored := h.store.entries[sentKey(h.cmd.CmdID)]
	stored.created = sentAt
	h.store.entries[sentKey(h.cmd.CmdID)] = stored
	h.store.mu.Unlock()
	entry, err := h.store.Get(context.Background(), sentKey(h.cmd.CmdID))
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func putDoneForTest(t *testing.T, h *testHarness, result Result) {
	t.Helper()
	encoded, err := EncodeResult(result)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Create(context.Background(), doneKey(h.cmd.CmdID), encoded); err != nil {
		t.Fatal(err)
	}
}

func TestEFC_6_EffectDoneAndPreWriteMarker(t *testing.T) {
	t.Run("Bridge decided first", func(t *testing.T) {
		var h *testHarness
		h = newHarness(t, WriteNonIdempotent, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			bridge := h.proc.failureResult(h.cmd, StatusExhausted, Failure(ClassExhausted, CodeDeliveryExhausted), 5)
			if _, _, _, err := recordDone(context.Background(), h.store, bridge); err != nil {
				t.Errorf("record bridge done: %v", err)
			}
			return AttemptResult{Output: map[string]any{"outcome": "ok", "late": true}}
		}})
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusExhausted, ClassExhausted, CodeDeliveryExhausted)
		if result.Output != nil {
			t.Fatalf("late result replaced bridge result: %#v", result)
		}
		_, term, _, _ := delivery.state()
		if term != 1 {
			t.Fatal("stored exhausted result was not terminated")
		}
	})

	t.Run("Redelivery after a sent write", func(t *testing.T) {
		var repeats, reconciles atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
				if !request.Repeat || request.Sent.SendSeq != 2 || request.Identity.Marker != "v2:cmd:test" {
					t.Errorf("repeat request %#v", request)
				}
				repeats.Add(1)
				return AttemptResult{Output: map[string]any{"outcome": "ok"}}
			},
			ReconcileFunc: func(context.Context, Request) ReconcileResult {
				reconciles.Add(1)
				return ReconcileResult{ReliableMiss: true}
			},
		})
		putSentForTest(t, h, 1, testNow.Add(-31*time.Second))
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if repeats.Load() != 1 || reconciles.Load() != 1 {
			t.Fatalf("repeats=%d reconciles=%d", repeats.Load(), reconciles.Load())
		}
		marker, _, found, err := getSent(context.Background(), h.store, h.cmd.CmdID)
		if err != nil || !found || marker.SendSeq != 2 {
			t.Fatalf("marker %#v found=%v err=%v", marker, found, err)
		}
		ack, term, naks, _ := delivery.state()
		if ack != 0 || term != 0 || len(naks) != 1 || naks[0] != 30*time.Second {
			t.Fatalf("ack=%d term=%d naks=%v", ack, term, naks)
		}
		if len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatal("repeat published a result before reconciliation")
		}
	})

	t.Run("Reconcile grace before listing", func(t *testing.T) {
		var lists, sends atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(context.Context, Request) AttemptResult { sends.Add(1); return AttemptResult{} },
			ReconcileFunc: func(context.Context, Request) ReconcileResult {
				lists.Add(1)
				return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
			},
		})
		putSentForTest(t, h, 1, testNow.Add(-2*time.Second))
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] < 28*time.Second {
			t.Fatalf("naks=%v", naks)
		}
		if lists.Load() != 0 || sends.Load() != 0 || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("lists=%d sends=%d results=%d", lists.Load(), sends.Load(), len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
		record, _, _, _ := getDefer(context.Background(), h.store, h.cmd.CmdID)
		if record.ReconcileCount != 1 {
			t.Fatalf("reconcile_count=%d", record.ReconcileCount)
		}
	})

	t.Run("Grace honoured on the last attempt", func(t *testing.T) {
		var lists, sends atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(context.Context, Request) AttemptResult { sends.Add(1); return AttemptResult{} },
			ReconcileFunc: func(context.Context, Request) ReconcileResult {
				lists.Add(1)
				return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok", "reused": true}}
			},
		})
		putSentForTest(t, h, 1, testNow.Add(-time.Second))
		sixth := h.delivery(t, 6)
		if err := h.proc.Handle(context.Background(), sixth); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := sixth.state()
		if len(naks) != 1 || naks[0] < 29*time.Second || lists.Load() != 0 || sends.Load() != 0 {
			t.Fatalf("naks=%v lists=%d sends=%d", naks, lists.Load(), sends.Load())
		}
		h.setNow(testNow.Add(30 * time.Second))
		seventh := h.delivery(t, 7)
		if err := h.proc.Handle(context.Background(), seventh); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		if lists.Load() != 1 || sends.Load() != 0 {
			t.Fatalf("lists=%d sends=%d", lists.Load(), sends.Load())
		}
	})

	t.Run("Rate-limited write removes its marker", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
			if request.Sent == nil || request.Sent.SendSeq != 1 {
				t.Fatalf("first send request %#v", request)
			}
			return AttemptResult{Failure: &Error{Class: ClassTransient, Code: CodeRateLimited, Message: CodeRateLimited, RetryAfter: 7 * time.Second, Definite: true, Defer: true}}
		}})
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if _, _, found, err := getSent(context.Background(), h.store, h.cmd.CmdID); err != nil || found {
			t.Fatalf("sent marker remains found=%v err=%v", found, err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] != 7*time.Second || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("naks=%v results=%d", naks, len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
		record, _, _, _ := getDefer(context.Background(), h.store, h.cmd.CmdID)
		if record.Count != 1 {
			t.Fatalf("limiter deferral count=%d", record.Count)
		}
	})

	t.Run("Failed marker deletion enters sent flow", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: &Error{Class: ClassPermanent, Code: CodeHTTP4xx, Message: CodeHTTP4xx, Definite: true}}
		}})
		h.store.hook = func(op, key string) error {
			if op == "delete" && key == sentKey(h.cmd.CmdID) {
				return store.ErrRevision
			}
			return nil
		}
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if _, _, found, _ := getSent(context.Background(), h.store, h.cmd.CmdID); !found {
			t.Fatal("marker disappeared after failed CAS deletion")
		}
		_, term, naks, _ := delivery.state()
		if term != 0 || len(naks) != 1 || naks[0] != 30*time.Second || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("term=%d naks=%v results=%d", term, naks, len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
	})

	t.Run("Done create race has one authoritative result", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
			return AttemptResult{Output: map[string]any{"outcome": "ok", "worker": request.Command.Caller.Gen}}
		}})
		const workers = 12
		var wg sync.WaitGroup
		for index := 0; index < workers; index++ {
			cmd := h.cmd
			cmd.Caller.Gen = index + 1
			encoded, _ := EncodeCommand(cmd)
			delivery := &memoryDelivery{data: encoded, seq: uint64(index + 1), delivered: 1}
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := h.proc.Handle(context.Background(), delivery); err != nil {
					t.Errorf("Handle: %v", err)
				}
			}()
		}
		wg.Wait()
		messages := h.pub.bySubject(h.cmd.ReplyTo)
		if len(messages) != 1 {
			t.Fatalf("unique results=%d", len(messages))
		}
		for _, call := range h.pub.allCalls() {
			if call.subject == h.cmd.ReplyTo && !bytes.Equal(call.data, messages[0].data) {
				t.Fatal("a create loser published its own result")
			}
		}
	})

	t.Run("Repeat marker CAS race", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{})
		entry := putSentForTest(t, h, 1, testNow.Add(-time.Minute))
		marker, _, _, _ := getSent(context.Background(), h.store, h.cmd.CmdID)
		_, _, err := updateSentRepeat(context.Background(), h.store, marker, entry.Revision, testNow)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := updateSentRepeat(context.Background(), h.store, marker, entry.Revision, testNow); !errors.Is(err, store.ErrRevision) {
			t.Fatalf("stale repeat update err=%v", err)
		}
		stored, _, _, _ := getSent(context.Background(), h.store, h.cmd.CmdID)
		if stored.SendSeq != 2 {
			t.Fatalf("send_seq=%d", stored.SendSeq)
		}
	})

	t.Run("Idempotent write also reserves its sent marker", func(t *testing.T) {
		h := newHarness(t, WriteIdempotent, OperationFuncs{ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
			if request.Sent == nil || request.Sent.SendSeq != 1 {
				t.Errorf("first idempotent send has no marker: %#v", request.Sent)
			}
			return AttemptResult{Failure: Failure(ClassTimeout, CodeTimeout)}
		}})
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if _, _, found, err := getSent(context.Background(), h.store, h.cmd.CmdID); err != nil || !found {
			t.Fatalf("idempotent sent marker found=%v err=%v", found, err)
		}
		_, term, naks, _ := delivery.state()
		if term != 0 || len(naks) != 1 || naks[0] != 30*time.Second || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("term=%d naks=%v results=%d", term, naks, len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
	})

	t.Run("Repeat CAS conflict waits a fresh grace", func(t *testing.T) {
		var sends atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(context.Context, Request) AttemptResult {
				sends.Add(1)
				return AttemptResult{Output: map[string]any{"outcome": "ok"}}
			},
			ReconcileFunc: func(context.Context, Request) ReconcileResult { return ReconcileResult{ReliableMiss: true} },
		})
		putSentForTest(t, h, 1, testNow.Add(-time.Minute))
		h.store.hook = func(op, key string) error {
			if op == "update" && key == sentKey(h.cmd.CmdID) {
				return store.ErrRevision
			}
			return nil
		}
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] != 30*time.Second || sends.Load() != 0 {
			t.Fatalf("naks=%v sends=%d, want a fresh 30s grace and no repeat", naks, sends.Load())
		}
	})

	t.Run("429 on a repeat restores send sequence", func(t *testing.T) {
		var repeats atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
				if !request.Repeat {
					t.Errorf("non-repeat send reached upstream: %#v", request)
				}
				repeats.Add(1)
				return AttemptResult{Failure: &Error{Class: ClassTransient, Code: CodeRateLimited, Message: CodeRateLimited, RetryAfter: 5 * time.Second, Definite: true, Defer: true}}
			},
			ReconcileFunc: func(context.Context, Request) ReconcileResult { return ReconcileResult{ReliableMiss: true} },
		})
		putSentForTest(t, h, 1, testNow.Add(-31*time.Second))
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if repeats.Load() != 1 {
			t.Fatalf("repeat sends=%d", repeats.Load())
		}
		// The rate-limited repeat rolls the marker back to its prior send_seq,
		// so the retry after the rate limit does not consume the repeat budget.
		marker, _, found, err := getSent(context.Background(), h.store, h.cmd.CmdID)
		if err != nil || !found || marker.SendSeq != 1 {
			t.Fatalf("restored marker %#v found=%v err=%v", marker, found, err)
		}
		record, _, _, err := getDefer(context.Background(), h.store, h.cmd.CmdID)
		if err != nil || record.Count != 1 {
			t.Fatalf("defer record %#v err=%v", record, err)
		}
		ack, term, naks, _ := delivery.state()
		if ack != 0 || term != 0 || len(naks) != 1 || naks[0] != 5*time.Second {
			t.Fatalf("ack=%d term=%d naks=%v", ack, term, naks)
		}
		if len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatal("rate-limited repeat published a result")
		}
	})

	t.Run("Failed repeat restore waits the latest send time grace", func(t *testing.T) {
		var repeats atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
				if !request.Repeat {
					t.Errorf("non-repeat send reached upstream: %#v", request)
				}
				repeats.Add(1)
				return AttemptResult{Failure: &Error{Class: ClassTransient, Code: CodeRateLimited, Message: CodeRateLimited, RetryAfter: 5 * time.Second, Definite: true, Defer: true}}
			},
			ReconcileFunc: func(context.Context, Request) ReconcileResult { return ReconcileResult{ReliableMiss: true} },
		})
		putSentForTest(t, h, 1, testNow.Add(-31*time.Second))
		updates := 0
		h.store.hook = func(op, key string) error {
			// The repeat CAS succeeds; a competing cleanup or restore then
			// advances the marker, so this sender's own restore conflicts.
			if op == "update" && key == sentKey(h.cmd.CmdID) {
				updates++
				if updates == 2 {
					return store.ErrRevision
				}
			}
			return nil
		}
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if repeats.Load() != 1 {
			t.Fatalf("repeat sends=%d", repeats.Load())
		}
		if _, _, found, err := getSent(context.Background(), h.store, h.cmd.CmdID); err != nil || !found {
			t.Fatalf("conflicting restore removed the marker found=%v err=%v", found, err)
		}
		ack, term, naks, _ := delivery.state()
		if ack != 0 || term != 0 || len(naks) != 1 || naks[0] != 30*time.Second {
			t.Fatalf("ack=%d term=%d naks=%v, want the full grace from the latest send time", ack, term, naks)
		}
		if len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatal("conflicting restore published a result")
		}
	})
}

func TestEFC_7_DuplicateCommand(t *testing.T) {
	t.Run("Command redelivered after completion", func(t *testing.T) {
		var calls atomic.Int32
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			calls.Add(1)
			return AttemptResult{Output: map[string]any{"outcome": "ok", "new": true}}
		}, ReconcileFunc: func(context.Context, Request) ReconcileResult {
			calls.Add(1)
			return ReconcileResult{}
		}})
		stored := Result{V: 1, Kind: "result", CmdID: h.cmd.CmdID, EffectKey: h.cmd.EffectKey,
			Corr: h.cmd.Corr, Target: h.cmd.Target, Op: h.cmd.Op, Caller: h.cmd.Caller,
			Status: StatusOK, Output: map[string]any{"outcome": "ok", "stored": true}, Attempts: 1, FinishedAt: testNow}
		putDoneForTest(t, h, stored)
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		messages := h.pub.bySubject(h.cmd.ReplyTo)
		if len(messages) != 1 || messages[0].id != "res:"+h.cmd.CmdID {
			t.Fatalf("messages %#v", messages)
		}
		result := decodeTestResult(t, messages[0].data)
		if result.Output["stored"] != true || result.Output["new"] != nil || calls.Load() != 0 {
			t.Fatalf("result %#v calls=%d", result, calls.Load())
		}
		ack, term, _, _ := delivery.state()
		if ack != 1 || term != 0 {
			t.Fatalf("ack=%d term=%d", ack, term)
		}
	})
}

func TestEFC_8_RetryWithBackoff(t *testing.T) {
	t.Run("Second transient failure", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassTransient, CodeHTTP5xx)}
		}})
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] != 4*time.Second || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("naks=%v results=%d", naks, len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
	})

	t.Run("Delay beyond the deadline", func(t *testing.T) {
		var calls atomic.Int32
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			calls.Add(1)
			return AttemptResult{Failure: Failure(ClassTransient, CodeHTTP5xx)}
		}})
		h.cmd.NotAfter = testNow.Add(5 * time.Second)
		third := h.delivery(t, 3)
		if err := h.proc.Handle(context.Background(), third); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := third.state()
		if len(naks) != 1 || naks[0] > 5*time.Second || naks[0] != 5*time.Second {
			t.Fatalf("naks=%v", naks)
		}
		h.setNow(testNow.Add(5 * time.Second))
		fourth := h.delivery(t, 4)
		if err := h.proc.Handle(context.Background(), fourth); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusExpired, ClassExpired, CodeExpired)
		if calls.Load() != 1 {
			t.Fatalf("external calls=%d", calls.Load())
		}
	})

	t.Run("Reconcile grace is not cut by the deadline", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			t.Fatal("reconciliation ran before grace")
			return ReconcileResult{}
		}})
		h.proc.manifest.Limits.BackoffMax = 10 * time.Second
		h.cmd.NotAfter = testNow.Add(5 * time.Second)
		putSentForTest(t, h, 1, testNow)
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] < 30*time.Second {
			t.Fatalf("naks=%v", naks)
		}
	})

	t.Run("Backoff exponent is NumDelivered after deferrals", func(t *testing.T) {
		// EFC-8: n is the delivery's NumDelivered. The EFC-5 attempt number
		// (NumDelivered minus the defer.<cmd_id> counters) is used only for the
		// max_attempts comparison: delivery 4 after two limiter deferrals is
		// attempt 2, still below max_attempts 5, and waits backoff × 2^(4−1).
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
			if request.Attempt != 2 {
				t.Errorf("attempt=%d, want the EFC-5 attempt number 2", request.Attempt)
			}
			return AttemptResult{Failure: Failure(ClassTransient, CodeHTTP5xx)}
		}})
		encoded, _ := EncodeDefer(DeferRecord{V: 1, Count: 2, Reservations: []Reservation{}})
		if _, err := h.store.Create(context.Background(), deferKey(h.cmd.CmdID), encoded); err != nil {
			t.Fatal(err)
		}
		delivery := h.delivery(t, 4)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] != 16*time.Second || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("naks=%v results=%d, want one 16 s redelivery and no result", naks, len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
	})

	t.Run("Reconciliation read backoff uses NumDelivered", func(t *testing.T) {
		// A transient reconciliation read on delivery 3 after one reconcile
		// delivery waits backoff × 2^(3−1) = 8 s, not the attempt-number delay.
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			return ReconcileResult{Failure: Failure(ClassTransient, CodeHTTP5xx)}
		}})
		encoded, _ := EncodeDefer(DeferRecord{V: 1, ReconcileCount: 1, Reservations: []Reservation{}})
		if _, err := h.store.Create(context.Background(), deferKey(h.cmd.CmdID), encoded); err != nil {
			t.Fatal(err)
		}
		putSentForTest(t, h, 1, testNow.Add(-time.Minute))
		delivery := h.delivery(t, 3)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] != 8*time.Second || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("naks=%v results=%d, want one 8 s redelivery and no result", naks, len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
	})

	t.Run("Effective minima and fixed-delay cap", func(t *testing.T) {
		cmd := testCommand()
		cmd.Retry = Retry{MaxAttempts: 4, Backoff: time.Second, BackoffMax: 20 * time.Second}
		op := testOperationManifest(Read)
		effective := effectiveRetry(cmd, op)
		if effective.MaxAttempts != 4 || effective.Backoff != time.Second || effective.BackoffMax != 20*time.Second {
			t.Fatalf("effective retry %#v", effective)
		}
		failure := Failure(ClassTransient, CodeHTTP5xx)
		failure.FixedDelay = time.Minute
		delay, retry := RetryDelay(failure, 2, effective, testNow, testNow.Add(time.Hour))
		if !retry || delay != 20*time.Second {
			t.Fatalf("delay=%s retry=%v", delay, retry)
		}
	})

	t.Run("Zero command retry values remain effective minima", func(t *testing.T) {
		cmd := testCommand()
		cmd.Retry = Retry{MaxAttempts: 5, Backoff: 0, BackoffMax: 0}
		effective := effectiveRetry(cmd, testOperationManifest(Read))
		if effective.Backoff != 0 || effective.BackoffMax != 0 {
			t.Fatalf("effective retry=%#v, command zero values were ignored", effective)
		}
		delay, retry := RetryDelay(Failure(ClassTransient, CodeHTTP5xx), 1, effective, testNow, testNow.Add(time.Hour))
		if !retry || delay != 0 {
			t.Fatalf("delay=%s retry=%v, want immediate redelivery", delay, retry)
		}
	})
}

func TestEFC_9_FinalFailureAndDeadLetter(t *testing.T) {
	t.Run("Result publish fails after done", func(t *testing.T) {
		var calls atomic.Int32
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			calls.Add(1)
			return AttemptResult{Output: map[string]any{"outcome": "ok"}}
		}})
		h.pub.fail[h.cmd.ReplyTo] = errors.New("loopback publish failure")
		first := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), first); err != nil {
			t.Fatal(err)
		}
		ack, term, naks, _ := first.state()
		if ack != 0 || term != 0 || len(naks) != 1 {
			t.Fatalf("ack=%d term=%d naks=%v", ack, term, naks)
		}
		if _, _, _, found, err := getDone(context.Background(), h.store, h.cmd.CmdID); err != nil || !found {
			t.Fatalf("done found=%v err=%v", found, err)
		}
		h.pub.mu.Lock()
		delete(h.pub.fail, h.cmd.ReplyTo)
		h.pub.mu.Unlock()
		second := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), second); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		if calls.Load() != 1 {
			t.Fatalf("external calls=%d", calls.Load())
		}
	})

	t.Run("Attempts exhausted by transient errors", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassTransient, CodeHTTP5xx)}
		}})
		delivery := h.delivery(t, 5)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassTransient, CodeHTTP5xx)
		if result.Attempts != 5 {
			t.Fatalf("attempts=%d", result.Attempts)
		}
		dlq := h.pub.bySubject("aegis.dlq.youtrack.comment")
		if len(dlq) != 1 || dlq[0].id != "dlq:"+h.cmd.CmdID {
			t.Fatalf("dlq %#v", dlq)
		}
		var body struct {
			Command json.RawMessage
			Result  json.RawMessage
		}
		if err := json.Unmarshal(dlq[0].data, &body); err != nil || len(body.Command) == 0 || len(body.Result) == 0 {
			t.Fatalf("dead letter body %s err=%v", dlq[0].data, err)
		}
		_, term, _, _ := delivery.state()
		if term != 1 {
			t.Fatal("exhausted transient delivery was not terminated")
		}
	})

	t.Run("Expected outcome is not dead-lettered", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassPrecondition, "renderer_unavailable")}
		}})
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassPrecondition, "renderer_unavailable")
		if len(h.pub.bySubject("aegis.dlq.youtrack.comment")) != 0 {
			t.Fatal("precondition result was dead-lettered")
		}
	})

	t.Run("Dead-letter publish failure also redelivers", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassTransient, CodeHTTP5xx)}
		}})
		h.cmd.Retry.MaxAttempts = 1
		h.pub.fail["aegis.dlq.youtrack.comment"] = errors.New("loopback DLQ failure")
		first := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), first); err != nil {
			t.Fatal(err)
		}
		ack, term, naks, _ := first.state()
		if ack != 0 || term != 0 || len(naks) != 1 {
			t.Fatalf("ack=%d term=%d naks=%v", ack, term, naks)
		}
		h.pub.mu.Lock()
		delete(h.pub.fail, "aegis.dlq.youtrack.comment")
		h.pub.mu.Unlock()
		if err := h.proc.Handle(context.Background(), h.delivery(t, 2)); err != nil {
			t.Fatal(err)
		}
		if len(h.pub.bySubject(h.cmd.ReplyTo)) != 1 || len(h.pub.bySubject("aegis.dlq.youtrack.comment")) != 1 {
			t.Fatal("required publications were not deduplicated")
		}
	})
}

func TestEFC_10_ExpiredCommand(t *testing.T) {
	t.Run("Command waited in backlog", func(t *testing.T) {
		var calls atomic.Int32
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			calls.Add(1)
			return AttemptResult{}
		}})
		h.cmd.NotAfter = testNow.Add(-time.Second)
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusExpired, ClassExpired, CodeExpired)
		if calls.Load() != 0 || len(h.pub.bySubject("aegis.dlq.youtrack.comment")) != 0 {
			t.Fatalf("calls=%d dlq=%d", calls.Load(), len(h.pub.bySubject("aegis.dlq.youtrack.comment")))
		}
	})

	t.Run("Lost write answer reconciled after the deadline", func(t *testing.T) {
		var repeats atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(context.Context, Request) AttemptResult { repeats.Add(1); return AttemptResult{} },
			ReconcileFunc: func(context.Context, Request) ReconcileResult {
				return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok", "reused": true}}
			},
		})
		h.cmd.NotAfter = testNow.Add(-time.Minute)
		putSentForTest(t, h, 1, testNow.Add(-2*time.Minute))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 2)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		assertNoUncertain(t, result)
		if result.Output["reused"] != true || repeats.Load() != 0 {
			t.Fatalf("output=%#v repeats=%d", result.Output, repeats.Load())
		}
	})

	t.Run("Grace still precedes post-deadline listing", func(t *testing.T) {
		var lists atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			lists.Add(1)
			return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
		}})
		h.cmd.NotAfter = testNow.Add(-time.Second)
		putSentForTest(t, h, 1, testNow.Add(-2*time.Second))
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] < 28*time.Second || lists.Load() != 0 || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("naks=%v lists=%d results=%d", naks, lists.Load(), len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
	})

	t.Run("D-6 exhausted post-deadline miss is permanent", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ExecuteFunc: func(context.Context, Request) AttemptResult {
				t.Fatal("repeat budget was exceeded")
				return AttemptResult{}
			},
			ReconcileFunc: func(context.Context, Request) ReconcileResult { return ReconcileResult{ReliableMiss: true} },
		})
		h.cmd.NotAfter = testNow.Add(-time.Minute)
		putSentForTest(t, h, 4, testNow.Add(-2*time.Minute))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 8)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassPermanent, CodeWriteNotConfirmed)
		assertNoUncertain(t, result)
	})

	t.Run("Grace arithmetic has no negative delay", func(t *testing.T) {
		if got := GraceDelay(testNow.Add(-time.Minute), 30*time.Second, testNow); got != 0 {
			t.Fatalf("grace=%s", got)
		}
	})

	t.Run("Cancelled unsent command is expired", func(t *testing.T) {
		for _, test := range []struct {
			name     string
			deadline time.Time
			code     string
		}{
			{name: "cancel before deadline", deadline: testNow.Add(time.Minute), code: CodeCancelled},
			{name: "deadline takes precedence", deadline: testNow.Add(-time.Second), code: CodeExpired},
		} {
			t.Run(test.name, func(t *testing.T) {
				var calls atomic.Int32
				h := newHarness(t, WriteNonIdempotent, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
					calls.Add(1)
					return AttemptResult{}
				}})
				h.cmd.NotAfter = test.deadline
				if _, err := h.store.Create(context.Background(), "cancel."+h.cmd.CmdID, []byte(`{}`)); err != nil {
					t.Fatal(err)
				}
				delivery := h.delivery(t, 1)
				if err := h.proc.Handle(context.Background(), delivery); err != nil {
					t.Fatal(err)
				}
				requireResult(t, h.pub, h.cmd.ReplyTo, StatusExpired, ClassExpired, test.code)
				if calls.Load() != 0 || len(h.pub.bySubject("aegis.dlq.youtrack.comment")) != 0 {
					t.Fatalf("calls=%d dlq=%d", calls.Load(), len(h.pub.bySubject("aegis.dlq.youtrack.comment")))
				}
			})
		}
	})
}
