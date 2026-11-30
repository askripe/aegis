package effector

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

func transientExecute(context.Context, Request) AttemptResult {
	return AttemptResult{Failure: Failure(ClassTransient, CodeTimeout)}
}

func singleNak(t *testing.T, delivery *memoryDelivery, want time.Duration) {
	t.Helper()
	_, _, naks, _ := delivery.state()
	if len(naks) != 1 || naks[0] != want {
		t.Fatalf("naks=%v, want [%s]", naks, want)
	}
}

// TestSTR5GraceOfOwnRevisions covers the entries handed to the grace
// decisions on the paths the earlier STR-5 tests do not reach (F-897, F-898,
// F-899): the store clock runs 10 s behind the processor clock, so a grace
// measured from the stored revision is 20 s and one measured from the payload
// or local time is 30 s.
func TestSTR5GraceOfOwnRevisions(t *testing.T) {
	t.Run("Created marker defers from the store revision time", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ExecuteFunc: transientExecute})
		h.store.now = func() time.Time { return testNow.Add(-10 * time.Second) }
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		singleNak(t, delivery, 20*time.Second)
	})

	t.Run("Lost create race defers from the competing revision", func(t *testing.T) {
		var reconciles atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			reconciles.Add(1)
			return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
		}})
		competing, err := EncodeSent(NewSentMarker(h.cmd, identityFromArgs(h.cmd), testNow))
		if err != nil {
			t.Fatal(err)
		}
		var raced atomic.Bool
		h.store.hook = func(op, key string) error {
			if op != "create" || key != sentKey(h.cmd.CmdID) || !raced.CompareAndSwap(false, true) {
				return nil
			}
			h.store.mu.Lock()
			h.store.rev++
			h.store.entries[key] = memoryEntry{value: bytes.Clone(competing), rev: h.store.rev, created: testNow.Add(-10 * time.Second)}
			h.store.mu.Unlock()
			return store.ErrExists
		}
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		singleNak(t, delivery, 20*time.Second)
		if reconciles.Load() != 0 {
			t.Fatalf("reconciles=%d, want 0 inside the competing revision's grace", reconciles.Load())
		}
	})

	t.Run("Failed repeat defers from the repeated revision", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{
			ReconcileFunc: func(context.Context, Request) ReconcileResult { return ReconcileResult{ReliableMiss: true} },
			ExecuteFunc:   transientExecute,
		})
		putSentWithRevisionForTest(t, h, testNow.Add(-31*time.Second), testNow.Add(-31*time.Second))
		h.store.now = func() time.Time { return testNow.Add(-10 * time.Second) }
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		singleNak(t, delivery, 20*time.Second)
	})
}

// TestSTR5SentHelpersVerifyTheirRevision covers the re-read guards of
// createSent and updateSentRepeat (F-900): a revision that changed between the
// write and the re-read is ErrRevision, and a failing re-read is returned.
func TestSTR5SentHelpersVerifyTheirRevision(t *testing.T) {
	sentinel := errors.New("sentinel re-read failure")
	bumpRevision := func(h *testHarness) func(op, key string) error {
		return func(op, key string) error {
			if op == "get" && key == sentKey(h.cmd.CmdID) {
				h.store.mu.Lock()
				entry := h.store.entries[key]
				h.store.rev++
				entry.rev = h.store.rev
				h.store.entries[key] = entry
				h.store.mu.Unlock()
			}
			return nil
		}
	}
	failRead := func(h *testHarness) func(op, key string) error {
		return func(op, key string) error {
			if op == "get" && key == sentKey(h.cmd.CmdID) {
				return sentinel
			}
			return nil
		}
	}
	for _, test := range []struct {
		name string
		hook func(*testHarness) func(op, key string) error
		want error
	}{
		{name: "revision changed", hook: bumpRevision, want: store.ErrRevision},
		{name: "re-read fails", hook: failRead, want: sentinel},
	} {
		t.Run("createSent "+test.name, func(t *testing.T) {
			h := newHarness(t, WriteNonIdempotent, OperationFuncs{})
			h.store.hook = test.hook(h)
			_, created, err := createSent(context.Background(), h.store, NewSentMarker(h.cmd, identityFromArgs(h.cmd), testNow))
			if !errors.Is(err, test.want) || created {
				t.Fatalf("createSent created=%t err=%v, want false and %v", created, err, test.want)
			}
		})
		t.Run("updateSentRepeat "+test.name, func(t *testing.T) {
			h := newHarness(t, WriteNonIdempotent, OperationFuncs{})
			entry := putSentWithRevisionForTest(t, h, testNow, testNow)
			marker, _, _, err := getSent(context.Background(), h.store, h.cmd.CmdID)
			if err != nil {
				t.Fatal(err)
			}
			h.store.hook = test.hook(h)
			_, _, err = updateSentRepeat(context.Background(), h.store, marker, entry.Revision, testNow)
			if !errors.Is(err, test.want) {
				t.Fatalf("updateSentRepeat err=%v, want %v", err, test.want)
			}
		})
	}
}

// TestSTR5ClockInstallerDefaults covers the defensive defaults of the clock
// installers (F-901) and the ServerClockSeparated probe (F-879).
func TestSTR5ClockInstallerDefaults(t *testing.T) {
	t.Run("SetServerNow(nil) restores the local clock", func(t *testing.T) {
		var reconciles atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			reconciles.Add(1)
			return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
		}})
		if h.proc.ServerClockSeparated() {
			t.Fatal("SetNow left a separate server clock")
		}
		h.proc.SetServerNow(func() time.Time { return testNow.Add(time.Hour) })
		if !h.proc.ServerClockSeparated() {
			t.Fatal("SetServerNow did not install a server clock")
		}
		h.proc.SetServerNow(nil)
		if h.proc.ServerClockSeparated() {
			t.Fatal("SetServerNow(nil) kept a separate server clock")
		}
		putSentWithRevisionForTest(t, h, testNow, testNow.Add(-2*time.Second))
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		singleNak(t, delivery, 28*time.Second)
		if reconciles.Load() != 0 {
			t.Fatalf("reconciles=%d, want 0 on the restored local clock", reconciles.Load())
		}
	})

	t.Run("NewProcessor without SetNow keeps a server clock", func(t *testing.T) {
		effects := newMemoryStore()
		pub := newMemoryPublisher()
		var reconciles atomic.Int32
		proc, err := NewProcessor("youtrack", "comment", testOperationManifest(WriteNonIdempotent), OperationFuncs{
			ReconcileFunc: func(context.Context, Request) ReconcileResult {
				reconciles.Add(1)
				return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
			}}, effects, pub, slog.New(slog.NewJSONHandler(&syncBuffer{}, nil)))
		if err != nil {
			t.Fatal(err)
		}
		cmd := testCommand()
		cmd.IssuedAt = time.Now().Add(-time.Minute)
		cmd.NotAfter = time.Now().Add(time.Hour)
		effects.now = func() time.Time { return time.Now().Add(-31 * time.Second) }
		encoded, err := EncodeSent(NewSentMarker(cmd, identityFromArgs(cmd), time.Now().Add(-31*time.Second)))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := effects.Create(context.Background(), sentKey(cmd.CmdID), encoded); err != nil {
			t.Fatal(err)
		}
		raw, err := EncodeCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		delivery := &memoryDelivery{data: raw, seq: 17, delivered: 2}
		if err := proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		acks, _, naks, _ := delivery.state()
		if acks != 1 || len(naks) != 0 || reconciles.Load() != 1 {
			t.Fatalf("acks=%d naks=%v reconciles=%d, want one terminal ack after reconciliation past the grace", acks, naks, reconciles.Load())
		}
	})
}
