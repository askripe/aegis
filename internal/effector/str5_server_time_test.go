package effector

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

func putSentWithRevisionForTest(t *testing.T, h *testHarness, sentAt, created time.Time) store.Entry {
	t.Helper()
	entry := putSentForTest(t, h, 1, sentAt)
	h.store.mu.Lock()
	stored := h.store.entries[entry.Key]
	stored.created = created
	h.store.entries[entry.Key] = stored
	h.store.mu.Unlock()
	entry.Created = created
	return entry
}

func TestSTR5SentRevisionControlsGenericGrace(t *testing.T) {
	t.Run("Fresh revision ignores payload one hour behind and local clock skew", func(t *testing.T) {
		var reconciles atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			reconciles.Add(1)
			return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
		}})
		server := testNow
		h.proc.SetNow(func() time.Time { return server.Add(time.Hour) })
		h.proc.SetServerNow(func() time.Time { return server })
		putSentWithRevisionForTest(t, h, testNow.Add(-time.Hour), testNow.Add(-2*time.Second))
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] != 28*time.Second || reconciles.Load() != 0 {
			t.Fatalf("naks=%v reconciles=%d, want 28s and no reconciliation", naks, reconciles.Load())
		}
	})

	t.Run("Stale revision ignores payload one hour ahead", func(t *testing.T) {
		var reconciles atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			reconciles.Add(1)
			return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
		}})
		putSentWithRevisionForTest(t, h, testNow.Add(time.Hour), testNow.Add(-31*time.Second))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 2)); err != nil {
			t.Fatal(err)
		}
		if reconciles.Load() != 1 {
			t.Fatalf("reconciles=%d, want 1", reconciles.Load())
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
	})

	t.Run("Transient NAK uses revision rather than sent_at", func(t *testing.T) {
		for _, test := range []struct {
			name    string
			sentAt  time.Time
			created time.Time
			want    time.Duration
		}{
			{name: "fresh revision old payload", sentAt: testNow.Add(-time.Hour), created: testNow.Add(-time.Second), want: 29 * time.Second},
			{name: "stale revision future payload", sentAt: testNow.Add(time.Hour), created: testNow.Add(-31 * time.Second), want: 0},
		} {
			t.Run(test.name, func(t *testing.T) {
				h := newHarness(t, WriteNonIdempotent, OperationFuncs{})
				marker := NewSentMarker(h.cmd, identityFromArgs(h.cmd), test.sentAt)
				raw, err := EncodeCommand(h.cmd)
				if err != nil {
					t.Fatal(err)
				}
				delivery := h.delivery(t, 1)
				entry := store.Entry{Key: sentKey(h.cmd.CmdID), Revision: 1, Created: test.created}
				if err := h.proc.handleSentFailure(context.Background(), delivery, h.cmd, raw, entry, marker, 1, false, Failure(ClassTimeout, CodeTimeout)); err != nil {
					t.Fatal(err)
				}
				_, _, naks, _ := delivery.state()
				if len(naks) != 1 || naks[0] != test.want {
					t.Fatalf("naks=%v, want [%s]", naks, test.want)
				}
			})
		}
	})

	t.Run("Zero revision timestamp never falls back to sent_at", func(t *testing.T) {
		var reconciles atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			reconciles.Add(1)
			return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
		}})
		putSentWithRevisionForTest(t, h, testNow.Add(-time.Hour), time.Time{})
		delivery := h.delivery(t, 2)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := delivery.state()
		if len(naks) != 1 || naks[0] != 30*time.Second || reconciles.Load() != 0 {
			t.Fatalf("naks=%v reconciles=%d, want a full grace without payload fallback", naks, reconciles.Load())
		}
	})

	t.Run("Repeat helper returns the timestamp of the new revision", func(t *testing.T) {
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{})
		entry := putSentWithRevisionForTest(t, h, testNow.Add(-time.Hour), testNow.Add(-time.Hour))
		marker, _, _, err := getSent(context.Background(), h.store, h.cmd.CmdID)
		if err != nil {
			t.Fatal(err)
		}
		h.setNow(testNow.Add(time.Second))
		_, updated, err := updateSentRepeat(context.Background(), h.store, marker, entry.Revision, testNow)
		if err != nil {
			t.Fatal(err)
		}
		if !updated.Created.Equal(testNow.Add(time.Second)) || updated.Created.Equal(marker.SentAt) {
			t.Fatalf("updated revision Created=%v, payload sent_at=%v", updated.Created, marker.SentAt)
		}
	})
}
