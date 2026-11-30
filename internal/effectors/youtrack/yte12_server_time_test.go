package youtrack

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// lockOwner decodes the holder of a lock entry.
func lockOwner(t *testing.T, locks store.Store, key string) lockRecord {
	t.Helper()
	entry, err := locks.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("lock %s: %v", key, err)
	}
	var record lockRecord
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	return record
}

func writeForeignLock(t *testing.T, locks store.Store, key string, renewed time.Time) {
	t.Helper()
	encoded, err := json.Marshal(lockRecord{V: 1, Instance: "yt-other", CmdID: "other-command",
		Renewed: renewed.UTC().Format("2006-01-02T15:04:05.000Z")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := locks.Create(context.Background(), key, encoded); err != nil {
		t.Fatal(err)
	}
}

// TestYTE_12_LockTakeoverJudgedByServerTime covers the takeover clause of
// YTE-12 ("Another instance MAY take a lock over only when its last renewal is
// older than 30 s") under STR-5: the age of the last renewal is the server
// timestamp of the entry's latest revision against the reader's server-time
// estimate, never the renewed_at value another instance wrote with its own
// clock, and never the reader's own wall clock.
func TestYTE_12_LockTakeoverJudgedByServerTime(t *testing.T) {
	t.Run("Fresh renewal with a writer clock one hour behind is not taken over", func(t *testing.T) {
		rig := newTestRig(t)
		server := *rig.now
		// The reader's own wall clock runs one hour ahead of the server.
		local := server.Add(time.Hour)
		rig.locks.now = func() time.Time { return server }
		e := rig.effector(t, func(cfg *Config) {
			cfg.Now = func() time.Time { return local }
			cfg.ServerNow = func() time.Time { return server }
			cfg.Sleep = func(_ context.Context, delay time.Duration) error {
				local, server = local.Add(delay), server.Add(delay)
				return nil
			}
		})
		// Renewed 5 s ago by server time, but the writer's clock wrote a
		// renewal time one hour in the past.
		rig.locks.now = func() time.Time { return server.Add(-5 * time.Second) }
		writeForeignLock(t, rig.locks, "yt.ITI-1", server.Add(-time.Hour))
		rig.locks.now = func() time.Time { return server }
		lease, lockFailure := e.acquireLock(context.Background(), "yt.ITI-1", "new-command")
		if lease != nil {
			lease.release()
			t.Fatal("a lock renewed 5 s ago by server time was taken over")
		}
		if lockFailure == nil || lockFailure.Code != primitive.CodeLockBusy {
			t.Fatalf("failure = %#v, want transient lock_busy", lockFailure)
		}
		if owner := lockOwner(t, rig.locks, "yt.ITI-1"); owner.Instance != "yt-other" || owner.CmdID != "other-command" {
			t.Fatalf("lock owner = %#v, want the original holder", owner)
		}
	})
	t.Run("Stale renewal with a writer clock one hour ahead is taken over", func(t *testing.T) {
		rig := newTestRig(t)
		server := *rig.now
		// The reader's own wall clock runs one hour behind the server.
		local := server.Add(-time.Hour)
		e := rig.effector(t, func(cfg *Config) {
			cfg.Now = func() time.Time { return local }
			cfg.ServerNow = func() time.Time { return server }
			cfg.Sleep = func(_ context.Context, delay time.Duration) error {
				local, server = local.Add(delay), server.Add(delay)
				return nil
			}
		})
		// Last revision 31 s ago by server time; the writer's clock wrote a
		// renewal time one hour in the future.
		rig.locks.now = func() time.Time { return server.Add(-31 * time.Second) }
		writeForeignLock(t, rig.locks, "yt.ITI-1", server.Add(time.Hour))
		rig.locks.now = func() time.Time { return server }
		lease, lockFailure := e.acquireLock(context.Background(), "yt.ITI-1", "new-command")
		if lockFailure != nil {
			t.Fatalf("a lock last renewed 31 s ago by server time was not taken over: %#v", lockFailure)
		}
		defer lease.release()
		if owner := lockOwner(t, rig.locks, "yt.ITI-1"); owner.Instance != e.cfg.Instance || owner.CmdID != "new-command" {
			t.Fatalf("lock owner after takeover = %#v", owner)
		}
	})
	t.Run("Renewal exactly 30 s old by server time is not taken over", func(t *testing.T) {
		rig := newTestRig(t)
		server := *rig.now
		e := rig.effector(t, func(cfg *Config) {
			cfg.Now = func() time.Time { return server }
			cfg.ServerNow = func() time.Time { return server }
			cfg.Sleep = func(_ context.Context, delay time.Duration) error { return context.Canceled }
		})
		rig.locks.now = func() time.Time { return server.Add(-30 * time.Second) }
		writeForeignLock(t, rig.locks, "yt.ITI-1", server.Add(-time.Hour))
		lease, lockFailure := e.acquireLock(context.Background(), "yt.ITI-1", "new-command")
		if lease != nil {
			lease.release()
			t.Fatal("a lock exactly 30 s old was taken over")
		}
		if lockFailure == nil || lockFailure.Code != primitive.CodeLockBusy {
			t.Fatalf("failure = %#v, want lock_busy", lockFailure)
		}
	})
	t.Run("JetStream aegis_locks revision timestamp decides with the connection server clock", func(t *testing.T) {
		ctx := context.Background()
		server := testnats.Start(t)
		conn, err := natsx.OpenRole(ctx, natsx.Config{URL: server.URL(), User: testnats.User, Password: testnats.Password,
			Stream: "AEGIS", Replicas: 1}, natsx.RoleEffector)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		locks, err := conn.Store(store.KindLocks)
		if err != nil {
			t.Fatal(err)
		}
		// A writer whose clock is one hour behind wrote a fresh lock.
		writeForeignLock(t, locks, "yt.ITI-1", time.Now().Add(-time.Hour))
		e, err := New(Config{BaseURL: "http://127.0.0.1:1", Locks: locks, Projects: []string{"ITI"},
			ServerNow: conn.ServerTime, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		lease, lockFailure := e.acquireLock(ctx, "yt.ITI-1", "new-command")
		if lease != nil {
			lease.release()
			t.Fatal("a freshly written lock was taken over because of the writer's renewed_at")
		}
		if lockFailure == nil || lockFailure.Code != primitive.CodeLockBusy {
			t.Fatalf("failure = %#v, want lock_busy", lockFailure)
		}
		if owner := lockOwner(t, locks, "yt.ITI-1"); owner.Instance != "yt-other" {
			t.Fatalf("lock owner = %#v, want the original holder", owner)
		}
	})
}
