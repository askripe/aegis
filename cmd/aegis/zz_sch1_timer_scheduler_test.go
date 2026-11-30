package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// The tests in this file pin SCH-1 on timerScheduler, the effectrt.Scheduler
// the binary's host wires into every process engine (v2_host.go), against a
// real aegis_timers bucket on a local NATS server (F-307, F-308).

// sch1TimerStore opens the aegis_timers bucket of a fresh local NATS server
// through the same host connection the binary opens.
func sch1TimerStore(t *testing.T) store.Store {
	t.Helper()
	server := testnats.Start(t)
	conn, err := openV2Host(context.Background(), roleTestConfig(t, server.URL(), t.TempDir()), false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	timers, err := conn.Store(store.KindTimers)
	if err != nil {
		t.Fatal(err)
	}
	return timers
}

func sch1TimerScheduler(t *testing.T, timers store.Store) timerScheduler {
	t.Helper()
	mapper, err := host.NewSubjectMapper(host.NormalMode)
	if err != nil {
		t.Fatal(err)
	}
	return timerScheduler{timers: timers, mapper: mapper}
}

// sch1SlotTimer is the slot deadline timer the effect runtime arms for slot q
// generation 2 of process pid (internal/effectrt armSlotTimer).
func sch1SlotTimer(t *testing.T) effectrt.Timer {
	t.Helper()
	id := effectrt.TimerID("pid", "slot:q", 2)
	data, err := json.Marshal(map[string]any{"v": 1, "kind": "timer", "timer_id": id, "name": "slot:q",
		"pid": "pid", "type": "ticket", "gen": 2, "due": "2026-01-02T03:10:00.000Z"})
	if err != nil {
		t.Fatal(err)
	}
	return effectrt.Timer{TimerID: id, Name: "slot:q", Gen: 2, Status: "pending", Subject: "aegis.timer.ticket",
		MsgID: "timer:" + id, Data: data}
}

// sch1SlotVector is the first 40 hex characters of sha256sum over the UTF-8
// text "pid\nslot:q\n2", computed outside Go.
const sch1SlotVector = "1c441fdc6bba15dcf9be266cd733d0982abdb8da"

func TestSCH1TimerSchedulerArmIdentity(t *testing.T) {
	timers := sch1TimerStore(t)
	timer := sch1SlotTimer(t)
	if timer.TimerID != sch1SlotVector {
		t.Fatalf("effectrt.TimerID = %q, want independent SHA-256 vector %s", timer.TimerID, sch1SlotVector)
	}
	if err := sch1TimerScheduler(t, timers).Arm(context.Background(), timer); err != nil {
		t.Fatal(err)
	}
	entry, err := timers.Get(context.Background(), "t."+sch1SlotVector)
	if err != nil {
		t.Fatalf("armed timer is not stored at t.<timer_id>: %v", err)
	}
	var stored map[string]json.RawMessage
	if err := json.Unmarshal(entry.Value, &stored); err != nil {
		t.Fatal(err)
	}
	if string(stored["subject"]) != `"aegis.timer.ticket"` || string(stored["msg_id"]) != `"timer:`+sch1SlotVector+`"` {
		t.Fatalf("armed timer subject/msg_id: %s", entry.Value)
	}
	if string(stored["data"]) != string(timer.Data) {
		t.Fatalf("armed timer data = %s, want %s", stored["data"], timer.Data)
	}
	for _, member := range []string{"due", "subject", "msg_id", "data"} {
		if _, ok := stored[member]; !ok {
			t.Fatalf("armed timer lacks %q: %s", member, entry.Value)
		}
	}
}

// deleteRaceStore lets another actor (a concurrent cancel or the scheduler
// firing the timer) delete the key between timerScheduler.Cancel's read and its
// revision-conditioned delete, then answers that delete with result.
type deleteRaceStore struct {
	store.Store
	result error
}

func (s deleteRaceStore) Delete(ctx context.Context, key string, revision uint64) error {
	if err := s.Store.Delete(ctx, key, revision); err != nil {
		return err
	}
	return s.result
}

// concurrentDeleteStore deletes the key through the real bucket inside
// Delete, between Cancel's read and its revision-conditioned delete, and
// then forwards that delete unchanged, so the bucket answers it as it would a
// real race (F-1017).
type concurrentDeleteStore struct {
	store.Store
	answer *error
}

func (s concurrentDeleteStore) Delete(ctx context.Context, key string, revision uint64) error {
	if err := s.Store.Delete(ctx, key, revision); err != nil {
		return err
	}
	err := s.Store.Delete(ctx, key, revision)
	*s.answer = err
	return err
}

func TestSCH1TimerSchedulerCancelReplay(t *testing.T) {
	t.Run("Cancel_replayed_after_the_timer_is_gone", func(t *testing.T) {
		timers := sch1TimerStore(t)
		ts := sch1TimerScheduler(t, timers)
		timer := sch1SlotTimer(t)
		if err := ts.Arm(context.Background(), timer); err != nil {
			t.Fatal(err)
		}
		if err := ts.Cancel(context.Background(), timer.TimerID); err != nil {
			t.Fatalf("first cancel: %v", err)
		}
		if _, err := timers.Get(context.Background(), scheduler.Key(timer.TimerID)); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("cancelled timer is still readable: %v", err)
		}
		if err := ts.Cancel(context.Background(), timer.TimerID); err != nil {
			t.Fatalf("replayed cancel of an absent timer = %v, want nil", err)
		}
		if _, err := timers.Get(context.Background(), scheduler.Key(timer.TimerID)); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("replayed cancel left a timer: %v", err)
		}
	})

	t.Run("Timer_deleted_between_read_and_delete", func(t *testing.T) {
		timers := sch1TimerStore(t)
		timer := sch1SlotTimer(t)
		if err := sch1TimerScheduler(t, timers).Arm(context.Background(), timer); err != nil {
			t.Fatal(err)
		}
		// The real store answers a revision-conditioned delete of a key deleted
		// meanwhile with a revision error, never ErrNotFound (F-1017).
		racing := sch1TimerScheduler(t, deleteRaceStore{Store: timers,
			result: fmt.Errorf("natsx: delete aegis_timers: %w", store.ErrRevision)})
		if err := racing.Cancel(context.Background(), timer.TimerID); err != nil {
			t.Fatalf("cancel racing a concurrent delete = %v, want nil", err)
		}
		if _, err := timers.Get(context.Background(), scheduler.Key(timer.TimerID)); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("raced cancel left a timer: %v", err)
		}
	})

	t.Run("Timer_deleted_through_the_real_bucket_between_read_and_delete", func(t *testing.T) {
		timers := sch1TimerStore(t)
		timer := sch1SlotTimer(t)
		if err := sch1TimerScheduler(t, timers).Arm(context.Background(), timer); err != nil {
			t.Fatal(err)
		}
		var answer error
		racing := sch1TimerScheduler(t, concurrentDeleteStore{Store: timers, answer: &answer})
		if err := racing.Cancel(context.Background(), timer.TimerID); err != nil {
			t.Fatalf("cancel racing a real concurrent delete = %v, want nil", err)
		}
		if !errors.Is(answer, store.ErrRevision) {
			t.Fatalf("the real bucket answered the raced delete with %v, want a revision error", answer)
		}
		if _, err := timers.Get(context.Background(), scheduler.Key(timer.TimerID)); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("raced cancel left a timer: %v", err)
		}
	})

	t.Run("Other_delete_failures_still_fail_the_flush", func(t *testing.T) {
		timers := sch1TimerStore(t)
		timer := sch1SlotTimer(t)
		if err := sch1TimerScheduler(t, timers).Arm(context.Background(), timer); err != nil {
			t.Fatal(err)
		}
		injected := errors.New("injected delete failure")
		failing := sch1TimerScheduler(t, deleteRaceStore{Store: timers, result: injected})
		if err := failing.Cancel(context.Background(), timer.TimerID); !errors.Is(err, injected) {
			t.Fatalf("cancel with a failing delete = %v, want the delete error", err)
		}
	})
}
