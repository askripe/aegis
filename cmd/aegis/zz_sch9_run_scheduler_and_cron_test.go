package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// sch9RecordingPublisher acknowledges and records every publication of the
// scheduler composition under test.
type sch9RecordingPublisher struct {
	mu           sync.Mutex
	publications []bus.Publication
}

func (p *sch9RecordingPublisher) PublishMessage(_ context.Context, publication bus.Publication) (bus.PublishResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publications = append(p.publications, publication)
	return bus.PublishResult{Sequence: uint64(len(p.publications))}, nil
}

func (p *sch9RecordingPublisher) byMsgID() map[string]bus.Publication {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]bus.Publication, len(p.publications))
	for _, publication := range p.publications {
		out[publication.MsgID] = publication
	}
	return out
}

// TestSCH9RunSchedulerAndCronComposition pins SCH-9 (and the SCH-3 one-shot
// half) on runSchedulerAndCron, the composition the binary's host scheduler
// component runs (v2_host.go): one run of it, over real aegis_timers,
// aegis_locks and aegis_registry buckets on a local NATS server, fires both a
// due one-shot timer (scheduler.Run) and a due recurring timer (the cron tick
// of the same composition under the shared scheduler lease). It replaces the
// test of a deleted alternative cron composition (F-456).
func TestSCH9RunSchedulerAndCronComposition(t *testing.T) {
	server := testnats.Start(t)
	conn, err := openV2Host(context.Background(), roleTestConfig(t, server.URL(), t.TempDir()), false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	open := func(kind string) store.Store {
		t.Helper()
		s, err := conn.Store(kind)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	timers, locks, catalog, registryStore := open(store.KindTimers), open(store.KindLocks), open(store.KindCatalog), open(store.KindRegistry)
	ctx := context.Background()

	// A live module heartbeat keeps the recurring timer from being stale.
	if _, err := registryStore.Create(ctx, "mod.lost_check.host-a", []byte(`{"v":1,"type":"lost_check","instance":"host-a","def_rev":"rev1"}`)); err != nil {
		t.Fatal(err)
	}
	// A one-shot timer already overdue on the real clock.
	oneShotData := []byte(`{"v":1,"kind":"timer","timer_id":"sch9","name":"idle","pid":"p1","type":"lost_check","gen":1,"due":"2026-01-01T00:00:00.000Z"}`)
	oneShotValue, err := json.Marshal(scheduler.Timer{Due: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Subject: "aegis.timer.lost_check", MsgID: "timer:sch9", Data: oneShotData})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := timers.Create(ctx, "t.sch9", oneShotValue); err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.DiscardHandler)
	publisher := &sch9RecordingPublisher{}
	oneShot, err := scheduler.New(scheduler.Config{
		Timers: timers, Locks: locks, Publisher: publisher, Holder: "host-a",
		ServerNow: conn.ServerTime, Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	// The recurring half reads a fixed clock half a minute after 03:00 UTC.
	cronNow := func() time.Time { return time.Date(2026, 11, 26, 3, 0, 30, 0, time.UTC) }
	cron, err := scheduler.NewCron(scheduler.CronConfig{
		Timers: timers, Catalog: catalog, Registry: registryStore, Publisher: publisher,
		Lease: oneShot.Lease(), Now: cronNow, Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cron.Ensure(ctx, []scheduler.Schedule{{Type: "lost_check", Name: "nightly", Cron: "0 3 * * *", Key: "all", DefRev: "rev1"}}); err != nil {
		t.Fatal(err)
	}

	const cronMsgID = "cron:lost_check:nightly:1795662000000"
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- runSchedulerAndCron(runCtx, oneShot, cron) }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		published := publisher.byMsgID()
		if _, ok := published["timer:sch9"]; ok {
			if _, ok := published[cronMsgID]; ok {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("runSchedulerAndCron published %v, want timer:sch9 and %s", published, cronMsgID)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("runSchedulerAndCron returned %v after cancellation, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runSchedulerAndCron did not return after cancellation")
	}

	published := publisher.byMsgID()
	if len(published) != 2 {
		t.Fatalf("published message ids = %v, want exactly timer:sch9 and %s", published, cronMsgID)
	}
	t.Run("one_shot_timer_fired_and_deleted", func(t *testing.T) {
		publication := published["timer:sch9"]
		if publication.Subject != "aegis.timer.lost_check" || string(publication.Data) != string(oneShotData) {
			t.Fatalf("one-shot publication = %s %s", publication.Subject, publication.Data)
		}
		if _, err := timers.Get(ctx, "t.sch9"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("fired one-shot timer still stored: %v", err)
		}
	})
	t.Run("recurring_timer_fired_with_fixed_identity", func(t *testing.T) {
		publication := published[cronMsgID]
		const wantData = `{"v":1,"kind":"timer","name":"nightly","type":"lost_check","key":"all","due":"2026-11-26T03:00:00Z","recurring":true}`
		if publication.Subject != "aegis.timer.lost_check" || string(publication.Data) != wantData {
			t.Fatalf("recurring publication = %s %s, want aegis.timer.lost_check %s", publication.Subject, publication.Data, wantData)
		}
		entry, err := timers.Get(ctx, "cron.lost_check.nightly")
		if err != nil {
			t.Fatal(err)
		}
		const wantRecord = `{"cron":"0 3 * * *","subject":"aegis.timer.lost_check","key":"all","def_rev":"rev1","last_due":"2026-11-26T03:00:00Z"}`
		if string(entry.Value) != wantRecord {
			t.Fatalf("cron.lost_check.nightly = %s, want %s", entry.Value, wantRecord)
		}
	})
}
