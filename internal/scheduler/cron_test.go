package scheduler_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

type cronFixture struct {
	clock     *fakeClock
	timers    *memoryStore
	catalog   *memoryStore
	registry  *memoryStore
	locks     *memoryStore
	publisher *fakePublisher
	scheduler *scheduler.Scheduler
	cron      *scheduler.Cron
}

func newCronFixture(t *testing.T, holder string) *cronFixture {
	t.Helper()
	clock := newFakeClock()
	timers := newMemoryStore(clock.Now)
	catalog := newMemoryStore(clock.Now)
	registry := newMemoryStore(clock.Now)
	locks := newMemoryStore(clock.Now)
	publisher := newFakePublisher(clock.Now)
	instance := newTestScheduler(t, holder, timers, locks, publisher, clock)
	cron, err := scheduler.NewCron(scheduler.CronConfig{Timers: timers, Catalog: catalog, Registry: registry,
		Publisher: publisher, Lease: instance.Lease(), Now: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	return &cronFixture{clock: clock, timers: timers, catalog: catalog, registry: registry, locks: locks, publisher: publisher, scheduler: instance, cron: cron}
}

func (f *cronFixture) enable(t *testing.T, processType, defRev string) {
	t.Helper()
	seed(t, f.catalog, "module."+processType, map[string]any{"v": 1, "type": processType, "def_rev": defRev, "callable": false})
	seed(t, f.registry, "mod."+processType+".host", map[string]any{"v": 1, "type": processType, "instance": "host", "def_rev": defRev})
}

func TestSCH_9_RecurringTimers(t *testing.T) {
	t.Run("Nightly_reconciliation", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		f.clock.Advance(-30 * time.Second) // 02:59:30 UTC
		f.enable(t, "lost_check", "rev1")
		schedule := scheduler.Schedule{Type: "lost_check", Name: "nightly", Cron: "0 3 * * *", Key: "nightly", DefRev: "rev1"}
		if err := f.cron.Ensure(context.Background(), []scheduler.Schedule{schedule}); err != nil {
			t.Fatal(err)
		}
		f.clock.Advance(30 * time.Second)
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		due := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
		wantID := fmt.Sprintf("cron:lost_check:nightly:%d", due.UnixMilli())
		accepted := f.publisher.Accepted()
		if len(accepted) != 1 || accepted[0].MsgID != wantID || accepted[0].Subject != "aegis.timer.lost_check" {
			t.Fatalf("nightly publication = %+v, want one %s", accepted, wantID)
		}
		var fields map[string]any
		if err := json.Unmarshal(accepted[0].Data, &fields); err != nil {
			t.Fatal(err)
		}
		if len(fields) != 7 || fields["v"] != float64(1) || fields["kind"] != "timer" || fields["name"] != "nightly" || fields["type"] != "lost_check" || fields["key"] != "nightly" || fields["recurring"] != true || fields["due"] != "2026-01-02T03:00:00Z" {
			t.Fatalf("wrong recurring payload: %#v", fields)
		}
		if err := f.scheduler.Lease().Release(context.Background()); err != nil {
			t.Fatal(err)
		}
		hostB := newTestScheduler(t, "host-b", f.timers, f.locks, f.publisher, f.clock)
		cronB, err := scheduler.NewCron(scheduler.CronConfig{Timers: f.timers, Catalog: f.catalog, Registry: f.registry,
			Publisher: f.publisher, Lease: hostB.Lease(), Now: f.clock.Now})
		if err != nil {
			t.Fatal(err)
		}
		if acquired, err := hostB.Lease().Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("host B acquire at handover: %v %v", acquired, err)
		}
		if err := cronB.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(f.publisher.Accepted()) != 1 {
			t.Fatal("last_due CAS allowed a second nightly publication across handover")
		}
	})

	t.Run("Second_night_after_finished_run", func(t *testing.T) {
		night1 := scheduler.CronEvent{V: 1, Kind: "timer", Name: "nightly", Type: "lost_check", Key: "nightly",
			Due: time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC), Recurring: true}
		night2 := night1
		night2.Due = night1.Due.Add(24 * time.Hour)
		route1 := scheduler.RouteCron(night1, nil, nil)
		route2 := scheduler.RouteCron(night2, nil, &scheduler.RootState{Key: route1.Key, NonTerminal: false})
		if route1.Kind != "start" || route2.Kind != "start" || route2.Key == route1.Key || route2.Key != night2.RootKey() {
			t.Fatalf("finished night-one root suppressed night two: %+v %+v", route1, route2)
		}
	})

	t.Run("Reconciliation_cron_delivered_to_long_lived_gate", func(t *testing.T) {
		event := scheduler.CronEvent{V: 1, Kind: "timer", Name: "cron", Type: "reconcile_gate", Key: "all",
			Due: time.Date(2026, 1, 3, 6, 17, 0, 0, time.UTC), Recurring: true}
		route := scheduler.RouteCron(event, []scheduler.SignalDeclaration{{Subject: "aegis.timer.reconcile_gate", Key: "all"}},
			&scheduler.RootState{Key: "all", NonTerminal: true})
		if route.Kind != "signal" || route.Key != "all" {
			t.Fatalf("open gate cron route = %+v, want signal/all", route)
		}
		terminal := scheduler.RouteCron(event, []scheduler.SignalDeclaration{{Subject: "aegis.timer.reconcile_gate", Key: "all"}},
			&scheduler.RootState{Key: "all", NonTerminal: false})
		if terminal.Kind != "start" || terminal.Key != event.RootKey() {
			t.Fatalf("terminal gate did not get a new start root: %+v", terminal)
		}
	})

	t.Run("Late_takeover_does_not_refire", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		f.enable(t, "lost_check", "rev1")
		lastDue := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
		seed(t, f.timers, "cron.lost_check.nightly", scheduler.CronRecord{Cron: "0 3 * * *", Subject: "aegis.timer.lost_check",
			Key: "nightly", DefRev: "rev1", LastDue: lastDue})
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		f.clock.Advance(20 * time.Minute)
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(f.publisher.Calls()) != 0 {
			t.Fatal("late takeover re-fired 03:00 at 03:20")
		}
		f.clock.Advance(23*time.Hour + 40*time.Minute)
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(f.publisher.Accepted()) != 1 {
			t.Fatal("next night's due instant did not fire")
		}
	})

	t.Run("Missed_instants_coalesce_and_cas_conflict_does_not_publish", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		f.enable(t, "lost_check", "rev1")
		lastDue := time.Date(2025, 12, 31, 3, 0, 0, 0, time.UTC)
		seed(t, f.timers, "cron.lost_check.nightly", scheduler.CronRecord{Cron: "0 3 * * *", Subject: "aegis.timer.lost_check",
			Key: "nightly", DefRev: "rev1", LastDue: lastDue})
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(f.publisher.Accepted()) != 1 {
			t.Fatal("missed nights were not coalesced to one publication")
		}
		seed(t, f.timers, "cron.lost_check.other", scheduler.CronRecord{Cron: "0 3 * * *", Subject: "aegis.timer.lost_check",
			Key: "other", DefRev: "rev1", LastDue: lastDue})
		f.timers.before = func(op, key string, revision uint64) error {
			if op == "update" && key == "cron.lost_check.other" {
				return store.ErrRevision
			}
			return nil
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(f.publisher.Calls()) != 1 {
			t.Fatal("CAS loser published recurring timer")
		}
	})

	t.Run("Definition_authority_and_last_due_preservation", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		f.enable(t, "lost_check", "rev2")
		lastDue := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)
		seed(t, f.timers, "cron.lost_check.nightly", scheduler.CronRecord{Cron: "0 3 * * *", Subject: "aegis.timer.lost_check",
			Key: "nightly", DefRev: "rev1", LastDue: lastDue})
		mismatched := scheduler.Schedule{Type: "lost_check", Name: "nightly", Cron: "15 3 * * *", Key: "nightly", DefRev: "rev1"}
		if err := f.cron.Ensure(context.Background(), []scheduler.Schedule{mismatched}); err != nil {
			t.Fatal(err)
		}
		entry, _ := f.timers.Get(context.Background(), "cron.lost_check.nightly")
		var record scheduler.CronRecord
		_ = json.Unmarshal(entry.Value, &record)
		if record.Cron != "0 3 * * *" || record.DefRev != "rev1" {
			t.Fatal("non-authoritative host changed cron")
		}
		mismatched.DefRev = "rev2"
		if err := f.cron.Ensure(context.Background(), []scheduler.Schedule{mismatched}); err != nil {
			t.Fatal(err)
		}
		entry, _ = f.timers.Get(context.Background(), "cron.lost_check.nightly")
		_ = json.Unmarshal(entry.Value, &record)
		if record.Cron != "15 3 * * *" || record.DefRev != "rev2" || !record.LastDue.Equal(lastDue) {
			t.Fatalf("authoritative update did not preserve last_due: %+v", record)
		}
	})

	t.Run("Stale_module_deleted_after_seven_days", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		seed(t, f.timers, "cron.lost_check.nightly", scheduler.CronRecord{Cron: "0 3 30 2 *", Subject: "aegis.timer.lost_check",
			Key: "nightly", DefRev: "rev1", LastDue: f.clock.Now()})
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		f.clock.Advance(7*24*time.Hour - time.Nanosecond)
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := f.timers.Get(context.Background(), "cron.lost_check.nightly"); err != nil {
			t.Fatal("cron deleted before seven days without a live module")
		}
		f.clock.Advance(time.Nanosecond)
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := f.timers.Get(context.Background(), "cron.lost_check.nightly"); err == nil {
			t.Fatal("stale cron survived seven days without a live module")
		}
		if len(f.publisher.Calls()) != 0 {
			t.Fatal("stale cron was fired")
		}
	})

	t.Run("Competing_stale_delete_is_benign", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		key := "cron.lost_check.nightly"
		seed(t, f.timers, key, scheduler.CronRecord{Cron: "0 3 30 2 *", Subject: "aegis.timer.lost_check",
			Key: "nightly", DefRev: "rev1", LastDue: f.clock.Now()})
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		f.clock.Advance(7 * 24 * time.Hour)
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		f.timers.before = func(op, candidate string, revision uint64) error {
			if op != "delete" || candidate != key {
				return nil
			}
			f.timers.before = nil
			if err := f.timers.Delete(context.Background(), key, revision); err != nil {
				t.Fatalf("competing stale delete: %v", err)
			}
			return store.ErrRevision
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatalf("competing stale delete returned %v, want benign success", err)
		}
		if _, err := f.timers.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("competing stale delete left timer readable: %v", err)
		}
		if calls := f.publisher.Calls(); len(calls) != 0 {
			t.Fatalf("stale deletion published recurring events: %+v", calls)
		}
	})

	t.Run("Present_stale_replacement_is_a_real_conflict", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		key := "cron.lost_check.nightly"
		seed(t, f.timers, key, scheduler.CronRecord{Cron: "0 3 30 2 *", Subject: "aegis.timer.lost_check",
			Key: "nightly", DefRev: "rev1", LastDue: f.clock.Now()})
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		f.clock.Advance(7 * 24 * time.Hour)
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		replacement := scheduler.CronRecord{Cron: "0 4 30 2 *", Subject: "aegis.timer.lost_check",
			Key: "replacement", DefRev: "rev2", LastDue: f.clock.Now()}
		value, err := json.Marshal(replacement)
		if err != nil {
			t.Fatal(err)
		}
		f.timers.before = func(op, candidate string, revision uint64) error {
			if op != "delete" || candidate != key {
				return nil
			}
			f.timers.before = nil
			if _, err := f.timers.Put(context.Background(), key, value); err != nil {
				t.Fatalf("replace stale timer before conditioned delete: %v", err)
			}
			return store.ErrRevision
		}
		if err := f.cron.ScanOnce(context.Background()); !errors.Is(err, store.ErrRevision) {
			t.Fatalf("present stale replacement returned %v, want ErrRevision", err)
		}
		stored, err := f.timers.Get(context.Background(), key)
		if err != nil {
			t.Fatalf("stale replacement was deleted: %v", err)
		}
		if string(stored.Value) != string(value) {
			t.Fatalf("stored stale replacement = %s, want %s", stored.Value, value)
		}
		if calls := f.publisher.Calls(); len(calls) != 0 {
			t.Fatalf("stale replacement conflict published recurring events: %+v", calls)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatalf("replay at stale replacement revision: %v", err)
		}
		if _, err := f.timers.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("replay did not delete stale replacement at its fresh revision: %v", err)
		}
		if calls := f.publisher.Calls(); len(calls) != 0 {
			t.Fatalf("stale replacement replay published recurring events: %+v", calls)
		}
	})

	t.Run("Publication_failure_recovers_claimed_due", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		f.enable(t, "lost_check", "rev1")
		if err := f.cron.Ensure(context.Background(), []scheduler.Schedule{{Type: "lost_check", Name: "nightly", Cron: "0 3 * * *", Key: "nightly", DefRev: "rev1"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		f.publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			if call == 1 {
				return false, errInjected
			}
			return true, nil
		}
		if err := f.cron.ScanOnce(context.Background()); !errors.Is(err, errInjected) {
			t.Fatalf("first recurring publication = %v, want injected failure", err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatalf("retry after acknowledged last_due claim: %v", err)
		}
		calls := f.publisher.Calls()
		if len(calls) != 2 || calls[0].Publication.MsgID != calls[1].Publication.MsgID {
			t.Fatalf("recurring publication failure permanently skipped or changed its due instant: %+v", calls)
		}
		if len(f.publisher.Accepted()) != 1 {
			t.Fatal("recurring retry was not acknowledged exactly once")
		}
	})

	t.Run("Crash_after_publish_before_claim_clear_recovers", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		f.enable(t, "lost_check", "rev1")
		if err := f.cron.Ensure(context.Background(), []scheduler.Schedule{{Type: "lost_check", Name: "nightly", Cron: "0 3 * * *", Key: "nightly", DefRev: "rev1"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		f.timers.before = func(op, key string, revision uint64) error {
			if op == "update" && key == "cron.lost_check.nightly" && revision == 2 {
				return errInjected // acknowledged publication, then crash before clearing the claim
			}
			return nil
		}
		if err := f.cron.ScanOnce(context.Background()); !errors.Is(err, errInjected) {
			t.Fatalf("claim-clear failure = %v, want injected crash", err)
		}
		f.timers.before = nil
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatalf("recovery after claim-clear crash: %v", err)
		}
		calls := f.publisher.Calls()
		if len(calls) != 2 || calls[0].Publication.MsgID != calls[1].Publication.MsgID {
			t.Fatalf("post-publication recovery changed the fixed due ID: %+v", calls)
		}
		if len(f.publisher.Accepted()) != 1 {
			t.Fatal("post-publication recovery was not suppressed inside the duplicate window")
		}
		stored, err := f.timers.Get(context.Background(), "cron.lost_check.nightly")
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(stored.Value, &fields); err != nil {
			t.Fatal(err)
		}
		if _, exists := fields["publishing"]; exists {
			t.Fatalf("completed recurring record retained its in-flight marker: %s", stored.Value)
		}
	})

	t.Run("Newer_missed_instant_coalesces_unpublished_claim", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		f.enable(t, "lost_check", "rev1")
		if err := f.cron.Ensure(context.Background(), []scheduler.Schedule{{Type: "lost_check", Name: "nightly", Cron: "0 3 * * *", Key: "nightly", DefRev: "rev1"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		f.publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			if call == 1 {
				return false, errInjected
			}
			return true, nil
		}
		if err := f.cron.ScanOnce(context.Background()); !errors.Is(err, errInjected) {
			t.Fatal("expected the first nightly claim to remain unpublished")
		}
		f.clock.Advance(24 * time.Hour)
		if acquired, err := f.scheduler.Lease().Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("next-day lease reacquisition: %v %v", acquired, err)
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		accepted := f.publisher.Accepted()
		if len(accepted) != 1 || accepted[0].MsgID != "cron:lost_check:nightly:1767409200000" {
			t.Fatalf("unpublished old claim was not coalesced into the latest night: %+v", accepted)
		}
	})

	t.Run("Two_hosts_recover_one_inflight_claim", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		f.enable(t, "lost_check", "rev1")
		if err := f.cron.Ensure(context.Background(), []scheduler.Schedule{{Type: "lost_check", Name: "nightly", Cron: "0 3 * * *", Key: "nightly", DefRev: "rev1"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		defer func() {
			select {
			case <-releaseFirst:
			default:
				close(releaseFirst)
			}
		}()
		f.publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			if call == 1 {
				close(firstStarted)
				select {
				case <-releaseFirst:
				case <-time.After(2 * time.Second):
					return false, errors.New("timed out waiting for competing host")
				}
			}
			return true, nil
		}
		hostADone := make(chan error, 1)
		go func() { hostADone <- f.cron.ScanOnce(context.Background()) }()
		select {
		case <-firstStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("host A did not reach its in-flight publication")
		}
		value, err := json.Marshal(scheduler.LeaseValue{Holder: "host-b", Epoch: 2, Until: f.clock.Now().Add(15 * time.Second)})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.locks.Put(context.Background(), "scheduler", value); err != nil {
			t.Fatal(err)
		}
		hostB := newTestScheduler(t, "host-b", f.timers, f.locks, f.publisher, f.clock)
		cronB, err := scheduler.NewCron(scheduler.CronConfig{Timers: f.timers, Catalog: f.catalog, Registry: f.registry,
			Publisher: f.publisher, Lease: hostB.Lease(), Now: f.clock.Now})
		if err != nil {
			t.Fatal(err)
		}
		if acquired, err := hostB.Lease().Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("host B acquire during in-flight publication: %v %v", acquired, err)
		}
		if err := cronB.ScanOnce(context.Background()); err != nil && !errors.Is(err, scheduler.ErrLeaseLost) {
			t.Fatalf("host B recovery: %v", err)
		}
		close(releaseFirst)
		select {
		case err := <-hostADone:
			if err != nil && !errors.Is(err, scheduler.ErrLeaseLost) {
				t.Fatalf("host A completion: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("host A did not finish its in-flight publication")
		}
		calls := f.publisher.Calls()
		if len(calls) != 2 || calls[0].Publication.MsgID != calls[1].Publication.MsgID || len(f.publisher.Accepted()) != 1 {
			t.Fatalf("competing recovery did not deduplicate the claimed event: %+v", calls)
		}
		stored, err := f.timers.Get(context.Background(), "cron.lost_check.nightly")
		if err != nil {
			t.Fatal(err)
		}
		var record scheduler.CronRecord
		if err := json.Unmarshal(stored.Value, &record); err != nil {
			t.Fatal(err)
		}
		if record.Publishing {
			t.Fatal("competing hosts left the recurring claim in flight")
		}
	})

	t.Run("Handover_after_last_due_claim_does_not_lose_event", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		f.enable(t, "lost_check", "rev1")
		if err := f.cron.Ensure(context.Background(), []scheduler.Schedule{{Type: "lost_check", Name: "nightly", Cron: "0 3 * * *", Key: "nightly", DefRev: "rev1"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		f.timers.after = func(op, key string) {
			if op != "update" || key != "cron.lost_check.nightly" {
				return
			}
			f.timers.after = nil
			value, err := json.Marshal(scheduler.LeaseValue{Holder: "host-b", Epoch: 2, Until: f.clock.Now().Add(15 * time.Second)})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.locks.Put(context.Background(), "scheduler", value); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.cron.ScanOnce(context.Background()); err != nil && !errors.Is(err, scheduler.ErrLeaseLost) {
			t.Fatalf("handover during recurring claim: %v", err)
		}
		hostB := newTestScheduler(t, "host-b", f.timers, f.locks, f.publisher, f.clock)
		cronB, err := scheduler.NewCron(scheduler.CronConfig{Timers: f.timers, Catalog: f.catalog, Registry: f.registry,
			Publisher: f.publisher, Lease: hostB.Lease(), Now: f.clock.Now})
		if err != nil {
			t.Fatal(err)
		}
		if acquired, err := hostB.Lease().Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("host B acquire after recurring claim: %v %v", acquired, err)
		}
		if err := cronB.ScanOnce(context.Background()); err != nil && !errors.Is(err, scheduler.ErrLeaseLost) {
			t.Fatalf("host B recurring recovery: %v", err)
		}
		accepted := f.publisher.Accepted()
		if len(accepted) != 1 || accepted[0].MsgID != "cron:lost_check:nightly:1767322800000" {
			t.Fatalf("handover lost or duplicated claimed recurring event: %+v", accepted)
		}
	})

	t.Run("Recurring_timer_does_not_inherit_scan_trace", func(t *testing.T) {
		f := newCronFixture(t, "host-a")
		f.enable(t, "lost_check", "rev1")
		if err := f.cron.Ensure(context.Background(), []scheduler.Schedule{{Type: "lost_check", Name: "nightly", Cron: "0 3 * * *", Key: "nightly", DefRev: "rev1"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.scheduler.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		ctx := bus.ContextWithTrace(context.Background(), bus.TraceContext{Traceparent: testTraceparent, Tracestate: "vendor=unrelated"})
		if err := f.cron.ScanOnce(ctx); err != nil {
			t.Fatal(err)
		}
		accepted := f.publisher.Accepted()
		if len(accepted) != 1 || accepted[0].Trace != (bus.TraceContext{}) {
			t.Fatalf("cron inherited an unrelated scheduler trace instead of starting a root: %+v", accepted)
		}
	})

	t.Run("Cron_validation_and_utc_minimum_period", func(t *testing.T) {
		for _, valid := range []string{"* * * * *", "*/5 * * * *", "17 */6 * * *", "0 3 29 feb *", "0 0 * * sun"} {
			if err := scheduler.ValidateCron(valid); err != nil {
				t.Errorf("valid cron %q rejected: %v", valid, err)
			}
		}
		for _, invalid := range []string{"", "* * * *", "* * * * * *", "@hourly", "60 * * * *", "* 24 * * *", "*/0 * * * *"} {
			if err := scheduler.ValidateCron(invalid); err == nil {
				t.Errorf("invalid cron %q accepted", invalid)
			}
		}
		due, err := scheduler.LatestCronDue("0 3 * * *", time.Date(2026, 1, 2, 3, 0, 0, 1, time.FixedZone("other", 3600)))
		if err != nil {
			t.Fatal(err)
		}
		if due.Location() != time.UTC {
			t.Fatal("cron due is not UTC")
		}
		largeStep := "5/9223372036854775807 * * * *"
		if err := scheduler.ValidateCron(largeStep); err != nil {
			t.Fatalf("positive cron step at the integer boundary was rejected: %v", err)
		}
		largeStepDue, err := scheduler.LatestCronDue(largeStep, time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		wantLargeStepDue := time.Date(2026, 1, 2, 2, 5, 0, 0, time.UTC)
		if !largeStepDue.Equal(wantLargeStepDue) {
			t.Fatalf("large cron step overflowed into negative minutes: due %s, want %s", largeStepDue, wantLargeStepDue)
		}
	})
}
