package scheduler_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

func TestSCH_1_DurableTimers(t *testing.T) {
	t.Run("Timer_armed_twice", func(t *testing.T) {
		clock := newFakeClock()
		timers := newMemoryStore(clock.Now)
		first := mustDomainTimer(t, "pid-1", "ticket", "repeat", 3, clock.Now().Add(time.Minute)).WithTrace(bus.TraceContext{Traceparent: testTraceparent, Tracestate: "vendor=first"})
		first.Headers = map[string]string{"Aegis-Hook-At": "first"}
		second := mustDomainTimer(t, "pid-1", "ticket", "repeat", 3, clock.Now().Add(2*time.Minute)).WithTrace(bus.TraceContext{Traceparent: "00-11111111111111111111111111111111-2222222222222222-01", Tracestate: "vendor=second"})
		second.Headers = map[string]string{"Aegis-Hook-At": "second"}
		if err := scheduler.ArmPending(context.Background(), timers, first); err != nil {
			t.Fatal(err)
		}
		if err := scheduler.ArmPending(context.Background(), timers, second); err != nil {
			t.Fatal(err)
		}
		entries, err := timers.List(context.Background(), "t.")
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 {
			t.Fatalf("got %d timer keys, want one", len(entries))
		}
		var got scheduler.Timer
		if err := json.Unmarshal(entries[0].Value, &got); err != nil {
			t.Fatal(err)
		}
		if !got.Due.Equal(first.Due) || string(got.Data) != string(first.Data) || got.Traceparent != first.Traceparent || got.Tracestate != first.Tracestate || got.Headers["Aegis-Hook-At"] != "first" {
			t.Fatalf("second arm replaced first value: got %+v want %+v", got, first)
		}
		if got.Subject != "aegis.timer.ticket" || got.MsgID != "timer:"+effectrt.TimerID("pid-1", "repeat", 3) {
			t.Fatalf("wrong durable timer identity: %+v", got)
		}
	})

	t.Run("Deterministic_identity_and_cancel_replay", func(t *testing.T) {
		// The vectors are the first 40 hex characters of sha256sum over the
		// UTF-8 text "<pid>\n<name>\n<gen>", computed outside Go; they are
		// asserted on effectrt.TimerID, the id function the binary's runtime
		// calls for domain timers (armNamedTimer) and slot deadlines (F-308).
		const want = "94f571244e1781d5614a3a2d47e8074b967f8776"
		if got := effectrt.TimerID("pid", "repeat", 42); len(got) != 40 || got != want {
			t.Fatalf("timer ID = %q, want independent SHA-256 vector %s", got, want)
		}
		const wantSlot = "1c441fdc6bba15dcf9be266cd733d0982abdb8da"
		if got := effectrt.TimerID("pid", "slot:q", 2); got != wantSlot {
			t.Fatalf("slot deadline timer ID = %q, want independent SHA-256 vector %s", got, wantSlot)
		}
		clock := newFakeClock()
		timers := newMemoryStore(clock.Now)
		timer := mustDomainTimer(t, "pid", "ticket", "repeat", 42, clock.Now().Add(time.Minute))
		if err := scheduler.ArmPending(context.Background(), timers, timer); err != nil {
			t.Fatal(err)
		}
		id := effectrt.TimerID("pid", "repeat", 42)
		if err := scheduler.CancelPending(context.Background(), timers, id); err != nil {
			t.Fatal(err)
		}
		if err := scheduler.CancelPending(context.Background(), timers, id); err != nil {
			t.Fatal(err)
		}
		if _, err := timers.Get(context.Background(), scheduler.Key(id)); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("cancel left timer readable: %v", err)
		}
	})
}

func TestSCH_2_LeaderLease(t *testing.T) {
	t.Run("Leader_host_killed", func(t *testing.T) {
		clock := newFakeClock()
		locks := newMemoryStore(clock.Now)
		timers := newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		seed(t, locks, "scheduler", scheduler.LeaseValue{Holder: "host-a", Epoch: 7, Until: clock.Now().Add(15 * time.Second)})
		clock.Advance(15 * time.Second)
		overdue := mustDomainTimer(t, "pid", "ticket", "repeat", 1, clock.Now().Add(-time.Second))
		if err := scheduler.ArmPending(context.Background(), timers, overdue); err != nil {
			t.Fatal(err)
		}
		hostB := newTestScheduler(t, "host-b", timers, locks, publisher, clock)
		acquired, err := hostB.Acquire(context.Background())
		if err != nil || !acquired {
			t.Fatalf("host B did not acquire expired lease: %v %v", acquired, err)
		}
		_, epoch, held := hostB.Lease().Snapshot()
		if !held || epoch != 8 {
			t.Fatalf("host B epoch = %d held=%v, want 8/true", epoch, held)
		}
		if len(publisher.Accepted()) != 1 {
			t.Fatalf("overdue timer publications = %d, want 1", len(publisher.Accepted()))
		}
		if _, err := timers.Get(context.Background(), scheduler.Key(strings.TrimPrefix(overdue.MsgID, "timer:"))); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("fired timer remains: %v", err)
		}
	})

	t.Run("Partitioned_leader", func(t *testing.T) {
		clock := newFakeClock()
		locks := newMemoryStore(clock.Now)
		timers := newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		hostA := newTestScheduler(t, "host-a", timers, locks, publisher, clock)
		if acquired, err := hostA.Lease().Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("initial acquire: %v %v", acquired, err)
		}
		locks.before = func(op, key string, revision uint64) error {
			if op == "update" && key == "scheduler" {
				return errInjected
			}
			return nil
		}
		if held, err := hostA.Lease().Renew(context.Background()); err == nil || held {
			t.Fatalf("failed renewal did not self-fence: held=%v err=%v", held, err)
		}
		clock.Advance(11 * time.Second)
		timer := mustDomainTimer(t, "pid", "ticket", "repeat", 1, clock.Now())
		if err := scheduler.ArmPending(context.Background(), timers, timer); err != nil {
			t.Fatal(err)
		}
		if err := hostA.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Calls()) != 0 {
			t.Fatal("partitioned leader fired a timer")
		}
		locks.before = nil
		if acquired, err := hostA.Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("host A did not reacquire: %v %v", acquired, err)
		}
		if len(publisher.Accepted()) != 1 {
			t.Fatal("host did not fire after holding the lease again")
		}
	})

	t.Run("Server_clock_is_mandatory", func(t *testing.T) {
		clock := newFakeClock()
		locks := newMemoryStore(clock.Now)
		if _, err := scheduler.NewLease(scheduler.LeaseConfig{Store: locks, Key: "scheduler", Holder: "host-a", Now: clock.Now}); err == nil {
			t.Fatal("lease silently fell back to holder wall clock for server expiry")
		}
	})

	t.Run("Expiry_uses_server_revision_not_skewed_until", func(t *testing.T) {
		serverClock := newFakeClock()
		holderClock := newFakeClock()
		holderClock.Advance(20 * time.Minute)
		locks := newMemoryStore(serverClock.Now)
		leaseA, err := scheduler.NewLease(scheduler.LeaseConfig{Store: locks, Key: "scheduler", Holder: "host-a", Now: holderClock.Now, ServerNow: serverClock.Now})
		if err != nil {
			t.Fatal(err)
		}
		if acquired, err := leaseA.Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("skewed holder acquire: %v %v", acquired, err)
		}
		leaseB, err := scheduler.NewLease(scheduler.LeaseConfig{Store: locks, Key: "scheduler", Holder: "host-b", Now: serverClock.Now, ServerNow: serverClock.Now})
		if err != nil {
			t.Fatal(err)
		}
		serverClock.Advance(15 * time.Second)
		if acquired, err := leaseB.Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("server-expired lease was kept alive by skewed until: %v %v", acquired, err)
		}
		_, epoch, _ := leaseB.Snapshot()
		if epoch != 2 {
			t.Fatalf("server-time takeover epoch = %d, want 2", epoch)
		}
	})

	t.Run("Two_thirds_boundary_and_revision_conditioned_release", func(t *testing.T) {
		clock := newFakeClock()
		locks := newMemoryStore(clock.Now)
		lease, err := scheduler.NewLease(scheduler.LeaseConfig{Store: locks, Key: "scheduler", Holder: "a", Now: clock.Now, ServerNow: clock.Now})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := lease.Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		clock.Advance(10 * time.Second)
		if !lease.Held() {
			t.Fatal("lease self-fenced at exactly two-thirds instead of after it")
		}
		clock.Advance(time.Nanosecond)
		if lease.Held() {
			t.Fatal("lease remained held after two-thirds")
		}
		if err := lease.Release(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := locks.Get(context.Background(), "scheduler"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("release did not delete held revision: %v", err)
		}
	})

	t.Run("Initial_scan_failure_releases_lease", func(t *testing.T) {
		clock := newFakeClock()
		locks, timers := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			return false, errInjected
		}
		host := newTestScheduler(t, "host-a", timers, locks, publisher, clock)
		timer := mustDomainTimer(t, "pid", "ticket", "repeat", 1, clock.Now())
		if err := scheduler.ArmPending(context.Background(), timers, timer); err != nil {
			t.Fatal(err)
		}
		if err := host.Run(context.Background()); !errors.Is(err, errInjected) {
			t.Fatalf("initial scan failure = %v, want injected publication error", err)
		}
		if _, err := locks.Get(context.Background(), "scheduler"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("scheduler stopped after initial scan failure without releasing its lease: %v", err)
		}
	})
}

func TestSCH_3_Firing(t *testing.T) {
	t.Run("Crash_between_publish_and_delete", func(t *testing.T) {
		clock := newFakeClock()
		locks, timers := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		hostA := newTestScheduler(t, "host-a", timers, locks, publisher, clock)
		if _, err := hostA.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		timer := mustDomainTimer(t, "pid", "ticket", "repeat", 1, clock.Now())
		if err := scheduler.ArmPending(context.Background(), timers, timer); err != nil {
			t.Fatal(err)
		}
		timers.before = func(op, key string, revision uint64) error {
			if op == "delete" {
				return errInjected
			}
			return nil
		}
		if err := hostA.ScanOnce(context.Background()); err == nil {
			t.Fatal("expected crash between publish and delete")
		}
		timers.before = nil
		if err := hostA.Lease().Release(context.Background()); err != nil {
			t.Fatal(err)
		}
		hostB := newTestScheduler(t, "host-b", timers, locks, publisher, clock)
		if acquired, err := hostB.Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("second host acquire: %v %v", acquired, err)
		}
		calls := publisher.Calls()
		if len(calls) != 2 || calls[0].Publication.MsgID != timer.MsgID || calls[1].Publication.MsgID != timer.MsgID {
			t.Fatalf("retry did not reuse fixed ID: %+v", calls)
		}
		if len(publisher.Accepted()) != 1 {
			t.Fatal("stream duplicate window did not suppress handover repeat")
		}
		if _, err := timers.Get(context.Background(), scheduler.Key(effectrt.TimerID("pid", "repeat", 1))); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("second host did not delete timer: %v", err)
		}
	})

	t.Run("Competing_delete_after_publication_is_benign", func(t *testing.T) {
		clock := newFakeClock()
		locks, timers := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		host := newTestScheduler(t, "host-a", timers, locks, publisher, clock)
		if _, err := host.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		timer := mustDomainTimer(t, "pid", "ticket", "repeat", 1, clock.Now())
		if err := scheduler.ArmPending(context.Background(), timers, timer); err != nil {
			t.Fatal(err)
		}
		key := scheduler.Key(effectrt.TimerID("pid", "repeat", 1))
		timers.before = func(op, candidate string, revision uint64) error {
			if op != "delete" || candidate != key {
				return nil
			}
			timers.before = nil
			if err := timers.Delete(context.Background(), key, revision); err != nil {
				t.Fatalf("competing delete: %v", err)
			}
			return store.ErrRevision
		}
		if err := host.ScanOnce(context.Background()); err != nil {
			t.Fatalf("competing delete after publication returned %v, want benign success", err)
		}
		if _, err := timers.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("competing delete left timer readable: %v", err)
		}
		if calls := publisher.Calls(); len(calls) != 1 || calls[0].Publication.MsgID != timer.MsgID {
			t.Fatalf("competing delete changed publication count or identity: %+v", calls)
		}
		if accepted := publisher.Accepted(); len(accepted) != 1 || accepted[0].MsgID != timer.MsgID {
			t.Fatalf("competing delete duplicated or lost publication: %+v", accepted)
		}
	})

	t.Run("Replacement_after_publication_is_a_real_conflict", func(t *testing.T) {
		clock := newFakeClock()
		locks, timers := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		host := newTestScheduler(t, "host-a", timers, locks, publisher, clock)
		if _, err := host.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		timer := mustDomainTimer(t, "pid", "ticket", "repeat", 1, clock.Now())
		if err := scheduler.ArmPending(context.Background(), timers, timer); err != nil {
			t.Fatal(err)
		}
		key := scheduler.Key(effectrt.TimerID("pid", "repeat", 1))
		replacement := timer
		replacement.Data = []byte(`{"replacement":true}`)
		value, err := json.Marshal(replacement)
		if err != nil {
			t.Fatal(err)
		}
		timers.before = func(op, candidate string, revision uint64) error {
			if op != "delete" || candidate != key {
				return nil
			}
			timers.before = nil
			if _, err := timers.Put(context.Background(), key, value); err != nil {
				t.Fatalf("replace timer before conditioned delete: %v", err)
			}
			return store.ErrRevision
		}
		if err := host.ScanOnce(context.Background()); !errors.Is(err, store.ErrRevision) {
			t.Fatalf("present replacement after publication returned %v, want ErrRevision", err)
		}
		stored, err := timers.Get(context.Background(), key)
		if err != nil {
			t.Fatalf("replacement was deleted: %v", err)
		}
		if string(stored.Value) != string(value) {
			t.Fatalf("stored replacement = %s, want %s", stored.Value, value)
		}
		if err := host.ScanOnce(context.Background()); err != nil {
			t.Fatalf("replay at replacement revision: %v", err)
		}
		calls := publisher.Calls()
		if len(calls) != 2 || calls[0].Publication.MsgID != timer.MsgID || calls[1].Publication.MsgID != timer.MsgID {
			t.Fatalf("conflict replay changed the fixed publication identity: %+v", calls)
		}
		if accepted := publisher.Accepted(); len(accepted) != 1 || accepted[0].MsgID != timer.MsgID {
			t.Fatalf("conflict replay produced duplicate accepted publications: %+v", accepted)
		}
		if _, err := timers.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("replay did not delete replacement at its fresh revision: %v", err)
		}
	})

	t.Run("Due_boundary_and_lease_loss_before_delete", func(t *testing.T) {
		clock := newFakeClock()
		locks, timers := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		host := newTestScheduler(t, "host-a", timers, locks, publisher, clock)
		if _, err := host.Lease().Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		timer := mustDomainTimer(t, "pid", "ticket", "repeat", 1, clock.Now().Add(time.Nanosecond))
		if err := scheduler.ArmPending(context.Background(), timers, timer); err != nil {
			t.Fatal(err)
		}
		if err := host.ScanOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(publisher.Calls()) != 0 {
			t.Fatal("timer fired one nanosecond before due")
		}
		clock.Advance(time.Nanosecond)
		publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			_, err := locks.Put(context.Background(), "scheduler", []byte(`{"holder":"host-b","epoch":9,"until":"2026-01-02T03:00:15Z"}`))
			return true, err
		}
		if err := host.ScanOnce(context.Background()); !errors.Is(err, scheduler.ErrLeaseLost) {
			t.Fatalf("lease handover after publish returned %v, want ErrLeaseLost", err)
		}
		if len(publisher.Calls()) != 1 {
			t.Fatalf("due timer publications = %d, want one before fencing stopped work", len(publisher.Calls()))
		}
		if _, err := timers.Get(context.Background(), scheduler.Key(effectrt.TimerID("pid", "repeat", 1))); err != nil {
			t.Fatalf("stale leader deleted timer after losing fence: %v", err)
		}
		if host.Lease().Held() {
			t.Fatal("host remained leader after fence revision changed")
		}
	})

	t.Run("Arming_trace_survives_scheduler_restart", func(t *testing.T) {
		clock := newFakeClock()
		locks, timers := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		trace := bus.TraceContext{Traceparent: testTraceparent, Tracestate: "vendor=timer"}
		timer := mustDomainTimer(t, "pid", "ticket", "snooze", 3, clock.Now())
		timer.Headers = map[string]string{"Aegis-Hook-At": "12345"}
		armingCtx := bus.ContextWithTrace(context.Background(), trace)
		if err := scheduler.ArmPending(armingCtx, timers, timer); err != nil {
			t.Fatal(err)
		}
		stored, err := timers.Get(context.Background(), scheduler.Key(effectrt.TimerID("pid", "snooze", 3)))
		if err != nil {
			t.Fatal(err)
		}
		var durable map[string]json.RawMessage
		if err := json.Unmarshal(stored.Value, &durable); err != nil {
			t.Fatal(err)
		}
		if string(durable["traceparent"]) != `"`+testTraceparent+`"` || string(durable["tracestate"]) != `"vendor=timer"` {
			t.Fatalf("one-shot timer did not persist its arming trace: %s", stored.Value)
		}
		// A different host with no arming context fires the durable record.
		hostB := newTestScheduler(t, "host-b", timers, locks, publisher, clock)
		if acquired, err := hostB.Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("replacement host acquire: %v %v", acquired, err)
		}
		accepted := publisher.Accepted()
		if len(accepted) != 1 || accepted[0].Trace != trace || accepted[0].Headers["Aegis-Hook-At"] != "12345" {
			t.Fatalf("replacement scheduler lost deferred headers: %+v", accepted)
		}
		if _, exists := accepted[0].Headers["traceparent"]; exists {
			t.Fatal("persisted traceparent was passed as an application header override")
		}
	})
}

func TestSCH_7_MissedAdvisories(t *testing.T) {
	t.Run("Bridge_was_down", func(t *testing.T) {
		// No advisory handler ever ran: the durable deadline itself is the
		// backstop, and the leader fires the overdue slot deadline at acquisition.
		clock := newFakeClock()
		locks, timers := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		deadline := clock.Now().Add(-time.Second)
		stored := mustDomainTimer(t, "pid", "ticket", "slot:q", 4, deadline)
		if err := scheduler.ArmPending(context.Background(), timers, stored); err != nil {
			t.Fatal(err)
		}
		host := newTestScheduler(t, "host-a", timers, locks, publisher, clock)
		if acquired, err := host.Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("acquire with missed advisories: %v %v", acquired, err)
		}
		accepted := publisher.Accepted()
		if len(accepted) != 1 || accepted[0].MsgID != stored.MsgID || accepted[0].Subject != "aegis.timer.ticket" {
			t.Fatalf("durable deadline was not fired while the bridge was down: %+v", accepted)
		}
	})
}

func TestSCH_8_NoDelayedMessageDependency(t *testing.T) {
	t.Run("Server_lacks_message_scheduling", func(t *testing.T) {
		clock := newFakeClock()
		locks, timers := newMemoryStore(clock.Now), newMemoryStore(clock.Now)
		publisher := newFakePublisher(clock.Now)
		publisher.hook = func(call int, publication bus.Publication) (bool, error) {
			for _, forbidden := range []string{"Nats-Schedule", "Nats-Msg-TTL", "Delay", "Deliver-At"} {
				if _, exists := publication.Headers[forbidden]; exists {
					t.Fatalf("scheduler used delayed-message header %s", forbidden)
				}
			}
			if publication.MsgID == "" {
				t.Fatal("ordinary acknowledged publication lacks fixed timer ID")
			}
			if publication.Headers["Aegis-Hook-At"] != "12345" {
				t.Fatal("scheduler dropped safe deferred metadata while filtering scheduling headers")
			}
			return true, nil
		}
		host := newTestScheduler(t, "host-a", timers, locks, publisher, clock)
		timer := mustDomainTimer(t, "pid", "ticket", "repeat", 1, clock.Now())
		timer.Headers = map[string]string{"Nats-Schedule": "at:2030-01-01T00:00:00Z", "Nats-Msg-TTL": "1h", "Delay": "10s", "Deliver-At": "tomorrow", "Aegis-Hook-At": "12345"}
		if err := scheduler.ArmPending(context.Background(), timers, timer); err != nil {
			t.Fatal(err)
		}
		if acquired, err := host.Acquire(context.Background()); err != nil || !acquired {
			t.Fatalf("acquire on server without scheduling: %v %v", acquired, err)
		}
		if len(publisher.Accepted()) != 1 {
			t.Fatal("timer did not fire through ordinary scheduler publication")
		}
	})
}
