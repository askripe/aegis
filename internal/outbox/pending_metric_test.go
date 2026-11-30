package outbox_test

import (
	"context"
	"testing"

	"github.com/askripe/aegis/internal/outbox"
)

func TestOBS12_OutboxPendingAfterEachSweep(t *testing.T) {
	clock := newFakeClock()
	entries, data, locks := newMemoryStore(clock.Now), newMemoryStore(clock.Now), newMemoryStore(clock.Now)
	publisher := newFakePublisher(clock.Now)
	present := standardStage("ticket_created.T1")
	present.Guard = &outbox.Guard{Store: "data", Key: "link.present", Member: "ticket", Equals: "T1"}
	stageEntry(t, entries, clock, present)
	if _, err := data.Create(context.Background(), "link.present", []byte(`{"ticket":"T1"}`)); err != nil {
		t.Fatal(err)
	}
	guarded := standardStage("ticket_created.T2")
	guarded.MsgID = "event:ticket_created.T2"
	guarded.Guard = &outbox.Guard{Store: "data", Key: "link.absent", Member: "ticket", Equals: "T2"}
	stageEntry(t, entries, clock, guarded)
	var reported []int
	sweeper, err := outbox.NewSweeper(outbox.SweeperConfig{Outbox: entries, Data: data, Locks: locks, Publisher: publisher,
		Holder: "host-a", Now: clock.Now, ServerNow: clock.Now, Pending: func(count int) { reported = append(reported, count) }})
	if err != nil {
		t.Fatal(err)
	}
	if acquired, err := sweeper.Acquire(context.Background()); err != nil || !acquired {
		t.Fatalf("acquire = %v %v", acquired, err)
	}
	if len(publisher.Accepted()) != 1 {
		t.Fatalf("published = %d, want the unguarded entry only", len(publisher.Accepted()))
	}
	if len(reported) != 1 || reported[0] != 1 {
		t.Fatalf("pending reports = %v, want [1] for the deferred guarded entry", reported)
	}
	if _, err := data.Create(context.Background(), "link.absent", []byte(`{"ticket":"T2"}`)); err != nil {
		t.Fatal(err)
	}
	if err := sweeper.SweepOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reported) != 2 || reported[1] != 0 {
		t.Fatalf("pending reports = %v, want [1 0] after the guard holds", reported)
	}
	if err := sweeper.Lease().Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := sweeper.SweepOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reported) != 2 {
		t.Fatalf("a host without the lease reported %v", reported)
	}
}

func TestOBS12_OutboxSweepWithoutPendingCallback(t *testing.T) {
	clock := newFakeClock()
	entries, data, locks := newMemoryStore(clock.Now), newMemoryStore(clock.Now), newMemoryStore(clock.Now)
	stageEntry(t, entries, clock, standardStage("ticket_created.T1"))
	sweeper, err := outbox.NewSweeper(outbox.SweeperConfig{Outbox: entries, Data: data, Locks: locks, Publisher: newFakePublisher(clock.Now),
		Holder: "host-a", Now: clock.Now, ServerNow: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	if acquired, err := sweeper.Acquire(context.Background()); err != nil || !acquired {
		t.Fatalf("acquire = %v %v", acquired, err)
	}
}
