package limiter

import (
	"context"
	"strconv"
	"testing"
	"time"
)

// TestF979WaitingSignalDedupEndsWithTheDelivery proves F-979: the
// per-delivery deduplication entry of EmitWaiting is removed when the
// inserting delivery ends, so the table returns to its previous size after
// many command ids; a later delivery's entry is not removed by an earlier
// delivery's end, and the deduplication inside one delivery still holds.
func TestF979WaitingSignalDedupEndsWithTheDelivery(t *testing.T) {
	clock := newFakeClock()
	l, publisher, _ := newTestLimiter(t, newMemoryStore(clock.Now), newMemoryStore(clock.Now), clock, testManifest(MustPolicy("youtrack.write", 2, 4)))
	before := l.TrackedSignalDeliveries()
	const commands = 200
	for i := 0; i < commands; i++ {
		input := testWaitingInput(clock, "cmd-"+strconv.Itoa(i))
		input.Reason = ReasonLocalLimit
		input.LimiterKeys = []string{"youtrack.write"}
		input.ExpectedStart = clock.Now().Add(10 * time.Second)
		if !l.EmitWaiting(context.Background(), input) {
			t.Fatalf("signal %d was not published", i)
		}
		if l.EmitWaiting(context.Background(), input) {
			t.Fatalf("signal %d was published twice in one delivery", i)
		}
	}
	if got := l.TrackedSignalDeliveries(); got != before+commands {
		t.Fatalf("tracked deliveries = %d, want %d while the deliveries run", got, before+commands)
	}
	for i := 0; i < commands; i++ {
		l.ForgetDelivery("cmd-"+strconv.Itoa(i), 1)
	}
	if got := l.TrackedSignalDeliveries(); got != before {
		t.Fatalf("tracked deliveries = %d after the deliveries ended, want %d", got, before)
	}
	if got := len(publisher.Messages()); got != commands {
		t.Fatalf("published signals = %d, want %d", got, commands)
	}

	later := testWaitingInput(clock, "cmd-later")
	later.Reason = ReasonLocalLimit
	later.LimiterKeys = []string{"youtrack.write"}
	later.NumDelivered = 2
	later.ExpectedStart = clock.Now().Add(10 * time.Second)
	if !l.EmitWaiting(context.Background(), later) {
		t.Fatal("later delivery signal was not published")
	}
	l.ForgetDelivery("cmd-later", 1)
	if got := l.TrackedSignalDeliveries(); got != before+1 {
		t.Fatalf("an earlier delivery's end removed the entry of delivery 2: tracked=%d", got)
	}
	l.ForgetDelivery("cmd-later", 2)
	if got := l.TrackedSignalDeliveries(); got != before {
		t.Fatalf("tracked deliveries = %d, want %d", got, before)
	}
}
