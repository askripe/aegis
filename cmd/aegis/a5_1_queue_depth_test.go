package main

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/natsx"
)

// TestF1043QueueDepthReaderRecheckPath checks RLM-9 and EFC-19. Only a live delivery of the
// operation's own durable is subtracted from NumAckPending.
func TestF1043QueueDepthReaderRecheckPath(t *testing.T) {
	clock := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	counter := &fakeConsumerCounter{count: []natsx.ConsumerCount{{Consumer: "eff-youtrack-comment", AckPending: 5}}}
	reader := newQueueDepthReader(counter, "AEGIS", "youtrack")
	reader.now = func() time.Time { return clock }
	if ahead, at, ok := reader.Ahead(context.Background(), "comment", false); !ok || ahead != 5 || !at.Equal(clock) {
		t.Fatalf("recheck read = %d %s %t, want 5 at %s", ahead, at, ok, clock)
	}
	if ahead, _, ok := reader.Ahead(context.Background(), "comment", true); !ok || ahead != 4 || counter.reads != 1 {
		t.Fatalf("ordinary read from the cache = %d %t after %d reads, want 4 and one read", ahead, ok, counter.reads)
	}
	counter.count = []natsx.ConsumerCount{{Consumer: "eff-youtrack-set_state", AckPending: 0}}
	if ahead, _, ok := reader.Ahead(context.Background(), "set_state", false); !ok || ahead != 0 {
		t.Fatalf("an empty consumer on the recheck path = %d %t, want 0", ahead, ok)
	}
	if ahead, _, ok := reader.Ahead(context.Background(), "set_state", true); !ok || ahead != 0 {
		t.Fatalf("an empty consumer on the ordinary path = %d %t, want 0", ahead, ok)
	}
}
