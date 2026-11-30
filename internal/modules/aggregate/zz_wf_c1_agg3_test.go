package aggregate

import (
	"strings"
	"testing"
	"time"
)

// This file pins the AGG-3 count trigger on the aggregate engine: an item that
// brings the open batch to max_items, with no flush in flight and the gap
// passed, flushes at once. TestAGG3 covers leading, merge-while-waiting and
// min_gap; TestAGG6 covers the byte trigger and its overflow path.

func TestAGG3CountTriggerFlushesAtOnce(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t, func(settings map[string]any) {
		setTestFamily(settings, "count_test", "yt_slices", map[string]any{"max_items": 2})
	})
	issue := r.unique("ITI-count-")
	// First item opens the batch: no flush command yet, only the window timer
	// that is not due for another ten seconds.
	first := r.add(r.item("count_test", issue, "count:1", "one"))
	requireNoCommands(t, first)
	if !r.timerArmed("flush") {
		t.Fatal("the first item did not arm the window flush timer")
	}
	// No flush is in flight and no flush has ever run, so the gap has passed.
	// The second item reaches max_items well before the window: one flush fires
	// at once, driven by the count and not by the timer.
	r.advance(time.Second)
	second := r.add(r.item("count_test", issue, "count:2", "two"))
	command := requireOneCommand(t, second, "youtrack.comment")
	if !strings.Contains(command.Args["text"].(string), "one") || !strings.Contains(command.Args["text"].(string), "two") {
		t.Fatalf("count-trigger flush lost an item: %q", command.Args["text"])
	}
	if r.now.Sub(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)) >= 10*time.Second {
		t.Fatalf("the flush waited for the window instead of the count: %s", r.now)
	}
	if !strings.Contains(r.logs.String(), "flush_size") {
		t.Fatalf("count-trigger flush note absent: %s", r.logs.String())
	}
	record := r.record("count_test:" + issue)
	if got := len(inFlightItems(record)); got != 2 {
		t.Fatalf("flush in flight holds %d items, want the whole batch", got)
	}
	if got := len(openItems(record)); got != 0 {
		t.Fatalf("open batch still holds %d items", got)
	}
}
