package metrics

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestOBS9_D24_HookFinalFromCarriedHeaders checks aegis_hook_final_seconds:
// one observation per final event with the carried source and the unit of the
// emitter, in seconds from the carried acceptance time, with the 300 s bucket
// of OBS-14; an event without the hook headers is not observed.
func TestOBS9_D24_HookFinalFromCarriedHeaders(t *testing.T) {
	registry := newTestRegistry(t, 0)
	role := registry.Role("host")
	accepted := time.UnixMilli(1_800_000_000_000)
	role.HookFinal("alertmanager", "link", "1800000000000", accepted.Add(4*time.Minute))
	role.HookFinal("youtrack", "youtrack.comment", "1800000000000", accepted.Add(2*time.Second))
	role.HookFinal("youtrack", "youtrack.comment", "1800000000000", accepted.Add(-time.Second))
	role.HookFinal("", "link", "1800000000000", accepted)
	role.HookFinal("alertmanager", "link", "", accepted)
	role.HookFinal("alertmanager", "link", "not-a-number", accepted)
	role.HookFinal("alertmanager", "link", "0", accepted)
	role.HookFinal("invented", "link", "1800000000000", accepted)
	var nilRole *Role
	nilRole.HookFinal("alertmanager", "link", "1800000000000", accepted)

	expectValue(t, registry, HookFinal, map[string]string{"source": "alertmanager", "unit": "link"}, 1)
	expectValue(t, registry, HookFinal, map[string]string{"source": "youtrack", "unit": "youtrack.comment"}, 2)
	expectValue(t, registry, HookFinal, map[string]string{"source": "other", "unit": "link"}, 1)
	family := gatherFamilies(t, registry)[HookFinal]
	for _, metric := range family.GetMetric() {
		labels := labelsOf(metric)
		histogram := metric.GetHistogram()
		switch {
		case labels["source"] == "alertmanager":
			if histogram.GetSampleSum() != 240 {
				t.Fatalf("alertmanager hook final sum = %v, want 240", histogram.GetSampleSum())
			}
			found := false
			for _, bucket := range histogram.GetBucket() {
				if bucket.GetUpperBound() == 300 {
					found = true
					if bucket.GetCumulativeCount() != 1 {
						t.Fatalf("240 s must fall in the 300 s bucket: %v", bucket)
					}
				}
				if bucket.GetUpperBound() == 120 && bucket.GetCumulativeCount() != 0 {
					t.Fatalf("240 s must not fall in the 120 s bucket: %v", bucket)
				}
			}
			if !found {
				t.Fatal("aegis_hook_final_seconds has no 300 s bucket (OBS-14)")
			}
		case labels["source"] == "youtrack":
			// A final event before the carried acceptance time (clock skew
			// between hosts) is clamped to zero.
			if histogram.GetSampleSum() != 2 {
				t.Fatalf("youtrack hook final sum = %v, want 2", histogram.GetSampleSum())
			}
		}
	}
}

// TestOBS12_D24_WaitingSlotsFromInfoCache checks aegis_waiting_slots{type}:
// set from the cached aegis_proc scan, unknown types summed under other, a
// type no longer reported removed, and a failed or invalid refresh keeping
// the last good values.
func TestOBS12_D24_WaitingSlotsFromInfoCache(t *testing.T) {
	registry := newTestRegistry(t, 0)
	var next Snapshot
	var fail error
	cache, err := NewInfoCache(registry, func(context.Context) (Snapshot, error) {
		return next, fail
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	next = Snapshot{WaitingSlots: []WaitingSlotsInfo{
		{Type: "link", Slots: 3}, {Type: "enrich", Slots: 0},
		{Type: "invented_a", Slots: 2}, {Type: "invented_b", Slots: 5},
	}}
	if err := cache.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	expectValue(t, registry, WaitingSlots, map[string]string{"type": "link"}, 3)
	expectValue(t, registry, WaitingSlots, map[string]string{"type": "enrich"}, 0)
	expectValue(t, registry, WaitingSlots, map[string]string{"type": "other"}, 7)
	if got := cache.Snapshot().WaitingSlots; len(got) != 4 {
		t.Fatalf("cached waiting slots = %+v", got)
	}

	next = Snapshot{WaitingSlots: []WaitingSlotsInfo{{Type: "link", Slots: 1}}}
	if err := cache.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	expectValue(t, registry, WaitingSlots, map[string]string{"type": "link"}, 1)
	expectAbsent(t, registry, WaitingSlots, map[string]string{"type": "enrich"})
	expectAbsent(t, registry, WaitingSlots, map[string]string{"type": "other"})

	next = Snapshot{WaitingSlots: []WaitingSlotsInfo{{Type: "link", Slots: -1}}}
	if err := cache.Refresh(context.Background()); err == nil {
		t.Fatal("a negative waiting slot count must fail the refresh")
	}
	fail = errors.New("NATS unavailable")
	next = Snapshot{}
	if err := cache.Refresh(context.Background()); err == nil {
		t.Fatal("a failing provider must fail the refresh")
	}
	expectValue(t, registry, WaitingSlots, map[string]string{"type": "link"}, 1)

	fail = nil
	next = Snapshot{}
	if err := cache.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	expectAbsent(t, registry, WaitingSlots, map[string]string{"type": "link"})
}
