package store

import (
	"testing"
	"time"
)

func TestSTR5ServerClockMonotonicEstimate(t *testing.T) {
	current := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	clock := NewServerClock()
	clock.now = func() time.Time { return current }
	first := current.Add(-time.Minute)
	clock.Observe(first)
	current = current.Add(5 * time.Second)
	if got, want := clock.Now(), first.Add(5*time.Second); !got.Equal(want) {
		t.Fatalf("Now = %v, want %v", got, want)
	}
	clock.Observe(first.Add(-time.Hour))
	current = current.Add(5 * time.Second)
	if got, want := clock.Now(), first.Add(10*time.Second); !got.Equal(want) {
		t.Fatalf("older observation moved clock: Now = %v, want %v", got, want)
	}
	second := first.Add(30 * time.Second)
	clock.Observe(second)
	if got, want := clock.Now(), second; !got.Equal(want) {
		t.Fatalf("new observation: Now = %v, want %v", got, want)
	}
	clock.Observe(time.Time{})
	if got := clock.Now(); !got.Equal(second) {
		t.Fatalf("zero observation changed clock to %v", got)
	}
	var nilClock *ServerClock
	if got := nilClock.Now(); got.IsZero() {
		t.Fatal("nil clock returned zero time")
	}
}

func TestSTR5ServerClockLivenessBoundaries(t *testing.T) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	clock := NewServerClock()
	clock.now = func() time.Time { return now }
	clock.Observe(now)
	for _, tc := range []struct {
		name    string
		written time.Time
		ttl     time.Duration
		alive   bool
	}{
		{"fresh", now, time.Minute, true},
		{"inside", now.Add(-59 * time.Second), time.Minute, true},
		{"exact_boundary", now.Add(-time.Minute), time.Minute, false},
		{"expired", now.Add(-61 * time.Second), time.Minute, false},
		{"future_writer", now.Add(time.Second), time.Minute, false},
		{"zero_timestamp", time.Time{}, time.Minute, false},
		{"zero_ttl", now, 0, false},
		{"negative_ttl", now, -time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := clock.Alive(tc.written, tc.ttl); got != tc.alive {
				t.Fatalf("Alive(%v, %v) = %v, want %v", tc.written, tc.ttl, got, tc.alive)
			}
		})
	}
}
