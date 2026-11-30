package main

import (
	"testing"
	"time"
)

// TestIF22CorePullFailureRateLimited checks the rule of P-114 (owner answer
// E-58, F-864 (d)) for WARN `core consumer pull failed`: the first transient
// failure is logged, the same error again only once the 60 s interval has
// passed since it was logged, a changed error at once, and after a pull that
// returned deliveries the next failure at once (the procedure loop's reset
// after a message).
func TestIF22CorePullFailureRateLimited(t *testing.T) {
	start := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	now := start
	limiter := pullErrorLimiter{interval: 60 * time.Second, now: func() time.Time { return now }}
	steps := []struct {
		at    time.Duration
		reset bool
		err   string
		want  bool
	}{
		{at: 0, err: "nats: connection closed", want: true},
		{at: 100 * time.Millisecond, err: "nats: connection closed", want: false},
		{at: 59 * time.Second, err: "nats: connection closed", want: false},
		{at: 59*time.Second + 100*time.Millisecond, err: "nats: timeout", want: true},
		{at: 60 * time.Second, err: "nats: timeout", want: false},
		{at: 119*time.Second + 100*time.Millisecond, err: "nats: timeout", want: true},
		{at: 119*time.Second + 200*time.Millisecond, reset: true},
		{at: 119*time.Second + 300*time.Millisecond, err: "nats: timeout", want: true},
	}
	for index, step := range steps {
		now = start.Add(step.at)
		if step.reset {
			limiter.reset()
			continue
		}
		if got := limiter.log(step.err); got != step.want {
			t.Fatalf("step %d at +%s error %q: logged=%v, want %v", index, step.at, step.err, got, step.want)
		}
	}
}
