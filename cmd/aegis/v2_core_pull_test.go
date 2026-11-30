package main

import (
	"testing"
	"time"
)

// TestIF22CorePullFailureRateLimited checks transient pull logging under IF-24 and IF-22. The
// first failure and a changed error are logged immediately. Identical errors are throttled for 60
// seconds; a pull with deliveries resets that throttle.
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
