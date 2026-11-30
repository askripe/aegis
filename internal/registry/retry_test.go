package registry

import (
	"testing"
	"time"
)

func TestRetryFromLimitsDefaultsMaxAttempts(t *testing.T) {
	retry := retryFromLimits(Limits{Backoff: NewDuration(3 * time.Second), BackoffMax: NewDuration(90 * time.Second)})
	if retry.MaxAttempts != 5 || retry.Backoff != 3*time.Second || retry.BackoffMax != 90*time.Second {
		t.Fatalf("retry = %#v, want default max_attempts 5 with explicit backoff", retry)
	}
}

func TestRetryFromLimitsPreservesExplicitBackoffZero(t *testing.T) {
	retry := retryFromLimits(Limits{MaxAttempts: 7})
	if retry.MaxAttempts != 7 || retry.Backoff != 0 || retry.BackoffMax != 0 {
		t.Fatalf("retry = %#v, want max_attempts 7 with explicit zero backoff", retry)
	}
}
