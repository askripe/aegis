package effector

import "time"

// RetryDelay computes EFC-8's exponential delay, Retry-After floor and both
// caps. A zero return at not_after deliberately causes an expiring redelivery.
func RetryDelay(failure *Error, attempt int, retry Retry, now, notAfter time.Time) (time.Duration, bool) {
	if failure == nil || (failure.Class != ClassTransient && failure.Class != ClassTimeout) {
		return 0, false
	}
	if attempt < 1 {
		attempt = 1
	}
	delay := retry.Backoff
	if delay < 0 {
		delay = 0
	}
	capDelay := retry.BackoffMax
	if capDelay < 0 {
		capDelay = 0
	}
	if failure.FixedDelay > 0 {
		delay = failure.FixedDelay
	} else {
		for n := 1; n < attempt && delay < capDelay; n++ {
			if delay > capDelay/2 {
				delay = capDelay
				break
			}
			delay *= 2
		}
	}
	if failure.RetryAfter > delay {
		delay = failure.RetryAfter
	}
	if delay > capDelay {
		delay = capDelay
	}
	if !notAfter.IsZero() {
		remaining := notAfter.Sub(now)
		if remaining < 0 {
			remaining = 0
		}
		if delay > remaining {
			delay = remaining
		}
	}
	return delay, true
}

// GraceDelay returns the unshortened remainder of a post-send visibility lag.
func GraceDelay(sentAt time.Time, grace time.Duration, now time.Time) time.Duration {
	remaining := sentAt.Add(grace).Sub(now)
	if remaining < 0 {
		return 0
	}
	return remaining
}
