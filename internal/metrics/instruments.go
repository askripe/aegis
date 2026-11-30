package metrics

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// UpstreamStatusClass maps one call outcome to the closed OBS-9 label set.
func UpstreamStatusClass(status int, err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if err != nil {
		return "error"
	}
	switch {
	case status == http.StatusTooManyRequests:
		return "429"
	case status >= 200 && status <= 299:
		return "2xx"
	case status >= 300 && status <= 399:
		return "3xx"
	case status >= 400 && status <= 499:
		return "4xx"
	case status >= 500 && status <= 599:
		return "5xx"
	default:
		return "error"
	}
}

// ObserveUpstream records one external call and its bounded status class.
func (r *Registry) ObserveUpstream(target, op string, status int, err error, duration time.Duration) bool {
	if duration < 0 {
		return false
	}
	return r.Observe(UpstreamRequestDuration, duration.Seconds(), target, op, UpstreamStatusClass(status, err))
}

// ObserveHookAge converts the carried millisecond acceptance timestamp to
// seconds and clamps negative cross-process clock differences to zero.
func (r *Registry) ObserveHookAge(kind, unit string, acceptedMS, finishedMS int64) bool {
	if finishedMS < acceptedMS {
		finishedMS = acceptedMS
	}
	return r.Observe(HookAge, float64(finishedMS-acceptedMS)/1000, kind, unit)
}

// ObserveHookFinal records a process-final or effector-final hook event.
func (r *Registry) ObserveHookFinal(source, unit string, acceptedMS, finalMS int64) bool {
	if finalMS < acceptedMS {
		finalMS = acceptedMS
	}
	return r.Observe(HookFinal, float64(finalMS-acceptedMS)/1000, source, unit)
}

// ObserveQueueWait uses the original publication and first-delivery timestamps.
// Callers must retain those first-delivery metadata values on redelivery.
func (r *Registry) ObserveQueueWait(kind, consumer string, published, firstDelivered time.Time) bool {
	if firstDelivered.Before(published) {
		firstDelivered = published
	}
	return r.Observe(QueueWait, firstDelivered.Sub(published).Seconds(), kind, consumer)
}
