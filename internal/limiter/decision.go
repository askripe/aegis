package limiter

import (
	"context"
	"math"
	"time"
)

// DecisionKind is the effector action required after an acquire attempt.
type DecisionKind string

const (
	DecisionGranted DecisionKind = "granted"
	DecisionHold    DecisionKind = "hold"
	DecisionDefer   DecisionKind = "defer"
	DecisionExpired DecisionKind = "expired"
	DecisionRetry   DecisionKind = "retry"
	DecisionFailed  DecisionKind = "failed"
)

// Decision contains all settlement fields the effector needs. Delay is a
// NakDelay for defer/retry and zero otherwise. A defer decision carries the
// successfully persisted record; no negative acknowledgement may precede it.
type Decision struct {
	Kind             DecisionKind
	Delay            time.Duration
	Status           string
	Class            string
	Code             string
	ExpectedStart    time.Time
	Attempt          int
	Deferral         *DeferRecord
	AccountingFailed bool
}

// Decide applies the normative priority: hold, expiration, defer, then EFC-8
// transient handling. now and ExpectedStart use the same corrected clock.
func Decide(request AcquireRequest, deferRecord DeferRecord, refusal Refusal, now time.Time) Decision {
	limits := request.Limits.WithDefaults()
	attempt := EffectiveAttempt(request.NumDelivered, deferRecord)
	decision := Decision{ExpectedStart: refusal.ExpectedStart, Attempt: attempt}
	if decision.ExpectedStart.IsZero() {
		decision.ExpectedStart = now.Add(refusal.Wait)
	}
	attemptDeadline := request.AttemptDeadline
	if attemptDeadline.IsZero() && limits.AttemptTimeout > 0 {
		attemptDeadline = now.Add(limits.AttemptTimeout)
	}
	room := !attemptDeadline.IsZero() && attemptDeadline.Sub(now) >= refusal.Wait+limits.CallBound
	if refusal.Wait <= limits.HoldMax && room {
		decision.Kind = DecisionHold
		return decision
	}
	if !request.NotAfter.IsZero() && decision.ExpectedStart.After(request.NotAfter) {
		decision.Kind = DecisionExpired
		decision.Status = "expired"
		decision.Class = "expired"
		decision.Code = "wait_exceeds_deadline"
		return decision
	}
	if deferRecord.Count < limits.DeferMax {
		decision.Kind = DecisionDefer
		decision.Delay = refusal.Wait
		return decision
	}
	return retryDecision(request, deferRecord, refusal, now)
}

func retryDecision(request AcquireRequest, deferRecord DeferRecord, refusal Refusal, now time.Time) Decision {
	limits := request.Limits.WithDefaults()
	attempt := EffectiveAttempt(request.NumDelivered, deferRecord)
	decision := Decision{ExpectedStart: refusal.ExpectedStart, Attempt: attempt, Class: "transient", Code: "rate_limited"}
	if attempt >= limits.MaxAttempts {
		decision.Kind = DecisionFailed
		decision.Status = "failed"
		return decision
	}
	decision.Kind = DecisionRetry
	decision.Delay = retryBackoff(limits.Backoff, limits.BackoffMax, attempt, refusal.Wait)
	decision.ExpectedStart = now.Add(decision.Delay)
	if !request.NotAfter.IsZero() {
		remaining := request.NotAfter.Sub(now)
		if remaining < 0 {
			remaining = 0
		}
		if decision.Delay > remaining {
			decision.Delay = remaining
			decision.ExpectedStart = request.NotAfter
		}
	}
	return decision
}

func retryBackoff(backoff, backoffMax time.Duration, attempt int, retryAfter time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := backoff
	if attempt > 1 && backoff > 0 {
		shift := attempt - 1
		if shift >= 62 || backoff > time.Duration(math.MaxInt64>>(min(shift, 62))) {
			delay = time.Duration(math.MaxInt64)
		} else {
			delay = backoff << shift
		}
	}
	if backoffMax > 0 && delay > backoffMax {
		delay = backoffMax
	}
	if retryAfter > delay {
		delay = retryAfter
	}
	if backoffMax > 0 && delay > backoffMax {
		delay = backoffMax
	}
	return delay
}

// FailedAccountingDecision maps a failed defer/lock/reconcile accounting write
// to the required transient retry. Prior recorded deferrals still subtract from
// NumDelivered; only the unrecorded current delivery consumes an attempt.
func FailedAccountingDecision(request AcquireRequest, record DeferRecord, code string, now time.Time) Decision {
	decision := retryDecision(request, record, Refusal{Reason: ReasonLocalLimit}, now)
	decision.Code = code
	decision.AccountingFailed = true
	return decision
}

// HandleRefusal persists deferrals, applies bounded defer jitter and emits any
// eligible waiting signal before returning the settlement decision. A failed
// defer write becomes transient/rate_limited and deliberately consumes an
// attempt instead of pretending the deferral was recorded.
func (l *Limiter) HandleRefusal(ctx context.Context, request AcquireRequest, result AcquireResult, waiting *WaitingInput) (AcquireResult, error) {
	if result.Refusal == nil || result.Decision.Kind == DecisionGranted || result.Decision.Kind == DecisionHold {
		return result, nil
	}
	if result.Decision.Kind == DecisionDefer {
		record, err := l.RecordLimiterDeferral(ctx, request.CommandID, request.Limits.WithDefaults().DeferMax, result.Refusal.Reservation, result.Refusal.Key)
		if err != nil {
			result.Decision = retryDecision(request, result.Accounting, *result.Refusal, l.correctedNow())
			result.Decision.AccountingFailed = true
		} else {
			result.Decision.Deferral = &record
			jitter := l.deferJitter(result.Refusal.Wait)
			maximum := minDuration(result.Refusal.Wait/10, 2*time.Second)
			if jitter < 0 {
				jitter = 0
			}
			if jitter > maximum {
				jitter = maximum
			}
			result.Decision.Delay = result.Refusal.Wait + jitter
			result.Decision.ExpectedStart = l.correctedNow().Add(result.Decision.Delay)
			l.metricObserve(MetricWait, result.Refusal.Key, result.Decision.Delay.Seconds())
		}
	}
	if waiting != nil {
		input := *waiting
		input.Reason = result.Refusal.Reason
		input.LimiterKeys = result.Refusal.Keys
		input.ExpectedStart = result.Decision.ExpectedStart
		input.NumDelivered = request.NumDelivered
		input.Policy = result.Refusal.Policy
		input.Kind = result.Decision.Kind
		if result.Decision.Deferral != nil {
			input.Deferrals = result.Decision.Deferral.Count
		}
		l.EmitWaiting(ctx, input)
	}
	return result, nil
}
