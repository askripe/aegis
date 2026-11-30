package limiter

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/askripe/aegis/internal/store"
)

var errReservationGone = errors.New("limiter: reservation already consumed")

// LoadDefer reads defer.<cmd_id>. An absent record is the canonical zero value
// at revision zero; transport and malformed-record errors are not hidden.
func (l *Limiter) LoadDefer(ctx context.Context, commandID string) (DeferRecord, uint64, error) {
	if commandID == "" {
		return DeferRecord{}, 0, fmt.Errorf("%w: empty command id", ErrInvalidRecord)
	}
	if l.effectsStore == nil {
		return NewDeferRecord(), 0, nil
	}
	callCtx, cancel := l.storeContext(ctx)
	entry, err := l.effectsStore.Get(callCtx, DeferRecordPrefix+commandID)
	cancel()
	if errors.Is(err, store.ErrNotFound) {
		return NewDeferRecord(), 0, nil
	}
	if err != nil {
		return DeferRecord{}, 0, err
	}
	record, err := decodeDefer(entry.Value)
	if err != nil {
		return DeferRecord{}, 0, err
	}
	return record, entry.Revision, nil
}

// RecordLimiterDeferral persists count and any reservation before the caller
// negatively acknowledges the delivery. The bound is checked again under CAS.
func (l *Limiter) RecordLimiterDeferral(ctx context.Context, commandID string, deferMax int, reservation *Reservation, refusingKey ...string) (DeferRecord, error) {
	if len(refusingKey) > 1 {
		return DeferRecord{}, fmt.Errorf("%w: multiple refusing keys for one deferral", ErrInvalidPolicy)
	}
	if deferMax < 0 || deferMax > 5 {
		return DeferRecord{}, fmt.Errorf("%w: defer_max %d", ErrInvalidPolicy, deferMax)
	}
	var result DeferRecord
	err := l.mutateDefer(ctx, commandID, func(record *DeferRecord) error {
		if record.Count >= deferMax {
			return fmt.Errorf("%w: limiter deferral budget exhausted", ErrInvalidRecord)
		}
		record.Count++
		if reservation != nil {
			if err := ValidateKey(reservation.Key); err != nil {
				return err
			}
			for _, existing := range record.Reservations {
				if existing.Key == reservation.Key {
					return fmt.Errorf("%w: reservation already exists for %s", ErrInvalidRecord, reservation.Key)
				}
			}
			record.Reservations = append(record.Reservations, *reservation)
		}
		return nil
	}, &result)
	if err == nil {
		key := ""
		if reservation != nil {
			key = reservation.Key
		} else if len(refusingKey) == 1 {
			key = refusingKey[0]
		}
		l.metricAdd(MetricDeferrals, key, "", 1)
	}
	return result, err
}

// RecordLockDeferral increments lock_count without consuming an attempt. Its
// failure must be handled as transient/lock_busy by the effector.
func (l *Limiter) RecordLockDeferral(ctx context.Context, commandID string) (DeferRecord, error) {
	var result DeferRecord
	err := l.mutateDefer(ctx, commandID, func(record *DeferRecord) error {
		record.LockCount++
		return nil
	}, &result)
	return result, err
}

// DeferLock records a lock deferral before its delayed negative acknowledgement.
// A failed write becomes transient/lock_busy and consumes the current attempt.
func (l *Limiter) DeferLock(ctx context.Context, request AcquireRequest, current DeferRecord) Decision {
	limits := request.Limits.WithDefaults()
	if limits.LockMax > 0 && current.LockCount >= limits.LockMax {
		return Decision{Kind: DecisionFailed, Status: "failed", Class: "transient", Code: "lock_busy", ExpectedStart: l.correctedNow(), Attempt: EffectiveAttempt(request.NumDelivered, current)}
	}
	updated, err := l.RecordLockDeferral(ctx, request.CommandID)
	if err != nil {
		return FailedAccountingDecision(request, current, "lock_busy", l.correctedNow())
	}
	now := l.correctedNow()
	return Decision{Kind: DecisionDefer, Delay: 2 * time.Second, Class: "transient", Code: "lock_busy", ExpectedStart: now.Add(2 * time.Second), Attempt: EffectiveAttempt(request.NumDelivered, current), Deferral: &updated}
}

// RecordReconcile increments the count of sent-found grace, reconciliation and
// repeat deliveries, none of which consume normal attempts.
func (l *Limiter) RecordReconcile(ctx context.Context, commandID string) (DeferRecord, error) {
	var result DeferRecord
	err := l.mutateDefer(ctx, commandID, func(record *DeferRecord) error {
		record.ReconcileCount++
		return nil
	}, &result)
	return result, err
}

func (l *Limiter) mutateDefer(ctx context.Context, commandID string, mutate func(*DeferRecord) error, result *DeferRecord) error {
	if l.effectsStore == nil {
		return errors.New("limiter: effects store is not configured")
	}
	for try := 1; try <= MaxAcquireTries; try++ {
		record, revision, err := l.LoadDefer(ctx, commandID)
		if err != nil {
			return err
		}
		if err := mutate(&record); err != nil {
			return err
		}
		if err := record.Validate(); err != nil {
			return err
		}
		data, err := encodeRecord(record)
		if err != nil {
			return err
		}
		callCtx, cancel := l.storeContext(ctx)
		if revision == 0 {
			_, err = l.effectsStore.Create(callCtx, DeferRecordPrefix+commandID, data)
		} else {
			_, err = l.effectsStore.Update(callCtx, DeferRecordPrefix+commandID, data, revision)
		}
		cancel()
		if err == nil {
			if result != nil {
				*result = record
			}
			return nil
		}
		if !isConflict(err) {
			return err
		}
		if try == MaxAcquireTries {
			return fmt.Errorf("limiter: defer CAS contention: %w", err)
		}
		if err := l.sleep(ctx, l.casJitter(try)); err != nil {
			return err
		}
	}
	return nil
}

// consumeReservation finds the command's reservation for key. found is true
// even when it is not ready or is paused, preventing a second competing acquire.
// A ready, unblocked reservation is removed by CAS before its token is granted.
func (l *Limiter) consumeReservation(ctx context.Context, commandID, key string, n int, policy Policy) (token *Token, refusal *Refusal, found bool, err error) {
	for try := 1; try <= MaxAcquireTries; try++ {
		record, _, err := l.LoadDefer(ctx, commandID)
		if err != nil {
			return nil, nil, false, err
		}
		var reservation *Reservation
		for i := range record.Reservations {
			if record.Reservations[i].Key == key {
				copy := record.Reservations[i]
				reservation = &copy
				break
			}
		}
		if reservation == nil {
			return nil, nil, false, nil
		}
		if reservation.N != n {
			return nil, nil, true, fmt.Errorf("%w: reservation token count changed for %s", ErrInvalidRecord, key)
		}
		now := l.correctedNow()
		if now.UnixMilli() < reservation.ReadyAtMS {
			wait := time.Duration(reservation.ReadyAtMS-now.UnixMilli()) * time.Millisecond
			return nil, newRefusal(key, ReasonLocalLimit, wait, now, policy, false), true, nil
		}
		snapshot, degraded, err := l.readShared(ctx, key, policy)
		if err != nil {
			return nil, nil, true, err
		}
		blockUntil := snapshot.record.BlockUntilMS
		if degraded {
			state := l.stateFor(key)
			state.mu.Lock()
			blockUntil = state.local.blockUntilMS
			state.mu.Unlock()
		}
		now = l.correctedNow()
		if blockUntil > now.UnixMilli() {
			wait := time.Duration(blockUntil-now.UnixMilli()) * time.Millisecond
			return nil, newRefusal(key, ReasonUpstreamPause, wait, now, policy, degraded), true, nil
		}
		var updated DeferRecord
		err = l.mutateDefer(ctx, commandID, func(current *DeferRecord) error {
			for i, candidate := range current.Reservations {
				if candidate == *reservation {
					current.Reservations = append(current.Reservations[:i], current.Reservations[i+1:]...)
					if current.Reservations == nil {
						current.Reservations = []Reservation{}
					}
					return nil
				}
			}
			return errReservationGone
		}, &updated)
		if errors.Is(err, errReservationGone) {
			// Another delivery consumed the reservation after this delivery read it.
			// Never turn that race into an ordinary acquire for the same command.
			return nil, newRefusal(key, ReasonContention, 50*time.Millisecond, l.correctedNow(), policy, degraded), true, nil
		}
		if err != nil {
			return nil, nil, true, err
		}
		l.metricAdd(MetricTokensGranted, key, "", float64(n))
		return &Token{Key: key, N: n, Reservation: true, degraded: degraded}, nil, true, nil
	}
	return nil, nil, true, errors.New("limiter: reservation CAS retries exhausted")
}
