package limiter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
)

const (
	ReasonLocalLimit    = "local_limit"
	ReasonUpstreamPause = "upstream_pause"
	ReasonContention    = "contention"
	ReasonConcurrency   = "concurrency"
)

// KeyRequest asks for N tokens from one concrete limiter key. N defaults to 1.
type KeyRequest struct {
	Key string
	N   int
}

// Token is a held grant. Reservation is true when the token was claimed by an
// earlier deferral and consumed once from defer.<cmd_id> on this delivery.
type Token struct {
	Key         string
	N           int
	Reservation bool
	degraded    bool
}

// Grant contains all tokens obtained for one upstream request. Release returns
// them only when the request was not sent; never release after an upstream call.
type Grant struct {
	Tokens   []Token
	Degraded bool
}

// Refusal describes why an upstream request cannot start yet.
type Refusal struct {
	Key           string
	Keys          []string
	Reason        string
	Wait          time.Duration
	ExpectedStart time.Time
	Policy        Policy
	Degraded      bool
	Reservation   *Reservation
}

// AcquireRequest describes all keys needed before sent.<cmd_id> may be created.
// Delivery fields let the limiter reserve only when RLM-5 will actually defer.
type AcquireRequest struct {
	CommandID       string
	Keys            []KeyRequest
	Limits          OperationLimits
	NotAfter        time.Time
	AttemptDeadline time.Time
	NumDelivered    uint64
}

// AcquireResult contains either a complete grant or a refusal and its RLM-5
// decision. Earlier-key tokens are returned best effort on every refusal/error.
type AcquireResult struct {
	Grant      *Grant
	Refusal    *Refusal
	Decision   Decision
	Accounting DeferRecord
}

type sharedSnapshot struct {
	record   BucketRecord
	revision uint64
	exists   bool
}

// SetTelemetry installs the role's tracing runtime before the limiter starts.
// It is the wiring point of cmd/aegis for the limiter.acquire span (OBS-6).
func (l *Limiter) SetTelemetry(trace *telemetry.Telemetry) {
	l.trace = trace
}

// Acquire obtains every requested key in order inside one limiter.acquire span
// of this target (OBS-6). It never sleeps for a hold and never acknowledges a
// delivery; use AcquireHeld for in-delivery holds.
func (l *Limiter) Acquire(ctx context.Context, request AcquireRequest) (AcquireResult, error) {
	if l.trace == nil {
		return l.acquire(ctx, request)
	}
	spec := telemetry.LimiterAcquire(l.target)
	spec.CmdID = request.CommandID
	spanCtx, span := l.trace.StartSpan(ctx, spec)
	result, err := l.acquire(spanCtx, request)
	if err != nil {
		telemetry.Finish(span, "error", "", "", true)
	} else if result.Refusal != nil {
		telemetry.Finish(span, result.Refusal.Reason, "", "", false)
	} else {
		telemetry.Finish(span, "granted", "", "", false)
	}
	return result, err
}

func (l *Limiter) acquire(ctx context.Context, request AcquireRequest) (AcquireResult, error) {
	if len(request.Keys) == 0 {
		return AcquireResult{}, fmt.Errorf("%w: operation has no limiter keys", ErrInvalidPolicy)
	}
	if err := request.Limits.Validate(); err != nil {
		return AcquireResult{}, err
	}
	request.Limits = request.Limits.WithDefaults()
	deferRecord := NewDeferRecord()
	var err error
	if request.CommandID != "" && l.effectsStore != nil {
		deferRecord, _, err = l.LoadDefer(ctx, request.CommandID)
		if err != nil {
			return AcquireResult{}, err
		}
	}
	grant := &Grant{Tokens: make([]Token, 0, len(request.Keys))}
	for _, keyRequest := range request.Keys {
		if keyRequest.N == 0 {
			keyRequest.N = 1
		}
		if keyRequest.N < 1 || keyRequest.N > 1000 {
			l.returnBestEffort(grant)
			return AcquireResult{}, fmt.Errorf("%w: token count %d outside 1..1000", ErrInvalidPolicy, keyRequest.N)
		}
		policy, err := l.policyFor(keyRequest.Key)
		if err != nil {
			l.returnBestEffort(grant)
			return AcquireResult{}, err
		}
		// A reservation is made only for a local_limit whose actual wait the
		// delivery rules classify as a deferral, never for a hold or expiration.
		reserve := func(wait time.Duration) bool {
			now := l.correctedNow()
			probe := Refusal{Key: keyRequest.Key, Keys: []string{keyRequest.Key}, Reason: ReasonLocalLimit, Wait: wait, ExpectedStart: now.Add(wait), Policy: policy}
			return Decide(request, deferRecord, probe, now).Kind == DecisionDefer
		}
		token, refusal, reservation, err := l.acquireOne(ctx, request.CommandID, keyRequest.Key, keyRequest.N, policy, reserve)
		if err != nil {
			l.returnBestEffort(grant)
			return AcquireResult{}, err
		}
		if refusal != nil {
			refusal.Reservation = reservation
			l.metricAdd(MetricRefusals, refusal.Key, refusal.Reason, 1)
			l.returnBestEffort(grant)
			decision := Decide(request, deferRecord, *refusal, l.correctedNow())
			return AcquireResult{Refusal: refusal, Decision: decision, Accounting: deferRecord}, nil
		}
		grant.Tokens = append(grant.Tokens, *token)
		grant.Degraded = grant.Degraded || token.degraded
	}
	return AcquireResult{Grant: grant, Decision: Decision{Kind: DecisionGranted}, Accounting: deferRecord}, nil
}

// AcquireHeld performs RLM-5 short holds, sending InProgress through progress
// at AckWait/3 intervals and acquiring again after each computed wait. Non-hold
// decisions are persisted/settled through HandleRefusal. Sent records are never
// created by this package.
func (l *Limiter) AcquireHeld(ctx context.Context, request AcquireRequest, progress func(context.Context) error, waiting *WaitingInput) (AcquireResult, error) {
	for {
		result, err := l.Acquire(ctx, request)
		if err != nil {
			return result, err
		}
		if result.Refusal == nil || result.Decision.Kind != DecisionHold {
			return l.HandleRefusal(ctx, request, result, waiting)
		}
		l.metricAdd(MetricHolds, result.Refusal.Key, "", 1)
		l.metricObserve(MetricWait, result.Refusal.Key, result.Refusal.Wait.Seconds())
		if waiting != nil {
			input := *waiting
			input.Reason = result.Refusal.Reason
			input.LimiterKeys = result.Refusal.Keys
			input.ExpectedStart = result.Refusal.ExpectedStart
			input.NumDelivered = request.NumDelivered
			input.Policy = result.Refusal.Policy
			input.Kind = DecisionHold
			l.EmitWaiting(ctx, input)
		}
		if err := l.holdSleep(ctx, request.Limits, result.Refusal.Wait, progress); err != nil {
			return AcquireResult{}, err
		}
	}
}

func (l *Limiter) holdSleep(ctx context.Context, limits OperationLimits, wait time.Duration, progress func(context.Context) error) error {
	if progress != nil {
		if err := progress(ctx); err != nil {
			return err
		}
	}
	interval := wait
	if limits.AttemptTimeout > 0 {
		// EFC-5 uses AckWait = attempt_timeout + 10s and heartbeats at
		// AckWait/3. Never sleep past that interval during a held delivery.
		interval = (limits.AttemptTimeout + 10*time.Second) / 3
	}
	remaining := wait
	for remaining > 0 {
		step := minDuration(remaining, interval)
		if err := l.sleep(ctx, step); err != nil {
			return err
		}
		remaining -= step
		if remaining > 0 && progress != nil {
			if err := progress(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (l *Limiter) acquireOne(ctx context.Context, commandID, key string, n int, policy Policy, reserve func(time.Duration) bool) (*Token, *Refusal, *Reservation, error) {
	if commandID != "" && l.effectsStore != nil {
		token, refusal, found, err := l.consumeReservation(ctx, commandID, key, n, policy)
		if err != nil || found {
			return token, refusal, nil, err
		}
	}
	return l.acquireSharedOrLocal(ctx, key, n, policy, reserve)
}

func (l *Limiter) acquireSharedOrLocal(ctx context.Context, key string, n int, policy Policy, reserve func(time.Duration) bool) (*Token, *Refusal, *Reservation, error) {
	for try := 1; try <= MaxAcquireTries; try++ {
		snapshot, degraded, err := l.readShared(ctx, key, policy)
		if err != nil {
			return nil, nil, nil, err
		}
		if degraded {
			token, refusal, reservation, err := l.acquireLocal(ctx, key, n, policy, reserve)
			return token, refusal, reservation, err
		}
		now := l.correctedNow()
		nowMS := now.UnixMilli()
		if nowMS < snapshot.record.TSMS {
			nowMS = snapshot.record.TSMS
			now = time.UnixMilli(nowMS)
		}
		record := cloneBucket(snapshot.record)
		if !snapshot.exists {
			record.TokensMilli = int64(policy.Burst) * 1000
			record.TSMS = nowMS
		}
		record.TokensMilli = refill(record.TokensMilli, record.TSMS, nowMS, policy)
		if record.BlockUntilMS > nowMS {
			wait := time.Duration(record.BlockUntilMS-nowMS) * time.Millisecond
			return nil, newRefusal(key, ReasonUpstreamPause, wait, now, policy, false), nil, nil
		}
		need := int64(n) * 1000
		if record.TokensMilli >= need {
			record.TokensMilli -= need
			record.TSMS = nowMS
			record.RateMilli = policy.RateMilli()
			record.Burst = policy.Burst
			record.Writer = l.instance
			if err := l.writeSnapshot(ctx, key, &record, snapshot); err != nil {
				if !isConflict(err) {
					if ctx.Err() != nil {
						return nil, nil, nil, context.Cause(ctx)
					}
					l.enterDegraded(key, policy, now)
					return l.acquireLocal(ctx, key, n, policy, reserve)
				}
				l.metricAdd(MetricCASConflicts, key, "", 1)
				if try == MaxAcquireTries {
					return nil, newRefusal(key, ReasonContention, 50*time.Millisecond, now, policy, false), nil, nil
				}
				if err := l.sleep(ctx, l.casJitter(try)); err != nil {
					return nil, nil, nil, err
				}
				continue
			}
			l.metricAdd(MetricTokensGranted, key, "", float64(n))
			return &Token{Key: key, N: n}, nil, nil, nil
		}

		wait := ceilWait(need-record.TokensMilli, policy.RateMilli())
		if reserve == nil || !reserve(wait) || record.TokensMilli-need < -int64(policy.ReserveMax)*1000 {
			return nil, newRefusal(key, ReasonLocalLimit, wait, now, policy, false), nil, nil
		}
		record.TokensMilli -= need
		record.TSMS = nowMS
		record.RateMilli = policy.RateMilli()
		record.Burst = policy.Burst
		record.Writer = l.instance
		reservationWait := ceilWait(-record.TokensMilli, policy.RateMilli())
		readyAt := now.Add(reservationWait)
		if err := l.writeSnapshot(ctx, key, &record, snapshot); err != nil {
			if !isConflict(err) {
				l.enterDegraded(key, policy, now)
				return l.acquireLocal(ctx, key, n, policy, reserve)
			}
			l.metricAdd(MetricCASConflicts, key, "", 1)
			if try == MaxAcquireTries {
				return nil, newRefusal(key, ReasonContention, 50*time.Millisecond, now, policy, false), nil, nil
			}
			if err := l.sleep(ctx, l.casJitter(try)); err != nil {
				return nil, nil, nil, err
			}
			continue
		}
		reservation := &Reservation{Key: key, N: n, ReadyAtMS: readyAt.UnixMilli()}
		refusal := newRefusal(key, ReasonLocalLimit, reservationWait, now, policy, false)
		return nil, refusal, reservation, nil
	}
	return nil, nil, nil, errors.New("limiter: unreachable acquire state")
}

func refill(tokensMilli, tsMS, nowMS int64, policy Policy) int64 {
	if nowMS <= tsMS {
		return minInt64(tokensMilli, int64(policy.Burst)*1000)
	}
	elapsed := nowMS - tsMS
	capacity := int64(policy.Burst) * 1000
	if tokensMilli >= capacity {
		return capacity
	}
	if elapsed > 0 && policy.RateMilli() > 0 && elapsed > (capacity-tokensMilli)*1000/policy.RateMilli()+1 {
		return capacity
	}
	increase := elapsed * policy.RateMilli() / 1000
	return minInt64(capacity, tokensMilli+increase)
}

func (l *Limiter) readShared(ctx context.Context, key string, policy Policy) (sharedSnapshot, bool, error) {
	callCtx, cancel := l.storeContext(ctx)
	entry, err := l.rateStore.Get(callCtx, RateRecordPrefix+key)
	cancel()
	now := l.correctedNow()
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		if ctx.Err() != nil {
			return sharedSnapshot{}, false, context.Cause(ctx)
		}
		l.enterDegraded(key, policy, now)
		return sharedSnapshot{}, true, nil
	}
	snapshot := sharedSnapshot{}
	if errors.Is(err, store.ErrNotFound) {
		snapshot.record = BucketRecord{V: 1, TokensMilli: int64(policy.Burst) * 1000, TSMS: now.UnixMilli(), RateMilli: policy.RateMilli(), Burst: policy.Burst, Writer: l.instance}
	} else {
		record, decodeErr := decodeBucket(entry.Value, policy)
		if decodeErr != nil {
			return sharedSnapshot{}, false, decodeErr
		}
		snapshot = sharedSnapshot{record: record, revision: entry.Revision, exists: true}
	}
	l.metricSet(MetricBlockUntil, key, float64(snapshot.record.BlockUntilMS)/1000)
	l.metricSet(MetricFillRatio, key, fillRatio(snapshot.record, now, policy))
	state := l.stateFor(key)
	state.mu.Lock()
	defer state.mu.Unlock()
	state.lastShared = bucketPointer(snapshot.record)
	if state.degraded {
		state.recoveryReads++
		if state.recoveryReads < 3 {
			return snapshot, true, nil
		}
		state.degraded = false
		state.recoveryReads = 0
		state.local.initialized = false
		l.metricSet(MetricDegraded, key, 0)
		return snapshot, false, nil
	}
	state.recoveryReads = 0
	return snapshot, false, nil
}

func (l *Limiter) writeSnapshot(ctx context.Context, key string, record *BucketRecord, snapshot sharedSnapshot) error {
	data, err := encodeRecord(record)
	if err != nil {
		return err
	}
	wallAtWrite := l.wallNow()
	callCtx, cancel := l.storeContext(ctx)
	var revision uint64
	if snapshot.exists {
		revision, err = l.rateStore.Update(callCtx, RateRecordPrefix+key, data, snapshot.revision)
	} else {
		revision, err = l.rateStore.Create(callCtx, RateRecordPrefix+key, data)
	}
	cancel()
	if err != nil {
		return err
	}
	l.observeOwnWrite(key, record.Writer, revision, wallAtWrite)
	return nil
}

// observeOwnWrite accepts only the exact revision and writer produced by this
// instance. A newer record, an old idle record, or another writer never becomes
// a clock sample.
func (l *Limiter) observeOwnWrite(key, writer string, revision uint64, wallAtWrite time.Time) {
	ctx, cancel := context.WithTimeout(context.Background(), StoreTimeout)
	entry, err := l.rateStore.Get(ctx, RateRecordPrefix+key)
	cancel()
	if err != nil || entry.Revision != revision {
		return
	}
	var envelope struct {
		Writer string `json:"writer"`
	}
	if err := json.Unmarshal(entry.Value, &envelope); err != nil || envelope.Writer != writer || writer != l.instance {
		return
	}
	sample := wallAtWrite.Sub(entry.Created)
	l.clockMu.Lock()
	if !l.skewMeasured {
		l.skew = sample
		l.skewMeasured = true
	} else {
		l.skew = time.Duration(0.8*float64(l.skew) + 0.2*float64(sample))
	}
	skew := l.skew
	l.clockMu.Unlock()
	l.metricSet(MetricClockSkew, "", skew.Seconds())
	l.logClockSkew(l.correctedNowNoLog(), key)
}

func (l *Limiter) correctedNowNoLog() time.Time {
	l.clockMu.RLock()
	skew := l.skew
	l.clockMu.RUnlock()
	return l.wallNow().Add(-skew)
}

func (l *Limiter) enterDegraded(key string, policy Policy, now time.Time) {
	state := l.stateFor(key)
	state.mu.Lock()
	defer state.mu.Unlock()
	state.recoveryReads = 0
	if !state.degraded {
		state.degraded = true
		n := l.replicaCountLocked(now)
		local := localBucket{initialized: true, tsMS: now.UnixMilli(), rateMilli: float64(policy.RateMilli()) / float64(n), burst: degradedBurst(policy.Burst, n)}
		if state.lastShared != nil {
			shared := cloneBucket(*state.lastShared)
			tokens := refill(shared.TokensMilli, shared.TSMS, now.UnixMilli(), policy)
			local.tokensMilli = float64(tokens) / float64(n)
			local.blockUntilMS = shared.BlockUntilMS
			local.blockReason = cloneString(shared.BlockReason)
		}
		if local.tokensMilli > float64(local.burst*1000) {
			local.tokensMilli = float64(local.burst * 1000)
		}
		state.local = local
	}
	l.metricSet(MetricDegraded, key, 1)
	if state.lastLog.IsZero() || now.Sub(state.lastLog) >= time.Minute {
		state.lastLog = now
		l.log.Warn("rate_degraded", "key", key)
	}
}

func (l *Limiter) replicaCountLocked(now time.Time) int {
	if l.registry != nil {
		count, refreshed, ok := l.registry.LiveInstances(l.target)
		if ok && count >= 1 && count <= 64 && now.Sub(refreshed) <= time.Minute && now.Sub(refreshed) >= -time.Minute {
			return count
		}
	}
	return l.replicasMax
}

func degradedBurst(burst, n int) int {
	value := burst / n
	if value < 1 {
		return 1
	}
	return value
}

func (l *Limiter) acquireLocal(ctx context.Context, key string, n int, policy Policy, reserve func(time.Duration) bool) (*Token, *Refusal, *Reservation, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, context.Cause(ctx)
	}
	now := l.correctedNow()
	state := l.stateFor(key)
	state.mu.Lock()
	if !state.degraded {
		state.mu.Unlock()
		return l.acquireSharedOrLocal(ctx, key, n, policy, reserve)
	}
	nReplicas := l.replicaCountLocked(now)
	local := &state.local
	if !local.initialized {
		local.initialized = true
		local.tsMS = now.UnixMilli()
	}
	local.rateMilli = float64(policy.RateMilli()) / float64(nReplicas)
	local.burst = degradedBurst(policy.Burst, nReplicas)
	nowMS := now.UnixMilli()
	if nowMS < local.tsMS {
		nowMS = local.tsMS
		now = time.UnixMilli(nowMS)
	}
	elapsed := nowMS - local.tsMS
	local.tokensMilli = math.Min(float64(local.burst*1000), local.tokensMilli+float64(elapsed)*local.rateMilli/1000)
	local.tsMS = nowMS
	if local.blockUntilMS > nowMS {
		wait := time.Duration(local.blockUntilMS-nowMS) * time.Millisecond
		state.mu.Unlock()
		return nil, newRefusal(key, ReasonUpstreamPause, wait, now, policy, true), nil, nil
	}
	need := float64(n * 1000)
	if local.tokensMilli >= need {
		local.tokensMilli -= need
		state.mu.Unlock()
		l.metricAdd(MetricTokensGranted, key, "", float64(n))
		return &Token{Key: key, N: n, degraded: true}, nil, nil, nil
	}
	deficit := need - local.tokensMilli
	wait := durationCeilFloat(deficit * 1000 / local.rateMilli)
	if reserve == nil || !reserve(wait) || local.tokensMilli-need < -float64(policy.ReserveMax*1000) {
		state.mu.Unlock()
		return nil, newRefusal(key, ReasonLocalLimit, wait, now, policy, true), nil, nil
	}
	local.tokensMilli -= need
	reservationWait := durationCeilFloat(-local.tokensMilli * 1000 / local.rateMilli)
	readyAt := now.Add(reservationWait)
	state.mu.Unlock()
	reservation := &Reservation{Key: key, N: n, ReadyAtMS: readyAt.UnixMilli()}
	return nil, newRefusal(key, ReasonLocalLimit, reservationWait, now, policy, true), reservation, nil
}

func durationCeilFloat(milliseconds float64) time.Duration {
	if milliseconds <= 0 {
		return 0
	}
	if milliseconds >= float64(math.MaxInt64)/float64(time.Millisecond) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(math.Ceil(milliseconds)) * time.Millisecond
}

func newRefusal(key, reason string, wait time.Duration, now time.Time, policy Policy, degraded bool) *Refusal {
	return &Refusal{Key: key, Keys: []string{key}, Reason: reason, Wait: wait, ExpectedStart: now.Add(wait), Policy: policy, Degraded: degraded}
}

// Return releases tokens for a request that was not sent. Updates are CAS-only,
// capped at burst and best effort by the caller. Tokens used by an upstream call
// must never be passed here.
func (l *Limiter) Return(ctx context.Context, grant *Grant) error {
	if grant == nil {
		return nil
	}
	var errs []error
	for i := len(grant.Tokens) - 1; i >= 0; i-- {
		token := grant.Tokens[i]
		policy, err := l.policyFor(token.Key)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if token.degraded {
			// A locally granted token belongs only to the local bucket. In
			// particular, do not let this return perform the third recovery read
			// and merge the local grant into the shared record.
			l.returnDegraded(token)
			continue
		}
		if err := l.returnOne(ctx, token.Key, token.N, policy); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (l *Limiter) returnDegraded(token Token) {
	state := l.stateFor(token.Key)
	state.mu.Lock()
	defer state.mu.Unlock()
	if !state.degraded || !state.local.initialized {
		// Recovery deliberately discards local state. Leaving this token
		// unreturned under-grants, which is safer than merging it into shared.
		return
	}
	state.local.tokensMilli = math.Min(float64(state.local.burst*1000), state.local.tokensMilli+float64(token.N*1000))
}

func (l *Limiter) returnOne(ctx context.Context, key string, n int, policy Policy) error {
	for try := 1; try <= MaxAcquireTries; try++ {
		snapshot, degraded, err := l.readShared(ctx, key, policy)
		if err != nil {
			return err
		}
		if degraded {
			state := l.stateFor(key)
			state.mu.Lock()
			state.local.tokensMilli = math.Min(float64(state.local.burst*1000), state.local.tokensMilli+float64(n*1000))
			state.mu.Unlock()
			return nil
		}
		now := l.correctedNow()
		nowMS := max(now.UnixMilli(), snapshot.record.TSMS)
		record := cloneBucket(snapshot.record)
		record.TokensMilli = minInt64(int64(policy.Burst)*1000, refill(record.TokensMilli, record.TSMS, nowMS, policy)+int64(n)*1000)
		record.TSMS = nowMS
		record.RateMilli = policy.RateMilli()
		record.Burst = policy.Burst
		record.Writer = l.instance
		if err := l.writeSnapshot(ctx, key, &record, snapshot); err != nil {
			if isConflict(err) {
				l.metricAdd(MetricCASConflicts, key, "", 1)
				if try < MaxAcquireTries {
					if err := l.sleep(ctx, l.casJitter(try)); err != nil {
						return err
					}
					continue
				}
			}
			return err
		}
		return nil
	}
	return nil
}

func (l *Limiter) returnBestEffort(grant *Grant) {
	if grant == nil || len(grant.Tokens) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), StoreTimeout*time.Duration(len(grant.Tokens)+1))
	defer cancel()
	if err := l.Return(ctx, grant); err != nil {
		for _, token := range grant.Tokens {
			l.log.Warn("rate_token_return_failed", "key", token.Key)
		}
	}
}

func cloneBucket(record BucketRecord) BucketRecord {
	record.BlockReason = cloneString(record.BlockReason)
	return record
}

func bucketPointer(record BucketRecord) *BucketRecord {
	clone := cloneBucket(record)
	return &clone
}

func cloneString(value *string) *string {
	if value == nil {
		return nil
	}
	clone := *value
	return &clone
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

// fillRatio is the refilled token count of a shared bucket divided by its
// capacity (OBS-12), clamped to 0..1 because reservations may make the stored
// token count negative.
func fillRatio(record BucketRecord, now time.Time, policy Policy) float64 {
	capacity := int64(policy.Burst) * 1000
	if capacity <= 0 {
		return 0
	}
	tokens := refill(record.TokensMilli, record.TSMS, now.UnixMilli(), policy)
	ratio := float64(tokens) / float64(capacity)
	if ratio < 0 {
		return 0
	}
	if ratio > 1 {
		return 1
	}
	return ratio
}
