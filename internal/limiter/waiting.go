package limiter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/askripe/aegis/internal/store"
)

var (
	callerTypePattern   = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
	errSignalSuppressed = errors.New("limiter: waiting signal suppressed")
)

// WaitingInput carries command-frame data and the limiter observations needed
// for one waiting signal. WaitSignalAfterMS is the command option; nil uses
// OperationWaitSignalAfter, and nil for both selects the 2 s default. A pointer
// to zero disables signals. No method mutates NotAfter.
type WaitingInput struct {
	CommandID    string
	Corr         string
	Target       string
	Op           string
	CallerType   string
	Caller       json.RawMessage
	EffectKey    string
	NotAfter     time.Time
	TakenAt      time.Time
	NumDelivered uint64

	WaitSignalAfterMS        *int
	OperationWaitSignalAfter *time.Duration

	Reason        string
	LimiterKeys   []string
	ExpectedStart time.Time
	Deferrals     int
	QueuedAhead   *int
	QueuedAt      time.Time
	Policy        Policy
	Kind          DecisionKind
	SlotWait      time.Duration

	HadSent       bool
	Reconcile     bool
	AfterNotAfter bool
}

// SignalRate is the exact rate content member of a waiting signal.
type SignalRate struct {
	PerSecond float64 `json:"per_second"`
	Burst     int     `json:"burst"`
}

// WaitingFrame is the exact EFC-17 frame plus exactly the RLM-9 content fields.
type WaitingFrame struct {
	V             int             `json:"v"`
	Kind          string          `json:"kind"`
	CommandID     string          `json:"cmd_id"`
	Corr          string          `json:"corr"`
	Target        string          `json:"target"`
	Op            string          `json:"op"`
	Caller        json.RawMessage `json:"caller"`
	Seq           int             `json:"seq"`
	At            string          `json:"at"`
	Reason        string          `json:"reason"`
	LimiterKeys   []string        `json:"limiter_keys"`
	ExpectedStart string          `json:"expected_start"`
	WaitMS        int64           `json:"wait_ms"`
	Deferrals     int             `json:"deferrals"`
	QueuedAhead   *int            `json:"queued_ahead"`
	Rate          SignalRate      `json:"rate"`
	NotAfter      string          `json:"not_after"`
	EffectKey     string          `json:"effect_key"`
}

type waitingCaller struct {
	Type  string `json:"type"`
	PID   string `json:"pid"`
	Slot  string `json:"slot"`
	Gen   int    `json:"gen"`
	Depth int    `json:"depth"`
}

// EmitWaiting publishes at most one signal attempt per delivery and at most
// four per command. Publication/CAS/marker failures are logged and never change
// command handling; the boolean reports whether a publication was acknowledged.
func (l *Limiter) EmitWaiting(ctx context.Context, input WaitingInput) bool {
	if !l.signalEligible(input) {
		return false
	}
	if l.effectsStore == nil || l.publisher == nil {
		return false
	}
	l.signalMu.Lock()
	if previous, seen := l.signalDelivery[input.CommandID]; seen && previous == input.NumDelivered {
		l.signalMu.Unlock()
		return false
	}
	l.signalDelivery[input.CommandID] = input.NumDelivered
	l.signalMu.Unlock()

	now := l.correctedNow()
	expected := input.ExpectedStart
	if expected.IsZero() || expected.Before(now) {
		expected = now
	}
	expectedText := formatTime(expected)
	var updated DeferRecord
	err := l.mutateDefer(ctx, input.CommandID, func(record *DeferRecord) error {
		if record.Signals >= 4 {
			return errSignalSuppressed
		}
		if record.LastExpectedStart != nil {
			last, err := time.Parse(time.RFC3339Nano, *record.LastExpectedStart)
			if err != nil {
				return err
			}
			if expected.Before(last.Add(5 * time.Second)) {
				return errSignalSuppressed
			}
		}
		record.Signals++
		record.LastExpectedStart = stringPointer(expectedText)
		return nil
	}, &updated)
	if err != nil {
		if !errors.Is(err, errSignalSuppressed) {
			l.log.Warn("rate_waiting_signal_state_failed", "key", firstKey(input.LimiterKeys))
		}
		return false
	}

	policies := make([]Policy, 0, len(input.LimiterKeys)+1)
	for _, key := range input.LimiterKeys {
		candidate, err := l.policyFor(key)
		if err != nil {
			return false
		}
		policies = append(policies, candidate)
	}
	if input.Policy.KeyTemplate != "" {
		policies = append(policies, input.Policy)
	}
	policy, err := StrictestPolicy(policies)
	if err != nil {
		return false
	}
	queued := input.QueuedAhead
	if queued != nil && (input.QueuedAt.IsZero() || now.Sub(input.QueuedAt) > 5*time.Second || now.Sub(input.QueuedAt) < 0) {
		queued = nil
	}
	frame := WaitingFrame{
		V: 1, Kind: "waiting", CommandID: input.CommandID, Corr: input.Corr,
		Target: input.Target, Op: input.Op, Caller: bytes.Clone(input.Caller), Seq: updated.Signals,
		At: formatTime(now), Reason: input.Reason, LimiterKeys: append([]string(nil), input.LimiterKeys...),
		ExpectedStart: expectedText, WaitMS: expected.UnixMilli() - now.UnixMilli(),
		Deferrals: updated.Count, QueuedAhead: queued,
		Rate:     SignalRate{PerSecond: policy.Rate, Burst: policy.Burst},
		NotAfter: formatTime(input.NotAfter), EffectKey: input.EffectKey,
	}
	data, err := json.Marshal(frame)
	if err != nil || len(data) > 4096 {
		l.log.Warn("rate_waiting_signal_encoding_failed", "key", firstKey(input.LimiterKeys))
		return false
	}
	// These reads deliberately follow the signals CAS and immediately precede
	// publication. HadSent covers a sent marker deleted by this delivery's 429.
	if l.effectMarkerExists(ctx, "sent."+input.CommandID, firstKey(input.LimiterKeys)) || l.effectMarkerExists(ctx, "done."+input.CommandID, firstKey(input.LimiterKeys)) {
		return false
	}
	subject := "aegis.wait." + input.CallerType
	messageID := fmt.Sprintf("wait:%s:%d", input.CommandID, updated.Signals)
	if _, err := l.publisher.Publish(ctx, subject, messageID, data); err != nil {
		l.log.Warn("rate_waiting_signal_publish_failed", "key", firstKey(input.LimiterKeys))
		return false
	}
	seenMetricKeys := make(map[string]struct{}, len(input.LimiterKeys))
	for _, key := range input.LimiterKeys {
		if _, seen := seenMetricKeys[key]; seen {
			continue
		}
		seenMetricKeys[key] = struct{}{}
		l.metricAdd(MetricWaitingSignals, key, "", 1)
	}
	return true
}

// ForgetDelivery ends the per-delivery deduplication of waiting signals for
// one delivery: it removes the entry of commandID only while it still names
// numDelivered, so a later delivery's entry stays (F-979). The effector calls
// it when the delivery that may have inserted the entry ends; without it the
// table grows by one entry per distinct command id for the process lifetime.
func (l *Limiter) ForgetDelivery(commandID string, numDelivered uint64) {
	l.signalMu.Lock()
	if previous, seen := l.signalDelivery[commandID]; seen && previous == numDelivered {
		delete(l.signalDelivery, commandID)
	}
	l.signalMu.Unlock()
}

// TrackedSignalDeliveries is the number of deliveries whose waiting-signal
// deduplication entry is held, for tests and diagnostics.
func (l *Limiter) TrackedSignalDeliveries() int {
	l.signalMu.Lock()
	defer l.signalMu.Unlock()
	return len(l.signalDelivery)
}

// EmitConcurrencyWaiting records a local execution-slot refusal and emits its
// eligible waiting signal. The operation's limiter keys supply metric labels;
// no queue or command payload is logged.
func (l *Limiter) EmitConcurrencyWaiting(ctx context.Context, input WaitingInput) bool {
	input.Reason = ReasonConcurrency
	key := firstKey(input.LimiterKeys)
	if ValidateKey(key) != nil {
		return false
	}
	l.metricAdd(MetricRefusals, key, ReasonConcurrency, 1)
	return l.EmitWaiting(ctx, input)
}

func (l *Limiter) signalEligible(input WaitingInput) bool {
	if input.CommandID == "" || input.Corr == "" || !callerTypePattern.MatchString(input.Target) || !callerTypePattern.MatchString(input.Op) || input.EffectKey == "" || !callerTypePattern.MatchString(input.CallerType) || input.NotAfter.IsZero() {
		return false
	}
	if !validWaitingCaller(input.Caller, input.CallerType) {
		return false
	}
	if input.HadSent || input.Reconcile || input.AfterNotAfter || input.Kind == DecisionFailed || (!input.TakenAt.IsZero() && input.TakenAt.After(input.NotAfter)) {
		return false
	}
	switch input.Kind {
	case DecisionHold, DecisionDefer, DecisionRetry, DecisionExpired:
	case DecisionKind(""):
		if input.Reason != ReasonConcurrency {
			return false
		}
	default:
		return false
	}
	if len(input.LimiterKeys) == 0 {
		return false
	}
	for _, key := range input.LimiterKeys {
		if ValidateKey(key) != nil {
			return false
		}
		if _, err := l.policyFor(key); err != nil {
			return false
		}
	}
	if input.Policy.KeyTemplate != "" {
		if input.Policy.Validate() != nil {
			return false
		}
		matched := false
		for _, key := range input.LimiterKeys {
			if input.Policy.Matches(key) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	if input.QueuedAhead != nil && *input.QueuedAhead < 0 {
		return false
	}
	switch input.Reason {
	case ReasonLocalLimit, ReasonUpstreamPause, ReasonContention, ReasonConcurrency:
	default:
		return false
	}
	threshold := DefaultWaitSignalAfter
	if input.OperationWaitSignalAfter != nil {
		if *input.OperationWaitSignalAfter < 0 || *input.OperationWaitSignalAfter > 60*time.Second {
			return false
		}
		threshold = *input.OperationWaitSignalAfter
	}
	if input.WaitSignalAfterMS != nil {
		if *input.WaitSignalAfterMS < 0 || *input.WaitSignalAfterMS > 60000 {
			return false
		}
		threshold = time.Duration(*input.WaitSignalAfterMS) * time.Millisecond
	}
	if threshold <= 0 {
		return false
	}
	now := l.correctedNow()
	if input.Reason == ReasonConcurrency {
		return input.SlotWait > threshold
	}
	return input.ExpectedStart.Sub(now) > threshold
}

func validWaitingCaller(raw json.RawMessage, callerType string) bool {
	var caller waitingCaller
	if decodeExact(bytes.TrimSpace(raw), &caller) != nil {
		return false
	}
	return caller.Type == callerType && caller.PID != "" && caller.Slot != ""
}

// effectMarkerExists fails closed for publication: a marker read error is
// logged and treated as present, because publishing after sent/done is worse
// than losing a non-terminal waiting signal.
func (l *Limiter) effectMarkerExists(ctx context.Context, key, limiterKey string) bool {
	callCtx, cancel := l.storeContext(ctx)
	_, err := l.effectsStore.Get(callCtx, key)
	cancel()
	if err == nil {
		return true
	}
	if !errors.Is(err, store.ErrNotFound) {
		l.log.Warn("rate_waiting_signal_marker_failed", "key", limiterKey)
		return true
	}
	return false
}

func firstKey(keys []string) string {
	if len(keys) == 0 {
		return ""
	}
	return keys[0]
}
