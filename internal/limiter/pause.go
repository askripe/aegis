package limiter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

const MaxUpstreamPause = time.Hour

// PauseRequest describes the upstream answer that raises shared pauses. UsedKeys
// are every key from which the request held tokens. Backoff is the EFC-8 delay
// used when RetryAfter is absent. Waiting is optional; HadSent suppresses a
// post-send signal even when the creating delivery already deleted sent.
type PauseRequest struct {
	UsedKeys   []string
	StatusCode int
	RetryAfter string
	Backoff    time.Duration
	Waiting    *WaitingInput
	HadSent    bool
}

// ParseRetryAfter parses an integer seconds value or HTTP date. Empty input uses
// fallback. Past dates produce zero; every result is capped at one hour.
func ParseRetryAfter(value string, now time.Time, fallback time.Duration) (time.Duration, error) {
	value = strings.TrimSpace(value)
	var delay time.Duration
	if value == "" {
		delay = fallback
	} else if seconds, ok := parseDeltaSeconds(value); ok {
		delay = seconds
	} else {
		date, dateErr := http.ParseTime(value)
		if dateErr != nil {
			return 0, fmt.Errorf("%w: invalid Retry-After", ErrInvalidPolicy)
		}
		delay = date.Sub(now)
	}
	if delay < 0 {
		delay = 0
	}
	if delay > MaxUpstreamPause {
		delay = MaxUpstreamPause
	}
	return delay, nil
}

func parseDeltaSeconds(value string) (time.Duration, bool) {
	for _, digit := range value {
		if digit < '0' || digit > '9' {
			return 0, false
		}
	}
	significant := strings.TrimLeft(value, "0")
	if significant == "" {
		return 0, true
	}
	if len(significant) > 4 {
		return MaxUpstreamPause, true
	}
	seconds, err := strconv.ParseInt(significant, 10, 64)
	if err != nil {
		return 0, false
	}
	if seconds > int64(MaxUpstreamPause/time.Second) {
		return MaxUpstreamPause, true
	}
	return time.Duration(seconds) * time.Second, true
}

// PauseKeys returns used keys plus their configured pause group. Templated group
// members inherit the concrete sub from a matching used key.
func PauseKeys(used []string, pauseGroup []string) ([]string, error) {
	if len(used) == 0 {
		return nil, fmt.Errorf("%w: pause has no used keys", ErrInvalidPolicy)
	}
	keys := make(map[string]string, len(used)+len(pauseGroup))
	subs := make(map[string]struct{})
	inGroup := false
	for _, key := range used {
		if err := ValidateKey(key); err != nil {
			return nil, err
		}
		keys[key] = key
		for _, template := range pauseGroup {
			if sub, ok := matchTemplate(template, key); ok {
				inGroup = true
				if sub != "" {
					subs[sub] = struct{}{}
				}
			}
		}
	}
	if inGroup {
		for _, template := range pauseGroup {
			if !strings.Contains(template, "<sub>") {
				if err := ValidateKey(template); err != nil {
					return nil, err
				}
				keys[template] = template
				continue
			}
			if len(subs) == 0 {
				return nil, fmt.Errorf("%w: pause group cannot resolve a concrete sub", ErrInvalidPolicy)
			}
			for sub := range subs {
				key := strings.Replace(template, "<sub>", sub, 1)
				if err := ValidateKey(key); err != nil {
					return nil, err
				}
				keys[key] = key
			}
		}
	}
	out := make([]string, 0, len(keys))
	for key := range keys {
		out = append(out, key)
	}
	sort.Strings(out)
	return out, nil
}

func matchTemplate(template, key string) (string, bool) {
	if !strings.Contains(template, "<sub>") {
		return "", template == key
	}
	prefix, suffix, _ := strings.Cut(template, "<sub>")
	if !strings.HasPrefix(key, prefix) || !strings.HasSuffix(key, suffix) {
		return "", false
	}
	sub := strings.TrimSuffix(strings.TrimPrefix(key, prefix), suffix)
	if sub == "" {
		return "", false
	}
	return sub, ValidateKey(key) == nil
}

// RaisePause shares a 429 or Retry-After-bearing 503 with every current and
// future instance. Transport failure raises the same pause in degraded local
// state; CAS contention is returned to the effector as an operational error.
func (l *Limiter) RaisePause(ctx context.Context, request PauseRequest) error {
	if request.StatusCode != http.StatusTooManyRequests && !(request.StatusCode == http.StatusServiceUnavailable && strings.TrimSpace(request.RetryAfter) != "") {
		return fmt.Errorf("%w: status %d does not raise a limiter pause", ErrInvalidPolicy, request.StatusCode)
	}
	now := l.correctedNow()
	hint, err := ParseRetryAfter(request.RetryAfter, now, request.Backoff)
	if err != nil {
		return err
	}
	keys, err := PauseKeys(request.UsedKeys, l.RateManifest().PauseGroup)
	if err != nil {
		return err
	}
	until := make(map[string]int64, len(keys))
	var errs []error
	for _, key := range keys {
		policy, err := l.policyFor(key)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		blockUntil, err := l.raiseOnePause(ctx, key, policy, hint, strings.TrimSpace(request.RetryAfter) != "")
		if err != nil {
			errs = append(errs, err)
			continue
		}
		until[key] = blockUntil
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	if request.Waiting != nil {
		input := *request.Waiting
		input.Reason = ReasonUpstreamPause
		input.LimiterKeys = append([]string(nil), request.UsedKeys...)
		input.HadSent = request.HadSent
		input.Kind = DecisionRetry
		var latest int64
		var strict []Policy
		for _, key := range request.UsedKeys {
			if until[key] > latest {
				latest = until[key]
			}
			if policy, err := l.policyFor(key); err == nil {
				strict = append(strict, policy)
			}
		}
		if latest > 0 {
			input.ExpectedStart = time.UnixMilli(latest)
		} else {
			input.ExpectedStart = now.Add(hint)
		}
		if policy, err := StrictestPolicy(strict); err == nil {
			input.Policy = policy
		}
		l.EmitWaiting(ctx, input)
	}
	return nil
}

func (l *Limiter) raiseOnePause(ctx context.Context, key string, policy Policy, hint time.Duration, hasHint bool) (int64, error) {
	for try := 1; try <= MaxAcquireTries; try++ {
		snapshot, degraded, err := l.readShared(ctx, key, policy)
		if err != nil {
			return 0, err
		}
		now := l.correctedNow()
		candidate := now.Add(hint).UnixMilli()
		reason := "http_429"
		if hasHint {
			reason = "retry_after"
		}
		if degraded {
			state := l.stateFor(key)
			state.mu.Lock()
			state.local.tokensMilli = 0
			state.local.blockUntilMS = max(state.local.blockUntilMS, candidate)
			state.local.blockReason = stringPointer(reason)
			blockUntil := state.local.blockUntilMS
			state.mu.Unlock()
			l.metricAdd(MetricPauses, key, "", 1)
			l.metricSet(MetricBlockUntil, key, float64(blockUntil)/1000)
			return blockUntil, nil
		}
		record := cloneBucket(snapshot.record)
		record.TokensMilli = 0
		record.TSMS = max(record.TSMS, now.UnixMilli())
		record.BlockUntilMS = max(record.BlockUntilMS, candidate)
		record.BlockReason = stringPointer(reason)
		record.RateMilli = policy.RateMilli()
		record.Burst = policy.Burst
		record.Writer = l.instance
		if err := l.writeSnapshot(ctx, key, &record, snapshot); err != nil {
			if !isConflict(err) {
				if ctx.Err() != nil {
					return 0, context.Cause(ctx)
				}
				l.enterDegraded(key, policy, now)
				state := l.stateFor(key)
				state.mu.Lock()
				state.local.tokensMilli = 0
				state.local.blockUntilMS = max(state.local.blockUntilMS, candidate)
				state.local.blockReason = stringPointer(reason)
				blockUntil := state.local.blockUntilMS
				state.mu.Unlock()
				l.metricAdd(MetricPauses, key, "", 1)
				l.metricSet(MetricBlockUntil, key, float64(blockUntil)/1000)
				return blockUntil, nil
			}
			l.metricAdd(MetricCASConflicts, key, "", 1)
			if try == MaxAcquireTries {
				return 0, fmt.Errorf("limiter: pause CAS contention for %s: %w", key, err)
			}
			if err := l.sleep(ctx, l.casJitter(try)); err != nil {
				return 0, err
			}
			continue
		}
		l.metricAdd(MetricPauses, key, "", 1)
		l.metricSet(MetricBlockUntil, key, float64(record.BlockUntilMS)/1000)
		return record.BlockUntilMS, nil
	}
	return 0, errors.New("limiter: unreachable pause state")
}

func stringPointer(value string) *string { return &value }
