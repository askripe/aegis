package limiter

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"time"
)

const (
	// RateRecordPrefix is the only limiter-owned shared-bucket prefix.
	RateRecordPrefix = "rl."
	// DeferRecordPrefix is the only limiter-owned effects-bucket write prefix.
	DeferRecordPrefix = "defer."
)

// BucketRecord is the exact version-1 rl.<key> JSON value. BlockReason is nil
// or points to retry_after/http_429. No command or upstream payload is present.
type BucketRecord struct {
	V            int     `json:"v"`
	TokensMilli  int64   `json:"tokens_milli"`
	TSMS         int64   `json:"ts_ms"`
	BlockUntilMS int64   `json:"block_until_ms"`
	BlockReason  *string `json:"block_reason"`
	RateMilli    int64   `json:"rate_milli"`
	Burst        int     `json:"burst"`
	Writer       string  `json:"writer"`
}

// Reservation is one command's advance claim on n tokens. ReadyAtMS uses the
// same corrected millisecond time base as the bucket record.
type Reservation struct {
	Key       string `json:"key"`
	N         int    `json:"n"`
	ReadyAtMS int64  `json:"ready_at_ms"`
}

// DeferRecord is the exact version-1 defer.<cmd_id> JSON value. Reservations is
// always encoded as an array, including when empty.
type DeferRecord struct {
	V                 int           `json:"v"`
	Count             int           `json:"count"`
	LockCount         int           `json:"lock_count"`
	ReconcileCount    int           `json:"reconcile_count"`
	Signals           int           `json:"signals"`
	LastExpectedStart *string       `json:"last_expected_start"`
	Reservations      []Reservation `json:"reservations"`
}

// NewDeferRecord returns the canonical zero value.
func NewDeferRecord() DeferRecord {
	return DeferRecord{V: 1, Reservations: []Reservation{}}
}

// EffectiveAttempt subtracts limiter, lock and reconciliation deliveries from
// the raw delivery number. It never returns a negative attempt.
func EffectiveAttempt(numDelivered uint64, record DeferRecord) int {
	attempt := numDelivered
	for _, count := range []int{record.Count, record.LockCount, record.ReconcileCount} {
		if count < 0 {
			continue
		}
		if uint64(count) >= attempt {
			return 0
		}
		attempt -= uint64(count)
	}
	if attempt > uint64(math.MaxInt) {
		return math.MaxInt
	}
	return int(attempt)
}

// Validate checks the closed record shape and all persistence invariants.
func (r BucketRecord) Validate(policy Policy) error {
	if r.V != 1 {
		return fmt.Errorf("%w: bucket v %d", ErrInvalidRecord, r.V)
	}
	if r.TSMS < 0 || r.BlockUntilMS < 0 {
		return fmt.Errorf("%w: negative bucket timestamp", ErrInvalidRecord)
	}
	if r.RateMilli <= 0 || r.RateMilli > 1000*1000 || r.Burst < 1 || r.Burst > 1000 {
		return fmt.Errorf("%w: invalid bucket policy", ErrInvalidRecord)
	}
	if err := policy.Validate(); err != nil {
		return err
	}
	if r.BlockReason != nil && *r.BlockReason != "retry_after" && *r.BlockReason != "http_429" {
		return fmt.Errorf("%w: invalid block_reason", ErrInvalidRecord)
	}
	if (r.BlockUntilMS == 0) != (r.BlockReason == nil) {
		return fmt.Errorf("%w: block timestamp and reason disagree", ErrInvalidRecord)
	}
	if r.TokensMilli > int64(r.Burst)*1000 || r.TokensMilli < -1000*1000 {
		return fmt.Errorf("%w: tokens_milli %d outside reservation/burst bounds", ErrInvalidRecord, r.TokensMilli)
	}
	if !instanceIDPattern.MatchString(r.Writer) {
		return fmt.Errorf("%w: invalid writer", ErrInvalidRecord)
	}
	return nil
}

// Validate checks defer counters and reservations without interpreting command
// content (which is not stored here).
func (r DeferRecord) Validate() error {
	if r.V != 1 {
		return fmt.Errorf("%w: defer v %d", ErrInvalidRecord, r.V)
	}
	if r.Count < 0 || r.LockCount < 0 || r.ReconcileCount < 0 || r.Signals < 0 || r.Signals > 4 {
		return fmt.Errorf("%w: invalid defer counters", ErrInvalidRecord)
	}
	if r.Reservations == nil {
		return fmt.Errorf("%w: null reservations", ErrInvalidRecord)
	}
	seen := make(map[string]struct{}, len(r.Reservations))
	for _, reservation := range r.Reservations {
		if err := ValidateKey(reservation.Key); err != nil {
			return err
		}
		if reservation.N < 1 || reservation.N > 1000 || reservation.ReadyAtMS < 0 {
			return fmt.Errorf("%w: invalid reservation", ErrInvalidRecord)
		}
		if _, exists := seen[reservation.Key]; exists {
			return fmt.Errorf("%w: duplicate reservation for %s", ErrInvalidRecord, reservation.Key)
		}
		seen[reservation.Key] = struct{}{}
	}
	if r.LastExpectedStart != nil {
		if _, err := time.Parse(time.RFC3339Nano, *r.LastExpectedStart); err != nil {
			return fmt.Errorf("%w: invalid last_expected_start", ErrInvalidRecord)
		}
	}
	return nil
}

func encodeRecord(value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("limiter: encode record: %w", err)
	}
	return data, nil
}

func decodeExact(data []byte, out any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: trailing JSON value", ErrInvalidRecord)
	}
	return nil
}

func decodeBucket(data []byte, policy Policy) (BucketRecord, error) {
	var record BucketRecord
	if err := decodeExact(data, &record); err != nil {
		return BucketRecord{}, err
	}
	if err := record.Validate(policy); err != nil {
		return BucketRecord{}, err
	}
	return record, nil
}

func decodeDefer(data []byte) (DeferRecord, error) {
	var record DeferRecord
	if err := decodeExact(data, &record); err != nil {
		return DeferRecord{}, err
	}
	if err := record.Validate(); err != nil {
		return DeferRecord{}, err
	}
	return record, nil
}

func formatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

func ceilWait(deficitMilli, rateMilli int64) time.Duration {
	if deficitMilli <= 0 {
		return 0
	}
	if rateMilli <= 0 {
		return time.Duration(math.MaxInt64)
	}
	// Ceil((deficit * 1000) / rate), without overflowing int64.
	quotient := deficitMilli / rateMilli
	remainder := deficitMilli % rateMilli
	milliseconds := quotient*1000 + (remainder*1000)/rateMilli
	if (remainder*1000)%rateMilli != 0 {
		milliseconds++
	}
	if milliseconds < 0 || milliseconds > int64(math.MaxInt64/time.Millisecond) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(milliseconds) * time.Millisecond
}
