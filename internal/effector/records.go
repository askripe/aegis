package effector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/askripe/aegis/internal/store"
)

// SentMarker contains no args, text, image or credential. ReplyTo and caller
// metadata allow EFC-19 to finish a stranded write without the original command.
type SentMarker struct {
	V          int       `json:"v"`
	Target     string    `json:"target"`
	Op         string    `json:"op"`
	CmdID      string    `json:"cmd_id"`
	EffectKey  string    `json:"effect_key"`
	Corr       string    `json:"corr"`
	Caller     Caller    `json:"caller"`
	ReplyTo    string    `json:"reply_to"`
	Issue      string    `json:"issue,omitempty"`
	Project    string    `json:"project,omitempty"`
	Name       string    `json:"name,omitempty"`
	Marker     string    `json:"marker,omitempty"`
	Derived    string    `json:"derived,omitempty"`
	SendSeq    int       `json:"send_seq"`
	CommandSeq uint64    `json:"command_seq,omitempty"`
	SentAt     time.Time `json:"-"`
}

// Identity returns the stable external identity stored with the marker.
func (m SentMarker) Identity() Identity {
	return Identity{Issue: m.Issue, Project: m.Project, Name: m.Name, Marker: m.Marker, Derived: m.Derived}
}

// NewSentMarker constructs the first-send record at sequence one.
func NewSentMarker(cmd Command, identity Identity, sentAt time.Time) SentMarker {
	return SentMarker{V: 1, Target: cmd.Target, Op: cmd.Op, CmdID: cmd.CmdID,
		EffectKey: cmd.EffectKey, Corr: cmd.Corr, Caller: cmd.Caller, ReplyTo: cmd.ReplyTo,
		Issue: identity.Issue, Project: identity.Project, Name: identity.Name,
		Marker: identity.Marker, Derived: identity.Derived, SendSeq: 1, SentAt: sentAt.UTC()}
}

// Command reconstructs transport metadata for reconciliation. Args stays empty:
// operation-specific reconciliation uses only the stored semantic identity.
func (m SentMarker) Command() Command {
	return Command{V: 1, Kind: "command", CmdID: m.CmdID, EffectKey: m.EffectKey,
		Corr: m.Corr, Target: m.Target, Op: m.Op, Caller: m.Caller, ReplyTo: m.ReplyTo,
		Args: map[string]any{}, IssuedAt: m.SentAt, NotAfter: m.SentAt,
		Retry: Retry{MaxAttempts: 1, Backoff: time.Millisecond, BackoffMax: time.Millisecond}}
}

type sentWire struct {
	V          int    `json:"v"`
	Target     string `json:"target"`
	Op         string `json:"op"`
	CmdID      string `json:"cmd_id"`
	EffectKey  string `json:"effect_key"`
	Corr       string `json:"corr"`
	Caller     Caller `json:"caller"`
	ReplyTo    string `json:"reply_to"`
	Issue      string `json:"issue,omitempty"`
	Project    string `json:"project,omitempty"`
	Name       string `json:"name,omitempty"`
	Marker     string `json:"marker,omitempty"`
	Derived    string `json:"derived,omitempty"`
	SendSeq    int    `json:"send_seq"`
	CommandSeq uint64 `json:"command_seq,omitempty"`
	SentAt     string `json:"sent_at"`
}

// EncodeSent serializes the safe marker with a UTC-millisecond send time.
func EncodeSent(marker SentMarker) ([]byte, error) {
	if marker.V != 1 || !namePattern.MatchString(marker.Target) || !namePattern.MatchString(marker.Op) ||
		marker.CmdID == "" || marker.EffectKey == "" || marker.Corr == "" || marker.ReplyTo == "" ||
		marker.SendSeq < 1 || marker.SentAt.IsZero() {
		return nil, fmt.Errorf("effector: invalid sent marker")
	}
	data, err := json.Marshal(sentWire{V: 1, Target: marker.Target, Op: marker.Op,
		CmdID: marker.CmdID, EffectKey: marker.EffectKey, Corr: marker.Corr, Caller: marker.Caller,
		ReplyTo: marker.ReplyTo, Issue: marker.Issue, Project: marker.Project, Name: marker.Name,
		Marker: marker.Marker, Derived: marker.Derived, SendSeq: marker.SendSeq, CommandSeq: marker.CommandSeq, SentAt: formatTime(marker.SentAt)})
	if err != nil {
		return nil, err
	}
	if len(data) > MaxArgsBytes {
		return nil, fmt.Errorf("effector: sent marker too large")
	}
	return data, nil
}

// DecodeSent validates a marker before reconciliation.
func DecodeSent(data []byte) (SentMarker, error) {
	if len(data) == 0 || len(data) > MaxArgsBytes {
		return SentMarker{}, fmt.Errorf("effector: invalid sent marker size")
	}
	fields, err := objectFields(data)
	if err != nil {
		return SentMarker{}, err
	}
	required := []string{"v", "target", "op", "cmd_id", "effect_key", "corr", "caller", "reply_to", "send_seq", "sent_at"}
	if err := requireFields(fields, required, "issue", "project", "name", "marker", "derived", "command_seq"); err != nil {
		return SentMarker{}, err
	}
	var wire sentWire
	if err := strictDecode(data, &wire); err != nil {
		return SentMarker{}, err
	}
	sentAt, err := parseTime(wire.SentAt)
	if err != nil {
		return SentMarker{}, err
	}
	marker := SentMarker{V: wire.V, Target: wire.Target, Op: wire.Op, CmdID: wire.CmdID,
		EffectKey: wire.EffectKey, Corr: wire.Corr, Caller: wire.Caller, ReplyTo: wire.ReplyTo,
		Issue: wire.Issue, Project: wire.Project, Name: wire.Name, Marker: wire.Marker,
		Derived: wire.Derived, SendSeq: wire.SendSeq, CommandSeq: wire.CommandSeq, SentAt: sentAt}
	if _, err := EncodeSent(marker); err != nil {
		return SentMarker{}, err
	}
	return marker, nil
}

// Reservation is the limiter-owned reservation shape retained in defer records.
type Reservation struct {
	Key       string `json:"key"`
	N         int    `json:"n"`
	ReadyAtMS int64  `json:"ready_at_ms"`
}

// DeferRecord is the shared cross-instance delivery and waiting accounting.
type DeferRecord struct {
	V                 int           `json:"v"`
	Count             int           `json:"count"`
	LockCount         int           `json:"lock_count"`
	ReconcileCount    int           `json:"reconcile_count"`
	Signals           int           `json:"signals"`
	LastExpectedStart *time.Time    `json:"-"`
	Reservations      []Reservation `json:"reservations"`
}

type deferWire struct {
	V                 int           `json:"v"`
	Count             int           `json:"count"`
	LockCount         int           `json:"lock_count"`
	ReconcileCount    int           `json:"reconcile_count"`
	Signals           int           `json:"signals"`
	LastExpectedStart *string       `json:"last_expected_start"`
	Reservations      []Reservation `json:"reservations"`
}

// EncodeDefer emits the complete RLM-6 bookkeeping record.
func EncodeDefer(record DeferRecord) ([]byte, error) {
	if record.V != 1 || record.Count < 0 || record.LockCount < 0 || record.ReconcileCount < 0 || record.Signals < 0 || record.Signals > 4 {
		return nil, fmt.Errorf("effector: invalid defer record")
	}
	var last *string
	if record.LastExpectedStart != nil {
		formatted := formatTime(*record.LastExpectedStart)
		last = &formatted
	}
	reservations := record.Reservations
	if reservations == nil {
		reservations = []Reservation{}
	}
	return json.Marshal(deferWire{V: 1, Count: record.Count, LockCount: record.LockCount,
		ReconcileCount: record.ReconcileCount, Signals: record.Signals,
		LastExpectedStart: last, Reservations: reservations})
}

// DecodeDefer validates counters and the nullable expected-start timestamp.
func DecodeDefer(data []byte) (DeferRecord, error) {
	fields, err := objectFields(data)
	if err != nil {
		return DeferRecord{}, err
	}
	if err := requireFields(fields, []string{"v", "count", "lock_count", "reconcile_count", "signals", "last_expected_start", "reservations"}); err != nil {
		return DeferRecord{}, err
	}
	var wire deferWire
	if err := strictDecode(data, &wire); err != nil {
		return DeferRecord{}, err
	}
	if wire.Reservations == nil {
		return DeferRecord{}, fmt.Errorf("effector: defer reservations must be an array")
	}
	record := DeferRecord{V: wire.V, Count: wire.Count, LockCount: wire.LockCount,
		ReconcileCount: wire.ReconcileCount, Signals: wire.Signals, Reservations: wire.Reservations}
	if wire.LastExpectedStart != nil {
		parsed, err := parseTime(*wire.LastExpectedStart)
		if err != nil {
			return DeferRecord{}, err
		}
		record.LastExpectedStart = &parsed
	}
	if _, err := EncodeDefer(record); err != nil {
		return DeferRecord{}, err
	}
	return record, nil
}

func getDone(ctx context.Context, effects store.Store, cmdID string) (Result, []byte, store.Entry, bool, error) {
	entry, err := effects.Get(ctx, doneKey(cmdID))
	if errors.Is(err, store.ErrNotFound) {
		return Result{}, nil, store.Entry{}, false, nil
	}
	if err != nil {
		return Result{}, nil, store.Entry{}, false, err
	}
	result, err := DecodeResult(entry.Value)
	if err != nil {
		return Result{}, nil, store.Entry{}, false, fmt.Errorf("effector: invalid done record: %w", err)
	}
	if result.CmdID != cmdID {
		return Result{}, nil, store.Entry{}, false, fmt.Errorf("effector: done record identity mismatch")
	}
	return result, bytes.Clone(entry.Value), entry, true, nil
}

func getSent(ctx context.Context, effects store.Store, cmdID string) (SentMarker, store.Entry, bool, error) {
	entry, err := effects.Get(ctx, sentKey(cmdID))
	if errors.Is(err, store.ErrNotFound) {
		return SentMarker{}, store.Entry{}, false, nil
	}
	if err != nil {
		return SentMarker{}, store.Entry{}, false, err
	}
	marker, err := DecodeSent(entry.Value)
	if err != nil {
		return SentMarker{}, store.Entry{}, false, fmt.Errorf("effector: invalid sent record: %w", err)
	}
	if marker.CmdID != cmdID {
		return SentMarker{}, store.Entry{}, false, fmt.Errorf("effector: sent record identity mismatch")
	}
	return marker, entry, true, nil
}

func getDefer(ctx context.Context, effects store.Store, cmdID string) (DeferRecord, store.Entry, bool, error) {
	entry, err := effects.Get(ctx, deferKey(cmdID))
	if errors.Is(err, store.ErrNotFound) {
		return DeferRecord{V: 1}, store.Entry{}, false, nil
	}
	if err != nil {
		return DeferRecord{}, store.Entry{}, false, err
	}
	record, err := DecodeDefer(entry.Value)
	if err != nil {
		return DeferRecord{}, store.Entry{}, false, err
	}
	return record, entry, true, nil
}

// mutateDefer retries create/update races so counters are cross-instance safe.
func mutateDefer(ctx context.Context, effects store.Store, cmdID string, mutate func(*DeferRecord) error) (DeferRecord, error) {
	for attempt := 0; attempt < 32; attempt++ {
		record, entry, found, err := getDefer(ctx, effects, cmdID)
		if err != nil {
			return DeferRecord{}, err
		}
		if err := mutate(&record); err != nil {
			return DeferRecord{}, err
		}
		encoded, err := EncodeDefer(record)
		if err != nil {
			return DeferRecord{}, err
		}
		if !found {
			if _, err := effects.Create(ctx, deferKey(cmdID), encoded); err == nil {
				return record, nil
			} else if !errors.Is(err, store.ErrExists) {
				return DeferRecord{}, err
			}
			continue
		}
		if _, err := effects.Update(ctx, deferKey(cmdID), encoded, entry.Revision); err == nil {
			return record, nil
		} else if !errors.Is(err, store.ErrRevision) && !errors.Is(err, store.ErrNotFound) {
			return DeferRecord{}, err
		}
	}
	return DeferRecord{}, fmt.Errorf("effector: defer CAS did not converge")
}

// recordDone creates the final record or returns the existing authoritative one.
func recordDone(ctx context.Context, effects store.Store, result Result) (Result, []byte, bool, error) {
	encoded, err := EncodeResult(result)
	if err != nil {
		return Result{}, nil, false, err
	}
	_, err = effects.Create(ctx, doneKey(result.CmdID), encoded)
	if err == nil {
		return result, encoded, true, nil
	}
	if !errors.Is(err, store.ErrExists) {
		return Result{}, nil, false, err
	}
	stored, raw, _, found, err := getDone(ctx, effects, result.CmdID)
	if err != nil {
		return Result{}, nil, false, err
	}
	if !found {
		return Result{}, nil, false, fmt.Errorf("effector: done create conflict without stored result")
	}
	return stored, raw, false, nil
}

func createSent(ctx context.Context, effects store.Store, marker SentMarker) (store.Entry, bool, error) {
	encoded, err := EncodeSent(marker)
	if err != nil {
		return store.Entry{}, false, err
	}
	revision, err := effects.Create(ctx, sentKey(marker.CmdID), encoded)
	if err == nil {
		// Create returns only a revision. Re-read so every later grace decision
		// uses the timestamp the store assigned to this revision.
		entry, getErr := effects.Get(ctx, sentKey(marker.CmdID))
		if getErr != nil {
			return store.Entry{}, false, getErr
		}
		if entry.Revision != revision {
			return store.Entry{}, false, store.ErrRevision
		}
		return entry, true, nil
	}
	if !errors.Is(err, store.ErrExists) {
		return store.Entry{}, false, err
	}
	_, entry, found, err := getSent(ctx, effects, marker.CmdID)
	if err != nil || !found {
		return store.Entry{}, false, fmt.Errorf("effector: sent create conflict without marker")
	}
	return entry, false, nil
}

// updateSentRepeat changes only send_seq and sent_at using the sender's CAS and
// returns the stored entry carrying the server timestamp of the new revision.
func updateSentRepeat(ctx context.Context, effects store.Store, marker SentMarker, revision uint64, sentAt time.Time) (SentMarker, store.Entry, error) {
	if revision == 0 {
		return SentMarker{}, store.Entry{}, fmt.Errorf("effector: sent repeat requires a revision")
	}
	updated := marker
	updated.SendSeq++
	updated.SentAt = sentAt.UTC()
	encoded, err := EncodeSent(updated)
	if err != nil {
		return SentMarker{}, store.Entry{}, err
	}
	newRevision, err := effects.Update(ctx, sentKey(marker.CmdID), encoded, revision)
	if err != nil {
		return SentMarker{}, store.Entry{}, err
	}
	entry, err := effects.Get(ctx, sentKey(marker.CmdID))
	if err != nil {
		return SentMarker{}, store.Entry{}, err
	}
	if entry.Revision != newRevision {
		return SentMarker{}, store.Entry{}, store.ErrRevision
	}
	return updated, entry, nil
}

// restoreSentAfterRateLimit rolls a rejected repeat back to its prior sequence.
func restoreSentAfterRateLimit(ctx context.Context, effects store.Store, previous SentMarker, revision uint64) error {
	encoded, err := EncodeSent(previous)
	if err != nil {
		return err
	}
	_, err = effects.Update(ctx, sentKey(previous.CmdID), encoded, revision)
	return err
}

// deleteSentBySender is the only marker deletion path in the framework.
func deleteSentBySender(ctx context.Context, effects store.Store, cmdID string, revision uint64) error {
	if revision == 0 {
		return fmt.Errorf("effector: sent delete requires sender revision")
	}
	return effects.Delete(ctx, sentKey(cmdID), revision)
}

func deleteDeferBestEffort(ctx context.Context, effects store.Store, cmdID string) {
	_, entry, found, err := getDefer(ctx, effects, cmdID)
	if err == nil && found {
		_ = effects.Delete(ctx, deferKey(cmdID), entry.Revision)
	}
}
