package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

const (
	// DefaultOrphanAfter is the IF-18 default false-guard retention.
	DefaultOrphanAfter = 900 * time.Second
	// MinimumOrphanAfter is the shortest permitted false-guard retention.
	MinimumOrphanAfter = 600 * time.Second
)

// Outcome describes what one relay attempt did.
type Outcome string

const (
	OutcomeAbsent    Outcome = "absent"
	OutcomeDeferred  Outcome = "deferred"
	OutcomePublished Outcome = "published"
	OutcomeOrphaned  Outcome = "orphaned"
	OutcomeSkipped   Outcome = "skipped"
)

// RelayConfig contains dependencies shared by post-commit flush and sweep.
type RelayConfig struct {
	Outbox      store.Store
	Data        store.Store
	Publisher   scheduler.Publisher
	OrphanAfter time.Duration
	ServerNow   func() time.Time
	Logger      *slog.Logger
}

// Relay evaluates staged entries, publishes ready entries, and performs all
// mutation through revision-conditioned updates and deletes.
type Relay struct {
	outbox      store.Store
	data        store.Store
	publisher   scheduler.Publisher
	orphanAfter time.Duration
	serverNow   func() time.Time
	log         *slog.Logger
}

// NewRelay constructs a relay. ServerNow must be based on server revision time;
// the writer-controlled created_at payload is never used for orphan aging.
func NewRelay(cfg RelayConfig) (*Relay, error) {
	if cfg.Outbox == nil || cfg.Data == nil || cfg.Publisher == nil {
		return nil, errors.New("outbox: outbox, data, and publisher are required")
	}
	if cfg.OrphanAfter == 0 {
		cfg.OrphanAfter = DefaultOrphanAfter
	}
	if cfg.OrphanAfter < MinimumOrphanAfter {
		return nil, fmt.Errorf("outbox: orphan_after %s below 10m", cfg.OrphanAfter)
	}
	if cfg.ServerNow == nil {
		return nil, errors.New("outbox: revision-derived server clock is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Relay{outbox: cfg.Outbox, data: cfg.Data, publisher: cfg.Publisher,
		orphanAfter: cfg.OrphanAfter, serverNow: cfg.ServerNow, log: cfg.Logger}, nil
}

// Process applies OBX-2 and OBX-3 to the latest value of one key.
func (r *Relay) Process(ctx context.Context, key string) (Outcome, error) {
	stored, err := r.outbox.Get(ctx, key)
	if errors.Is(err, store.ErrNotFound) {
		return OutcomeAbsent, nil
	}
	if err != nil {
		return OutcomeAbsent, fmt.Errorf("outbox: read %s: %w", key, err)
	}
	var entry Entry
	if err := json.Unmarshal(stored.Value, &entry); err != nil {
		return OutcomeAbsent, fmt.Errorf("outbox: decode %s: %w", key, err)
	}
	if entry.Subject == "" || entry.MsgID == "" {
		return OutcomeAbsent, fmt.Errorf("outbox: entry %s lacks subject or msg_id", key)
	}
	switch entry.State {
	case StateOrphaned:
		return OutcomeSkipped, nil
	case StateReady:
		// A ready entry is authoritative even if its link or ticket changed.
	case StateStaged:
		guard, err := r.guardTrue(ctx, entry.Guard)
		if err != nil {
			return OutcomeAbsent, err
		}
		if !guard {
			age := r.serverNow().Sub(stored.Created)
			if age <= r.orphanAfter {
				return OutcomeDeferred, nil
			}
			entry.State = StateOrphaned
			value, err := json.Marshal(entry)
			if err != nil {
				return OutcomeAbsent, err
			}
			if _, err := r.outbox.Update(ctx, key, value, stored.Revision); err != nil {
				return OutcomeAbsent, fmt.Errorf("outbox: orphan %s: %w", key, err)
			}
			r.log.Warn("outbox orphaned", "key", key, "age_s", int64(age/time.Second))
			return OutcomeOrphaned, nil
		}
	default:
		return OutcomeAbsent, fmt.Errorf("outbox: entry %s has unknown state %q", key, entry.State)
	}
	if _, err := r.publisher.PublishMessage(ctx, bus.Publication{Subject: entry.Subject, MsgID: entry.MsgID,
		Data: entry.Data, Headers: outboxHeaders(entry.Headers), Trace: entry.Trace()}); err != nil {
		return OutcomeAbsent, fmt.Errorf("outbox: publish %s: %w", key, err)
	}
	if err := store.DeleteAtRevision(ctx, r.outbox, key, stored.Revision); err != nil {
		return OutcomeAbsent, fmt.Errorf("outbox: delete published entry %s: %w", key, err)
	}
	r.log.Info("outbox published", "key", key, "subject", entry.Subject, "msg_id", entry.MsgID)
	return OutcomePublished, nil
}

func (r *Relay) guardTrue(ctx context.Context, guard *Guard) (bool, error) {
	if guard == nil {
		return false, nil
	}
	if guard.Store != "data" || guard.Key == "" || guard.Member == "" {
		return false, nil
	}
	entry, err := r.data.Get(ctx, guard.Key)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("outbox: read guard %s: %w", guard.Key, err)
	}
	if !json.Valid(entry.Value) {
		return false, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(entry.Value))
	decoder.UseNumber()
	var object map[string]any
	if err := decoder.Decode(&object); err != nil || object == nil {
		return false, nil
	}
	value, ok := object[guard.Member].(string)
	return ok && value == guard.Equals, nil
}

// PostCommit was the staged-entry ready/flush boundary of a procedure run; the
// binary performs that boundary with the runner's MarkReady and Flush calls
// (internal/runner/outbox.go), so the relay exposes only Process.
