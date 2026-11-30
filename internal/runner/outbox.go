package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/store"
)

const (
	OutboxStaged = "staged"
	OutboxReady  = "ready"

	outboxTimestampLayout = "2006-01-02T15:04:05.000Z"
)

// OutboxGuard is the persisted data-store guard of a staged entry.
type OutboxGuard struct {
	Store  string `json:"store"`
	Key    string `json:"key"`
	Member string `json:"member"`
	Equals string `json:"equals"`
}

// OutboxEntry is the OBX-1 value. Data retains its original compact JSON.
// Headers carries the hook-path headers (OBS-9 Aegis-Hook-At, D-24
// Aegis-Hook-Source) of the delivery that staged the entry, so a deferred
// publication carries them like traceparent.
type OutboxEntry struct {
	Subject     string            `json:"subject"`
	MsgID       string            `json:"msg_id"`
	Data        json.RawMessage   `json:"data"`
	Headers     map[string]string `json:"headers,omitempty"`
	Guard       *OutboxGuard      `json:"guard"`
	CreatedAt   string            `json:"created_at"`
	State       string            `json:"state"`
	Traceparent string            `json:"traceparent,omitempty"`
	Tracestate  string            `json:"tracestate,omitempty"`
}

// Outbox is the ordered runner's staging and post-commit boundary. The relay's
// scan/orphan policy is deliberately outside this interface.
type Outbox interface {
	Stage(ctx context.Context, key string, entry OutboxEntry) error
	MarkReady(ctx context.Context, key string) error
	Flush(ctx context.Context, key string) error
}

// StoreOutbox implements Outbox with create-only staging, revision-CAS ready
// marking, acknowledged fixed-ID publication, and revision-CAS deletion.
type StoreOutbox struct {
	store  store.Store
	bus    bus.Bus
	logger *slog.Logger
}

// NewStoreOutbox constructs the storage adapter used by ordered emit runs.
func NewStoreOutbox(store store.Store, eventBus bus.Bus, logger *slog.Logger) *StoreOutbox {
	if logger == nil {
		logger = slog.Default()
	}
	return &StoreOutbox{store: store, bus: eventBus, logger: logger}
}

// Stage creates key or keeps the existing entry byte-for-byte on replay.
func (o *StoreOutbox) Stage(ctx context.Context, key string, entry OutboxEntry) error {
	if o == nil || o.store == nil {
		return errors.New("outbox: no store configured")
	}
	if !strings.Contains(strings.Trim(key, "."), ".") {
		return errors.New("outbox: key must have the <kind>.<id> form")
	}
	if entry.MsgID == "" || !strings.HasPrefix(entry.Subject, "aegis.") || len(entry.Subject) <= len("aegis.") {
		return errors.New("outbox: invalid subject or message id")
	}
	if entry.Guard != nil && (entry.Guard.Store != procedure.StoreData || entry.Guard.Key == "" || entry.Guard.Member == "") {
		return errors.New("outbox: guard must name a data key and member")
	}
	if !json.Valid(entry.Data) {
		return errors.New("outbox: data is not JSON")
	}
	if entry.CreatedAt == "" {
		return errors.New("outbox: created_at is empty")
	}
	createdAt, err := time.Parse(outboxTimestampLayout, entry.CreatedAt)
	if err != nil || createdAt.Format(outboxTimestampLayout) != entry.CreatedAt {
		return errors.New("outbox: created_at must be RFC 3339 UTC with exactly millisecond precision")
	}
	if entry.State == "" {
		entry.State = OutboxStaged
	}
	if entry.State != OutboxStaged {
		return fmt.Errorf("outbox: cannot stage state %q", entry.State)
	}
	encoded, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	_, err = o.store.Create(ctx, key, encoded)
	if errors.Is(err, store.ErrExists) {
		return nil
	}
	return err
}

// MarkReady CAS-transitions a staged entry. Ready is idempotent; orphaned and
// absent entries are failures deferred to the relay rather than recreated.
func (o *StoreOutbox) MarkReady(ctx context.Context, key string) error {
	entry, stored, err := o.read(ctx, key)
	if err != nil {
		return err
	}
	if entry.State == OutboxReady {
		return nil
	}
	if entry.State != OutboxStaged {
		return fmt.Errorf("outbox: cannot mark %s ready", entry.State)
	}
	entry.State = OutboxReady
	encoded, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	_, err = o.store.Update(ctx, key, encoded, stored.Revision)
	return err
}

// Flush publishes only a ready entry, waits for acknowledgement, and only then
// deletes exactly the revision read before publication. A lost delete remains
// safe because every retry retains MsgID and data.
func (o *StoreOutbox) Flush(ctx context.Context, key string) error {
	entry, stored, err := o.read(ctx, key)
	if err != nil {
		return err
	}
	if entry.State != OutboxReady {
		return fmt.Errorf("outbox: cannot flush %s entry", entry.State)
	}
	if o.bus == nil {
		return errors.New("outbox: no bus configured")
	}
	if extended, ok := o.bus.(bus.V2); ok {
		_, err = extended.PublishMessage(ctx, bus.Publication{
			Subject: entry.Subject,
			MsgID:   entry.MsgID,
			Data:    append([]byte(nil), entry.Data...),
			Headers: entry.Headers,
			Trace:   bus.TraceContext{Traceparent: entry.Traceparent, Tracestate: entry.Tracestate},
		})
	} else {
		_, err = o.bus.Publish(ctx, entry.Subject, entry.MsgID, entry.Data)
	}
	if err != nil {
		return err
	}
	o.logger.Info("outbox published", "key", key, "subject", entry.Subject, "msg_id", entry.MsgID)
	return o.store.Delete(ctx, key, stored.Revision)
}

func (o *StoreOutbox) read(ctx context.Context, key string) (OutboxEntry, store.Entry, error) {
	if o == nil || o.store == nil {
		return OutboxEntry{}, store.Entry{}, errors.New("outbox: no store configured")
	}
	stored, err := o.store.Get(ctx, key)
	if err != nil {
		return OutboxEntry{}, store.Entry{}, err
	}
	decoder := json.NewDecoder(bytes.NewReader(stored.Value))
	var entry OutboxEntry
	if err := decoder.Decode(&entry); err != nil {
		return OutboxEntry{}, store.Entry{}, fmt.Errorf("outbox: decode %s: %w", key, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return OutboxEntry{}, store.Entry{}, fmt.Errorf("outbox: trailing JSON in %s", key)
		}
		return OutboxEntry{}, store.Entry{}, fmt.Errorf("outbox: trailing data in %s: %w", key, err)
	}
	return entry, stored, nil
}

// hookHeadersOf extracts the hook-path headers (OBS-9 Aegis-Hook-At, D-24
// Aegis-Hook-Source) of one delivered message when the transport exposes them.
// A delivery without hook headers returns nil, so non-hook outbox entries
// publish without headers.
func hookHeadersOf(message bus.Message) map[string]string {
	var headers map[string]string
	if hooked, ok := message.(interface{ HookAt() string }); ok && hooked.HookAt() != "" {
		headers = map[string]string{natsx.HookAtHeader: hooked.HookAt()}
	}
	if sourced, ok := message.(interface{ HookSource() string }); ok && sourced.HookSource() != "" {
		if headers == nil {
			headers = map[string]string{}
		}
		headers[natsx.HookSourceHeader] = sourced.HookSource()
	}
	return headers
}
