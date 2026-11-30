package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
)

// PendingPublication is the publication shape embedded in a process record's
// pending list. Other process record members are retained as raw JSON values
// during exact-ID removal.
type PendingPublication struct {
	ID          string            `json:"id"`
	Kind        string            `json:"kind,omitempty"`
	Subject     string            `json:"subject"`
	MsgID       string            `json:"msg_id"`
	Data        json.RawMessage   `json:"data"`
	Headers     map[string]string `json:"headers,omitempty"`
	Traceparent string            `json:"traceparent,omitempty"`
	Tracestate  string            `json:"tracestate,omitempty"`
}

// FlushProcessPending publishes committed pending publications in list order,
// then removes only successfully published IDs. It belongs to the host handling
// the delivery and deliberately requires neither scheduler nor sweep lease.
func FlushProcessPending(ctx context.Context, processes store.Store, key string, publisher scheduler.Publisher, logger *slog.Logger) error {
	if processes == nil || publisher == nil {
		return errors.New("outbox: process store and publisher are required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	entry, err := processes.Get(ctx, key)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("outbox: read process pending %s: %w", key, err)
	}
	_, pending, err := decodeProcessRecord(entry.Value)
	if err != nil {
		return fmt.Errorf("outbox: decode process pending %s: %w", key, err)
	}
	published := make([]string, 0, len(pending))
	for _, raw := range pending {
		var item PendingPublication
		if err := json.Unmarshal(raw, &item); err != nil {
			return fmt.Errorf("outbox: decode pending item in %s: %w", key, err)
		}
		if item.ID == "" || item.Subject == "" || item.MsgID == "" {
			return fmt.Errorf("outbox: pending item in %s lacks id, subject, or msg_id", key)
		}
		data := item.Data
		if len(data) == 0 {
			data = json.RawMessage("null")
		}
		trace := bus.TraceContext{Traceparent: item.Traceparent, Tracestate: item.Tracestate}
		headers := make(map[string]string, len(item.Headers))
		for name, value := range item.Headers {
			switch {
			case strings.EqualFold(name, "Nats-Msg-Id"), strings.EqualFold(name, "Nats-Schedule"),
				strings.EqualFold(name, "Nats-Msg-TTL"), strings.EqualFold(name, "Delay"), strings.EqualFold(name, "Deliver-At"):
				continue
			case strings.EqualFold(name, "traceparent"):
				if trace.Traceparent == "" {
					trace.Traceparent = value
				}
			case strings.EqualFold(name, "tracestate"):
				if trace.Tracestate == "" {
					trace.Tracestate = value
				}
			default:
				headers[name] = value
			}
		}
		if _, err := publisher.PublishMessage(ctx, bus.Publication{Subject: item.Subject, MsgID: item.MsgID, Data: data,
			Headers: headers, Trace: trace}); err != nil {
			removeErr := RemovePending(ctx, processes, key, published)
			return errors.Join(fmt.Errorf("outbox: publish process pending %s item %s: %w", key, item.ID, err), removeErr)
		}
		published = append(published, item.ID)
		logger.Info("outbox published", "pid", key, "subject", item.Subject, "msg_id", item.MsgID)
	}
	return RemovePending(ctx, processes, key, published)
}

// RemovePending re-reads on every revision conflict and removes exactly ids;
// newly committed pending items and all foreign process members are preserved.
func RemovePending(ctx context.Context, processes store.Store, key string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	remove := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		remove[id] = struct{}{}
	}
	for {
		entry, err := processes.Get(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("outbox: re-read process pending %s: %w", key, err)
		}
		record, pending, err := decodeProcessRecord(entry.Value)
		if err != nil {
			return fmt.Errorf("outbox: decode process pending %s: %w", key, err)
		}
		kept := make([]json.RawMessage, 0, len(pending))
		removed := false
		for _, raw := range pending {
			var identity struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(raw, &identity); err != nil {
				return fmt.Errorf("outbox: decode pending identity in %s: %w", key, err)
			}
			if _, ok := remove[identity.ID]; ok {
				removed = true
				continue
			}
			kept = append(kept, raw)
		}
		if !removed {
			return nil
		}
		encodedPending, err := json.Marshal(kept)
		if err != nil {
			return err
		}
		record["pending"] = encodedPending
		value, err := marshalRawRecord(record)
		if err != nil {
			return err
		}
		if _, err := processes.Update(ctx, key, value, entry.Revision); err != nil {
			if errors.Is(err, store.ErrRevision) {
				continue
			}
			return fmt.Errorf("outbox: remove process pending %s: %w", key, err)
		}
		return nil
	}
}

func decodeProcessRecord(value []byte) (map[string]json.RawMessage, []json.RawMessage, error) {
	var record map[string]json.RawMessage
	decoder := json.NewDecoder(bytes.NewReader(value))
	if err := decoder.Decode(&record); err != nil || record == nil {
		return nil, nil, errors.New("process record is not a JSON object")
	}
	raw, ok := record["pending"]
	if !ok || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return record, nil, nil
	}
	var pending []json.RawMessage
	if err := json.Unmarshal(raw, &pending); err != nil {
		return nil, nil, errors.New("process pending is not a list")
	}
	return record, pending, nil
}

func marshalRawRecord(record map[string]json.RawMessage) ([]byte, error) {
	// The standard encoder preserves every raw nested value and sorts record keys;
	// no transition data is decoded or re-typed during pending removal.
	return json.Marshal(record)
}
