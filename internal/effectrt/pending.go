package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/askripe/aegis/internal/store"
)

func (e *Engine) flushPending(ctx context.Context, record *Record, items []PendingItem) error {
	published := make([]string, 0, len(items))
	for _, item := range items {
		if err := e.applyPending(ctx, item); err != nil {
			return fmt.Errorf("effectrt: flush pending %s: %w", item.ID, err)
		}
		published = append(published, item.ID)
	}
	// Removal uses a fresh record and exact IDs: a concurrent transition's new
	// pending items are never discarded.
	return e.removePending(ctx, record.location, published)
}

func (e *Engine) applyPending(ctx context.Context, item PendingItem) error {
	switch item.Kind {
	case "publish":
		data, err := stampSyntheticHook(item.Subject, item.Data, e.instance, e.clock())
		if err != nil {
			return err
		}
		return e.publisher.Publish(ctx, Publication{Subject: item.Subject, MsgID: item.MsgID,
			Data: data, Headers: e.traceHeaders(ctx, item.Headers)})
	case "timer_arm":
		if item.Timer == nil {
			return errors.New("timer_arm has no timer")
		}
		return e.scheduler.Arm(ctx, *item.Timer)
	case "timer_cancel":
		return e.scheduler.Cancel(ctx, item.TimerID)
	case "put":
		if item.Put == nil || e.data == nil {
			return errors.New("put has no data store or operation")
		}
		return e.applyPut(ctx, *item.Put)
	case "compact":
		if item.Compact == nil || e.data == nil {
			return errors.New("compact has no data store or operation")
		}
		return store.CompactMembership(ctx, e.data, item.Compact.Link, item.Compact.Episode, item.Compact.Value, e.compact)
	case "halt":
		if item.Halt == nil || e.catalog == nil {
			return errors.New("halt has no catalog store or operation")
		}
		_, err := e.applyHalt(ctx, *item.Halt)
		return err
	default:
		return fmt.Errorf("unknown pending kind %q", item.Kind)
	}
}

func (e *Engine) applyPut(ctx context.Context, put Put) error {
	switch put.Mode {
	case "create_or_keep":
		value, err := json.Marshal(put.Value)
		if err != nil {
			return err
		}
		_, err = e.data.Create(ctx, put.Key, value)
		if errors.Is(err, store.ErrExists) {
			// Create-only replay does not extend the per-key membership TTL.
			return nil
		}
		return err
	case "add_link":
		link, _ := put.Value["link"].(string)
		if link == "" {
			return errors.New("add_link has no link")
		}
		for {
			if err := context.Cause(ctx); err != nil {
				return err
			}
			entry, err := e.data.Get(ctx, put.Key)
			if errors.Is(err, store.ErrNotFound) {
				value, _ := json.Marshal(map[string]any{"link": link, "links": []string{link}})
				_, createErr := e.data.Create(ctx, put.Key, value)
				if createErr == nil {
					return nil
				}
				if errors.Is(createErr, store.ErrExists) {
					continue
				}
				return createErr
			}
			if err != nil {
				return err
			}
			var current map[string]any
			if err := json.Unmarshal(entry.Value, &current); err != nil {
				return err
			}
			links, _ := current["links"].([]any)
			if _, present := current["links"]; !present {
				// YT-5/MIG-1: a v1 value without links reads as [link], so the
				// original entry stays in the list the update writes.
				if first, ok := current["link"].(string); ok && first != "" {
					links = []any{first}
				}
			}
			found := false
			for _, existing := range links {
				if existing == link {
					found = true
					break
				}
			}
			if found {
				return nil
			}
			links = append(links, link)
			current["links"] = links
			// The original top-level link is deliberately untouched.
			value, _ := json.Marshal(current)
			if _, err := e.data.Update(ctx, put.Key, value, entry.Revision); err != nil {
				if errors.Is(err, store.ErrRevision) {
					continue
				}
				return err
			}
			return nil
		}
	default:
		return fmt.Errorf("unsupported put mode %q", put.Mode)
	}
}

func (e *Engine) applyHalt(ctx context.Context, operation HaltOperation) (bool, error) {
	key := "halt." + operation.Type
	for {
		if err := context.Cause(ctx); err != nil {
			return false, err
		}
		entry, err := e.catalog.Get(ctx, key)
		exists := err == nil
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return false, err
		}
		state := HaltRecord{}
		var revision uint64
		if exists {
			revision = entry.Revision
			if err := json.Unmarshal(entry.Value, &state); err != nil {
				return false, err
			}
		}
		if haltOpApplied(state, operation.Op) {
			e.halts.Set(operation.Type, state.Halted, state.Failures, state.LastOp)
			e.metrics.ModuleHalted(operation.Type, state.Halted)
			return false, nil
		}
		switch operation.Outcome {
		case "compensated", "compensation_failed":
			state.Failures++
			if state.Failures >= e.group.HaltAfter && !state.Halted {
				state.Halted = true
				state.Since = formatTime(e.clock())
			}
		case "committed", "skipped":
			state.Failures = 0
		default:
			return false, fmt.Errorf("unknown group outcome %q", operation.Outcome)
		}
		state.LastOp = operation.Op
		state.RecentOps = appendRecentHaltOp(state.RecentOps, operation.Op)
		encoded, _ := json.Marshal(state)
		if exists {
			_, err = e.catalog.Update(ctx, key, encoded, revision)
		} else {
			_, err = e.catalog.Create(ctx, key, encoded)
		}
		if errors.Is(err, store.ErrRevision) || errors.Is(err, store.ErrExists) {
			continue
		}
		if err != nil {
			return false, err
		}
		previous := e.halts.State(operation.Type)
		e.halts.Set(operation.Type, state.Halted, state.Failures, state.LastOp)
		if state.Halted && previous.LastOp != state.LastOp {
			e.logger.Error("module halted", "type", operation.Type, "failures", state.Failures, "last_op", state.LastOp)
		}
		e.metrics.ModuleHalted(operation.Type, state.Halted)
		return true, nil
	}
}

// haltOpApplied reports whether the group operation was already counted: its
// id is the last op or one of the bounded recent ops (D-33). A record written
// before recent_ops existed reads as empty and keeps the last_op check.
func haltOpApplied(state HaltRecord, op string) bool {
	if state.LastOp == op {
		return true
	}
	return containsString(state.RecentOps, op)
}

// appendRecentHaltOp bounds the replay window of applied halt operations,
// dropping the oldest entries first.
func appendRecentHaltOp(recent []string, op string) []string {
	out := append([]string(nil), recent...)
	out = append(out, op)
	if len(out) > MaxRecentHaltOps {
		out = out[len(out)-MaxRecentHaltOps:]
	}
	return out
}

// MemberTTL reports the policy supplied by the host; natsx enforces it on the
// actual Create call, not through a forbidden TTL member in transition output.
func (e *Engine) MemberTTL() time.Duration { return e.memberTTL }
