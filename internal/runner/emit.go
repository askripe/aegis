package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/celenv"
	"github.com/askripe/aegis/internal/procedure"
)

func (rn *run) emit(ctx context.Context, step *procedure.Step, vars celenv.Vars) (string, error) {
	key, err := rn.evalString(step.Key, vars)
	if err != nil {
		return "", err
	}
	msgID, err := rn.evalString(step.MsgID, vars)
	if err != nil {
		return "", err
	}
	if key == "" || msgID == "" {
		return "", rn.own(errors.New("emit key and msg_id must be non-empty strings"))
	}
	value, err := step.Data.Eval(vars)
	if err != nil {
		return "", err
	}
	native, err := value.Native()
	if err != nil {
		return "", rn.own(err)
	}
	createdAt := rn.r.d.Now().UTC().Truncate(time.Millisecond).Format(outboxTimestampLayout)
	if object, ok := native.(map[string]any); ok {
		object["created_at"] = createdAt
	}
	if step.Bound != nil {
		if err := applyEmitBound(native, step.Bound, step.Data.LiteralKeys()); err != nil {
			return "", rn.word(step.Error, vars, err)
		}
	}
	encoded, err := encodeEmitData(native, step.Data.LiteralKeys())
	if err != nil {
		return "", rn.own(err)
	}
	entry := OutboxEntry{
		Subject:   step.Subject,
		MsgID:     msgID,
		Data:      json.RawMessage(encoded),
		CreatedAt: createdAt,
		State:     OutboxStaged,
	}
	trace := bus.TraceFromContext(ctx)
	if trace.Traceparent == "" && rn.msg != nil {
		// Direct v1 calls have no handling span on their context; retain the
		// delivered parent. Host calls use the child span from the consumer.
		trace = bus.TraceFromMessage(rn.msg)
	}
	entry.Traceparent, entry.Tracestate = trace.Traceparent, trace.Tracestate
	if rn.msg != nil {
		// The deferred publication of a hook path carries the hook-path headers
		// of the delivery that staged it (OBS-9, D-24), like traceparent.
		entry.Headers = hookHeadersOf(rn.msg)
	}
	if step.Guard != nil {
		guardKey, err := rn.evalString(step.Guard.Key, vars)
		if err != nil {
			return "", err
		}
		member, err := rn.evalString(step.Guard.Member, vars)
		if err != nil {
			return "", err
		}
		equals, err := rn.evalString(step.Guard.Equals, vars)
		if err != nil {
			return "", err
		}
		entry.Guard = &OutboxGuard{Store: procedure.StoreData, Key: guardKey, Member: member, Equals: equals}
	}
	if rn.r.d.Outbox == nil {
		return "", rn.word(step.Error, vars, errors.New("runner: no outbox configured"))
	}
	if err := rn.inProgress(ctx, step.InProgress, vars); err != nil {
		return "", err
	}
	callCtx, cancel := context.WithTimeout(ctx, StoreTimeout)
	err = rn.r.d.Outbox.Stage(callCtx, key, entry)
	cancel()
	if err != nil {
		return "", rn.word(step.Error, vars, err)
	}
	if rn.emitSeen == nil {
		rn.emitSeen = map[string]bool{}
	}
	if !rn.emitSeen[key] {
		rn.emitSeen[key] = true
		rn.emitted = append(rn.emitted, key)
	}
	return key, nil
}

func applyEmitBound(native any, bound *procedure.EmitBound, literalKeys []string) error {
	object, ok := native.(map[string]any)
	if !ok {
		return errors.New("emit bound requires object data")
	}
	memberValue, present := object[bound.Member]
	if !present {
		return fmt.Errorf("emit bound member %s is absent", bound.Member)
	}
	members, ok := memberValue.(map[string]any)
	if !ok {
		return fmt.Errorf("emit bound member %s is not an object", bound.Member)
	}
	truncated := false
	for key, value := range members {
		encoded, err := json.Marshal(value)
		if err != nil {
			return err
		}
		if int64(len(encoded)) > bound.ValueMaxBytes {
			delete(members, key)
			truncated = true
		}
	}
	object[bound.Member+"_truncated"] = truncated
	encoded, err := encodeEmitData(object, literalKeys)
	if err != nil {
		return err
	}
	if int64(len(encoded)) <= bound.TotalMaxBytes {
		return nil
	}
	keys := make([]string, 0, len(members))
	for key := range members {
		keys = append(keys, key)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(keys)))
	for _, key := range keys {
		delete(members, key)
		truncated = true
		object[bound.Member+"_truncated"] = true
		encoded, err = encodeEmitData(object, literalKeys)
		if err != nil {
			return err
		}
		if int64(len(encoded)) <= bound.TotalMaxBytes {
			return nil
		}
	}
	return fmt.Errorf("emit data exceeds total_max_bytes %d", bound.TotalMaxBytes)
}

// encodeEmitData retains the ordered top-level map-literal keys of PRC-8 and
// sorts every other key, including created_at and bound bookkeeping members.
func encodeEmitData(native any, literalKeys []string) ([]byte, error) {
	object, ok := native.(map[string]any)
	if !ok || literalKeys == nil {
		return json.Marshal(native)
	}
	seen := map[string]bool{}
	keys := []string{}
	for _, key := range literalKeys {
		if _, present := object[key]; present && !seen[key] {
			seen[key] = true
			keys = append(keys, key)
		}
	}
	rest := []string{}
	for key := range object {
		if !seen[key] {
			rest = append(rest, key)
		}
	}
	sort.Strings(rest)
	keys = append(keys, rest...)
	var out bytes.Buffer
	out.WriteByte('{')
	for i, key := range keys {
		if i != 0 {
			out.WriteByte(',')
		}
		encodedKey, err := json.Marshal(key)
		if err != nil {
			return nil, err
		}
		encodedValue, err := json.Marshal(object[key])
		if err != nil {
			return nil, err
		}
		out.Write(encodedKey)
		out.WriteByte(':')
		out.Write(encodedValue)
	}
	out.WriteByte('}')
	return out.Bytes(), nil
}

// flushEmitted performs the OBX-4 post-success ready/flush boundary. A relay
// failure is logged and deferred, never changes a successful procedure into a
// redelivery, and never skips later keys.
func (rn *run) flushEmitted(ctx context.Context) {
	if len(rn.emitted) == 0 || rn.r.d.Outbox == nil {
		return
	}
	for _, key := range rn.emitted {
		callCtx, cancel := context.WithTimeout(ctx, StoreTimeout)
		err := rn.r.d.Outbox.MarkReady(callCtx, key)
		cancel()
		if err == nil {
			callCtx, cancel = context.WithTimeout(ctx, StoreTimeout)
			err = rn.r.d.Outbox.Flush(callCtx, key)
			cancel()
		}
		if err != nil {
			rn.r.lg.Warn("outbox flush deferred", "key", key, "error", err.Error())
		}
	}
}
