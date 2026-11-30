package effectrt

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// stampSyntheticHook completes a synthetic hook envelope at the moment the
// runtime actually publishes it: the instance ingress member of ING-10
// (stampHookIngress) and the received_at member of ING-3, rewritten into the
// RFC 3339 UTC form with milliseconds that ingress itself writes. Transitions
// cannot produce that form: CEL string(timestamp) trims trailing zeros, so
// whatever value the transition supplied is overridden, exactly as the
// instance id is. Non-hook subjects and payloads keep passing through
// unchanged.
func stampSyntheticHook(subject string, data []byte, instance string, now time.Time) ([]byte, error) {
	out, err := stampHookIngress(subject, data, instance)
	if err != nil {
		return nil, err
	}
	return stampHookReceivedAt(subject, out, now)
}

// stampHookReceivedAt normalizes received_at of a hook envelope published on
// aegis.in.* to the millisecond RFC 3339 UTC form of ING-3, using the
// publication time of the pending item. The stamp is independent of the
// instance id: the envelope format holds for every hook message on the
// subject, with or without a known publishing instance.
func stampHookReceivedAt(subject string, data []byte, now time.Time) ([]byte, error) {
	out := append([]byte(nil), data...)
	if !strings.HasPrefix(subject, "aegis.in.") {
		return out, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var envelope map[string]any
	if err := decoder.Decode(&envelope); err != nil || envelope == nil {
		return out, nil
	}
	if envelope["kind"] != "hook" {
		return out, nil
	}
	envelope["received_at"] = now.UTC().Format("2006-01-02T15:04:05.000Z")
	stamped, err := json.Marshal(envelope)
	if err != nil {
		return nil, fmt.Errorf("effectrt: stamp hook received_at: %w", err)
	}
	return stamped, nil
}
