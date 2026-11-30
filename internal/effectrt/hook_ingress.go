package effectrt

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// stampHookIngress sets the ingress member of a synthetic hook envelope that a
// transition publishes on aegis.in.* to the publishing host instance (ING-10).
// Definitions cannot know the instance: transitions are pure (PRC-23), so the
// runtime stamps the value when it actually publishes, also after a crash
// recovery by another host. Other subjects, payloads that are not hook
// envelopes and engines without an instance id are published unchanged.
func stampHookIngress(subject string, data []byte, instance string) ([]byte, error) {
	out := append([]byte(nil), data...)
	if instance == "" || !strings.HasPrefix(subject, "aegis.in.") {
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
	envelope["ingress"] = instance
	stamped, err := json.Marshal(envelope)
	if err != nil {
		return nil, fmt.Errorf("effectrt: stamp hook ingress: %w", err)
	}
	return stamped, nil
}
