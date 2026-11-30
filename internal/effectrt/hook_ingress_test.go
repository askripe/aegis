package effectrt

import (
	"bytes"
	"encoding/json"
	"testing"
)

// TestING10SyntheticHookCarriesPublishingInstance covers the runtime stamping
// of the ingress member of synthetic hooks (ING-10, RV-19).
func TestING10SyntheticHookCarriesPublishingInstance(t *testing.T) {
	hook := []byte(`{"v":1,"kind":"hook","source":"youtrack","type":"state","dedup_key":"yts:abc","ingress":"","principal":"aegis","body":{"issue":"SRE-12","resolved":true,"changed_at":1795430400123}}`)
	t.Run("hook on aegis.in is stamped and keeps exact numbers", func(t *testing.T) {
		out, err := stampHookIngress("aegis.in.youtrack.state", hook, "host-7")
		if err != nil {
			t.Fatal(err)
		}
		var envelope map[string]any
		decoder := json.NewDecoder(bytes.NewReader(out))
		decoder.UseNumber()
		if err := decoder.Decode(&envelope); err != nil {
			t.Fatal(err)
		}
		body := envelope["body"].(map[string]any)
		if envelope["ingress"] != "host-7" || body["changed_at"].(json.Number).String() != "1795430400123" || envelope["principal"] != "aegis" || envelope["dedup_key"] != "yts:abc" {
			t.Fatalf("stamped envelope = %s", out)
		}
	})
	for _, tc := range []struct {
		name, subject, instance string
		data                    []byte
	}{
		{"other subject", "aegis.sig.link", "host-7", hook},
		{"no instance", "aegis.in.youtrack.state", "", hook},
		{"not a hook", "aegis.in.youtrack.state", "host-7", []byte(`{"kind":"other","ingress":""}`)},
		{"not json", "aegis.in.youtrack.state", "host-7", []byte(`not json`)},
	} {
		t.Run(tc.name+" is unchanged", func(t *testing.T) {
			out, err := stampHookIngress(tc.subject, tc.data, tc.instance)
			if err != nil || string(out) != string(tc.data) {
				t.Fatalf("out = %s, err %v", out, err)
			}
		})
	}
}
