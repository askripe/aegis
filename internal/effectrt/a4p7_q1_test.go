package effectrt

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
)

// TestF1148ProcessMessageWithoutMetadataTerminated checks IF-24: invalid delivery metadata causes
// one terminal attempt and no handler invocation.
func TestF1148ProcessMessageWithoutMetadataTerminated(t *testing.T) {
	m := newMeteredEngine(t, rootYAML(`  start: '{"state":"idle"}'`), nil, nil)
	var out bytes.Buffer
	m.engine.logger = slog.New(slog.NewJSONHandler(&out, nil))
	msg := &metadataFailMsg{fakeJSMsg: &fakeJSMsg{subject: "aegis.ticket", data: []byte(`{}`), headers: nats.Header{}}}
	settleProcessMessage(context.Background(), m.engine, "proc-enrich", msg, nil)
	if msg.terms != 1 || msg.naks != 0 {
		t.Fatalf("terms=%d naks=%d, want 1 and 0", msg.terms, msg.naks)
	}
	if m.log.has("consumed proc-enrich term") != 1 || m.log.has("consumed proc-enrich nak") != 0 {
		t.Fatalf("events %v", m.log.snapshot())
	}
	found := 0
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] != "consumer message without metadata" {
			continue
		}
		found++
		if record["level"] != "ERROR" || record["consumer"] != "proc-enrich" || record["subject"] != msg.subject {
			t.Fatalf("record %v", record)
		}
	}
	if found != 1 {
		t.Fatalf("%d records `consumer message without metadata`, want 1; log %s", found, out.String())
	}
}
