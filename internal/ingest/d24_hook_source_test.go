package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"
)

// TestOBS9_D24_StageCarriesHookSource checks that every message the ingest
// stage publishes for a hook, alert events and the dead letter alike, carries
// the hook source beside the hook acceptance time (OBS-9, D-24).
func TestOBS9_D24_StageCarriesHookSource(t *testing.T) {
	wantAt := strconv.FormatInt(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC).UnixMilli(), 10)
	t.Run("alert events", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 70, "am:hook-source", testReceived, []byte(`{"alerts":[{},{}]}`))
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		alerts := publisher.alerts()
		if len(alerts) != 2 {
			t.Fatalf("alert events = %d, want 2", len(alerts))
		}
		for _, alert := range alerts {
			if alert.Headers["Aegis-Hook-Source"] != "alertmanager" || alert.Headers["Aegis-Hook-At"] != wantAt {
				t.Fatalf("alert event headers = %v", alert.Headers)
			}
		}
	})
	t.Run("dead letter", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 71, "am:hook-source-dlq", testReceived, []byte(`{"alerts":[{}]}`))
		key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:hook-source-dlq", 71)
		existing, _ := json.Marshal(Record{ID: key[7:], ReceivedAt: testReceived, Path: AlertPath, Body: json.RawMessage(`{"alerts":[{"other":true}]}`)})
		records.putExisting(key, existing)
		if err := stage.Handle(context.Background(), message); !errors.Is(err, ErrTerminated) {
			t.Fatalf("dead-lettered delivery = %v, want ErrTerminated", err)
		}
		dead := publisher.deadLetters()
		if len(dead) != 1 || dead[0].Headers["Aegis-Hook-Source"] != "alertmanager" || dead[0].Headers["Aegis-Hook-At"] != wantAt {
			t.Fatalf("dead letters = %+v", dead)
		}
	})
}
