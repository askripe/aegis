package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

// TestAlertEventCarriesNoAnnotationsTokensOrImageBytes feeds one hook whose
// alert carries a raw annotation text, a token-like annotation value and an
// image-bytes member, and asserts the alert-event payloads the stage publishes
// (the shaped output every downstream process record is built from) hold only
// the fixed members: schema_version, record, alert, externalURL, status,
// starts_at, labels, alertname and runbook_url (MOD-24, ENR-22). None of the
// annotation text, the token value or the image bytes survives the boundary.
// The records-bucket record itself keeps the raw body by design (MOD-7), so
// the no-secrets guarantee for process state starts here.
func TestAlertEventCarriesNoAnnotationsTokensOrImageBytes(t *testing.T) {
	records, publisher := newMemoryStore(), newStageBus()
	stage, _ := newTestStage(records, publisher)
	const (
		annotationText = "customer order volumes are below the watermark"
		tokenValue     = "glcbt-abcdef0123456789-not-a-real-token"
		imageBytes     = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
	)
	body := []byte(`{"externalURL":"http://am.example","alerts":[{` +
		`"status":"firing",` +
		`"labels":{"alertname":"AegisRoute","team":"sre"},` +
		`"annotations":{"summary":"` + annotationText + `","api_token":"` + tokenValue + `"},` +
		`"startsAt":"2026-11-24T09:59:00Z",` +
		`"image":{"mime":"image/png","bytes":"` + imageBytes + `"}}]}`)
	message := makeHook(t, 121, "am:secrets", testReceived, body)
	if err := stage.Handle(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:secrets", 121)
	alerts := publisher.alerts()
	if len(alerts) != 1 {
		t.Fatalf("published %d alert events, want 1", len(alerts))
	}
	want := map[string]any{
		"schema_version": float64(2), "record": key, "alert": float64(0),
		"externalURL": "http://am.example", "status": "firing",
		"alertname": "AegisRoute", "labels": map[string]any{"alertname": "AegisRoute", "team": "sre"},
		"starts_at": "2026-11-24T09:59:00Z",
	}
	var event map[string]any
	if err := json.Unmarshal(alerts[0].Data, &event); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(event, want) {
		t.Fatalf("event = %v, want exactly the fixed members %v", event, want)
	}
	for _, forbidden := range []string{annotationText, tokenValue, imageBytes, "annotations", "api_token", "image"} {
		if bytes.Contains(alerts[0].Data, []byte(forbidden)) {
			t.Fatalf("alert event leaked %q: %s", forbidden, alerts[0].Data)
		}
	}
}
