package ingest

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

// TestMOD24AlertEventCarriesLinkingInput checks the complete stage payload.
func TestMOD24AlertEventCarriesLinkingInput(t *testing.T) {
	records, publisher := newMemoryStore(), newStageBus()
	stage, _ := newTestStage(records, publisher)
	body := []byte(`{"externalURL":"http://am.example","receiver":"aegis","alerts":[` +
		`{"status":"firing","labels":{"alertname":"AegisRoute","team":"sre"},"annotations":{"runbook_url":"https://runbook.example/a","summary":"not copied"},"startsAt":"2026-11-24T09:59:00Z","endsAt":"0001-01-01T00:00:00Z","generatorURL":"http://gen.example"},` +
		`{"status":"resolved","labels":{"alertname":"Second"},"startsAt":"2026-11-24T09:00:00Z"}]}`)
	message := makeHook(t, 120, "am:fields", testReceived, body)
	if err := stage.Handle(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:fields", 120)
	alerts := publisher.alerts()
	if len(alerts) != 2 {
		t.Fatalf("published %d alert events, want 2", len(alerts))
	}
	want := []map[string]any{
		{
			"schema_version": float64(2), "record": key, "alert": float64(0), "externalURL": "http://am.example",
			"status": "firing", "alertname": "AegisRoute", "labels": map[string]any{"alertname": "AegisRoute", "team": "sre"},
			"starts_at": "2026-11-24T09:59:00Z", "runbook_url": "https://runbook.example/a",
		},
		{
			"schema_version": float64(2), "record": key, "alert": float64(1), "externalURL": "http://am.example",
			"status": "resolved", "alertname": "Second", "labels": map[string]any{"alertname": "Second"},
			"starts_at": "2026-11-24T09:00:00Z",
		},
	}
	for index, publication := range alerts {
		var event map[string]any
		if err := json.Unmarshal(publication.Data, &event); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(event, want[index]) {
			t.Fatalf("event %d = %v, want %v", index, event, want[index])
		}
	}
}

// TestMOD24AlertEventOmitsMalformedFields checks field omission at publication.
func TestMOD24AlertEventOmitsMalformedFields(t *testing.T) {
	cases := []struct {
		name string
		body string
		want map[string]any
	}{
		{
			name: "wrong types",
			body: `{"externalURL":5,"alerts":[{"status":1,"labels":{"alertname":7},"annotations":{"runbook_url":3},"startsAt":false}]}`,
			want: map[string]any{"schema_version": float64(2), "record": "K", "alert": float64(0)},
		},
		{
			name: "non-object alert element",
			body: `{"alerts":["text"]}`,
			want: map[string]any{"schema_version": float64(2), "record": "K", "alert": float64(0)},
		},
		{
			name: "wrong alert type omits every alert field",
			body: `{"externalURL":"http://am.example","alerts":[{"status":1,"labels":{"alertname":"AegisRoute"}}]}`,
			want: map[string]any{"schema_version": float64(2), "record": "K", "alert": float64(0), "externalURL": "http://am.example"},
		},
		{
			name: "wrong alertname type keeps the labels object",
			body: `{"alerts":[{"labels":{"alertname":7}}]}`,
			want: map[string]any{"schema_version": float64(2), "record": "K", "alert": float64(0), "labels": map[string]any{"alertname": float64(7)}},
		},
		{
			name: "labels without alertname",
			body: `{"alerts":[{"labels":{"team":"sre"}}]}`,
			want: map[string]any{"schema_version": float64(2), "record": "K", "alert": float64(0), "labels": map[string]any{"team": "sre"}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			events, err := alertEvents([]byte(tc.body), "K")
			if err != nil || len(events) != 1 {
				t.Fatalf("events = %d, err %v", len(events), err)
			}
			var event map[string]any
			if err := json.Unmarshal(events[0], &event); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(event, tc.want) {
				t.Fatalf("event = %v, want %v", event, tc.want)
			}
		})
	}
}

// TestAlertEventCountFollowsMOD9 keeps the zero-alert rules of MOD-9.
func TestAlertEventCountFollowsMOD9(t *testing.T) {
	for body, want := range map[string]int{
		`{}`:                             0,
		`{"alerts":null}`:                0,
		`{"alerts":{}}`:                  0,
		`[]`:                             0,
		`{"alerts":[{}],"alerts":[]}`:    0,
		`{"alerts":[],"alerts":[{},{}]}`: 2,
	} {
		events, err := alertEvents([]byte(body), "K")
		if err != nil || len(events) != want {
			t.Fatalf("%s: events = %d, err %v; want %d", body, len(events), err, want)
		}
	}
}
