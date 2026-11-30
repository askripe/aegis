package ingest

import "encoding/json"

// AlertEventSchemaVersion is the version of the aegis.alert payload that the
// link process reads (LNK-2).
const AlertEventSchemaVersion = 2

// alertEvents applies MOD-9 (only the last top-level alerts member matters;
// missing, null, non-array or non-object input means zero alerts) and builds
// one aegis.alert payload per element of body.alerts. Each
// payload carries the record key and alert index of MOD-15 plus the alert
// fields of LNK-2 and the notification externalURL needed by YT-8 (fork D-20).
// A field that is absent or of the wrong type in the notification is omitted,
// so the link transition declines the event as bad_payload (LNK-12).
func alertEvents(body []byte, key string) ([][]byte, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil || top == nil {
		return nil, nil
	}
	raw, ok := top["alerts"]
	if !ok {
		return nil, nil
	}
	var alerts []json.RawMessage
	if err := json.Unmarshal(raw, &alerts); err != nil {
		return nil, nil
	}
	var externalURL *string
	if value, ok := top["externalURL"]; ok {
		var text string
		if json.Unmarshal(value, &text) == nil {
			externalURL = &text
		}
	}
	events := make([][]byte, 0, len(alerts))
	for index, element := range alerts {
		event := map[string]any{
			"schema_version": AlertEventSchemaVersion,
			"record":         key,
			"alert":          index,
		}
		if externalURL != nil {
			event["externalURL"] = *externalURL
		}
		var alert struct {
			Status      *string        `json:"status"`
			Labels      map[string]any `json:"labels"`
			Annotations map[string]any `json:"annotations"`
			StartsAt    *string        `json:"startsAt"`
		}
		if json.Unmarshal(element, &alert) == nil {
			if alert.Status != nil {
				event["status"] = *alert.Status
			}
			if alert.StartsAt != nil {
				event["starts_at"] = *alert.StartsAt
			}
			if alert.Labels != nil {
				event["labels"] = alert.Labels
				if name, ok := alert.Labels["alertname"].(string); ok {
					event["alertname"] = name
				}
			}
			if url, ok := alert.Annotations["runbook_url"].(string); ok {
				event["runbook_url"] = url
			}
		}
		encoded, err := json.Marshal(event)
		if err != nil {
			return nil, err
		}
		events = append(events, encoded)
	}
	return events, nil
}
