// Package ingress implements the stateless v2 webhook HTTP role. Its only
// persistent operation is an acknowledged publication through bus.V2.
package ingress

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
)

const (
	AlertmanagerPath = "/v1/alertmanager"
	YouTrackPath     = "/v1/youtrack"
	CommentPath      = "/v1/youtrack/comment"

	YouTrackSubject = "aegis.in.youtrack.state"

	// HookAtHeader carries hook acceptance as Unix epoch milliseconds. Later
	// stages copy it unchanged for hook-age observations.
	HookAtHeader = "Aegis-Hook-At"

	// HookSourceHeader carries the source of the accepted hook (the route
	// source, alertmanager or youtrack). It is set and copied exactly like
	// HookAtHeader so that the final event of the path can label
	// aegis_hook_final_seconds (OBS-9, D-24).
	HookSourceHeader = "Aegis-Hook-Source"
)

// HookEnvelope is the single JSON value stored on an ingress hook subject.
// ReceivedAt is a string so its required millisecond representation survives
// marshaling and deterministic ingestion unchanged.
type HookEnvelope struct {
	Version    int             `json:"v"`
	Kind       string          `json:"kind"`
	Source     string          `json:"source"`
	Type       string          `json:"type"`
	DedupKey   string          `json:"dedup_key"`
	ReceivedAt string          `json:"received_at"`
	Ingress    string          `json:"ingress"`
	Principal  string          `json:"principal"`
	Body       json.RawMessage `json:"body"`
}

func receivedText(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

func hash40(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:20])
}

// AlertmanagerDedupKey applies the EFR-11 compact, sorted-key JSON and number
// rules to a complete request body.
func AlertmanagerDedupKey(body []byte) (string, error) {
	canonical, err := canonicalJSON(body)
	if err != nil {
		return "", err
	}
	return "am:" + hash40(string(canonical)), nil
}

// StateDedupKey is shared by installed workflow callbacks and synthetic
// resolutions. changedAt is always YouTrack's own issue-change time.
func StateDedupKey(issue string, resolved bool, changedAt int64) string {
	framed := issue + "\n" + strconv.FormatBool(resolved) + "\n" + strconv.FormatInt(changedAt, 10)
	return "yts:" + hash40(framed)
}

// CommentDedupKey gives one YouTrack comment one stable hook identity.
func CommentDedupKey(commentID string) string { return "ytc:" + hash40(commentID) }

func requestDedupKey(t time.Time) (string, error) {
	id, err := ulid.New(ulid.Timestamp(t), rand.Reader)
	if err != nil {
		return "", fmt.Errorf("ingress: request ULID: %w", err)
	}
	return "yts-req:" + id.String(), nil
}

func youTrackDedupKey(hookType string, body []byte, receivedAt time.Time) (string, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(body, &object); err != nil || object == nil {
		if hookType == "state" {
			// RV-3: a valid non-object JSON body on the state route is
			// published as the same JSON value and closure interprets it; it
			// carries no key fields, so it takes the legacy non-deduplicated
			// request identity (the only ING-4 key allowed to vary).
			return requestDedupKey(receivedAt)
		}
		return "", fmt.Errorf("YouTrack hook body is not an object")
	}
	issue, ok := rawString(object, "issue")
	if !ok {
		return "", fmt.Errorf("YouTrack hook issue is missing or not a string")
	}
	if hookType == "comment" {
		commentID, ok := rawString(object, "comment_id")
		if !ok {
			return "", fmt.Errorf("YouTrack comment_id is missing or not a string")
		}
		return CommentDedupKey(commentID), nil
	}
	resolved, ok := rawBool(object, "resolved")
	if !ok {
		return "", fmt.Errorf("YouTrack state resolved is missing or not a boolean")
	}
	raw, present := object["changed_at"]
	if !present {
		// updated_ms is deliberately not inspected: without changed_at this is
		// the legacy, non-deduplicated request path.
		return requestDedupKey(receivedAt)
	}
	changedAt, ok := rawInteger(raw)
	if !ok {
		return "", fmt.Errorf("YouTrack state changed_at is not an integer")
	}
	return StateDedupKey(issue, resolved, changedAt), nil
}

func rawString(object map[string]json.RawMessage, name string) (string, bool) {
	raw, ok := object[name]
	if !ok {
		return "", false
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", false
	}
	return value, true
}

func rawBool(object map[string]json.RawMessage, name string) (bool, bool) {
	raw, ok := object[name]
	if !ok {
		return false, false
	}
	var value bool
	if err := json.Unmarshal(raw, &value); err != nil {
		return false, false
	}
	return value, true
}

func rawInteger(raw json.RawMessage) (int64, bool) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return 0, false
	}
	number, ok := value.(json.Number)
	if !ok || strings.ContainsAny(number.String(), ".eE") {
		return 0, false
	}
	n, err := strconv.ParseInt(number.String(), 10, 64)
	return n, err == nil
}

// canonicalJSON uses the same number conversion as CEL JSON input: an integer
// literal fitting int64 stays an integer; every other number uses float64.
// encoding/json sorts map keys and emits the compact representation.
func canonicalJSON(body []byte) ([]byte, error) {
	var probe any
	if err := json.Unmarshal(body, &probe); err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	normalized, err := normalizeNumbers(value)
	if err != nil {
		return nil, err
	}
	return json.Marshal(normalized)
}

func normalizeNumbers(value any) (any, error) {
	switch v := value.(type) {
	case json.Number:
		text := v.String()
		if !strings.ContainsAny(text, ".eE") {
			if n, err := strconv.ParseInt(text, 10, 64); err == nil {
				return n, nil
			}
		}
		n, err := strconv.ParseFloat(text, 64)
		if err != nil || math.IsInf(n, 0) || math.IsNaN(n) {
			return nil, fmt.Errorf("invalid JSON number")
		}
		return n, nil
	case map[string]any:
		for key, item := range v {
			normalized, err := normalizeNumbers(item)
			if err != nil {
				return nil, err
			}
			v[key] = normalized
		}
		return v, nil
	case []any:
		for i, item := range v {
			normalized, err := normalizeNumbers(item)
			if err != nil {
				return nil, err
			}
			v[i] = normalized
		}
		return v, nil
	default:
		return value, nil
	}
}
