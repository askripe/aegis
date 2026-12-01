package ticket

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// snapshotMembers are the only members a stored repeat payload may carry: the
// TEV-1 alert snapshot plus status (TKM-14, TEV-5).
var snapshotMembers = map[string]bool{
	"record": true, "alert": true, "alertname": true, "status": true, "labels": true,
	"labels_truncated": true, "starts_at": true, "runbook_url": true,
}

const (
	oversizedValueLen = 20 * 1024
	descriptionLen    = 3 * 1024
)

// oversizedLabels cannot be stored whole: two values exceed 1 KiB and the
// twenty 1000-byte values exceed 16 KiB together.
func oversizedLabels() map[string]any {
	labels := map[string]any{
		"alertname":   "CbRtOrderExecLatency",
		"team":        "example",
		"description": strings.Repeat("d", descriptionLen),
		"big":         strings.Repeat("x", oversizedValueLen),
	}
	for i := 0; i < 20; i++ {
		labels[fmt.Sprintf("l%02d", i)] = strings.Repeat("v", 1000)
	}
	return labels
}

func oversizedRepeat(issue string) map[string]any {
	event := repeatLink(issue, "")
	event["labels"] = oversizedLabels()
	event["runbook_url"] = "https://yt.example/" + strings.Repeat("r", 2048)
	return event
}

// assertElidedSnapshot checks one stored payload against the TEV-1 rules for
// the source labels it was built from.
func assertElidedSnapshot(t *testing.T, where string, payload map[string]any, source map[string]any) {
	t.Helper()
	encoded := mustJSON(t, payload)
	if len(encoded) > MaxEventBytes {
		t.Fatalf("%s: payload is %d bytes, over 16 KiB", where, len(encoded))
	}
	for member := range payload {
		if !snapshotMembers[member] {
			t.Fatalf("%s: payload carries non-snapshot member %q: %s", where, member, encoded)
		}
	}
	if payload["labels_truncated"] != true {
		t.Fatalf("%s: labels_truncated = %v, want true", where, payload["labels_truncated"])
	}
	kept := payload["labels"].(map[string]any)
	for key, value := range kept {
		if source[key] != value {
			t.Fatalf("%s: kept label %q changed", where, key)
		}
		if len(value.(string)) > 1024 {
			t.Fatalf("%s: kept label %q is over 1 KiB", where, key)
		}
	}
	var dropped []string
	for key, value := range source {
		if _, exists := kept[key]; !exists && len(value.(string)) <= 1024 {
			dropped = append(dropped, key)
		}
	}
	sort.Strings(dropped)
	if len(dropped) == 0 {
		t.Fatalf("%s: no small label was dropped although the snapshot cannot fit", where)
	}
	for key := range kept {
		if key >= dropped[0] {
			t.Fatalf("%s: kept %q is not below every dropped key %v", where, key, dropped)
		}
	}
	extra := len(mustJSON(t, dropped[0])) + len(mustJSON(t, source[dropped[0]])) + 2
	if len(encoded)+extra <= MaxEventBytes {
		t.Fatalf("%s: label %q was dropped although it fits (%d + %d bytes)", where, dropped[0], len(encoded), extra)
	}
}

// assertBoundedRecord checks every alert payload the record holds (TKM-14).
func assertBoundedRecord(t *testing.T, r *rig) {
	t.Helper()
	data := r.record(ticketRecordKey).Data
	raw := string(mustJSON(t, data))
	for _, forbidden := range []string{strings.Repeat("x", 1025), strings.Repeat("d", 1025), strings.Repeat("r", 2048), "externalURL", `"opened"`} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("record holds more than the alert snapshot (%.40q): %d bytes", forbidden, len(raw))
		}
	}
	var payloads []map[string]any
	for _, member := range []string{"current", "pending_repeat"} {
		if holder, ok := data[member].(map[string]any); ok {
			payloads = append(payloads, holder["payload"].(map[string]any))
		}
	}
	for _, holder := range data["comments"].(map[string]any) {
		payloads = append(payloads, holder.(map[string]any)["payload"].(map[string]any))
	}
	for _, payload := range payloads {
		if len(mustJSON(t, payload)) > MaxEventBytes {
			t.Fatalf("stored payload exceeds 16 KiB: %d", len(mustJSON(t, payload)))
		}
	}
}

func repeatPayload(t *testing.T, r *rig, member string) map[string]any {
	t.Helper()
	holder, ok := r.requireRunning(ticketRecordKey).Data[member].(map[string]any)
	if !ok {
		t.Fatalf("record has no %s", member)
	}
	return holder["payload"].(map[string]any)
}

func commentPayload(t *testing.T, r *rig, slot string) map[string]any {
	t.Helper()
	comments := r.requireRunning(ticketRecordKey).Data["comments"].(map[string]any)
	holder, ok := comments[slot].(map[string]any)
	if !ok {
		t.Fatalf("record has no comment %s: %+v", slot, comments)
	}
	return holder["payload"].(map[string]any)
}

// assertTruncatedRepeat checks the TEV-5 event built from a bounded payload.
func assertTruncatedRepeat(t *testing.T, r *rig, msgID string) map[string]any {
	t.Helper()
	for _, pub := range r.publications("aegis.ticket.repeat") {
		if pub.MsgID != msgID {
			continue
		}
		if len(pub.Data) > MaxEventBytes {
			t.Fatalf("%s exceeds 16 KiB: %d", msgID, len(pub.Data))
		}
		var event map[string]any
		if err := json.Unmarshal(pub.Data, &event); err != nil {
			t.Fatal(err)
		}
		if event["labels_truncated"] != true {
			t.Fatalf("%s lost labels_truncated: %+v", msgID, event["labels_truncated"])
		}
		labels := event["labels"].(map[string]any)
		for _, absent := range []string{"big", "description"} {
			if _, exists := labels[absent]; exists {
				t.Fatalf("%s carries label %q over 1 KiB", msgID, absent)
			}
		}
		if runbook, _ := event["runbook_url"].(string); len(runbook) > 2048 {
			t.Fatalf("%s carries a runbook_url over 2 KiB", msgID)
		}
		return event
	}
	t.Fatalf("no aegis.ticket.repeat %s: %+v", msgID, r.publications("aegis.ticket.repeat"))
	return nil
}

func TestTKM_14_RepeatPayloadsAreBounded(t *testing.T) {
	t.Run("Existing-ticket start stores a bounded current payload", func(t *testing.T) {
		r := newTicketRig(t)
		r.mustDeliver("aegis.link", oversizedRepeat("OPS-12"), "linking:812")
		assertElidedSnapshot(t, "current", repeatPayload(t, r, "current"), oversizedLabels())
		assertBoundedRecord(t, r)
		unresolved(r, r.command("youtrack", "get_issue"))
		assertElidedSnapshot(t, "comment.0", commentPayload(t, r, "comment.0"), oversizedLabels())
		assertBoundedRecord(t, r)
		r.result(r.command("proc", "aggregate"), "ok", map[string]any{"outcome": "delivered"}, nil)
		assertTruncatedRepeat(t, r, "ticket-repeat:OPS-12:812")
		assertBoundedRecord(t, r)
	})
	t.Run("Open repeat stores a bounded current and comment payload", func(t *testing.T) {
		r := newTicketRig(t)
		unresolved(r, openExisting(t, r, "OPS-12"))
		r.mustDeliver("aegis.link", oversizedRepeat("OPS-12"), "linking:813")
		assertElidedSnapshot(t, "current", repeatPayload(t, r, "current"), oversizedLabels())
		assertBoundedRecord(t, r)
		unresolved(r, r.command("youtrack", "get_issue"))
		assertElidedSnapshot(t, "comment.1", commentPayload(t, r, "comment.1"), oversizedLabels())
		items := r.commands("proc", "aggregate")
		if len(items) != 2 || items[1].Args["item_key"] != "repeat:OPS-12:813" {
			t.Fatalf("aggregate items = %+v", items)
		}
		r.result(items[1], "ok", map[string]any{"outcome": "delivered"}, nil)
		assertTruncatedRepeat(t, r, "ticket-repeat:OPS-12:813")
		r.result(items[0], "ok", map[string]any{"outcome": "delivered"}, nil)
		var first map[string]any
		for _, pub := range r.publications("aegis.ticket.repeat") {
			if pub.MsgID == "ticket-repeat:OPS-12:812" {
				if err := json.Unmarshal(pub.Data, &first); err != nil {
					t.Fatal(err)
				}
			}
		}
		if first == nil || first["labels_truncated"] != false {
			t.Fatalf("a small repeat in the same record reports truncation: %+v", first)
		}
		assertBoundedRecord(t, r)
	})
	t.Run("Repeat held during a poll stores a bounded pending_repeat", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "OPS-12")
		r.mustDeliver("aegis.link", oversizedRepeat("OPS-12"), "linking:813")
		assertElidedSnapshot(t, "pending_repeat", repeatPayload(t, r, "pending_repeat"), oversizedLabels())
		assertBoundedRecord(t, r)
		unresolved(r, poll)
		assertElidedSnapshot(t, "current", repeatPayload(t, r, "current"), oversizedLabels())
		assertBoundedRecord(t, r)
		polls := r.commands("youtrack", "get_issue")
		unresolved(r, polls[len(polls)-1])
		items := r.commands("proc", "aggregate")
		if len(items) != 2 || items[1].Args["item_key"] != "repeat:OPS-12:813" {
			t.Fatalf("aggregate items = %+v", items)
		}
		assertElidedSnapshot(t, "comment.1", commentPayload(t, r, "comment.1"), oversizedLabels())
		r.result(items[1], "ok", map[string]any{"outcome": "delivered"}, nil)
		assertTruncatedRepeat(t, r, "ticket-repeat:OPS-12:813")
		assertBoundedRecord(t, r)
	})
	t.Run("Repeat before attach stores a bounded pending_repeat", func(t *testing.T) {
		r := newTicketRig(t)
		createAndAttach(t, r, "OPS-12", false)
		r.mustDeliver("aegis.link", oversizedRepeat(""), "linking:50")
		assertElidedSnapshot(t, "pending_repeat", repeatPayload(t, r, "pending_repeat"), oversizedLabels())
		assertBoundedRecord(t, r)
		attachAnswer(r, "OPS-12")
		assertElidedSnapshot(t, "current", repeatPayload(t, r, "current"), oversizedLabels())
		unresolved(r, r.command("youtrack", "get_issue"))
		r.result(r.command("proc", "aggregate"), "ok", map[string]any{"outcome": "delivered"}, nil)
		assertTruncatedRepeat(t, r, "ticket-repeat:OPS-12:50")
		assertBoundedRecord(t, r)
	})
	t.Run("Repeat after a failure stores a bounded current payload", func(t *testing.T) {
		r := newTicketRig(t)
		r.result(startTicket(t, r), "failed", nil, &effectrt.Error{Class: "precondition", Code: "unknown_project"})
		r.mustDeliver("aegis.link", oversizedRepeat("OPS-12"), "linking:60")
		record := r.requireRunning(ticketRecordKey)
		if record.State != "open" {
			t.Fatalf("state = %s, want open", record.State)
		}
		assertElidedSnapshot(t, "current", repeatPayload(t, r, "current"), oversizedLabels())
		assertBoundedRecord(t, r)
	})
	t.Run("Relinking repeat stores a bounded current payload", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "OPS-12")
		r.mustDeliver("aegis.link", oversizedRepeat("OPS-40"), "linking:813")
		if got := r.requireRunning(ticketRecordKey).Data["ticket"]; got != "OPS-40" {
			t.Fatalf("relink ticket = %v", got)
		}
		assertElidedSnapshot(t, "current", repeatPayload(t, r, "current"), oversizedLabels())
		assertBoundedRecord(t, r)
	})
	t.Run("Repeat beyond the comment parts is held bounded", func(t *testing.T) {
		r := newTicketRig(t)
		unresolved(r, openExisting(t, r, "OPS-12"))
		for seq := 813; seq <= 815; seq++ {
			r.mustDeliver("aegis.link", oversizedRepeat("OPS-12"), fmt.Sprintf("linking:%d", seq))
			unresolved(r, r.command("youtrack", "get_issue"))
		}
		if got := len(r.commands("proc", "aggregate")); got != 4 {
			t.Fatalf("aggregate items = %d, want 4", got)
		}
		r.mustDeliver("aegis.link", oversizedRepeat("OPS-12"), "linking:816")
		unresolved(r, r.command("youtrack", "get_issue"))
		pollTransition, pollOutcome := requireLastPollOutcome(t, r)
		if pollTransition["state"] != "open" || pollTransition["reason"] != "comment_parts_full" ||
			pollOutcome["msg"] != "state polled" || pollOutcome["state"] != "open" || pollOutcome["reason"] != "comment_parts_full" {
			t.Fatalf("full-comment-parts poll transition/outcome = %+v / %+v, want open state polled/comment_parts_full", pollTransition, pollOutcome)
		}
		if len(r.commands("proc", "aggregate")) != 4 || len(r.publications("aegis.in.youtrack.state")) != 0 {
			t.Fatal("a fifth item or synthetic resolution was armed beyond max_comment_parts")
		}
		record := r.requireRunning(ticketRecordKey)
		held := record.Data["pending_repeat"].(map[string]any)
		if held["seq"] != "816" || held["ticket"] != "OPS-12" || held["periodic"] != false || dataInt(held["count"]) != 1 {
			t.Fatalf("held repeat = %+v, want seq 816 for OPS-12, non-periodic, count 1", held)
		}
		statePoll := record.Timers["state_poll"]
		if statePoll == nil || statePoll.Status != "pending" || !statePoll.Due.Equal(r.now.Add(time.Hour)) {
			t.Fatalf("comment_parts_full state_poll = %+v, want pending at %s", statePoll, r.now.Add(time.Hour))
		}
		assertElidedSnapshot(t, "pending_repeat", held["payload"].(map[string]any), oversizedLabels())
		for _, slot := range []string{"comment.1", "comment.2", "comment.3"} {
			assertElidedSnapshot(t, slot, commentPayload(t, r, slot), oversizedLabels())
		}
		raw := mustJSON(t, r.record(ticketRecordKey).Data)
		if len(raw) > 6*MaxEventBytes {
			t.Fatalf("record with five stored payloads is %d bytes", len(raw))
		}
		assertBoundedRecord(t, r)
	})
	t.Run("Small repeat payload is kept whole", func(t *testing.T) {
		r := newTicketRig(t)
		unresolved(r, openExisting(t, r, "OPS-12"))
		r.mustDeliver("aegis.link", repeatLink("OPS-12", ""), "linking:813")
		source := linkEvent(testHash)
		want := map[string]any{
			"record": source["record"], "alert": int64(0), "alertname": source["alertname"],
			"status": source["status"], "labels": source["labels"], "labels_truncated": false,
			"starts_at": source["starts_at"], "runbook_url": source["runbook_url"],
		}
		if got := repeatPayload(t, r, "current"); !sameSnapshot(got, want) {
			t.Fatalf("small repeat payload = %+v, want %+v", got, want)
		}
		if got := commentPayload(t, r, "comment.0"); !sameSnapshot(got, want) {
			t.Fatalf("small comment payload = %+v, want %+v", got, want)
		}
	})
	t.Run("Repeat over 1 KiB value alone reports truncation", func(t *testing.T) {
		r := newTicketRig(t)
		event := repeatLink("OPS-12", "")
		event["labels"] = map[string]any{"alertname": "CbRtOrderExecLatency", "description": strings.Repeat("d", descriptionLen)}
		r.mustDeliver("aegis.link", event, "linking:812")
		payload := repeatPayload(t, r, "current")
		labels := payload["labels"].(map[string]any)
		if _, exists := labels["description"]; exists || payload["labels_truncated"] != true || labels["alertname"] != "CbRtOrderExecLatency" {
			t.Fatalf("3 KiB description was not omitted with labels_truncated: %+v", payload)
		}
		unresolved(r, r.command("youtrack", "get_issue"))
		r.result(r.command("proc", "aggregate"), "ok", map[string]any{"outcome": "delivered"}, nil)
		tev5 := assertTruncatedRepeat(t, r, "ticket-repeat:OPS-12:812")
		if tev5["labels"].(map[string]any)["alertname"] != "CbRtOrderExecLatency" {
			t.Fatalf("TEV-5 lost a small label: %+v", tev5["labels"])
		}
		assertBoundedRecord(t, r)
	})
	t.Run("Snoozed repeat built from a bounded payload reports truncation", func(t *testing.T) {
		r := newTicketRig(t)
		r.mustDeliver("aegis.link", oversizedRepeat("OPS-12"), "linking:812")
		r.mustDeliver("aegis.ticket.snooze", map[string]any{"ticket": "OPS-12", "link": "link." + testHash, "episode": "4868", "until": time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC).UnixMilli(), "by": "ivanov"}, "snooze:bounded")
		unresolved(r, r.command("youtrack", "get_issue"))
		event := assertTruncatedRepeat(t, r, "ticket-repeat:OPS-12:812")
		if event["snoozed"] != true || !noCommand(r, "proc", "aggregate") {
			t.Fatalf("snoozed bounded repeat = %+v", event)
		}
		assertBoundedRecord(t, r)
	})
	t.Run("Repeat that cannot fit keeps no alert fields and posts no comment", func(t *testing.T) {
		r := newTicketRig(t)
		unresolved(r, openExisting(t, r, "OPS-12"))
		event := repeatLink("OPS-12", "")
		event["alertname"] = strings.Repeat("n", MaxEventBytes)
		r.mustDeliver("aegis.link", event, "linking:813")
		want := map[string]any{"record": "R", "alert": int64(0), "oversized": true}
		if got := repeatPayload(t, r, "current"); !sameSnapshot(got, want) {
			t.Fatalf("unfittable repeat payload = %+v", got)
		}
		if strings.Contains(string(mustJSON(t, r.record(ticketRecordKey).Data)), strings.Repeat("n", 1025)) {
			t.Fatal("unfittable alertname was persisted")
		}
		unresolved(r, r.command("youtrack", "get_issue"))
		if len(r.commands("proc", "aggregate")) != 1 || !r.outcome("ticket failed") || !strings.Contains(r.logs.String(), "bad_comment_payload") {
			t.Fatalf("unfittable repeat was commented: %s", r.logs.String())
		}
		if r.requireRunning(ticketRecordKey).Data["current"] != nil {
			t.Fatal("unfittable repeat stayed current after its poll")
		}
	})
	t.Run("Invalid repeat keeps no alert fields", func(t *testing.T) {
		r := newTicketRig(t)
		unresolved(r, openExisting(t, r, "OPS-12"))
		event := repeatLink("OPS-12", "")
		event["labels"] = map[string]any{"count": 3, "big": strings.Repeat("x", oversizedValueLen)}
		r.mustDeliver("aegis.link", event, "linking:813")
		want := map[string]any{"record": "R", "alert": int64(0), "invalid": true}
		if got := repeatPayload(t, r, "current"); !sameSnapshot(got, want) {
			t.Fatalf("invalid repeat payload = %+v", got)
		}
		assertBoundedRecord(t, r)
		unresolved(r, r.command("youtrack", "get_issue"))
		if len(r.commands("proc", "aggregate")) != 1 || !strings.Contains(r.logs.String(), "bad_comment_payload") {
			t.Fatalf("invalid repeat was commented: %s", r.logs.String())
		}
	})
	t.Run("Periodic poll payload keeps the base truncation flag", func(t *testing.T) {
		r := newTicketRig(t)
		event := linkEvent(testHash)
		event["labels"] = oversizedLabels()
		r.mustDeliver("aegis.link", event, "linking:4868")
		r.result(r.command("youtrack", "create_issue"), "ok", map[string]any{"issue": "OPS-12", "reused": false}, nil)
		attachAnswer(r, "OPS-12")
		r.fireTimer("state_poll")
		record := r.requireRunning(ticketRecordKey)
		current := record.Data["current"].(map[string]any)
		payload := current["payload"].(map[string]any)
		base := record.Data["base"].(map[string]any)
		if current["periodic"] != true || payload["labels_truncated"] != true || !reflect.DeepEqual(payload["labels"], base["labels"]) {
			t.Fatalf("periodic payload = %+v", payload)
		}
		assertBoundedRecord(t, r)
	})
}

// sameSnapshot compares stored payloads; the record decoder may return the
// integer alert index as a float64 or json.Number.
func sameSnapshot(got, want map[string]any) bool {
	normalized := map[string]any{}
	for key, value := range got {
		normalized[key] = value
	}
	if alert, ok := normalized["alert"]; ok {
		normalized["alert"] = dataInt(alert)
	}
	return reflect.DeepEqual(normalized, want)
}
