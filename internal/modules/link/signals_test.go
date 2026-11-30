package link

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

func closeLink(t *testing.T, rig *linkRig, engine *effectrt.Engine, id, hash, from, ticket, episode, op, replyKey string) error {
	t.Helper()
	payload := map[string]any{"signal": "close", "from": from, "ticket": ticket}
	if episode != "" {
		payload["episode"] = episode
	}
	if op != "" {
		payload["op"] = op
	}
	if replyKey != "" {
		payload["reply_key"] = replyKey
	}
	return rig.signal(t, engine, id, hash, payload)
}

func relinkLink(t *testing.T, rig *linkRig, engine *effectrt.Engine, id, hash, ticket, to, episode, op, replyKey string) error {
	t.Helper()
	payload := map[string]any{
		"signal": "relink", "from": "command", "ticket": ticket, "to": to, "episode": episode,
		"by": "ivanov", "reply_key": replyKey,
	}
	if op != "" {
		payload["op"] = op
	}
	return rig.signal(t, engine, id, hash, payload)
}

func TestLNM7_AttachSignal(t *testing.T) {
	t.Run("duplicate attach", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 1)
		if err := rig.attach(t, rig.engine(t), hash, "SRE-13", "42", alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-12" {
			t.Fatalf("other ticket replaced the attachment: %+v", record)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.ticket", 1)
		if answers[0].data["signal"] != "rejected" || answers[0].data["reason"] != "other_ticket" || answers[0].data["ticket"] != "SRE-12" {
			t.Fatalf("wrong duplicate answer: %+v", answers[0])
		}
		requireSubjects(t, rig.publisher, "aegis.ticket", 0)
		requireNoKey(t, rig.data, "ticket.SRE-13")
	})

	t.Run("successful attach emits created event and index", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		hash := aegisRouteHash
		rig.open(t, engine, "AegisRoute", 42)
		if err := rig.attach(t, engine, hash, "SRE-12", "42", alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-12" {
			t.Fatalf("attach did not mirror ticket: %+v", record)
		}
		index := rig.data.getJSON(t, "ticket.SRE-12")
		if index["link"] != "link."+hash || len(index["links"].([]any)) != 1 || index["links"].([]any)[0] != "link."+hash {
			t.Fatalf("wrong ticket index: %+v", index)
		}
		created := requireSubjects(t, rig.publisher, "aegis.ticket", 1)
		if created[0].msgID != "ticket-created:SRE-12" {
			t.Fatalf("created id = %q", created[0].msgID)
		}
		for _, field := range []string{"schema_version", "ticket", "link", "episode", "record", "alert", "alertname", "labels", "labels_truncated", "starts_at", "runbook_url", "created_at"} {
			if _, present := created[0].data[field]; !present {
				t.Errorf("created event lacks %s: %+v", field, created[0].data)
			}
		}
		if len(created[0].data) != 12 || created[0].data["labels_truncated"] != false {
			t.Fatalf("created event shape = %+v", created[0].data)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.ticket", 1)
		if answers[0].data["signal"] != "attached" {
			t.Fatalf("attach answer = %+v", answers[0])
		}
	})

	t.Run("snapshot already truncated by ticket keeps labels_truncated (TEV-1)", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		hash := aegisRouteHash
		rig.open(t, engine, "AegisRoute", 42)
		snapshot := alertEvent("AegisRoute", "firing", 0)
		snapshot["labels_truncated"] = true
		if err := rig.attach(t, engine, hash, "SRE-12", "42", snapshot); err != nil {
			t.Fatal(err)
		}
		created := requireSubjects(t, rig.publisher, "aegis.ticket", 1)
		if created[0].data["labels_truncated"] != true || len(created[0].data) != 12 {
			t.Fatalf("created event = %+v", created[0].data)
		}
		if _, present := created[0].data["labels"].(map[string]any)["labels_truncated"]; present {
			t.Fatal("snapshot flag leaked into the label map")
		}
	})

	t.Run("same ticket attach is idempotent", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 1)
		if err := rig.signal(t, rig.engine(t), "same-attach", hash, map[string]any{
			"signal": "attach", "from": "ticket", "ticket": "SRE-12", "episode": "42", "alert": alertEvent("AegisRoute", "firing", 0),
		}); err != nil {
			t.Fatal(err)
		}
		requireSubjects(t, rig.publisher, "aegis.sig.ticket", 1)
		requireSubjects(t, rig.publisher, "aegis.ticket", 0)
		requireNoKey(t, rig.data, "ticket.SRE-12")
	})

	t.Run("other episode and closed are stale", func(t *testing.T) {
		for _, state := range []string{"open", "closed"} {
			t.Run(state, func(t *testing.T) {
				rig := newLinkRig(t)
				hash := aegisRouteHash
				rig.seedLink(t, hash, state, "42", "SRE-12", 42, 1)
				episode := "42"
				if state == "open" {
					episode = "41"
				}
				if err := rig.attach(t, rig.engine(t), hash, "SRE-12", episode, alertEvent("AegisRoute", "firing", 0)); err != nil {
					t.Fatal(err)
				}
				answers := requireSubjects(t, rig.publisher, "aegis.sig.ticket", 1)
				if answers[0].data["reason"] != "stale" {
					t.Fatalf("answer = %+v", answers[0])
				}
			})
		}
	})

	t.Run("created event bounds labels in descending key order", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.open(t, rig.engine(t), "AegisRoute", 42)
		snapshot := alertEvent("AegisRoute", "firing", 0)
		labels := map[string]any{"alertname": "AegisRoute"}
		for i := 0; i < 24; i++ {
			labels[fmt.Sprintf("k%02d", i)] = strings.Repeat(string(rune('a'+i%20)), 1000)
		}
		labels["zz_oversized"] = strings.Repeat("x", 3072)
		snapshot["labels"] = labels
		if err := rig.attach(t, rig.engine(t), hash, "SRE-12", "42", snapshot); err != nil {
			t.Fatal(err)
		}
		created := requireSubjects(t, rig.publisher, "aegis.ticket", 1)
		if len(created[0].raw) > 16384 {
			t.Fatalf("created event is %d bytes", len(created[0].raw))
		}
		gotLabels := created[0].data["labels"].(map[string]any)
		if _, present := gotLabels["zz_oversized"]; present {
			t.Fatal("oversized label survived")
		}
		if created[0].data["labels_truncated"] != true {
			t.Fatalf("truncation was not marked: %+v", created[0].data)
		}
		for i := 0; i < 24; i++ {
			_, present := gotLabels[fmt.Sprintf("k%02d", i)]
			for j := i + 1; j < 24; j++ {
				_, higherPresent := gotLabels[fmt.Sprintf("k%02d", j)]
				if !present && higherPresent {
					t.Fatalf("labels were not removed in descending order: %+v", gotLabels)
				}
			}
		}
	})
}

func TestLNM8_CloseSignal(t *testing.T) {
	t.Run("stale close", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "900", "SRE-40", 900, 1)
		if err := closeLink(t, rig, rig.engine(t), "stale-close", hash, "closure", "SRE-12", "42", "", ""); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "900")
		if record["ticket"] != "SRE-40" {
			t.Fatalf("stale close mutated link: %+v", record)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.closure", 1)
		if answers[0].data["outcome"] != "rejected" || answers[0].data["reason"] != "stale" {
			t.Fatalf("close answer = %+v", answers[0])
		}
		requireSubjects(t, rig.publisher, "aegis.ticket.closed", 0)
	})

	t.Run("close keeps ticket and episode", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "900", "SRE-40", 900, 1)
		if err := closeLink(t, rig, rig.engine(t), "close-900", hash, "closure", "SRE-40", "900", "", ""); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "closed", "900")
		if record["ticket"] != "SRE-40" || record["status"] != "running" {
			t.Fatalf("closed became terminal or lost ticket: %+v", record)
		}
		closed := requireSubjects(t, rig.publisher, "aegis.ticket.closed", 1)
		if closed[0].msgID != "ticket-closed:SRE-40:900" || len(closed[0].data) != 5 {
			t.Fatalf("closed event = %+v", closed[0])
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.closure", 1)
		if answers[0].data["outcome"] != "closed" || answers[0].data["key"] != "SRE-40" {
			t.Fatalf("close answer = %+v", answers[0])
		}
	})

	t.Run("closed repeat is rejected closed", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "closed", "900", "SRE-40", 900, 1)
		if err := closeLink(t, rig, rig.engine(t), "close-repeat", hash, "closure", "SRE-40", "900", "", ""); err != nil {
			t.Fatal(err)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.closure", 1)
		if answers[0].data["reason"] != "closed" {
			t.Fatalf("answer = %+v", answers[0])
		}
		requireSubjects(t, rig.publisher, "aegis.ticket.closed", 0)
	})

	t.Run("group stale close answers with operation", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "900", "SRE-40", 900, 1)
		if err := closeLink(t, rig, rig.engine(t), "group-stale-close", hash, "command", "SRE-12", "42", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "900")
		if record["ticket"] != "SRE-40" {
			t.Fatalf("group stale close mutated link: %+v", record)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.command", 1)
		answer := answers[0]
		if answer.data["outcome"] != "rejected" || answer.data["reason"] != "stale" ||
			answer.data["op"] != "o1" || answer.data["key"] != hash || answer.data["reply_key"] != "yt:8-123" {
			t.Fatalf("group stale close answer = %+v", answer)
		}
		wantID := "sig:" + effectrt.ProcessID("link", hash) + ":group-stale-close:0"
		if answer.msgID != wantID {
			t.Fatalf("group stale close message id = %q, want %q", answer.msgID, wantID)
		}
		requireSubjects(t, rig.publisher, "aegis.ticket.closed", 0)
	})

	t.Run("group closed close answers with operation", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "closed", "900", "SRE-40", 900, 1)
		if err := closeLink(t, rig, rig.engine(t), "group-closed-close", hash, "command", "SRE-40", "900", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "closed", "900")
		if _, present := record["data"].(map[string]any)["group_op"]; present {
			t.Fatalf("rejected close created group state: %+v", record)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.command", 1)
		if answers[0].data["outcome"] != "rejected" || answers[0].data["reason"] != "closed" ||
			answers[0].data["op"] != "o1" || answers[0].data["key"] != hash {
			t.Fatalf("group closed close answer = %+v", answers[0])
		}
		requireSubjects(t, rig.publisher, "aegis.ticket.closed", 0)
	})
}

func TestLNM9_SignalsOnlyFromDeclaredSenders(t *testing.T) {
	t.Run("command tries to close directly", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 1)
		if err := closeLink(t, rig, rig.engine(t), "direct-command", hash, "command", "SRE-12", "42", "", "yt:8-1"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-12" {
			t.Fatalf("direct command close changed ticket: %+v", record)
		}
		requireSubjects(t, rig.publisher, "aegis.sig.command", 0)
		requireLogContains(t, rig.logs, "reason=bad_sender")
	})

	t.Run("sender matrix", func(t *testing.T) {
		tests := []struct {
			name    string
			payload map[string]any
		}{
			{"attach from closure", map[string]any{"signal": "attach", "from": "closure", "ticket": "SRE-12", "episode": "42", "alert": alertEvent("AegisRoute", "firing", 0)}},
			{"relink from closure", map[string]any{"signal": "relink", "from": "closure", "ticket": "SRE-12", "to": "SRE-40", "episode": "42"}},
			{"close from ticket", map[string]any{"signal": "close", "from": "ticket", "ticket": "SRE-12", "episode": "42"}},
			{"command close with step_op but no op", map[string]any{"signal": "close", "from": "command", "ticket": "SRE-12", "episode": "42", "step_op": "o1"}},
			{"commit from ticket", map[string]any{"signal": "commit", "from": "ticket", "op": "o1"}},
			{"undo from reconcile", map[string]any{"signal": "undo", "from": "reconcile", "op": "o1"}},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				rig := newLinkRig(t)
				hash := aegisRouteHash
				rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 1)
				if err := rig.signal(t, rig.engine(t), "bad-sender", hash, test.payload); err != nil {
					t.Fatal(err)
				}
				requireRecordState(t, rig.data, "link."+hash, "open", "42")
				if len(rig.publisher.all()) != 0 {
					t.Fatalf("bad sender produced an answer or event: %+v", rig.publisher.all())
				}
				requireLogContains(t, rig.logs, "reason=bad_sender")
			})
		}
	})
}

func TestLNM14_RelinkSignal(t *testing.T) {
	t.Run("relink to an unbound ticket", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 50, 3)
		if err := relinkLink(t, rig, rig.engine(t), "relink-1", hash, "SRE-12", "SRE-40", "42", "", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-40" || record["data"].(map[string]any)["members"] != float64(3) {
			t.Fatalf("relink changed the wrong fields: %+v", record)
		}
		index := rig.data.getJSON(t, "ticket.SRE-40")
		if index["links"].([]any)[0] != "link."+hash {
			t.Fatalf("target index = %+v", index)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.command", 1)
		if answers[0].data["outcome"] != "relinked" || answers[0].data["key"] != "yt:8-123" || !strings.HasPrefix(answers[0].msgID, "sig:") {
			t.Fatalf("relink answer = %+v", answers[0])
		}
	})

	t.Run("relink to a ticket already bound to another link", func(t *testing.T) {
		rig := newLinkRig(t)
		h, k := "H", "K"
		rig.seedLink(t, h, "open", "42", "SRE-12", 42, 1)
		rig.seedLink(t, k, "open", "43", "SRE-40", 43, 1)
		index := []byte(`{"link":"link.K","links":["link.K"]}`)
		if _, err := rig.data.Create(context.Background(), "ticket.SRE-40", index); err != nil {
			t.Fatal(err)
		}
		if err := relinkLink(t, rig, rig.engine(t), "relink-shared", h, "SRE-12", "SRE-40", "42", "", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		requireRecordState(t, rig.data, "link."+h, "open", "42")
		requireRecordState(t, rig.data, "link."+k, "open", "43")
		got := rig.data.getJSON(t, "ticket.SRE-40")
		if len(got["links"].([]any)) != 2 || got["links"].([]any)[0] != "link.K" || got["links"].([]any)[1] != "link.H" {
			t.Fatalf("shared index = %+v", got)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.command", 1)
		if answers[0].data["outcome"] != "relinked" {
			t.Fatalf("shared-target answer = %+v", answers[0])
		}
		for _, hash := range []string{h, k} {
			episode := "42"
			if hash == k {
				episode = "43"
			}
			if err := closeLink(t, rig, rig.engine(t), "close-shared-"+hash, hash, "closure", "SRE-40", episode, "", ""); err != nil {
				t.Fatal(err)
			}
			requireRecordState(t, rig.data, "link."+hash, "closed", episode)
		}
	})

	t.Run("old ticket resolved after relink", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 1)
		engine := rig.engine(t)
		if err := relinkLink(t, rig, engine, "relink-old", hash, "SRE-12", "SRE-40", "42", "", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		if err := closeLink(t, rig, engine, "close-old", hash, "closure", "SRE-12", "42", "", ""); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-40" {
			t.Fatalf("old ticket close changed link: %+v", record)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.closure", 1)
		if answers[0].data["reason"] != "stale" {
			t.Fatalf("answer = %+v", answers[0])
		}
	})

	t.Run("same target and stale relink write nothing", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 1)
		if err := relinkLink(t, rig, rig.engine(t), "relink-same", hash, "SRE-12", "SRE-12", "42", "", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		requireNoKey(t, rig.data, "ticket.SRE-12")
		if err := relinkLink(t, rig, rig.engine(t), "relink-stale", hash, "SRE-11", "SRE-40", "42", "", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		requireNoKey(t, rig.data, "ticket.SRE-40")
		answers := requireSubjects(t, rig.publisher, "aegis.sig.command", 2)
		if answers[1].data["reason"] != "stale" {
			t.Fatalf("stale answer = %+v", answers[1])
		}
	})

	t.Run("group stale relink answers with operation", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 3)
		if err := relinkLink(t, rig, rig.engine(t), "group-stale-relink", hash, "SRE-11", "SRE-40", "42", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-12" || record["data"].(map[string]any)["members"] != float64(3) {
			t.Fatalf("group stale relink mutated link: %+v", record)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.command", 1)
		answer := answers[0]
		if answer.data["outcome"] != "rejected" || answer.data["reason"] != "stale" ||
			answer.data["op"] != "o1" || answer.data["key"] != hash || answer.data["reply_key"] != "yt:8-123" {
			t.Fatalf("group stale relink answer = %+v", answer)
		}
		requireNoKey(t, rig.data, "ticket.SRE-40")
	})

	t.Run("group same target answers with operation without writes", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 3)
		if err := relinkLink(t, rig, rig.engine(t), "group-same-relink", hash, "SRE-12", "SRE-12", "42", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-12" {
			t.Fatalf("same-target relink changed ticket: %+v", record)
		}
		if _, present := record["data"].(map[string]any)["group_op"]; present {
			t.Fatalf("same-target no-op created group state: %+v", record)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.command", 1)
		if answers[0].data["outcome"] != "relinked" || answers[0].data["op"] != "o1" ||
			answers[0].data["key"] != hash || answers[0].data["reply_key"] != "yt:8-123" {
			t.Fatalf("group same-target answer = %+v", answers[0])
		}
		requireNoKey(t, rig.data, "ticket.SRE-12")
	})

	t.Run("missing actor is a transition error without side effects", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 3)
		if err := rig.signal(t, rig.engine(t), "relink-missing-by", hash, map[string]any{
			"signal": "relink", "from": "command", "ticket": "SRE-12", "to": "SRE-40",
			"episode": "42", "reply_key": "yt:8-123",
		}); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["status"] != "failed" || record["ticket"] != "SRE-12" || record["data"].(map[string]any)["members"] != float64(3) {
			t.Fatalf("malformed relink changed domain data: %+v", record)
		}
		requireSubjects(t, rig.publisher, "aegis.sig.command", 0)
		requireNoKey(t, rig.data, "ticket.SRE-40")
		requireLogContains(t, rig.logs, "process failed")
		requireNoLabelsOrBodies(t, map[string]any{"log": rig.logs.String()})
	})
}

func TestLNM15_LinkCheckChain(t *testing.T) {
	t.Run("status of an alert's link", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		hash := aegisRouteHash
		peerHash := peerAlertHash
		rig.open(t, engine, "AegisRoute", 42)
		rig.open(t, engine, "PeerAlert", 43)
		for _, item := range []struct {
			hash    string
			episode string
			name    string
		}{{hash, "42", "AegisRoute"}, {peerHash, "43", "PeerAlert"}} {
			if err := rig.attach(t, engine, item.hash, "SRE-12", item.episode, alertEvent(item.name, "firing", 0)); err != nil {
				t.Fatal(err)
			}
		}
		before := len(rig.data.gets)
		record := rig.data.getJSON(t, "link."+aegisRouteHash)
		data := record["data"].(map[string]any)
		if record["state"] != "open" || data["episode"] != "42" || data["ticket"] != "SRE-12" {
			t.Fatalf("wrong status chain: %+v", record)
		}
		if len(rig.data.gets) != before+1 || rig.data.gets[len(rig.data.gets)-1] != "link."+hash {
			t.Fatalf("status consulted another link: %v", rig.data.gets[before:])
		}
		requireRecordState(t, rig.data, "link."+peerHash, "open", "43")
	})
}

func TestLNM16_MembershipCompaction(t *testing.T) {
	seedMembers := func(t *testing.T, rig *linkRig, hash string) {
		t.Helper()
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 300)
		for i := 0; i < 300; i++ {
			key := "member." + hash + ".42.record.R." + strconv.Itoa(i)
			value := []byte(fmt.Sprintf(`{"link":"link.%s","episode":"42","record":"record.R","alert":%d}`, hash, i))
			if _, err := rig.data.Create(context.Background(), key, value); err != nil {
				t.Fatal(err)
			}
		}
	}

	t.Run("compaction after cutover", func(t *testing.T) {
		rig := newLinkRigWithSettings(t, map[string]any{"compact_membership": true})
		hash := aegisRouteHash
		seedMembers(t, rig, hash)
		if err := closeLink(t, rig, rig.engine(t), "compact-close", hash, "closure", "SRE-12", "42", "", ""); err != nil {
			t.Fatal(err)
		}
		compacted := rig.data.getJSON(t, "memberc."+hash+".42")
		if compacted["link"] != "link."+hash || compacted["episode"] != "42" || compacted["members"] != float64(300) ||
			compacted["first_seq"] != float64(42) || compacted["last_seq"] != float64(42) {
			t.Fatalf("compacted value = %+v", compacted)
		}
		if keys := rig.data.keys(t, "memberc."); len(keys) != 1 || keys[0] != "memberc."+hash+".42" {
			t.Fatalf("compacted keys = %v, want only memberc.%s.42", keys, hash)
		}
		if keys := rig.data.keys(t, "member."+hash+".42."); len(keys) != 0 {
			t.Fatalf("%d original membership keys remain", len(keys))
		}
	})

	t.Run("compaction replay keeps first value", func(t *testing.T) {
		rig := newLinkRigWithSettings(t, map[string]any{"compact_membership": true})
		hash := aegisRouteHash
		seedMembers(t, rig, hash)
		failed := false
		rig.publisher.before = func(publication effectrt.Publication) error {
			if publication.Subject == "aegis.sig.closure" && !failed {
				failed = true
				return errors.New("crash after compaction")
			}
			return nil
		}
		engine := rig.engine(t)
		if err := closeLink(t, rig, engine, "compact-replay", hash, "closure", "SRE-12", "42", "", ""); err == nil {
			t.Fatal("injected crash did not surface")
		}
		first := rig.data.getJSON(t, "memberc."+hash+".42")
		if err := closeLink(t, rig, engine, "compact-replay", hash, "closure", "SRE-12", "42", "", ""); err != nil {
			t.Fatal(err)
		}
		second := rig.data.getJSON(t, "memberc."+hash+".42")
		if fmt.Sprint(first) != fmt.Sprint(second) || len(rig.data.keys(t, "member."+hash+".42.")) != 0 {
			t.Fatalf("replay changed compaction: first=%+v second=%+v", first, second)
		}
	})

	t.Run("compaction disabled during rollback window", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		seedMembers(t, rig, hash)
		if err := closeLink(t, rig, rig.engine(t), "compact-disabled", hash, "closure", "SRE-12", "42", "", ""); err != nil {
			t.Fatal(err)
		}
		if keys := rig.data.keys(t, "member."+hash+".42."); len(keys) != 300 {
			t.Fatalf("disabled compaction deleted %d keys", 300-len(keys))
		}
		requireNoKey(t, rig.data, "memberc."+hash+".42")
	})
}
