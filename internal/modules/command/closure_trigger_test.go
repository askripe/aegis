package command

import (
	"reflect"
	"testing"
)

// TestCMD18_ChangedAtIsTheWriteResolutionTime covers CMD-18 with ING-10: the
// synthetic resolution's changed_at is YouTrack's own resolution time read
// with the write's final event, never the publication time, and the envelope
// is the closed ING-3 hook envelope with the ING-3 received_at form.
func TestCMD18_ChangedAtIsTheWriteResolutionTime(t *testing.T) {
	h := newCommandHarness(t)
	h.comment(t, "8-close-time", "SRE-12", "ivanov", "/aegis close", "")
	h.finishIndexAndOneLink(t, "SRE-12", "H", "42")
	h.publisher.pop(t, "aegis.sig.link")
	h.answerGroup(t, "8-close-time", "H", "closed", "")
	resolved := int64(1795430400123)
	_, finalWrite := h.publisher.popCommand(t, "youtrack.set_state")
	h.answer(t, finalWrite, "ok", map[string]any{"changed": true, "resolved": resolved}, nil)
	publication := h.publisher.pop(t, "aegis.in.youtrack.state")
	envelope := decodeCommandPublication(t, publication)
	if publication.MsgID != "cmdclose:yt:8-close-time" {
		t.Fatalf("closure message id = %s", publication.MsgID)
	}
	wantMembers := map[string]bool{
		"v": true, "kind": true, "source": true, "type": true, "dedup_key": true,
		"received_at": true, "ingress": true, "principal": true, "body": true,
	}
	if len(envelope) != len(wantMembers) {
		t.Fatalf("closure envelope members = %v", envelope)
	}
	for member := range wantMembers {
		if _, exists := envelope[member]; !exists {
			t.Fatalf("closure envelope lacks %s: %v", member, envelope)
		}
	}
	if envelope["v"] != float64(1) || envelope["kind"] != "hook" || envelope["source"] != "youtrack" ||
		envelope["type"] != "state" || envelope["principal"] != "aegis" {
		t.Fatalf("closure envelope = %v", envelope)
	}
	body := envelope["body"].(map[string]any)
	// The harness clock is 2026-11-24T01:00:00Z; the resolution time is hours
	// away from it, so equality with resolved rules out any publication-time
	// fallback (F-98).
	if body["changed_at"] != float64(resolved) || body["changed_at"] == float64(h.clock.UnixMilli()) {
		t.Fatalf("closure changed_at = %#v, want %d", body["changed_at"], resolved)
	}
	wantBody := map[string]any{
		"issue": "SRE-12", "ticket": "SRE-12", "resolved": true, "changed_at": float64(1795430400123),
		"state": "Done", "by": "ivanov", "source": "command", "comment_id": "8-close-time",
	}
	if !reflect.DeepEqual(body, wantBody) {
		t.Fatalf("closure body = %#v, want %#v", body, wantBody)
	}
	if envelope["ingress"] != "test-ingress" {
		t.Fatalf("closure ingress = %#v", envelope["ingress"])
	}
	// The real hook's dedup key for SRE-12 resolved at 1795430400123:
	// "yts:" + sha256("SRE-12\ntrue\n1795430400123")[:40 hex], computed once
	// and pasted.
	if envelope["dedup_key"] != "yts:9bdcb46547fb0120d2520626ca970db610bb08ba" {
		t.Fatalf("closure dedup_key = %v", envelope["dedup_key"])
	}
	// received_at is stamped by the runtime in the ingress form (ING-3), not
	// the zero-trimming CEL string form (F-100).
	if envelope["received_at"] != "2026-11-24T01:00:00.000Z" {
		t.Fatalf("closure received_at = %#v", envelope["received_at"])
	}
	_, reply := h.publisher.popCommand(t, "youtrack.comment")
	if reply.Args["text"] != "closed as Done" {
		t.Fatalf("close reply = %+v", reply.Args)
	}
}

// TestCMD18_CommitWithoutResolutionTimeDeclinesTrigger covers the F-98 rule
// when the write output carries no resolution time: no synthetic resolution
// is published (ING-10 forbids a publication-time changed_at), while the
// user-visible reply still runs.
func TestCMD18_CommitWithoutResolutionTimeDeclinesTrigger(t *testing.T) {
	for _, tc := range []struct {
		name, text, step, outcome, reply string
		writeOutput                      map[string]any
	}{
		{"close", "/aegis close", "close", "closed", "closed as Done", map[string]any{"changed": true, "resolved": nil}},
		{"relink", "/aegis relink SRE-40", "relink", "relinked", "relinked to SRE-40", map[string]any{"changed": true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newCommandHarness(t)
			const comment = "8-no-resolution-time"
			h.comment(t, comment, "SRE-12", "ivanov", tc.text, "")
			h.finishIndexAndOneLink(t, "SRE-12", "H", "42")
			step := decodeCommandPublication(t, h.publisher.pop(t, "aegis.sig.link"))
			if step["signal"] != tc.step || h.publisher.count("aegis.in.youtrack.state") != 0 {
				t.Fatalf("unexpected link step or early resolution: %+v", step)
			}
			h.answerGroup(t, comment, "H", tc.outcome, "")
			if tc.name == "relink" {
				_, linkWrite := h.publisher.popCommand(t, "youtrack.link_issues")
				h.answer(t, linkWrite, "ok", map[string]any{"changed": true}, nil)
			}
			_, finalWrite := h.publisher.popCommand(t, "youtrack.set_state")
			h.answer(t, finalWrite, "ok", tc.writeOutput, nil)
			commit := decodeCommandPublication(t, h.publisher.pop(t, "aegis.sig.link"))
			if commit["signal"] != "commit" || commit["op"] != step["op"] {
				t.Fatalf("group commit = %+v, initial step = %+v", commit, step)
			}
			if count := h.publisher.count("aegis.in.youtrack.state"); count != 0 {
				t.Fatalf("committed group without a resolution time published %d synthetic resolutions", count)
			}
			_, reply := h.publisher.popCommand(t, "youtrack.comment")
			if reply.Args["text"] != tc.reply || h.publisher.count("aegis.cmd.youtrack.comment") != 0 {
				t.Fatalf("unexpected reply: %+v", reply.Args)
			}
		})
	}
}
