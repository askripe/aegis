package command

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

func TestCMD16_CloseVerb(t *testing.T) {
	t.Run("close_accepted", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-close", "SRE-12", "ivanov", "/aegis close", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "42")
		stepPublication := h.publisher.pop(t, "aegis.sig.link")
		step := decodeCommandPublication(t, stepPublication)
		if step["signal"] != "close" || step["key"] != "H" || step["ticket"] != "SRE-12" || step["episode"] != "42" || step["from"] != "command" || step["reply_key"] != "yt:8-close" || step["op"] != commandGroupOp(t, h.record(t, "8-close")) {
			t.Fatalf("close step = %+v", step)
		}
		if got := h.publisher.count("aegis.cmd.youtrack.set_state"); got != 0 {
			t.Fatalf("YouTrack write preceded the link step: %d", got)
		}
		group := commandGroupFromRecord(t, h.record(t, "8-close"))
		if group["kind"] != "close" || group["ticket"] != "SRE-12" || len(group["write"].([]any)) != 1 {
			t.Fatalf("close group = %+v", group)
		}
		write := group["write"].([]any)[0].(map[string]any)
		if write["target"] != "youtrack.set_state" || write["args"].(map[string]any)["state"] != "Done" {
			t.Fatalf("close final write = %+v", write)
		}
		h.answerGroup(t, "8-close", "H", "closed", "")
		_, finalWrite := h.publisher.popCommand(t, "youtrack.set_state")
		h.answer(t, finalWrite, "ok", map[string]any{"changed": true, "resolved": int64(1795430400123)}, nil)
		op := commandGroupOp(t, h.record(t, "8-close"))
		commitPublication := h.publisher.pop(t, "aegis.sig.link")
		commit := decodeCommandPublication(t, commitPublication)
		if commitPublication.MsgID != "grp:"+op+":0:commit" || commit["op"] != op {
			t.Fatalf("close commit = %s %+v", commitPublication.MsgID, commit)
		}
		closure := h.publisher.pop(t, "aegis.in.youtrack.state")
		body := decodeCommandPublication(t, closure)["body"].(map[string]any)
		if closure.MsgID != "cmdclose:yt:8-close" || body["state"] != "Done" {
			t.Fatalf("close closure = %s %+v", closure.MsgID, body)
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "closed as Done" {
			t.Fatalf("close reply = %+v", reply.Args)
		}
	})
	t.Run("close_refused_by_workflow", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-close-fail", "SRE-12", "ivanov", "/aegis close", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "42")
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-close-fail", "H", "closed", "")
		_, finalWrite := h.publisher.popCommand(t, "youtrack.set_state")
		h.answer(t, finalWrite, "failed", nil, commandTestError("permanent", "http_4xx"))
		undoPublication := h.publisher.pop(t, "aegis.sig.link")
		op := commandGroupOp(t, h.record(t, "8-close-fail"))
		undo := decodeCommandPublication(t, undoPublication)
		if undoPublication.MsgID != "grp:"+op+":0:undo" || undo["op"] != op {
			t.Fatalf("close undo = %s %+v", undoPublication.MsgID, undo)
		}
		h.answerGroup(t, "8-close-fail", "H", "undone", "")
		if got := h.publisher.count("aegis.in.youtrack.state"); got != 0 {
			t.Fatalf("failed close emitted closure: %d", got)
		}
		if got := h.publisher.count("aegis.ticket.closed"); got != 0 {
			t.Fatalf("failed close emitted closed event: %d", got)
		}
		if got := h.publisher.countMessageIDSuffix(":0:commit"); got != 0 {
			t.Fatalf("failed close emitted %d commits", got)
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if !strings.HasPrefix(reply.Args["text"].(string), "close failed") {
			t.Fatalf("close failure reply = %+v", reply.Args)
		}
	})
	t.Run("close_skipped_names_reason_without_write", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-close-skip", "SRE-12", "ivanov", "/aegis close", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "42")
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-close-skip", "H", "rejected", "closed")
		if got := h.publisher.count("aegis.cmd.youtrack.set_state"); got != 0 {
			t.Fatalf("skipped close wrote state: %d", got)
		}
		if got := h.publisher.countMessageIDSuffix(":0:commit"); got != 0 {
			t.Fatalf("skipped close emitted %d commits", got)
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if !strings.Contains(reply.Args["text"].(string), "closed") {
			t.Fatalf("skipped close reply = %+v", reply.Args)
		}
	})
	t.Run("repeated_failures_halt_command_type", func(t *testing.T) {
		h := newCommandHarness(t)
		for _, id := range []string{"8-halt-1", "8-halt-2", "8-halt-3"} {
			h.comment(t, id, "SRE-12", "ivanov", "/aegis close", "")
			h.finishIndexAndOneLink(t, "SRE-12", "H", "42")
			h.publisher.pop(t, "aegis.sig.link")
			h.answerGroup(t, id, "H", "closed", "")
			_, finalWrite := h.publisher.popCommand(t, "youtrack.set_state")
			h.answer(t, finalWrite, "failed", nil, commandTestError("permanent", "http_4xx"))
			h.publisher.pop(t, "aegis.sig.link")
			h.answerGroup(t, id, "H", "undone", "")
			_, reply := h.publisher.popCommand(t, "youtrack.comment")
			if !strings.HasPrefix(reply.Args["text"].(string), "close failed") {
				t.Fatalf("failure reply for %s = %+v", id, reply.Args)
			}
		}
		if !h.engine.HaltSet().Halted("command") {
			t.Fatal("three consecutive compensated groups did not halt command")
		}
	})
}

func TestCMD17_RelinkVerb(t *testing.T) {
	startTwoLinkRelink := func(t *testing.T, id string) *commandHarness {
		t.Helper()
		h := newCommandHarness(t)
		h.comment(t, id, "SRE-12", "ivanov", "/aegis relink SRE-40", "")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.A", "links": []string{"link.A", "link.B"}})
		_, first := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, first, commandLinkValue("SRE-12", "42"))
		_, second := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, second, commandLinkValue("SRE-12", "43"))
		return h
	}
	t.Run("relink_accepted", func(t *testing.T) {
		h := newCommandHarness(t)
		h.seedTicket(t, "SRE-40", "link.X")
		h.comment(t, "8-relink", "SRE-12", "ivanov", "/aegis relink SRE-40", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "42")
		step := decodeCommandPublication(t, h.publisher.pop(t, "aegis.sig.link"))
		if step["signal"] != "relink" || step["key"] != "H" || step["ticket"] != "SRE-12" || step["to"] != "SRE-40" || step["episode"] != "42" || step["by"] != "ivanov" || step["reply_key"] != "yt:8-relink" || step["op"] != commandGroupOp(t, h.record(t, "8-relink")) {
			t.Fatalf("relink step = %+v", step)
		}
		group := commandGroupFromRecord(t, h.record(t, "8-relink"))
		writes := group["write"].([]any)
		if len(writes) != 2 || writes[0].(map[string]any)["target"] != "youtrack.link_issues" || writes[1].(map[string]any)["target"] != "youtrack.set_state" {
			t.Fatalf("relink writes = %+v", writes)
		}
		if writes[0].(map[string]any)["args"].(map[string]any)["link_type"] != "duplicates" || writes[1].(map[string]any)["args"].(map[string]any)["state"] != "Duplicate" {
			t.Fatalf("relink write args = %+v", writes)
		}
		h.answerGroup(t, "8-relink", "H", "relinked", "")
		_, linkWrite := h.publisher.popCommand(t, "youtrack.link_issues")
		h.answer(t, linkWrite, "ok", map[string]any{"changed": true}, nil)
		_, stateWrite := h.publisher.popCommand(t, "youtrack.set_state")
		h.answer(t, stateWrite, "ok", map[string]any{"changed": true, "resolved": int64(1795430400123)}, nil)
		op := commandGroupOp(t, h.record(t, "8-relink"))
		commitPublication := h.publisher.pop(t, "aegis.sig.link")
		commit := decodeCommandPublication(t, commitPublication)
		if commitPublication.MsgID != "grp:"+op+":0:commit" || commit["op"] != op {
			t.Fatalf("relink commit = %s %+v", commitPublication.MsgID, commit)
		}
		if got := h.publisher.count("aegis.in.youtrack.state"); got != 1 {
			t.Fatalf("relink closure count = %d", got)
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "relinked to SRE-40" {
			t.Fatalf("relink reply = %+v", reply.Args)
		}
	})
	t.Run("relink_of_two_links", func(t *testing.T) {
		h := startTwoLinkRelink(t, "8-relink-two")
		group := commandGroupFromRecord(t, h.record(t, "8-relink-two"))
		steps := group["steps"].([]any)
		if len(steps) != 2 || steps[0].(map[string]any)["key"] != "A" || steps[1].(map[string]any)["key"] != "B" {
			t.Fatalf("two-link steps = %+v", steps)
		}
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-relink-two", "A", "relinked", "")
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-relink-two", "B", "relinked", "")
		_, linkWrite := h.publisher.popCommand(t, "youtrack.link_issues")
		h.answer(t, linkWrite, "ok", map[string]any{"changed": true}, nil)
		_, stateWrite := h.publisher.popCommand(t, "youtrack.set_state")
		h.answer(t, stateWrite, "ok", map[string]any{"changed": true, "resolved": int64(1795430400456)}, nil)
		op := commandGroupOp(t, h.record(t, "8-relink-two"))
		for i, suffix := range []string{":0:commit", ":1:commit"} {
			commitPublication := h.publisher.pop(t, "aegis.sig.link")
			commit := decodeCommandPublication(t, commitPublication)
			if commitPublication.MsgID != "grp:"+op+suffix || commit["op"] != op {
				t.Fatalf("relink commit %d = %s %+v", i, commitPublication.MsgID, commit)
			}
		}
		body := decodeCommandPublication(t, h.publisher.pop(t, "aegis.in.youtrack.state"))["body"].(map[string]any)
		if body["issue"] != "SRE-12" || body["state"] != "Duplicate" {
			t.Fatalf("old-ticket closure = %+v", body)
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "relinked to SRE-40" {
			t.Fatalf("two-link reply = %+v", reply.Args)
		}
	})
	t.Run("one_link_fails_during_relink", func(t *testing.T) {
		h := startTwoLinkRelink(t, "8-relink-fail")
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-relink-fail", "A", "relinked", "")
		second := h.publisher.pop(t, "aegis.sig.link")
		h.fireGroupWait(t, "8-relink-fail")
		resent := h.publisher.pop(t, "aegis.sig.link")
		if resent.MsgID != second.MsgID {
			t.Fatalf("group resend id = %q, want %q", resent.MsgID, second.MsgID)
		}
		h.fireGroupWait(t, "8-relink-fail")
		undoPublication := h.publisher.pop(t, "aegis.sig.link")
		op := commandGroupOp(t, h.record(t, "8-relink-fail"))
		undo := decodeCommandPublication(t, undoPublication)
		if undoPublication.MsgID != "grp:"+op+":0:undo" || undo["op"] != op {
			t.Fatalf("relink reverse undo = %s %+v", undoPublication.MsgID, undo)
		}
		h.answerGroup(t, "8-relink-fail", "A", "undone", "")
		if got := h.publisher.count("aegis.cmd.youtrack.link_issues"); got != 0 {
			t.Fatalf("failed link step still wrote YouTrack: %d", got)
		}
		if got := h.publisher.count("aegis.in.youtrack.state"); got != 0 {
			t.Fatalf("failed relink emitted closure: %d", got)
		}
		if got := h.publisher.countMessageIDSuffix(":0:commit"); got != 0 {
			t.Fatalf("failed relink emitted %d commits", got)
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if !strings.HasPrefix(reply.Args["text"].(string), "relink failed") {
			t.Fatalf("relink failure reply = %+v", reply.Args)
		}
	})
	t.Run("relink_write_fails_finally", func(t *testing.T) {
		h := startTwoLinkRelink(t, "8-relink-write-fail")
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-relink-write-fail", "A", "relinked", "")
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-relink-write-fail", "B", "relinked", "")
		_, linkWrite := h.publisher.popCommand(t, "youtrack.link_issues")
		h.answer(t, linkWrite, "ok", map[string]any{"changed": true}, nil)
		_, stateWrite := h.publisher.popCommand(t, "youtrack.set_state")
		h.answer(t, stateWrite, "failed", nil, commandTestError("permanent", "http_4xx"))
		op := commandGroupOp(t, h.record(t, "8-relink-write-fail"))
		for _, step := range []struct {
			link, suffix string
		}{{"B", ":1:undo"}, {"A", ":0:undo"}} {
			undoPublication := h.publisher.pop(t, "aegis.sig.link")
			undo := decodeCommandPublication(t, undoPublication)
			if undoPublication.MsgID != "grp:"+op+step.suffix || undo["op"] != op {
				t.Fatalf("%s undo = %s %+v", step.link, undoPublication.MsgID, undo)
			}
			h.answerGroup(t, "8-relink-write-fail", step.link, "undone", "")
		}
		if got := h.publisher.count("aegis.in.youtrack.state"); got != 0 {
			t.Fatalf("failed write emitted closure: %d", got)
		}
		for _, suffix := range []string{":0:commit", ":1:commit"} {
			if got := h.publisher.countMessageIDSuffix(suffix); got != 0 {
				t.Fatalf("failed relink write emitted %d commits%s", got, suffix)
			}
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if !strings.HasPrefix(reply.Args["text"].(string), "relink failed") {
			t.Fatalf("write failure reply = %+v", reply.Args)
		}
	})
	t.Run("relink_rejected_as_stale", func(t *testing.T) {
		h := startTwoLinkRelink(t, "8-relink-stale")
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-relink-stale", "A", "rejected", "stale")
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-relink-stale", "B", "rejected", "stale")
		if got := h.publisher.count("aegis.cmd.youtrack.link_issues"); got != 0 {
			t.Fatalf("stale relink wrote links: %d", got)
		}
		if got := h.publisher.count("aegis.cmd.youtrack.set_state"); got != 0 {
			t.Fatalf("stale relink wrote state: %d", got)
		}
		if got := h.publisher.countMessageIDSuffix(":0:commit") + h.publisher.countMessageIDSuffix(":1:commit"); got != 0 {
			t.Fatalf("stale relink emitted %d commits", got)
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if !strings.Contains(reply.Args["text"].(string), "stale") {
			t.Fatalf("stale relink reply = %+v", reply.Args)
		}
	})
}

func TestCMD18_ClosureTriggerFromCommands(t *testing.T) {
	t.Run("close_produces_one_closure", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-close-trigger", "SRE-12", "ivanov", "/aegis close", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "42")
		if got := h.publisher.count("aegis.sig.link"); got != 1 {
			t.Fatalf("close steps = %d", got)
		}
		h.completeGroupAt(t, "8-close-trigger", "committed", int64(1795430400123))
		publication := h.publisher.pop(t, "aegis.in.youtrack.state")
		envelope := decodeCommandPublication(t, publication)
		if publication.MsgID != "cmdclose:yt:8-close-trigger" || envelope["principal"] != "aegis" || envelope["source"] != "youtrack" {
			t.Fatalf("closure envelope = %+v", envelope)
		}
		body := envelope["body"].(map[string]any)
		if body["source"] != "command" || body["by"] != "ivanov" || body["issue"] != "SRE-12" || body["state"] != "Done" || body["changed_at"] != float64(1795430400123) && body["changed_at"] != int64(1795430400123) {
			t.Fatalf("closure body = %+v", body)
		}
		if !strings.HasPrefix(envelope["dedup_key"].(string), "yts:") || len(envelope["dedup_key"].(string)) != 44 {
			t.Fatalf("closure dedup = %#v", envelope["dedup_key"])
		}
		// The declaration-authorized publication is publish-only (D-27): the
		// command consumer no longer subscribes aegis.in.youtrack.state, so the
		// loopback is not a process event and never another close.
		loopback := h.engine.Handle(context.Background(), effectrt.Delivery{
			Type: "command", Subject: "aegis.in.youtrack.state",
			Data: publication.Data, MsgID: publication.MsgID, StreamTime: *h.clock,
		})
		if !errors.Is(loopback, effectrt.ErrNotProcessEvent) {
			t.Fatalf("loopback delivery error = %v, want ErrNotProcessEvent", loopback)
		}
		if got := h.publisher.count("aegis.sig.link"); got != 1 {
			t.Fatalf("loopback emitted another close: %d", got)
		}
	})
	t.Run("relink_closes_old_ticket_only", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-relink-trigger", "SRE-12", "ivanov", "/aegis relink SRE-40", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "42")
		h.completeGroupAt(t, "8-relink-trigger", "committed", int64(1795430400999))
		envelope := decodeCommandPublication(t, h.publisher.pop(t, "aegis.in.youtrack.state"))
		body := envelope["body"].(map[string]any)
		if body["issue"] != "SRE-12" || body["state"] != "Duplicate" || body["source"] != "command" {
			t.Fatalf("relink old-ticket resolution = %+v", body)
		}
		if got := h.publisher.count("aegis.sig.closure"); got != 0 {
			t.Fatalf("command directly signalled closure: %d", got)
		}
	})
}
