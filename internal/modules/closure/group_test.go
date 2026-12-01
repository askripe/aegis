package closure_test

import (
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func TestCLM2_PendingResolution(t *testing.T) {
	t.Run("hook before ticket event", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startResolution(t, "OPS-12", int64(1000))
		_, firstRead := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, firstRead, nil)
		requireOutcomeState(t, h.record(t, "OPS-12"), "pending")
		*h.clock = h.clock.Add(2 * time.Second)
		h.deliver(t, "aegis.ticket", "ticket-created:OPS-12", ticketCreated("OPS-12", "link.H", "4868"))
		_, secondRead := h.publisher.popCommand(t, "store.get")
		if firstRead.CmdID == secondRead.CmdID {
			t.Fatal("ticket after an absent index did not arm a fresh read generation")
		}
		h.answerStoreIndex(t, secondRead, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		closePublication := h.publisher.pop(t, "aegis.sig.link")
		signal := decodeObject(t, closePublication.Data)
		if signal["ticket"] != "OPS-12" || signal["episode"] != "4868" {
			t.Fatalf("pending ticket close = %#v", signal)
		}
		h.answerLink(t, closePublication, "closed", "")
		commit := h.publisher.pop(t, "aegis.sig.link")
		if !strings.HasSuffix(commit.MsgID, ":commit") || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("hook-before-ticket emitted more than one close")
		}
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "closed")
	})

	t.Run("closure record expired before hook", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startResolution(t, "OPS-7", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H", "link.K"}})
		first := h.publisher.pop(t, "aegis.sig.link")
		firstSignal := decodeObject(t, first.Data)
		if firstSignal["key"] != "H" {
			t.Fatalf("first rebuilt close = %#v", firstSignal)
		}
		if _, exists := firstSignal["episode"]; exists {
			t.Fatalf("index-only close invented episode: %#v", firstSignal)
		}
		h.answerLink(t, first, "closed", "")
		second := h.publisher.pop(t, "aegis.sig.link")
		secondSignal := decodeObject(t, second.Data)
		if secondSignal["key"] != "K" {
			t.Fatalf("second rebuilt close = %#v", secondSignal)
		}
		if _, exists := secondSignal["episode"]; exists {
			t.Fatalf("second index-only close invented episode: %#v", secondSignal)
		}
		h.answerLink(t, second, "closed", "")
		for _, hash := range []string{"H", "K"} {
			commit := decodeObject(t, h.publisher.pop(t, "aegis.sig.link").Data)
			if commit["op"] != firstSignal["op"] {
				t.Fatalf("commit for %s used another op: %#v", hash, commit)
			}
		}
		requireOutcome(t, h.record(t, "OPS-7"), "closed", "closed")
	})

	t.Run("pending timer is configurable", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startResolution(t, "OPS-99", int64(1000))
		record := h.record(t, "OPS-99")
		timer := record.Timers["pending_expiry"]
		if timer == nil || timer.Due.Sub(record.StartAt) != time.Hour {
			t.Fatalf("pending expiry = %#v, start_at = %s", timer, record.StartAt)
		}
	})
}

func TestCLM3_CloseRequest(t *testing.T) {
	t.Run("hook emits exactly one close", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		publication := h.publisher.pop(t, "aegis.sig.link")
		signal := decodeObject(t, publication.Data)
		if signal["signal"] != "close" || signal["from"] != "closure" || signal["source"] != "workflow" || signal["episode"] != "4868" {
			t.Fatalf("single close = %#v", signal)
		}
		if !strings.HasPrefix(publication.MsgID, "grp:grp:") || !strings.HasSuffix(publication.MsgID, ":0:do") {
			t.Fatalf("runtime close id = %s", publication.MsgID)
		}
		h.answerLink(t, publication, "closed", "")
		if got := h.publisher.count("aegis.sig.link"); got != 1 {
			t.Fatalf("single-link operation emitted %d trailing messages, want one commit", got)
		}
	})

	t.Run("ticket shared after relink", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-40", "link.K", "42")
		h.startResolution(t, "OPS-40", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H", "link.K"}})
		first := h.publisher.pop(t, "aegis.sig.link")
		if signal := decodeObject(t, first.Data); signal["key"] != "K" || signal["episode"] != "42" {
			t.Fatalf("known link was not moved to the first step: %#v", signal)
		}
		h.answerLink(t, first, "closed", "")
		second := h.publisher.pop(t, "aegis.sig.link")
		signal := decodeObject(t, second.Data)
		if signal["key"] != "H" {
			t.Fatalf("other index link was not second: %#v", signal)
		}
		if _, exists := signal["episode"]; exists {
			t.Fatalf("other link received known episode: %#v", signal)
		}
	})
}

func TestCLM4_Completion(t *testing.T) {
	t.Run("stale ticket", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		h.answerLink(t, h.publisher.pop(t, "aegis.sig.link"), "rejected", "stale")
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "rejected:stale")
		requireLog(t, h.logs.String(), "closure rejected", "stale")
	})

	t.Run("two links close together", func(t *testing.T) {
		h := newClosureHarness(t)
		links := newLinkedProcess(t, h.data, h.clock)
		links.seedOpen(t, "K", "OPS-40", "42")
		links.seedOpen(t, "H", "OPS-40", "43")
		h.startKnown(t, "OPS-40", "link.K", "42")
		h.startResolution(t, "OPS-40", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.K", "links": []any{"link.K", "link.H"}})
		h.serveLinkedClose(t, links, h.publisher.pop(t, "aegis.sig.link"))
		requireLinkState(t, links, "K", "closed", "OPS-40", "42")
		h.serveLinkedClose(t, links, h.publisher.pop(t, "aegis.sig.link"))
		requireLinkState(t, links, "H", "closed", "OPS-40", "43")
		if links.publisher.count("aegis.ticket.closed") != 0 {
			t.Fatal("held TEV-6 was emitted before all steps committed")
		}
		h.serveLinkedCommit(t, links, h.publisher.pop(t, "aegis.sig.link"), "K")
		h.serveLinkedCommit(t, links, h.publisher.pop(t, "aegis.sig.link"), "H")
		if links.publisher.count("aegis.ticket.closed") != 2 {
			t.Fatalf("two-link commit emitted %d TEV-6 events", links.publisher.count("aegis.ticket.closed"))
		}
		requireOutcome(t, h.record(t, "OPS-40"), "closed", "closed")
	})

	t.Run("one link fails and prior close is undone", func(t *testing.T) {
		h := newClosureHarness(t)
		links := newLinkedProcess(t, h.data, h.clock)
		links.seedOpen(t, "K", "OPS-40", "42")
		links.seedOpen(t, "H", "OPS-40", "43")
		h.startKnown(t, "OPS-40", "link.K", "42")
		h.startResolution(t, "OPS-40", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.K", "links": []any{"link.K", "link.H"}})
		h.serveLinkedClose(t, links, h.publisher.pop(t, "aegis.sig.link"))
		requireLinkState(t, links, "K", "closed", "OPS-40", "42")
		original := h.publisher.pop(t, "aegis.sig.link")
		// H never answers. The first wait re-sends H; the second compensates K.
		h.fireGroupTimer(t, "OPS-40")
		resend := h.publisher.pop(t, "aegis.sig.link")
		if resend.MsgID != original.MsgID || string(resend.Data) != string(original.Data) {
			t.Fatal("close wait did not resend the identical second-link close")
		}
		h.fireGroupTimer(t, "OPS-40")
		undo := h.publisher.pop(t, "aegis.sig.link")
		h.serveLinkedUndo(t, links, undo, "K")
		requireLinkState(t, links, "K", "open", "OPS-40", "42")
		requireLinkState(t, links, "H", "open", "OPS-40", "43")
		requireOutcome(t, h.record(t, "OPS-40"), "closed", "failed:no_answer")
		requireLog(t, h.logs.String(), "closure failed", "no_answer")
		if links.publisher.count("aegis.ticket.closed") != 0 {
			t.Fatal("compensated operation emitted TEV-6")
		}
	})

	t.Run("undo timeout reports compensation failure without commit", func(t *testing.T) {
		h := newClosureHarness(t)
		links := newLinkedProcess(t, h.data, h.clock)
		links.seedOpen(t, "K", "OPS-40", "42")
		links.seedOpen(t, "H", "OPS-40", "43")
		h.startKnown(t, "OPS-40", "link.K", "42")
		h.startResolution(t, "OPS-40", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.K", "links": []any{"link.K", "link.H"}})
		h.serveLinkedClose(t, links, h.publisher.pop(t, "aegis.sig.link"))
		original := h.publisher.pop(t, "aegis.sig.link")
		h.fireGroupTimer(t, "OPS-40")
		resend := h.publisher.pop(t, "aegis.sig.link")
		if resend.MsgID != original.MsgID || string(resend.Data) != string(original.Data) {
			t.Fatal("close wait did not resend the identical second-link close")
		}
		h.fireGroupTimer(t, "OPS-40")
		undo := h.publisher.pop(t, "aegis.sig.link")
		if signal := decodeObject(t, undo.Data); !strings.HasSuffix(undo.MsgID, ":0:undo") || signal["op"] == "" {
			t.Fatalf("compensation did not start with the closed first link: %s %#v", undo.MsgID, signal)
		}
		h.fireGroupTimer(t, "OPS-40")
		resend = h.publisher.pop(t, "aegis.sig.link")
		if resend.MsgID != undo.MsgID || string(resend.Data) != string(undo.Data) {
			t.Fatal("undo wait did not resend the identical compensation step")
		}
		h.fireGroupTimer(t, "OPS-40")
		record := h.record(t, "OPS-40")
		requireOutcome(t, record, "closed", "failed:no_answer")
		notUndone, ok := record.Result["not_undone"].([]any)
		if !ok || len(notUndone) != 1 || notUndone[0] != "K" {
			t.Fatalf("compensation failure not_undone = %#v", record.Result["not_undone"])
		}
		requireLinkState(t, links, "K", "closed", "OPS-40", "42")
		requireLinkState(t, links, "H", "open", "OPS-40", "43")
		if h.publisher.count("aegis.sig.link") != 0 || links.publisher.count("aegis.ticket.closed") != 0 {
			t.Fatal("failed compensation emitted a commit or TEV-6")
		}
		requireLog(t, h.logs.String(), "closure failed", "no_answer")
	})
}

func TestCLM11_CloseAnswerWait(t *testing.T) {
	t.Run("link record absent", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		original := h.publisher.pop(t, "aegis.sig.link")
		record := h.record(t, "OPS-12")
		var wait time.Duration
		for name, timer := range record.Timers {
			if strings.HasPrefix(name, "group:") && timer.Status == "pending" {
				wait = timer.Due.Sub(*h.clock)
			}
		}
		if wait != 10*time.Minute {
			t.Fatalf("close_wait = %s, want 10m", wait)
		}
		h.fireGroupTimer(t, "OPS-12")
		resend := h.publisher.pop(t, "aegis.sig.link")
		if resend.MsgID != original.MsgID || string(resend.Data) != string(original.Data) {
			t.Fatal("first wait did not resend the identical close")
		}
		h.fireGroupTimer(t, "OPS-12")
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "failed:no_answer")
		if h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("absent only link caused an unexpected commit or undo")
		}
		requireLog(t, h.logs.String(), "closure failed", "no_answer")
	})
}

func TestCLM15_CommandRequestedClosure(t *testing.T) {
	t.Run("close by command", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.deliver(t, "aegis.in.youtrack.state", "cmdclose:yt:8-123",
			stateHook(resolutionBody("OPS-12", true, int64(3000)), "aegis", "command"))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		publication := h.publisher.pop(t, "aegis.sig.link")
		if signal := decodeObject(t, publication.Data); signal["source"] != "command" {
			t.Fatalf("command close source = %#v", signal)
		}
		h.answerLink(t, publication, "rejected", "closed")
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "rejected:closed")
		requireLog(t, h.logs.String(), "closure requested", "command")
	})

	t.Run("workflow hook after command close", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.deliver(t, "aegis.in.youtrack.state", "cmdclose:yt:8-123",
			stateHook(resolutionBody("OPS-12", true, int64(3000)), "aegis", "command"))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		h.answerLink(t, h.publisher.pop(t, "aegis.sig.link"), "rejected", "closed")
		h.publisher.reset()
		h.deliver(t, "aegis.in.youtrack.state", "workflow-after-command",
			stateHook(resolutionBody("OPS-12", true, int64(3000)), "workflow", "youtrack"))
		if h.publisher.count("aegis.cmd.store.get") != 0 || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("workflow after terminal command closure emitted another close")
		}
	})

	t.Run("command without known link follows pending path", func(t *testing.T) {
		h := newClosureHarness(t)
		h.deliver(t, "aegis.in.youtrack.state", "cmdclose:yt:8-999",
			stateHook(resolutionBody("OPS-12", true, int64(3000)), "aegis", "command"))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		signal := decodeObject(t, h.publisher.pop(t, "aegis.sig.link").Data)
		if signal["source"] != "command" {
			t.Fatalf("pending command resolution = %#v", signal)
		}
	})

	t.Run("command request on the answer subject is ignored", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.deliver(t, "aegis.sig.closure", "cmdclose:wrong-subject", map[string]any{
			"ticket": "OPS-12", "resolved": true, "changed_at": 3000,
			"principal": "aegis", "source": "command", "signal": "close",
		})
		if h.publisher.count("aegis.cmd.store.get") != 0 || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("command request on aegis.sig.closure bypassed the state-hook path")
		}
		if record := h.record(t, "OPS-12"); record.State != "known" || record.Data["source"] != "" {
			t.Fatalf("private-signal command request changed closure: %#v", record)
		}
	})
}

func TestCLM16_CommandResolutionOutcome(t *testing.T) {
	t.Run("relink to another ticket", func(t *testing.T) {
		h := newClosureHarness(t)
		links := newLinkedProcess(t, h.data, h.clock)
		links.seedOpen(t, "H", "OPS-40", "42")
		h.startKnown(t, "OPS-12", "link.H", "42")
		h.deliver(t, "aegis.in.youtrack.state", "cmdclose:yt:8-123",
			stateHook(resolutionBody("OPS-12", true, int64(3000)), "aegis", "command"))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		h.serveLinkedClose(t, links, h.publisher.pop(t, "aegis.sig.link"))
		requireLinkState(t, links, "H", "open", "OPS-40", "42")
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "rejected:stale")
		requireLog(t, h.logs.String(), "closure requested", "command")
		if h.publisher.count("aegis.cmd.youtrack.set_state") != 0 || h.publisher.count("aegis.cmd.youtrack.link_issues") != 0 {
			t.Fatal("closure performed the command's YouTrack writes")
		}
	})

	t.Run("close by command leaves closed link unchanged", func(t *testing.T) {
		h := newClosureHarness(t)
		links := newLinkedProcess(t, h.data, h.clock)
		links.seedOpen(t, "H", "OPS-12", "42")
		links.deliver(t, mustPublication(t, "command-close", map[string]any{
			"signal": "close", "key": "H", "from": "command", "ticket": "OPS-12", "episode": "42", "op": "grp:command:test",
		}))
		links.deliver(t, mustPublication(t, "command-commit", map[string]any{
			"signal": "commit", "key": "H", "from": "command", "op": "grp:command:test",
		}))
		links.publisher.reset()
		requireLinkState(t, links, "H", "closed", "OPS-12", "42")
		h.startKnown(t, "OPS-12", "link.H", "42")
		h.deliver(t, "aegis.in.youtrack.state", "cmdclose:yt:8-123",
			stateHook(resolutionBody("OPS-12", true, int64(3000)), "aegis", "command"))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		h.serveLinkedClose(t, links, h.publisher.pop(t, "aegis.sig.link"))
		requireLinkState(t, links, "H", "closed", "OPS-12", "42")
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "rejected:closed")
		requireLog(t, h.logs.String(), "closure requested", "command")
		if h.publisher.count("aegis.cmd.youtrack.set_state") != 0 || h.publisher.count("aegis.cmd.youtrack.link_issues") != 0 {
			t.Fatal("closure performed the command's YouTrack writes")
		}
	})
}

func requireOutcomeState(t *testing.T, record effectrt.Record, state string) {
	t.Helper()
	if record.State != state {
		t.Fatalf("state = %s, want %s", record.State, state)
	}
}

func mustPublication(t *testing.T, id string, payload any) effectrt.Publication {
	t.Helper()
	return effectrt.Publication{Subject: "aegis.sig.link", MsgID: id, Data: mustJSON(t, payload)}
}
