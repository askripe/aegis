package enrich

import (
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// The tests in this file drive the shipped ticket_note procedure through its
// real engine (procedures/processes/ticket_note.yaml) and assert the composed
// comment text of the ticket_comment_once call it issues, instead of the
// grafanalib composers no binary code calls.

func ticketNoteCommand(t *testing.T, mutation func(params map[string]any)) effectrt.Command {
	t.Helper()
	header := map[string]any{
		"profile": "cb-rt-order-exec-latency", "seq": "full",
		"settings_revision": "0123456789abcdefR4",
		"runbook_url":       "https://yt.example/articles/ITI-A-449",
		"runbook_prefixes":  []any{"https://yt.example/articles/"},
		"links_base":        "https://grafana.example/d/orders",
	}
	params := map[string]any{
		"ticket": "SRE-12",
		"marker": "Aegis-Enrichment-ID: v1:0123456789abcdef:full",
		"header": header,
		"items": []any{
			map[string]any{"id": "p-flow", "title": "Mean order execution latency / 5m", "attachment": "att-1"},
			map[string]any{"id": "q-rate", "title": "Rate"},
		},
		"max_comment_bytes": 16384,
	}
	if mutation != nil {
		mutation(params)
	}
	args := map[string]any{
		"params":   params,
		"plan_key": "0123456789abcdef:full",
		"window":   map[string]any{"from_ms": 1795251600000, "to_ms": 1795256100000},
		"budget":   map[string]any{"max_renders": 0},
	}
	cmdID, effectKey, err := effectrt.CommandIdentity("proc.enrich.enr:v1:ticket-created:SRE-12", "note", 1, "ticket_note", args)
	if err != nil {
		t.Fatalf("CommandIdentity: %v", err)
	}
	return effectrt.Command{
		V: 1, Kind: "command", CmdID: cmdID, EffectKey: effectKey, Corr: cmdID,
		Target: "proc", Op: "ticket_note",
		Caller:  effectrt.Caller{Type: "enrich", PID: "proc.enrich.enr:v1:ticket-created:SRE-12", Slot: "note", Gen: 1, Depth: 1},
		ReplyTo: "aegis.res.enrich", Args: args, NotAfter: "2026-11-22T10:05:00Z",
	}
}

// commentTextOfTicketNote runs one ticket_note command on the real module
// engine and returns the text of the single ticket_comment_once call it issues.
func commentTextOfTicketNote(t *testing.T, cmd effectrt.Command) string {
	t.Helper()
	clock := &lockedClock{now: mustTime(t, "2026-11-22T10:02:00Z")}
	engine, publisher := newModuleEngine(t, "ticket_note", clock)
	at := time.Date(2026, 11, 22, 10, 2, 0, 0, time.UTC)
	if err := deliverModuleCommand(t, engine, cmd, at); err != nil {
		t.Fatalf("ticket_note: %v", err)
	}
	call := firstCommand(t, publisher, "ticket_comment_once")
	params, ok := call.Args["params"].(map[string]any)
	if !ok {
		t.Fatalf("ticket_comment_once call params = %#v", call.Args)
	}
	text, ok := params["text"].(string)
	if !ok {
		t.Fatalf("ticket_comment_once call text = %#v", params)
	}
	return text
}

// TestGRL20NoDataNotedThroughRealTicketNote asserts GRL-20's comment-level
// THEN on the real module: a query item whose result was empty reaches the
// comment as a "no data" note for that item and does not fail the caller.
func TestGRL20NoDataNotedThroughRealTicketNote(t *testing.T) {
	t.Run("empty query result is noted as no data", func(t *testing.T) {
		cmd := ticketNoteCommand(t, func(params map[string]any) {
			params["items"] = []any{
				map[string]any{"id": "p-flow", "title": "Mean order execution latency / 5m", "attachment": "att-1"},
				map[string]any{"id": "q-rate", "title": "Rate", "note": "no data"},
			}
		})
		text := commentTextOfTicketNote(t, cmd)
		if !strings.Contains(text, "Rate") || !strings.Contains(text, "note: no data") {
			t.Fatalf("the empty query item is not noted no data:\n%s", text)
		}
		if !strings.Contains(text, "Mean order execution latency / 5m") {
			t.Fatalf("the tolerated failure removed the healthy item:\n%s", text)
		}
	})
}

// TestGRL22CommentHeaderThroughRealTicketNote asserts GRL-22's three cases on
// the real module: the allowed runbook link, the absent runbook_url and the
// foreign-host (or lookalike) runbook_url that must not be linked.
func TestGRL22CommentHeaderThroughRealTicketNote(t *testing.T) {
	headerOf := func(t *testing.T, text string) string {
		t.Helper()
		lines := strings.Split(text, "\n")
		if len(lines) == 0 {
			t.Fatalf("comment has no header:\n%s", text)
		}
		return lines[0]
	}
	t.Run("allowed runbook is linked", func(t *testing.T) {
		text := commentTextOfTicketNote(t, ticketNoteCommand(t, nil))
		header := headerOf(t, text)
		for _, want := range []string{"Aegis enrichment: profile cb-rt-order-exec-latency", "plan full", "settings 0123456789ab"} {
			if !strings.Contains(header, want) {
				t.Fatalf("header lacks %q: %s", want, header)
			}
		}
		if !strings.Contains(header, "[runbook](https://yt.example/articles/ITI-A-449)") {
			t.Fatalf("allowed runbook was not linked: %s", header)
		}
	})
	t.Run("absent runbook_url carries no runbook link", func(t *testing.T) {
		cmd := ticketNoteCommand(t, func(params map[string]any) {
			params["header"].(map[string]any)["runbook_url"] = ""
		})
		text := commentTextOfTicketNote(t, cmd)
		header := headerOf(t, text)
		if strings.Contains(header, "runbook") || strings.Contains(text, "https://yt.example/articles/") {
			t.Fatalf("absent runbook_url produced a runbook link: %s", header)
		}
		if !strings.Contains(header, "profile cb-rt-order-exec-latency") {
			t.Fatalf("header lost the profile: %s", header)
		}
	})
	t.Run("foreign host carries no runbook link", func(t *testing.T) {
		cmd := ticketNoteCommand(t, func(params map[string]any) {
			params["header"].(map[string]any)["runbook_url"] = "https://evil.example/articles/ITI-A-449"
		})
		text := commentTextOfTicketNote(t, cmd)
		header := headerOf(t, text)
		if strings.Contains(header, "[runbook]") || strings.Contains(text, "https://evil.example/") {
			t.Fatalf("foreign-host runbook was linked: %s", header)
		}
		if !strings.Contains(header, "profile cb-rt-order-exec-latency") {
			t.Fatalf("header lost the profile: %s", header)
		}
	})
	t.Run("host-lookalike of a host-only prefix carries no runbook link", func(t *testing.T) {
		cmd := ticketNoteCommand(t, func(params map[string]any) {
			params["header"].(map[string]any)["runbook_prefixes"] = []any{"https://yt.example"}
			params["header"].(map[string]any)["runbook_url"] = "https://yt.example.evil.com/articles/ITI-A-449"
		})
		text := commentTextOfTicketNote(t, cmd)
		header := headerOf(t, text)
		if strings.Contains(header, "[runbook]") || strings.Contains(text, "yt.example.evil.com") {
			t.Fatalf("lookalike host of the runbook prefix was linked: %s", header)
		}
		if !strings.Contains(header, "profile cb-rt-order-exec-latency") {
			t.Fatalf("header lost the profile: %s", header)
		}
	})
}

// TestF1004SmallCommentLimitStillPosts drives the enrich note command of an
// ordinary full plan with limits.max_comment_bytes at its minimum 1024
// through the real ticket_note (owner answer E-53 to F-1003, P-86): the
// comment is still composed within the bound, with the header first and
// every item title kept.
func TestF1004SmallCommentLimitStillPosts(t *testing.T) {
	settings := cloneSettings(t, testSettings())
	limits := settings["defaults"].(map[string]any)["limits"].(map[string]any)
	limits["max_comment_bytes"] = 1024
	r := newEnrichRig(t, settings)
	commands := startFullPlan(t, r, "SRE-F1004")
	r.completeCommands(commands, mustTime(t, "2026-11-22T10:01:00Z"))
	note := r.takeCommands()
	if len(note) != 1 || commandModule(note[0]) != "ticket_note" {
		t.Fatalf("note calls = %v", sortedCommandModules(note))
	}
	params := note[0].Args["params"].(map[string]any)
	marker := params["marker"].(string)
	full := note[0]
	full.Args = cloneJSONValue(t, note[0].Args).(map[string]any)
	full.Args["params"].(map[string]any)["max_comment_bytes"] = 16384
	unbounded := commentTextOfTicketNote(t, full)
	text := commentTextOfTicketNote(t, note[0])
	if len(unbounded) <= 1024-len(marker)-1 {
		t.Fatalf("the full-plan comment fits 1024 bytes unbounded (%d), the test does not exercise the cut", len(unbounded))
	}
	if len(text) > 1024-len(marker)-1 || !strings.Contains(text, "…(truncated)") || strings.Split(text, "\n")[0] != strings.Split(unbounded, "\n")[0] {
		t.Fatalf("bounded comment (len %d): %q", len(text), text)
	}
	for _, raw := range params["items"].([]any) {
		title := raw.(map[string]any)["title"].(string)
		if !strings.Contains(text, title) {
			t.Fatalf("title %q missing from the bounded comment: %q", title, text)
		}
	}
}
