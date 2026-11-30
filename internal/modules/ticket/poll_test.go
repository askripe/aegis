package ticket

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func repeatLink(issue, id string) map[string]any {
	event := linkEvent(testHash)
	event["ticket"] = issue
	event["opened"] = false
	return event
}

func unresolved(r *rig, cmd effectrt.Command) {
	issue, _ := cmd.Args["issue"].(string)
	r.result(cmd, "ok", effectorGetIssueOutput(r.t, issue, nil, false), nil)
}

func requireLastPollOutcome(t *testing.T, r *rig) (map[string]any, map[string]any) {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(r.logs.String()), "\n")
	var transition, outcome map[string]any
	for index, line := range lines {
		var record map[string]any
		if json.Unmarshal([]byte(line), &record) != nil || record["msg"] != "process transition" || record["slot"] != "poll" {
			continue
		}
		transition = record
		outcome = nil
		if index+1 < len(lines) && json.Unmarshal([]byte(lines[index+1]), &outcome) != nil {
			outcome = nil
		}
	}
	if transition == nil || outcome == nil || outcome["msg"] == "process transition" {
		t.Fatalf("last poll has no paired transition and outcome records: %s", r.logs.String())
	}
	return transition, outcome
}

func attachAnswer(r *rig, issue string) {
	r.mustDeliver("aegis.sig.ticket", map[string]any{
		"signal": "attached", "ticket": issue, "link": "link." + testHash,
		"episode": "4868", "key": testHash + ":4868",
	}, "attached:"+issue)
}

// waitingPayload builds the waiting signal exactly as the effector's limiter
// frames it (RLM-9): reason local_limit with the strictest key's rate as the
// {per_second, burst} object, never a scalar rate or a reason the effector
// cannot send.
func waitingPayload(cmd effectrt.Command, seq int, expected time.Time) map[string]any {
	return map[string]any{
		"v": 1, "kind": "waiting", "cmd_id": cmd.CmdID, "corr": cmd.Corr,
		"caller": cmd.Caller, "seq": seq, "at": expected.Add(-time.Minute).Format(time.RFC3339),
		"reason": "local_limit", "limiter_keys": []string{"youtrack.write"},
		"expected_start": expected.Format(time.RFC3339), "wait_ms": 180000,
		"deferrals": 1, "queued_ahead": 2, "rate": map[string]any{"per_second": 2, "burst": 4},
		"not_after": cmd.NotAfter, "effect_key": cmd.EffectKey,
	}
}

func TestRV_16_PollBeforeCommentBranch(t *testing.T) {
	t.Run("Repeat after attach", func(t *testing.T) {
		r := newTicketRig(t)
		createAndAttach(t, r, "SRE-12", false)
		attachAnswer(r, "SRE-12")
		polls := len(r.commands("youtrack", "get_issue"))
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:812"), "linking:812")
		if got := len(r.commands("youtrack", "get_issue")); got != polls+1 {
			t.Fatalf("repeat after attach armed %d polls, want exactly one more", got-polls)
		}
		if !noCommand(r, "proc", "aggregate") {
			t.Fatal("comment item was submitted before the poll answered")
		}
		unresolved(r, r.command("youtrack", "get_issue"))
		item := r.command("proc", "aggregate")
		if item.Args["item_key"] != "repeat:SRE-12:812" {
			t.Fatalf("repeat after attach commented the wrong occurrence: %+v", item.Args)
		}
	})
	t.Run("Open ticketed link", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := openExisting(t, r, "SRE-12")
		if cmd.Args["issue"] != "SRE-12" || !noCommand(r, "proc", "aggregate") {
			t.Fatal("open repeat did not poll before commenting")
		}
	})
}

func TestRV_17_PollRequestAndResult(t *testing.T) {
	t.Run("Poll fails", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := openExisting(t, r, "SRE-12")
		r.result(cmd, "failed", nil, &effectrt.Error{Class: "transient", Code: "exhausted"})
		if !r.outcome("poll failed") || !noCommand(r, "proc", "aggregate") || len(r.publications("aegis.in.youtrack.state")) != 0 {
			t.Fatal("failed poll produced a comment or resolution")
		}
	})
	t.Run("YouTrack returns null", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := openExisting(t, r, "SRE-12")
		unresolved(r, cmd)
		if len(r.commands("proc", "aggregate")) != 1 {
			t.Fatal("null resolved was not treated as unresolved")
		}
	})
	t.Run("Not found counts as a failed poll", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := openExisting(t, r, "SRE-12")
		output := effectorGetIssueOutput(t, "SRE-12", nil, true)
		if output["outcome"] != "not_found" {
			t.Fatalf("real absent-issue output = %#v", output)
		}
		r.result(cmd, "ok", output, nil)
		if !r.outcome("poll failed") || !noCommand(r, "proc", "aggregate") || len(r.publications("aegis.in.youtrack.state")) != 0 {
			t.Fatal("not_found poll produced a comment or resolution")
		}
	})
	t.Run("Real effector ok outputs are accepted", func(t *testing.T) {
		unresolvedOutput := effectorGetIssueOutput(t, "SRE-12", nil, false)
		if unresolvedOutput["outcome"] != "ok" || unresolvedOutput["resolved"] != nil {
			t.Fatalf("real unresolved output = %#v", unresolvedOutput)
		}
		r := newTicketRig(t)
		r.result(openExisting(t, r, "SRE-12"), "ok", unresolvedOutput, nil)
		if r.outcome("poll failed") || len(r.commands("proc", "aggregate")) != 1 {
			t.Fatalf("real unresolved output was not an unresolved poll: %s", r.logs.String())
		}
		resolvedOutput := effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false)
		if resolvedOutput["outcome"] != "ok" || resolvedOutput["resolved"] != float64(1795430400123) {
			t.Fatalf("real resolved output = %#v", resolvedOutput)
		}
		r = newTicketRig(t)
		r.result(openExisting(t, r, "SRE-12"), "ok", resolvedOutput, nil)
		if r.outcome("poll failed") || len(r.publications("aegis.in.youtrack.state")) != 1 || !r.outcome("state polled") {
			t.Fatalf("real resolved output published no synthetic resolution: %s", r.logs.String())
		}
	})
	t.Run("Resolution timestamp is implausible", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := openExisting(t, r, "SRE-12")
		// The effector itself rejects such a value (YTE-4); the process
		// guards it too, on an otherwise real ok output.
		output := effectorGetIssueOutput(t, "SRE-12", nil, false)
		output["resolved"] = 1
		r.result(cmd, "ok", output, nil)
		if !r.outcome("poll failed") || !noCommand(r, "proc", "aggregate") || len(r.publications("aegis.in.youtrack.state")) != 0 {
			t.Fatal("implausible timestamp produced an effect")
		}
	})
}

// TestRV_17_PollResultClassification feeds the real ticket engine the real
// youtrack.get_issue output shape with each kind of outcome and resolved value
// and asserts how the shipped ticket.yaml classifies it (RV-17): only outcome
// "ok" is a successful poll; within it null resolved is unresolved and an
// integer epoch-millisecond value in [946684800000, 4102444800000) is resolved
// with that value as the change time; everything else is a failed poll.
func TestRV_17_PollResultClassification(t *testing.T) {
	type mutation func(output map[string]any)
	resolvedAs := func(raw string) mutation {
		return func(output map[string]any) { output["resolved"] = json.RawMessage(raw) }
	}
	t.Run("Null resolved is unresolved", func(t *testing.T) {
		r := newTicketRig(t)
		output := effectorGetIssueOutput(t, "SRE-12", nil, false)
		resolvedAs("null")(output)
		r.result(openExisting(t, r, "SRE-12"), "ok", output, nil)
		if r.outcome("poll failed") || !r.outcome("state polled") || len(r.commands("proc", "aggregate")) != 1 || len(r.publications("aegis.in.youtrack.state")) != 0 {
			t.Fatalf("null resolved was not an unresolved poll: %s", r.logs.String())
		}
		item := r.command("proc", "aggregate")
		if item.Key != "yt_repeat:SRE-12" || item.Args["family"] != "yt_repeat" || item.Args["key"] != "yt_repeat:SRE-12" || item.Args["item_key"] != "repeat:SRE-12:812" ||
			item.Args["payload"] != "Alertmanager: firing  CbRtOrderExecLatency  since 2026-11-22T10:00:00Z" || item.Args["sink_args"].(map[string]any)["issue"] != "SRE-12" {
			t.Fatalf("null resolved queued the wrong yt_repeat item: key %q args %+v", item.Key, item.Args)
		}
		pollTransition, pollOutcome := requireLastPollOutcome(t, r)
		if pollTransition["state"] != "open" || pollTransition["reason"] != "comment_submitted" ||
			pollOutcome["msg"] != "state polled" || pollOutcome["state"] != "open" || pollOutcome["reason"] != "comment_submitted" {
			t.Fatalf("poll transition/outcome = %+v / %+v, want open state polled/comment_submitted", pollTransition, pollOutcome)
		}
		if state := r.requireRunning(ticketRecordKey).State; state != "open" {
			t.Fatalf("unresolved poll left state %s, want open", state)
		}
	})
	for _, tc := range []struct {
		name, raw, envelope string
		msgID               string
	}{
		{
			name: "Minimum accepted value", raw: "946684800000", msgID: "in:yts:dc11ad025151afb6cc56d33f1764ef4423169b03",
			envelope: `{"body":{"changed_at":946684800000,"issue":"SRE-12","resolved":true},"dedup_key":"yts:dc11ad025151afb6cc56d33f1764ef4423169b03","ingress":"host-test-1","kind":"hook","principal":"aegis","received_at":"2026-11-22T10:00:02.000Z","source":"youtrack","type":"state","v":1}`,
		},
		{
			name: "Typical value", raw: "1795430400123", msgID: "in:yts:9bdcb46547fb0120d2520626ca970db610bb08ba",
			envelope: `{"body":{"changed_at":1795430400123,"issue":"SRE-12","resolved":true},"dedup_key":"yts:9bdcb46547fb0120d2520626ca970db610bb08ba","ingress":"host-test-1","kind":"hook","principal":"aegis","received_at":"2026-11-22T10:00:02.000Z","source":"youtrack","type":"state","v":1}`,
		},
		{
			name: "Whole number written with a fraction part", raw: "1795430400123.0", msgID: "in:yts:9bdcb46547fb0120d2520626ca970db610bb08ba",
			envelope: `{"body":{"changed_at":1795430400123,"issue":"SRE-12","resolved":true},"dedup_key":"yts:9bdcb46547fb0120d2520626ca970db610bb08ba","ingress":"host-test-1","kind":"hook","principal":"aegis","received_at":"2026-11-22T10:00:02.000Z","source":"youtrack","type":"state","v":1}`,
		},
		{
			name: "Whole number in exponent form", raw: "1.795430400123e12", msgID: "in:yts:9bdcb46547fb0120d2520626ca970db610bb08ba",
			envelope: `{"body":{"changed_at":1795430400123,"issue":"SRE-12","resolved":true},"dedup_key":"yts:9bdcb46547fb0120d2520626ca970db610bb08ba","ingress":"host-test-1","kind":"hook","principal":"aegis","received_at":"2026-11-22T10:00:02.000Z","source":"youtrack","type":"state","v":1}`,
		},
		{
			name: "Largest accepted value", raw: "4102444799999", msgID: "in:yts:22bc14ab3338c0ca6df002162f2e4f12468351c8",
			envelope: `{"body":{"changed_at":4102444799999,"issue":"SRE-12","resolved":true},"dedup_key":"yts:22bc14ab3338c0ca6df002162f2e4f12468351c8","ingress":"host-test-1","kind":"hook","principal":"aegis","received_at":"2026-11-22T10:00:02.000Z","source":"youtrack","type":"state","v":1}`,
		},
	} {
		t.Run("Resolved/"+tc.name, func(t *testing.T) {
			r := newTicketRig(t)
			output := effectorGetIssueOutput(t, "SRE-12", nil, false)
			resolvedAs(tc.raw)(output)
			r.result(openExisting(t, r, "SRE-12"), "ok", output, nil)
			pubs := r.publications("aegis.in.youtrack.state")
			if r.outcome("poll failed") || !noCommand(r, "proc", "aggregate") || len(pubs) != 1 {
				t.Fatalf("resolved %s was not a resolved poll: %s", tc.raw, r.logs.String())
			}
			if reason := r.outcomeRecord("state polled")["reason"]; reason != "resolved" {
				t.Fatalf("state polled reason = %v, want resolved", reason)
			}
			if pubs[0].MsgID != tc.msgID || string(pubs[0].Data) != tc.envelope {
				t.Fatalf("synthetic resolution = %s %s, want %s %s", pubs[0].MsgID, pubs[0].Data, tc.msgID, tc.envelope)
			}
		})
	}
	for _, tc := range []struct {
		name   string
		mutate mutation
	}{
		{"Just below the minimum", resolvedAs("946684799999")},
		{"Maximum is excluded", resolvedAs("4102444800000")},
		{"Negative", resolvedAs("-1")},
		{"Fractional", resolvedAs("1795430400123.5")},
		{"Beyond the integer range", resolvedAs("1e300")},
		{"Numeric string", resolvedAs(`"1795430400123"`)},
		{"Boolean", resolvedAs("true")},
		{"Object", resolvedAs("{}")},
		{"Missing resolved", func(output map[string]any) { delete(output, "resolved") }},
		{"Not found with null resolved", func(output map[string]any) { output["outcome"] = "not_found"; output["resolved"] = nil }},
		{"Not found with a timestamp", func(output map[string]any) {
			output["outcome"] = "not_found"
			output["resolved"] = json.RawMessage("1795430400123")
		}},
		{"Missing outcome with null resolved", func(output map[string]any) { delete(output, "outcome"); output["resolved"] = nil }},
		{"Missing outcome with a timestamp", func(output map[string]any) {
			delete(output, "outcome")
			output["resolved"] = json.RawMessage("1795430400123")
		}},
		{"Null outcome", func(output map[string]any) { output["outcome"] = nil }},
		{"Non-string outcome", func(output map[string]any) { output["outcome"] = true }},
		{"Other outcome", func(output map[string]any) { output["outcome"] = "failed" }},
	} {
		t.Run("Failed/"+tc.name, func(t *testing.T) {
			r := newTicketRig(t)
			output := effectorGetIssueOutput(t, "SRE-12", nil, false)
			tc.mutate(output)
			r.result(openExisting(t, r, "SRE-12"), "ok", output, nil)
			if reason := r.outcomeRecord("poll failed")["reason"]; reason != "poll_failed" {
				t.Fatalf("poll failed reason = %v, want poll_failed", reason)
			}
			if r.outcome("state polled") || !noCommand(r, "proc", "aggregate") || len(r.publications("aegis.in.youtrack.state")) != 0 {
				t.Fatalf("failed poll produced a comment or resolution: %s", r.logs.String())
			}
			if state := r.requireRunning(ticketRecordKey).State; state != "open" {
				t.Fatalf("failed poll left state %s, want open", state)
			}
		})
	}
}

func TestRV_18_CommentUnresolvedTicket(t *testing.T) {
	for _, scenario := range []string{"Unresolved repeat", "Poll says unresolved"} {
		t.Run(scenario, func(t *testing.T) {
			r := newTicketRig(t)
			poll := openExisting(t, r, "SRE-12")
			unresolved(r, poll)
			item := r.command("proc", "aggregate")
			if item.Key != "yt_repeat:SRE-12" || item.Args["family"] != "yt_repeat" || item.Args["key"] != "yt_repeat:SRE-12" || item.Args["item_key"] != "repeat:SRE-12:812" {
				t.Fatalf("wrong aggregate item: %+v", item)
			}
			if item.Args["payload"] != "Alertmanager: firing  CbRtOrderExecLatency  since 2026-11-22T10:00:00Z" || item.Args["sink_args"].(map[string]any)["issue"] != "SRE-12" {
				t.Fatalf("wrong aggregate payload: %+v", item.Args)
			}
			if _, exists := item.Args["marker"]; exists {
				t.Fatal("ticket added its own comment marker")
			}
			if len(r.publications("aegis.ticket.repeat")) != 0 {
				t.Fatal("repeat emitted before the aggregate answer")
			}
			r.result(item, "ok", map[string]any{"outcome": "delivered"}, nil)
			events := r.publications("aegis.ticket.repeat")
			if len(events) != 1 || events[0].MsgID != "ticket-repeat:SRE-12:812" || !r.outcome("comment added") {
				t.Fatalf("repeat event after ok = %+v", events)
			}
		})
	}
	t.Run("Unresolved repeat validates its own comment fields", func(t *testing.T) {
		r := newTicketRig(t)
		event := repeatLink("SRE-12", "linking:812")
		delete(event, "status")
		r.mustDeliver("aegis.link", event, "linking:812")
		unresolved(r, r.command("youtrack", "get_issue"))
		if !noCommand(r, "proc", "aggregate") || len(r.publications("aegis.ticket.repeat")) != 0 || !r.outcome("ticket failed") {
			t.Fatal("unresolved repeat commented without its required status field")
		}
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:813"), "linking:813")
		unresolved(r, r.command("youtrack", "get_issue"))
		if len(r.commands("proc", "aggregate")) != 1 {
			t.Fatal("a later valid repeat did not recover from the branch validation failure")
		}
	})
	t.Run("Repeat publication survives a post-commit crash", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		unresolved(r, poll)
		item := r.command("proc", "aggregate")
		r.publishHook = func(p effectrt.Publication) error {
			if p.Subject == "aegis.ticket.repeat" {
				return errors.New("crash before repeat flush")
			}
			return nil
		}
		if err := r.resultDelivery(item, "ok", map[string]any{"outcome": "delivered"}, nil); err == nil || !strings.Contains(err.Error(), "crash before repeat flush") {
			t.Fatalf("repeat result failed for an unexpected reason: %v", err)
		}
		pending := r.record(ticketRecordKey).Pending
		repeatPending := 0
		for _, item := range pending {
			if item.Kind == "publish" && item.Subject == "aegis.ticket.repeat" && item.MsgID == "ticket-repeat:SRE-12:812" {
				repeatPending++
			}
		}
		if repeatPending != 1 {
			t.Fatalf("repeat event was not persisted in the comment-result commit: %+v", pending)
		}
		r.publishHook = nil
		r.clearPublications()
		r.engine = r.newEngine()
		if err := r.resultDelivery(item, "ok", map[string]any{"outcome": "delivered"}, nil); err != nil {
			t.Fatalf("repeat result redelivery failed: %v", err)
		}
		pubs := r.publications("aegis.ticket.repeat")
		if len(pubs) != 1 || pubs[0].MsgID != "ticket-repeat:SRE-12:812" {
			t.Fatalf("pending repeat was not flushed exactly once: %+v", pubs)
		}
	})
}

// syntheticSRE12MsgID is the RV-19 message id of SRE-12 resolved at epoch ms
// 1795430400123: "in:yts:" plus the first 40 hex characters of the SHA-256 of
// "SRE-12\ntrue\n1795430400123" (ING-4), written out as a literal.
const syntheticSRE12MsgID = "in:yts:9bdcb46547fb0120d2520626ca970db610bb08ba"

func TestRV_19_SyntheticClosureEvent(t *testing.T) {
	t.Run("Poll says resolved", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		r.result(poll, "ok", effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false), nil)
		pubs := r.publications("aegis.in.youtrack.state")
		if len(pubs) != 1 || !noCommand(r, "proc", "aggregate") || len(r.publications("aegis.youtrack")) != 0 {
			t.Fatal("resolved poll used the wrong output path")
		}
		if pubs[0].MsgID != syntheticSRE12MsgID {
			t.Fatalf("message id = %s, want %s", pubs[0].MsgID, syntheticSRE12MsgID)
		}
		// The whole ING-3 envelope, member by member: received_at is the
		// ingress millisecond RFC 3339 UTC form (ING-3) of the delivery that
		// committed the poll result, stamped by the runtime, not the
		// zero-trimming CEL string form (F-99); ingress is the publishing host
		// instance (ING-10).
		const want = `{"body":{"changed_at":1795430400123,"issue":"SRE-12","resolved":true},"dedup_key":"yts:9bdcb46547fb0120d2520626ca970db610bb08ba","ingress":"host-test-1","kind":"hook","principal":"aegis","received_at":"2026-11-22T10:00:02.000Z","source":"youtrack","type":"state","v":1}`
		if string(pubs[0].Data) != want {
			t.Fatalf("synthetic envelope = %s, want %s", pubs[0].Data, want)
		}
	})
	t.Run("Identity depends only on the issue and the change time", func(t *testing.T) {
		r := newTicketRig(t)
		r.instance = "host-b"
		r.engine = r.newEngine()
		r.result(openExisting(t, r, "SRE-12"), "ok", effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false), nil)
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:813"), "linking:813")
		r.result(r.command("youtrack", "get_issue"), "ok", effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false), nil)
		pubs := r.publications("aegis.in.youtrack.state")
		if len(pubs) != 2 {
			t.Fatalf("two resolved polls published %d synthetic resolutions", len(pubs))
		}
		for i, wantAt := range []string{"2026-11-22T10:00:02.000Z", "2026-11-22T10:00:04.000Z"} {
			var event map[string]any
			if err := json.Unmarshal(pubs[i].Data, &event); err != nil {
				t.Fatal(err)
			}
			if pubs[i].MsgID != syntheticSRE12MsgID || event["dedup_key"] != "yts:9bdcb46547fb0120d2520626ca970db610bb08ba" || event["ingress"] != "host-b" || event["received_at"] != wantAt {
				t.Fatalf("poll %d on another host and time: msg id %s, envelope %s", i, pubs[i].MsgID, pubs[i].Data)
			}
		}
	})
	t.Run("Real hook already arrived", func(t *testing.T) {
		r := newTicketRig(t)
		const dedup = "yts:9bdcb46547fb0120d2520626ca970db610bb08ba"
		realHook := map[string]any{
			"v": 1, "kind": "hook", "source": "youtrack", "type": "state",
			"dedup_key": dedup, "received_at": "2026-11-22T10:00:00Z", "ingress": "ingress-a", "principal": "aegis",
			"body": map[string]any{"issue": "SRE-12", "resolved": true, "changed_at": 1795430400123},
		}
		if err := r.publish(effectrt.Publication{Subject: "aegis.in.youtrack.state", MsgID: "in:" + dedup, Data: mustJSON(t, realHook)}); err != nil {
			t.Fatal(err)
		}
		poll := openExisting(t, r, "SRE-12")
		r.result(poll, "ok", effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false), nil)
		if len(r.publications("aegis.in.youtrack.state")) != 2 {
			t.Fatal("poll did not attempt its synthetic resolution")
		}
		if got := len(r.streamPublications("aegis.in.youtrack.state")); got != 1 {
			t.Fatalf("stream kept %d messages for one YouTrack change", got)
		}
	})
	t.Run("Resolved ticket does not evaluate comment-only fields", func(t *testing.T) {
		r := newTicketRig(t)
		event := repeatLink("SRE-12", "linking:812")
		for _, field := range []string{"alertname", "status", "labels", "starts_at", "runbook_url"} {
			delete(event, field)
		}
		r.mustDeliver("aegis.link", event, "linking:812")
		poll := r.command("youtrack", "get_issue")
		r.result(poll, "ok", effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false), nil)
		if len(r.publications("aegis.in.youtrack.state")) != 1 || !noCommand(r, "proc", "aggregate") || !r.outcome("state polled") {
			t.Fatalf("resolved ticket evaluated unused comment fields: %s", r.logs.String())
		}
		r.requireRunning(ticketRecordKey)
	})
}

func TestRV_20_PollBranchFailureAndProgress(t *testing.T) {
	t.Run("Poll unauthorized", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		r.result(poll, "failed", nil, &effectrt.Error{Class: "unauthorized", Code: "unauthorized"})
		if r.requireRunning(ticketRecordKey).State != "open" || !r.outcome("poll failed") || !noCommand(r, "proc", "aggregate") || len(r.publications("aegis.in.youtrack.state")) != 0 {
			t.Fatal("unauthorized poll produced an effect or changed state")
		}
		assertPollFailureBounded(r)
	})
	t.Run("Poll returns malformed JSON", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		r.result(poll, "ok", map[string]any{"issue": "SRE-12"}, nil)
		if !r.outcome("poll failed") || !noCommand(r, "proc", "aggregate") || len(r.publications("aegis.in.youtrack.state")) != 0 {
			t.Fatal("missing resolved member was accepted")
		}
		assertPollFailureBounded(r)
	})
}

// assertPollFailureBounded checks the two THENs RV-20's failure boundary adds
// beyond the state check: exactly the one failed poll was issued (no second
// ticket retry) and no InProgress publication happened (YT-14's progress rule
// holds on the poll branch too).
func assertPollFailureBounded(r *rig) {
	r.t.Helper()
	if got := len(r.commands("youtrack", "get_issue")); got != 1 {
		r.t.Fatalf("failed poll armed %d get_issue calls, want exactly one", got)
	}
	if got := len(r.publications("aegis.progress")); got != 0 {
		r.t.Fatalf("failed poll emitted %d InProgress publications", got)
	}
}

func TestRV_21_PollBranchRedelivery(t *testing.T) {
	t.Run("Repeat redelivered after commit", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:812"), "linking:812")
		if len(r.commands("youtrack", "get_issue")) != 1 {
			t.Fatal("redelivery armed a second poll")
		}
	})
	t.Run("Closure completed before redelivery", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		r.mustDeliver("aegis.ticket.closed", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868"}, "closed:1")
		r.clearPublications()
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:812"), "linking:812")
		if !noCommand(r, "youtrack", "get_issue") || len(r.publications("aegis.in.youtrack.state")) != 0 {
			t.Fatal("closed redelivery polled or published")
		}
	})
}

func TestTKM_6_OnePollAtATime(t *testing.T) {
	t.Run("Repeat during poll", func(t *testing.T) {
		r := newTicketRig(t)
		first := openExisting(t, r, "SRE-12")
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:52"), "linking:52")
		if len(r.commands("youtrack", "get_issue")) != 1 {
			t.Fatal("second poll armed while the first was active")
		}
		unresolved(r, first)
		if len(r.commands("youtrack", "get_issue")) != 2 {
			t.Fatal("held repeat was not handled by the poll result")
		}
	})
}

// TestTKM_6_CommentResultDuringArmedPoll answers a comment item while the
// poll slot is armed (F-866, F-867, F-868): the comment result keeps the
// repeat held for that poll and arms no second poll; the poll result handles
// it (TKM-6).
func TestTKM_6_CommentResultDuringArmedPoll(t *testing.T) {
	// heldPoll opens SRE-12, answers the first poll unresolved (comment.0
	// armed), then delivers repeat 813 so that poll is armed again with
	// current = 813 and nothing pending.
	heldPoll := func(t *testing.T) (*rig, effectrt.Command, effectrt.Command) {
		t.Helper()
		r := newTicketRig(t)
		unresolved(r, openExisting(t, r, "SRE-12"))
		item := r.command("proc", "aggregate")
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:813"), "linking:813")
		polls := r.commands("youtrack", "get_issue")
		if len(polls) != 2 {
			t.Fatalf("repeat armed %d polls in total, want 2", len(polls))
		}
		return r, item, polls[1]
	}
	answerComment := func(r *rig, item effectrt.Command, ok bool) {
		if ok {
			r.result(item, "ok", map[string]any{"outcome": "delivered"}, nil)
			return
		}
		r.result(item, "failed", nil, &effectrt.Error{Class: "transient", Code: "exhausted"})
	}
	requireHeld := func(t *testing.T, r *rig, seq string, polls int) effectrt.Record {
		t.Helper()
		record := r.requireRunning(ticketRecordKey)
		current, _ := record.Data["current"].(map[string]any)
		if record.State != "open" || current == nil || current["seq"] != seq {
			t.Fatalf("comment result dropped the repeat held for the armed poll: %+v", record.Data)
		}
		if got := len(r.commands("youtrack", "get_issue")); got != polls || record.Slots["poll"] == nil || record.Slots["poll"].Status != "armed" {
			t.Fatalf("polls = %d (slot %+v), want %d with the poll still armed", got, record.Slots["poll"], polls)
		}
		return record
	}
	for _, comment := range []struct {
		name string
		ok   bool
	}{{"Comment ok", true}, {"Comment failed", false}} {
		for _, poll := range []string{"unresolved", "resolved", "failed"} {
			t.Run(comment.name+" before the held poll answers "+poll, func(t *testing.T) {
				r, item, held := heldPoll(t)
				answerComment(r, item, comment.ok)
				requireHeld(t, r, "813", 2)
				wantRepeats := 0
				if comment.ok {
					wantRepeats = 1
				}
				if got := len(r.publications("aegis.ticket.repeat")); got != wantRepeats {
					t.Fatalf("TEV-5 events after the comment result = %d, want %d", got, wantRepeats)
				}
				switch poll {
				case "unresolved":
					unresolved(r, held)
					items := r.commands("proc", "aggregate")
					if len(items) != 2 || items[1].Args["item_key"] != "repeat:SRE-12:813" {
						t.Fatalf("held repeat did not get its own aggregate item: %+v", items)
					}
				case "resolved":
					r.result(held, "ok", effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false), nil)
					pubs := r.publications("aegis.in.youtrack.state")
					if len(pubs) != 1 || pubs[0].MsgID != syntheticSRE12MsgID {
						t.Fatalf("resolved held poll published %+v, want one synthetic resolution", pubs)
					}
				case "failed":
					r.result(held, "failed", nil, &effectrt.Error{Class: "transient", Code: "exhausted"})
					if !r.outcome("poll failed") {
						t.Fatal("failed held poll did not log poll failed")
					}
				}
				record := r.requireRunning(ticketRecordKey)
				if record.State != "open" || record.Data["current"] != nil || record.Slots["poll"].Status == "armed" {
					t.Fatalf("poll result did not settle the held repeat: %+v", record)
				}
				if got := len(r.commands("youtrack", "get_issue")); got != 2 {
					t.Fatalf("polls = %d after the held poll answered, want 2", got)
				}
			})
		}
	}
	t.Run("Repeat held then comment result arms no duplicate poll", func(t *testing.T) {
		r, item, held := heldPoll(t)
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:814"), "linking:814")
		answerComment(r, item, true)
		record := requireHeld(t, r, "813", 2)
		pending, _ := record.Data["pending_repeat"].(map[string]any)
		if pending == nil || pending["seq"] != "814" {
			t.Fatalf("comment result promoted or dropped the pending repeat: %+v", record.Data)
		}
		if got := len(r.publications("aegis.ticket.repeat")); got != 1 {
			t.Fatalf("TEV-5 events = %d, want 1", got)
		}
		unresolved(r, held)
		polls := r.commands("youtrack", "get_issue")
		if len(polls) != 3 {
			t.Fatalf("held poll result armed %d polls in total, want 3", len(polls))
		}
		unresolved(r, polls[2])
		items := r.commands("proc", "aggregate")
		if len(items) != 3 || items[1].Args["item_key"] != "repeat:SRE-12:813" || items[2].Args["item_key"] != "repeat:SRE-12:814" {
			t.Fatalf("held repeats did not get one aggregate item each: %+v", items)
		}
		r.requireRunning(ticketRecordKey)
	})
	for _, poll := range []string{"unresolved", "resolved"} {
		t.Run("Old comment before the periodic poll answers "+poll, func(t *testing.T) {
			r := newTicketRig(t)
			unresolved(r, openExisting(t, r, "SRE-12"))
			item := r.command("proc", "aggregate")
			r.fireTimer("state_poll")
			polls := r.commands("youtrack", "get_issue")
			if len(polls) != 2 {
				t.Fatalf("state_poll armed %d polls in total, want 2", len(polls))
			}
			answerComment(r, item, true)
			requireHeld(t, r, "state", 2)
			if got := len(r.publications("aegis.ticket.repeat")); got != 1 {
				t.Fatalf("TEV-5 events = %d, want 1", got)
			}
			if poll == "unresolved" {
				unresolved(r, polls[1])
				if len(r.commands("proc", "aggregate")) != 1 || !r.outcome("state polled") {
					t.Fatal("periodic unresolved poll after the comment result produced a comment")
				}
			} else {
				r.result(polls[1], "ok", effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false), nil)
				if len(r.publications("aegis.in.youtrack.state")) != 1 {
					t.Fatal("periodic resolved poll after the comment result published no synthetic resolution")
				}
			}
			record := r.requireRunning(ticketRecordKey)
			if record.State != "open" || record.Data["current"] != nil {
				t.Fatalf("periodic poll result did not settle: %+v", record.Data)
			}
		})
	}
}

func TestTKM_7_AggregatedRepeatComment(t *testing.T) {
	t.Run("Waiting then repeat", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		unresolved(r, poll)
		first := r.command("proc", "aggregate")
		r.mustDeliver("aegis.wait.ticket", waitingPayload(first, 1, r.now.Add(3*time.Minute)), "wait:"+first.CmdID+":1")
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:813"), "linking:813")
		secondPoll := r.command("youtrack", "get_issue")
		unresolved(r, secondPoll)
		items := r.commands("proc", "aggregate")
		if len(items) != 2 || items[0].CmdID != first.CmdID || items[1].Args["item_key"] != "repeat:SRE-12:813" || items[0].Key != items[1].Key {
			t.Fatalf("repeat items were not independently submitted: %+v", items)
		}
		record := r.requireRunning(ticketRecordKey)
		if record.Slots["comment.0"].Status != "armed" || record.Slots["comment.1"].Status != "armed" {
			t.Fatal("an armed item was cancelled to merge repeats")
		}
		r.result(items[0], "ok", map[string]any{"outcome": "delivered"}, nil)
		r.result(items[1], "ok", map[string]any{"outcome": "delivered"}, nil)
		if len(r.publications("aegis.ticket.repeat")) != 2 {
			t.Fatal("each item ok did not emit its own TEV-5")
		}
	})
	t.Run("Part limit coalesces the latest repeat without another poll", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		unresolved(r, poll)
		items := []effectrt.Command{r.command("proc", "aggregate")}
		for _, id := range []string{"linking:813", "linking:814", "linking:815"} {
			r.mustDeliver("aegis.link", repeatLink("SRE-12", id), id)
			unresolved(r, r.command("youtrack", "get_issue"))
			items = r.commands("proc", "aggregate")
		}
		if len(items) != 4 {
			t.Fatalf("armed comment items = %d, want the configured cap of four", len(items))
		}
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:816"), "linking:816")
		unresolved(r, r.command("youtrack", "get_issue"))
		pollsBefore := len(r.commands("youtrack", "get_issue"))
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:817"), "linking:817")
		if got := len(r.commands("youtrack", "get_issue")); got != pollsBefore {
			t.Fatalf("a repeat already waiting for comment capacity armed another poll: %d -> %d", pollsBefore, got)
		}
		record := r.requireRunning(ticketRecordKey)
		held := record.Data["pending_repeat"].(map[string]any)
		if held["seq"] != "817" || held["ticket"] != "SRE-12" || dataInt(held["count"]) != 2 {
			t.Fatalf("comment-cap backlog did not retain the latest repeat and count: %+v", held)
		}
		r.result(items[0], "ok", map[string]any{"outcome": "delivered"}, nil)
		heldPoll := r.command("youtrack", "get_issue")
		unresolved(r, heldPoll)
		latest := r.command("proc", "aggregate")
		if latest.Args["item_key"] != "repeat:SRE-12:817" {
			t.Fatalf("coalesced comment used the wrong sequence: %+v", latest.Args)
		}
	})
}

func TestTKM_8_WaitingReaction(t *testing.T) {
	t.Run("Rate-limited create", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		if _, disabled := cmd.Opts["wait_signal_after_ms"]; disabled {
			t.Fatalf("create disabled waiting signals: %+v", cmd.Opts)
		}
		before := r.record(ticketRecordKey).Slots["create"].Deadline
		notAfter := cmd.NotAfter
		expected := r.now.Add(3 * time.Minute)
		r.mustDeliver("aegis.wait.ticket", waitingPayload(cmd, 1, expected), "wait:"+cmd.CmdID+":1")
		record := r.requireRunning(ticketRecordKey)
		slot := record.Slots["create"]
		if slot.Status != "armed" || !slot.Deadline.Equal(before) || slot.Waiting["expected_start"] == nil || len(r.commands("youtrack", "create_issue")) != 1 {
			t.Fatalf("waiting changed the slot or armed another create: %+v", slot)
		}
		waiting := record.Data["waiting"].(map[string]any)
		if waiting["reason"] != "local_limit" || waiting["expected_start"] != expected.Format(time.RFC3339) {
			t.Fatalf("waiting metadata was not retained for status replies: %+v", waiting)
		}
		after := r.command("youtrack", "create_issue")
		if after.NotAfter != notAfter || after.Caller.Gen != cmd.Caller.Gen {
			t.Fatal("waiting changed the create command identity or deadline")
		}
	})
	t.Run("Poll wait beyond its deadline fails only that poll", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		if _, disabled := poll.Opts["wait_signal_after_ms"]; disabled {
			t.Fatalf("poll disabled waiting signals: %+v", poll.Opts)
		}
		deadline := r.record(ticketRecordKey).Slots["poll"].Deadline
		r.mustDeliver("aegis.wait.ticket", waitingPayload(poll, 1, deadline.Add(time.Minute)), "wait:"+poll.CmdID+":1")
		slot := r.record(ticketRecordKey).Slots["poll"]
		if slot.Status != "armed" || !slot.Deadline.Equal(deadline) || slot.Waiting["beyond_deadline"] != true {
			t.Fatalf("poll wait was not a defer with an unchanged deadline: %+v", slot)
		}
		r.result(poll, "expired", nil, &effectrt.Error{Class: "expired", Code: "expired"})
		if !r.outcome("poll failed") || !noCommand(r, "proc", "aggregate") || len(r.publications("aegis.in.youtrack.state")) != 0 {
			t.Fatal("expired poll produced a comment or synthetic resolution")
		}
	})
	t.Run("Comment wait never produces a repeat event or resubmission", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		unresolved(r, poll)
		item := r.command("proc", "aggregate")
		if _, disabled := item.Opts["wait_signal_after_ms"]; disabled {
			t.Fatalf("comment disabled waiting signals: %+v", item.Opts)
		}
		deadline := r.record(ticketRecordKey).Slots["comment.0"].Deadline
		r.mustDeliver("aegis.wait.ticket", waitingPayload(item, 1, deadline.Add(time.Minute)), "wait:"+item.CmdID+":1")
		r.result(item, "expired", nil, &effectrt.Error{Class: "expired", Code: "expired"})
		if len(r.commands("proc", "aggregate")) != 1 || len(r.publications("aegis.ticket.repeat")) != 0 {
			t.Fatal("expired comment was resubmitted or emitted TEV-5")
		}
	})
}

func TestTKM_9_Snooze(t *testing.T) {
	t.Run("Snooze stops new comments", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		unresolved(r, poll)
		existing := r.command("proc", "aggregate")
		r.mustDeliver("aegis.ticket.snooze", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868", "until": time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC).UnixMilli(), "by": "ivanov"}, "snooze:1")
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:813"), "linking:813")
		unresolved(r, r.command("youtrack", "get_issue"))
		pollTransition, pollOutcome := requireLastPollOutcome(t, r)
		if pollTransition["state"] != "open" || pollTransition["reason"] != "snoozed" ||
			pollOutcome["msg"] != "state polled" || pollOutcome["state"] != "open" || pollOutcome["reason"] != "snoozed" {
			t.Fatalf("snoozed poll transition/outcome = %+v / %+v, want open state polled/snoozed", pollTransition, pollOutcome)
		}
		if len(r.commands("proc", "aggregate")) != 1 || r.requireRunning(ticketRecordKey).Slots["comment.0"].Status != "armed" || len(r.publications("aegis.in.youtrack.state")) != 0 {
			t.Fatal("snooze cancelled an existing item, submitted a new one, or published a resolution")
		}
		events := r.publications("aegis.ticket.repeat")
		if len(events) != 1 || events[0].MsgID != "ticket-repeat:SRE-12:813" {
			t.Fatalf("snoozed repeat events = %+v, want exactly the seq-813 TEV-5", events)
		}
		var event map[string]any
		if err := json.Unmarshal(events[0].Data, &event); err != nil {
			t.Fatal(err)
		}
		if event["snoozed"] != true || event["ticket"] != "SRE-12" {
			t.Fatalf("snoozed repeat event = %+v, want snoozed=true for SRE-12", event)
		}
		r.result(existing, "ok", map[string]any{"outcome": "delivered"}, nil)
		if len(r.publications("aegis.ticket.repeat")) != 2 {
			t.Fatal("already-armed item did not complete normally")
		}
	})
	t.Run("Snoozed ticket is still polled", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		r.result(r.command("youtrack", "get_issue"), "failed", nil, &effectrt.Error{Class: "transient", Code: "exhausted"})
		r.mustDeliver("aegis.ticket.snooze", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868", "until": time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC).UnixMilli(), "by": "ivanov"}, "snooze:2")
		r.fireTimer("state_poll")
		if len(r.commands("youtrack", "get_issue")) != 2 {
			t.Fatal("snooze stopped the periodic state poll")
		}
	})
	t.Run("Until forms of the snooze signal", func(t *testing.T) {
		// TKM-9 as amended by the owner's answer E-35 (F-282 option (c),
		// amendment P-43): until is epoch milliseconds; a positive integer
		// sets data.snooze_until, 0 or null clears it (note snooze_cleared),
		// any other value leaves the record unchanged with outcome ticket
		// skipped and note bad_until.
		set := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC).UnixMilli()
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		deliver := func(id string, until any, present bool) {
			t.Helper()
			payload := map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868", "by": "ivanov"}
			if present {
				payload["until"] = until
			}
			r.mustDeliver("aegis.ticket.snooze", payload, id)
		}
		snoozeUntil := func() any { return r.requireRunning(ticketRecordKey).Data["snooze_until"] }
		isSet := func() bool {
			switch v := snoozeUntil().(type) {
			case int64:
				return v == set
			case float64:
				return int64(v) == set
			}
			return false
		}
		noteCount := func(note string) int { return strings.Count(r.logs.String(), `"reason":"`+note+`"`) }
		deliver("snooze:set", set, true)
		if !isSet() {
			t.Fatalf("positive epoch ms did not set snooze_until: %#v", snoozeUntil())
		}
		for n, bad := range []any{"2026-11-22T12:00:00Z", int64(-5), float64(set) + 0.5, true, map[string]any{"at": 1}} {
			before := noteCount("bad_until")
			deliver(fmt.Sprintf("snooze:bad:%d", n), bad, true)
			if !isSet() {
				t.Fatalf("bad until %#v changed snooze_until to %#v", bad, snoozeUntil())
			}
			if noteCount("bad_until") <= before {
				t.Fatalf("bad until %#v was not recorded with note bad_until: %s", bad, r.logs.String())
			}
		}
		cleared := noteCount("snooze_cleared")
		deliver("snooze:zero", int64(0), true)
		if snoozeUntil() != nil || noteCount("snooze_cleared") <= cleared {
			t.Fatalf("until 0 did not clear: %#v", snoozeUntil())
		}
		deliver("snooze:again", set, true)
		cleared = noteCount("snooze_cleared")
		deliver("snooze:null", nil, true)
		if snoozeUntil() != nil || noteCount("snooze_cleared") <= cleared {
			t.Fatalf("until null did not clear: %#v", snoozeUntil())
		}
		deliver("snooze:again2", set, true)
		cleared = noteCount("snooze_cleared")
		deliver("snooze:absent", nil, false)
		if snoozeUntil() != nil || noteCount("snooze_cleared") <= cleared {
			t.Fatalf("an absent until did not clear like null: %#v", snoozeUntil())
		}
	})
}

func TestTKM_10_Termination(t *testing.T) {
	t.Run("Closed while polling", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		r.mustDeliver("aegis.ticket.closed", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868"}, "closed:poll")
		record := r.record(ticketRecordKey)
		if record.Status != "completed" || record.Slots["poll"].Status != "cancelled" {
			t.Fatalf("close did not cancel poll and terminate: %+v", record)
		}
	})
	t.Run("Closed by command", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		r.mustDeliver("aegis.ticket.closed", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868"}, "closed:command")
		record := r.record(ticketRecordKey)
		if record.Status != "completed" || record.Timers["state_poll"].Status != "cancelled" {
			t.Fatalf("command close left state_poll active: %+v", record.Timers["state_poll"])
		}
	})
	t.Run("Close preserves armed comment items", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		unresolved(r, poll)
		item := r.command("proc", "aggregate")
		r.mustDeliver("aegis.ticket.closed", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868"}, "closed:with-comment")
		// EFR-21 cancels every armed slot of a terminal record, so TKM-10's
		// "comment items complete under TKM-7" means the record ends closed only
		// after its last armed item has answered.
		record := r.requireRunning(ticketRecordKey)
		if record.Slots["comment.0"].Status != "armed" {
			t.Fatalf("close cancelled a comment item that must complete: %+v", record.Slots["comment.0"])
		}
		if record.Data["closing"] != true || record.Timers["state_poll"].Status != "cancelled" {
			t.Fatalf("close did not stop polling while the item completes: closing=%v timer=%+v", record.Data["closing"], record.Timers["state_poll"])
		}
		polls := len(r.commands("youtrack", "get_issue"))
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:813"), "linking:813")
		if len(r.commands("youtrack", "get_issue")) != polls {
			t.Fatal("a repeat after close armed a poll")
		}
		r.result(item, "ok", map[string]any{"outcome": "delivered"}, nil)
		if len(r.publications("aegis.ticket.repeat")) != 1 {
			t.Fatal("armed comment did not emit TEV-5 after its ok answer")
		}
		record = r.record(ticketRecordKey)
		if record.Status != "completed" || record.State != "closed" {
			t.Fatalf("record did not end closed after its last item: %s/%s", record.Status, record.State)
		}
	})
	t.Run("Close ends after the last of several items", func(t *testing.T) {
		r := newTicketRig(t)
		unresolved(r, openExisting(t, r, "SRE-12"))
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:813"), "linking:813")
		unresolved(r, r.command("youtrack", "get_issue"))
		items := r.commands("proc", "aggregate")
		if len(items) != 2 {
			t.Fatalf("items = %d, want two", len(items))
		}
		r.mustDeliver("aegis.ticket.closed", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868"}, "closed:two-items")
		r.result(items[0], "ok", map[string]any{"outcome": "delivered"}, nil)
		record := r.requireRunning(ticketRecordKey)
		if record.Slots["comment.1"].Status != "armed" || len(r.publications("aegis.ticket.repeat")) != 1 {
			t.Fatalf("first item did not complete alone: %+v", record.Slots)
		}
		r.result(items[1], "failed", nil, &effectrt.Error{Class: "expired", Code: "not_after"})
		record = r.record(ticketRecordKey)
		if record.Status != "completed" || record.State != "closed" || len(r.publications("aegis.ticket.repeat")) != 1 {
			t.Fatalf("failed last item did not end the record closed without TEV-5: %s/%s", record.Status, record.State)
		}
	})
	t.Run("State poll timer after close is ignored", func(t *testing.T) {
		r := newTicketRig(t)
		unresolved(r, openExisting(t, r, "SRE-12"))
		r.mustDeliver("aegis.ticket.closed", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868"}, "closed:timer")
		polls := len(r.commands("youtrack", "get_issue"))
		r.fireTimer("state_poll")
		if len(r.commands("youtrack", "get_issue")) != polls {
			t.Fatal("a state_poll event after close armed a poll")
		}
		r.requireRunning(ticketRecordKey)
	})
}

func TestTKM_11_SnoozeSignalKey(t *testing.T) {
	t.Run("Snooze for unknown ticket", func(t *testing.T) {
		r := newTicketRig(t)
		r.mustDeliver("aegis.ticket.snooze", map[string]any{"ticket": "SRE-99", "link": "link." + testHash, "episode": "4868", "until": nil, "by": "ivanov"}, "snooze:unknown")
		if !strings.Contains(r.logs.String(), "no_process") {
			t.Fatalf("unknown snooze was not dropped no_process: %s", r.logs.String())
		}
	})
}

func TestTKM_19_PeriodicStatePoll(t *testing.T) {
	t.Run("Lost hook is caught within the hour", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		r.result(r.command("youtrack", "get_issue"), "failed", nil, &effectrt.Error{Class: "transient", Code: "exhausted"})
		r.fireTimer("state_poll")
		poll := r.command("youtrack", "get_issue")
		r.result(poll, "ok", effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false), nil)
		if len(r.publications("aegis.in.youtrack.state")) != 1 {
			t.Fatal("periodic resolved poll did not publish the fallback closure")
		}
	})
	// F-871: after every periodic poll result the state_poll timer armed by
	// the state_poll event (TKM-19) is still pending, one hour after the
	// fire time, and fires the next periodic poll.
	for _, outcome := range []string{"unresolved", "failed", "resolved"} {
		t.Run("Hourly poll answered "+outcome+" keeps the next state poll", func(t *testing.T) {
			r := newTicketRig(t)
			openExisting(t, r, "SRE-12")
			r.result(r.command("youtrack", "get_issue"), "failed", nil, &effectrt.Error{Class: "transient", Code: "exhausted"})
			before := r.requireRunning(ticketRecordKey).Timers["state_poll"]
			if before == nil || before.Status != "pending" {
				t.Fatalf("non-periodic poll failure armed no state_poll: %+v", before)
			}
			r.fireTimer("state_poll")
			firedAt := before.Due
			polls := r.commands("youtrack", "get_issue")
			if len(polls) != 2 {
				t.Fatalf("state_poll armed %d polls in total, want 2", len(polls))
			}
			switch outcome {
			case "unresolved":
				unresolved(r, polls[1])
				if !noCommand(r, "proc", "aggregate") || len(r.publications("aegis.ticket.repeat")) != 0 || !r.outcome("state polled") {
					t.Fatal("hourly unresolved poll produced repeat effects")
				}
			case "failed":
				r.result(polls[1], "failed", nil, &effectrt.Error{Class: "transient", Code: "exhausted"})
			case "resolved":
				r.result(polls[1], "ok", effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false), nil)
				if len(r.publications("aegis.in.youtrack.state")) != 1 {
					t.Fatal("hourly resolved poll published no synthetic resolution")
				}
			}
			timer := r.requireRunning(ticketRecordKey).Timers["state_poll"]
			if timer == nil || timer.Status != "pending" || !timer.Due.Equal(firedAt.Add(time.Hour)) || timer.Gen != before.Gen+1 {
				t.Fatalf("state_poll after the periodic %s result = %+v, want pending, due %s, generation %d", outcome, timer, firedAt.Add(time.Hour), before.Gen+1)
			}
			r.fireTimer("state_poll")
			if got := len(r.commands("youtrack", "get_issue")); got != 3 {
				t.Fatalf("next state_poll armed %d polls in total, want 3", got)
			}
		})
	}
	t.Run("Repeat poll refreshes the fallback deadline", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		var previous time.Time
		for _, timer := range r.arms {
			if timer.Name == "state_poll" {
				previous = timer.Due
			}
		}
		unresolved(r, r.command("youtrack", "get_issue"))
		latest := r.arms[len(r.arms)-1]
		if latest.Name != "state_poll" || !latest.Due.After(previous) {
			t.Fatalf("repeat poll did not refresh state_poll: previous=%s latest=%+v", previous, latest)
		}
	})
	t.Run("False poll predicate suppresses only the state poll", func(t *testing.T) {
		settings, err := ParseSettings([]byte("project: SRE\npoll: {when: 'data.ticket == \"OPS-99\"'}\n"))
		if err != nil {
			t.Fatal(err)
		}
		r := newRig(t, "ticket", settings.Map())
		poll := openExisting(t, r, "SRE-12")
		r.result(poll, "failed", nil, &effectrt.Error{Class: "transient", Code: "exhausted"})
		r.clearPublications()
		r.fireTimer("state_poll")
		r.requireRunning(ticketRecordKey)
		if !noCommand(r, "youtrack", "get_issue") {
			t.Fatal("poll.when evaluated false but armed get_issue")
		}
		if len(r.arms) == 0 || r.arms[len(r.arms)-1].Name != "state_poll" {
			t.Fatal("false poll.when did not re-arm the fallback timer")
		}
	})
}

func TestTEV_5_TicketRepeatEvent(t *testing.T) {
	t.Run("Ordinary repeat has the exact bounded schema", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		unresolved(r, poll)
		item := r.command("proc", "aggregate")
		r.result(item, "ok", map[string]any{"outcome": "delivered"}, nil)
		pubs := r.publications("aegis.ticket.repeat")
		if len(pubs) != 1 || pubs[0].MsgID != "ticket-repeat:SRE-12:812" {
			t.Fatalf("ordinary repeat publications = %+v", pubs)
		}
		var event map[string]any
		if err := json.Unmarshal(pubs[0].Data, &event); err != nil {
			t.Fatal(err)
		}
		// TEV-5's created_at is the comment-result commit's event.at
		// (string(event.at) of the result delivery), asserted exactly.
		if len(event) != 13 || event["schema_version"] != float64(1) || event["ticket"] != "SRE-12" || event["status"] != "firing" || event["labels_truncated"] != false || event["created_at"] != r.now.Format(time.RFC3339) {
			t.Fatalf("ordinary repeat schema = %+v", event)
		}
		if !reflect.DeepEqual(event["labels"], map[string]any{"alertname": "CbRtOrderExecLatency", "team": "cbridge"}) {
			t.Fatalf("ordinary repeat labels = %#v", event["labels"])
		}
		for _, absent := range []string{"snoozed", "occurrence", "occurrences", "count"} {
			if _, exists := event[absent]; exists {
				t.Fatalf("ordinary repeat carries forbidden member %q: %+v", absent, event)
			}
		}
		if len(pubs[0].Data) > MaxEventBytes {
			t.Fatalf("ordinary repeat exceeds %d bytes", MaxEventBytes)
		}
	})
	t.Run("Snoozed repeat", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		r.mustDeliver("aegis.ticket.snooze", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868", "until": time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC).UnixMilli(), "by": "ivanov"}, "snooze:3")
		unresolved(r, r.command("youtrack", "get_issue"))
		if !noCommand(r, "proc", "aggregate") {
			t.Fatal("snoozed repeat posted a comment")
		}
		events := r.publications("aegis.ticket.repeat")
		if len(events) != 1 || events[0].MsgID != "ticket-repeat:SRE-12:812" || !strings.Contains(string(events[0].Data), `"snoozed":true`) {
			t.Fatalf("snoozed TEV-5 = %+v", events)
		}
	})
	t.Run("Repeat labels are elided in descending lexical order", func(t *testing.T) {
		r := newTicketRig(t)
		event := repeatLink("SRE-12", "linking:812")
		event["labels"] = map[string]any{
			"aaaa": strings.Repeat("a", 7000),
			"zzzz": strings.Repeat("z", 7000),
			"keep": "v",
		}
		r.mustDeliver("aegis.link", event, "linking:812")
		r.mustDeliver("aegis.ticket.snooze", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868", "until": time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC).UnixMilli(), "by": "ivanov"}, "snooze:labels")
		unresolved(r, r.command("youtrack", "get_issue"))
		pubs := r.publications("aegis.ticket.repeat")
		if len(pubs) != 1 || len(pubs[0].Data) > MaxEventBytes {
			t.Fatalf("bounded repeat publications = %+v", pubs)
		}
		var encoded map[string]any
		if err := json.Unmarshal(pubs[0].Data, &encoded); err != nil {
			t.Fatal(err)
		}
		labels := encoded["labels"].(map[string]any)
		if _, exists := labels["zzzz"]; exists || encoded["labels_truncated"] != true {
			t.Fatalf("lexically greatest label was not elided first: %+v", labels)
		}
	})
}

func TestTEV_3_NoTicketCreatedEventOnOtherBranches(t *testing.T) {
	t.Run("Rejected attach", func(t *testing.T) {
		r := newTicketRig(t)
		createAndAttach(t, r, "SRE-12", false)
		r.mustDeliver("aegis.sig.ticket", map[string]any{"signal": "rejected", "reason": "other_ticket", "ticket": "SRE-11", "link": "link." + testHash, "episode": "4868", "key": testHash + ":4868"}, "rejected:1")
		if len(r.publications("aegis.ticket")) != 0 {
			t.Fatal("rejected attach emitted ticket-created")
		}
	})
}

func TestTEV_4_IndependenceFromConsumers(t *testing.T) {
	t.Run("No enrich host", func(t *testing.T) {
		r := newTicketRig(t)
		createAndAttach(t, r, "SRE-12", false)
		attachAnswer(r, "SRE-12")
		r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:812"), "linking:812")
		unresolved(r, r.command("youtrack", "get_issue"))
		item := r.command("proc", "aggregate")
		r.result(item, "ok", map[string]any{"outcome": "delivered"}, nil)
		r.mustDeliver("aegis.ticket.closed", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868"}, "closed:no-enrich")
		if r.record(ticketRecordKey).Status != "completed" || len(r.publications("aegis.ticket.repeat")) != 1 {
			t.Fatal("ticket transitions depended on an enrichment consumer")
		}
	})
}

func TestYT_1_TicketConsumer(t *testing.T) {
	t.Run("Module host runs ticketing", func(t *testing.T) {
		r := newTicketRig(t)
		startTicket(t, r)
		if r.record(ticketRecordKey).Type != "ticket" || r.def.Name != "ticket" {
			t.Fatal("aegis.link did not start the ticket root")
		}
	})
	t.Run("Ticketing starts", func(t *testing.T) {
		r := newTicketRig(t)
		config := effectrt.ProcessConsumerConfig(r.def, 0)
		filters := map[string]bool{}
		for _, subject := range config.FilterSubjects {
			filters[subject] = true
		}
		if config.Durable != "proc-ticket" || !filters["aegis.link"] || !filters["aegis.res.ticket"] || !filters["aegis.wait.ticket"] || !filters["aegis.timer.ticket"] || !filters["aegis.sig.ticket"] {
			t.Fatalf("ticket consumer declaration is wrong: %+v", config)
		}
	})
}
