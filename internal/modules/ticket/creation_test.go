package ticket

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

const ticketRecordKey = "tkr." + testHash + ".4868"

func assertRearmedCreate(t *testing.T, first, retry effectrt.Command, wantGeneration int) {
	t.Helper()
	wantArgs := map[string]any{
		"project":     "SRE",
		"summary":     "test AEGIS-00004868 CbRtOrderExecLatency",
		"description": "http://am.example/#/alerts?receiver=aegis\n\nfiring  CbRtOrderExecLatency  since 2026-11-22T10:00:00Z",
		"fields":      map[string]any{},
		"marker":      "aegis2iaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaae4868",
	}
	if len(retry.Args) != len(wantArgs) {
		t.Fatalf("re-armed create args = %+v, want exactly %+v", retry.Args, wantArgs)
	}
	for _, name := range []string{"project", "summary", "description", "fields", "marker"} {
		if !reflect.DeepEqual(retry.Args[name], first.Args[name]) {
			t.Errorf("re-armed create %s = %#v, original = %#v", name, retry.Args[name], first.Args[name])
		}
		if !reflect.DeepEqual(retry.Args[name], wantArgs[name]) {
			t.Errorf("re-armed create %s = %#v, want %#v", name, retry.Args[name], wantArgs[name])
		}
	}
	if retry.CmdID == "" || retry.CmdID == first.CmdID {
		t.Errorf("re-armed create CmdID = %q, original = %q; want a new identity", retry.CmdID, first.CmdID)
	}
	if retry.Caller.Gen != wantGeneration {
		t.Errorf("re-armed create generation = %d, want %d", retry.Caller.Gen, wantGeneration)
	}
}

// latestTimer returns the last timer of that name the engine armed, or nil.
func latestTimer(r *rig, name string) *effectrt.Timer {
	r.mu.Lock()
	defer r.mu.Unlock()
	for index := len(r.arms) - 1; index >= 0; index-- {
		if r.arms[index].Name == name {
			armed := r.arms[index]
			return &armed
		}
	}
	return nil
}

func TestYT_2_TicketingInput(t *testing.T) {
	t.Run("Creation needs no reads", func(t *testing.T) {
		r := newTicketRig(t)
		r.data.fail = func(op, key string) error {
			if op == "get" && !strings.HasPrefix(key, "tkr.") {
				t.Fatalf("forbidden domain-store read: %s", key)
			}
			return nil
		}
		cmd := startTicket(t, r)
		assertMarker(t, cmd)
		if !noCommand(r, "youtrack", "get_issue") {
			t.Fatal("creation polled before create")
		}
	})
	t.Run("Link event is processed", func(t *testing.T) {
		r := newTicketRig(t)
		r.data.fail = func(op, key string) error {
			if op == "get" && !strings.HasPrefix(key, "tkr.") {
				t.Fatalf("forbidden domain-store read: %s", key)
			}
			return nil
		}
		cmd := openExisting(t, r, "SRE-12")
		if cmd.Args["issue"] != "SRE-12" {
			t.Fatalf("poll issue = %v", cmd.Args["issue"])
		}
	})
}

func TestYT_3_TicketReadableLink(t *testing.T) {
	t.Run("Repeat carries the attached ticket", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := openExisting(t, r, "SRE-12")
		if cmd.Args["issue"] != "SRE-12" {
			t.Fatalf("ticket came from somewhere other than the payload: %v", cmd.Args)
		}
	})
	t.Run("Open link has null ticket", func(t *testing.T) {
		r := newTicketRig(t)
		event := linkEvent(testHash)
		event["ticket"] = nil
		r.mustDeliver("aegis.link", event, "linking:null")
		if !noCommand(r, "youtrack", "create_issue") || !r.outcome("event dropped") {
			t.Fatal("null ticket was treated as ticketless")
		}
		existing := newTicketRig(t)
		openExisting(t, existing, "SRE-12")
		existing.clearPublications()
		event["ticket"] = nil
		existing.mustDeliver("aegis.link", event, "linking:null-existing")
		if !noCommand(existing, "youtrack", "create_issue") || !noCommand(existing, "youtrack", "get_issue") || !existing.outcome("ticket failed") {
			t.Fatal("null ticket on an existing record was not rejected without YouTrack work")
		}
	})
}

func TestYT_4_AttachTicketToOpenLink(t *testing.T) {
	for _, scenario := range []string{"Issue created", "New issue is attached"} {
		t.Run(scenario, func(t *testing.T) {
			r := newTicketRig(t)
			cmd := startTicket(t, r)
			r.result(cmd, "ok", map[string]any{"issue": "SRE-12", "reused": false, "duplicates": []any{}}, nil)
			pubs := r.publications("aegis.sig.link")
			if len(pubs) != 1 {
				t.Fatalf("attach signals = %d", len(pubs))
			}
			var signal map[string]any
			if err := json.Unmarshal(pubs[0].Data, &signal); err != nil {
				t.Fatal(err)
			}
			if signal["signal"] != "attach" || signal["ticket"] != "SRE-12" || signal["episode"] != "4868" || signal["key"] != testHash {
				t.Fatalf("bad attach signal: %+v", signal)
			}
			if r.requireRunning(ticketRecordKey).State != "attaching" {
				t.Fatal("ticket did not enter attaching")
			}
			if _, err := r.data.Get(context.Background(), "link."+testHash); err == nil {
				t.Fatal("ticket wrote the link itself")
			}
		})
	}
}

func TestYT_11_TicketingStateBehaviour(t *testing.T) {
	t.Run("Repeat while creating", func(t *testing.T) {
		r := newTicketRig(t)
		startTicket(t, r)
		r.mustDeliver("aegis.link", linkEvent(testHash), "linking:50")
		record := r.requireRunning(ticketRecordKey)
		if record.State != "creating" || record.Data["pending_repeat"] == nil || !noCommand(r, "youtrack", "get_issue") {
			t.Fatalf("creating repeat was not held: %+v", record)
		}
	})
	t.Run("Closed link event arrives", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		r.clearPublications()
		r.mustDeliver("aegis.ticket.closed", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868"}, "closed:1")
		r.mustDeliver("aegis.link", func() map[string]any { e := linkEvent(testHash); e["ticket"] = "SRE-12"; return e }(), "linking:813")
		if !noCommand(r, "youtrack", "get_issue") && len(r.commands("youtrack", "get_issue")) != 0 {
			t.Fatal("closed ticket contacted YouTrack")
		}
		if r.record(ticketRecordKey).Status != "completed" {
			t.Fatal("closed record is not terminal")
		}
	})
}

func TestYT_12_TicketingFailureBoundary(t *testing.T) {
	t.Run("Missing project", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		r.result(cmd, "failed", nil, &effectrt.Error{Class: "precondition", Code: "unknown_project"})
		record := r.requireRunning(ticketRecordKey)
		if record.State != "failed" || record.Data["fail_reason"] != "terminal" || !r.outcome("ticket failed") {
			t.Fatalf("wrong terminal failure: %+v", record)
		}
		if len(r.publications("aegis.sig.link")) != 0 {
			t.Fatal("missing project signalled attach")
		}
	})
	t.Run("Write not confirmed", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		r.result(cmd, "failed", nil, &effectrt.Error{Class: "permanent", Code: "write_not_confirmed"})
		record := r.requireRunning(ticketRecordKey)
		if record.State != "failed" || record.Data["fail_reason"] != "not_confirmed" || len(r.publications("aegis.sig.link")) != 0 {
			t.Fatalf("write_not_confirmed boundary is wrong: %+v", record)
		}
		if !r.outcome("ticket failed") || !strings.Contains(r.logs.String(), "write_not_confirmed") {
			t.Fatal("failure outcome lost its code")
		}
		r.mustDeliver("aegis.link", linkEvent(testHash), "linking:813")
		creates := r.commands("youtrack", "create_issue")
		if len(creates) != 2 {
			t.Fatalf("fresh link after write_not_confirmed armed %d creates, want 2", len(creates))
		}
		retry := creates[1]
		assertRearmedCreate(t, cmd, retry, 2)
		record = r.requireRunning(ticketRecordKey)
		if record.State != "creating" || dataInt(record.Data["create_rearms"]) != 0 || record.Data["fail_reason"] != "" || record.Data["current"] != nil {
			t.Fatalf("fresh link did not reset creation state: %+v", record)
		}
	})
	t.Run("Delivery exhausted", func(t *testing.T) {
		r := newTicketRig(t)
		first := startTicket(t, r)
		r.result(first, "exhausted", nil, &effectrt.Error{Class: "exhausted", Code: "delivery_exhausted"})
		record := r.requireRunning(ticketRecordKey)
		if record.State != "creating" || dataInt(record.Data["create_rearms"]) != 1 || len(r.commands("youtrack", "create_issue")) != 1 {
			t.Fatalf("delivery exhaustion did not schedule exactly one retry: %+v", record)
		}
		if len(r.publications("aegis.sig.link")) != 0 || !strings.Contains(r.logs.String(), "create_retry_scheduled") {
			t.Fatal("delivery exhaustion signalled attach instead of scheduling create_retry")
		}
		r.fireTimer("create_retry")
		creates := r.commands("youtrack", "create_issue")
		if len(creates) != 2 {
			t.Fatalf("create_retry armed %d total creates, want 2", len(creates))
		}
		retry := creates[1]
		assertRearmedCreate(t, first, retry, 2)
		if dataInt(r.requireRunning(ticketRecordKey).Data["create_rearms"]) != 1 {
			t.Fatal("create_retry changed the re-arm count")
		}
	})
	for _, tc := range []struct {
		name    string
		failure *effectrt.Error
	}{
		{name: "Operation failed", failure: &effectrt.Error{Class: "permanent", Code: "operation_failed"}},
		{name: "Result too large", failure: &effectrt.Error{Class: "limit", Code: "too_large"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTicketRig(t)
			first := startTicket(t, r)
			r.result(first, "failed", nil, tc.failure)
			record := r.requireRunning(ticketRecordKey)
			failure, ok := record.Data["failure"].(map[string]any)
			if record.State != "failed" || record.Data["fail_reason"] != "terminal" || !ok ||
				failure["class"] != tc.failure.Class || failure["code"] != tc.failure.Code {
				t.Fatalf("definite create failure did not finish failed/terminal with class and code: %+v", record)
			}
			if len(r.publications("aegis.sig.link")) != 0 || !r.outcome("ticket failed") {
				t.Fatal("definite create failure did not produce exactly the terminal ticket outcome")
			}
			r.mustDeliver("aegis.link", linkEvent(testHash), "linking:813")
			creates := r.commands("youtrack", "create_issue")
			if len(creates) != 2 {
				t.Fatalf("fresh link after terminal failure armed %d creates, want 2", len(creates))
			}
			retry := creates[1]
			assertRearmedCreate(t, first, retry, 2)
			record = r.requireRunning(ticketRecordKey)
			if record.State != "creating" || dataInt(record.Data["create_rearms"]) != 0 || record.Data["fail_reason"] != "" || record.Data["current"] != nil {
				t.Fatalf("repeat did not reset terminal failure before re-arming: retry %+v, record %+v", retry, record)
			}
		})
	}
	// E-58 (F-676 (e)): a final failed create result of class transient or
	// timeout is handled as expired: create_retry, then overdue.
	for _, tc := range []struct {
		name    string
		status  string
		failure *effectrt.Error
	}{
		{name: "Final transient failure retries", status: "failed", failure: &effectrt.Error{Class: "transient", Code: "rate_limited"}},
		{name: "Final timeout failure retries", status: "failed", failure: &effectrt.Error{Class: "timeout", Code: "request_timeout"}},
		// F-1038 (answer (a) of blocker F-1037, D-236, owner E-69, P-137): a
		// create the SCH-6 bridge gives up (exhausted no_outcome or write_sent)
		// is retried like exhausted delivery_exhausted: create_retry, then
		// overdue.
		{name: "Bridge exhausted no_outcome retries", status: "exhausted", failure: &effectrt.Error{Class: "exhausted", Code: "no_outcome"}},
		{name: "Bridge exhausted write_sent retries", status: "exhausted", failure: &effectrt.Error{Class: "exhausted", Code: "write_sent"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTicketRig(t)
			first := startTicket(t, r)
			previous := first
			for generation := 1; generation <= 4; generation++ {
				r.result(previous, tc.status, nil, tc.failure)
				failedAt := r.now
				record := r.requireRunning(ticketRecordKey)
				if len(r.publications("aegis.sig.link")) != 0 {
					t.Fatalf("generation %d signalled attach", generation)
				}
				if generation == 4 {
					failure, _ := record.Data["failure"].(map[string]any)
					if record.State != "failed" || record.Data["fail_reason"] != "overdue" || failure["code"] != "create_overdue" || !r.outcome("ticket failed") {
						t.Fatalf("retry exhaustion after a final %s failure did not become overdue: %+v", tc.failure.Class, record)
					}
					return
				}
				if record.State != "creating" || dataInt(record.Data["create_rearms"]) != int64(generation) || record.Data["fail_reason"] != "" {
					t.Fatalf("final %s failure %d did not schedule a retry: %+v", tc.failure.Class, generation, record)
				}
				retry := latestTimer(r, "create_retry")
				if retry == nil || !retry.Due.Equal(failedAt.Add(2*time.Minute)) {
					t.Fatalf("final %s failure %d armed create_retry %+v, want due %s", tc.failure.Class, generation, retry, failedAt.Add(2*time.Minute))
				}
				r.fireTimer("create_retry")
				creates := r.commands("youtrack", "create_issue")
				if len(creates) != generation+1 {
					t.Fatalf("create_retry %d produced %d total creates, want %d", generation, len(creates), generation+1)
				}
				previous = creates[len(creates)-1]
				assertRearmedCreate(t, first, previous, generation+1)
			}
		})
	}
	// F-916: the negative boundary of the two create guards. Only exhausted
	// with class exhausted and code delivery_exhausted, no_outcome or
	// write_sent takes the retry path (E-58, P-108; F-1038, answer (a) of
	// blocker F-1037, D-236, owner E-69, P-137); any other failed result with
	// an error is terminal; a failed result without an error and any other
	// exhausted shape match neither guard.
	for _, tc := range []struct {
		name     string
		status   string
		failure  *effectrt.Error
		terminal bool
	}{
		{name: "Exhausted with another class is not retried", status: "exhausted", failure: &effectrt.Error{Class: "permanent", Code: "other"}},
		{name: "Exhausted with another code is not retried", status: "exhausted", failure: &effectrt.Error{Class: "exhausted", Code: "other"}},
		{name: "Exhausted delivery_exhausted with another class is not retried", status: "exhausted", failure: &effectrt.Error{Class: "permanent", Code: "delivery_exhausted"}},
		{name: "Exhausted no_outcome with another class is not retried", status: "exhausted", failure: &effectrt.Error{Class: "permanent", Code: "no_outcome"}},
		{name: "Exhausted write_sent with another class is not retried", status: "exhausted", failure: &effectrt.Error{Class: "permanent", Code: "write_sent"}},
		{name: "Failed delivery_exhausted is terminal", status: "failed", failure: &effectrt.Error{Class: "exhausted", Code: "delivery_exhausted"}, terminal: true},
		{name: "Failed permanent other is terminal", status: "failed", failure: &effectrt.Error{Class: "permanent", Code: "other"}, terminal: true},
		{name: "Failed without error matches no guard", status: "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTicketRig(t)
			first := startTicket(t, r)
			r.result(first, tc.status, nil, tc.failure)
			record := r.requireRunning(ticketRecordKey)
			if latestTimer(r, "create_retry") != nil || dataInt(record.Data["create_rearms"]) != 0 || strings.Contains(r.logs.String(), "create_retry_scheduled") {
				t.Fatalf("%s %+v scheduled a create retry: %+v", tc.status, tc.failure, record)
			}
			if len(r.publications("aegis.sig.link")) != 0 {
				t.Fatalf("%s %+v signalled attach", tc.status, tc.failure)
			}
			if tc.terminal {
				failure, _ := record.Data["failure"].(map[string]any)
				if record.State != "failed" || record.Data["fail_reason"] != "terminal" ||
					failure["class"] != tc.failure.Class || failure["code"] != tc.failure.Code || !r.outcome("ticket failed") {
					t.Fatalf("%s %+v did not finish failed/terminal with class and code: %+v", tc.status, tc.failure, record)
				}
				return
			}
			if record.State != "creating" || record.Data["fail_reason"] != "" || r.outcome("ticket failed") ||
				!strings.Contains(r.logs.String(), `"reason":"unhandled_result"`) {
				t.Fatalf("%s %+v left the guards: %+v\nlogs: %s", tc.status, tc.failure, record, r.logs.String())
			}
		})
	}
	t.Run("YouTrack create times out", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		previous := cmd
		for generation := 1; generation <= 4; generation++ {
			r.result(previous, "expired", nil, &effectrt.Error{Class: "expired", Code: "expired"})
			// r.result delivered at r.now (deliver advances the clock first),
			// so this is the expired result's event.at.
			expiredAt := r.now
			record := r.requireRunning(ticketRecordKey)
			if generation < 4 {
				if record.State != "creating" || dataInt(record.Data["create_rearms"]) != int64(generation) {
					t.Fatalf("rearm %d did not stay creating: %+v", generation, record)
				}
				// YT-12: the create_retry timer is armed create_retry_after
				// (2 minutes in the shipped settings) after the expired result.
				var retry *effectrt.Timer
				for index := range r.arms {
					if r.arms[index].Name == "create_retry" {
						armed := r.arms[index]
						retry = &armed
					}
				}
				if retry == nil {
					t.Fatalf("rearm %d armed no create_retry timer: %+v", generation, r.arms)
				}
				if want := expiredAt.Add(2 * time.Minute); !retry.Due.Equal(want) {
					t.Fatalf("rearm %d create_retry due %s, want %s (expired result + 2m)", generation, retry.Due, want)
				}
				r.fireTimer("create_retry")
				creates := r.commands("youtrack", "create_issue")
				if len(creates) != generation+1 {
					t.Fatalf("rearm %d produced %d total creates, want %d", generation, len(creates), generation+1)
				}
				next := creates[len(creates)-1]
				assertRearmedCreate(t, cmd, next, generation+1)
				if next.CmdID == previous.CmdID {
					t.Fatalf("rearm %d reused the immediately preceding CmdID: %+v", generation, next)
				}
				if dataInt(r.requireRunning(ticketRecordKey).Data["create_rearms"]) != int64(generation) {
					t.Fatalf("rearm %d changed its re-arm count: %+v", generation, r.record(ticketRecordKey))
				}
				previous = next
			} else if record.State != "failed" || record.Data["fail_reason"] != "overdue" {
				t.Fatalf("retry exhaustion did not become overdue: %+v", record)
			}
		}
		if len(r.publications("aegis.sig.link")) != 0 {
			t.Fatal("timed-out creation signalled attach")
		}
	})
}

func TestYT_13_TicketingRedeliverySemantics(t *testing.T) {
	t.Run("Lost create answer", func(t *testing.T) {
		r := newTicketRig(t)
		first := startTicket(t, r)
		r.result(first, "expired", nil, &effectrt.Error{Class: "expired", Code: "expired"})
		r.fireTimer("create_retry")
		creates := r.commands("youtrack", "create_issue")
		if len(creates) != 2 {
			t.Fatalf("lost create answer produced %d creates, want 2", len(creates))
		}
		retry := creates[1]
		assertRearmedCreate(t, first, retry, 2)
		r.result(retry, "ok", map[string]any{"issue": "SRE-12", "reused": true, "duplicates": []any{}}, nil)
		if len(r.publications("aegis.sig.link")) != 1 || !noCommand(r, "youtrack", "search_issues") {
			t.Fatal("ticket searched or attached twice")
		}
	})
	t.Run("Link update acknowledgement is lost", func(t *testing.T) {
		r := newTicketRig(t)
		createAndAttach(t, r, "SRE-12", false)
		r.mustDeliver("aegis.link", linkEvent(testHash), "linking:4868")
		if len(r.commands("youtrack", "create_issue")) != 1 {
			t.Fatal("redelivered opening created a second issue")
		}
	})
	t.Run("Concurrent opening redelivery commits once", func(t *testing.T) {
		first := newTicketRig(t)
		second := newTicketRig(t)
		second.proc = first.proc
		second.data = first.data
		second.engine = second.newEngine()
		errs := make(chan error, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			errs <- first.deliver("aegis.link", linkEvent(testHash), "linking:4868")
		}()
		go func() {
			defer wg.Done()
			errs <- second.deliver("aegis.link", linkEvent(testHash), "linking:4868")
		}()
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent opening failed: %v\nfirst logs: %s\nsecond logs: %s", err, first.logs.String(), second.logs.String())
			}
		}
		record := first.requireRunning(ticketRecordKey)
		if record.Transitions != 1 || record.State != "creating" {
			t.Fatalf("concurrent redelivery committed more than one transition: %+v", record)
		}
		ids := map[string]bool{}
		for _, commands := range [][]effectrt.Command{first.commands("youtrack", "create_issue"), second.commands("youtrack", "create_issue")} {
			for _, cmd := range commands {
				ids[cmd.CmdID] = true
				assertMarker(t, cmd)
			}
		}
		if len(ids) != 1 {
			t.Fatalf("concurrent redelivery produced distinct create commands: %v", ids)
		}
	})
}

func TestYT_14_TicketingProgressPoints(t *testing.T) {
	t.Run("Long create", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		issued, _ := time.Parse(time.RFC3339, cmd.IssuedAt)
		deadline, _ := time.Parse(time.RFC3339, cmd.NotAfter)
		if deadline.Sub(issued) != 10*time.Minute {
			t.Fatalf("create bound = %s", deadline.Sub(issued))
		}
	})
	t.Run("Progress fails before issue creation", func(t *testing.T) {
		r := newTicketRig(t)
		r.publishHook = func(p effectrt.Publication) error {
			if strings.Contains(strings.ToLower(p.Subject), "progress") {
				t.Fatal("ticket emitted InProgress")
			}
			return nil
		}
		startTicket(t, r)
	})
}

func TestYT_16_ProjectResolutionCache(t *testing.T) {
	t.Run("Settings name the project", func(t *testing.T) {
		r := newTicketRig(t)
		if got := startTicket(t, r).Args["project"]; got != "SRE" {
			t.Fatalf("project = %v", got)
		}
	})
	t.Run("Resolution fails", func(t *testing.T) {
		r := newTicketRig(t)
		first := startTicket(t, r)
		r.result(first, "failed", nil, &effectrt.Error{Class: "precondition", Code: "unknown_project"})
		r.mustDeliver("aegis.link", linkEvent(testHash), "linking:813")
		second := r.command("youtrack", "create_issue")
		if second.Args["project"] != "SRE" || strings.Contains(string(mustJSON(t, r.record(ticketRecordKey).Data)), "project-id") {
			t.Fatal("ticket cached a project id")
		}
	})
}

func TestTKM_2_CreateWithMarker(t *testing.T) {
	t.Run("Start with YT-20 description from the link event", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		assertMarker(t, cmd)
		if _, disabled := cmd.Opts["wait_signal_after_ms"]; disabled {
			t.Fatalf("create disabled its required waiting signal: %+v", cmd.Opts)
		}
		if cmd.Args["summary"] != "test AEGIS-00004868 CbRtOrderExecLatency" || cmd.Args["description"] != "http://am.example/#/alerts?receiver=aegis\n\nfiring  CbRtOrderExecLatency  since 2026-11-22T10:00:00Z" {
			t.Fatalf("create text mismatch: %+v", cmd.Args)
		}
	})
	t.Run("Re-arm finds the earlier issue", func(t *testing.T) {
		r := newTicketRig(t)
		first := startTicket(t, r)
		r.result(first, "expired", nil, &effectrt.Error{Class: "expired", Code: "expired"})
		r.fireTimer("create_retry")
		creates := r.commands("youtrack", "create_issue")
		if len(creates) != 2 {
			t.Fatalf("create_retry produced %d creates, want 2", len(creates))
		}
		retry := creates[1]
		assertRearmedCreate(t, first, retry, 2)
		if dataInt(r.requireRunning(ticketRecordKey).Data["create_rearms"]) != 1 {
			t.Fatal("create_retry did not retain its re-arm count")
		}
		r.result(retry, "ok", map[string]any{"issue": "SRE-12", "reused": true}, nil)
		if len(r.publications("aegis.sig.link")) != 1 {
			t.Fatal("same-marker reconciliation did not attach the earlier issue")
		}
	})
	t.Run("Fresh link after failure re-arms the original create", func(t *testing.T) {
		r := newTicketRig(t)
		first := startTicket(t, r)
		r.result(first, "failed", nil, &effectrt.Error{Class: "precondition", Code: "unknown_project"})
		r.mustDeliver("aegis.link", linkEvent(testHash), "linking:fresh-after-failure")
		creates := r.commands("youtrack", "create_issue")
		if len(creates) != 2 {
			t.Fatalf("fresh link after failure produced %d creates, want 2", len(creates))
		}
		retry := creates[1]
		assertRearmedCreate(t, first, retry, 2)
		record := r.requireRunning(ticketRecordKey)
		failure, ok := record.Data["failure"].(map[string]any)
		if record.State != "creating" || dataInt(record.Data["create_rearms"]) != 0 || record.Data["fail_reason"] != "" ||
			!ok || len(failure) != 0 || record.Data["current"] != nil || record.Data["ticket"] != "" {
			t.Fatalf("fresh-link re-arm did not reset failure state: %+v", record)
		}
	})
	t.Run("YT-20 distinguishes missing and empty event URLs", func(t *testing.T) {
		r := newTicketRig(t)
		event := linkEvent(testHash)
		delete(event, "externalURL")
		r.mustDeliver("aegis.link", event, "linking:missing-external-url")
		if !noCommand(r, "youtrack", "create_issue") || !r.outcome("event dropped") {
			t.Fatal("creation with a missing externalURL was accepted")
		}
		empty := newTicketRig(t)
		event["externalURL"] = ""
		empty.mustDeliver("aegis.link", event, "linking:empty-external-url")
		cmd := empty.command("youtrack", "create_issue")
		if cmd.Args["description"] != "\n\nfiring  CbRtOrderExecLatency  since 2026-11-22T10:00:00Z" {
			t.Fatalf("present empty externalURL was not used unchanged: %+v", cmd.Args)
		}
	})
}

// TestTKM_2_IdentityAndSummaryOnRealEngine asserts, on the shipped
// ticket.yaml, the process key H:E taken from aegis.link (link "link."+H and
// episode E), the durable record key tkr.<H>.<E> without a colon, the issue
// marker aegis2i<H>e<E> (YTE-3) and the YT-7 summary "test AEGIS-<E padded
// on the left with zeros to eight digits> <alertname>". An aegis.link whose
// link lacks the "link." prefix, whose link is "link." with an empty hash,
// or whose episode is empty or not a string, starts no process: no record
// and no create_issue.
func TestTKM_2_IdentityAndSummaryOnRealEngine(t *testing.T) {
	for _, tc := range []struct {
		name, episode, processKey, recordKey, marker, summary string
	}{
		{
			name: "Short episode is padded", episode: "4868",
			processKey: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:4868",
			recordKey:  "tkr.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.4868",
			marker:     "aegis2iaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaae4868",
			summary:    "test AEGIS-00004868 CbRtOrderExecLatency",
		},
		{
			name: "Episode longer than eight bytes is unchanged", episode: "123456789",
			processKey: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:123456789",
			recordKey:  "tkr.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.123456789",
			marker:     "aegis2iaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaae123456789",
			summary:    "test AEGIS-123456789 CbRtOrderExecLatency",
		},
		{
			name: "Single-digit episode is padded to eight digits", episode: "7",
			processKey: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:7",
			recordKey:  "tkr.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.7",
			marker:     "aegis2iaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaae7",
			summary:    "test AEGIS-00000007 CbRtOrderExecLatency",
		},
		{
			name: "Eight-digit episode is unchanged", episode: "12345678",
			processKey: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:12345678",
			recordKey:  "tkr.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.12345678",
			marker:     "aegis2iaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaae12345678",
			summary:    "test AEGIS-12345678 CbRtOrderExecLatency",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTicketRig(t)
			event := linkEvent(testHash)
			event["episode"] = tc.episode
			r.mustDeliver("aegis.link", event, "linking:"+tc.episode)
			cmd := r.command("youtrack", "create_issue")
			if cmd.Args["summary"] != tc.summary || cmd.Args["marker"] != tc.marker {
				t.Fatalf("create args = %+v, want summary %q and marker %q", cmd.Args, tc.summary, tc.marker)
			}
			record := r.requireRunning(tc.recordKey)
			if record.Key != tc.processKey {
				t.Fatalf("process key = %q, want %q", record.Key, tc.processKey)
			}
		})
	}
	// Each malformed aegis.link is rejected either by ticket.yaml (the start
	// transition declines it as bad_payload and the runtime logs "event
	// dropped") or by the runtime before the transition runs (the delivery
	// fails with the exact key error). Either way no record and no create.
	for _, tc := range []struct {
		name          string
		link, episode any
		wantErr       string
	}{
		{name: "Link without the link. prefix", link: testHash, episode: "4868"},
		{name: "Empty hash", link: "link.", episode: "4868",
			wantErr: `composite process key ":4868" has an empty part 0`},
		{name: "Empty episode", link: "link." + testHash, episode: "",
			wantErr: `composite process key "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:" has an empty part 1`},
		{name: "Numeric episode", link: "link." + testHash, episode: 4868,
			wantErr: "effectrt: key expression on aegis.link: no such overload"},
	} {
		t.Run("Declined/"+tc.name, func(t *testing.T) {
			r := newTicketRig(t)
			event := linkEvent(testHash)
			event["link"], event["episode"] = tc.link, tc.episode
			err := r.deliver("aegis.link", event, "linking:bad")
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("delivery error = %v, want a bad_payload decline", err)
				}
				if dropped := r.outcomeRecord("event dropped"); dropped["reason"] != "declined:bad_payload" || dropped["type"] != "ticket" {
					t.Fatalf("drop record = %+v, want type ticket and reason declined:bad_payload", dropped)
				}
			} else if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("delivery error = %v, want %q", err, tc.wantErr)
			}
			if !noCommand(r, "youtrack", "create_issue") {
				t.Fatal("an aegis.link without a valid process key armed a create")
			}
			if entries, _ := r.data.List(context.Background(), "tkr."); len(entries) != 0 {
				t.Fatalf("an aegis.link without a valid process key stored %d records", len(entries))
			}
		})
	}
}

func TestTKM_3_CreateOutcomeOwnedByEffector(t *testing.T) {
	t.Run("Effector answers after its own reconciliation", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		r.result(cmd, "ok", map[string]any{"issue": "SRE-12", "reused": true, "duplicates": []any{"SRE-11"}}, nil)
		if len(r.publications("aegis.sig.link")) != 1 || !noCommand(r, "youtrack", "search_issues") || !r.outcome("duplicate tickets") {
			t.Fatal("effector reconciliation was duplicated by ticket")
		}
		if outcome := r.outcomeRecord("duplicate tickets"); outcome["level"] != "WARN" || !strings.Contains(r.logs.String(), "SRE-11") {
			t.Fatalf("duplicates were not reported at WARN with their issue ids: %+v", outcome)
		}
	})
	t.Run("No uncertain state", func(t *testing.T) {
		for _, tc := range []struct {
			status  string
			failure *effectrt.Error
			state   string
		}{
			{status: "ok", state: "attaching"},
			{status: "expired", failure: &effectrt.Error{Class: "expired"}, state: "creating"},
			{status: "failed", failure: &effectrt.Error{Class: "invalid", Code: "bad_project"}, state: "failed"},
		} {
			r := newTicketRig(t)
			cmd := startTicket(t, r)
			output := map[string]any(nil)
			if tc.status == "ok" {
				output = map[string]any{"issue": "SRE-12"}
			}
			r.result(cmd, tc.status, output, tc.failure)
			record := r.requireRunning(ticketRecordKey)
			if record.State != tc.state || record.State == "confirming" || record.Data["fail_reason"] == "uncertain" {
				t.Fatalf("state = %s, want %s", record.State, tc.state)
			}
		}
	})
}

func TestTKM_4_AttachHandshake(t *testing.T) {
	t.Run("Lost race", func(t *testing.T) {
		r := newTicketRig(t)
		createAndAttach(t, r, "SRE-12", false)
		r.mustDeliver("aegis.sig.ticket", map[string]any{
			"signal": "rejected", "reason": "other_ticket", "ticket": "SRE-11",
			"link": "link." + testHash, "episode": "4868", "key": testHash + ":4868",
		}, "attach-rejected:1")
		record := r.requireRunning(ticketRecordKey)
		if record.State != "open" || record.Data["ticket"] != "SRE-11" || record.Data["duplicate"] != "SRE-12" || !r.outcome("duplicate ticket") {
			t.Fatalf("lost-race state = %+v", record)
		}
		duplicateOutcome := r.outcomeRecord("duplicate ticket")
		if duplicateOutcome["level"] != "WARN" || !strings.Contains(r.logs.String(), "SRE-11") || !strings.Contains(r.logs.String(), "SRE-12") {
			t.Fatalf("duplicate-ticket outcome does not name both issues at WARN: %+v", duplicateOutcome)
		}
		event := linkEvent(testHash)
		event["ticket"] = "SRE-11"
		r.mustDeliver("aegis.link", event, "linking:813")
		if got := r.command("youtrack", "get_issue").Args["issue"]; got != "SRE-11" {
			t.Fatalf("later repeat polled %v", got)
		}
	})
	t.Run("Lost race with a held repeat", func(t *testing.T) {
		r := newTicketRig(t)
		createAndAttach(t, r, "SRE-12", false)
		r.mustDeliver("aegis.link", linkEvent(testHash), "linking:50")
		r.mustDeliver("aegis.sig.ticket", map[string]any{
			"signal": "rejected", "reason": "other_ticket", "ticket": "SRE-11",
			"link": "link." + testHash, "episode": "4868", "key": testHash + ":4868",
		}, "attach-rejected:held")
		record := r.requireRunning(ticketRecordKey)
		current := record.Data["current"].(map[string]any)
		if current["ticket"] != "SRE-11" || current["seq"] != "50" {
			t.Fatalf("held repeat kept the rejected ticket: %+v", current)
		}
		unresolved(r, r.command("youtrack", "get_issue"))
		item := r.command("proc", "aggregate")
		if item.Key != "yt_repeat:SRE-11" || item.Args["item_key"] != "repeat:SRE-11:50" || item.Args["sink_args"].(map[string]any)["issue"] != "SRE-11" {
			t.Fatalf("attach race produced a comment for the wrong issue: %+v", item)
		}
	})
}

func TestTKM_5_RepeatsBeforeAttach(t *testing.T) {
	t.Run("Two repeats while creating", func(t *testing.T) {
		r := newTicketRig(t)
		createAndAttach(t, r, "SRE-12", false)
		r.mustDeliver("aegis.link", linkEvent(testHash), "linking:50")
		r.mustDeliver("aegis.link", linkEvent(testHash), "linking:51")
		held := r.requireRunning(ticketRecordKey).Data["pending_repeat"].(map[string]any)
		if held["seq"] != "51" || dataInt(held["count"]) != 2 {
			t.Fatalf("repeats were not coalesced with latest payload and count: %+v", held)
		}
		r.mustDeliver("aegis.sig.ticket", map[string]any{
			"signal": "attached", "ticket": "SRE-12", "link": "link." + testHash,
			"episode": "4868", "key": testHash + ":4868",
		}, "attached:1")
		polls := r.commands("youtrack", "get_issue")
		if len(polls) != 1 {
			t.Fatalf("polls = %d, want one", len(polls))
		}
		record := r.requireRunning(ticketRecordKey)
		current := record.Data["current"].(map[string]any)
		if current["seq"] != "51" || current["ticket"] != "SRE-12" || record.Data["pending_repeat"] != nil {
			t.Fatalf("latest repeat was not selected for the attached ticket: %+v", current)
		}
		unresolved(r, polls[0])
		item := r.command("proc", "aggregate")
		if item.Key != "yt_repeat:SRE-12" || item.Args["item_key"] != "repeat:SRE-12:51" || item.Args["sink_args"].(map[string]any)["issue"] != "SRE-12" {
			t.Fatalf("held repeat used an empty or stale ticket: %+v", item)
		}
	})
}

func TestTKM_13_TicketOutcomeRecords(t *testing.T) {
	t.Run("Reused issue", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		r.result(cmd, "ok", map[string]any{"issue": "SRE-12", "reused": true}, nil)
		outcome := r.outcomeRecord("ticket created")
		if outcome["level"] != "INFO" || outcome["link"] != "link."+testHash || outcome["episode"] != "4868" || outcome["ticket"] != "SRE-12" || outcome["created"] != false || outcome["reused"] != true {
			t.Fatalf("reused creation outcome lacks its required fields: %+v", outcome)
		}
	})
}

func TestTKM_14_NoSecretsOrBodiesInRecords(t *testing.T) {
	t.Run("Record content", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		r.result(cmd, "ok", map[string]any{
			"issue": "SRE-12", "reused": false, "token": "test-only-secret",
			"body": "YouTrack response body with test-only-secret",
		}, nil)
		data := string(mustJSON(t, r.record(ticketRecordKey).Data))
		for _, forbidden := range []string{"description", "test-only-secret", "YouTrack response body"} {
			if strings.Contains(data, forbidden) {
				t.Fatalf("record contains %q: %s", forbidden, data)
			}
		}
		if strings.Contains(r.logs.String(), "test-only-secret") {
			t.Fatal("outcome logs contain the upstream secret or response body")
		}
		if len(data) > 16*1024+4096 {
			t.Fatalf("ticket data exceeds the bounded snapshot: %d", len(data))
		}
	})
	t.Run("Oversized alert snapshot is bounded before persistence", func(t *testing.T) {
		r := newTicketRig(t)
		event := linkEvent(testHash)
		event["labels"] = map[string]any{"description": strings.Repeat("x", 20*1024)}
		r.mustDeliver("aegis.link", event, "linking:large-snapshot")
		record := r.requireRunning(ticketRecordKey)
		base := string(mustJSON(t, record.Data["base"]))
		if len(base) > MaxEventBytes || strings.Contains(base, strings.Repeat("x", 20*1024)) {
			t.Fatalf("raw oversized alert snapshot was persisted: %d bytes", len(base))
		}
		snapshot := record.Data["base"].(map[string]any)
		labels := snapshot["labels"].(map[string]any)
		if len(labels) != 0 || snapshot["labels_truncated"] != true {
			t.Fatalf("oversized label value was not omitted with labels_truncated: %+v", snapshot)
		}
		cmd := r.command("youtrack", "create_issue")
		if strings.Contains(fmt.Sprint(cmd.Args), strings.Repeat("x", 1025)) {
			t.Fatal("create_issue args carry the oversized label value")
		}
	})
	t.Run("Snapshot labels are elided in descending key order until it fits", func(t *testing.T) {
		r := newTicketRig(t)
		event := linkEvent(testHash)
		labels := map[string]any{"alertname": "CbRtOrderExecLatency", "team": "cbridge", "big": strings.Repeat("b", 1025)}
		for i := 0; i < 20; i++ {
			labels[fmt.Sprintf("l%02d", i)] = strings.Repeat("v", 1000)
		}
		event["labels"] = labels
		event["runbook_url"] = "https://yt.example/" + strings.Repeat("r", 2048)
		r.mustDeliver("aegis.link", event, "linking:elided")
		record := r.requireRunning(ticketRecordKey)
		encoded := mustJSON(t, record.Data["base"])
		if len(encoded) > MaxEventBytes {
			t.Fatalf("snapshot exceeds 16 KiB: %d", len(encoded))
		}
		snapshot := record.Data["base"].(map[string]any)
		kept := snapshot["labels"].(map[string]any)
		if snapshot["labels_truncated"] != true || snapshot["runbook_url"] != "" {
			t.Fatalf("elided snapshot flags = truncated %v runbook %q", snapshot["labels_truncated"], snapshot["runbook_url"])
		}
		if _, exists := kept["big"]; exists {
			t.Fatal("a label value over 1 KiB was kept")
		}
		if _, exists := kept["team"]; exists {
			t.Fatal("the lexically greatest label was kept while smaller ones were dropped")
		}
		var dropped []string
		for key := range labels {
			if _, exists := kept[key]; !exists && key != "big" {
				dropped = append(dropped, key)
			}
		}
		sort.Strings(dropped)
		for key := range kept {
			if len(dropped) > 0 && key >= dropped[0] {
				t.Fatalf("kept %q is not below every dropped key %v", key, dropped)
			}
		}
		if len(dropped) == 0 {
			t.Fatal("no label was dropped although the snapshot could not fit")
		}
		extra := len(mustJSON(t, dropped[0])) + len(mustJSON(t, labels[dropped[0]])) + 2
		if len(encoded)+extra <= MaxEventBytes {
			t.Fatalf("label %q was dropped although it fits (%d + %d bytes)", dropped[0], len(encoded), extra)
		}
		for key, value := range kept {
			if labels[key] != value {
				t.Fatalf("kept label %q changed: %v", key, value)
			}
		}
	})
	t.Run("Small snapshot is kept whole", func(t *testing.T) {
		r := newTicketRig(t)
		startTicket(t, r)
		snapshot := r.requireRunning(ticketRecordKey).Data["base"].(map[string]any)
		want := linkEvent(testHash)
		if snapshot["labels_truncated"] != false || !reflect.DeepEqual(snapshot["labels"], want["labels"]) || snapshot["runbook_url"] != want["runbook_url"] || snapshot["external_url"] != want["externalURL"] {
			t.Fatalf("small snapshot changed: %+v", snapshot)
		}
	})
	t.Run("Snapshot that cannot fit is declined", func(t *testing.T) {
		r := newTicketRig(t)
		event := linkEvent(testHash)
		event["alertname"] = strings.Repeat("n", MaxEventBytes)
		r.mustDeliver("aegis.link", event, "linking:huge-name")
		if _, err := r.data.Get(context.Background(), ticketRecordKey); err == nil {
			t.Fatal("an unboundable snapshot created a record")
		}
		if !strings.Contains(r.logs.String(), "declined:oversized_snapshot") || !noCommand(r, "youtrack", "create_issue") {
			t.Fatalf("unboundable snapshot was not declined: %s", r.logs.String())
		}
	})
}

func TestTKM_15_RetryCreateOnRequest(t *testing.T) {
	t.Run("Recreate after a terminal failure", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		r.result(cmd, "failed", nil, &effectrt.Error{Class: "precondition", Code: "unknown_project"})
		r.mustDeliver("aegis.sig.ticket", map[string]any{"signal": "retry_create", "from": "command", "by": "ivanov", "key": testHash + ":4868"}, "retry:1")
		creates := r.commands("youtrack", "create_issue")
		if len(creates) != 2 || !noCommand(r, "youtrack", "search_issues") {
			t.Fatalf("manual retry produced %d creates or an unexpected search", len(creates))
		}
		retry := creates[1]
		assertRearmedCreate(t, cmd, retry, 2)
		record := r.requireRunning(ticketRecordKey)
		if record.State != "creating" || dataInt(record.Data["create_rearms"]) != 0 || record.Data["fail_reason"] != "" || record.Data["current"] != nil {
			t.Fatalf("manual retry did not reset creation state: %+v", record)
		}
	})
	t.Run("Recreate after write_not_confirmed uses the same marker", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		r.result(cmd, "failed", nil, &effectrt.Error{Class: "permanent", Code: "write_not_confirmed"})
		r.mustDeliver("aegis.sig.ticket", map[string]any{"signal": "retry_create", "from": "command", "by": "ivanov", "key": testHash + ":4868"}, "retry:2")
		creates := r.commands("youtrack", "create_issue")
		if len(creates) != 2 || !noCommand(r, "youtrack", "search_issues") {
			t.Fatalf("write_not_confirmed retry produced %d creates or an unexpected search", len(creates))
		}
		retry := creates[1]
		assertRearmedCreate(t, cmd, retry, 2)
		if dataInt(r.requireRunning(ticketRecordKey).Data["create_rearms"]) != 0 {
			t.Fatal("write_not_confirmed retry did not reset the re-arm count")
		}
	})
	t.Run("Retry while a create is armed", func(t *testing.T) {
		r := newTicketRig(t)
		startTicket(t, r)
		r.mustDeliver("aegis.sig.ticket", map[string]any{"signal": "retry_create", "from": "reconcile", "key": testHash + ":4868"}, "retry:3")
		if len(r.commands("youtrack", "create_issue")) != 1 || !r.outcome("retry_ignored") {
			t.Fatal("armed create was restarted")
		}
	})
	t.Run("Retry during the retry timer uses the same marker once", func(t *testing.T) {
		r := newTicketRig(t)
		first := startTicket(t, r)
		r.result(first, "expired", nil, &effectrt.Error{Class: "expired", Code: "expired"})
		r.mustDeliver("aegis.sig.ticket", map[string]any{"signal": "retry_create", "from": "operator", "by": "ivanov", "key": testHash + ":4868"}, "retry:timer")
		creates := r.commands("youtrack", "create_issue")
		if len(creates) != 2 || !noCommand(r, "youtrack", "search_issues") {
			t.Fatalf("manual retry during create_retry produced %d creates or an unexpected search", len(creates))
		}
		retry := creates[1]
		assertRearmedCreate(t, first, retry, 2)
		record := r.requireRunning(ticketRecordKey)
		if record.State != "creating" || dataInt(record.Data["create_rearms"]) != 0 || record.Data["fail_reason"] != "" || record.Data["current"] != nil {
			t.Fatalf("manual retry during create_retry did not reset creation state: %+v", record)
		}
		r.fireTimer("create_retry")
		if len(r.commands("youtrack", "create_issue")) != 2 {
			t.Fatal("create_retry timer armed a second create after manual retry")
		}
	})
	t.Run("Automatic retry source is ignored", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		r.result(cmd, "failed", nil, &effectrt.Error{Class: "precondition", Code: "unknown_project"})
		r.clearPublications()
		r.mustDeliver("aegis.sig.ticket", map[string]any{"signal": "retry_create", "from": "timer", "by": "ivanov", "key": testHash + ":4868"}, "retry:automatic")
		if !noCommand(r, "youtrack", "create_issue") || !r.outcome("retry_ignored") {
			t.Fatal("an automatic timer retried creation")
		}
	})
}

func TestTKM_16_StartByAnyLink(t *testing.T) {
	t.Run("Repeat overtakes the opening event", func(t *testing.T) {
		r := newTicketRig(t)
		startTicket(t, r)
		event := linkEvent(testHash)
		event["opened"] = true
		r.mustDeliver("aegis.link", event, "linking:4869")
		if len(r.commands("youtrack", "create_issue")) != 1 {
			t.Fatal("late opening armed a second create")
		}
	})
	t.Run("Link ticketed before cutover", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		record := r.requireRunning(ticketRecordKey)
		if record.State != "open" || record.Data["ticket"] != "SRE-12" || len(r.commands("youtrack", "get_issue")) != 1 {
			t.Fatalf("v1-ticketed start = %+v", record)
		}
	})
}

func TestTKM_18_RelinkedTicket(t *testing.T) {
	t.Run("Repeat after relink", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		r.clearPublications()
		event := linkEvent(testHash)
		event["ticket"] = "SRE-40"
		r.mustDeliver("aegis.link", event, "linking:813")
		record := r.requireRunning(ticketRecordKey)
		if record.Data["ticket"] != "SRE-40" || record.Data["relinked_from"] != "SRE-12" || !r.outcome("ticket relinked") {
			t.Fatalf("relink state = %+v", record.Data)
		}
		if got := r.command("youtrack", "get_issue").Args["issue"]; got != "SRE-40" {
			t.Fatalf("relink polled %v", got)
		}
	})
	t.Run("Relink leaves an old comment item unchanged", func(t *testing.T) {
		r := newTicketRig(t)
		poll := openExisting(t, r, "SRE-12")
		unresolved(r, poll)
		oldItem := r.command("proc", "aggregate")
		event := linkEvent(testHash)
		event["ticket"] = "SRE-40"
		r.mustDeliver("aegis.link", event, "linking:relink-old-comment")
		if got := r.record(ticketRecordKey).Slots["comment.0"].Status; got != "armed" {
			t.Fatalf("relink changed the old comment item to %s", got)
		}
		r.result(oldItem, "ok", map[string]any{"outcome": "delivered"}, nil)
		pubs := r.publications("aegis.ticket.repeat")
		if len(pubs) != 1 || pubs[0].MsgID != "ticket-repeat:SRE-12:812" {
			t.Fatalf("old comment item did not complete with its original identity: %+v", pubs)
		}
	})
}

func TestTKM_1_TicketProcessType(t *testing.T) {
	t.Run("Load with an unregistered effector", func(t *testing.T) {
		testTargetRegistration(t)
	})
	t.Run("Quiet open ticket", func(t *testing.T) {
		r := newTicketRig(t)
		openExisting(t, r, "SRE-12")
		r.result(r.command("youtrack", "get_issue"), "failed", nil, &effectrt.Error{Class: "transient", Code: "exhausted"})
		r.now = r.now.Add(30 * 24 * time.Hour)
		event := linkEvent(testHash)
		event["ticket"] = "SRE-12"
		r.mustDeliver("aegis.link", event, "linking:813")
		if _, err := r.data.Get(context.Background(), ticketRecordKey); err != nil {
			t.Fatalf("quiet record expired: %v", err)
		}
		if _, exists := r.requireRunning(ticketRecordKey).Timers["sys:idle"]; exists {
			t.Fatal("ticket record armed an idle-expiry timer")
		}
		if len(r.commands("youtrack", "get_issue")) != 2 {
			t.Fatal("repeat after 30 days was not polled")
		}
	})
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
