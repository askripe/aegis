package ticket

import (
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

// TestF1060EveryEntryIntoOpenArmsStatePoll pins the invariant the closing path
// of ticket.yaml relies on under the owner answer E-69 to blocker F-1059
// (option (a) of D-212, P-138: cancel_timers names only timers armed in this
// record): every transition into state open arms state_poll, and the runtime
// keeps a fired or cancelled timer in the record, so cancel_timers
// ["state_poll"] in state open always names a timer armed in this record.
func TestF1060EveryEntryIntoOpenArmsStatePoll(t *testing.T) {
	for _, test := range []struct {
		name  string
		enter func(*testing.T, *rig)
	}{
		{name: "existing_ticket_start", enter: func(t *testing.T, r *rig) { openExisting(t, r, "SRE-12") }},
		{name: "attached", enter: func(t *testing.T, r *rig) {
			createAndAttach(t, r, "SRE-12", false)
			attachAnswer(r, "SRE-12")
		}},
		{name: "attached_pending_repeat", enter: func(t *testing.T, r *rig) {
			createAndAttach(t, r, "SRE-12", false)
			r.mustDeliver("aegis.link", repeatLink("SRE-12", "linking:813"), "linking:813")
			attachAnswer(r, "SRE-12")
		}},
		{name: "other_ticket", enter: func(t *testing.T, r *rig) {
			createAndAttach(t, r, "SRE-12", false)
			r.mustDeliver("aegis.sig.ticket", map[string]any{
				"signal": "rejected", "reason": "other_ticket", "ticket": "SRE-7",
				"link": "link." + testHash, "episode": "4868", "key": testHash + ":4868",
			}, "rejected:other")
		}},
		{name: "attached_after_failure", enter: func(t *testing.T, r *rig) {
			r.result(startTicket(t, r), "failed", nil, &effectrt.Error{Class: "invalid", Code: "bad_field"})
			event := linkEvent(testHash)
			event["ticket"] = "SRE-12"
			r.mustDeliver("aegis.link", event, "linking:814")
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := newTicketRig(t)
			test.enter(t, r)
			record := r.requireRunning(ticketRecordKey)
			if record.State != "open" {
				t.Fatalf("entry %s ended in state %s", test.name, record.State)
			}
			if !strings.Contains(r.logs.String(), `"reason":"`+test.name+`"`) {
				t.Fatalf("entry %s was not taken: %s", test.name, r.logs.String())
			}
			if timer := record.Timers["state_poll"]; timer == nil || timer.Status != "pending" {
				t.Fatalf("entry %s into open left state_poll %+v, want a pending timer", test.name, timer)
			}
		})
	}
}

// TestF1060ClosingAPeriodicTicketWithCommentsArmed pins F-1060: closing an
// open ticket whose periodic state poll has fired, with a comment item armed,
// cancels state_poll without a transition error and keeps the item.
func TestF1060ClosingAPeriodicTicketWithCommentsArmed(t *testing.T) {
	r := newTicketRig(t)
	unresolved(r, openExisting(t, r, "SRE-12"))
	if len(r.commands("proc", "aggregate")) != 1 {
		t.Fatal("the unresolved poll armed no comment item")
	}
	r.fireTimer("state_poll")
	if before := r.requireRunning(ticketRecordKey).Timers["state_poll"]; before == nil || before.Status != "pending" {
		t.Fatalf("periodic state_poll was not re-armed: %+v", before)
	}
	r.mustDeliver("aegis.ticket.closed", map[string]any{"ticket": "SRE-12", "link": "link." + testHash, "episode": "4868"}, "closed:periodic")
	record := r.requireRunning(ticketRecordKey)
	if record.Data["closing"] != true || record.Slots["comment.0"].Status != "armed" {
		t.Fatalf("close of a periodic ticket did not keep the armed item: closing=%v slots=%+v", record.Data["closing"], record.Slots)
	}
	if timer := record.Timers["state_poll"]; timer == nil || timer.Status != "cancelled" {
		t.Fatalf("close left state_poll %+v, want cancelled", timer)
	}
	if strings.Contains(r.logs.String(), "transition_error") || strings.Contains(r.logs.String(), "unknown timer") {
		t.Fatalf("closing a periodic ticket failed its transition: %s", r.logs.String())
	}
}
