package enrich

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func TestENR07RepeatGetsFreshSliceAppended(t *testing.T) {
	t.Run("second admitted repeat", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-30")
		admitAndFinishSlice(t, r, "SRE-30", "ticket-repeat:SRE-30:1", mustTime(t, "2026-11-22T10:30:00Z"), "slice-1")
		at := mustTime(t, "2026-11-22T11:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-30:2", repeatAt(t, "SRE-30", "ticket-repeat:SRE-30:2", at), at)
		planFor(t, r.requireRecord("SRE-30"), "slice-2")
		r.completeCommands(r.takeCommands(), at.Add(time.Minute))
		note := r.takeCommands()
		if len(note) != 1 {
			t.Fatalf("slice-2 notes = %v", sortedCommandModules(note))
		}
		marker := note[0].Args["params"].(map[string]any)["marker"]
		want := "Aegis-Enrichment-ID: v1:" + r.requireRecord("SRE-30").Data["instance"].(string) + ":slice-2"
		if marker != want {
			t.Fatalf("marker = %v, want %s", marker, want)
		}
	})

	t.Run("repeat while slice runs", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-31")
		admitAndFinishSlice(t, r, "SRE-31", "ticket-repeat:SRE-31:1", mustTime(t, "2026-11-22T10:30:00Z"), "slice-1")
		at := mustTime(t, "2026-11-22T11:00:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-31:2", repeatAt(t, "SRE-31", "ticket-repeat:SRE-31:2", at), at)
		planFor(t, r.requireRecord("SRE-31"), "slice-2")
		later := at.Add(40 * time.Minute)
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-31:3", repeatAt(t, "SRE-31", "ticket-repeat:SRE-31:3", later), later)
		record := r.requireRecord("SRE-31")
		requireDecision(t, record, "skipped", "in_flight")
		if number64(record.Data["suppressed"]) != 1 || number64(record.Data["suppressed_total"]) != 1 {
			t.Fatalf("suppression = %v/%v", record.Data["suppressed"], record.Data["suppressed_total"])
		}
	})

	t.Run("suppressed count resets per slice", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-32")
		for i, minute := range []int{5, 10, 15} {
			at := mustTime(t, fmt.Sprintf("2026-11-22T10:%02d:00Z", minute))
			id := fmt.Sprintf("ticket-repeat:SRE-32:%d", i)
			r.mustDeliver("aegis.ticket.repeat", id, repeatAt(t, "SRE-32", id, at), at)
		}
		at := mustTime(t, "2026-11-22T10:40:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-32:3", repeatAt(t, "SRE-32", "ticket-repeat:SRE-32:3", at), at)
		record := r.requireRecord("SRE-32")
		plan := planFor(t, record, "slice-1")
		if number64(plan["suppressed_before"]) != 3 || number64(record.Data["suppressed"]) != 0 || number64(record.Data["suppressed_total"]) != 3 {
			t.Fatalf("suppression fields = %#v / %#v", plan, record.Data)
		}
	})
}

func TestENR08MinimumIntervalBetweenSlices(t *testing.T) {
	t.Run("repeat too soon", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-33")
		at := mustTime(t, "2026-11-22T10:20:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-33:1", repeatAt(t, "SRE-33", "ticket-repeat:SRE-33:1", at), at)
		record := r.requireRecord("SRE-33")
		requireDecision(t, record, "skipped", "min_interval")
		if number64(record.Data["suppressed"]) != 1 || number64(record.Data["suppressed_total"]) != 1 {
			t.Fatalf("suppression = %#v", record.Data)
		}
		if number64(record.Data["last_anchor_ms"]) != mustTime(t, "2026-11-22T10:00:00Z").UnixMilli() {
			t.Fatalf("suppressed repeat moved the frozen anchor: %#v", record.Data)
		}
		requireNoNewCommands(t, r)
	})

	t.Run("exact interval is admitted", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-34")
		at := mustTime(t, "2026-11-22T10:30:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-34:1", repeatAt(t, "SRE-34", "ticket-repeat:SRE-34:1", at), at)
		plan := planFor(t, r.requireRecord("SRE-34"), "slice-1")
		if number64(plan["anchor_ms"]) != at.UnixMilli() {
			t.Fatalf("anchor = %v", plan["anchor_ms"])
		}
	})
}

func TestENR09MaximumAppendsAndCapComment(t *testing.T) {
	t.Run("cap reached", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-35")
		for i, at := range []time.Time{
			mustTime(t, "2026-11-22T10:30:00Z"), mustTime(t, "2026-11-22T11:00:00Z"), mustTime(t, "2026-11-22T11:30:00Z"),
		} {
			seq := fmt.Sprintf("slice-%d", i+1)
			id := fmt.Sprintf("ticket-repeat:SRE-35:%d", i+1)
			admitAndFinishSlice(t, r, "SRE-35", id, at, seq)
		}
		var capNote effectrt.Command
		for i, at := range []time.Time{
			mustTime(t, "2026-11-22T12:00:00Z"), mustTime(t, "2026-11-22T12:30:00Z"),
			mustTime(t, "2026-11-22T13:00:00Z"), mustTime(t, "2026-11-22T13:30:00Z"), mustTime(t, "2026-11-22T14:00:00Z"),
		} {
			id := fmt.Sprintf("ticket-repeat:SRE-35:cap-%d", i)
			r.mustDeliver("aegis.ticket.repeat", id, repeatAt(t, "SRE-35", id, at), at)
			commands := r.takeCommands()
			if i == 0 {
				if len(commands) != 1 || commandModule(commands[0]) != "ticket_note" {
					t.Fatalf("cap calls = %v", sortedCommandModules(commands))
				}
				capNote = commands[0]
				planFor(t, r.requireRecord("SRE-35"), "cap")
			} else {
				if len(commands) != 0 {
					t.Fatalf("repeat %d after cap issued %v", i, sortedCommandModules(commands))
				}
				requireDecision(t, r.requireRecord("SRE-35"), "skipped", "max_slices")
			}
		}
		params := capNote.Args["params"].(map[string]any)
		if params["marker"] != "Aegis-Enrichment-ID: v1:"+r.requireRecord("SRE-35").Data["instance"].(string)+":cap" {
			t.Fatalf("cap marker = %v", params["marker"])
		}
		if params["items"].([]any) == nil || len(params["items"].([]any)) != 0 {
			t.Fatalf("cap carries item results: %#v", params["items"])
		}
		cap := params["cap"].(map[string]any)
		if number64(cap["slices"]) != 3 {
			t.Fatalf("cap slices = %v", cap["slices"])
		}
		if link := cap["link"].(string); !strings.Contains(link, "/d/orders?from=") || !strings.Contains(link, "&var-client_id=a") {
			t.Fatalf("cap dashboard link = %q", link)
		}
		r.mustRespond(capNote, "ok", completeOutput(capNote), nil, mustTime(t, "2026-11-22T14:01:00Z"))
		record := r.requireRecord("SRE-35")
		if record.State != "capped" || planFor(t, record, "cap")["outcome"] != "complete" {
			t.Fatalf("cap completion = %s / %#v", record.State, record.Data)
		}
	})
}

func TestENR11Flapping(t *testing.T) {
	t.Run("flapping alert", func(t *testing.T) {
		r := newEnrichRig(t, testSettings())
		finishFullPlan(t, r, "SRE-36")
		for i, minute := range []int{2, 4, 6, 8, 10} {
			resolvedAt := mustTime(t, fmt.Sprintf("2026-11-22T10:%02d:00Z", minute-1))
			resolved := repeatAt(t, "SRE-36", fmt.Sprintf("ticket-repeat:SRE-36:r%d", i), resolvedAt)
			resolved["status"] = "resolved"
			r.mustDeliver("aegis.ticket.repeat", fmt.Sprintf("ticket-repeat:SRE-36:r%d", i), resolved, resolvedAt)
			firingAt := mustTime(t, fmt.Sprintf("2026-11-22T10:%02d:00Z", minute))
			id := fmt.Sprintf("ticket-repeat:SRE-36:f%d", i)
			r.mustDeliver("aegis.ticket.repeat", id, repeatAt(t, "SRE-36", id, firingAt), firingAt)
		}
		record := r.requireRecord("SRE-36")
		if number64(record.Data["suppressed"]) != 5 || number64(record.Data["slices"]) != 0 || number64(record.Data["last_anchor_ms"]) != mustTime(t, "2026-11-22T10:00:00Z").UnixMilli() {
			t.Fatalf("flapping state = %#v", record.Data)
		}
		at := mustTime(t, "2026-11-22T10:31:00Z")
		r.mustDeliver("aegis.ticket.repeat", "ticket-repeat:SRE-36:final", repeatAt(t, "SRE-36", "ticket-repeat:SRE-36:final", at), at)
		plan := planFor(t, r.requireRecord("SRE-36"), "slice-1")
		if number64(plan["suppressed_before"]) != 5 {
			t.Fatalf("slice suppressed_before = %v", plan["suppressed_before"])
		}
	})
}
