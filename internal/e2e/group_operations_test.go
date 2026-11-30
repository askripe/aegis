package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

func closeSpec(keys ...string) groupSpec {
	return groupSpec{name: "closure", kind: "close", ticket: "SRE-40", from: "closure", keys: keys}
}

func commandSpec(kind string, keys ...string) groupSpec {
	ticket := "SRE-12"
	if kind == "close" {
		ticket = "SRE-40"
	}
	return groupSpec{name: "command", kind: kind, ticket: ticket, from: "command", keys: keys}
}

func TestTask91aGroupOperations(t *testing.T) {
	t.Run("two_links_close_in_index_order_and_commit", func(t *testing.T) {
		rig := newGroupRig(t, closeSpec("K", "H"))
		rig.seedLink("K", "open", "SRE-40")
		rig.seedLink("H", "open", "SRE-40")
		if err := rig.start("all"); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"K", "H"} {
			if state, ticket := rig.linkState(key); state != "closed" || ticket != "SRE-40" {
				t.Errorf("link.%s state=%s ticket=%s; data=%s caller=%+v", key, state, ticket, dumpStore(rig.data, "link."), rig.callerResult("all"))
			}
		}
		result := rig.callerResult("all")
		if result["outcome"] != "committed" {
			t.Fatalf("caller result = %+v", result)
		}
		// EFR-28 "All links close" THEN: the caller receives outcome committed
		// with done [K, H] in step order.
		done, err := json.Marshal(result["done"])
		if err != nil {
			t.Fatal(err)
		}
		if string(done) != `["K","H"]` {
			t.Fatalf("caller done = %s, want [K H]", done)
		}
		if rig.count("aegis.ticket.closed") != 2 || rig.countSuffix(":commit") != 2 {
			t.Fatalf("commit/closed publications = %+v", rig.attempts)
		}
		if len(rig.attempts) < 4 {
			t.Fatalf("too few group messages: %+v", rig.attempts)
		}
		var steps []string
		for _, publication := range rig.attempts {
			if !strings.HasSuffix(publication.MsgID, ":do") {
				continue
			}
			var signal map[string]any
			if err := json.Unmarshal(publication.Data, &signal); err != nil {
				t.Fatal(err)
			}
			steps = append(steps, signal["key"].(string))
		}
		if !slices.Equal(steps, []string{"K", "H"}) {
			t.Fatalf("forward steps = %v, want [K H]", steps)
		}
	})

	t.Run("one_link_fails_and_compensation_reopens_in_reverse", func(t *testing.T) {
		spec := closeSpec("K", "H", "M")
		spec.dropKey = "M"
		rig := newGroupRig(t, spec)
		for _, key := range spec.keys {
			rig.seedLink(key, "open", "SRE-40")
		}
		if err := rig.start("compensate"); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		if !rig.fireGroupTimer() || !rig.fireGroupTimer() {
			t.Fatal("two group waits did not expire")
		}
		for _, key := range spec.keys {
			if state, _ := rig.linkState(key); state != "open" {
				t.Errorf("link.%s state=%s after compensation", key, state)
			}
		}
		result := rig.callerResult("compensate")
		if result["outcome"] != "compensated" || result["failed_step"] != "M" || result["reason"] != "no_answer" {
			t.Fatalf("caller result = %+v", result)
		}
		if rig.countSuffix(":commit") != 0 || rig.count("aegis.ticket.closed") != 0 {
			t.Fatalf("commit occurred after failed group: %+v", rig.attempts)
		}
		// EFR-28 rule 4: compensation runs in reverse order, so undo reaches
		// link.H (step index 1) before link.K (step index 0). The order of the
		// message ids in the publication log proves it; counting each id once
		// would also pass a wrong K-then-H order.
		var undoOrder []string
		for _, publication := range rig.attempts {
			if strings.HasSuffix(publication.MsgID, ":undo") {
				undoOrder = append(undoOrder, publication.MsgID)
			}
		}
		if len(undoOrder) != 2 || !strings.HasSuffix(undoOrder[0], ":1:undo") || !strings.HasSuffix(undoOrder[1], ":0:undo") {
			t.Fatalf("reverse undo was not H then K: %v", undoOrder)
		}
	})

	t.Run("unanswered_undo_ends_compensation_failed", func(t *testing.T) {
		spec := closeSpec("K", "H", "M")
		spec.dropKey = "M"
		spec.dropUndo = "1"
		rig := newGroupRig(t, spec)
		for _, key := range spec.keys {
			rig.seedLink(key, "open", "SRE-40")
		}
		if err := rig.start("undo-timeout"); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		for range 4 {
			if !rig.fireGroupTimer() {
				break
			}
		}
		result := rig.callerResult("undo-timeout")
		if result["outcome"] != "compensation_failed" {
			t.Fatalf("caller result = %+v", result)
		}
		if state, _ := rig.linkState("H"); state != "closed" {
			t.Fatalf("unanswered undo link H state = %s, want held closed", state)
		}
		if state, _ := rig.linkState("K"); state != "open" {
			t.Fatalf("later undo was not attempted: K=%s", state)
		}
	})

	t.Run("relink_of_two_links_compensates_first", func(t *testing.T) {
		spec := commandSpec("relink", "A", "B")
		spec.overrideKey = "B"
		rig := newGroupRig(t, spec)
		rig.seedLink("A", "open", "SRE-12")
		rig.seedLink("B", "open", "SRE-12")
		if err := rig.start("relink"); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		if state, ticket := rig.linkState("A"); state != "open" || ticket != "SRE-12" {
			t.Fatalf("relink undo A = %s %s", state, ticket)
		}
		if result := rig.callerResult("relink"); result["outcome"] != "compensated" {
			t.Fatalf("caller result = %+v; data=%s; first=%s", result, dumpStore(rig.data, "link."), rig.attempts[0].Data)
		}
		if rig.countSuffix(":commit") != 0 {
			t.Fatal("relink committed after rejection")
		}
	})

	t.Run("close_write_failure_reopens_without_commit", func(t *testing.T) {
		spec := commandSpec("close", "K")
		spec.write = []string{"set_state"}
		spec.failWrite = map[string]bool{"set_state": true}
		rig := newGroupRig(t, spec)
		rig.seedLink("K", "open", "SRE-40")
		if err := rig.start("close-write"); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		if state, _ := rig.linkState("K"); state != "open" {
			t.Fatalf("K remained %s after final write failure", state)
		}
		result := rig.callerResult("close-write")
		if result["outcome"] != "compensated" || result["failed_step"] != "write" {
			t.Fatalf("caller result = %+v", result)
		}
		if rig.countSuffix(":commit") != 0 || rig.count("aegis.ticket.closed") != 0 {
			t.Fatal("close commit/event escaped failed write")
		}
	})

	t.Run("relink_write_failure_moves_both_back_and_stops_later_items", func(t *testing.T) {
		spec := commandSpec("relink", "A", "B")
		spec.write = []string{"link_issues", "set_state"}
		spec.failWrite = map[string]bool{"link_issues": true}
		rig := newGroupRig(t, spec)
		rig.seedLink("A", "open", "SRE-12")
		rig.seedLink("B", "open", "SRE-12")
		if err := rig.start("relink-write"); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"A", "B"} {
			if state, ticket := rig.linkState(key); state != "open" || ticket != "SRE-12" {
				t.Errorf("%s = %s %s after undo", key, state, ticket)
			}
		}
		if rig.count("aegis.cmd.youtrack.set_state") != 0 {
			t.Fatal("set_state ran after link_issues failed")
		}
		if result := rig.callerResult("relink-write"); result["outcome"] != "compensated" || result["failed_step"] != "write" {
			t.Fatalf("caller result = %+v", result)
		}
	})

	t.Run("written_item_is_reported_not_undone", func(t *testing.T) {
		spec := commandSpec("relink", "A")
		spec.write = []string{"link_issues", "set_state"}
		spec.failWrite = map[string]bool{"set_state": true}
		rig := newGroupRig(t, spec)
		rig.seedLink("A", "open", "SRE-12")
		if err := rig.start("partial-write"); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		result := rig.callerResult("partial-write")
		if result["outcome"] != "compensation_failed" || result["failed_step"] != "write" {
			t.Fatalf("caller result = %+v", result)
		}
		encoded, _ := json.Marshal(result["not_undone"])
		if !strings.Contains(string(encoded), "write:0") || !strings.Contains(string(encoded), "youtrack.link_issues") {
			t.Fatalf("not_undone = %s", encoded)
		}
	})

	t.Run("every_step_skipped_performs_no_write", func(t *testing.T) {
		spec := commandSpec("close", "K")
		spec.write = []string{"set_state"}
		rig := newGroupRig(t, spec)
		rig.seedLink("K", "closed", "SRE-40")
		if err := rig.start("skipped"); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		if result := rig.callerResult("skipped"); result["outcome"] != "skipped" {
			t.Fatalf("caller result = %+v", result)
		}
		if rig.count("aegis.cmd.youtrack.set_state") != 0 || rig.countSuffix(":commit") != 0 {
			t.Fatal("skipped group performed write or commit")
		}
	})
}

func TestTask91aHaltAndResume(t *testing.T) {
	t.Run("three_failures_halt_only_caller_and_resume_forces_reconciliation", func(t *testing.T) {
		spec := closeSpec("K", "M")
		spec.dropKey = "M"
		rig := newGroupRig(t, spec)
		rig.seedLink("K", "open", "SRE-40")
		rig.seedLink("M", "open", "SRE-40")
		for _, key := range []string{"one", "two", "three"} {
			if err := rig.start(key); err != nil {
				t.Fatal(err)
			}
			if err := rig.drain(); err != nil {
				t.Fatal(err)
			}
			if !rig.fireGroupTimer() || !rig.fireGroupTimer() {
				t.Fatal("group waits did not expire")
			}
		}
		if halt := rig.halt(); !halt.Halted || halt.Failures != 3 {
			t.Fatalf("halt = %+v", halt)
		}
		if err := rig.start("blocked"); !errors.Is(err, effectrt.ErrHalted) {
			t.Fatalf("fourth start error = %v, want ErrHalted", err)
		}
		// Another process type still handles alerts while closure is halted.
		alert := map[string]any{
			"schema_version": 2, "record": "record.Z", "alert": 0, "alertname": "OtherAlert",
			"status": "firing", "labels": map[string]any{"alertname": "OtherAlert"},
			"starts_at": "2026-11-24T00:00:00.000Z", "runbook_url": "", "externalURL": "http://am.example",
		}
		data, _ := json.Marshal(alert)
		if err := rig.deliver(effectrt.Publication{Subject: "aegis.alert", MsgID: "42", Data: data}); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		if rig.count("aegis.cmd.youtrack.create_issue") == 0 {
			t.Fatal("ticket path stopped with unrelated closure halt")
		}
		if err := effectrt.ResumeModule(context.Background(), rig.catalog, rig, rig.halts, "closure", "resume-test", effectrt.ForceValues{}); err != nil {
			t.Fatal(err)
		}
		if halt := rig.halt(); halt.Halted || halt.Failures != 0 {
			t.Fatalf("resume halt = %+v", halt)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		var request map[string]any
		for _, publication := range rig.attempts {
			if publication.Subject == "aegis.reconcile.request" && publication.MsgID == "rcnreq:op:resume-test" {
				if err := json.Unmarshal(publication.Data, &request); err != nil {
					t.Fatal(err)
				}
			}
		}
		if request["scope"] != "all" || request["mode"] != "force" || request["by"] != "resume:closure" || request["request_id"] != "resume-test" {
			t.Fatalf("resume request = %+v", request)
		}
		if err := rig.start("after-resume"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("committed_group_resets_consecutive_failures", func(t *testing.T) {
		spec := closeSpec("K")
		rig := newGroupRig(t, spec)
		rig.seedLink("K", "open", "SRE-40")
		rig.catalog.Create(context.Background(), "halt.closure", []byte(`{"failures":2,"halted":false,"last_op":"previous"}`))
		if err := rig.start("success"); err != nil {
			t.Fatal(err)
		}
		if err := rig.drain(); err != nil {
			t.Fatal(err)
		}
		if halt := rig.halt(); halt.Failures != 0 || halt.Halted {
			t.Fatalf("success did not reset halt counter: %+v", halt)
		}
	})
}
