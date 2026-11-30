package command

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// SubjectReconcile is the subject of the reconcile request that command.yaml
// publishes for /aegis check (CMD-19).
const SubjectReconcile = "aegis.reconcile.request"

func TestCMD01_ProcessType(t *testing.T) {
	t.Run("comment_hook", func(t *testing.T) {
		h := newCommandHarness(t)
		definition := h.engine.Definition()
		if definition.Name != "command" || definition.MaxSlots != 4 || definition.Lifetime.Open || definition.Record != nil {
			t.Fatalf("process type = %+v", definition)
		}
		if len(definition.Start) != 1 || definition.Start[0].Subject != "aegis.in.youtrack.comment" {
			t.Fatalf("start declarations = %+v", definition.Start)
		}
		for _, target := range []string{"youtrack.comment", "youtrack.set_state", "youtrack.link_issues", "store.get"} {
			found := false
			for _, declared := range definition.Targets {
				found = found || declared == target
			}
			if !found {
				t.Errorf("target %s is not declared", target)
			}
		}
		for _, declared := range definition.Targets {
			if declared == "aggregate" || strings.HasPrefix(declared, "telegram") {
				t.Fatalf("forbidden target %q", declared)
			}
		}
		h.comment(t, "8-123", "SRE-12", "ivanov", "/aegis check", "")
		request := h.publisher.pop(t, "aegis.reconcile.request")
		if request.MsgID != "rcnreq:cmd:yt:8-123" {
			t.Fatalf("request id = %q", request.MsgID)
		}
		// The root of comment 8-123 is yt:8-123; its pid is
		// sha256("command\nyt:8-123")[:16 bytes] in hex, computed once and
		// pasted, and the record lives at the default proc.command.<pid> key.
		const wantPID = "c4155d690b117bad2b5bb360b3346a2e"
		entry, err := h.proc.Get(context.Background(), "proc.command."+wantPID)
		if err != nil {
			t.Fatalf("command record at proc.command.%s: %v", wantPID, err)
		}
		var record effectrt.Record
		if err := json.Unmarshal(entry.Value, &record); err != nil {
			t.Fatal(err)
		}
		if record.Key != "yt:8-123" || record.PID != wantPID || record.Status != "completed" {
			t.Fatalf("command record = %+v", record)
		}
		if entries, _ := h.proc.List(context.Background(), "proc."); len(entries) != 1 {
			t.Fatalf("proc entries = %d, want only proc.command.%s", len(entries), wantPID)
		}
	})
}

func TestCMD02_DedupBySourceID(t *testing.T) {
	t.Run("hook_delivered_twice_by_two_ingress_replicas", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-123", "SRE-12", "ivanov", "/aegis check", "in:replica-a")
		if got := h.publisher.count("aegis.reconcile.request"); got != 1 {
			t.Fatalf("first requests = %d", got)
		}
		h.comment(t, "8-123", "SRE-12", "ivanov", "/aegis check", "in:replica-b")
		if got := h.publisher.count("aegis.reconcile.request"); got != 1 {
			t.Fatalf("duplicate ran command: requests = %d", got)
		}
		if got := h.publisher.count("aegis.cmd.store.get"); got != 0 {
			t.Fatalf("duplicate performed reads: %d", got)
		}
	})
	t.Run("hook_redelivered_after_record_vanished", func(t *testing.T) {
		h := newCommandHarness(t)
		h.oldComment(t, "8-old", h.clock.Add(-9*24*time.Hour), "/aegis check")
		requireNoCommandEffects(t, h)
		requireNoCommandRecord(t, h)
		if !strings.Contains(h.logs.String(), "declined:stale") {
			t.Fatalf("stale decline not logged: %s", h.logs.String())
		}
	})
	t.Run("pending_publication_replayed_before_duplicate_start", func(t *testing.T) {
		h := newCommandHarness(t)
		delivery := h.commentDelivery(t, "8-pending", "SRE-12", "ivanov", "/aegis check", "in:pending")
		h.publisher.failNextTopic = SubjectReconcile
		if err := h.engine.Handle(context.Background(), delivery); !errors.Is(err, errCommandTest) {
			t.Fatalf("initial pending flush error = %v", err)
		}
		if got := h.publisher.count(SubjectReconcile); got != 0 {
			t.Fatalf("failed publish captured %d requests", got)
		}
		before := h.record(t, "8-pending")
		pendingRequests := 0
		for _, item := range before.Pending {
			if item.Kind == "publish" && item.Subject == SubjectReconcile && item.MsgID == "rcnreq:cmd:yt:8-pending" {
				pendingRequests++
			}
		}
		if pendingRequests != 1 {
			t.Fatalf("durable pending work = %+v", before.Pending)
		}
		h.deliverMessage(t, delivery)
		request := h.publisher.pop(t, SubjectReconcile)
		if request.MsgID != "rcnreq:cmd:yt:8-pending" {
			t.Fatalf("replayed request id = %q", request.MsgID)
		}
		if after := h.record(t, "8-pending"); len(after.Pending) != 0 {
			t.Fatalf("pending work survived successful flush: %+v", after.Pending)
		}
		h.deliverMessage(t, delivery)
		if got := h.publisher.count(SubjectReconcile); got != 0 {
			t.Fatalf("terminal redelivery emitted %d more requests", got)
		}
	})
	t.Run("concurrent_replica_starts_run_once", func(t *testing.T) {
		h := newCommandHarness(t)
		const replicas = 12
		deliveries := make([]effectrt.Delivery, replicas)
		for i := range deliveries {
			deliveries[i] = h.commentDelivery(t, "8-concurrent", "SRE-12", "ivanov", "/aegis reopen", "in:concurrent:"+string(rune('a'+i)))
		}
		var wg sync.WaitGroup
		errs := make(chan error, replicas)
		for _, delivery := range deliveries {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := h.engine.Handle(context.Background(), delivery); err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Errorf("concurrent delivery: %v", err)
		}
		if got := h.record(t, "8-concurrent").Result["outcome"]; got != "rejected" {
			t.Fatalf("concurrent outcome = %#v", got)
		}
		if got := strings.Count(h.logs.String(), `"msg":"command rejected"`); got != 1 {
			t.Fatalf("command executed %d times; logs: %s", got, h.logs.String())
		}
		requireNoCommandEffects(t, h)
	})
}

func TestCMD03_OwnOutputLoopGuard(t *testing.T) {
	t.Run("aegis_reply_comes_back_as_hook", func(t *testing.T) {
		for _, tc := range []struct{ name, author, text string }{
			{"own_login", "aegis-bot", "/aegis close"},
			{"last_comment_marker", "ivanov", "snooze requested\nAegis-Comment-ID: v2:command:8-124"},
			{"last_comment_marker_crlf", "ivanov", "/aegis help\r\nAegis-Comment-ID: v2:command:8-124\r\n"},
			{"last_enrichment_marker", "ivanov", "enriched\nAegis-Enrichment-ID: v1:SRE-12:full"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := newCommandHarness(t)
				h.comment(t, "8-124", "SRE-12", tc.author, tc.text, "")
				requireNoCommandEffects(t, h)
				requireNoCommandRecord(t, h)
				if !strings.Contains(h.logs.String(), "declined:self") {
					t.Fatalf("self decline not logged: %s", h.logs.String())
				}
			})
		}
	})
	t.Run("human_quotes_an_aegis_comment", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-125", "SRE-12", "ivanov", "/aegis refresh\n> Aegis-Comment-ID: v2:command:8-124\n> end quote", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		_, enrich := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, enrich, map[string]any{"status": "running", "state": "open"})
		refresh := h.publisher.pop(t, "aegis.enrich.refresh")
		data := decodeCommandPublication(t, refresh)
		if data["ticket"] != "SRE-12" || data["by"] != "ivanov" {
			t.Fatalf("refresh = %+v", data)
		}
	})
}

func TestCMD04_StrictGrammar(t *testing.T) {
	t.Run("prose_mentioning_aegis", func(t *testing.T) {
		for _, text := range []string{"please /aegis refresh", " /aegis refresh", "/aegis@bot refresh", "/aegis help @bot", " /aegis rate_reset", "/aegis rate_reset ", "/aegis help ", "/aegis help\v"} {
			h := newCommandHarness(t)
			h.comment(t, "8-prose", "SRE-12", "ivanov", text, "")
			requireNoCommandEffects(t, h)
			requireNoCommandRecord(t, h)
			if !strings.Contains(h.logs.String(), "declined:not_command") {
				t.Fatalf("%q did not decline not_command: %s", text, h.logs.String())
			}
		}
	})
	t.Run("force_flag", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-force", "SRE-12", "ivanov", "/aegis check --force", "")
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.reconcile.request"))
		if data["scope"] != "all" || data["mode"] != "force" {
			t.Fatalf("forced check = %+v", data)
		}
	})
}

func TestCMD05_ClosedVerbSet(t *testing.T) {
	for _, tc := range []struct {
		name, text, reason string
	}{
		{"unknown_verb", "/aegis reopen", "unknown_verb"},
		{"bad_argument", "/aegis snooze 30d", "bad_argument"},
		{"no_rate_reset_verb", "/aegis rate_reset", "unknown_verb"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newCommandHarness(t)
			h.comment(t, "8-reject", "SRE-12", "ivanov", tc.text, "")
			requireNoCommandEffects(t, h)
			record := h.record(t, "8-reject")
			if record.Result["outcome"] != "rejected" || record.Result["reason"] != tc.reason {
				t.Fatalf("rejection result = %+v", record.Result)
			}
			if !strings.Contains(h.logs.String(), "command rejected") || strings.Contains(h.logs.String(), tc.text) {
				t.Fatalf("rejection audit is missing or leaks text: %s", h.logs.String())
			}
			if tc.name == "no_rate_reset_verb" && h.catalog != nil {
				// No limiter store is reachable from this module at all.
				if got := h.publisher.count("aegis.cmd.limiter.release"); got != 0 {
					t.Fatalf("rate reset reached limiter: %d", got)
				}
			}
		})
	}
}

func TestCMD06_Rights(t *testing.T) {
	t.Run("unlisted_author", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-denied", "SRE-12", "petrov", "/aegis snooze 2h", "")
		requireNoCommandEffects(t, h)
		record := h.record(t, "8-denied")
		if record.Result["outcome"] != "denied" || record.Result["reason"] != "allowlist" {
			t.Fatalf("denied result = %+v", record.Result)
		}
	})
	t.Run("status_for_anyone", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-status", "SRE-12", "petrov", "/aegis status", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		_, enrich := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, enrich, map[string]any{"status": "running", "state": "open"})
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if !strings.Contains(reply.Args["text"].(string), "link.H: episode 4868 -> SRE-12") || !strings.Contains(reply.Args["text"].(string), "enrichment: open") {
			t.Fatalf("status reply = %+v", reply.Args)
		}
	})
	t.Run("recreate_not_allowed_by_default", func(t *testing.T) {
		h := newCommandHarnessWithSettings(t, string(readCommandFile(t, commandSettingsPath)))
		h.comment(t, "8-recreate", "SRE-12", "ivanov", "/aegis recreate", "")
		requireNoCommandEffects(t, h)
		record := h.record(t, "8-recreate")
		if record.Result["outcome"] != "denied" {
			t.Fatalf("default recreate result = %+v", record.Result)
		}
		if got := h.publisher.count("aegis.sig.ticket"); got != 0 {
			t.Fatalf("retry_create was signalled: %d", got)
		}
	})
}

func TestCMD07_TicketBinding(t *testing.T) {
	t.Run("comment_binding", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-bind", "SRE-12", "ivanov", "/aegis snooze 2h", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.ticket.snooze"))
		if data["ticket"] != "SRE-12" || data["link"] != "link.H" || data["episode"] != "4868" {
			t.Fatalf("binding = %+v", data)
		}
	})
}

func TestCMD08_AegisTicketCheck(t *testing.T) {
	t.Run("foreign_ticket", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-foreign", "SRE-999", "ivanov", "/aegis refresh", "")
		_, index := h.publisher.popCommand(t, "store.get")
		if index.Args["key"] != "ticket.SRE-999" {
			t.Fatalf("index read = %+v", index.Args)
		}
		h.answerStore(t, index, nil)
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "not an aegis ticket" || h.publisher.count("aegis.enrich.refresh") != 0 {
			t.Fatalf("foreign reply/dispatch = %+v", reply.Args)
		}
	})
	t.Run("refresh_without_enrichment", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-no-enrich", "SRE-12", "ivanov", "/aegis refresh", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		_, enrich := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, enrich, nil)
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "enrichment not active" || h.publisher.count("aegis.enrich.refresh") != 0 {
			t.Fatalf("inactive refresh = %+v", reply.Args)
		}
	})
	t.Run("refresh_with_terminal_enrichment", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-terminal-enrich", "SRE-12", "ivanov", "/aegis refresh", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		_, enrich := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, enrich, map[string]any{"status": "completed", "state": "done"})
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "enrichment not active" || h.publisher.count("aegis.enrich.refresh") != 0 {
			t.Fatalf("terminal enrichment reply/dispatch = %+v", reply.Args)
		}
	})
	t.Run("reads_are_result_chained_in_index_order", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-chain", "SRE-12", "ivanov", "/aegis status", "")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.A", "links": []string{"link.A", "link.B"}})
		_, first := h.publisher.popCommand(t, "store.get")
		if first.Args["key"] != "link.A" || h.publisher.count("aegis.cmd.store.get") != 0 {
			t.Fatalf("first link read = %+v", first.Args)
		}
		h.answerStore(t, first, commandLinkValue("SRE-12", "42"))
		_, second := h.publisher.popCommand(t, "store.get")
		if second.Args["key"] != "link.B" {
			t.Fatalf("second link read = %+v", second.Args)
		}
		h.answerStore(t, second, commandLinkValue("SRE-12", "43"))
		_, enrich := h.publisher.popCommand(t, "store.get")
		if enrich.Args["bucket_alias"] != "proc" || enrich.Args["key"] != enrichRecordKeySRE12 {
			t.Fatalf("enrich read = %+v", enrich.Args)
		}
		h.answerStore(t, enrich, map[string]any{"status": "running", "state": "open"})
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		text := reply.Args["text"].(string)
		if !strings.Contains(text, "link.A: episode 42 -> SRE-12\nlink.B: episode 43 -> SRE-12") {
			t.Fatalf("status chains = %q", text)
		}
	})
	t.Run("status reads exactly the alert's link chain and nothing else (LNM-15)", func(t *testing.T) {
		h := newCommandHarness(t)
		// The alert AegisRoute maps to link.<H> open in episode 42 with SRE-12.
		// A second link of another alert exists in the bucket but is bound to
		// another ticket, so consulting it would cross the LNM-15 chain.
		peerHash := "peer" + strings.Repeat("p", 60)
		h.data.seed(t, "link."+peerHash, map[string]any{"state": "open", "ticket": "SRE-40", "episode": "43"})
		hash := strings.Repeat("a", 64)
		h.data.seed(t, "link."+hash, map[string]any{"state": "open", "ticket": "SRE-12", "episode": "42"})
		h.comment(t, "8-lnm15", "SRE-12", "ivanov", "/aegis status", "")
		var readKeys []string
		nextRead := func() effectrt.Command {
			t.Helper()
			_, command := h.publisher.popCommand(t, "store.get")
			readKeys = append(readKeys, command.Args["key"].(string))
			return command
		}
		index := nextRead()
		if index.Args["key"] != "ticket.SRE-12" {
			t.Fatalf("chain did not start at the ticket index: %+v", index.Args)
		}
		h.answerStore(t, index, map[string]any{"link": "link." + hash, "links": []string{"link." + hash}})
		link := nextRead()
		if link.Args["key"] != "link."+hash {
			t.Fatalf("chain did not follow the index to the alert's link: %+v", link.Args)
		}
		h.answerStore(t, link, commandLinkValue("SRE-12", "42"))
		enrich := nextRead()
		if enrich.Args["bucket_alias"] != "proc" || enrich.Args["key"] != enrichRecordKeySRE12 {
			t.Fatalf("chain did not end at the ticket's enrichment record: %+v", enrich.Args)
		}
		h.answerStore(t, enrich, map[string]any{"status": "running", "state": "open"})
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if text := reply.Args["text"].(string); !strings.Contains(text, "link."+hash+": episode 42 -> SRE-12") {
			t.Fatalf("status reply does not report the chain: %q", text)
		}
		// Exactly the chain was read: ticket index -> the alert's link (its
		// episode and ticket) -> the enrichment record; the peer link of
		// another alert was never consulted.
		want := []string{"ticket.SRE-12", "link." + hash, enrichRecordKeySRE12}
		if !reflect.DeepEqual(readKeys, want) {
			t.Fatalf("store.get keys = %v, want exactly %v", readKeys, want)
		}
		if got := h.publisher.count("aegis.cmd.store.get"); got != 0 {
			t.Fatalf("%d store reads were issued outside the chain", got)
		}
	})
	t.Run("no_open_link_carries_ticket", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-not-current", "SRE-12", "ivanov", "/aegis snooze 2h", "")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.H", "links": []string{"link.H"}})
		_, link := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, link, commandLinkValue("SRE-40", "42"))
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "not the current ticket" || h.publisher.count("aegis.ticket.snooze") != 0 {
			t.Fatalf("not-current reply/dispatch = %+v", reply.Args)
		}
	})
	t.Run("close_with_no_listed_open_link", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-no-open", "SRE-12", "ivanov", "/aegis close", "")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.H", "links": []string{"link.H"}})
		_, link := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, link, map[string]any{"state": "closed", "ticket": "SRE-12", "episode": "42"})
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "link not open" || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatalf("no-open reply/dispatch = %+v", reply.Args)
		}
	})
}

func TestCMD09_Dispatch(t *testing.T) {
	t.Run("snooze_dispatch", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-123", "SRE-12", "ivanov", "/aegis snooze 2h", "in:hook-original")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		publication := h.publisher.pop(t, "aegis.ticket.snooze")
		data := decodeCommandPublication(t, publication)
		wantID := "sig:" + pidComment8123 + ":in:hook-original:0"
		if publication.MsgID != wantID || data["ticket"] != "SRE-12" || data["link"] != "link.H" || data["episode"] != "4868" || data["by"] != "ivanov" {
			t.Fatalf("snooze publication = %s %+v", publication.MsgID, data)
		}
		// accepted at 2026-11-24T01:00:00Z (1795482000000) + 2h.
		if data["until"] != float64(1795489200000) {
			t.Fatalf("snooze until = %#v", data["until"])
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "snooze requested" || reply.Args["marker"] != "v2:command:8-123" || reply.Args["marker_kind"] != "Comment" {
			t.Fatalf("snooze reply = %+v", reply.Args)
		}
	})
	t.Run("recreate_dispatch", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-retry", "SRE-12", "ivanov", "/aegis recreate", "in:retry-hook")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		publication := h.publisher.pop(t, "aegis.sig.ticket")
		data := decodeCommandPublication(t, publication)
		if data["signal"] != "retry_create" || data["from"] != "command" || data["by"] != "ivanov" || data["key"] != "H:4868" || len(data) != 4 {
			t.Fatalf("retry_create = %+v", data)
		}
		// sha256("command\nyt:8-retry")[:32 hex], computed once and pasted.
		if publication.MsgID != "sig:8508368147fe964c51be0de8449c6193:in:retry-hook:0" {
			t.Fatalf("retry id = %q", publication.MsgID)
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "recreate request accepted" {
			t.Fatalf("retry reply = %+v", reply.Args)
		}
	})
	t.Run("unsnooze_uses_zero", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-unsnooze", "SRE-12", "ivanov", "/aegis unsnooze", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.ticket.snooze"))
		if data["until"] != float64(0) && data["until"] != 0 {
			t.Fatalf("unsnooze until = %#v", data["until"])
		}
	})
	t.Run("one_signal_per_current_link", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-multi", "SRE-12", "ivanov", "/aegis snooze 2h", "in:multi-hook")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.A", "links": []string{"link.A", "link.B"}})
		_, first := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, first, commandLinkValue("SRE-12", "42"))
		_, second := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, second, commandLinkValue("SRE-12", "43"))
		// sha256("command\nyt:8-multi")[:32 hex], computed once and pasted.
		for i, expected := range []struct{ link, episode, msgID string }{
			{"link.A", "42", "sig:6d659fbbf6acae28cc83f5d92e0b3451:in:multi-hook:0"},
			{"link.B", "43", "sig:6d659fbbf6acae28cc83f5d92e0b3451:in:multi-hook:1"},
		} {
			publication := h.publisher.pop(t, "aegis.ticket.snooze")
			data := decodeCommandPublication(t, publication)
			want := map[string]any{"ticket": "SRE-12", "link": expected.link, "episode": expected.episode, "until": float64(1795489200000), "by": "ivanov"}
			if !reflect.DeepEqual(data, want) {
				t.Fatalf("signal %d = %+v, want %+v", i, data, want)
			}
			if publication.MsgID != expected.msgID {
				t.Fatalf("signal %d id = %q, want %q", i, publication.MsgID, expected.msgID)
			}
		}
		if got := h.publisher.count("aegis.ticket.snooze"); got != 0 {
			t.Fatalf("extra snooze signals: %d", got)
		}
	})
}

func TestCMD10_ReplyThroughEffectors(t *testing.T) {
	t.Run("reply_fails", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-reply-fail", "SRE-12", "ivanov", "/aegis snooze 2h", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		if got := h.publisher.count("aegis.ticket.snooze"); got != 1 {
			t.Fatalf("snooze was not emitted: %d", got)
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		h.answer(t, reply, "failed", nil, commandTestError("permanent", "http_4xx"))
		if got := h.publisher.count("aegis.ticket.snooze"); got != 1 {
			t.Fatalf("reply failure undid snooze: %d", got)
		}
		if got := h.publisher.count("aegis.sig.link"); got != 0 {
			t.Fatalf("reply failure sent compensating link signals: %d", got)
		}
		if !strings.Contains(h.logs.String(), "reply failed") {
			t.Fatalf("reply failure not logged: %s", h.logs.String())
		}
		if got := h.record(t, "8-reply-fail").Result["outcome"]; got != "reply_failed" {
			t.Fatalf("reply result = %#v", got)
		}
	})
}

func TestCMD11_WaitingReaction(t *testing.T) {
	t.Run("youtrack_limited", func(t *testing.T) {
		for _, tc := range []struct {
			name, finalStatus string
		}{{"expired", "expired"}, {"expired_class", "failed"}} {
			t.Run(tc.name, func(t *testing.T) {
				h := newCommandHarness(t)
				h.comment(t, "8-wait", "SRE-12", "ivanov", "/aegis help", "")
				_, reply := h.publisher.popCommand(t, "youtrack.comment")
				before := h.record(t, "8-wait")
				deadline := before.Slots["reply"].Deadline
				generation := before.Slots["reply"].Gen
				notAfter := reply.NotAfter
				h.waiting(t, reply, h.clock.Add(15*time.Minute))
				after := h.record(t, "8-wait")
				slot := after.Slots["reply"]
				if slot.Status != "armed" || slot.Gen != generation || !slot.Deadline.Equal(deadline) || reply.NotAfter != notAfter || slot.Waiting["beyond_deadline"] != true {
					t.Fatalf("waiting changed slot = %+v", slot)
				}
				if got := h.publisher.count("aegis.cmd.youtrack.comment"); got != 0 {
					t.Fatalf("waiting armed another reply: %d", got)
				}
				h.answer(t, reply, tc.finalStatus, nil, commandTestError("expired", "wait_exceeds_deadline"))
				if got := h.record(t, "8-wait").Result["outcome"]; got != "reply_skipped" {
					t.Fatalf("wait result = %#v", got)
				}
			})
		}
	})
}

func TestCMD12_CostBoundedByTarget(t *testing.T) {
	t.Run("repeated_check", func(t *testing.T) {
		h := newCommandHarness(t)
		gateDefinition, err := effectrt.ParseDefinition(readCommandFile(t, "../../../procedures/processes/reconcile_gate.yaml"), "reconcile_gate.yaml")
		if err != nil {
			t.Fatal(err)
		}
		var gateSettings any
		if err := json.Unmarshal(readCommandFile(t, "../../../procedures/settings/reconcile.yaml"), &gateSettings); err != nil {
			t.Fatal(err)
		}
		gateDefinition.Settings = gateSettings
		gate, err := effectrt.New(gateDefinition, effectrt.Dependencies{
			Proc: newCommandMemoryStore(), Publisher: h.publisher, Scheduler: h.scheduler,
			Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
				return effectrt.TargetResolution{Status: "available"}, nil
			}),
			Clock:  func() time.Time { return *h.clock },
			Logger: slog.New(slog.NewJSONHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"8-check-1", "8-check-2"} {
			h.comment(t, id, "SRE-12", "ivanov", "/aegis check", "")
			publication := h.publisher.pop(t, "aegis.reconcile.request")
			data := decodeCommandPublication(t, publication)
			if data["reply_to"].(map[string]any)["comment_id"] != id {
				t.Fatalf("check reply routing = %+v", data)
			}
			if err := gate.Handle(context.Background(), effectrt.Delivery{
				Type: "reconcile_gate", Subject: publication.Subject, Data: publication.Data,
				MsgID: publication.MsgID, StreamTime: *h.clock,
			}); err != nil {
				t.Fatalf("gate handle %s: %v", id, err)
			}
		}
		if got := h.publisher.count("aegis.reconcile.run"); got != 1 {
			t.Fatalf("repeated check started %d runs, want one", got)
		}
		_, gateReply := h.publisher.popCommand(t, "youtrack.comment")
		if gateReply.Args["issue"] != "SRE-12" || !strings.Contains(gateReply.Args["text"].(string), "already_running") {
			t.Fatalf("gate did not decline second check: %+v", gateReply.Args)
		}
		if !strings.Contains(gateReply.Args["marker"].(string), "v2:reconcile_gate:") {
			t.Fatalf("second reply is not gate-owned: %+v", gateReply.Args)
		}
		first := h.record(t, "8-check-1")
		second := h.record(t, "8-check-2")
		if first.Data["author"] != second.Data["author"] || first.PID == second.PID {
			t.Fatalf("unexpected per-author gate/counter in command: %s %s", first.PID, second.PID)
		}
	})
}

func TestCMD13_TelegramOutOfChange(t *testing.T) {
	t.Run("telegram_start_subject_declared", func(t *testing.T) {
		definition := loadCommandEngineDefinition(t, commandSettingsWithAllow(t))
		for _, trigger := range append(append([]effectrt.Trigger{}, definition.Start...), definition.Signals...) {
			if strings.Contains(trigger.Subject, "telegram") {
				t.Fatalf("telegram subject declared: %s", trigger.Subject)
			}
		}
		// A definition that declares a Telegram start subject fails the load.
		raw := readCommandFile(t, commandProcessPath)
		declared := strings.Replace(string(raw), "aegis.in.youtrack.comment", "aegis.in.telegram.comment", 1)
		if declared == string(raw) {
			t.Fatal("command.yaml has no youtrack start subject to replace")
		}
		dir := commandTestDir(t, commandSettingsWithAllow(t))
		if err := os.WriteFile(dir+"/processes/command.yaml", []byte(declared), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{
			Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
				return effectrt.TargetResolution{Status: "available"}, nil
			}),
		})
		if err == nil || !strings.Contains(err.Error(), "aegis.in.telegram.comment") {
			t.Fatalf("telegram start subject load error = %v", err)
		}
	})
	t.Run("telegram_hook_path_absent", func(t *testing.T) {
		h := newCommandHarness(t)
		raw, err := json.Marshal(map[string]any{"body": map[string]any{}})
		if err != nil {
			t.Fatal(err)
		}
		err = h.engine.Handle(context.Background(), effectrt.Delivery{
			Type: "command", Subject: "aegis.in.telegram.comment", Data: raw, MsgID: "telegram:1", StreamTime: *h.clock,
		})
		if !errors.Is(err, effectrt.ErrNotProcessEvent) {
			t.Fatalf("telegram delivery error = %v, want ErrNotProcessEvent", err)
		}
		if len(h.proc.entries) != 0 {
			t.Fatalf("telegram wrote command records: %+v", h.proc.entries)
		}
	})
}

func TestCMD14_AuditRecords(t *testing.T) {
	t.Run("accepted", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-audit", "SRE-12", "ivanov", "/aegis check", "")
		if got := strings.Count(h.logs.String(), `"msg":"command accepted"`); got != 1 {
			t.Fatalf("accepted outcome count = %d; logs: %s", got, h.logs.String())
		}
		record := h.record(t, "8-audit")
		for key, want := range map[string]any{"source": "youtrack", "key": "yt:8-audit", "verb": "check", "author": "ivanov", "ticket": "SRE-12"} {
			if record.Data[key] != want {
				t.Errorf("audit %s = %#v, want %#v", key, record.Data[key], want)
			}
		}
	})
	t.Run("unknown_verb_recorded_with_reason", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-audit-reject", "SRE-12", "ivanov", "/aegis reopen", "")
		if got := strings.Count(h.logs.String(), `"msg":"command rejected"`); got != 1 || strings.Contains(h.logs.String(), "/aegis reopen") {
			t.Fatalf("rejected audit count/leak = %d; logs: %s", got, h.logs.String())
		}
		record := h.record(t, "8-audit-reject")
		if record.Result["outcome"] != "rejected" || record.Result["reason"] != "unknown_verb" {
			t.Fatalf("audit result = %+v", record.Result)
		}
		encoded, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(encoded), "/aegis reopen") {
			t.Fatalf("command record retained full text: %s", encoded)
		}
	})
	// The operator command metric (OBS-10) is derived in cmd/aegis from the
	// domain outcome the real engine reports for the start transition; these
	// are the exact outcomes it reports.
	t.Run("metric_outcomes", func(t *testing.T) {
		for _, tc := range []struct {
			name, text, author string
			want               effectrt.DomainOutcome
		}{
			{"accepted", "/aegis snooze 2h", "ivanov", effectrt.DomainOutcome{Outcome: "command accepted", Data: map[string]any{"verb": "snooze"}}},
			{"unknown", "/aegis reopen", "ivanov", effectrt.DomainOutcome{Outcome: "command rejected", Note: "unknown_verb", Data: map[string]any{"verb": "reopen"}}},
			{"bad_argument", "/aegis snooze 30d", "ivanov", effectrt.DomainOutcome{Outcome: "command rejected", Note: "bad_argument", Data: map[string]any{"verb": "snooze"}}},
			{"denied", "/aegis close", "petrov", effectrt.DomainOutcome{Outcome: "command denied", Note: "allowlist", Data: map[string]any{"verb": "close"}}},
			{"declined", "please /aegis refresh", "ivanov", effectrt.DomainOutcome{Decline: "not_command"}},
			{"rate_reset", "/aegis rate_reset", "ivanov", effectrt.DomainOutcome{Outcome: "command rejected", Note: "unknown_verb", Data: map[string]any{"verb": "rate_reset"}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := newCommandHarness(t)
				h.comment(t, "8-metric", "SRE-12", tc.author, tc.text, "")
				outcomes := h.outcomes.all()
				if len(outcomes) == 0 {
					t.Fatal("engine reported no domain outcome")
				}
				got := outcomes[0]
				if got.Outcome != tc.want.Outcome || got.Note != tc.want.Note || got.Decline != tc.want.Decline {
					t.Fatalf("domain outcome = %q/%q/%q, want %q/%q/%q", got.Outcome, got.Note, got.Decline, tc.want.Outcome, tc.want.Note, tc.want.Decline)
				}
				if tc.want.Data != nil && got.Data["verb"] != tc.want.Data["verb"] {
					t.Fatalf("domain outcome verb = %#v, want %#v", got.Data["verb"], tc.want.Data["verb"])
				}
			})
		}
	})
}

func TestCMD15_Settings(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"unknown_verb_in_settings", func(doc map[string]any) {
			doc["verbs"].(map[string]any)["rate_reset"] = map[string]any{"allow": []any{"*"}}
		}},
		{"state_not_writable", func(doc map[string]any) { doc["close"].(map[string]any)["state"] = "Fixed" }},
		{"reply_unknown_forbidden", func(doc map[string]any) { doc["reply_unknown"] = true }},
		{"reply_denied_forbidden", func(doc map[string]any) { doc["reply_denied"] = true }},
		{"telegram_forbidden", func(doc map[string]any) { doc["telegram"] = map[string]any{"enabled": true} }},
		{"max_age_below_minimum", func(doc map[string]any) { doc["max_age"] = 59 }},
		{"reply_wait_above_maximum", func(doc map[string]any) { doc["reply_max_wait"] = 86401 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var document map[string]any
			if err := json.Unmarshal(readCommandFile(t, commandSettingsPath), &document); err != nil {
				t.Fatal(err)
			}
			tc.mutate(document)
			encoded, err := json.Marshal(document)
			if err != nil {
				t.Fatal(err)
			}
			loaded, err := effectrt.LoadDefinitions(commandTestDir(t, string(encoded)), effectrt.LoadOptions{})
			if err != nil {
				t.Fatalf("definition failure was not host-local: %v", err)
			}
			if reason, disabled := loaded.Disabled["command"]; !disabled || !strings.Contains(reason, "settings:") {
				t.Fatalf("invalid settings accepted: %+v", loaded.Disabled)
			}
		})
	}
}

// commandSettingsWithWrites returns the harness settings with the CMD-15
// write settings replaced, so a forced check can be shown to carry the loaded
// values rather than the shipped defaults.
func commandSettingsWithWrites(t *testing.T, closeState, relinkState, linkType string) string {
	t.Helper()
	var document map[string]any
	if err := json.Unmarshal([]byte(commandSettingsWithAllow(t)), &document); err != nil {
		t.Fatal(err)
	}
	document["close"] = map[string]any{"state": closeState}
	document["relink"] = map[string]any{"state": relinkState, "link_type": linkType}
	encoded, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

// requireForceMembers asserts the P-32 force-request members close_state,
// relink_state and relink_link_type: present with the literal values for a
// forced check, present and null for a report-only check.
func requireForceMembers(t *testing.T, data map[string]any, closeState, relinkState, linkType any) {
	t.Helper()
	for member, want := range map[string]any{"close_state": closeState, "relink_state": relinkState, "relink_link_type": linkType} {
		got, present := data[member]
		if !present || got != want {
			t.Errorf("reconcile request %s = %#v (present %v), want %#v", member, got, present, want)
		}
	}
}

func TestCMD19_CheckAndForce(t *testing.T) {
	t.Run("plain_check_reports", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-plain", "SRE-12", "ivanov", "/aegis check", "")
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.reconcile.request"))
		if data["scope"] != "all" || data["mode"] != "report" {
			t.Fatalf("plain check = %+v", data)
		}
		if _, exists := data["repair"]; exists {
			t.Fatalf("plain check requested repair: %+v", data)
		}
		requireForceMembers(t, data, nil, nil, nil)
	})
	t.Run("plain_check_all_reports", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-plain-all", "SRE-12", "ivanov", "/aegis check all", "")
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.reconcile.request"))
		if data["scope"] != "all" || data["mode"] != "report" {
			t.Fatalf("plain check all = %+v", data)
		}
		requireForceMembers(t, data, nil, nil, nil)
	})
	t.Run("plain_scoped_check_reports", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-plain-scope", "SRE-12", "ivanov", "/aegis check SRE-12", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		publication := h.publisher.pop(t, "aegis.reconcile.request")
		data := decodeCommandPublication(t, publication)
		if publication.MsgID != "rcnreq:cmd:yt:8-plain-scope" || data["scope"] != "SRE-12" || data["mode"] != "report" || data["by"] != "ivanov" {
			t.Fatalf("plain scoped check = %s %+v", publication.MsgID, data)
		}
		requireForceMembers(t, data, nil, nil, nil)
	})
	t.Run("forced_check_repairs", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-forced-scope", "SRE-12", "ivanov", "/aegis check SRE-12 --force", "")
		h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
		publication := h.publisher.pop(t, "aegis.reconcile.request")
		data := decodeCommandPublication(t, publication)
		if data["scope"] != "SRE-12" || data["mode"] != "force" {
			t.Fatalf("forced scoped check = %+v", data)
		}
		if publication.MsgID != "rcnreq:cmd:yt:8-forced-scope" || data["by"] != "ivanov" {
			t.Fatalf("forced scoped check identity = %s %+v", publication.MsgID, data)
		}
		replyTo, _ := data["reply_to"].(map[string]any)
		if !reflect.DeepEqual(replyTo, map[string]any{"source": "youtrack", "issue": "SRE-12", "comment_id": "8-forced-scope"}) {
			t.Fatalf("forced scoped reply_to = %#v", data["reply_to"])
		}
		// The harness loads the shipped settings/commands.yaml write values.
		requireForceMembers(t, data, "Done", "Duplicate", "duplicates")
	})
	t.Run("forced_all_check_repairs", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-forced-all", "SRE-12", "ivanov", "/aegis check --force", "")
		publication := h.publisher.pop(t, "aegis.reconcile.request")
		data := decodeCommandPublication(t, publication)
		if publication.MsgID != "rcnreq:cmd:yt:8-forced-all" || data["scope"] != "all" || data["mode"] != "force" || data["by"] != "ivanov" {
			t.Fatalf("forced all check = %s %+v", publication.MsgID, data)
		}
		requireForceMembers(t, data, "Done", "Duplicate", "duplicates")
	})
	t.Run("forced_check_all_explicit_repairs", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-forced-all-explicit", "SRE-12", "ivanov", "/aegis check all --force", "")
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.reconcile.request"))
		if data["scope"] != "all" || data["mode"] != "force" {
			t.Fatalf("forced explicit all check = %+v", data)
		}
		requireForceMembers(t, data, "Done", "Duplicate", "duplicates")
	})
	t.Run("forced_checks_carry_configured_write_settings", func(t *testing.T) {
		settings := commandSettingsWithWrites(t, "Duplicate", "Done", "Relates")
		t.Run("scope_all", func(t *testing.T) {
			h := newCommandHarnessWithSettings(t, settings)
			h.comment(t, "8-forced-all-custom", "SRE-12", "ivanov", "/aegis check --force", "")
			data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.reconcile.request"))
			requireForceMembers(t, data, "Duplicate", "Done", "Relates")
		})
		t.Run("scoped", func(t *testing.T) {
			h := newCommandHarnessWithSettings(t, settings)
			h.comment(t, "8-forced-scope-custom", "SRE-12", "ivanov", "/aegis check SRE-12 --force", "")
			h.finishIndexAndOneLink(t, "SRE-12", "H", "4868")
			data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.reconcile.request"))
			requireForceMembers(t, data, "Duplicate", "Done", "Relates")
		})
	})
	t.Run("force_by_unlisted_author", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-force-denied", "SRE-12", "petrov", "/aegis check --force", "")
		requireNoCommandEffects(t, h)
	})
}

func TestCMD20_EditedCommentDoesNotRunAgain(t *testing.T) {
	t.Run("typo_corrected_by_edit", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-edit", "SRE-12", "ivanov", "/aegis snoze 2h", "in:edit-original")
		if got := h.record(t, "8-edit").Result["outcome"]; got != "rejected" {
			t.Fatalf("typo outcome = %#v", got)
		}
		h.publisher.reset()
		h.comment(t, "8-edit", "SRE-12", "ivanov", "/aegis snooze 2h", "in:edit-corrected")
		requireNoCommandEffects(t, h)
		if got := h.publisher.count("aegis.ticket.snooze"); got != 0 {
			t.Fatalf("edited comment reran snooze: %d", got)
		}
	})
}
