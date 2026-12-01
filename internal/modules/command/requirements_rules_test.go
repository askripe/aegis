package command

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// Literal identities used by the real-engine tests of this package. Each was
// computed once from the fixed test input and pasted; no test re-computes a
// key or pid formula.
const (
	// pid of root yt:8-123: sha256("command\nyt:8-123"), first 32 hex chars.
	pidComment8123 = "c4155d690b117bad2b5bb360b3346a2e"
	// proc record of the enrich process of OPS-12:
	// "proc.enrich." + sha256("enrich\nOPS-12"), first 32 hex chars.
	enrichRecordKeyOPS12 = "proc.enrich.58ea9ea11c8d883a8b83ffa5b19d4026"
	// The CMD-4 help reply text of the shipped command.yaml.
	commandHelpText = "help: status, refresh, snooze <dur>, unsnooze, check [scope] [--force], recreate, close, relink <ticket>"
)

// commandSettingsWithVerbs returns the shipped settings with the given verb
// allowlists replaced; every other verb keeps its shipped allowlist.
func commandSettingsWithVerbs(t *testing.T, allow map[string][]any) string {
	t.Helper()
	var document map[string]any
	if err := json.Unmarshal(readCommandFile(t, commandSettingsPath), &document); err != nil {
		t.Fatal(err)
	}
	verbs := document["verbs"].(map[string]any)
	for verb, logins := range allow {
		verbs[verb].(map[string]any)["allow"] = logins
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func requireCommandResult(t *testing.T, h *commandHarness, commentID string, want map[string]any) {
	t.Helper()
	record := h.record(t, commentID)
	if !reflect.DeepEqual(record.Result, want) {
		t.Fatalf("command result = %#v, want %#v", record.Result, want)
	}
}

// TestCMD05_VerbArgumentRules drives every closed-verb and per-verb argument
// rule of CMD-5 through the shipped command.yaml: unknown verbs and bad
// arguments end rejected with their reason, no dispatch and no reply.
func TestCMD05_VerbArgumentRules(t *testing.T) {
	for _, tc := range []struct{ text, reason string }{
		{"/aegis reopen", "unknown_verb"},
		{"/aegis snoze 2h", "unknown_verb"},
		{"/aegis telegram", "unknown_verb"},
		{"/aegis help now", "bad_argument"},
		{"/aegis status OPS-12", "bad_argument"},
		{"/aegis refresh --force", "bad_argument"},
		{"/aegis unsnooze 2h", "bad_argument"},
		{"/aegis recreate OPS-12", "bad_argument"},
		{"/aegis close OPS-40", "bad_argument"},
		{"/aegis snooze", "bad_argument"},
		{"/aegis snooze 2h now", "bad_argument"},
		{"/aegis check all all", "bad_argument"},
		{"/aegis check OPS-12 all", "bad_argument"},
		{"/aegis check --force OPS-12", "bad_argument"},
		{"/aegis check --force --force", "bad_argument"},
		{"/aegis check sre-12", "bad_argument"},
		{"/aegis check unknown", "bad_argument"},
		{"/aegis check OPS-12 --force extra", "bad_argument"},
		{"/aegis relink", "bad_argument"},
		{"/aegis relink OPS-12", "bad_argument"},
		{"/aegis relink OPS-40 OPS-41", "bad_argument"},
		{"/aegis relink A-1", "bad_argument"},
		{"/aegis relink sre-40", "bad_argument"},
	} {
		t.Run(tc.text, func(t *testing.T) {
			h := newCommandHarness(t)
			h.comment(t, "8-rule", "OPS-12", "ivanov", tc.text, "")
			requireNoCommandEffects(t, h)
			requireCommandResult(t, h, "8-rule", map[string]any{"outcome": "rejected", "reason": tc.reason})
		})
	}
	t.Run("relink_keeps_comment_binding", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-relink-bind", "OPS-12", "ivanov", "/aegis relink OPS-40", "")
		_, index := h.publisher.popCommand(t, "store.get")
		if index.Args["key"] != "ticket.OPS-12" {
			t.Fatalf("relink read the target's index: %+v", index.Args)
		}
		record := h.record(t, "8-relink-bind")
		if record.Data["ticket"] != "OPS-12" || !reflect.DeepEqual(record.Data["args"], []any{"OPS-40"}) {
			t.Fatalf("relink binding = ticket %#v args %#v", record.Data["ticket"], record.Data["args"])
		}
	})
}

// TestCMD09_SnoozeDurationBounds drives the CMD-5 snooze duration rule of the
// shipped command.yaml: one to three digits and m/h/d, 15 minutes through
// seven days inclusive. Accepted durations are asserted by the literal until
// of the dispatched signal (the harness accepts at 2026-11-24T01:00:00Z,
// 1795482000000 ms).
func TestCMD09_SnoozeDurationBounds(t *testing.T) {
	for _, tc := range []struct {
		arg   string
		until float64
	}{
		{"15m", 1795482900000},
		{"015m", 1795482900000},
		{"999m", 1795541940000},
		{"1h", 1795485600000},
		{"168h", 1796086800000},
		{"1d", 1795568400000},
		{"7d", 1796086800000},
	} {
		t.Run("accept_"+tc.arg, func(t *testing.T) {
			h := newCommandHarness(t)
			h.comment(t, "8-dur", "OPS-12", "ivanov", "/aegis snooze "+tc.arg, "")
			h.finishIndexAndOneLink(t, "OPS-12", "H", "4868")
			data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.ticket.snooze"))
			if data["until"] != tc.until {
				t.Fatalf("snooze %s until = %#v, want %.0f", tc.arg, data["until"], tc.until)
			}
		})
	}
	for _, arg := range []string{"0m", "14m", "000m", "169h", "8d", "30d", "1000m", "1w", "1.5h", "-1h", "15M", "0d", "0h"} {
		t.Run("reject_"+arg, func(t *testing.T) {
			h := newCommandHarness(t)
			h.comment(t, "8-dur", "OPS-12", "ivanov", "/aegis snooze "+arg, "")
			requireNoCommandEffects(t, h)
			requireCommandResult(t, h, "8-dur", map[string]any{"outcome": "rejected", "reason": "bad_argument"})
		})
	}
	// Characters outside the CMD-4 argument alphabet and a doubled space are
	// not commands at all.
	for _, text := range []string{"/aegis snooze +1h", "/aegis snooze  15m"} {
		t.Run("not_command_"+text, func(t *testing.T) {
			h := newCommandHarness(t)
			h.comment(t, "8-dur", "OPS-12", "ivanov", text, "")
			requireNoCommandEffects(t, h)
			requireNoCommandRecord(t, h)
			if !strings.Contains(h.logs.String(), "declined:not_command") {
				t.Fatalf("%q was not declined as not_command: %s", text, h.logs.String())
			}
		})
	}
}

// TestCMD03_OwnOutputMarkerIsExactAndLast covers the CMD-3 loop guard of the
// shipped command.yaml beyond TestCMD03_OwnOutputLoopGuard: the marker is
// recognised only exactly and only on the last non-empty line, and an empty
// own login never matches.
func TestCMD03_OwnOutputMarkerIsExactAndLast(t *testing.T) {
	t.Run("marker_on_last_non_empty_line", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-own", "OPS-12", "ivanov", "/aegis help\nAegis-Comment-ID: v2:command:8-124\n\n   \n", "")
		requireNoCommandEffects(t, h)
		requireNoCommandRecord(t, h)
		if !strings.Contains(h.logs.String(), "declined:self") {
			t.Fatalf("self decline not logged: %s", h.logs.String())
		}
	})
	for _, tc := range []struct{ name, text string }{
		{"invalid_marker_value", "/aegis help\nAegis-Comment-ID: invalid"},
		{"lowercase_marker_name", "/aegis help\naegis-comment-id: v2:command:8-124"},
		{"issue_marker_is_not_output", "/aegis help\nAegis-Issue-ID: aegis2iabc"},
		{"marker_not_on_last_line", "/aegis help\nAegis-Comment-ID: v2:command:8-124\nthanks"},
		{"quoted_marker", "/aegis help\n> Aegis-Comment-ID: v2:command:8-124"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newCommandHarness(t)
			h.comment(t, "8-human", "OPS-12", "ivanov", tc.text, "")
			_, reply := h.publisher.popCommand(t, "youtrack.comment")
			if reply.Args["text"] != commandHelpText {
				t.Fatalf("help reply = %+v", reply.Args)
			}
			if strings.Contains(h.logs.String(), "declined:self") {
				t.Fatalf("human text declined as own output: %s", h.logs.String())
			}
		})
	}
	t.Run("empty_own_login_matches_no_author", func(t *testing.T) {
		// The shipped settings have self.youtrack_login "".
		h := newCommandHarnessWithSettings(t, string(readCommandFile(t, commandSettingsPath)))
		for _, author := range []string{"", "aegis-bot"} {
			h.comment(t, "8-login-"+author, "OPS-12", author, "/aegis help", "")
			_, reply := h.publisher.popCommand(t, "youtrack.comment")
			if reply.Args["text"] != commandHelpText {
				t.Fatalf("author %q help reply = %+v", author, reply.Args)
			}
		}
		if strings.Contains(h.logs.String(), "declined:self") {
			t.Fatalf("empty own login declined a comment: %s", h.logs.String())
		}
	})
}

// TestCMD06_ShippedAndConfiguredAllowlists drives CMD-6 rights through the
// shipped settings/commands.yaml (help and status open to anyone, every
// other verb closed) and through configured allowlists.
func TestCMD06_ShippedAndConfiguredAllowlists(t *testing.T) {
	shipped := string(readCommandFile(t, commandSettingsPath))
	t.Run("shipped_help_open", func(t *testing.T) {
		h := newCommandHarnessWithSettings(t, shipped)
		h.comment(t, "8-open-help", "OPS-12", "unlisted", "/aegis help", "")
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != commandHelpText {
			t.Fatalf("help reply = %+v", reply.Args)
		}
	})
	t.Run("shipped_status_open", func(t *testing.T) {
		h := newCommandHarnessWithSettings(t, shipped)
		h.comment(t, "8-open-status", "OPS-12", "unlisted", "/aegis status", "")
		_, index := h.publisher.popCommand(t, "store.get")
		if index.Args["key"] != "ticket.OPS-12" {
			t.Fatalf("status index read = %+v", index.Args)
		}
		if got := h.record(t, "8-open-status").Data["verb"]; got != "status" {
			t.Fatalf("status record verb = %#v", got)
		}
	})
	for _, text := range []string{"/aegis refresh", "/aegis snooze 2h", "/aegis unsnooze", "/aegis check", "/aegis recreate", "/aegis close", "/aegis relink OPS-40"} {
		t.Run("shipped_closed_"+text, func(t *testing.T) {
			h := newCommandHarnessWithSettings(t, shipped)
			h.comment(t, "8-closed", "OPS-12", "unlisted", text, "")
			requireNoCommandEffects(t, h)
			requireCommandResult(t, h, "8-closed", map[string]any{"outcome": "denied", "reason": "allowlist"})
		})
	}
	configured := commandSettingsWithVerbs(t, map[string][]any{
		"snooze": {"ivanov", "petrov"},
		"check":  {"*"},
	})
	t.Run("configured_listed_login", func(t *testing.T) {
		h := newCommandHarnessWithSettings(t, configured)
		h.comment(t, "8-petrov", "OPS-12", "petrov", "/aegis snooze 2h", "")
		h.finishIndexAndOneLink(t, "OPS-12", "H", "4868")
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.ticket.snooze"))
		if data["by"] != "petrov" {
			t.Fatalf("snooze by = %+v", data)
		}
	})
	t.Run("configured_unlisted_login", func(t *testing.T) {
		h := newCommandHarnessWithSettings(t, configured)
		h.comment(t, "8-sidorov", "OPS-12", "sidorov", "/aegis snooze 2h", "")
		requireNoCommandEffects(t, h)
		requireCommandResult(t, h, "8-sidorov", map[string]any{"outcome": "denied", "reason": "allowlist"})
	})
	t.Run("configured_wildcard", func(t *testing.T) {
		h := newCommandHarnessWithSettings(t, configured)
		h.comment(t, "8-anyone", "OPS-12", "anyone", "/aegis check", "")
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.reconcile.request"))
		if data["by"] != "anyone" || data["mode"] != "report" {
			t.Fatalf("wildcard check = %+v", data)
		}
	})
}

// TestCMD02_AdmissionOrder drives the admission order of the shipped
// command.yaml start transition: stale, then own output, then the rate_reset
// rejection, then the grammar, then verb and argument validation, then the
// allowlist. Each decline creates no record; each check is shown to win
// over the next one.
func TestCMD02_AdmissionOrder(t *testing.T) {
	declined := func(t *testing.T, h *commandHarness, reason string) {
		t.Helper()
		requireNoCommandEffects(t, h)
		requireNoCommandRecord(t, h)
		if !strings.Contains(h.logs.String(), `"reason":"declined:`+reason+`"`) {
			t.Fatalf("not declined:%s: %s", reason, h.logs.String())
		}
	}
	t.Run("max_age_is_inclusive", func(t *testing.T) {
		h := newCommandHarness(t)
		// Shipped max_age is 3600 s; a comment created exactly one hour
		// before the event is still admitted.
		h.oldComment(t, "8-edge", h.clock.Add(-time.Hour), "/aegis check")
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.reconcile.request"))
		if data["mode"] != "report" {
			t.Fatalf("edge check = %+v", data)
		}
	})
	t.Run("one_millisecond_over_max_age_is_stale", func(t *testing.T) {
		h := newCommandHarness(t)
		h.oldComment(t, "8-over", h.clock.Add(-time.Hour-time.Millisecond), "/aegis check")
		declined(t, h, "stale")
	})
	t.Run("stale_before_self", func(t *testing.T) {
		h := newCommandHarness(t)
		h.oldComment(t, "8-stale-own", h.clock.Add(-2*time.Hour), "reply\nAegis-Comment-ID: v2:command:8-1")
		declined(t, h, "stale")
		if strings.Contains(h.logs.String(), "declined:self") {
			t.Fatalf("self checked before stale: %s", h.logs.String())
		}
	})
	t.Run("self_before_rate_reset", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-own-reset", "OPS-12", "aegis-bot", "/aegis rate_reset", "")
		declined(t, h, "self")
	})
	t.Run("rate_reset_with_ascii_whitespace_before_grammar", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-reset-ff", "OPS-12", "ivanov", "/aegis rate_reset\f", "")
		requireNoCommandEffects(t, h)
		requireCommandResult(t, h, "8-reset-ff", map[string]any{"outcome": "rejected", "reason": "unknown_verb"})
	})
	t.Run("rate_reset_with_non_ascii_space_is_not_command", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-reset-nbsp", "OPS-12", "ivanov", "/aegis rate_reset\u00a0", "")
		declined(t, h, "not_command")
	})
	t.Run("grammar_before_validation_and_allowlist", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-prose-denied", "OPS-12", "petrov", "please /aegis close", "")
		declined(t, h, "not_command")
	})
	t.Run("unknown_verb_before_allowlist", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-unknown-denied", "OPS-12", "petrov", "/aegis reopen", "")
		requireNoCommandEffects(t, h)
		requireCommandResult(t, h, "8-unknown-denied", map[string]any{"outcome": "rejected", "reason": "unknown_verb"})
	})
	t.Run("bad_argument_before_allowlist", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-bad-denied", "OPS-12", "petrov", "/aegis snooze 30d", "")
		requireNoCommandEffects(t, h)
		requireCommandResult(t, h, "8-bad-denied", map[string]any{"outcome": "rejected", "reason": "bad_argument"})
	})
}

// TestCMD08_LinkRecordShapes drives the index and link decoding of the
// shipped command.yaml: the legacy single-link index, a v1 numeric episode
// and the runtime data-nested link shape.
func TestCMD08_LinkRecordShapes(t *testing.T) {
	t.Run("legacy_single_link_index", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-legacy", "OPS-12", "ivanov", "/aegis snooze 2h", "")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.H"})
		_, link := h.publisher.popCommand(t, "store.get")
		if link.Args["key"] != "link.H" || link.Args["bucket_alias"] != "data" {
			t.Fatalf("legacy index link read = %+v", link.Args)
		}
		h.answerStore(t, link, commandLinkValue("OPS-12", "42"))
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.ticket.snooze"))
		if data["link"] != "link.H" || data["episode"] != "42" {
			t.Fatalf("legacy snooze = %+v", data)
		}
		if got := h.publisher.count("aegis.ticket.snooze"); got != 0 {
			t.Fatalf("extra snooze signals: %d", got)
		}
	})
	t.Run("v1_numeric_episode", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-numeric", "OPS-12", "ivanov", "/aegis snooze 2h", "")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.H", "links": []string{"link.H"}})
		_, link := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, link, map[string]any{"state": "open", "ticket": "OPS-12", "episode": 42})
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.ticket.snooze"))
		if data["episode"] != "42" {
			t.Fatalf("numeric episode = %#v", data["episode"])
		}
	})
	t.Run("runtime_data_shape_open", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-runtime-open", "OPS-12", "ivanov", "/aegis snooze 2h", "")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.K", "links": []string{"link.K"}})
		_, link := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, link, map[string]any{"data": map[string]any{"state": "open", "ticket": "OPS-12", "episode": "43"}})
		data := decodeCommandPublication(t, h.publisher.pop(t, "aegis.ticket.snooze"))
		if data["link"] != "link.K" || data["episode"] != "43" {
			t.Fatalf("runtime-shaped snooze = %+v", data)
		}
	})
	// The index entries are read exactly as listed (CMD-8 "for each link
	// listed in the index in turn"): command.yaml neither drops a repeated
	// entry nor rejects an entry without the "link." prefix. These subtests
	// pin that behaviour of the shipped procedure with literal values.
	t.Run("duplicated_index_entry", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-dup-index", "OPS-12", "ivanov", "/aegis snooze 2h", "in:dup-index")
		_, index := h.publisher.popCommand(t, "store.get")
		if index.Args["key"] != "ticket.OPS-12" {
			t.Fatalf("index read = %+v", index.Args)
		}
		h.answerStore(t, index, map[string]any{"link": "link.A", "links": []string{"link.A", "link.B", "link.A"}})
		episodes := map[string]string{"link.A": "42", "link.B": "43"}
		for _, wantKey := range []string{"link.A", "link.B", "link.A"} {
			_, read := h.publisher.popCommand(t, "store.get")
			if read.Args["key"] != wantKey || read.Args["bucket_alias"] != "data" {
				t.Fatalf("link read = %+v, want key %q", read.Args, wantKey)
			}
			h.answerStore(t, read, commandLinkValue("OPS-12", episodes[wantKey]))
		}
		if got := h.publisher.count("aegis.ticket.snooze"); got != 3 {
			t.Fatalf("snooze signals = %d, want 3", got)
		}
		// sha256("command\nyt:8-dup-index")[:32 hex], computed once and pasted.
		for _, want := range []struct{ msgID, link, episode string }{
			{"sig:6786ae8a987074cd115d478c475d519f:in:dup-index:0", "link.A", "42"},
			{"sig:6786ae8a987074cd115d478c475d519f:in:dup-index:1", "link.B", "43"},
			{"sig:6786ae8a987074cd115d478c475d519f:in:dup-index:2", "link.A", "42"},
		} {
			publication := h.publisher.pop(t, "aegis.ticket.snooze")
			if publication.MsgID != want.msgID {
				t.Fatalf("snooze id = %q, want %q", publication.MsgID, want.msgID)
			}
			wantData := map[string]any{"ticket": "OPS-12", "link": want.link, "episode": want.episode, "until": float64(1795489200000), "by": "ivanov"}
			if data := decodeCommandPublication(t, publication); !reflect.DeepEqual(data, wantData) {
				t.Fatalf("snooze data = %#v, want %#v", data, wantData)
			}
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "snooze requested" {
			t.Fatalf("reply = %+v", reply.Args)
		}
	})
	t.Run("non_link_index_entry", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-other-index", "OPS-12", "ivanov", "/aegis snooze 2h", "in:other-index")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "other.A", "links": []string{"other.A"}})
		_, read := h.publisher.popCommand(t, "store.get")
		if read.Args["key"] != "other.A" || read.Args["bucket_alias"] != "data" {
			t.Fatalf("entry read = %+v", read.Args)
		}
		h.answerStore(t, read, commandLinkValue("OPS-12", "42"))
		publication := h.publisher.pop(t, "aegis.ticket.snooze")
		// sha256("command\nyt:8-other-index")[:32 hex], computed once and pasted.
		if publication.MsgID != "sig:545b49f99da81706b929afa24fecd53f:in:other-index:0" {
			t.Fatalf("snooze id = %q", publication.MsgID)
		}
		wantData := map[string]any{"ticket": "OPS-12", "link": "other.A", "episode": "42", "until": float64(1795489200000), "by": "ivanov"}
		if data := decodeCommandPublication(t, publication); !reflect.DeepEqual(data, wantData) {
			t.Fatalf("snooze data = %#v, want %#v", data, wantData)
		}
		if got := h.publisher.count("aegis.ticket.snooze"); got != 0 {
			t.Fatalf("extra snooze signals: %d", got)
		}
	})
	t.Run("runtime_data_shape_closed", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-runtime-closed", "OPS-12", "ivanov", "/aegis close", "")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.K", "links": []string{"link.K"}})
		_, link := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, link, map[string]any{"data": map[string]any{"state": "closed", "ticket": "OPS-12", "episode": "43"}})
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "link not open" || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatalf("runtime-shaped closed link = %+v", reply.Args)
		}
	})
}

// TestCMD08_StatusReportsIndependentChains asserts the exact status reply of
// the shipped command.yaml: one line per listed link in index order, then
// the enrichment state, inactive without a non-terminal enrich record, and
// never a relation between links.
func TestCMD08_StatusReportsIndependentChains(t *testing.T) {
	status := func(t *testing.T, id string, links [][2]string, enrich map[string]any) string {
		t.Helper()
		h := newCommandHarness(t)
		h.comment(t, id, "OPS-12", "ivanov", "/aegis status", "")
		names := []string{}
		for _, link := range links {
			names = append(names, "link."+link[0])
		}
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": names[0], "links": names})
		for _, link := range links {
			_, read := h.publisher.popCommand(t, "store.get")
			h.answerStore(t, read, commandLinkValue(link[1], map[string]string{"A": "42", "B": "43", "H": "4868"}[link[0]]))
		}
		_, enrichRead := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, enrichRead, enrich)
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		return reply.Args["text"].(string)
	}
	for _, tc := range []struct {
		name   string
		links  [][2]string
		enrich map[string]any
		want   string
	}{
		{"two_links_enrichment_open", [][2]string{{"A", "OPS-12"}, {"B", "OPS-12"}}, map[string]any{"status": "running", "state": "open"},
			"link.A: episode 42 -> OPS-12\nlink.B: episode 43 -> OPS-12\nenrichment: open"},
		{"moved_link_reported_independently", [][2]string{{"A", "OPS-12"}, {"B", "OPS-40"}}, map[string]any{"status": "running", "state": "open"},
			"link.A: episode 42 -> OPS-12\nlink.B: episode 43 -> OPS-40\nenrichment: open"},
		{"no_enrich_record", [][2]string{{"H", "OPS-12"}}, nil,
			"link.H: episode 4868 -> OPS-12\nenrichment: inactive"},
		{"terminal_enrich_record", [][2]string{{"H", "OPS-12"}}, map[string]any{"status": "completed", "state": "done"},
			"link.H: episode 4868 -> OPS-12\nenrichment: inactive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := status(t, "8-status-"+tc.name, tc.links, tc.enrich); got != tc.want {
				t.Fatalf("status text = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestCMD09_DispatchIdentities asserts the exact refresh and two-link
// recreate publications of the shipped command.yaml (CMD-9 identities).
func TestCMD09_DispatchIdentities(t *testing.T) {
	t.Run("refresh", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-refresh-id", "OPS-12", "ivanov", "/aegis refresh", "in:refresh-hook")
		h.finishIndexAndOneLink(t, "OPS-12", "H", "4868")
		_, enrich := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, enrich, map[string]any{"status": "running", "state": "open"})
		publication := h.publisher.pop(t, "aegis.enrich.refresh")
		// sha256("command\nyt:8-refresh-id")[:32 hex], computed once and pasted.
		if publication.MsgID != "sig:90bbb2dc16dadb995a847e50b7fd047f:in:refresh-hook:0" {
			t.Fatalf("refresh id = %q", publication.MsgID)
		}
		if data := decodeCommandPublication(t, publication); !reflect.DeepEqual(data, map[string]any{"ticket": "OPS-12", "by": "ivanov"}) {
			t.Fatalf("refresh data = %#v", data)
		}
		_, reply := h.publisher.popCommand(t, "youtrack.comment")
		if reply.Args["text"] != "refresh requested" {
			t.Fatalf("refresh reply = %+v", reply.Args)
		}
	})
	t.Run("recreate_two_links", func(t *testing.T) {
		h := newCommandHarness(t)
		h.comment(t, "8-recreate-two", "OPS-12", "ivanov", "/aegis recreate", "in:recreate-two")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.A", "links": []string{"link.A", "link.B"}})
		_, first := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, first, commandLinkValue("OPS-12", "42"))
		_, second := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, second, commandLinkValue("OPS-12", "43"))
		// sha256("command\nyt:8-recreate-two")[:32 hex], computed once and pasted.
		for i, want := range []struct{ msgID, key string }{
			{"sig:ad082507f8e9bbc0314b13105d72cf7f:in:recreate-two:0", "A:42"},
			{"sig:ad082507f8e9bbc0314b13105d72cf7f:in:recreate-two:1", "B:43"},
		} {
			publication := h.publisher.pop(t, "aegis.sig.ticket")
			data := decodeCommandPublication(t, publication)
			if publication.MsgID != want.msgID || !reflect.DeepEqual(data, map[string]any{"signal": "retry_create", "from": "command", "by": "ivanov", "key": want.key}) {
				t.Fatalf("recreate %d = %s %#v", i, publication.MsgID, data)
			}
		}
		if got := h.publisher.count("aegis.sig.ticket"); got != 0 {
			t.Fatalf("extra retry_create signals: %d", got)
		}
	})
}

// TestCMD10_ReplyCallShape asserts the exact reply call of the shipped
// command.yaml: slot reply, target youtrack.comment, the comment marker of
// the source comment and a deadline of the shipped reply_max_wait (600 s).
func TestCMD10_ReplyCallShape(t *testing.T) {
	h := newCommandHarness(t)
	h.comment(t, "8-123", "OPS-12", "ivanov", "/aegis help", "")
	_, reply := h.publisher.popCommand(t, "youtrack.comment")
	want := map[string]any{"issue": "OPS-12", "text": commandHelpText, "marker": "v2:command:8-123", "marker_kind": "Comment"}
	if reply.Target != "youtrack" || reply.Op != "comment" || !reflect.DeepEqual(reply.Args, want) {
		t.Fatalf("reply call = %s.%s %#v", reply.Target, reply.Op, reply.Args)
	}
	slot, ok := h.record(t, "8-123").Slots["reply"]
	if !ok || slot.Target != "youtrack.comment" || !slot.Deadline.Equal(time.Date(2026, time.November, 24, 1, 10, 0, 0, time.UTC)) {
		t.Fatalf("reply slot = %+v", slot)
	}
}

// TestCMD16_17_GroupShapesAndReplies asserts the exact close and relink
// group operations of the shipped command.yaml and the reply of each final
// group outcome.
func TestCMD16_17_GroupShapesAndReplies(t *testing.T) {
	startTwoLinks := func(t *testing.T, h *commandHarness, id, text string) effectrt.Command {
		t.Helper()
		h.comment(t, id, "OPS-12", "ivanov", text, "")
		_, index := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, index, map[string]any{"link": "link.A", "links": []string{"link.A", "link.B"}})
		_, first := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, first, commandLinkValue("OPS-12", "42"))
		_, second := h.publisher.popCommand(t, "store.get")
		h.answerStore(t, second, commandLinkValue("OPS-12", "43"))
		return second
	}
	t.Run("close_group", func(t *testing.T) {
		h := newCommandHarness(t)
		last := startTwoLinks(t, h, "8-close-op", "/aegis close")
		record := h.record(t, "8-close-op")
		// grp:<pid>:<id of the event that opened the group>; the pid is
		// sha256("command\nyt:8-close-op")[:32 hex] and the event is the
		// result of the last link read, res:<its cmd_id>; both computed once
		// from this fixed input and pasted.
		const op = "grp:a39a01f14fcbdea4c2f239ad9bbc3cce:res:71ce36af47fa1bd3da825ad7b143cb5946e94796"
		if got := commandGroupOp(t, record); got != op || "res:"+last.CmdID != op[len("grp:a39a01f14fcbdea4c2f239ad9bbc3cce:"):] {
			t.Fatalf("close op = %q, want %q (last read %s)", got, op, last.CmdID)
		}
		group := commandGroupFromRecord(t, record)
		if group["kind"] != "close" || group["ticket"] != "OPS-12" {
			t.Fatalf("close group = %+v", group)
		}
		steps := group["steps"].([]any)
		if len(steps) != 2 {
			t.Fatalf("close steps = %+v", steps)
		}
		for i, want := range []struct{ key, episode string }{{"A", "42"}, {"B", "43"}} {
			step := steps[i].(map[string]any)
			wantSignal := map[string]any{"signal": "close", "key": want.key, "ticket": "OPS-12", "episode": want.episode, "from": "command", "reply_key": "yt:8-close-op", "op": op}
			if step["key"] != want.key || !reflect.DeepEqual(step["signal"], wantSignal) {
				t.Fatalf("close step %d = %#v", i, step)
			}
		}
		writes := group["write"].([]any)
		if len(writes) != 1 {
			t.Fatalf("close writes = %#v", writes)
		}
		write := writes[0].(map[string]any)
		if write["slot"] != "write_state" || write["target"] != "youtrack.set_state" ||
			!reflect.DeepEqual(write["args"], map[string]any{"issue": "OPS-12", "state": "Done"}) {
			t.Fatalf("close write = %#v", write)
		}
		published := decodeCommandPublication(t, h.publisher.pop(t, "aegis.sig.link"))
		if published["signal"] != "close" || published["key"] != "A" || published["op"] != op {
			t.Fatalf("first close step publication = %#v", published)
		}
	})
	t.Run("relink_group", func(t *testing.T) {
		h := newCommandHarness(t)
		last := startTwoLinks(t, h, "8-relink-op", "/aegis relink OPS-40")
		record := h.record(t, "8-relink-op")
		// pid sha256("command\nyt:8-relink-op")[:32 hex] and the opening
		// result event res:<cmd_id>, computed once and pasted.
		const op = "grp:36b16d10dcdf75d0d8e5abbdec606b56:res:0c24ac49da6783c8bccddf3b97e1ee6b7e12f37f"
		if got := commandGroupOp(t, record); got != op || "res:"+last.CmdID != op[len("grp:36b16d10dcdf75d0d8e5abbdec606b56:"):] {
			t.Fatalf("relink op = %q, want %q (last read %s)", got, op, last.CmdID)
		}
		group := commandGroupFromRecord(t, record)
		if group["kind"] != "relink" || group["ticket"] != "OPS-12" {
			t.Fatalf("relink group = %+v", group)
		}
		steps := group["steps"].([]any)
		if len(steps) != 2 {
			t.Fatalf("relink steps = %+v", steps)
		}
		for i, want := range []struct{ key, episode string }{{"A", "42"}, {"B", "43"}} {
			step := steps[i].(map[string]any)
			wantSignal := map[string]any{"signal": "relink", "key": want.key, "from": "command", "ticket": "OPS-12", "to": "OPS-40", "episode": want.episode, "by": "ivanov", "reply_key": "yt:8-relink-op", "op": op}
			if step["key"] != want.key || !reflect.DeepEqual(step["signal"], wantSignal) {
				t.Fatalf("relink step %d = %#v", i, step)
			}
		}
		writes := group["write"].([]any)
		if len(writes) != 2 {
			t.Fatalf("relink writes = %#v", writes)
		}
		link, state := writes[0].(map[string]any), writes[1].(map[string]any)
		if link["slot"] != "write_link" || link["target"] != "youtrack.link_issues" ||
			!reflect.DeepEqual(link["args"], map[string]any{"issue": "OPS-12", "other": "OPS-40", "link_type": "duplicates", "direction": "outward"}) {
			t.Fatalf("relink link write = %#v", link)
		}
		if state["slot"] != "write_state" || state["target"] != "youtrack.set_state" ||
			!reflect.DeepEqual(state["args"], map[string]any{"issue": "OPS-12", "state": "Duplicate"}) {
			t.Fatalf("relink state write = %#v", state)
		}
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-relink-op", "A", "relinked", "")
		h.publisher.pop(t, "aegis.sig.link")
		h.answerGroup(t, "8-relink-op", "B", "relinked", "")
		linkPublication, linkCommand := h.publisher.popCommand(t, "youtrack.link_issues")
		if linkPublication.MsgID != "grp:"+op+":w0" {
			t.Fatalf("relink first write message id = %q, want grp:%s:w0", linkPublication.MsgID, op)
		}
		h.answer(t, linkCommand, "ok", map[string]any{"changed": true}, nil)
		statePublication, _ := h.publisher.popCommand(t, "youtrack.set_state")
		if statePublication.MsgID != "grp:"+op+":w1" {
			t.Fatalf("relink second write message id = %q, want grp:%s:w1", statePublication.MsgID, op)
		}
	})
	for _, tc := range []struct {
		name, settings, text string
		final                map[string]any
		want                 string
	}{
		{"close_committed", "", "/aegis close", map[string]any{"op": "o", "outcome": "committed"}, "closed as Done"},
		{"close_committed_configured_state", "Duplicate", "/aegis close", map[string]any{"op": "o", "outcome": "committed"}, "closed as Duplicate"},
		{"relink_committed", "", "/aegis relink OPS-40", map[string]any{"op": "o", "outcome": "committed"}, "relinked to OPS-40"},
		{"close_compensated", "", "/aegis close", map[string]any{"op": "o", "outcome": "compensated", "reason": "permanent"}, "close failed: permanent"},
		{"relink_compensation_failed", "", "/aegis relink OPS-40", map[string]any{"op": "o", "outcome": "compensation_failed", "reason": "no_answer"}, "relink failed: no_answer"},
		{"relink_skipped", "", "/aegis relink OPS-40", map[string]any{"op": "o", "outcome": "skipped", "reason": "stale"}, "relink skipped: stale"},
		{"close_failed_without_reason", "", "/aegis close", map[string]any{"op": "o", "outcome": "compensated"}, "close failed"},
	} {
		t.Run("reply_"+tc.name, func(t *testing.T) {
			h := newCommandHarness(t)
			if tc.settings != "" {
				h = newCommandHarnessWithSettings(t, commandSettingsWithWrites(t, tc.settings, "Duplicate", "duplicates"))
			}
			h.comment(t, "8-group-reply", "OPS-12", "ivanov", tc.text, "")
			h.finishIndexAndOneLink(t, "OPS-12", "H", "42")
			h.applyGroupFinal(t, "8-group-reply", tc.final)
			_, reply := h.publisher.popCommand(t, "youtrack.comment")
			if reply.Args["text"] != tc.want || reply.Args["marker"] != "v2:command:8-group-reply" {
				t.Fatalf("group reply = %#v, want text %q", reply.Args, tc.want)
			}
		})
	}
}
