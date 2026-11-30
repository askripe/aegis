package aggregate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func aggregateSettingsForLoad(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile("../../../procedures/settings/aggregate.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var settings map[string]any
	if err := json.Unmarshal(raw, &settings); err != nil {
		t.Fatal(err)
	}
	return settings
}

func aggregateRootForLoad(t *testing.T, settings map[string]any) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "processes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "settings"), 0o755); err != nil {
		t.Fatal(err)
	}
	process, err := os.ReadFile("../../../procedures/processes/aggregate.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "processes", "aggregate.yaml"), process, 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "settings", "aggregate.yaml"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func aggregateLoadWithFamily(t *testing.T, family map[string]any) (*effectrt.LoadResult, string) {
	t.Helper()
	settings := aggregateSettingsForLoad(t)
	settings["families"] = map[string]any{"custom": family}
	root := aggregateRootForLoad(t, settings)
	loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
	if err != nil {
		t.Fatalf("load aggregate definition: %v", err)
	}
	return loaded, root
}

func aggregateMinimalFamily() map[string]any {
	return map[string]any{
		"sink":    map[string]any{"target": "youtrack", "op": "comment"},
		"mode":    "window",
		"compose": ComposeComment,
		"reply":   "delivered",
	}
}

func TestAGG1_AdversarialSettingsLoad(t *testing.T) {
	invalid := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"window_zero", func(f map[string]any) { f["window"] = "0s" }},
		{"window_too_long", func(f map[string]any) { f["window"] = "11m" }},
		{"window_below_bound_in_ms", func(f map[string]any) { f["window"] = "999ms" }},
		{"window_above_bound_in_ms", func(f map[string]any) { f["window"] = "600001ms" }},
		{"gap_negative", func(f map[string]any) { f["min_gap"] = "-1s" }},
		{"gap_too_long", func(f map[string]any) { f["min_gap"] = "11m" }},
		{"gap_above_bound_in_ms", func(f map[string]any) { f["min_gap"] = "600001ms" }},
		{"wait_too_short", func(f map[string]any) { f["max_wait"] = "5s" }},
		{"wait_below_bound_in_ms", func(f map[string]any) { f["max_wait"] = "9999ms" }},
		{"wait_too_long", func(f map[string]any) { f["max_wait"] = "2h" }},
		{"wait_above_bound_in_ms", func(f map[string]any) { f["max_wait"] = "3600001ms" }},
		{"items_zero", func(f map[string]any) { f["max_items"] = 0 }},
		{"items_too_many", func(f map[string]any) { f["max_items"] = 51 }},
		{"bytes_zero", func(f map[string]any) { f["max_bytes"] = 0 }},
		{"bytes_too_many", func(f map[string]any) { f["max_bytes"] = 16385 }},
		{"compose_unknown", func(f map[string]any) { f["compose"] = "other" }},
		{"reply_unknown", func(f map[string]any) { f["reply"] = "eventually" }},
		{"rearms_negative", func(f map[string]any) { f["rearms"] = -1 }},
		{"rearms_too_many", func(f map[string]any) { f["rearms"] = 6 }},
		{"telegram", func(f map[string]any) { f["sink"] = map[string]any{"target": "telegram", "op": "send_message"} }},
		{"unknown_sink", func(f map[string]any) { f["sink"] = map[string]any{"target": "other", "op": "write"} }},
		{"coalesce_youtrack", func(f map[string]any) { f["mode"] = "coalesce" }},
		{"append_grafana", func(f map[string]any) {
			f["sink"] = map[string]any{"target": "grafana", "op": "render_panel"}
			f["append"] = map[string]any{"max_own_comments": 3, "keep": 1}
		}},
		{"append_zero", func(f map[string]any) { f["append"] = map[string]any{"max_own_comments": 0, "keep": 1} }},
		{"append_keep_zero", func(f map[string]any) { f["append"] = map[string]any{"max_own_comments": 3, "keep": 0} }},
		{"append_keep_exceeds_max", func(f map[string]any) { f["append"] = map[string]any{"max_own_comments": 3, "keep": 4} }},
		{"append_too_many", func(f map[string]any) { f["append"] = map[string]any{"max_own_comments": 21, "keep": 1} }},
		{"unknown_field", func(f map[string]any) { f["unexpected"] = true }},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			family := aggregateMinimalFamily()
			tc.mutate(family)
			loaded, _ := aggregateLoadWithFamily(t, family)
			if loaded.Disabled["aggregate"] == "" {
				t.Fatalf("invalid family was enabled: %#v", family)
			}
		})
	}

	valid := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"lower_bounds", func(f map[string]any) {
			f["window"], f["min_gap"], f["max_wait"] = "1000ms", "0s", "0s"
		}},
		{"upper_bounds_in_ms", func(f map[string]any) {
			f["window"], f["min_gap"], f["max_wait"] = "600000ms", "600000ms", "3600000ms"
		}},
		{"upper_bounds_in_larger_units", func(f map[string]any) {
			f["window"], f["min_gap"], f["max_wait"] = "10m", "10m", "1h"
		}},
		{"zero_gap_in_hours", func(f map[string]any) { f["min_gap"] = "0h" }},
		{"append_minimum", func(f map[string]any) { f["append"] = map[string]any{"max_own_comments": 1, "keep": 1} }},
		{"append_maximum", func(f map[string]any) { f["append"] = map[string]any{"max_own_comments": 20, "keep": 20} }},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			family := aggregateMinimalFamily()
			tc.mutate(family)
			loaded, _ := aggregateLoadWithFamily(t, family)
			if reason := loaded.Disabled["aggregate"]; reason != "" {
				t.Fatalf("valid family rejected: %s", reason)
			}
		})
	}
}

func TestAGG1_OmittedDefaultsRunThroughEngine(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t, func(settings map[string]any) {
		settings["families"].(map[string]any)["minimal"] = aggregateMinimalFamily()
	})

	t.Run("window max_wait and rearm defaults", func(t *testing.T) {
		issue := r.unique("ITI-minimal-wait-")
		added := r.now
		r.add(r.item("minimal", issue, "minimal:1", "one"))
		record := r.record("minimal:" + issue)
		items := openItems(record)
		if len(items) != 1 {
			t.Fatalf("open items = %d, want one", len(items))
		}
		deadline, err := time.Parse(time.RFC3339Nano, items[0].(map[string]any)["deadline_at"].(string))
		if err != nil || !deadline.Equal(added.Add(10*time.Minute)) {
			t.Fatalf("default max_wait deadline = %s, want %s", deadline, added.Add(10*time.Minute))
		}
		r.advance(10 * time.Second)
		first := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		second := requireOneCommand(t, r.fire("slot:flush"), "youtrack.comment")
		third := requireOneCommand(t, r.fire("slot:flush"), "youtrack.comment")
		if first.Args["marker"] != second.Args["marker"] || first.Args["marker"] != third.Args["marker"] {
			t.Fatal("default re-arms changed the marker")
		}
		effects := r.fire("slot:flush")
		if len(effects.results) != 1 || effects.results[0].Error == nil || effects.results[0].Error.Code != "unconfirmed" {
			t.Fatalf("default two re-arms did not end unconfirmed: %#v", effects.results)
		}
	})

	t.Run("item and byte defaults", func(t *testing.T) {
		issue := r.unique("ITI-minimal-size-")
		var blocker effectrt.Command
		for n := 0; n < 3; n++ {
			effects := r.add(r.item("minimal", issue, fmt.Sprintf("minimal:large:%d", n), strings.Repeat("x", 8000)))
			if n < 2 {
				requireNoCommands(t, effects)
			} else {
				blocker = requireOneCommand(t, effects, "youtrack.comment")
			}
		}
		key := "minimal:" + issue
		record := r.record(key)
		if len(inFlightItems(record)) != 2 || len(openItems(record)) != 1 {
			t.Fatalf("default byte bound partition = %d frozen/%d open, want 2/1", len(inFlightItems(record)), len(openItems(record)))
		}
		batch := record.Data["inflight"].(map[string]any)
		if got := len([]byte(batch["text"].(string))); got > 16384 {
			t.Fatalf("default byte bound produced %d text bytes", got)
		}
		for n := 0; n < 19; n++ {
			r.add(r.item("minimal", issue, fmt.Sprintf("minimal:small:%d", n), "x"))
		}
		effects := r.answer(blocker, "ok", map[string]any{"comment_id": "4-size"}, nil)
		requireOneCommand(t, effects, "youtrack.comment")
		record = r.record(key)
		if len(inFlightItems(record)) != 20 || len(openItems(record)) != 0 {
			t.Fatalf("default item bound partition = %d frozen/%d open, want 20/0", len(inFlightItems(record)), len(openItems(record)))
		}
	})
}

func TestAGG2_CancellationPreservesEveryDuplicateWaiter(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t)
	issue := r.unique("ITI-cancel-duplicates-")
	key := "yt_slices:" + issue
	args := r.item("yt_slices", issue, "slice:shared", "once")
	r.add(args)
	r.add(args)
	r.add(args)
	before := r.record(key)
	if got := len(before.Data["waiters"].([]any)); got != 2 {
		t.Fatalf("GIVEN waiters = %d, want two", got)
	}
	original := openItems(before)[0].(map[string]any)["cmd_id"].(string)
	r.deliver("aegis.sig.aggregate", "cancel:"+original, map[string]any{"op": "cancel", "pid": before.PID, "cmd_id": original})
	afterCancel := r.record(key)
	if got := len(afterCancel.Data["waiters"].([]any)); got != 1 {
		t.Fatalf("cancelling the original retained %d duplicate waiters, want one", got)
	}
	if got := openItems(afterCancel)[0].(map[string]any)["cmd_id"]; got == original || got == "" {
		t.Fatalf("original caller was not promoted to a live duplicate: %v", got)
	}
	r.advance(10 * time.Second)
	command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
	effects := r.answer(command, "ok", map[string]any{"comment_id": "4-shared", "reused": false}, nil)
	if len(effects.results) != 2 {
		t.Fatalf("two duplicate callers received %d answers, want two", len(effects.results))
	}
	for _, result := range effects.results {
		if result.CmdID == original || result.Status != "ok" || result.Output["external_id"] != "4-shared" {
			t.Fatalf("duplicate answer after cancellation: %#v", result)
		}
	}
	if got := len(r.record(key).Callers); got != 0 {
		t.Fatalf("%d callers were left unanswered", got)
	}
}

func TestAGG4_TimerQuiescenceAfterWaitExceeded(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t)
	issue := r.unique("ITI-wait-quiescent-")
	r.add(r.item("yt_slices", issue, "slice:inflight", "inflight"))
	r.advance(10 * time.Second)
	command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
	r.add(r.item("yt_slices", issue, "slice:open", "open"))
	r.wait(command, 1, r.now.Add(20*time.Minute))
	r.advance(10 * time.Minute)
	effects := r.fire("flush")
	if len(effects.results) != 1 || effects.results[0].Error == nil || effects.results[0].Error.Code != "wait_exceeded" {
		t.Fatalf("open item expiry = %#v", effects.results)
	}
	if r.timerArmed("flush") {
		t.Fatal("an in-flight-only aggregator was left with a one-second polling timer")
	}
}

func TestAGG10_InvalidYouTrackSinkArgsFailWithoutFlush(t *testing.T) {
	suite := newAggregateSuite(t)
	for _, tc := range []struct {
		name     string
		sinkArgs map[string]any
	}{
		{"missing_issue", map[string]any{}},
		{"non_string_issue", map[string]any{"issue": 42}},
		{"empty_issue", map[string]any{"issue": ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := suite.rig(t)
			args := r.item("yt_slices", r.unique("ITI-bad-sink-"), "slice:bad", "one")
			args["sink_args"] = tc.sinkArgs
			effects := r.add(args)
			if len(effects.results) != 1 || effects.results[0].Error == nil || effects.results[0].Error.Class != "invalid" || effects.results[0].Error.Code != "bad_args" {
				t.Fatalf("invalid sink_args reply = %#v", effects.results)
			}
			requireNoCommands(t, effects)
		})
	}
}

func TestAGG12_TruncatedCountFallsBackWithoutDeleting(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t)
	issue := r.unique("ITI-truncated-count-")
	key := "yt_repeat:" + issue
	r.add(r.item("yt_repeat", issue, "repeat:1", "one"))
	r.advance(30 * time.Second)
	count := requireOneCommand(t, r.fire("flush"), "youtrack.count_comments")
	prefix := fmt.Sprintf("v2:agg:yt_repeat.%s", testHash16(issue))
	items := []any{
		map[string]any{"comment_id": "4-10", "marker": prefix + ".1.1"},
		map[string]any{"comment_id": "4-12", "marker": prefix + ".1.2"},
		map[string]any{"comment_id": "4-17", "marker": prefix + ".1.3"},
	}
	effects := r.answer(count, "ok", map[string]any{"items": items, "own": 3, "total": 8, "truncated": true}, nil)
	comment := requireOneCommand(t, effects, "youtrack.comment")
	for _, command := range effects.commands {
		if command.Op == "delete_comments" {
			t.Fatalf("truncated count caused deletion: %#v", command.Args)
		}
	}
	record := r.record(key)
	if record.Data["append_to"] != nil || record.Data["inflight"].(map[string]any)["stage"] != "count_failed" {
		t.Fatalf("truncated count selected an append target: %#v", record.Data)
	}
	r.answer(comment, "ok", map[string]any{"comment_id": "4-new"}, nil)
	if target := r.record(key).Data["append_to"]; target != nil {
		t.Fatalf("failed count fallback retained a target: %#v", target)
	}
	r.add(r.item("yt_repeat", issue, "repeat:2", "two"))
	r.advance(30 * time.Second)
	requireOneCommand(t, r.fire("flush"), "youtrack.count_comments")
}

func aggregateDeliverTestCommand(r *aggregateRig, id string, streamSeq uint64, args map[string]any) error {
	at := r.now
	command := map[string]any{
		"v": 1, "kind": "command", "cmd_id": id, "effect_key": fmt.Sprintf("%040x", streamSeq+10000),
		"corr": "caller." + id, "target": "proc", "op": "aggregate",
		"caller":   map[string]any{"type": "ticket", "pid": fmt.Sprintf("%032x", streamSeq+20000), "slot": "comment.0", "gen": 1, "depth": 2},
		"reply_to": "aegis.res.ticket", "args": args, "issued_at": at.Format(time.RFC3339Nano),
		"not_after": at.Add(time.Hour).Format(time.RFC3339Nano),
		"retry":     map[string]any{"max_attempts": 3, "backoff": "1s", "backoff_max": "30s"},
		"key":       args["key"],
	}
	data, err := json.Marshal(command)
	if err != nil {
		return err
	}
	r.pubs = nil
	return r.engine.Handle(context.Background(), effectrt.Delivery{
		Type: "aggregate", Subject: "aegis.cmd.proc.aggregate", Data: data,
		MsgID: "cmd:" + id, Seq: streamSeq, StreamTime: at,
	})
}

func TestAGG2_ConcurrentFirstCallsShareOneInstance(t *testing.T) {
	suite := newAggregateSuite(t)
	first := suite.rig(t)
	second := suite.rig(t)
	issue := first.unique("ITI-concurrent-create-")
	key := "yt_slices:" + issue
	firstArgs := first.item("yt_slices", issue, "slice:first", "first")
	secondArgs := second.item("yt_slices", issue, "slice:second", "second")
	start := make(chan struct{})
	errs := make(chan error, 2)
	go func() {
		<-start
		errs <- aggregateRedeliverOnConflict(first, fmt.Sprintf("%040x", 9101), 9101, firstArgs)
	}()
	go func() {
		<-start
		errs <- aggregateRedeliverOnConflict(second, fmt.Sprintf("%040x", 9102), 9102, secondArgs)
	}()
	close(start)
	for n := 0; n < 2; n++ {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent keyed call: %v", err)
		}
	}
	record := first.record(key)
	if len(openItems(record)) != 2 || len(record.Callers) != 2 {
		t.Fatalf("concurrent create produced %d open items and %d callers, want two of each", len(openItems(record)), len(record.Callers))
	}
	if starts := first.incarnations(key); len(starts) != 1 {
		t.Fatalf("concurrent first calls reserved %d incarnations, want one: %v", len(starts), starts)
	}
	first.inc(key)
	driver := first
	if !driver.timerArmed("flush") {
		driver = second
	}
	driver.advance(10 * time.Second)
	command := requireOneCommand(t, driver.fire("flush"), "youtrack.comment")
	if command.Caller.Depth != 3 {
		t.Fatalf("merged sink depth = %d, want three", command.Caller.Depth)
	}
	effects := driver.answer(command, "ok", map[string]any{"comment_id": "4-concurrent", "reused": false}, nil)
	if len(effects.results) != 2 {
		t.Fatalf("concurrent callers received %d answers, want two", len(effects.results))
	}
}

func TestAGG5_CrashAfterCommitReplaysOneFrozenEffect(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t, func(settings map[string]any) {
		setTestFamily(settings, "leading_crash", "yt_slices", map[string]any{"mode": "leading"})
	})
	issue := r.unique("ITI-crash-commit-")
	key := "leading_crash:" + issue
	args := r.item("leading_crash", issue, "slice:crash", "frozen-text")
	id := fmt.Sprintf("%040x", 9201)
	r.publishErr = errors.New("forced post-commit publication failure")
	if err := aggregateDeliverTestCommand(r, id, 9201, args); err == nil {
		t.Fatal("forced publication failure was not returned")
	}
	record := r.record(key)
	pendingCommands := 0
	for _, item := range record.Pending {
		if item.Kind == "publish" && strings.HasPrefix(item.Subject, "aegis.cmd.") {
			pendingCommands++
		}
	}
	if pendingCommands != 1 || len(inFlightItems(record)) != 1 {
		t.Fatalf("committed crash record has %d pending commands and %d items", pendingCommands, len(inFlightItems(record)))
	}
	frozen := record.Data["inflight"].(map[string]any)
	if got := len(r.effects().commands); got != 0 {
		t.Fatalf("failed publisher emitted %d commands", got)
	}
	r.publishErr = nil
	r.newEngine()
	if err := aggregateDeliverTestCommand(r, id, 9201, args); err != nil {
		t.Fatalf("replay after crash: %v", err)
	}
	effects := r.effects()
	command := requireOneCommand(t, effects, "youtrack.comment")
	if command.Args["marker"] != frozen["marker"] || command.Args["text"] != frozen["text"] || len(effects.commands) != 1 {
		t.Fatalf("replay changed or duplicated the frozen effect: command %#v frozen %#v", command, frozen)
	}
}

func TestAGG10_PayloadSecretsStayOutOfLogs(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t)
	issue := r.unique("ITI-secret-log-")
	secret := "secret-token-7f3c9a-not-for-logs"
	r.add(r.item("yt_slices", issue, "slice:secret", "prefix "+secret))
	r.advance(10 * time.Second)
	command := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
	if !strings.Contains(command.Args["text"].(string), secret) {
		t.Fatal("test payload did not reach the intended sink command")
	}
	r.answer(command, "failed", nil, &effectrt.Error{Class: "invalid", Code: "bad_text", Message: "rejected"})
	if logs := r.logs.String(); strings.Contains(logs, secret) {
		t.Fatalf("payload secret leaked into logs: %s", logs)
	}
}

// aggregateRedeliverOnConflict delivers a command the way the consumer does
// under EFR-7: a delivery whose revision-CAS re-evaluations are exhausted is
// negatively acknowledged and redelivered after the returned delay.
func aggregateRedeliverOnConflict(r *aggregateRig, id string, streamSeq uint64, args map[string]any) error {
	var err error
	for attempt := 0; attempt < 20; attempt++ {
		err = aggregateDeliverTestCommand(r, id, streamSeq, args)
		var retry *effectrt.CASRetryError
		if !errors.As(err, &retry) {
			return err
		}
		if !errors.Is(err, effectrt.ErrCASExhausted) || retry.Delay < 100*time.Millisecond || retry.Delay > 500*time.Millisecond {
			return fmt.Errorf("CAS exhaustion is not a bounded NAK delay: %w", err)
		}
		time.Sleep(retry.Delay)
	}
	return err
}

func TestAGG5_CallerSuppliedRevisionIsIgnored(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t)
	issue := r.unique("ITI-forged-inc-")
	key := "yt_slices:" + issue
	r.seq++
	id := fmt.Sprintf("%040x", r.seq)
	command := map[string]any{
		"v": 1, "kind": "command", "cmd_id": id, "effect_key": fmt.Sprintf("%040x", r.seq+10000),
		"corr": "caller." + id, "target": "proc", "op": "aggregate",
		"caller":   map[string]any{"type": "ticket", "pid": fmt.Sprintf("%032x", r.seq+20000), "slot": "comment.0", "gen": 1, "depth": 2},
		"reply_to": "aegis.res.ticket", "args": r.item("yt_slices", issue, "slice:forged", "forged"),
		"issued_at": r.now.Format(time.RFC3339Nano), "not_after": r.now.Add(time.Hour).Format(time.RFC3339Nano),
		"retry": map[string]any{"max_attempts": 3, "backoff": "1s", "backoff_max": "30s"},
		"key":   key, "_record_revision": 48213,
	}
	r.deliver("aegis.cmd.proc.aggregate", "cmd:"+id, command)
	inc := r.inc(key)
	if inc == "48213" {
		t.Fatalf("incarnation taken from the caller's command: %s", inc)
	}
	r.advance(10 * time.Second)
	flush := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
	if want := "v2:agg:yt_slices." + testHash16(issue) + "." + inc + ".1"; flush.Args["marker"] != want {
		t.Fatalf("marker = %v, want %s", flush.Args["marker"], want)
	}
}

func TestAGG5_IncarnationsOfDifferentKeysNeverShareInc(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t)
	first := r.unique("ITI-inc-a-")
	second := r.unique("ITI-inc-b-")
	r.add(r.item("yt_slices", first, "slice:a", "a"))
	r.add(r.item("yt_slices", second, "slice:b", "b"))
	if a, b := r.inc("yt_slices:"+first), r.inc("yt_slices:"+second); a == b {
		t.Fatalf("two incarnations share inc %s", a)
	}
}
