package effectrt

import (
	"testing"
	"time"
)

// TestD175NotAfterFromTheInvocation covers the two unproven parts of F-809
// (F-909): (a) on the first transition of a callable module the not_after
// root comes from the delivered command, and it is null for a command without
// one; (b) a child slot's deadline is the earlier of commit + timeout and the
// invocation's not_after, and a keyed module is not clamped.
func TestD175NotAfterFromTheInvocation(t *testing.T) {
	commit := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	t.Run("first transition reads the command's not_after", func(t *testing.T) {
		r := newRig(t, callableYAML("context_alert", "grafana.render_panel",
			`  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete","seen":epoch_ms(not_after)}}}'`))
		command := moduleCommand(r.def, "seen-1", "", 1)
		if err := deliverCommand(r.engine, command, 1); err != nil {
			t.Fatal(err)
		}
		published := r.publisher.bySubject("aegis.res.caller")
		if len(published) != 1 {
			t.Fatalf("caller results = %d, want one", len(published))
		}
		result := decodePublication[Result](t, published[0])
		want, ok := parseTime(command.NotAfter)
		if !ok {
			t.Fatalf("fixture not_after %q", command.NotAfter)
		}
		if seen, _ := result.Output["seen"].(float64); int64(seen) != want.UnixMilli() {
			t.Fatalf("seen = %#v, want %d (result %#v)", result.Output["seen"], want.UnixMilli(), result)
		}
	})
	t.Run("a command without not_after gives null", func(t *testing.T) {
		r := newRig(t, callableYAML("context_alert", "grafana.render_panel",
			`  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete","absent":not_after == null}}}'`))
		command := moduleCommand(r.def, "seen-2", "", 1)
		command.NotAfter = ""
		if err := deliverCommand(r.engine, command, 1); err != nil {
			t.Fatal(err)
		}
		published := r.publisher.bySubject("aegis.res.caller")
		if len(published) != 1 {
			t.Fatalf("caller results = %d, want one", len(published))
		}
		if result := decodePublication[Result](t, published[0]); result.Output["absent"] != true {
			t.Fatalf("not_after without a command deadline = %#v, want null", result)
		}
	})
	t.Run("a later command of a keyed module reads its own not_after", func(t *testing.T) {
		reply := `'{"state":"working","replies":[{"cmd_id":event.data.cmd_id,"status":"ok","output":{"outcome":"complete","seen":epoch_ms(not_after)}}]}'`
		r := newRig(t, keyedYAML("aggregate", "grafana.render_panel", "  start: "+reply+"\n  call: "+reply, false))
		first := moduleCommand(r.def, "keyed-1", "family:ITI-1", 1)
		second := moduleCommand(r.def, "keyed-2", "family:ITI-1", 1)
		second.NotAfter = "2026-11-22T10:30:00.000Z"
		if err := deliverCommand(r.engine, first, 1); err != nil {
			t.Fatal(err)
		}
		if err := deliverCommand(r.engine, second, 2); err != nil {
			t.Fatal(err)
		}
		published := r.publisher.bySubject("aegis.res.caller")
		if len(published) != 2 {
			t.Fatalf("caller results = %d, want two", len(published))
		}
		want, _ := parseTime(second.NotAfter)
		result := decodePublication[Result](t, published[1])
		if seen, _ := result.Output["seen"].(float64); result.CmdID != second.CmdID || int64(seen) != want.UnixMilli() {
			t.Fatalf("second reply = %#v, want seen %d", result, want.UnixMilli())
		}
	})
	callChild := `  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`
	clamp := []struct {
		name     string
		yaml     func() string
		key      string
		notAfter string
		want     time.Time
	}{
		{"a later invocation deadline keeps commit + timeout", func() string { return callableYAML("context_alert", "grafana.render_panel", callChild) },
			"", "2026-11-22T11:00:00.000Z", commit.Add(time.Minute)},
		{"an earlier invocation deadline clamps the child", func() string { return callableYAML("context_alert", "grafana.render_panel", callChild) },
			"", "2026-11-22T10:00:30.000Z", commit.Add(30 * time.Second)},
		{"a keyed module is not clamped", func() string { return keyedYAML("aggregate", "grafana.render_panel", callChild, false) },
			"family:ITI-1", "2026-11-22T10:00:30.000Z", commit.Add(time.Minute)},
	}
	for _, testCase := range clamp {
		t.Run(testCase.name, func(t *testing.T) {
			r := newRig(t, testCase.yaml())
			r.clock.Set(commit)
			command := moduleCommand(r.def, "clamp", testCase.key, 1)
			command.NotAfter = testCase.notAfter
			if err := deliverCommand(r.engine, command, 1); err != nil {
				t.Fatal(err)
			}
			slot := moduleRecord(t, r, command).Slots["q"]
			if slot == nil || !slot.CommitAt.Equal(commit) {
				t.Fatalf("slot %#v, want a commit at %s", slot, commit)
			}
			if !slot.Deadline.Equal(testCase.want) {
				t.Fatalf("slot deadline = %s, want %s", slot.Deadline, testCase.want)
			}
			child := latestCommand(t, r)
			if deadline, ok := parseTime(child.NotAfter); !ok || !deadline.Equal(testCase.want) {
				t.Fatalf("child not_after = %q, want %s", child.NotAfter, testCase.want)
			}
		})
	}
}
