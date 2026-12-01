package effectrt

import (
	"testing"

	"github.com/askripe/aegis/internal/logcheck"
)

func assertHandleLevelResultDrop(t *testing.T, r *rig, command Command, reason string, sequence uint64) {
	t.Helper()
	before := currentRecord(t, r, "OPS-12").Revision()
	if err := respondToCommand(t, r.engine, command, "ok", sequence); err != nil {
		t.Fatalf("dropped result was not acknowledged: %v", err)
	}
	if after := currentRecord(t, r, "OPS-12").Revision(); after != before {
		t.Fatalf("dropped result changed revision %d to %d", before, after)
	}
	drops := logcheck.Find(r.logger.String(), "result dropped")
	if len(drops) != 1 || drops[0].Level != "WARN" || drops[0].String("reason") != reason {
		t.Fatalf("drop records = %v, want one WARN %s", drops, reason)
	}
}

func TestEFR12HandleLevelDropReasons(t *testing.T) {
	t.Run("terminal process", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"done","result":{"status":"ok","output":{"outcome":"complete"}}}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		record := currentRecord(t, r, "OPS-12")
		command := Command{CmdID: "late", EffectKey: "effect-late", Corr: "corr-late", Target: "grafana", Op: "render_panel",
			ReplyTo: "aegis.res.enrich", Caller: Caller{Type: "enrich", PID: record.PID, Slot: "q", Gen: 1}}
		assertHandleLevelResultDrop(t, r, command, "terminal_process", 2)
	})

	t.Run("unknown slot", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		command := latestCommand(t, r)
		command.Caller.Slot = "unknown"
		assertHandleLevelResultDrop(t, r, command, "unknown_slot", 2)
	})

	t.Run("command and correlation mismatch", func(t *testing.T) {
		for _, mismatch := range []string{"cmd_id", "corr"} {
			t.Run(mismatch, func(t *testing.T) {
				r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  result: '{"state":"working"}'`))
				startEvent(t, r.engine, "OPS-12", "m1", nil)
				command := latestCommand(t, r)
				if mismatch == "cmd_id" {
					command.CmdID = "different"
				} else {
					command.Corr = "different"
				}
				assertHandleLevelResultDrop(t, r, command, "id_mismatch", 2)
			})
		}
	})
}
