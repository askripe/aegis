package ticket

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// zzReconcileSettings reads the shipped reconcile settings document for the
// real reconcile process definition used by the repair test below.
func zzReconcileSettings(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "settings", "reconcile.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var settings map[string]any
	if err := json.Unmarshal(raw, &settings); err != nil {
		t.Fatalf("reconcile settings: %v", err)
	}
	return settings
}

// zzSeedRepairDispatch seeds a reconcile process record of a forced run in the
// repair_dispatch state with one retry_create repair queued and its dispatch
// timer pending, exactly as the repair plan of a real run leaves it.
func zzSeedRepairDispatch(t *testing.T, r *rig) (string, string) {
	t.Helper()
	pid := effectrt.ProcessID("reconcile", "all:req-1")
	due := r.now.Add(time.Second)
	timerID := effectrt.TimerID(pid, "repair_dispatch", 1)
	payload, err := json.Marshal(map[string]any{
		"v": 1, "kind": "timer", "timer_id": timerID, "name": "repair_dispatch",
		"pid": pid, "type": "reconcile", "gen": 1, "due": due.UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		t.Fatal(err)
	}
	started := r.now.Add(-time.Minute)
	record := map[string]any{
		"type": "reconcile", "pid": pid, "key": "all:req-1",
		"status": "running", "state": "repair_dispatch",
		"data": map[string]any{
			"run": "all:req-1", "scope": "all", "mode": "force",
			"close_state": "Done", "relink_state": "Duplicate", "relink_link_type": "duplicates",
			"by": "ivanov", "trigger": "test", "reply_to": nil,
			"started_at": started.UTC().Format(time.RFC3339Nano), "started_ms": started.UnixMilli(),
			"finished_at": nil, "partial": false,
			"yt_calls": 0, "yt_limit": 200,
			"counts": map[string]any{}, "findings": []any{}, "repairs": []any{},
			"repair_queue": []any{map[string]any{
				"category": "ticket_unbound", "action": "retry_create",
				"hash": testHash, "episode": "4868", "issue": "", "duplicate": "",
			}},
			"current_repair": nil, "repaired": 0,
			"pending_sinks": 0, "sink_args": map[string]any{}, "reply_args": map[string]any{},
			"stopped": nil,
		},
		"start_at":    started.UTC().Format(time.RFC3339Nano),
		"transitions": 0,
		"slots":       map[string]any{},
		"timers": map[string]any{
			"repair_dispatch": map[string]any{
				"timer_id": timerID, "name": "repair_dispatch", "gen": 1,
				"due": due.UTC().Format(time.RFC3339Nano), "status": "pending",
				"subject": "aegis.timer.reconcile", "msg_id": "timer:" + timerID,
				"data": json.RawMessage(payload),
			},
		},
		"pending": []any{}, "event_ids": []any{},
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.proc.Create(context.Background(), "proc.reconcile."+pid, raw); err != nil {
		t.Fatalf("seed reconcile record: %v", err)
	}
	return pid, timerID
}

// TestF256ReconcileRepairRearsTicketCreate runs the RCN-15 scenario "Failed
// create repaired" end to end: the real reconcile.yaml repair_dispatch timer
// publishes its actual aegis.sig.ticket retry_create repair, and that
// publication is delivered verbatim to the real ticket engine of a link whose
// create failed terminally. Exactly one create_issue is re-armed and it keeps
// the identity marker.
func TestF256ReconcileRepairRearsTicketCreate(t *testing.T) {
	rcn := newRig(t, "reconcile", zzReconcileSettings(t))
	pid, timerID := zzSeedRepairDispatch(t, rcn)
	rcn.seq++
	rcn.now = rcn.now.Add(time.Second)
	if err := rcn.engine.Handle(context.Background(), effectrt.Delivery{
		Subject: "aegis.timer.reconcile", Data: func() []byte {
			raw, _ := json.Marshal(map[string]any{
				"v": 1, "kind": "timer", "timer_id": timerID, "name": "repair_dispatch",
				"pid": pid, "type": "reconcile", "gen": 1,
				"due": rcn.now.UTC().Format(time.RFC3339Nano),
			})
			return raw
		}(), MsgID: "timer:" + timerID + ":zz", Seq: rcn.seq, StreamTime: rcn.now,
	}); err != nil {
		t.Fatalf("repair_dispatch timer: %v\nlogs: %s", err, rcn.logs.String())
	}
	signals := rcn.publications("aegis.sig.ticket")
	if len(signals) != 1 {
		t.Fatalf("got %d retry_create signals, want 1\nlogs: %s", len(signals), rcn.logs.String())
	}
	var body map[string]any
	if err := json.Unmarshal(signals[0].Data, &body); err != nil {
		t.Fatal(err)
	}
	if len(body) != 4 || body["signal"] != "retry_create" || body["from"] != "reconcile" ||
		body["by"] != "ivanov" || body["key"] != testHash+":4868" {
		t.Fatalf("retry_create repair is not the ticket control shape: %#v", body)
	}
	if signals[0].MsgID != "rcn-retry:"+testHash+":4868" {
		t.Fatalf("retry_create message id = %q", signals[0].MsgID)
	}

	tr := newTicketRig(t)
	first := startTicket(t, tr)
	tr.result(first, "failed", nil, &effectrt.Error{Class: "precondition", Code: "unknown_project"})
	if record := tr.requireRunning(ticketRecordKey); record.State != "failed" {
		t.Fatalf("create failure did not end in the failed state: %+v", record)
	}
	if err := tr.route(signals[0]); err != nil {
		t.Fatalf("route repair publication: %v\nlogs: %s", err, tr.logs.String())
	}
	creates := tr.commands("youtrack", "create_issue")
	if len(creates) != 2 {
		t.Fatalf("create_issue commands after the repair = %d, want 2\nlogs: %s", len(creates), tr.logs.String())
	}
	if creates[1].Args["marker"] != first.Args["marker"] {
		t.Fatalf("repaired create changed the marker: %v != %v", creates[1].Args["marker"], first.Args["marker"])
	}
	record := tr.requireRunning(ticketRecordKey)
	if record.State != "creating" {
		t.Fatalf("ticket process is not creating again: %+v", record)
	}
}
