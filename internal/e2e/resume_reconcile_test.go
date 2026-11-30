package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	_ "github.com/askripe/aegis/internal/modules/reconcile"

	"github.com/askripe/aegis/internal/effectrt"
)

// resumeRig drives the shipped reconciliation pipeline end to end on the
// in-memory stores: the operator resume request, the reconcile_gate process
// that turns it into a force run, and the reconcile process that scans the
// data bucket, asks the YouTrack double and publishes its repairs.
type resumeRig struct {
	t        *testing.T
	proc     *memoryStore
	data     *memoryStore
	catalog  *memoryStore
	halts    *effectrt.HaltSet
	engines  map[string]*effectrt.Engine
	timers   map[string]effectrt.Timer
	queue    []effectrt.Publication
	attempts []effectrt.Publication
	// buckets backs the store.scan double (alias -> key -> value).
	buckets map[string]map[string]any
	// issues is the YouTrack double: issue -> youtrack.get_issue output.
	issues  map[string]map[string]any
	search  []any
	objects map[string]map[string]any
	logs    bytes.Buffer
	now     time.Time
	seq     uint64
}

func newResumeRig(t *testing.T) *resumeRig {
	t.Helper()
	_, source, _, _ := runtime.Caller(0)
	root := filepath.Clean(filepath.Join(filepath.Dir(source), "..", ".."))
	dir := t.TempDir()
	for _, folder := range []string{"processes", "settings"} {
		if err := os.MkdirAll(filepath.Join(dir, folder), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"reconcile_gate", "reconcile"} {
		copyTestFile(t, filepath.Join(root, "procedures", "processes", name+".yaml"), filepath.Join(dir, "processes", name+".yaml"))
	}
	copyTestFile(t, filepath.Join(root, "procedures", "settings", "reconcile.yaml"), filepath.Join(dir, "settings", "reconcile.yaml"))
	loaded, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	for _, name := range []string{"reconcile_gate", "reconcile"} {
		if reason, disabled := loaded.Disabled[name]; disabled {
			t.Fatalf("%s disabled: %s", name, reason)
		}
	}
	r := &resumeRig{
		t: t, proc: newMemoryStore(), data: newMemoryStore(), catalog: newMemoryStore(),
		halts: effectrt.NewHaltSet(), engines: map[string]*effectrt.Engine{},
		timers:  map[string]effectrt.Timer{},
		buckets: map[string]map[string]any{"data": {}, "effects": {}, "proc": {}},
		issues:  map[string]map[string]any{}, objects: map[string]map[string]any{},
		now: time.Date(2026, 11, 24, 2, 0, 0, 0, time.UTC),
	}
	scheduler := SchedulerFuncs{
		ArmFunc: func(_ context.Context, timer effectrt.Timer) error {
			if _, exists := r.timers[timer.TimerID]; !exists {
				r.timers[timer.TimerID] = timer
			}
			return nil
		},
		CancelFunc: func(_ context.Context, timerID string) error {
			delete(r.timers, timerID)
			return nil
		},
	}
	resolver := ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
		return effectrt.TargetResolution{Status: "available"}, nil
	})
	for _, name := range []string{"reconcile_gate", "reconcile"} {
		engine, err := effectrt.New(loaded.Definitions[name], effectrt.Dependencies{
			Proc: r.proc, Data: r.data, Catalog: r.catalog, Publisher: r, Scheduler: scheduler,
			Resolver: resolver, Modules: loaded.Definitions, Halts: r.halts, Clock: func() time.Time { return r.now },
			Logger: slog.New(slog.NewJSONHandler(&r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
			Group:  effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
		})
		if err != nil {
			t.Fatalf("engine %s: %v", name, err)
		}
		r.engines[name] = engine
	}
	return r
}

func (r *resumeRig) Publish(_ context.Context, publication effectrt.Publication) error {
	publication.Data = append([]byte(nil), publication.Data...)
	r.queue = append(r.queue, publication)
	r.attempts = append(r.attempts, publication)
	return nil
}

// drain routes every queued publication and then fires domain timers in due
// order until the pipeline is idle. Slot timers of answered calls and the
// self-re-arming sys:idle/sys:lifetime timers are skipped: results settle the
// former long before their deadline and the run under test never reaches the
// latter.
func (r *resumeRig) drain() error {
	for step := 0; step < 20000; step++ {
		if len(r.queue) > 0 {
			publication := r.queue[0]
			r.queue = r.queue[1:]
			if err := r.route(publication); err != nil {
				return err
			}
			continue
		}
		timer, ok := r.nextTimer()
		if !ok {
			return nil
		}
		r.now = timer.Due
		if err := r.deliver(strings.TrimPrefix(timer.Subject, "aegis.timer."), timer.Subject, timer.MsgID, timer.Data); err != nil {
			return err
		}
	}
	return errors.New("resume rig did not quiesce")
}

func (r *resumeRig) nextTimer() (effectrt.Timer, bool) {
	pending := make([]effectrt.Timer, 0, len(r.timers))
	for _, timer := range r.timers {
		if strings.HasPrefix(timer.Name, "slot:") || strings.HasPrefix(timer.Name, "sys:") {
			continue
		}
		pending = append(pending, timer)
	}
	if len(pending) == 0 {
		return effectrt.Timer{}, false
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].Due.Before(pending[j].Due) })
	timer := pending[0]
	delete(r.timers, timer.TimerID)
	return timer, true
}

func (r *resumeRig) route(publication effectrt.Publication) error {
	switch {
	case strings.HasPrefix(publication.Subject, "aegis.cmd."):
		return r.answerCommand(publication)
	case publication.Subject == "aegis.reconcile.run":
		return r.deliver("reconcile", publication.Subject, publication.MsgID, publication.Data)
	case publication.Subject == "aegis.sig.reconcile_gate":
		return r.deliver("reconcile_gate", publication.Subject, publication.MsgID, publication.Data)
	case publication.Subject == "aegis.reconcile.request":
		return r.deliver("reconcile_gate", publication.Subject, publication.MsgID, publication.Data)
	default:
		// aegis.reconcile.report and the synthetic resolution stay recorded.
		return nil
	}
}

func (r *resumeRig) deliver(engineType, subject, msgID string, data []byte) error {
	engine := r.engines[engineType]
	if engine == nil {
		return nil
	}
	r.seq++
	return engine.Handle(context.Background(), effectrt.Delivery{
		Type: engineType, Subject: subject, Data: data, MsgID: msgID,
		Seq: r.seq, StreamTime: r.now,
	})
}

// answerCommand is the YouTrack and storage double behind the effector
// subjects the reconcile process calls.
func (r *resumeRig) answerCommand(publication effectrt.Publication) error {
	var command effectrt.Command
	if err := json.Unmarshal(publication.Data, &command); err != nil {
		return err
	}
	var output map[string]any
	switch command.Target + "." + command.Op {
	case "store.scan":
		output = r.scan(command.Args)
	case "store.get":
		alias, _ := command.Args["bucket_alias"].(string)
		key, _ := command.Args["key"].(string)
		value, found := r.buckets[alias][key]
		if !found {
			output = map[string]any{"outcome": "absent"}
		} else {
			output = map[string]any{"outcome": "found", "value": value, "revision": 1}
		}
	case "objects.put":
		name, _ := command.Args["name"].(string)
		content, _ := command.Args["content"].(map[string]any)
		r.objects[name] = content
		output = map[string]any{"outcome": "stored", "ref": map[string]any{"bucket": "aegis_blobs", "name": name}}
	case "youtrack.search_issues":
		output = map[string]any{"outcome": "ok", "items": r.search, "truncated": false}
	case "youtrack.get_issue":
		issue, _ := command.Args["issue"].(string)
		if found, ok := r.issues[issue]; ok {
			output = found
		} else {
			output = map[string]any{"outcome": "not_found"}
		}
	case "youtrack.comment":
		output = map[string]any{"outcome": "ok", "changed": true}
	case "youtrack.set_state":
		output = map[string]any{"outcome": "ok", "changed": true}
	case "youtrack.link_issues":
		output = map[string]any{"outcome": "ok", "changed": true}
	default:
		return fmt.Errorf("resume rig: unexpected operation %s.%s", command.Target, command.Op)
	}
	result := effectrt.Result{
		V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey, Corr: command.Corr,
		Target: command.Target, Op: command.Op, Caller: command.Caller, Status: "ok", Output: output,
		Attempts: 1, FinishedAt: r.now.UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return r.deliver(command.Caller.Type, command.ReplyTo, "res:"+command.CmdID, encoded)
}

func (r *resumeRig) scan(args map[string]any) map[string]any {
	alias, _ := args["bucket_alias"].(string)
	prefix, _ := args["prefix"].(string)
	keys := make([]string, 0, len(r.buckets[alias]))
	for key := range r.buckets[alias] {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	offset := 0
	if cursor, ok := args["cursor"].(string); ok && cursor != "" {
		if _, err := fmt.Sscan(cursor, &offset); err != nil {
			return map[string]any{"outcome": "page", "items": []any{}, "next_cursor": nil}
		}
	}
	if offset > len(keys) {
		offset = len(keys)
	}
	end := offset + 500
	if end > len(keys) {
		end = len(keys)
	}
	items := make([]any, 0, end-offset)
	for _, key := range keys[offset:end] {
		items = append(items, map[string]any{"key": key, "value": r.buckets[alias][key], "revision": 1})
	}
	var next any
	if end < len(keys) {
		next = fmt.Sprintf("%d", end)
	}
	return map[string]any{"outcome": "page", "items": items, "next_cursor": next}
}

func (r *resumeRig) publicationsFor(subject string) []effectrt.Publication {
	out := []effectrt.Publication{}
	for _, publication := range r.attempts {
		if publication.Subject == subject {
			out = append(out, publication)
		}
	}
	return out
}

func (r *resumeRig) record(processType, key string) effectrt.Record {
	r.t.Helper()
	entry, err := r.proc.Get(context.Background(), "proc."+processType+"."+effectrt.ProcessID(processType, key))
	if err != nil {
		r.t.Fatalf("load %s record %s: %v", processType, key, err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		r.t.Fatal(err)
	}
	return record
}

// TestEFR29ResumeReconciles drives the EFR-29 "Resume reconciles" THEN end to
// end: the module is halted after compensation reopened the link of a ticket
// that YouTrack has since resolved; the operator resumes the module; the
// published request reaches the shipped reconcile_gate and reconcile
// processes; the run reports SRE-12 as state_mismatch and publishes its
// synthetic resolution.
func TestEFR29ResumeReconciles(t *testing.T) {
	const linkHash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const requestID = "01JTESTRESUMEE2E0000000000000A"
	rig := newResumeRig(t)
	opened := rig.now.Add(-2 * time.Hour)
	resolved := int64(1795483200000) // 2026-11-24T01:20:00Z, before the run
	// The closure group operation compensated and reopened the link; SRE-12 is
	// resolved in YouTrack while the link still carries it open.
	rig.buckets["data"]["link."+linkHash] = map[string]any{
		"state": "open", "episode": "42", "ticket": "SRE-12",
		"start_at": opened.UTC().Format(time.RFC3339Nano),
		"data":     map[string]any{"episode": "42", "ticket": "SRE-12"},
	}
	rig.search = []any{map[string]any{
		"issue": "SRE-12", "resolved": resolved, "state": "Fixed", "marker": nil, "own": true,
	}}
	rig.issues["SRE-12"] = map[string]any{
		"outcome": "found", "resolved": resolved, "state": "Fixed", "marker": nil, "reporter_own": true,
	}
	// The halt: three consecutive closure group failures stopped the type.
	if _, err := rig.catalog.Create(context.Background(), "halt.closure", []byte(`{"failures":3,"halted":true,"since":"2026-11-24T01:00:00.000Z","last_op":"grp:closure:halted"}`)); err != nil {
		t.Fatal(err)
	}
	rig.halts.Set("closure", true, 3, "grp:closure:halted")
	if err := rig.drain(); err != nil {
		t.Fatal(err)
	}

	// WHEN the operator runs `aegis module resume closure`.
	if err := effectrt.ResumeModule(context.Background(), rig.catalog, rig, rig.halts, "closure", requestID, effectrt.ForceValues{
		CloseState: "Done", RelinkState: "Duplicate", RelinkLinkType: "duplicates",
	}); err != nil {
		t.Fatal(err)
	}
	// THEN the hosts fetch the closure consumers again: the shared gate opens.
	if rig.halts.Halted("closure") {
		t.Fatal("resume left the closure fetch gate halted")
	}
	entry, err := rig.catalog.Get(context.Background(), "halt.closure")
	if err != nil {
		t.Fatal(err)
	}
	var halt effectrt.HaltRecord
	if err := json.Unmarshal(entry.Value, &halt); err != nil {
		t.Fatal(err)
	}
	if halt.Halted || halt.Failures != 0 {
		t.Fatalf("resume halt record = %+v", halt)
	}
	if err := rig.drain(); err != nil {
		t.Fatal(err)
	}

	// A force reconciliation of scope all ran: the gate turned the request into
	// exactly one run event.
	runs := rig.publicationsFor("aegis.reconcile.run")
	if len(runs) != 1 {
		t.Fatalf("resume produced %d runs, want one: %+v", len(runs), rig.attempts)
	}
	var runBody map[string]any
	if err := json.Unmarshal(runs[0].Data, &runBody); err != nil {
		t.Fatal(err)
	}
	run, _ := runBody["run"].(string)
	if runBody["scope"] != "all" || runBody["mode"] != "force" || runBody["by"] != "resume:closure" {
		t.Fatalf("run body = %#v", runBody)
	}
	// E-25 / F-166 (P-32): the resume force request carries the commands
	// values, and the gate forwards them into the run.
	if runBody["close_state"] != "Done" || runBody["relink_state"] != "Duplicate" || runBody["relink_link_type"] != "duplicates" {
		t.Fatalf("run force values = %#v", runBody)
	}
	runRecord := rig.record("reconcile", run)
	if runRecord.State != "finished" {
		t.Fatalf("run ended in state %s status %s: %+v\nlogs:\n%s", runRecord.State, runRecord.Status, runRecord.Result, rig.logs.String())
	}
	gate := rig.record("reconcile_gate", "all")
	if running, _ := gate.Data["running"].(string); running != "" {
		t.Fatalf("gate still tracks a running reconciliation: %#v", gate.Data)
	}

	// It reported SRE-12 as state_mismatch.
	reports := rig.publicationsFor("aegis.reconcile.report")
	if len(reports) != 1 {
		t.Fatalf("reconciliation published %d reports, want one", len(reports))
	}
	var report struct {
		Counts   map[string]any   `json:"counts"`
		Findings []map[string]any `json:"findings"`
	}
	if err := json.Unmarshal(reports[0].Data, &report); err != nil {
		t.Fatal(err)
	}
	if report.Counts["state_mismatch"] != float64(1) {
		t.Fatalf("state_mismatch count = %#v, findings = %#v", report.Counts["state_mismatch"], report.Findings)
	}
	var mismatch map[string]any
	for _, finding := range report.Findings {
		if finding["category"] == "state_mismatch" {
			mismatch = finding
			break
		}
	}
	if mismatch == nil {
		t.Fatalf("no state_mismatch finding in %#v", report.Findings)
	}
	if mismatch["issue"] != "SRE-12" || mismatch["link"] != "link."+linkHash ||
		mismatch["link_state"] != "open" || mismatch["mismatch"] != "open" {
		t.Fatalf("state_mismatch finding = %#v", mismatch)
	}

	// And it published the synthetic resolution for SRE-12. The landed D-31
	// shape carries the origin as the envelope body members body.source/by
	// ("reconcile" / "resume:closure"); the ING-3 envelope stays closed.
	resolutions := rig.publicationsFor("aegis.in.youtrack.state")
	if len(resolutions) != 1 {
		t.Fatalf("reconciliation published %d synthetic resolutions, want one: %+v", len(resolutions), rig.attempts)
	}
	if !strings.HasPrefix(resolutions[0].MsgID, "in:yts:") {
		t.Fatalf("resolution message id = %s", resolutions[0].MsgID)
	}
	var envelope struct {
		V         int            `json:"v"`
		Kind      string         `json:"kind"`
		Source    string         `json:"source"`
		Type      string         `json:"type"`
		Ingress   string         `json:"ingress"`
		Origin    string         `json:"origin"`
		By        string         `json:"by"`
		Principal string         `json:"principal"`
		Body      map[string]any `json:"body"`
	}
	if err := json.Unmarshal(resolutions[0].Data, &envelope); err != nil {
		t.Fatal(err)
	}
	// D-31: the origin of a reconciliation resolution lives inside the body
	// (body.source, body.by); the ING-3 envelope stays closed.
	if envelope.Kind != "hook" || envelope.Source != "youtrack" || envelope.Type != "state" ||
		envelope.Principal != "aegis" || envelope.Ingress != "reconcile" {
		t.Fatalf("synthetic resolution envelope = %+v", envelope)
	}
	if envelope.Origin != "" || envelope.By != "" {
		t.Fatalf("synthetic resolution carries envelope origin/by outside ING-3: %+v", envelope)
	}
	if envelope.Body["issue"] != "SRE-12" || envelope.Body["resolved"] != true {
		t.Fatalf("synthetic resolution body = %#v", envelope.Body)
	}
	if envelope.Body["source"] != "reconcile" || envelope.Body["by"] != "resume:closure" {
		t.Fatalf("resolution body source/by = %#v", envelope.Body)
	}
	if changed, _ := envelope.Body["changed_at"].(float64); changed != float64(resolved) {
		t.Fatalf("resolution changed_at = %#v, want %d", envelope.Body["changed_at"], resolved)
	}
}
