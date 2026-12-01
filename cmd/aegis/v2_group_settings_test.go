package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// groupSettingsProcess starts one single-step close group operation per
// ticket; its answers arrive on aegis.sig.grouper.
const groupSettingsProcess = `kind: process
name: grouper
initial: idle
start:
  - subject: aegis.test.grouper
    key: 'event.data.ticket'
signals:
  - subject: aegis.sig.grouper
    key: 'event.data.ticket'
targets: []
states:
  idle: {}
  working: {}
  done:
    terminal: true
transitions:
  start: '{"state":"working","group":{"op":"grp:"+sha256("grouper\n"+event.data.ticket).substring(0,32)+":"+event.id,"kind":"close","ticket":event.data.ticket,"steps":[{"key":"K","signal":{"key":"K","ticket":event.data.ticket}}]}}'
  signal: '{"state":"working"}'
  group: '{"state":"working","data":{"groups":data.groups,"last":event.data}}'
`

// TestEFR28_29_HostAppliesConfiguredGroupSettings runs the real host role
// composition and proves that runtime.group.step_wait (EFR-28) and
// runtime.group.halt_after (EFR-29), as read into config.HostConfig, reach the
// effect runtime: the group operation carries the configured step wait, and
// one failed operation halts the type when halt_after is 1, while the defaults
// (10 min, 3) keep the type running after one failure.
func TestEFR28_29_HostAppliesConfiguredGroupSettings(t *testing.T) {
	for _, tc := range []struct {
		name       string
		stepWait   time.Duration
		haltAfter  int
		wantWait   string
		wantHalted bool
	}{
		{name: "configured", stepWait: 7 * time.Minute, haltAfter: 1, wantWait: "7m0s", wantHalted: true},
		{name: "defaults", wantWait: "10m0s", wantHalted: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := testnats.Start(t)
			dir := t.TempDir()
			writeProcess(t, dir, "grouper", groupSettingsProcess)
			cfg := roleTestConfig(t, server.URL(), dir)
			cfg.Host.GroupStepWait, cfg.Host.GroupHaltAfter = tc.stepWait, tc.haltAfter
			checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			defer checkConn.Close()
			var output lockedBuf
			logger := slog.New(slog.NewJSONHandler(&output, nil))
			ctx, cancel := context.WithCancelCause(context.Background())
			result := make(chan error, 1)
			go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.RoleHost}, logger) }()
			admin := waitAdminAddress(t, &output, "admin", result)
			readyResponse := getEventually(t, "http://"+admin+"/readyz")
			readyResponse.Body.Close()

			ticket := "OPS-" + tc.name
			pid := effectrt.ProcessID("grouper", ticket)
			op := "grp:" + pid + ":start-" + tc.name
			if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{
				Subject: "aegis.test.grouper", MsgID: "start-" + tc.name, Data: []byte(fmt.Sprintf(`{"ticket":%q}`, ticket)),
			}); err != nil {
				t.Fatal(err)
			}
			proc, err := checkConn.Store(store.KindProc)
			if err != nil {
				t.Fatal(err)
			}
			var group map[string]any
			waitCondition(t, 10*time.Second, func() bool {
				entry, err := proc.Get(context.Background(), "proc.grouper."+pid)
				if err != nil {
					return false
				}
				var record effectrt.Record
				if json.Unmarshal(entry.Value, &record) != nil {
					return false
				}
				groups, _ := record.Data["groups"].(map[string]any)
				group, _ = groups[op].(map[string]any)
				return group != nil
			}, "group operation was not started by the host")
			if group["step_wait"] != tc.wantWait {
				t.Fatalf("group step_wait = %v, want %s (runtime.group.step_wait)", group["step_wait"], tc.wantWait)
			}

			answer := fmt.Sprintf(`{"ticket":%q,"op":%q,"key":"K","status":"rejected","reason":"fatal"}`, ticket, op)
			if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{
				Subject: "aegis.sig.grouper", MsgID: "answer-" + tc.name, Data: []byte(answer),
			}); err != nil {
				t.Fatal(err)
			}
			catalog, err := checkConn.Store(store.KindCatalog)
			if err != nil {
				t.Fatal(err)
			}
			var halt effectrt.HaltRecord
			waitCondition(t, 10*time.Second, func() bool {
				entry, err := catalog.Get(context.Background(), "halt.grouper")
				if err != nil {
					return false
				}
				return json.Unmarshal(entry.Value, &halt) == nil && halt.Failures == 1
			}, "the failed group operation was not counted in halt.grouper")
			if halt.Halted != tc.wantHalted {
				t.Fatalf("halt.grouper = %+v, want halted %v after one failure (runtime.group.halt_after)", halt, tc.wantHalted)
			}
			if tc.wantHalted {
				waitSeries(t, admin, []seriesCheck{{`aegis_module_halted{type="grouper"}`, equal(1), "1"}})
			} else {
				waitSeries(t, admin, []seriesCheck{{`aegis_module_halted{type="grouper"}`, equal(0), "0"}})
			}
			cancel(core.Stop{Signal: "SIGTERM"})
			if err := <-result; err != nil {
				t.Fatal(err)
			}
		})
	}
}
