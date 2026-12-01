package enrich

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/grafanalib"
	"gopkg.in/yaml.v3"
)

type ticketLifecycleResult struct {
	createArgs map[string]any
	attached   bool
	closed     bool
	state      string
}

func runTicketLifecycle(t *testing.T) ticketLifecycleResult {
	t.Helper()
	raw, err := os.ReadFile("../../../procedures/processes/ticket.yaml")
	if err != nil {
		t.Fatal(err)
	}
	def, err := effectrt.ParseDefinition(raw, "ticket.yaml")
	if err != nil {
		t.Fatal(err)
	}
	settingsRaw, err := os.ReadFile("../../../procedures/settings/ticket.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var settings map[string]any
	if err := yaml.Unmarshal(settingsRaw, &settings); err != nil {
		t.Fatal(err)
	}
	def.Settings = settings
	clock := &lockedClock{now: mustTime(t, "2026-11-22T10:00:00Z")}
	proc := newMemoryStore(clock.Now)
	data := newMemoryStore(clock.Now)
	publisher := &publicationMemory{}
	scheduler := newSchedulerMemory()
	engine, err := effectrt.New(def, effectrt.Dependencies{Proc: proc, Data: data, Publisher: publisher,
		Scheduler: scheduler, Clock: clock.Now, Logger: slog.New(slog.DiscardHandler),
		Group: effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3}})
	if err != nil {
		t.Fatal(err)
	}
	link := "link." + strings.Repeat("a", 64)
	event := map[string]any{
		"link": link, "episode": "42", "record": "record-1", "alert": 0,
		"alertname": "Latency", "status": "firing", "labels": map[string]any{},
		"starts_at": "2026-11-22T10:00:00Z", "runbook_url": "", "externalURL": "http://127.0.0.1/alerts", "ticket": "", "opened": true,
	}
	if err := engine.Handle(context.Background(), effectrt.Delivery{Type: "ticket", Subject: "aegis.link",
		Data: jsonBytes(t, event), MsgID: "linking:42", StreamTime: clock.Now()}); err != nil {
		t.Fatal(err)
	}
	var create effectrt.Command
	for _, publication := range publisher.snapshot() {
		if publication.Subject == "aegis.cmd.youtrack.create_issue" {
			if err := json.Unmarshal(publication.Data, &create); err != nil {
				t.Fatal(err)
			}
		}
	}
	if create.CmdID == "" {
		t.Fatal("ticket create command was not issued")
	}
	result := effectrt.Result{V: 1, Kind: "result", CmdID: create.CmdID, EffectKey: create.EffectKey,
		Corr: create.Corr, Target: create.Target, Op: create.Op, Caller: create.Caller,
		Status: "ok", Output: map[string]any{"issue": "OPS-1", "reused": false}, Attempts: 1,
		FinishedAt: "2026-11-22T10:01:00Z"}
	if err := engine.Handle(context.Background(), effectrt.Delivery{Type: "ticket", Subject: create.ReplyTo,
		Data: jsonBytes(t, result), MsgID: "res:" + create.CmdID, StreamTime: clock.Now()}); err != nil {
		t.Fatal(err)
	}
	attachedSignal := false
	for _, publication := range publisher.snapshot() {
		if publication.Subject == "aegis.sig.link" && strings.Contains(string(publication.Data), `"signal":"attach"`) {
			attachedSignal = true
		}
	}
	attached := map[string]any{"signal": "attached", "from": "link", "ticket": "OPS-1", "episode": "42", "link": link}
	if err := engine.Handle(context.Background(), effectrt.Delivery{Type: "ticket", Subject: "aegis.sig.ticket",
		Data: jsonBytes(t, attached), MsgID: "sig:attached:OPS-1", StreamTime: clock.Now()}); err != nil {
		t.Fatal(err)
	}
	closed := map[string]any{"schema_version": 1, "ticket": "OPS-1", "link": link, "episode": "42", "created_at": "2026-11-22T10:05:00Z"}
	if err := engine.Handle(context.Background(), effectrt.Delivery{Type: "ticket", Subject: "aegis.ticket.closed",
		Data: jsonBytes(t, closed), MsgID: "ticket-closed:OPS-1:42", StreamTime: mustTime(t, "2026-11-22T10:05:00Z")}); err != nil {
		t.Fatal(err)
	}
	key := "tkr." + strings.Repeat("a", 64) + ".42"
	entry, err := data.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	return ticketLifecycleResult{createArgs: create.Args, attached: attachedSignal && record.Data["ticket"] == "OPS-1",
		closed: record.State == "closed" && record.Status != "running", state: record.State}
}

func TestENR01SeparateEnrichmentProcess(t *testing.T) {
	t.Run("grafana down does not block tickets", func(t *testing.T) {
		withoutEnrich := runTicketLifecycle(t)

		r := newEnrichRig(t, twoItemSettings(t))
		commands := startFullPlan(t, r, "OPS-1")
		for _, command := range commands {
			r.mustRespond(command, "failed", map[string]any{"outcome": "failed", "items": []any{
				map[string]any{"key": "failed", "outcome": "failed", "error": map[string]any{"class": "transient", "code": "grafana_down"}},
			}}, &effectrt.Error{Class: "transient", Code: "grafana_down"}, mustTime(t, "2026-11-22T10:01:00Z"))
		}
		requireDecision(t, r.requireRecord("OPS-1"), "failed", "")

		withFailingEnrich := runTicketLifecycle(t)
		if !withoutEnrich.attached || !withoutEnrich.closed || !withFailingEnrich.attached || !withFailingEnrich.closed {
			t.Fatalf("ticket lifecycle differs: without=%#v failing=%#v", withoutEnrich, withFailingEnrich)
		}
		if !reflect.DeepEqual(withoutEnrich.createArgs, withFailingEnrich.createArgs) {
			t.Fatalf("create args differ:\n%#v\n%#v", withoutEnrich.createArgs, withFailingEnrich.createArgs)
		}
		if withoutEnrich.state != "closed" || withFailingEnrich.state != "closed" {
			t.Fatalf("ticket states = %s/%s", withoutEnrich.state, withFailingEnrich.state)
		}
	})

	t.Run("invalid settings leave ticketing running", func(t *testing.T) {
		raw, err := os.ReadFile("../../../procedures/settings/enrichment.yaml")
		if err != nil {
			t.Fatal(err)
		}
		mutated := strings.Replace(string(raw), "params: {c: rt, svc: router, kind: execution}}", "params: {c: rt, svc: router, kind: execution}, panles: []}", 1)
		if _, err := grafanalib.LoadSettings([]byte(mutated), grafanalib.LoadOptions{Datasources: map[string]string{"vm": "vm-uid"}}); err == nil || !strings.Contains(err.Error(), "panles") {
			t.Fatalf("invalid settings were not rejected with their path: %v", err)
		}
		result := runTicketLifecycle(t)
		if !result.attached || !result.closed || result.state != "closed" {
			t.Fatalf("ticket lifecycle depended on enrichment settings: %#v", result)
		}
	})

	t.Run("enrich has independent entry points and no close_on", func(t *testing.T) {
		def, err := loadBaseDefinition()
		if err != nil {
			t.Fatal(err)
		}
		if def.Name != "enrich" || def.Callable || !def.Lifetime.Open || len(def.Lifetime.CloseOn) != 0 {
			t.Fatalf("enrich lifecycle = %#v", def.Lifetime)
		}
		if len(def.Start) != 2 || len(def.Signals) != 4 {
			t.Fatalf("enrich entry points = %d/%d", len(def.Start), len(def.Signals))
		}
	})
}
