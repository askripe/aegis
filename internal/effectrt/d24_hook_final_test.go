package effectrt

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

type hookFinalRig struct {
	engine    *Engine
	publisher *publicationLog
	log       *metricLog
}

func newHookFinalRig(t *testing.T, yamlText string) *hookFinalRig {
	t.Helper()
	def, err := ParseDefinition([]byte(yamlText), "test.yaml")
	if err != nil {
		t.Fatalf("ParseDefinition: %v", err)
	}
	log := &metricLog{}
	metrics := log.metrics()
	metrics.HookFinalFunc = func(source, unit, hookAt string, final time.Time) {
		if final.IsZero() {
			log.add("zero final time")
		}
		log.add("final %s %s %s", source, unit, hookAt)
	}
	publisher := &publicationLog{}
	engine, err := New(def, Dependencies{
		Proc: newMemStore(), Data: newMemStore(), Catalog: newMemStore(), Publisher: publisher,
		Scheduler: newSchedulerLog(), Modules: Catalog{def.Name: def}, Clock: newFakeClock().Now,
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), Metrics: metrics,
		Group: GroupOptions{StepWait: time.Minute, HaltAfter: 3},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &hookFinalRig{engine: engine, publisher: publisher, log: log}
}

func (r *hookFinalRig) handle(t *testing.T, subject, msgID string, seq uint64, headers map[string]string) {
	t.Helper()
	if err := r.engine.Handle(context.Background(), Delivery{Subject: subject, Data: []byte(`{"ticket":"SRE-12"}`), MsgID: msgID, Seq: seq, Headers: headers}); err != nil {
		t.Fatalf("handle %s: %v", msgID, err)
	}
}

// TestOBS9_D24_ProcessFinishObservesHookFinal checks that a process observes
// aegis_hook_final_seconds exactly once, when its final transition commits,
// with the source and acceptance time carried by the event that finished it,
// and that the commands it emits on the way carry both headers on.
func TestOBS9_D24_ProcessFinishObservesHookFinal(t *testing.T) {
	hook := map[string]string{"Aegis-Hook-At": "1800000000000", "Aegis-Hook-Source": "alertmanager"}
	t.Run("header carried to the command and final observed once", func(t *testing.T) {
		r := newHookFinalRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'
  signal: 'event.subject == "aegis.ticket.closed" ? {"state":"done","result":{"outcome":"complete"}} : {"state":"working"}'`))
		r.handle(t, "aegis.ticket", "m1", 1, hook)
		commands := r.publisher.bySubject("aegis.cmd.grafana.render_panel")
		if len(commands) != 1 || commands[0].Headers["Aegis-Hook-Source"] != "alertmanager" || commands[0].Headers["Aegis-Hook-At"] != "1800000000000" {
			t.Fatalf("emitted commands = %+v", commands)
		}
		r.handle(t, "aegis.ticket.repeat", "m2", 2, hook)
		if got := r.log.has("final alertmanager enrich 1800000000000"); got != 0 {
			t.Fatalf("a non-final transition observed hook final: %v", r.log.snapshot())
		}
		// NATS header names may arrive in another case.
		r.handle(t, "aegis.ticket.closed", "m3", 3, map[string]string{"aegis-hook-at": "1800000000000", "AEGIS-HOOK-SOURCE": "alertmanager"})
		if got := r.log.has("final alertmanager enrich 1800000000000"); got != 1 {
			t.Fatalf("final observations = %d; events %v", got, r.log.snapshot())
		}
		r.handle(t, "aegis.ticket.closed", "m3", 3, hook)
		if got := r.log.has("final alertmanager enrich 1800000000000"); got != 1 {
			t.Fatalf("a redelivered final event observed again: %v", r.log.snapshot())
		}
		if r.log.has("zero final time") != 0 {
			t.Fatal("the final event time was not set")
		}
	})
	t.Run("a failed process finishes its path too", func(t *testing.T) {
		r := newHookFinalRig(t, rootYAML(`  start: '{"state": event.data.missing_member}'`))
		r.handle(t, "aegis.ticket", "m1", 1, map[string]string{"Aegis-Hook-At": "1800000000000", "Aegis-Hook-Source": "youtrack"})
		if got := r.log.has("transition enrich start failed"); got != 1 {
			t.Fatalf("failed transitions = %d; events %v", got, r.log.snapshot())
		}
		if got := r.log.has("final youtrack enrich 1800000000000"); got != 1 {
			t.Fatalf("final observations of a failed process = %d; events %v", got, r.log.snapshot())
		}
	})
	t.Run("a path without hook headers passes empty values", func(t *testing.T) {
		r := newHookFinalRig(t, rootYAML(`  start: '{"state":"done","result":{"outcome":"complete"}}'`))
		r.handle(t, "aegis.ticket", "m1", 1, nil)
		if got := r.log.has("final  enrich "); got != 1 {
			t.Fatalf("final observations without headers = %d; events %v", got, r.log.snapshot())
		}
	})
	t.Run("MetricsFuncs without a callback is a no-op", func(t *testing.T) {
		MetricsFuncs{}.HookFinal("alertmanager", "enrich", "1", time.Now())
	})
}

func TestOBS9_D24_HeaderValueIgnoresCase(t *testing.T) {
	headers := map[string]string{"aegis-hook-source": "youtrack", "Aegis-Hook-At": "1"}
	if got := headerValue(headers, "Aegis-Hook-Source"); got != "youtrack" {
		t.Fatalf("case-insensitive lookup = %q", got)
	}
	if got := headerValue(headers, "Aegis-Hook-At"); got != "1" {
		t.Fatalf("exact lookup = %q", got)
	}
	if got := headerValue(nil, "Aegis-Hook-At"); got != "" {
		t.Fatalf("lookup in nil headers = %q", got)
	}
}
