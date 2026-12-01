package effectrt

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/registry"
)

// TestREG9RunTimeUnavailableRows pins the on_unavailable rows of the REG-9
// run-time target check on the engine itself: a target the registry reports
// unavailable fails the call immediately when the call says fail (delayed EFC-3
// synthetic result, attempts 0, slot generation and deadline kept, WARN, no
// command) and is queued when the call says queue (command published, slot
// armed, no synthetic result).
func TestREG9RunTimeUnavailableRows(t *testing.T) {
	unavailable := ResolverFunc(func(context.Context, string) (TargetResolution, error) {
		return TargetResolution{Status: "unavailable"}, nil
	})
	t.Run("on_unavailable fail returns the synthetic result", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"legacy","target":"grafana.render_panel","args":{},"timeout":"1m","on_unavailable":"fail"}]}'
  result: '{"state":"working","data":{"code":result.error.code}}'`))
		r.engine.resolver = unavailable
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if len(r.publisher.bySubject("aegis.cmd.grafana.render_panel")) != 0 {
			t.Fatal("unavailable-fail command published")
		}
		results := r.publisher.bySubject("aegis.res.enrich")
		if len(results) != 1 {
			t.Fatalf("synthetic result absent: %#v", r.publisher.snapshot())
		}
		result := decodePublication[Result](t, results[0])
		if result.Attempts != 0 || result.Error.Class != "precondition" || result.Error.Code != "target_unavailable" {
			t.Fatalf("synthetic result %#v", result)
		}
		slot := currentRecord(t, r, "OPS-12").Slots["legacy"]
		if slot.Gen != 1 || slot.Deadline.IsZero() || slot.TimerID == "" {
			t.Fatalf("rejected slot lost generation/deadline: %#v", slot)
		}
		assertLogContains(t, r, "call rejected", "")
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.res.enrich", Data: results[0].Data, MsgID: results[0].MsgID, Seq: 2}); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "OPS-12")
		if record.Status != "running" || record.Data["code"] != "target_unavailable" || record.Slots["legacy"].Status != "failed" {
			t.Fatalf("type did not continue after the synthetic failure: %#v", record)
		}
	})
	t.Run("on_unavailable queue publishes the command", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"legacy","target":"grafana.render_panel","args":{},"timeout":"1m","on_unavailable":"queue"}]}'`))
		r.engine.resolver = unavailable
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		commands := r.publisher.bySubject("aegis.cmd.grafana.render_panel")
		if len(commands) != 1 {
			t.Fatalf("queued command not published: %#v", r.publisher.snapshot())
		}
		if len(r.publisher.bySubject("aegis.res.enrich")) != 0 {
			t.Fatal("queued call produced a synthetic result")
		}
		if slot := currentRecord(t, r, "OPS-12").Slots["legacy"]; slot.Status != "armed" || slot.Gen != 1 {
			t.Fatalf("queued slot %#v", slot)
		}
	})
}

// TestREG14RawRegistryBucketRefusedAtRunTime pins the REG-14 "Raw bucket name
// refused" THEN on the effect runtime with the core manifest: a store.get call
// whose bucket_alias is the raw registry bucket name (aegis_registry) is
// rejected by the core manifest's args schema at commit, receives the delayed
// EFC-3 synthetic args_schema result with attempts 0 and publishes no command,
// so no bucket read can happen. The declared-alias control proves the refusal
// is specific to the raw registry bucket name.
func TestREG14RawRegistryBucketRefusedAtRunTime(t *testing.T) {
	coreGetResolver := ResolverFunc(func(context.Context, string) (TargetResolution, error) {
		// The same wiring the host resolver applies to the registry view: the
		// core manifest's operation args schema becomes the resolution schema.
		for _, manifest := range registry.CoreManifests("host-a", "2.1.0", time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)) {
			if manifest.Target != "store" {
				continue
			}
			compiled, err := ParseSchema(manifest.Ops["get"].ArgsSchema)
			if err != nil {
				return TargetResolution{}, err
			}
			return TargetResolution{Status: "available", ArgsSchema: compiled}, nil
		}
		return TargetResolution{Status: "unknown"}, nil
	})
	newStoreRig := func(args string) *rig {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"store","target":"store.get","args":`+args+`,"timeout":"1m"}]}'
  result: '{"state":"working","data":{"code":result.error.code}}'`),
			"targets: [grafana.render_panel]", "targets: [store.get]", 1)
		r := newRig(t, text)
		r.engine.resolver = coreGetResolver
		return r
	}
	t.Run("raw registry bucket name", func(t *testing.T) {
		r := newStoreRig(`{"bucket_alias":"aegis_registry","key":"eff.youtrack.a"}`)
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if len(r.publisher.bySubject("aegis.cmd.store.get")) != 0 {
			t.Fatal("refused store.get command was published")
		}
		results := r.publisher.bySubject("aegis.res.enrich")
		if len(results) != 1 {
			t.Fatalf("synthetic result absent: %#v", r.publisher.snapshot())
		}
		result := decodePublication[Result](t, results[0])
		if result.Attempts != 0 || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
			t.Fatalf("synthetic result %#v", result)
		}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.res.enrich", Data: results[0].Data, MsgID: results[0].MsgID, Seq: 2}); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "OPS-12")
		if record.Status != "running" || record.Data["code"] != "args_schema" {
			t.Fatalf("type did not continue after the refusal: %#v", record)
		}
	})
	t.Run("declared alias still publishes the command", func(t *testing.T) {
		r := newStoreRig(`{"bucket_alias":"data","key":"link.abc"}`)
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if len(r.publisher.bySubject("aegis.cmd.store.get")) != 1 {
			t.Fatalf("store.get command not published: %#v", r.publisher.snapshot())
		}
		if len(r.publisher.bySubject("aegis.res.enrich")) != 0 {
			t.Fatal("valid alias produced a synthetic result")
		}
	})
}
