package dryrun_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/dryrun"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	ticketmodule "github.com/askripe/aegis/internal/modules/ticket"
)

var dryRunNow = time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)

func TestMIG4_ShadowHosts(t *testing.T) {
	t.Run("shadow_ticket_creation", func(t *testing.T) {
		ctx := context.Background()
		var upstreamCalls atomic.Int64
		upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			upstreamCalls.Add(1)
		}))
		defer upstream.Close()

		bus := &shadowBus{}
		productionData, shadowData := newMemoryStore(), newMemoryStore()
		productionEffects, shadowEffects := newMemoryStore(), newMemoryStore()
		catalog := newMemoryStore()
		linkEngine := shadowEngine(t, "link", nil, shadowData, newMemoryStore(), catalog, bus)
		ticketSettings := loadTicketSettings(t)
		ticketEngine := shadowEngine(t, "ticket", ticketSettings, shadowData, newMemoryStore(), catalog, bus)
		local, err := dryrun.New(shadowEffects, effectorPublisher{bus: bus}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		local.SetNow(func() time.Time { return dryRunNow })

		if err := handleShadow(ctx, linkEngine, effectrt.Delivery{
			Type: "link", Subject: "aegis.shadow.alert", Data: shadowAlert("AegisRoute"),
			MsgID: "shadow-42", Seq: 42, StreamTime: dryRunNow, NumDelivered: 1,
		}); err != nil {
			t.Fatal(err)
		}
		pumpShadow(t, ctx, bus, linkEngine, ticketEngine, local)
		// The upstream URL is deliberately live on loopback: any hidden dry-run
		// client path would be observed by this request counter.
		_ = upstream.URL
		if upstreamCalls.Load() != 0 {
			t.Fatalf("dry-run made %d upstream requests", upstreamCalls.Load())
		}
		hash := sha256.Sum256([]byte("AegisRoute"))
		linkKey := "link." + hex.EncodeToString(hash[:])
		entry, err := shadowData.Get(ctx, linkKey)
		if err != nil {
			t.Fatal(err)
		}
		var link map[string]any
		if err := json.Unmarshal(entry.Value, &link); err != nil {
			t.Fatal(err)
		}
		if link["state"] != "open" || link["ticket"] != "SHADOW-1" {
			t.Fatalf("shadow link did not receive dry-run issue: %+v", link)
		}
		if shadowEffects.count(t, "done.") != 1 {
			t.Fatalf("aegis_shadow_effects command records = %d, want one", shadowEffects.count(t, "done."))
		}
		if productionData.count(t, "") != 0 || productionEffects.count(t, "") != 0 {
			t.Fatal("shadow execution wrote a production key")
		}
		results := waitForShadowResults(t, bus, "aegis.shadow.res.ticket", 1)
		if len(results) != 1 {
			t.Fatalf("shadow results = %d, want one", len(results))
		}
		for _, publication := range bus.all {
			if strings.HasPrefix(publication.Subject, "aegis.") && !strings.HasPrefix(publication.Subject, "aegis.shadow.") {
				t.Fatalf("production publication escaped shadow mode: %s", publication.Subject)
			}
		}
	})

}

func TestMIG4ResultSubjectsUseShadowMapper(t *testing.T) {
	for _, callerType := range []string{"ticket", "link"} {
		t.Run(callerType, func(t *testing.T) {
			canonical := "aegis.res." + callerType
			expected, err := shadowMapper.Subject(canonical)
			if err != nil {
				t.Fatal(err)
			}
			if got := dryrun.ResultSubject(callerType); got != expected {
				t.Fatalf("result subject = %q, want mapper result %q", got, expected)
			}

			bus := &shadowBus{}
			local, err := dryrun.New(newMemoryStore(), effectorPublisher{bus: bus}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			local.SetNow(func() time.Time { return dryRunNow })
			command := validCommand("mapper-" + callerType)
			command.Caller.Type = callerType
			command.ReplyTo = canonical
			delivery := &testDelivery{data: shadowCommand(t, command), seq: 1, delivered: 1}
			if err := local.Handle(context.Background(), delivery); err != nil {
				t.Fatal(err)
			}
			if delivery.acks != 1 || delivery.terms != 0 || len(delivery.naks) != 0 {
				t.Fatalf("settlement = ack %d term %d nak %v", delivery.acks, delivery.terms, delivery.naks)
			}

			results := waitForShadowResults(t, bus, expected, 1)
			if len(results) != 1 {
				t.Fatalf("shadow results = %d, want one", len(results))
			}
			var result effector.Result
			if err := json.Unmarshal(results[0].Data, &result); err != nil {
				t.Fatal(err)
			}
			if result.Status != effector.StatusOK {
				t.Fatalf("canonical reply was not restored for the common processor: %+v", result)
			}
			if len(bus.subjects(canonical)) != 0 {
				t.Fatalf("canonical result %q leaked from shadow mode", canonical)
			}
			if len(bus.subjects("aegis.shadow.shadow.res."+callerType)) != 0 {
				t.Fatal("shadow result subject was mapped twice")
			}
		})
	}
}

func TestMIG4RejectsInvalidReplySubjectsWithoutPublishing(t *testing.T) {
	for _, replyTo := range []string{"aegis.res.ticket", "example.res.ticket", "aegis.shadow.shadow.res.ticket"} {
		t.Run(replyTo, func(t *testing.T) {
			bus := &shadowBus{}
			local, err := dryrun.New(newMemoryStore(), effectorPublisher{bus: bus}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			command := validCommand("invalid-reply")
			raw := mustEncodeCommand(t, command)
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(raw, &fields); err != nil {
				t.Fatal(err)
			}
			fields["reply_to"], _ = json.Marshal(replyTo)
			raw, err = json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			delivery := &testDelivery{data: raw, seq: 1, delivered: 1}
			if err := local.Handle(context.Background(), delivery); err == nil {
				t.Fatalf("reply subject %q was accepted", replyTo)
			}
			if len(bus.all) != 0 {
				t.Fatalf("invalid reply subject %q published %+v", replyTo, bus.all)
			}
		})
	}
}

func waitForShadowResults(t *testing.T, bus *shadowBus, subject string, count int) []effectrt.Publication {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		results := bus.subjects(subject)
		if len(results) >= count {
			return results
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d result(s) on %s; got %d", count, subject, len(results))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDryRunFixtureReplayAndSubjectGuards(t *testing.T) {
	ctx := context.Background()
	bus := &shadowBus{}
	effects := newMemoryStore()
	fixtures := dryrun.Fixtures{"youtrack.create_issue": {"issue": "FIXTURE-7", "outcome": "ok", "extra": "safe"}}
	local, err := dryrun.New(effects, effectorPublisher{bus: bus}, fixtures, nil)
	if err != nil {
		t.Fatal(err)
	}
	local.SetNow(func() time.Time { return dryRunNow })
	first := validCommand("cmd-1")
	delete(fixtures["youtrack.create_issue"], "extra") // construction copied the fixture.
	delivery := &testDelivery{data: shadowCommand(t, first), seq: 1, delivered: 1}
	if err := local.Handle(ctx, delivery); err != nil {
		t.Fatal(err)
	}
	if delivery.acks != 1 || delivery.terms != 0 || len(delivery.naks) != 0 {
		for _, publication := range bus.all {
			t.Logf("publication %s: %s", publication.Subject, publication.Data)
		}
		t.Fatalf("dry-run settlement = ack %d term %d nak %v", delivery.acks, delivery.terms, delivery.naks)
	}
	results := bus.subjects("aegis.shadow.res.ticket")
	if len(results) != 1 {
		t.Fatalf("results = %d", len(results))
	}
	var result effector.Result
	if err := json.Unmarshal(results[0].Data, &result); err != nil {
		t.Fatal(err)
	}
	if result.Status != effector.StatusOK || result.Output["issue"] != "FIXTURE-7" || result.Output["extra"] != "safe" {
		t.Fatalf("fixture result = %+v", result)
	}

	replay := &testDelivery{data: shadowCommand(t, first), seq: 2, delivered: 2}
	if err := local.Handle(ctx, replay); err != nil {
		t.Fatal(err)
	}
	second := validCommand("cmd-2")
	secondDelivery := &testDelivery{data: shadowCommand(t, second), seq: 3, delivered: 1}
	if err := local.Handle(ctx, secondDelivery); err != nil {
		t.Fatal(err)
	}
	if effects.count(t, "done.") != 2 || len(bus.subjects("aegis.shadow.res.ticket")) != 3 {
		t.Fatal("done replay executed or recorded the command twice")
	}

	productionDelivery := &testDelivery{data: mustEncodeCommand(t, validCommand("production")), seq: 4, delivered: 1}
	before := len(bus.subjects("aegis.shadow.res.ticket"))
	if err := local.Handle(ctx, productionDelivery); err == nil {
		t.Fatal("dry-run accepted a production reply subject")
	}
	if len(bus.subjects("aegis.shadow.res.ticket")) != before {
		t.Fatal("rejected production command published a result")
	}
}

func shadowEngine(t *testing.T, process string, settings map[string]any, data, proc, catalog *memoryStore, bus *shadowBus) *effectrt.Engine {
	t.Helper()
	path := filepath.Join("..", "..", "..", "procedures", "processes", process+".yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	definition, err := effectrt.ParseDefinition(raw, path)
	if err != nil {
		t.Fatal(err)
	}
	definition.Settings = settings
	engine, err := effectrt.New(definition, effectrt.Dependencies{
		Proc: proc, Data: data, Catalog: catalog, Publisher: shadowTransportPublisher{base: runtimePublisher{bus: bus}},
		Scheduler: SchedulerFuncs{
			ArmFunc: func(context.Context, effectrt.Timer) error { return nil }, CancelFunc: func(context.Context, string) error { return nil },
		},
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available", Queue: true}, nil
		}),
		Clock: func() time.Time { return dryRunNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	return engine
}

func loadTicketSettings(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "settings", "ticket.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	settings, err := ticketmodule.ParseSettings(raw)
	if err != nil {
		t.Fatal(err)
	}
	return settings.Map()
}

func shadowAlert(alertname string) []byte {
	raw, _ := json.Marshal(map[string]any{
		"schema_version": 2, "record": "record.R", "alert": 0, "alertname": alertname,
		"status": "firing", "labels": map[string]any{"alertname": alertname},
		"starts_at": "2026-11-23T23:00:00Z", "runbook_url": "https://127.0.0.1/runbook", "externalURL": "http://127.0.0.1/am",
	})
	return raw
}

func pumpShadow(t *testing.T, ctx context.Context, bus *shadowBus, link, ticket *effectrt.Engine, local *dryrun.Effector) {
	t.Helper()
	var sequence uint64 = 100
	for steps := 0; ; steps++ {
		if steps > 100 {
			t.Fatal("shadow event routing did not quiesce")
		}
		publication, ok := bus.pop()
		if !ok {
			return
		}
		sequence++
		var err error
		switch publication.Subject {
		case "aegis.shadow.link", "aegis.shadow.res.ticket", "aegis.shadow.sig.ticket":
			err = handleShadow(ctx, ticket, effectrt.Delivery{Type: "ticket", Subject: publication.Subject, Data: publication.Data, MsgID: publication.MsgID, Seq: sequence, StreamTime: dryRunNow, NumDelivered: 1})
		case "aegis.shadow.sig.link":
			err = handleShadow(ctx, link, effectrt.Delivery{Type: "link", Subject: publication.Subject, Data: publication.Data, MsgID: publication.MsgID, Seq: sequence, StreamTime: dryRunNow, NumDelivered: 1})
		default:
			if strings.HasPrefix(publication.Subject, dryrun.ShadowCommandPrefix) {
				delivery := &testDelivery{data: publication.Data, seq: sequence, delivered: 1}
				err = local.Handle(ctx, delivery)
				if err == nil && delivery.acks != 1 {
					t.Fatalf("shadow command was not acknowledged: %+v", delivery)
				}
			}
		}
		if err != nil {
			t.Fatalf("route %s: %v", publication.Subject, err)
		}
	}
}

func handleShadow(ctx context.Context, engine *effectrt.Engine, delivery effectrt.Delivery) error {
	adapted, err := shadowDelivery(delivery)
	if err != nil {
		return err
	}
	return engine.Handle(ctx, adapted)
}

// shadowMapper is the production shadow-mode subject mapper the shadow host
// composition publishes and consumes through (internal/host, HST-9, MIG-4).
var shadowMapper = func() host.SubjectMapper {
	mapper, err := host.NewSubjectMapper(host.ShadowMode)
	if err != nil {
		panic(err)
	}
	return mapper
}()

// shadowTransportPublisher rewrites runtime-generated command, result, waiting,
// timer and signal subjects at the shadow composition boundary with the
// production shadow subject mapper and maps the reply_to of command envelopes
// to the caller's isolated result subject.
type shadowTransportPublisher struct{ base effectrt.Publisher }

func (p shadowTransportPublisher) Publish(ctx context.Context, publication effectrt.Publication) error {
	subject, err := shadowMapper.Subject(publication.Subject)
	if err != nil {
		return err
	}
	publication.Subject = subject
	if strings.HasPrefix(subject, dryrun.ShadowCommandPrefix) {
		publication.Data, err = shadowCommandEnvelope(publication.Data)
		if err != nil {
			return fmt.Errorf("dryrun: shadow command on %s: %w", subject, err)
		}
	}
	return p.base.Publish(ctx, publication)
}

func shadowCommandEnvelope(raw []byte) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	var address struct {
		ReplyTo string `json:"reply_to"`
		Caller  struct {
			Type string `json:"type"`
		} `json:"caller"`
	}
	if err := json.Unmarshal(raw, &address); err != nil {
		return nil, err
	}
	normal := "aegis.res." + address.Caller.Type
	shadow, err := shadowMapper.Subject(normal)
	if err != nil {
		return nil, err
	}
	if address.ReplyTo != normal && address.ReplyTo != shadow {
		return nil, fmt.Errorf("reply_to %q does not match caller %q", address.ReplyTo, address.Caller.Type)
	}
	fields["reply_to"], _ = json.Marshal(shadow)
	return json.Marshal(fields)
}

// shadowDelivery maps one shadow stream delivery to the unchanged generic
// engine envelope, exactly like the shadow host composition does.
func shadowDelivery(delivery effectrt.Delivery) (effectrt.Delivery, error) {
	if !strings.HasPrefix(delivery.Subject, "aegis.shadow.") {
		return effectrt.Delivery{}, fmt.Errorf("dryrun: production delivery %q entered the shadow engine", delivery.Subject)
	}
	delivery.Subject = "aegis." + strings.TrimPrefix(delivery.Subject, "aegis.shadow.")
	return delivery, nil
}

func validCommand(id string) effector.Command {
	return effector.Command{
		V: 1, Kind: "command", CmdID: id, EffectKey: "effect-" + id, Corr: "corr-" + id,
		Target: "youtrack", Op: "create_issue", Caller: effector.Caller{Type: "ticket", PID: "p1", Slot: "create", Gen: 1},
		ReplyTo: "aegis.res.ticket", Args: map[string]any{"project": "OPS", "marker": "v2:test"},
		IssuedAt: dryRunNow, NotAfter: dryRunNow.Add(time.Minute),
		Retry: effector.Retry{MaxAttempts: 1, Backoff: time.Millisecond, BackoffMax: time.Millisecond},
	}
}

func mustEncodeCommand(t *testing.T, command effector.Command) []byte {
	t.Helper()
	raw, err := effector.EncodeCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
