package closure_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/ingress"
	"github.com/askripe/aegis/internal/procedure"
)

func TestCLM1_ClosureProcessType(t *testing.T) {
	t.Run("started by the ticket event", func(t *testing.T) {
		h := newClosureHarness(t)
		def := h.engine.Definition()
		if def.Name != "closure" || def.Initial != "known" || def.Record != nil || !def.Lifetime.Open {
			t.Fatalf("unexpected closure identity/lifetime: %#v", def)
		}
		if def.Lifetime.IdleTimeout == nil || *def.Lifetime.IdleTimeout != 6*24*time.Hour {
			t.Fatalf("idle timeout = %#v, want 6d", def.Lifetime.IdleTimeout)
		}
		if len(def.Targets) != 1 || def.Targets[0] != "store.get" {
			t.Fatalf("targets = %#v", def.Targets)
		}
		startSubjects := map[string]bool{}
		for _, trigger := range def.Start {
			startSubjects[trigger.Subject] = true
		}
		if len(def.Start) != 2 || !startSubjects["aegis.ticket"] || !startSubjects["aegis.in.youtrack.state"] {
			t.Fatalf("start subjects = %#v", def.Start)
		}
		signalSubjects := map[string]bool{}
		for _, trigger := range def.Signals {
			signalSubjects[trigger.Subject] = true
		}
		if len(def.Signals) != 4 || !signalSubjects["aegis.ticket"] || !signalSubjects["aegis.in.youtrack.state"] ||
			!signalSubjects["aegis.ticket.closed"] || !signalSubjects["aegis.sig.closure"] {
			t.Fatalf("signal subjects = %#v", def.Signals)
		}
		for _, trigger := range append(append([]effectrt.Trigger{}, def.Start...), def.Signals...) {
			if strings.HasPrefix(trigger.Subject, "aegis.shadow.") {
				t.Fatalf("shadow subject persisted in definition: %s", trigger.Subject)
			}
		}
		h.startKnown(t, "OPS-12", "link.H", "4868")
		record := h.record(t, "OPS-12")
		if record.State != "known" || record.Data["link"] != "link.H" || record.Data["episode"] != "4868" {
			t.Fatalf("ticket-created start = %#v", record)
		}
		if h.publisher.count("aegis.sig.link") != 0 || h.publisher.count("aegis.cmd.store.get") != 0 {
			t.Fatal("ticket-created start performed closure work")
		}
	})
}

func TestRV3_RawWebhookPublication(t *testing.T) {
	t.Run("hook through ingress", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.deliver(t, "aegis.in.youtrack.state", "in:yts:one",
			stateHook(resolutionBody("OPS-12", true, int64(1000)), "workflow", "youtrack"))
		_, command := h.publisher.popCommand(t, "store.get")
		if command.Args["key"] != "ticket.OPS-12" || command.Args["bucket_alias"] != "data" {
			t.Fatalf("state hook did not reach OPS-12 closure: %#v", command.Args)
		}
	})

	t.Run("non-object JSON", func(t *testing.T) {
		for _, body := range []any{nil, "resolved", []any{1, 2}} {
			h := newClosureHarness(t)
			h.deliver(t, "aegis.in.youtrack.state", "in:yts-req:bad", stateHook(body, "workflow", "youtrack"))
			if h.recordExists("__bad_payload__") || h.recordExists("OPS-12") {
				t.Fatalf("non-object body %#v created a closure record", body)
			}
			if h.publisher.count("aegis.cmd.store.get") != 0 || h.publisher.count("aegis.sig.link") != 0 {
				t.Fatalf("non-object body %#v caused closure work", body)
			}
			requireLog(t, h.logs.String(), "event dropped", "declined:bad_payload")
		}
	})
}

func TestRV8_ClosurePayloadGate(t *testing.T) {
	t.Run("reopened notification", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.deliver(t, "aegis.in.youtrack.state", "reopen:2000",
			stateHook(resolutionBody("OPS-12", false, int64(2000)), "workflow", "youtrack"))
		record := h.record(t, "OPS-12")
		if record.State != "known" || record.Data["link"] != "link.H" || record.Data["reopen_seen"] != true {
			t.Fatalf("reopen changed the wrong record: %#v", record)
		}
		if h.publisher.count("aegis.cmd.store.get") != 0 || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("resolved:false triggered close work")
		}
	})

	t.Run("malformed shapes", func(t *testing.T) {
		bodies := []any{
			map[string]any{"resolved": true},
			map[string]any{"issue": 12, "resolved": true},
			resolutionBody("", true, int64(1000)),
			map[string]any{"issue": "OPS-12"},
			map[string]any{"issue": "OPS-12", "resolved": "true"},
			map[string]any{"issue": "OPS-12", "resolved": true},
			map[string]any{"issue": "OPS-12", "resolved": true, "changed_at": nil},
			map[string]any{"issue": "OPS-12", "resolved": true, "changed_at": 1.5},
			map[string]any{"issue": "OPS-12", "resolved": true, "changed_at": "1000"},
		}
		for i, body := range bodies {
			h := newClosureHarness(t)
			h.deliver(t, "aegis.in.youtrack.state", "bad:"+strconv.Itoa(i), stateHook(body, "workflow", "youtrack"))
			if h.recordExists("OPS-12") || h.recordExists("__bad_payload__") || h.publisher.count("aegis.sig.link") != 0 || h.publisher.count("aegis.cmd.store.get") != 0 {
				t.Fatalf("malformed body %#v was accepted", body)
			}
		}
	})

	t.Run("malformed signal during close", func(t *testing.T) {
		h := newClosureHarness(t)
		h.beginClosing(t, "OPS-12", 1000)
		h.deliver(t, "aegis.in.youtrack.state", "bad-during-close",
			stateHook(resolutionBody("OPS-12", false, nil), "workflow", "youtrack"))
		record := h.record(t, "OPS-12")
		if record.State != "closing" || record.Data["last_state_ms"] != int64(1000) {
			t.Fatalf("malformed in-flight signal changed closure: %#v", record)
		}
		if h.publisher.count("aegis.cmd.store.get") != 0 || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("malformed in-flight signal emitted closure work")
		}
		requireLog(t, h.logs.String(), "closure skipped", "bad_payload")
	})
}

func TestRV9_IndexedClosureDecision(t *testing.T) {
	t.Run("unknown ticket", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startResolution(t, "OPS-99", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, nil)
		if h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("absent ticket index signalled a link")
		}
		h.fireTimer(t, "OPS-99", "pending_expiry")
		requireOutcome(t, h.record(t, "OPS-99"), "skipped", "unknown_ticket")
	})

	t.Run("matching open link and every listed link", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H", "link.J"}})
		first := decodeObject(t, h.publisher.pop(t, "aegis.sig.link").Data)
		if first["key"] != "H" || first["episode"] != "4868" {
			t.Fatalf("known link was not selected first: %#v", first)
		}
		h.publisher.reset()
	})

	t.Run("stale ticket notification", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		publication := h.publisher.pop(t, "aegis.sig.link")
		h.answerLink(t, publication, "rejected", "stale")
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "rejected:stale")
		if h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("stale rejection caused a write or compensation")
		}
	})
}

func TestRV10_CloseLinkWrite(t *testing.T) {
	t.Run("link is closed and ticket-closed follows commit", func(t *testing.T) {
		h := newClosureHarness(t)
		links := newLinkedProcess(t, h.data, h.clock)
		links.seedOpen(t, "H", "OPS-12", "4868")
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		h.serveLinkedClose(t, links, h.publisher.pop(t, "aegis.sig.link"))
		requireLinkState(t, links, "H", "closed", "OPS-12", "4868")
		if links.publisher.count("aegis.ticket.closed") != 0 {
			t.Fatal("TEV-6 escaped before group commit")
		}
		h.serveLinkedCommit(t, links, h.publisher.pop(t, "aegis.sig.link"), "H")
		eventPublication := links.publisher.pop(t, "aegis.ticket.closed")
		if eventPublication.MsgID != "ticket-closed:OPS-12:4868" {
			t.Fatalf("TEV-6 id = %s", eventPublication.MsgID)
		}
		event := decodeObject(t, eventPublication.Data)
		if event["schema_version"] != float64(1) || event["ticket"] != "OPS-12" || event["link"] != "link.H" || event["episode"] != "4868" || event["created_at"] == "" {
			t.Fatalf("TEV-6 = %#v", event)
		}
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "closed")
	})
}

func TestRV11_ClosureFailureBoundary(t *testing.T) {
	t.Run("body is not an object", func(t *testing.T) {
		h := newClosureHarness(t)
		h.deliver(t, "aegis.in.youtrack.state", "bad-body", stateHook("resolved-body-must-stay-private", "workflow", "youtrack"))
		if h.recordExists("__bad_payload__") || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("bare string created a record or close")
		}
		if strings.Contains(h.logs.String(), "resolved-body-must-stay-private") {
			t.Fatalf("malformed body leaked into logs: %s", h.logs.String())
		}
	})

	t.Run("store read failure is retried without close", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, first := h.publisher.popCommand(t, "store.get")
		h.failStore(t, first)
		if h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("failed store read produced a close")
		}
		_, second := h.publisher.popCommand(t, "store.get")
		if first.CmdID == second.CmdID {
			t.Fatal("failed store read was not retried with a fresh generation")
		}
		h.answerStoreIndex(t, second, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		if h.publisher.count("aegis.sig.link") != 1 {
			t.Fatal("successful store retry did not resume closure")
		}
	})

	t.Run("bus failure replays the same pending command", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		raw := mustJSON(t, stateHook(resolutionBody("OPS-12", true, int64(1000)), "workflow", "youtrack"))
		delivery := effectrt.Delivery{Type: "closure", Subject: "aegis.in.youtrack.state", Data: raw, MsgID: "bus-replay", StreamTime: *h.clock}
		h.publisher.failSubject = "aegis.cmd.store.get"
		if err := h.engine.Handle(context.Background(), delivery); err == nil {
			t.Fatal("publication failure was not returned for redelivery")
		}
		if h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("publication failure produced a close")
		}
		if err := h.engine.Handle(context.Background(), delivery); err != nil {
			t.Fatalf("pending replay failed: %v", err)
		}
		if ids := h.publisher.identities("aegis.cmd.store.get"); len(ids) != 1 {
			t.Fatalf("pending replay produced distinct commands: %#v", ids)
		}
	})

	t.Run("malformed index produces no close", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": 42, "links": "not-a-list"})
		requireOutcome(t, h.record(t, "OPS-12"), "skipped", "bad_index")
		if h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("malformed index produced a close")
		}
	})

	t.Run("closed-link write fails and retries without partial commit", func(t *testing.T) {
		h := newClosureHarness(t)
		links := newLinkedProcess(t, h.data, h.clock)
		links.seedOpen(t, "H", "OPS-12", "4868")
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		closePublication := h.publisher.pop(t, "aegis.sig.link")
		links.data.failNextCAS = true
		err := links.engine.Handle(context.Background(), links.delivery(t, closePublication))
		if err == nil {
			t.Fatal("injected close CAS failure was not returned")
		}
		requireLinkState(t, links, "H", "open", "OPS-12", "4868")
		if links.publisher.count("aegis.ticket.closed") != 0 || links.publisher.count("aegis.sig.closure") != 0 {
			t.Fatal("failed close produced an answer or TEV-6")
		}
		h.serveLinkedClose(t, links, closePublication)
		h.serveLinkedCommit(t, links, h.publisher.pop(t, "aegis.sig.link"), "H")
		requireLinkState(t, links, "H", "closed", "OPS-12", "4868")
		if links.publisher.count("aegis.ticket.closed") != 1 {
			t.Fatal("successful retry did not emit exactly one TEV-6")
		}
	})
}

func TestRV12_ClosureRedeliverySafety(t *testing.T) {
	t.Run("hook and poll both report after dedup window", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		if h.publisher.count("aegis.sig.link") != 1 {
			t.Fatal("first resolution did not start exactly one close")
		}
		h.deliver(t, "aegis.in.youtrack.state", "in:yts:late-poll",
			stateHook(resolutionBody("OPS-12", true, int64(1000)), "aegis", "youtrack"))
		if h.publisher.count("aegis.sig.link") != 1 || h.publisher.count("aegis.cmd.store.get") != 0 {
			t.Fatal("late duplicate started another close")
		}
	})

	t.Run("write result was lost", func(t *testing.T) {
		h := newClosureHarness(t)
		links := newLinkedProcess(t, h.data, h.clock)
		links.seedOpen(t, "H", "OPS-12", "4868")
		close := effectrt.Publication{Subject: "aegis.sig.link", MsgID: "direct-close:1", Data: mustJSON(t, map[string]any{
			"signal": "close", "key": "H", "from": "closure", "ticket": "OPS-12", "episode": "4868",
		})}
		links.deliver(t, close)
		requireLinkState(t, links, "H", "closed", "OPS-12", "4868")
		before := string(mustJSON(t, links.record(t, "H").Data))
		links.publisher.reset()
		close.MsgID = "direct-close:retry"
		links.deliver(t, close)
		after := string(mustJSON(t, links.record(t, "H").Data))
		answer := decodeObject(t, links.publisher.pop(t, "aegis.sig.closure").Data)
		if answer["outcome"] != "rejected" || answer["reason"] != "closed" {
			t.Fatalf("repeat close answer = %#v", answer)
		}
		if before != after || links.publisher.count("aegis.ticket.closed") != 0 {
			t.Fatal("repeat close changed link data or emitted TEV-6")
		}
	})
}

func TestRV13_ClosureProgressPoints(t *testing.T) {
	t.Run("no procedure progress", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		if got := h.publisher.count("aegis.progress"); got != 0 {
			t.Fatalf("closure emitted %d progress messages", got)
		}
		_, command := h.publisher.popCommand(t, "store.get")
		if command.Target != "store" || command.Op != "get" {
			t.Fatalf("unexpected closure call: %#v", command)
		}
	})

	t.Run("host failure before link write", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.proc.failNextCAS = true
		raw := mustJSON(t, stateHook(resolutionBody("OPS-12", true, int64(1000)), "workflow", "youtrack"))
		err := h.engine.Handle(context.Background(), effectrt.Delivery{
			Type: "closure", Subject: "aegis.in.youtrack.state", Data: raw,
			MsgID: "host-failure", StreamTime: *h.clock,
		})
		if err == nil || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatalf("host commit failure = %v, close count = %d", err, h.publisher.count("aegis.sig.link"))
		}
	})
}

func TestRV15_ExclusiveClosureWriter(t *testing.T) {
	for _, tc := range []struct {
		name      string
		principal string
		source    string
		want      string
	}{
		// The producer sides of the two poll scenarios (ticket poll and
		// reconciliation repair) are asserted by TestRV_19_SyntheticClosureEvent
		// and TestRCN9RepairPrinciplesAndStateMismatch; this closure-side table
		// keeps one row per distinct synthetic input.
		{name: "poll detects resolution", principal: "aegis", source: "youtrack", want: "poll"},
		{name: "reconciliation repair", principal: "aegis", source: "reconcile", want: "reconcile"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newClosureHarness(t)
			h.startKnown(t, "OPS-12", "link.H", "4868")
			h.deliver(t, "aegis.in.youtrack.state", "synthetic:"+tc.want,
				stateHook(resolutionBody("OPS-12", true, int64(1795430400000)), tc.principal, tc.source))
			if h.publisher.count("aegis.sig.link") != 0 {
				t.Fatal("synthetic resolution bypassed the index/group path")
			}
			_, command := h.publisher.popCommand(t, "store.get")
			h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
			signal := decodeObject(t, h.publisher.pop(t, "aegis.sig.link").Data)
			if signal["source"] != tc.want || signal["from"] != "closure" {
				t.Fatalf("synthetic close = %#v", signal)
			}
			if h.record(t, "OPS-12").Data["last_state_ms"] != int64(1795430400000) {
				t.Fatalf("YouTrack resolution time was replaced: %#v", h.record(t, "OPS-12").Data)
			}
			for _, forbidden := range []string{"aegis.cmd.youtrack.set_state", "aegis.cmd.youtrack.comment", "aegis.youtrack"} {
				if h.publisher.count(forbidden) != 0 {
					t.Fatalf("closure used forbidden path %s", forbidden)
				}
			}
		})
	}
}

func TestRV22_ExternalWorkflowPayload(t *testing.T) {
	t.Run("ingress adds hook id", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		body := resolutionBody("OPS-12", true, int64(1000))
		body["hook_id"] = "ignored-hook"
		body["source"] = "ignored-body-member"
		h.deliver(t, "aegis.in.youtrack.state", "hook-id", stateHook(body, "workflow", "youtrack"))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		signal := decodeObject(t, h.publisher.pop(t, "aegis.sig.link").Data)
		if signal["source"] != "workflow" {
			t.Fatalf("extra body members affected source/decision: %#v", signal)
		}
	})

	t.Run("issue becomes resolved with changed_at", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startResolution(t, "OPS-12", int64(1795430400000))
		record := h.record(t, "OPS-12")
		if record.Data["ticket"] != "OPS-12" || record.Data["resolved_seen"] != true || record.Data["last_state_ms"] != int64(1795430400000) {
			t.Fatalf("workflow resolution fields were not preserved: %#v", record.Data)
		}
	})

	t.Run("missing change time is rejected on a known ticket", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", nil)
		record := h.record(t, "OPS-12")
		if record.State != "known" || record.Data["last_state_ms"] != nil || h.publisher.count("aegis.cmd.store.get") != 0 {
			t.Fatalf("missing change time affected known ticket: %#v", record)
		}
		requireLog(t, h.logs.String(), "closure skipped", "bad_payload")
	})
}

// rv23IngressBus is the loopback bus between a real ingress server and the
// closure engine: it records every publication so the test can assert what
// ingress accepted, and the test hands exactly those messages to closure.
type rv23IngressBus struct {
	mu           sync.Mutex
	publications []bus.Publication
}

func (b *rv23IngressBus) PublishMessage(_ context.Context, p bus.Publication) (bus.PublishResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p.Data = append([]byte(nil), p.Data...)
	b.publications = append(b.publications, p)
	return bus.PublishResult{Sequence: uint64(len(b.publications))}, nil
}

func (b *rv23IngressBus) Publish(ctx context.Context, subject, id string, data []byte) (uint64, error) {
	result, err := b.PublishMessage(ctx, bus.Publication{Subject: subject, MsgID: id, Data: data})
	return result.Sequence, err
}

func (b *rv23IngressBus) Consume(context.Context, bus.ConsumerSpec, bus.Handler) error {
	return nil
}

func (b *rv23IngressBus) Saturation(context.Context) (bus.Saturation, error) {
	return bus.Saturation{}, nil
}

func (b *rv23IngressBus) snapshot() []bus.Publication {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]bus.Publication, len(b.publications))
	copy(out, b.publications)
	return out
}

// newRV23Rig puts a real ingress server with a credential-protected youtrack
// source in front of the closure engine, the same rig the ingress package's
// RV-23 tests use.
func newRV23Rig(t *testing.T) (*closureHarness, *ingress.Server, *rv23IngressBus) {
	t.Helper()
	h := newClosureHarness(t)
	loopback := &rv23IngressBus{}
	server, err := ingress.New(loopback, ingress.Options{
		InstanceID: "aegis-ingress-rv23",
		Sources: map[string]config.SourceConfig{
			"youtrack": {AuthKind: "header", AuthHeader: "X-Aegis-Token", Secrets: map[string]string{"installed-workflow": "rv23-closure-secret"}},
		},
	}, nil)
	if err != nil {
		t.Fatalf("ingress server: %v", err)
	}
	return h, server, loopback
}

// postRV23Hook sends one workflow state hook to the ingress state route.
func postRV23Hook(t *testing.T, server *ingress.Server, credential string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, ingress.YouTrackPath,
		strings.NewReader(`{"issue":"OPS-12","resolved":true,"changed_at":1000}`))
	if credential != "" {
		request.Header.Set("X-Aegis-Token", credential)
	}
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	return recorder
}

func TestRV23_ExternalDeliveryPrerequisite(t *testing.T) {
	t.Run("unauthenticated hook never reaches closure", func(t *testing.T) {
		h, server, loopback := newRV23Rig(t)
		// The workflow reaches the ingress state route with a wrong credential.
		answer := postRV23Hook(t, server, "wrong-rv23-closure-secret")
		if answer.Code != http.StatusUnauthorized {
			t.Fatalf("wrong credential = %d: %s", answer.Code, answer.Body.String())
		}
		publications := loopback.snapshot()
		if len(publications) != 0 {
			t.Fatalf("unauthenticated hook produced %d publications", len(publications))
		}
		// THEN no message reaches closure: no record and no closure work.
		if h.recordExists("OPS-12") {
			t.Fatal("unauthenticated hook created a closure record")
		}
		if h.publisher.count("aegis.cmd.store.get") != 0 || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("unauthenticated hook created closure work")
		}
	})

	t.Run("accepted request uses state subject not core route", func(t *testing.T) {
		h, server, loopback := newRV23Rig(t)
		answer := postRV23Hook(t, server, "rv23-closure-secret")
		if answer.Code != http.StatusOK {
			t.Fatalf("authenticated hook = %d: %s", answer.Code, answer.Body.String())
		}
		publications := loopback.snapshot()
		if len(publications) != 1 {
			t.Fatalf("authenticated hook produced %d publications, want one", len(publications))
		}
		if publications[0].Subject != ingress.YouTrackSubject {
			t.Fatalf("publication subject = %s, want %s", publications[0].Subject, ingress.YouTrackSubject)
		}
		if publications[0].Subject == "aegis.youtrack" {
			t.Fatal("ingress published on the removed v1 core subject")
		}
		// The one accepted publication is closure's only input path.
		h.deliver(t, publications[0].Subject, publications[0].MsgID, json.RawMessage(publications[0].Data))
		if !h.recordExists("OPS-12") {
			t.Fatal("accepted state-subject publication did not reach closure")
		}
		if h.publisher.count("aegis.cmd.store.get") != 1 {
			t.Fatal("accepted state hook did not start closure work")
		}
		if h.publisher.count("aegis.youtrack") != 0 {
			t.Fatal("closure used the removed core route/subject")
		}
	})
}

func TestCLM5_ReopenDoesNotReopen(t *testing.T) {
	t.Run("ticket reopened by a human", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		publication := h.publisher.pop(t, "aegis.sig.link")
		h.answerLink(t, publication, "closed", "")
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "closed")
		h.publisher.reset()
		h.deliver(t, "aegis.in.youtrack.state", "human-reopen",
			stateHook(resolutionBody("OPS-12", false, int64(2000)), "workflow", "youtrack"))
		record := h.record(t, "OPS-12")
		if record.State != "closed" || h.publisher.count("aegis.sig.link") != 0 || h.publisher.count("aegis.cmd.store.get") != 0 {
			t.Fatal("terminal closure reopened or started another close")
		}
	})
}

func TestCLM6_ClosureSources(t *testing.T) {
	t.Run("reconciliation repair follows hook transitions", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.deliver(t, "aegis.in.youtrack.state", "reconcile-resolution",
			stateHook(resolutionBody("OPS-12", true, int64(1000)), "aegis", "reconcile"))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		signal := decodeObject(t, h.publisher.pop(t, "aegis.sig.link").Data)
		if signal["source"] != "reconcile" || signal["signal"] != "close" {
			t.Fatalf("reconciliation close = %#v", signal)
		}
	})
}

func TestCLM7_NoCalls(t *testing.T) {
	t.Run("Grafana down", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		h.answerLink(t, h.publisher.pop(t, "aegis.sig.link"), "closed", "")
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "closed")
		for _, subject := range []string{"aegis.cmd.grafana.render_panel", "aegis.cmd.youtrack.get_issue", "aegis.cmd.youtrack.set_state"} {
			if h.publisher.count(subject) != 0 {
				t.Fatalf("closure called %s", subject)
			}
		}
	})
}

func TestCLM8_Concurrency(t *testing.T) {
	t.Run("two replicas forward one hook twice", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		second, err := effectrt.New(h.engine.Definition(), effectrt.Dependencies{
			Proc: h.proc, Data: h.data, Catalog: h.catalog, Publisher: h.publisher,
			Scheduler: h.scheduler, Clock: func() time.Time { return *h.clock },
			Group: effectrt.GroupOptions{StepWait: time.Minute, HaltAfter: 3},
		})
		if err != nil {
			t.Fatal(err)
		}
		raw := mustJSON(t, stateHook(resolutionBody("OPS-12", true, int64(1000)), "workflow", "youtrack"))
		engines := []*effectrt.Engine{h.engine, second}
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for i, engine := range engines {
			wg.Add(1)
			go func(i int, engine *effectrt.Engine) {
				defer wg.Done()
				errs <- engine.Handle(context.Background(), effectrt.Delivery{
					Type: "closure", Subject: "aegis.in.youtrack.state", Data: raw,
					MsgID: "replica-hook-" + strconv.Itoa(i), StreamTime: *h.clock,
				})
			}(i, engine)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent hook: %v", err)
			}
		}
		if ids := h.publisher.identities("aegis.cmd.store.get"); len(ids) != 1 {
			t.Fatalf("duplicate resolutions armed %d distinct index reads: %#v", len(ids), ids)
		}
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		if ids := h.publisher.identities("aegis.sig.link"); len(ids) != 1 {
			t.Fatalf("duplicate resolutions emitted %d distinct closes: %#v", len(ids), ids)
		}
	})
}

func TestCLM9_ClosureOutcomeRecords(t *testing.T) {
	t.Run("pending expires", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startResolution(t, "OPS-99", int64(1000))
		requireLog(t, h.logs.String(), "closure pending", "resolved_seen")
		h.fireTimer(t, "OPS-99", "pending_expiry")
		requireLog(t, h.logs.String(), "closure skipped", "unknown_ticket")
		requireOutcome(t, h.record(t, "OPS-99"), "skipped", "unknown_ticket")
	})

	t.Run("ticket known requested and rejected", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		requireLog(t, h.logs.String(), "closure skipped", "ticket_known")
		h.startResolution(t, "OPS-12", int64(1000))
		requireLog(t, h.logs.String(), "closure requested", "workflow")
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		h.answerLink(t, h.publisher.pop(t, "aegis.sig.link"), "rejected", "stale")
		requireLog(t, h.logs.String(), "closure rejected", "stale")
	})

	// F-915: the known-state and pending-state ticket signals write closure
	// skipped with ticket_known, never closure requested.
	t.Run("ticket known again in known state is skipped", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.deliver(t, "aegis.ticket", "ticket-created:OPS-12:again", ticketCreated("OPS-12", "link.H", "4868"))
		if got := countOutcomeLogs(t, h.logs.String(), "closure skipped", "ticket_known"); got != 2 {
			t.Fatalf("closure skipped/ticket_known records = %d, want 2 (start and signal)\nlogs: %s", got, h.logs.String())
		}
		if got := countOutcomeLogs(t, h.logs.String(), "closure requested", "ticket_known"); got != 0 {
			t.Fatalf("known-state signal wrote %d closure requested/ticket_known records", got)
		}
		if record := h.record(t, "OPS-12"); record.State != "known" || h.publisher.count("aegis.cmd.store.get") != 0 {
			t.Fatalf("known-state signal: state %s, store.get %d, want known and none", record.State, h.publisher.count("aegis.cmd.store.get"))
		}
	})

	t.Run("ticket known in pending state is skipped", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startResolution(t, "OPS-12", int64(1000))
		gets := h.publisher.count("aegis.cmd.store.get")
		h.deliver(t, "aegis.ticket", "ticket-created:OPS-12", ticketCreated("OPS-12", "link.H", "4868"))
		if got := countOutcomeLogs(t, h.logs.String(), "closure skipped", "ticket_known"); got != 1 {
			t.Fatalf("closure skipped/ticket_known records = %d, want 1\nlogs: %s", got, h.logs.String())
		}
		if got := countOutcomeLogs(t, h.logs.String(), "closure requested", "ticket_known"); got != 0 {
			t.Fatalf("pending-state signal wrote %d closure requested/ticket_known records", got)
		}
		if record := h.record(t, "OPS-12"); record.State != "pending" || h.publisher.count("aegis.cmd.store.get") != gets {
			t.Fatalf("pending-state signal: state %s, store.get %d -> %d, want pending and no new read", record.State, gets, h.publisher.count("aegis.cmd.store.get"))
		}
	})

	t.Run("committed group is closed", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.startResolution(t, "OPS-12", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		h.answerLink(t, h.publisher.pop(t, "aegis.sig.link"), "closed", "")
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "closed")
		requireLog(t, h.logs.String(), "closure closed", "committed")
	})
}

func TestCLM10_MigrationOfOpenLinks(t *testing.T) {
	t.Run("migrated link", func(t *testing.T) {
		h := newClosureHarness(t)
		// A migrated known record is equivalent to the ticket-created known state.
		h.startKnown(t, "OPS-7", "link.H", "42")
		h.startResolution(t, "OPS-7", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H"})
		signal := decodeObject(t, h.publisher.pop(t, "aegis.sig.link").Data)
		if signal["ticket"] != "OPS-7" || signal["episode"] != "42" {
			t.Fatalf("migrated close = %#v", signal)
		}
	})

	t.Run("v1 ticket without migrated record rebuilds from index", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startResolution(t, "OPS-7", int64(1000))
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H"})
		signal := decodeObject(t, h.publisher.pop(t, "aegis.sig.link").Data)
		if signal["ticket"] != "OPS-7" {
			t.Fatalf("rebuilt close = %#v", signal)
		}
		if _, hasEpisode := signal["episode"]; hasEpisode {
			t.Fatalf("index-only rebuilt close invented an episode: %#v", signal)
		}
	})
}

func TestCLM12_ResolutionOrder(t *testing.T) {
	t.Run("old resolution after reopen", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		h.deliver(t, "aegis.in.youtrack.state", "reopen:2000",
			stateHook(resolutionBody("OPS-12", false, int64(2000)), "workflow", "youtrack"))
		h.deliver(t, "aegis.in.youtrack.state", "resolve:1500",
			stateHook(resolutionBody("OPS-12", true, int64(1500)), "workflow", "youtrack"))
		record := h.record(t, "OPS-12")
		if record.Data["last_state_ms"] != int64(2000) || record.Data["reopen_seen"] != true {
			t.Fatalf("stale resolution changed ordering state: %#v", record.Data)
		}
		if h.publisher.count("aegis.cmd.store.get") != 0 || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("stale resolution sent close work")
		}
		requireLog(t, h.logs.String(), "closure skipped", "stale_hook")
	})

	t.Run("equal and next integer timestamps", func(t *testing.T) {
		h := newClosureHarness(t)
		h.startKnown(t, "OPS-12", "link.H", "4868")
		const last = int64(1 << 53)
		h.deliver(t, "aegis.in.youtrack.state", "reopen:last",
			stateHook(resolutionBody("OPS-12", false, last), "workflow", "youtrack"))
		h.deliver(t, "aegis.in.youtrack.state", "resolve:last",
			stateHook(resolutionBody("OPS-12", true, last), "workflow", "youtrack"))
		if h.publisher.count("aegis.cmd.store.get") != 0 {
			t.Fatal("equal changed_at was not stale")
		}
		h.startResolution(t, "OPS-12", last+1)
		if h.publisher.count("aegis.cmd.store.get") != 1 {
			t.Fatal("newer resolution was not applied")
		}
		if h.record(t, "OPS-12").Data["last_state_ms"] != last+1 {
			t.Fatal("newer resolution did not update last_state_ms exactly")
		}
	})

	t.Run("closing drops stale and equal resolutions", func(t *testing.T) {
		h := newClosureHarness(t)
		h.beginClosing(t, "OPS-12", 1000)
		for _, changedAt := range []int64{500, 1000} {
			h.deliver(t, "aegis.in.youtrack.state", "stale-during-close:"+strconv.FormatInt(changedAt, 10),
				stateHook(resolutionBody("OPS-12", true, changedAt), "workflow", "youtrack"))
			if h.publisher.count("aegis.cmd.store.get") != 0 || h.publisher.count("aegis.sig.link") != 0 {
				t.Fatalf("changed_at %d emitted another close", changedAt)
			}
		}
		if got := h.record(t, "OPS-12").Data["last_state_ms"]; got != int64(1000) {
			t.Fatalf("stale in-flight resolutions changed last_state_ms to %#v", got)
		}
		requireLog(t, h.logs.String(), "closure skipped", "stale_hook")
	})

	t.Run("closing applies newest timestamp before judging reopen", func(t *testing.T) {
		h := newClosureHarness(t)
		publication := h.beginClosing(t, "OPS-12", 1000)
		h.deliver(t, "aegis.in.youtrack.state", "newer-resolution-during-close",
			stateHook(resolutionBody("OPS-12", true, int64(2000)), "aegis", "youtrack"))
		record := h.record(t, "OPS-12")
		if record.Data["last_state_ms"] != int64(2000) || record.Data["source"] != "workflow" {
			t.Fatalf("newer in-flight resolution was not recorded safely: %#v", record.Data)
		}
		h.deliver(t, "aegis.in.youtrack.state", "older-reopen-during-close",
			stateHook(resolutionBody("OPS-12", false, int64(1500)), "workflow", "youtrack"))
		record = h.record(t, "OPS-12")
		if record.Data["last_state_ms"] != int64(2000) || record.Data["reopen_seen"] != false {
			t.Fatalf("older reopen was applied after a newer resolution: %#v", record.Data)
		}
		h.deliver(t, "aegis.in.youtrack.state", "newest-reopen-during-close",
			stateHook(resolutionBody("OPS-12", false, int64(2500)), "workflow", "youtrack"))
		record = h.record(t, "OPS-12")
		if record.Data["last_state_ms"] != int64(2500) || record.Data["reopen_seen"] != true {
			t.Fatalf("newest reopen was not recorded: %#v", record.Data)
		}
		if h.publisher.count("aegis.cmd.store.get") != 0 || h.publisher.count("aegis.sig.link") != 0 {
			t.Fatal("in-flight ordering signals emitted another index read or close")
		}
		h.answerLink(t, publication, "closed", "")
		requireOutcome(t, h.record(t, "OPS-12"), "closed", "closed")
		if h.publisher.count("aegis.sig.link") != 1 {
			t.Fatal("in-flight ordering updates lost or duplicated the group commit")
		}
	})
}

func TestCLM14_V1Coexistence(t *testing.T) {
	t.Run("v1 consumer remains while v2 uses only state subject", func(t *testing.T) {
		set, err := procedure.Load("../../../procedures/now")
		if err != nil {
			t.Fatalf("load active v1 procedure: %v", err)
		}
		v1 := set.Procedure("closure")
		if v1 == nil || v1.Subject != "aegis.youtrack" {
			t.Fatalf("v1 closure consumer changed before migration cleanup: %#v", v1)
		}
		h := newClosureHarness(t)
		for _, trigger := range h.engine.Definition().Start {
			if trigger.Subject == "aegis.youtrack" {
				t.Fatal("v2 closure retained the v1 resolution subject")
			}
		}
	})

	t.Run("after cleanup is migration-owned", func(t *testing.T) {
		// MIG-7 composition/removal is intentionally outside the closure module.
		// The v2 side is loaded alone here and remains the only resolution consumer.
		h := newClosureHarness(t)
		if len(h.engine.Definition().Start) != 2 {
			t.Fatalf("v2 closure start subjects = %#v", h.engine.Definition().Start)
		}
	})
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// countOutcomeLogs counts the log records with this message and reason.
func countOutcomeLogs(t *testing.T, raw, message, reason string) int {
	t.Helper()
	count := 0
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		var entry map[string]any
		if json.Unmarshal([]byte(line), &entry) != nil {
			continue
		}
		if entry["msg"] == message && entry["reason"] == reason {
			count++
		}
	}
	return count
}
