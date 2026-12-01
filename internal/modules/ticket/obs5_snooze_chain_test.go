package ticket

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/askripe/aegis/internal/modules/command"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/telemetry"
)

// TestOBS5SnoozeChainOnRealEngines asserts the OBS-5 snooze chain as one chain
// on the real command and ticket engines: a YouTrack comment hook carrying a
// W3C trace context makes the command engine publish its deferred store.get
// commands and aegis.ticket.snooze under that trace, and the ticket engine's
// snoozed transition belongs to the same trace. The deferral half continues
// the chain: the snoozed repeat publishes TEV-5 and submits no comment item.
func TestOBS5SnoozeChainOnRealEngines(t *testing.T) {
	t.Run("comment hook trace survives the deferred chain", func(t *testing.T) {
		chain := newSnoozeChain(t)
		snooze := chain.run(t)
		if traceparent := snooze.Headers["traceparent"]; traceIDOf(traceparent) != traceIDOf(chain.hookTraceparent) {
			t.Fatalf("snooze publication trace %q lost the comment hook trace %q", traceparent, chain.hookTraceparent)
		}
		chain.deliverSnooze(t, snooze)
		record := chain.rig.requireRunning(ticketRecordKey)
		if record.Data["snooze_until"] == nil {
			t.Fatalf("snooze signal did not defer the ticket: %+v", record.Data)
		}
		if !chain.snoozedTransitionUnderHookTrace(t) {
			t.Fatalf("no snoozed ticket transition under the comment hook trace:\n%s", chain.logs())
		}
	})
	t.Run("the snooze defers the next comment", func(t *testing.T) {
		chain := newSnoozeChain(t)
		snooze := chain.run(t)
		chain.deliverSnooze(t, snooze)
		record := chain.rig.requireRunning(ticketRecordKey)
		if record.Data["snooze_until"] == nil {
			t.Fatalf("snooze signal did not defer the ticket: %+v", record.Data)
		}
		if !chain.snoozedTransitionUnderHookTrace(t) {
			t.Fatalf("no snoozed ticket transition under the comment hook trace:\n%s", chain.logs())
		}
		// The snooze defers the comment: the repeat is still polled, the poll
		// answers unresolved, no comment item is submitted, and the snoozed
		// TEV-5 is published instead.
		chain.rig.mustDeliver("aegis.link", repeatLink("OPS-12", "linking:obs5"), "linking:obs5")
		unresolved(chain.rig, chain.rig.command("youtrack", "get_issue"))
		if !noCommand(chain.rig, "proc", "aggregate") {
			t.Fatal("snoozed repeat submitted a comment item")
		}
		events := chain.rig.publications("aegis.ticket.repeat")
		if len(events) != 1 || !strings.Contains(string(events[0].Data), `"snoozed":true`) {
			failed := chain.rig.record(ticketRecordKey)
			t.Fatalf("snoozed repeat publications = %+v\nrecord: %s\nresult: %s\ntraced logs: %s",
				events, mustJSON(t, failed.Data), mustJSON(t, failed.Result), chain.logs())
		}
	})
}

// snoozeChain holds one command engine and one ticket engine sharing a
// telemetry runtime, a data store and a clock.
type snoozeChain struct {
	rig              *rig
	commandEngine    *effectrt.Engine
	commandPublisher *snoozePublisherMemory
	hookTraceparent  string
	logBuffer        *bytes.Buffer
}

func newSnoozeChain(t *testing.T) *snoozeChain {
	t.Helper()
	tele, err := telemetry.New(context.Background(), telemetry.Options{
		Config: telemetry.Config{Exporter: "none", SampleRatio: 1, ServiceName: "aegis-test"},
		Kind:   "host", InstanceID: "snooze-chain-test", Version: "test",
	})
	if err != nil {
		t.Fatalf("telemetry: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = tele.Shutdown(ctx)
	})
	logBuffer := &bytes.Buffer{}
	logger := slog.New(telemetry.NewContextHandler(slog.NewJSONHandler(
		logBuffer, &slog.HandlerOptions{Level: slog.LevelDebug})))
	r := newTicketRig(t)
	r.engine = r.tracedEngine(t, tele, logger)
	openExisting(t, r, "OPS-12")
	engine, publisher := newSnoozeCommandEngine(t, tele, r)
	return &snoozeChain{
		rig: r, commandEngine: engine, commandPublisher: publisher,
		hookTraceparent: "00-" + strings.Repeat("12", 16) + "-" + strings.Repeat("34", 8) + "-01",
		logBuffer:       logBuffer,
	}
}

func (c *snoozeChain) logs() string { return c.logBuffer.String() }

// run delivers the traced comment hook and answers the command engine's two
// chained store.get reads, returning the snooze publication.
func (c *snoozeChain) run(t *testing.T) effectrt.Publication {
	t.Helper()
	r := c.rig
	deliverCommand := func(delivery effectrt.Delivery) {
		t.Helper()
		if err := c.commandEngine.Handle(context.Background(), delivery); err != nil {
			t.Fatalf("command engine %s: %v", delivery.Subject, err)
		}
	}
	answerCommandRead := func() {
		t.Helper()
		r.seq++
		r.now = r.now.Add(time.Second)
		publication := popCommandPublication(t, c.commandPublisher)
		var command effectrt.Command
		if err := json.Unmarshal(publication.Data, &command); err != nil {
			t.Fatal(err)
		}
		// The armed store.get carries the hook's trace (OBS-5): the deferred
		// publication keeps the context of the transition that armed it, and
		// the result follows under the same context, as the production
		// effector publishes it.
		if traceparent := publication.Headers["traceparent"]; traceIDOf(traceparent) != traceIDOf(c.hookTraceparent) {
			t.Fatalf("store.get command trace %q lost the comment hook trace %q", traceparent, c.hookTraceparent)
		}
		value := map[string]any{"outcome": "found", "revision": 7}
		if strings.HasPrefix(command.Args["key"].(string), "ticket.") {
			value["value"] = map[string]any{"link": "link." + testHash, "links": []any{"link." + testHash}}
		} else {
			value["value"] = map[string]any{"state": "open", "ticket": "OPS-12", "episode": "4868"}
		}
		result := effectrt.Result{
			V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey,
			Corr: command.Corr, Target: command.Target, Op: command.Op, Caller: command.Caller,
			Status: "ok", Output: value, Attempts: 1, FinishedAt: r.now.Format("2006-01-02T15:04:05.000Z"),
		}
		raw, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		deliverCommand(effectrt.Delivery{Type: "command", Subject: command.ReplyTo, Data: raw,
			MsgID: "res:" + command.CmdID, Seq: r.seq, StreamTime: r.now,
			Headers: publication.Headers})
	}

	hook := map[string]any{
		"v": 1, "kind": "hook", "source": "youtrack", "type": "comment",
		"dedup_key": "ytc:8-obs5", "received_at": r.now.Format(time.RFC3339Nano),
		"ingress": "test-ingress", "principal": "youtrack-workflow",
		"body": map[string]any{
			"issue": "OPS-12", "comment_id": "8-obs5", "author_login": "ivanov",
			"text": "/aegis snooze 2h", "created_ms": r.now.UnixMilli(),
		},
	}
	raw, err := json.Marshal(hook)
	if err != nil {
		t.Fatal(err)
	}
	deliverCommand(effectrt.Delivery{Type: "command", Subject: "aegis.in.youtrack.comment",
		Data: raw, MsgID: "in:ytc:8-obs5", Seq: r.seq, StreamTime: r.now,
		Headers: map[string]string{"traceparent": c.hookTraceparent}})
	answerCommandRead() // ticket index
	answerCommandRead() // the alert's link
	return popPublication(t, c.commandPublisher, "aegis.ticket.snooze")
}

// deliverSnooze routes the snooze publication to the ticket engine with its
// trace headers, as the bus would, exactly as the command engine published it:
// the `until` member stays the production epoch-milliseconds integer, which
// the ticket snooze branch accepts alongside the RFC 3339 form (TKM-9).
func (c *snoozeChain) deliverSnooze(t *testing.T, snooze effectrt.Publication) {
	t.Helper()
	r := c.rig
	var payload map[string]any
	if err := json.Unmarshal(snooze.Data, &payload); err != nil {
		t.Fatal(err)
	}
	if _, ok := payload["until"].(float64); !ok {
		t.Fatalf("command snooze until = %#v, want epoch milliseconds", payload["until"])
	}
	r.seq++
	r.now = r.now.Add(time.Second)
	if err := r.engine.Handle(context.Background(), effectrt.Delivery{
		Type: "ticket", Subject: "aegis.ticket.snooze", Data: snooze.Data,
		MsgID: snooze.MsgID, Seq: r.seq, StreamTime: r.now, Headers: snooze.Headers,
	}); err != nil {
		t.Fatalf("ticket snooze delivery: %v", err)
	}
}

// snoozedTransitionUnderHookTrace reports whether the ticket engine logged its
// snoozed transition under the trace of the comment hook that carried the
// command (OBS-5, OBS-7).
func (c *snoozeChain) snoozedTransitionUnderHookTrace(t *testing.T) bool {
	t.Helper()
	want := traceIDOf(c.hookTraceparent)
	for _, line := range strings.Split(c.logs(), "\n") {
		if line == "" || !strings.Contains(line, "snoozed") {
			continue
		}
		var entry map[string]any
		if json.Unmarshal([]byte(line), &entry) != nil {
			t.Fatalf("invalid JSON log %q", line)
		}
		if entry["trace_id"] == want {
			return true
		}
	}
	return false
}

// tracedEngine rebuilds the ticket rig's engine with telemetry and a
// trace-aware logger, so publications carry trace headers and log records
// carry trace ids (OBS-2, OBS-7).
func (r *rig) tracedEngine(t *testing.T, tele *telemetry.Telemetry, logger *slog.Logger) *effectrt.Engine {
	t.Helper()
	engine, err := effectrt.New(r.def, effectrt.Dependencies{
		Proc: r.proc, Data: r.data, Catalog: newMemoryStore(),
		Instance: "host-test-1",
		Publisher: effectrt.PublisherFunc(func(_ context.Context, p effectrt.Publication) error {
			return r.publish(p)
		}),
		Scheduler: SchedulerFuncs{
			ArmFunc: func(_ context.Context, timer effectrt.Timer) error {
				r.mu.Lock()
				defer r.mu.Unlock()
				r.arms = append(r.arms, timer)
				return nil
			},
			CancelFunc: func(_ context.Context, id string) error {
				r.mu.Lock()
				defer r.mu.Unlock()
				r.cancels = append(r.cancels, id)
				return nil
			},
		},
		Resolver: ResolverFunc(func(_ context.Context, target string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available", Queue: true, Keyed: target == "aggregate", Transparent: target == "aggregate"}, nil
		}),
		Modules:   effectrt.Catalog{"aggregate": {Kind: "process", Name: "aggregate", Callable: true, Keyed: true, Depth: "transparent"}},
		Clock:     func() time.Time { return r.now },
		Logger:    logger,
		Telemetry: tele,
	})
	if err != nil {
		t.Fatalf("new traced ticket engine: %v", err)
	}
	return engine
}

// snoozePublisherMemory records the command engine's publications together
// with their trace headers.
type snoozePublisherMemory struct {
	mu           sync.Mutex
	publications []effectrt.Publication
}

func (p *snoozePublisherMemory) Publish(_ context.Context, publication effectrt.Publication) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	publication.Data = bytes.Clone(publication.Data)
	p.publications = append(p.publications, publication)
	return nil
}

func (p *snoozePublisherMemory) snapshot() []effectrt.Publication {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]effectrt.Publication(nil), p.publications...)
}

func popCommandPublication(t *testing.T, publisher *snoozePublisherMemory) effectrt.Publication {
	t.Helper()
	for index, publication := range publisher.snapshot() {
		if publication.Subject != "aegis.cmd.store.get" {
			continue
		}
		publisher.mu.Lock()
		publisher.publications = append(publisher.publications[:index], publisher.publications[index+1:]...)
		publisher.mu.Unlock()
		return publication
	}
	t.Fatal("no store.get command publication pending")
	return effectrt.Publication{}
}

func popPublication(t *testing.T, publisher *snoozePublisherMemory, subject string) effectrt.Publication {
	t.Helper()
	for index, publication := range publisher.snapshot() {
		if publication.Subject != subject {
			continue
		}
		publisher.mu.Lock()
		publisher.publications = append(publisher.publications[:index], publisher.publications[index+1:]...)
		publisher.mu.Unlock()
		return publication
	}
	t.Fatalf("no publication on %s", subject)
	return effectrt.Publication{}
}

// newSnoozeCommandEngine builds the real command engine over the shipped
// command.yaml with a settings file that allows ivanov to run verbs.
func newSnoozeCommandEngine(t *testing.T, tele *telemetry.Telemetry, r *rig) (*effectrt.Engine, *snoozePublisherMemory) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "settings", "commands.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	document["self"].(map[string]any)["youtrack_login"] = "aegis-bot"
	for verb, rawVerb := range document["verbs"].(map[string]any) {
		allow := []any{"ivanov"}
		if verb == "help" || verb == "status" {
			allow = []any{"*"}
		}
		rawVerb.(map[string]any)["allow"] = allow
	}
	dir := t.TempDir()
	for _, part := range []string{"processes", "settings"} {
		if err := os.Mkdir(filepath.Join(dir, part), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	process, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "processes", "command.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "processes", "command.yaml"), process, 0o600); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "settings", "commands.yaml"), encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	definition := loaded.Definitions["command"]
	if definition == nil {
		t.Fatal("command definition is absent")
	}
	if reason, disabled := loaded.Disabled["command"]; disabled {
		t.Fatalf("command disabled: %s", reason)
	}
	publisher := &snoozePublisherMemory{}
	engine, err := effectrt.New(definition, effectrt.Dependencies{
		Proc: newMemoryStore(), Data: r.data, Catalog: newMemoryStore(),
		Publisher: publisher,
		Scheduler: SchedulerFuncs{
			ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
			CancelFunc: func(context.Context, string) error { return nil },
		},
		Resolver: ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available"}, nil
		}),
		Clock:     func() time.Time { return r.now },
		Logger:    slog.New(slog.DiscardHandler),
		Telemetry: tele, Instance: "command-test-1",
	})
	if err != nil {
		t.Fatalf("new command engine: %v", err)
	}
	return engine, publisher
}

func traceIDOf(traceparent string) string {
	parts := strings.Split(traceparent, "-")
	if len(parts) != 4 {
		return ""
	}
	return parts[1]
}
