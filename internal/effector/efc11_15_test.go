package effector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"
)

func TestEFC_11_IdempotentExecutionAndExternalIdentities(t *testing.T) {
	newHandler := func(external map[string]bool, uploads *atomic.Int32, lostFirstAnswer bool) OperationFuncs {
		pattern := regexp.MustCompile(`^aegis-[a-z0-9-]{1,100}\.png$`)
		var mu sync.Mutex
		var calls atomic.Int32
		return OperationFuncs{
			// A test operation whose documented identity is the caller's
			// file name; the production YouTrack attach identity is asserted
			// by internal/effectors/youtrack.TestYTE_3_MarkerSuppliedByCaller.
			IdentifyFunc: func(cmd Command) (Identity, *Error) {
				name, _ := cmd.Args["name"].(string)
				if !pattern.MatchString(name) {
					return Identity{}, Failure(ClassInvalid, CodeArgsSchema)
				}
				return Identity{Issue: "ITI-42", Name: name}, nil
			},
			ExecuteFunc: func(_ context.Context, request Request) AttemptResult {
				mu.Lock()
				defer mu.Unlock()
				if external[request.Identity.Name] {
					return AttemptResult{Output: map[string]any{"outcome": "ok", "reused": true}}
				}
				external[request.Identity.Name] = true
				uploads.Add(1)
				if lostFirstAnswer && calls.Add(1) == 1 {
					return AttemptResult{Failure: Failure(ClassTimeout, CodeTimeout)}
				}
				return AttemptResult{Output: map[string]any{"outcome": "ok", "reused": false}}
			},
			ReconcileFunc: func(_ context.Context, request Request) ReconcileResult {
				mu.Lock()
				defer mu.Unlock()
				if external[request.Identity.Name] {
					return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok", "reused": true}}
				}
				return ReconcileResult{ReliableMiss: true}
			},
		}
	}
	const filename = "aegis-0123456789abcdef-latency.png"

	t.Run("Re-armed attach after timeout", func(t *testing.T) {
		external := make(map[string]bool)
		var uploads atomic.Int32
		h := newHarness(t, WriteIdempotent, newHandler(external, &uploads, false))
		h.cmd.Args = map[string]any{"name": filename}
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		second := testCommandWithID("rearmed-C2")
		second.EffectKey = "rearmed-effect-key"
		second.Caller.Gen = 2
		second.Args = map[string]any{"name": filename}
		h.cmd = second
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		if uploads.Load() != 1 {
			t.Fatalf("uploads=%d", uploads.Load())
		}
		results := h.pub.bySubject(second.ReplyTo)
		if len(results) != 2 {
			t.Fatalf("results=%d", len(results))
		}
		result := decodeTestResult(t, results[1].data)
		if result.Output["reused"] != true {
			t.Fatalf("second output %#v", result.Output)
		}
	})

	t.Run("Re-arm two levels up does not duplicate the attachment", func(t *testing.T) {
		external := make(map[string]bool)
		var uploads atomic.Int32
		h := newHarness(t, WriteIdempotent, newHandler(external, &uploads, false))
		h.cmd.Args = map[string]any{"name": filename}
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		third := testCommandWithID("new-child-C3")
		third.EffectKey = "completely-different-effect-key"
		third.Caller.PID = "new-context-alert-pid"
		third.Args = map[string]any{"name": filename}
		h.cmd = third
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		if uploads.Load() != 1 {
			t.Fatalf("semantic identity was replaced by effect_key; uploads=%d", uploads.Load())
		}
	})

	t.Run("Crash after external write", func(t *testing.T) {
		external := make(map[string]bool)
		var uploads atomic.Int32
		h := newHarness(t, WriteNonIdempotent, newHandler(external, &uploads, true))
		h.cmd.Args = map[string]any{"name": filename}
		first := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), first); err != nil {
			t.Fatal(err)
		}
		_, _, naks, _ := first.state()
		if len(naks) != 1 || len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatalf("naks=%v results=%d", naks, len(h.pub.bySubject(h.cmd.ReplyTo)))
		}
		h.setNow(testNow.Add(31 * time.Second))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 2)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusOK, "", "")
		if uploads.Load() != 1 || result.Output["reused"] != true {
			t.Fatalf("uploads=%d output=%#v", uploads.Load(), result.Output)
		}
	})

	t.Run("Caller identity is validated before marker or upload", func(t *testing.T) {
		external := make(map[string]bool)
		var uploads atomic.Int32
		h := newHarness(t, WriteNonIdempotent, newHandler(external, &uploads, false))
		h.cmd.Args = map[string]any{"name": "../admin.png"}
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassInvalid, CodeArgsSchema)
		if uploads.Load() != 0 {
			t.Fatal("invalid identity caused an upload")
		}
		if _, _, found, _ := getSent(context.Background(), h.store, h.cmd.CmdID); found {
			t.Fatal("invalid identity created sent marker")
		}
	})
}

func TestEFC_13_ArgumentValidation(t *testing.T) {
	t.Run("Old instance and a new operation", func(t *testing.T) {
		oldManifest := Manifest{Target: "youtrack", Ops: map[string]OperationManifest{
			"comment": testOperationManifest(WriteNonIdempotent), "get_issue": testOperationManifest(Read),
		}}
		newManifest := Manifest{Target: "youtrack", Ops: map[string]OperationManifest{
			"comment": testOperationManifest(WriteNonIdempotent), "get_issue": testOperationManifest(Read), "link_issues": testOperationManifest(WriteIdempotent),
		}}
		contains := func(specs []ConsumerSpec, name string) bool {
			for _, spec := range specs {
				if spec.Name == name {
					return true
				}
			}
			return false
		}
		if contains(ManifestConsumerSpecs(oldManifest), "eff-youtrack-link_issues") {
			t.Fatal("old instance fetches unsupported link_issues")
		}
		if !contains(ManifestConsumerSpecs(newManifest), "eff-youtrack-link_issues") {
			t.Fatal("new instance does not fetch link_issues")
		}
	})

	t.Run("Readable command with bad arguments", func(t *testing.T) {
		var calls atomic.Int32
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			calls.Add(1)
			return AttemptResult{}
		}})
		h.proc.manifest.ArgsSchema = map[string]any{
			"type": "object", "properties": map[string]any{"template_id": map[string]any{"type": "string"}},
			"required": []any{"template_id"}, "additionalProperties": false,
		}
		h.cmd.Args = map[string]any{}
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassInvalid, CodeArgsSchema)
		if calls.Load() != 0 || len(h.pub.bySubject("aegis.dlq.youtrack.comment")) != 1 {
			t.Fatalf("calls=%d dlq=%d", calls.Load(), len(h.pub.bySubject("aegis.dlq.youtrack.comment")))
		}
		_, term, naks, _ := delivery.state()
		if term != 1 || len(naks) != 0 {
			t.Fatalf("term=%d naks=%v", term, naks)
		}
	})

	t.Run("Not JSON", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{})
		var logs syncBuffer
		h.proc.log = slog.New(slog.NewJSONHandler(&logs, nil))
		traceRuntime, exporter := newEffectorTelemetry(t)
		h.proc.SetTelemetry(traceRuntime)
		delivery := &memoryDelivery{data: []byte("not-json"), seq: 42, delivered: 1}
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 {
			t.Fatal("malformed command produced a result")
		}
		dlq := h.pub.bySubject("aegis.dlq.youtrack.comment")
		if len(dlq) != 1 || dlq[0].id != "dlq:seq:42" {
			t.Fatalf("dlq=%#v", dlq)
		}
		ack, term, _, _ := delivery.state()
		if ack != 0 || term != 1 || !strings.Contains(logs.String(), `"msg":"command rejected"`) {
			t.Fatalf("ack=%d term=%d logs=%s", ack, term, logs.String())
		}
		// E-24 code finding: the dead letter of an undecodable command ends
		// its OBS-6 span with outcome dead_letter and status ERROR.
		spans := flushedSpans(t, traceRuntime, exporter)
		if len(spans) != 1 {
			t.Fatalf("exported spans = %d, want one effector.execute", len(spans))
		}
		if got := spanAttribute(t, spans[0], "aegis.outcome"); got != "dead_letter" {
			t.Fatalf("dead-letter span outcome = %q", got)
		}
		if spans[0].Status.Code != codes.Error {
			t.Fatalf("dead-letter span status = %v, want ERROR", spans[0].Status.Code)
		}
	})

	t.Run("Missing address terminates without result", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{})
		cmd := testCommand()
		encoded, _ := EncodeCommand(cmd)
		var object map[string]any
		_ = json.Unmarshal(encoded, &object)
		delete(object, "cmd_id")
		data, _ := json.Marshal(object)
		delivery := &memoryDelivery{data: data, seq: 77, delivered: 1}
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if len(h.pub.bySubject(h.cmd.ReplyTo)) != 0 || len(h.pub.bySubject("aegis.dlq.youtrack.comment")) != 1 {
			t.Fatal("missing cmd_id did not follow malformed DLQ path")
		}
	})

	t.Run("Depth exceeded", func(t *testing.T) {
		var calls atomic.Int32
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			calls.Add(1)
			return AttemptResult{}
		}})
		h.cmd.Caller.Depth = 5
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassInvalid, CodeDepthExceeded)
		if calls.Load() != 0 {
			t.Fatal("depth-exceeded command executed")
		}
	})

	t.Run("Manifest schema races no external request", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{})
		h.proc.manifest.ArgsSchema = map[string]any{"type": "object", "properties": map[string]any{
			"limit": map[string]any{"type": "integer", "minimum": 1, "maximum": 100},
		}, "required": []any{"limit"}, "additionalProperties": false}
		h.cmd.Args = map[string]any{"limit": 101}
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassInvalid, CodeArgsSchema)
	})

	t.Run("Invalid arguments never reconcile an existing marker", func(t *testing.T) {
		var reconciles atomic.Int32
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ReconcileFunc: func(context.Context, Request) ReconcileResult {
			reconciles.Add(1)
			return ReconcileResult{Found: true, Output: map[string]any{"outcome": "ok"}}
		}})
		h.proc.manifest.ArgsSchema = map[string]any{
			"type": "object", "properties": map[string]any{"marker": map[string]any{"type": "string"}},
			"required": []any{"marker"}, "additionalProperties": false,
		}
		h.cmd.Args = map[string]any{}
		putSentForTest(t, h, 1, testNow.Add(-time.Minute))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 2)); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassInvalid, CodeArgsSchema)
		if reconciles.Load() != 0 {
			t.Fatalf("invalid command made %d reconciliation calls", reconciles.Load())
		}
	})
}

func TestEFC_14_EffectorOutcomeRecords(t *testing.T) {
	t.Run("Retry is logged", func(t *testing.T) {
		var logs syncBuffer
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassTransient, CodeHTTP5xx)}
		}})
		h.proc.log = slog.New(slog.NewJSONHandler(&logs, nil))
		h.cmd.Args = map[string]any{"text": "private-argument", "credential": "private-token"}
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
		if len(lines) != 1 {
			t.Fatalf("log lines=%d: %s", len(lines), logs.String())
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] != "effect retry" || record["level"] != "WARN" || record["cmd_id"] != h.cmd.CmdID ||
			record["attempt"] != float64(1) || record["class"] != "transient" || record["code"] != CodeHTTP5xx || record["delay_ms"] != float64(2000) {
			t.Fatalf("retry record %#v", record)
		}
		if strings.Contains(logs.String(), "private-argument") || strings.Contains(logs.String(), "private-token") {
			t.Fatalf("unsafe retry log %s", logs.String())
		}
	})

	t.Run("Done log has exact accounting fields", func(t *testing.T) {
		var logs syncBuffer
		var h *testHarness
		h = newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			h.setNow(testNow.Add(250 * time.Millisecond))
			return AttemptResult{Output: map[string]any{"outcome": "ok"}}
		}})
		h.proc.log = slog.New(slog.NewJSONHandler(&logs, nil))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(strings.TrimSpace(logs.String())), &record); err != nil {
			t.Fatal(err)
		}
		for _, field := range []string{"target", "op", "cmd_id", "status", "attempts", "duration_ms"} {
			if _, present := record[field]; !present {
				t.Errorf("missing field %s in %#v", field, record)
			}
		}
		if record["msg"] != "effect done" || record["level"] != "INFO" || record["duration_ms"] != float64(250) || strings.Contains(logs.String(), "effect dead-lettered") {
			t.Fatalf("done log %s", logs.String())
		}
	})

	t.Run("Dynamic operation error text is redacted", func(t *testing.T) {
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: &Error{Class: ClassPermanent, Code: CodeHTTP4xx, Message: "Authorization private-token request body"}}
		}})
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassPermanent, CodeHTTP4xx)
		if result.Error.Message != CodeHTTP4xx || strings.Contains(result.Error.Message, "private-token") {
			t.Fatalf("unsafe error message %q", result.Error.Message)
		}
	})

	t.Run("Dead-letter error logged only when published", func(t *testing.T) {
		var logs syncBuffer
		h := newHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassTransient, CodeHTTP5xx)}
		}})
		h.proc.log = slog.New(slog.NewJSONHandler(&logs, nil))
		h.cmd.Retry.MaxAttempts = 1
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		if strings.Count(logs.String(), `"msg":"effect dead-lettered"`) != 1 || !strings.Contains(logs.String(), `"level":"ERROR"`) {
			t.Fatalf("dead-letter logs %s", logs.String())
		}
	})

	t.Run("Lost write answer logs one grace retry", func(t *testing.T) {
		var logs syncBuffer
		h := newHarness(t, WriteNonIdempotent, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassTimeout, CodeTimeout)}
		}})
		h.proc.log = slog.New(slog.NewJSONHandler(&logs, nil))
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
		if len(lines) != 1 {
			t.Fatalf("log lines=%d: %s", len(lines), logs.String())
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] != "effect retry" || record["level"] != "WARN" || record["attempt"] != float64(1) ||
			record["class"] != "timeout" || record["code"] != CodeTimeout || record["delay_ms"] != float64(30000) {
			t.Fatalf("retry record=%#v", record)
		}
	})
}

func TestEFC_15_StartupRegistrationOfSettingsDerivedTables(t *testing.T) {
	validator := func(fullID string, entry json.RawMessage) (string, error) {
		var value struct {
			Template string `json:"template"`
		}
		if err := json.Unmarshal(entry, &value); err != nil || strings.Contains(value.Template, "${") {
			return "entries." + fullID + ".template", errors.New("unexpanded template")
		}
		if strings.Contains(value.Template, "{{matchers}}") {
			return "entries.pilot.latency-p99.template", errors.New("unknown placeholder")
		}
		return "", nil
	}

	t.Run("Query templates registered across processes", func(t *testing.T) {
		catalog := newMemoryStore()
		record, err := BuildRegistration("enrich", "s1", map[string]json.RawMessage{
			"pilot.latency-p99": rawJSON(t, map[string]any{"template": "histogram_quantile(0.99, {{selector}})"}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteTargetRegistration(context.Background(), catalog, "metrics", record); err != nil {
			t.Fatal(err)
		}
		manager := NewRegistrationManager("metrics", catalog, validator)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := manager.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer manager.Stop()
		// The entries themselves are served by the target's table, asserted
		// through the production wiring in cmd/aegis
		// (TestEFC15TemplateRevisionsThroughTheProductionWiring, F-1163).
		status := manager.Statuses()["enrich"]
		if status.Status != "accepted" || status.SettingsRevision != "s1" {
			t.Fatalf("status=%#v", status)
		}
		decision := DecideRegistration("enrich", "1.4.0", "s1", []InstanceRegistrationReport{{
			Instance: "metrics-1", Version: "1.4.0", Live: true, Registrations: map[string]RegistrationStatus{"enrich": status},
		}})
		if !decision.Start || decision.Rejected {
			t.Fatalf("decision=%#v", decision)
		}
	})

	t.Run("Template rejected", func(t *testing.T) {
		catalog := newMemoryStore()
		record, _ := BuildRegistration("enrich", "s1", map[string]json.RawMessage{
			"pilot.latency-p99": rawJSON(t, map[string]any{"template": "sum({{matchers}})"}),
		})
		if err := WriteTargetRegistration(context.Background(), catalog, "metrics", record); err != nil {
			t.Fatal(err)
		}
		manager := NewRegistrationManager("metrics", catalog, validator)
		if err := manager.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer manager.Stop()
		status := manager.Statuses()["enrich"]
		decision := DecideRegistration("enrich", "1.4.0", "s1", []InstanceRegistrationReport{{
			Version: "1.4.0", Live: true, Registrations: map[string]RegistrationStatus{"enrich": status},
		}})
		if decision.Start || !decision.Rejected || decision.Path != "entries.pilot.latency-p99.template" {
			t.Fatalf("decision=%#v status=%#v", decision, status)
		}
		var logs syncBuffer
		LogRegistrationDecision(slog.New(slog.NewJSONHandler(&logs, nil)), "enrich", decision)
		if !strings.Contains(logs.String(), "process settings rejected") || !strings.Contains(logs.String(), decision.Path) {
			t.Fatalf("logs=%s", logs.String())
		}
	})

	t.Run("Old instance disagrees during a rollout", func(t *testing.T) {
		accepted := RegistrationStatus{SettingsRevision: "s1", Status: "accepted"}
		rejected := RegistrationStatus{SettingsRevision: "s1", Status: "rejected", Path: "entries.old"}
		decision := DecideRegistration("enrich", "1.4.0", "s1", []InstanceRegistrationReport{
			{Instance: "new", Version: "1.4.0", Live: true, Registrations: map[string]RegistrationStatus{"enrich": accepted}},
			{Instance: "old", Version: "1.3.0", Live: true, Registrations: map[string]RegistrationStatus{"enrich": rejected}},
		})
		if !decision.Start || decision.Rejected || len(decision.LogOnly) != 1 || decision.LogOnly[0].Version != "1.3.0" {
			t.Fatalf("decision=%#v", decision)
		}
	})

	t.Run("Changed revision updates the status", func(t *testing.T) {
		catalog := newMemoryStore()
		first, _ := BuildRegistration("enrich", "s1", map[string]json.RawMessage{"pilot.old": rawJSON(t, map[string]any{"template": "{{selector}}"})})
		if err := WriteTargetRegistration(context.Background(), catalog, "metrics", first); err != nil {
			t.Fatal(err)
		}
		manager := NewRegistrationManager("metrics", catalog, validator)
		if err := manager.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer manager.Stop()
		entryBefore, _ := catalog.Get(context.Background(), "reg.metrics.enrich")
		if err := WriteTargetRegistration(context.Background(), catalog, "metrics", first); err != nil {
			t.Fatal(err)
		}
		entryAfter, _ := catalog.Get(context.Background(), "reg.metrics.enrich")
		if entryBefore.Revision != entryAfter.Revision {
			t.Fatal("unchanged registration was rewritten")
		}
		second, _ := BuildRegistration("enrich", "s2", map[string]json.RawMessage{"pilot.new": rawJSON(t, map[string]any{"template": "{{selector}}"})})
		if err := WriteTargetRegistration(context.Background(), catalog, "metrics", second); err != nil {
			t.Fatal(err)
		}
		// That the entries of both revisions remain servable is asserted
		// through the production wiring in cmd/aegis (F-1163).
		requireEventually(t, time.Second, func() bool {
			status := manager.Statuses()["enrich"]
			return status.SettingsRevision == "s2" && status.Status == "accepted"
		})
	})

	t.Run("Concurrent identical registration writes converge", func(t *testing.T) {
		catalog := newMemoryStore()
		record, _ := BuildRegistration("enrich", "s1", map[string]json.RawMessage{"pilot.item": rawJSON(t, map[string]any{"template": "{{selector}}"})})
		var wg sync.WaitGroup
		for writer := 0; writer < 12; writer++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := WriteTargetRegistration(context.Background(), catalog, "metrics", record); err != nil {
					t.Errorf("WriteTargetRegistration: %v", err)
				}
			}()
		}
		wg.Wait()
		entry, err := catalog.Get(context.Background(), "reg.metrics.enrich")
		if err != nil || entry.Revision != 1 {
			t.Fatalf("entry=%#v err=%v", entry, err)
		}
	})

	t.Run("Registration watch reads are race safe", func(t *testing.T) {
		catalog := newMemoryStore()
		first, _ := BuildRegistration("enrich", "r0", map[string]json.RawMessage{"pilot.item": rawJSON(t, map[string]any{"template": "{{selector}}"})})
		if err := WriteTargetRegistration(context.Background(), catalog, "metrics", first); err != nil {
			t.Fatal(err)
		}
		manager := NewRegistrationManager("metrics", catalog, validator)
		if err := manager.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer manager.Stop()
		var wg sync.WaitGroup
		for reader := 0; reader < 4; reader++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for index := 0; index < 100; index++ {
					status, found := manager.Statuses()["enrich"]
					if found && status.SettingsRevision == "" {
						t.Errorf("status read without a settings revision")
					}
				}
			}()
		}
		for revision := 1; revision <= 20; revision++ {
			record, _ := BuildRegistration("enrich", fmt.Sprintf("r%d", revision), map[string]json.RawMessage{"pilot.item": rawJSON(t, map[string]any{"template": "{{selector}}"})})
			if err := WriteTargetRegistration(context.Background(), catalog, "metrics", record); err != nil {
				t.Fatal(err)
			}
		}
		wg.Wait()
	})

	t.Run("Rejected replacement cannot serve the same revision", func(t *testing.T) {
		catalog := newMemoryStore()
		first, _ := BuildRegistration("enrich", "s1", map[string]json.RawMessage{"pilot.item": rawJSON(t, map[string]any{"template": "{{selector}}"})})
		if err := WriteTargetRegistration(context.Background(), catalog, "metrics", first); err != nil {
			t.Fatal(err)
		}
		manager := NewRegistrationManager("metrics", catalog, validator)
		// The rejection reaches the target's table through Applied; that the
		// rejected revision's entry no longer builds is asserted through the
		// production wiring in cmd/aegis (F-1163).
		var mu sync.Mutex
		var outcomes []string
		manager.Applied = func(processType, settingsRevision string, accepted bool) {
			mu.Lock()
			defer mu.Unlock()
			outcomes = append(outcomes, fmt.Sprintf("%s/%s/%v", processType, settingsRevision, accepted))
		}
		if err := manager.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer manager.Stop()
		rejected, _ := BuildRegistration("enrich", "s1", map[string]json.RawMessage{"pilot.item": rawJSON(t, map[string]any{"template": "{{matchers}}"})})
		if err := WriteTargetRegistration(context.Background(), catalog, "metrics", rejected); err != nil {
			t.Fatal(err)
		}
		requireEventually(t, time.Second, func() bool { return manager.Statuses()["enrich"].Status == "rejected" })
		requireEventually(t, time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(outcomes) == 2 && outcomes[0] == "enrich/s1/true" && outcomes[1] == "enrich/s1/false"
		})
	})
}
