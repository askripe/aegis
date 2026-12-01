package effectrt

// This file holds the declaration-time loader tests that used to live in
// internal/procdef (F-213): every requirement test now loads through the one
// loader the binary runs, effectrt.LoadDefinitions / ParseDefinition. The
// procdef-only shadow-clone, EvalKey and CommandSubject helpers had no
// consumer outside those tests and were not ported; their assertions moved to
// ProcessConsumerConfig, which derives the shipped consumer subjects.

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/celenv"
	"github.com/askripe/aegis/internal/procedure"
)

func writeDefinitionFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		writeFixture(t, root, name, content)
	}
	return root
}

func rootProcess(name string) string {
	return fmt.Sprintf(`kind: process
name: %s
start:
  - subject: aegis.ticket
    key: event.data.issue
signals:
  - subject: aegis.ticket.repeat
    key: event.data.issue
targets: []
initial: idle
states:
  idle:
    start: '{"state": "idle", "data": {"issue": event.data.issue}}'
    signal: '{"state": "idle"}'
    result: '{"state": "idle"}'
    timer: '{"state": "idle"}'
max_slots: 8
max_lifetime: 24h
max_transitions: 1000
`, name)
}

func callableProcess(name string) string {
	return fmt.Sprintf(`kind: process
name: %s
callable: true
targets: [youtrack.comment]
initial: idle
states:
  idle:
    start: '{"state": "idle", "result": {"accepted": true}}'
    result: '{"state": "idle", "result": {"accepted": true}}'
max_slots: 8
max_lifetime: 24h
max_transitions: 1000
`, name)
}

func TestPRC1StartupLoading(t *testing.T) {
	t.Run("no process directory and settings are not definitions", func(t *testing.T) {
		root := writeDefinitionFiles(t, map[string]string{
			"settings/enrich.yaml":  "not: a process",
			"processes/ignored.txt": rootProcess("ignored"),
		})
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(loaded.Definitions) != 0 {
			t.Fatalf("loaded %d definitions", len(loaded.Definitions))
		}
	})

	t.Run("HTTP-triggered procedure is retired while process loading continues", func(t *testing.T) {
		httpProcedure := "name: youtrack\nlisten: {http: /v1/youtrack}\nsteps:\n  - do: compute\n    value: '\"ok\"'\n"
		root := writeDefinitionFiles(t, map[string]string{"youtrack.yaml": httpProcedure, "processes/enrich.yaml": rootProcess("enrich")})
		var logs strings.Builder
		procedures, err := procedure.LoadHost(root, slog.New(slog.NewJSONHandler(&logs, nil)))
		if err != nil {
			t.Fatal(err)
		}
		if procedures.Procedure("youtrack") != nil || !strings.Contains(logs.String(), "procedure retired") || !strings.Contains(logs.String(), "youtrack.yaml") {
			t.Fatalf("retirement result: %+v, %s", procedures.Procedures, logs.String())
		}
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil || len(loaded.Definitions) != 1 {
			t.Fatalf("process loading did not continue: %v", err)
		}
	})

	t.Run("process type name collides naming both files", func(t *testing.T) {
		root := writeDefinitionFiles(t, map[string]string{
			"processes/a.yaml": rootProcess("enrich"),
			"processes/b.yaml": rootProcess("enrich"),
		})
		_, err := LoadDefinitions(root, LoadOptions{})
		if err == nil || !strings.Contains(err.Error(), "a.yaml") || !strings.Contains(err.Error(), "b.yaml") {
			t.Fatalf("duplicate error: %v", err)
		}
	})

	t.Run("YAML field and CEL failures are fatal", func(t *testing.T) {
		cases := map[string]string{
			"malformed":          "kind: [process\n",
			"unknown field":      rootProcess("enrich") + "unknown: true\n",
			"wrong kind":         strings.Replace(rootProcess("enrich"), "kind: process", "kind: procedure", 1),
			"reserved name":      rootProcess("proc"),
			"invalid name":       rootProcess("Enrich"),
			"regular expression": strings.Replace(rootProcess("enrich"), `'{"state": "idle"}'`, `'{"state": string(event.data.issue.matches("x"))}'`, 1),
			"multiple documents": rootProcess("enrich") + "---\n" + rootProcess("other"),
			"steps forbidden":    rootProcess("enrich") + "steps: []\n",
		}
		for name, content := range cases {
			t.Run(name, func(t *testing.T) {
				if _, err := ParseDefinition([]byte(content), "bad.yaml"); err == nil {
					t.Fatalf("invalid definition was accepted")
				}
			})
		}
	})

	t.Run("invalid settings disable only their type", func(t *testing.T) {
		enrich := strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\nsettings: {file: enrich.yaml, schema: enrich.schema.json}", 1)
		root := writeDefinitionFiles(t, map[string]string{
			"processes/enrich.yaml":          enrich,
			"processes/ticket.yaml":          rootProcess("ticket"),
			"settings/enrich.yaml":           "limit: wrong\n",
			"settings/enrich.schema.json":    `{"type":"object","required":["limit"],"properties":{"limit":{"type":"integer"}},"additionalProperties":false}`,
			"settings/not-a-definition.yaml": "kind: process",
		})
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if reason, disabled := loaded.Disabled["enrich"]; !disabled || !strings.HasPrefix(reason, "settings:") {
			t.Fatalf("invalid settings did not disable enrich: %q", reason)
		}
		if _, disabled := loaded.Disabled["ticket"]; disabled {
			t.Fatal("invalid enrichment settings disabled ticket")
		}
	})

	t.Run("settings are immutable and read once", func(t *testing.T) {
		process := strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\nsettings: {file: enrich.yaml, schema: schema.json}", 1)
		root := writeDefinitionFiles(t, map[string]string{
			"processes/enrich.yaml": process,
			"settings/enrich.yaml":  "limit: 1\n",
			"settings/schema.json":  `true`,
		})
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		definition := loaded.Definitions["enrich"]
		revision := definition.SettingsRevision
		if len(revision) != 64 || definition.Settings.(map[string]any)["limit"] != int64(1) {
			t.Fatalf("settings: %#v %q", definition.Settings, revision)
		}
		if err := os.WriteFile(filepath.Join(root, "settings", "enrich.yaml"), []byte("limit: 2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if definition.SettingsRevision != revision || definition.Settings.(map[string]any)["limit"] != int64(1) {
			t.Fatalf("settings changed without restart: %#v %q", definition.Settings, definition.SettingsRevision)
		}
	})

	t.Run("unknown target blocks only its type", func(t *testing.T) {
		a := strings.Replace(rootProcess("a"), "targets: []", "targets: [nosuch.op]", 1)
		b := strings.Replace(rootProcess("b"), "targets: []", "targets: [known.op]", 1)
		root := writeDefinitionFiles(t, map[string]string{"processes/a.yaml": a, "processes/b.yaml": b})
		loaded, err := LoadDefinitions(root, LoadOptions{Resolver: ResolverFunc(func(_ context.Context, target string) (TargetResolution, error) {
			if target == "known.op" {
				return TargetResolution{Status: "available"}, nil
			}
			return TargetResolution{Status: "unknown"}, nil
		})})
		if err != nil {
			t.Fatal(err)
		}
		if got := loaded.Disabled["a"]; got != "target_unknown:nosuch.op" {
			t.Fatalf("a blocked reason %q", got)
		}
		if _, blocked := loaded.Disabled["b"]; blocked {
			t.Fatal("unknown target of a stopped b")
		}
	})

	t.Run("disabled target propagates without stopping startup", func(t *testing.T) {
		a := strings.Replace(callableProcess("a"), "targets: [youtrack.comment]", "targets: [youtrack.comment]\nsettings: {file: missing.yaml, schema: missing.json}", 1)
		b := strings.Replace(rootProcess("b"), "targets: []", "targets: [a]", 1)
		root := writeDefinitionFiles(t, map[string]string{"processes/a.yaml": a, "processes/b.yaml": b})
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := loaded.Disabled["b"]; !strings.HasPrefix(got, "target_disabled:a:") {
			t.Fatalf("b blocked reason %q", got)
		}
	})

	t.Run("definition revisions and consumer subjects", func(t *testing.T) {
		root := writeDefinitionFiles(t, map[string]string{"processes/enrich.yaml": rootProcess("enrich")})
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		def := loaded.Definitions["enrich"]
		if !regexp.MustCompile(`^[0-9a-f]{16}$`).MatchString(def.DefinitionRev) {
			t.Fatalf("def_rev %q is not the first 16 lowercase hex characters", def.DefinitionRev)
		}
		filters := ProcessConsumerConfig(def, 0).FilterSubjects
		joined := strings.Join(filters, ",")
		for _, subject := range []string{"aegis.ticket", "aegis.ticket.repeat", "aegis.res.enrich", "aegis.wait.enrich", "aegis.timer.enrich", "aegis.sig.enrich"} {
			if !strings.Contains(joined, subject) {
				t.Errorf("missing filter %s in %v", subject, filters)
			}
		}

		callableRoot := writeDefinitionFiles(t, map[string]string{"processes/module.yaml": callableProcess("module")})
		callableLoaded, err := LoadDefinitions(callableRoot, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		callableFilters := ProcessConsumerConfig(callableLoaded.Definitions["module"], 0).FilterSubjects
		if len(callableFilters) != 5 || !containsString(callableFilters, "aegis.cmd.proc.module") {
			t.Fatalf("callable filters %v", callableFilters)
		}
		for _, subject := range callableFilters {
			if strings.HasPrefix(subject, "aegis.") && !containsString(callableFilters, subject) {
				t.Errorf("callable retained an unexpected subject %q", subject)
			}
		}
	})

	t.Run("global transitions and closed nested transition schemas", func(t *testing.T) {
		global := `kind: process
name: global
start: [{subject: aegis.in.x, key: '"key"'}]
targets: []
initial: open
states:
  open: {}
  closed:
    terminal: true
transitions:
  start: '{"state":"open"}'
  signal: '{"state":"open"}'
  result: '{"state":"open"}'
  timer: '{"state":"closed","result":{"done":true}}'
max_slots: 0
max_lifetime: 24h
max_transitions: 1000
`
		def, err := ParseDefinition([]byte(global), "global.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if def.Transitions.Start == "" || def.MaxSlots != 0 || def.programs["open"] == nil {
			t.Fatalf("global definition: %+v", def)
		}
		for _, kind := range []string{"start", "signal", "result", "timer"} {
			if def.programs["*"][kind] == nil {
				t.Errorf("global %s transition was not compiled", kind)
			}
		}

		cases := map[string]string{
			"unknown field in on": strings.Replace(global, "  open: {}", "  open:\n    on:\n      signla: '{\"state\":\"open\"}'", 1),
			"direct and on mixed": strings.Replace(rootProcess("enrich"), "  idle:\n", "  idle:\n    on:\n      signal: '{\"state\":\"idle\"}'", 1),
			"unknown global kind": strings.Replace(global, "max_slots: 0", "  unexpected: '{\"state\":\"open\"}'\nmax_slots: 0", 1),
			"global is not a map": strings.Replace(global, "transitions:\n  start: '{\"state\":\"open\"}'\n  signal: '{\"state\":\"open\"}'\n  result: '{\"state\":\"open\"}'\n  timer: '{\"state\":\"closed\",\"result\":{\"done\":true}}'\n", "transitions: []\n", 1),
		}
		for name, content := range cases {
			t.Run(name, func(t *testing.T) {
				if _, err := ParseDefinition([]byte(content), "bad.yaml"); err == nil {
					t.Fatalf("invalid transitions declaration was accepted")
				}
			})
		}
	})
}

// TestPRC3ExplicitPureModules keeps the procedure half of PRC-3 (procedures
// call only declared actions of modules listed in use, with exact bindings)
// and pins the amended process half (P-41): a process listing use fails to
// load naming the member.
func TestPRC3ExplicitPureModules(t *testing.T) {
	process := strings.Replace(rootProcess("enrich"), "targets: []", "use: [helpers]\ntargets: []", 1)
	t.Run("process with use fails naming the member", func(t *testing.T) {
		root := writeDefinitionFiles(t, map[string]string{"processes/enrich.yaml": process})
		_, err := LoadDefinitions(root, LoadOptions{})
		if err == nil || !strings.Contains(err.Error(), "member use is not allowed") {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("undeclared module action and inexact bindings fail ordered loading", func(t *testing.T) {
		module := `module: helpers
actions:
  read:
    params: [value]
    steps:
      - do: return
        value: params.value
`
		for _, test := range []struct{ call, with string }{{"other.read", ""}, {"helpers.read", ""}, {"helpers.read", "    with: {wrong: '\"x\"'}\n"}} {
			procedureYAML := "name: enrich\nlisten: {subject: aegis.in.x}\nuse: [helpers]\nsteps:\n  - do: call\n    action: " + test.call + "\n" + test.with
			root := writeDefinitionFiles(t, map[string]string{"modules/helpers.yaml": module, "procedure.yaml": procedureYAML})
			if _, err := procedure.Load(root); err == nil {
				t.Errorf("call %s: %v", test.call, err)
			}
		}
	})
}

// TestPRC25SettingsNumberForms covers the document-model half of the
// transition-evaluation limits: numbers above int64 live on the canonical
// double form in values and revisions. The CEL cost limit and the input/record
// caps are covered by TestWFPRC25EngineEvaluationLimits, TestEFR23ProcessRecordSizeCap
// and TestWFPRC25EventBoundary.
func TestPRC25SettingsNumberForms(t *testing.T) {
	t.Run("YAML numbers above int64 become doubles in values and revisions", func(t *testing.T) {
		for _, value := range []uint64{9223372036854775808, ^uint64(0)} {
			normalized, err := normalize(value)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := normalized.(float64); !ok {
				t.Errorf("uint64 %d normalized to %T, want float64", value, normalized)
			}
		}
		process := strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\nsettings: {file: enrich.yaml, schema: schema.json}", 1)
		root := writeDefinitionFiles(t, map[string]string{
			"processes/enrich.yaml": process,
			"settings/enrich.yaml":  "small: 9223372036854775807\nbig: 9223372036854775808\n",
			"settings/schema.json":  `true`,
		})
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		def := loaded.Definitions["enrich"]
		object := def.Settings.(map[string]any)
		if _, ok := object["small"].(int64); !ok {
			t.Errorf("small settings integer became %T", object["small"])
		}
		if number, ok := object["big"].(float64); !ok || number != float64(9223372036854775808) {
			t.Errorf("large settings integer became %T(%v)", object["big"], object["big"])
		}
		wantRevision := sha256Hex([]byte(`{"big":9223372036854776000,"small":9223372036854775807}`))
		if def.SettingsRevision != wantRevision {
			t.Errorf("settings revision %q, want canonical double revision %q", def.SettingsRevision, wantRevision)
		}
		environment, err := celenv.NewTransition()
		if err != nil {
			t.Fatal(err)
		}
		program, err := environment.CompileImports(`type(settings.small) == int && type(settings.big) == double`, false, false)
		if err != nil {
			t.Fatal(err)
		}
		value, err := celenv.FromNative(def.Settings)
		if err != nil {
			t.Fatal(err)
		}
		out, err := program.Eval(celenv.Vars{"settings": value})
		if err != nil {
			t.Fatal(err)
		}
		if ok, typed := out.AsBool(); !typed || !ok {
			t.Errorf("CEL number types are wrong: %v", out)
		}
	})

	t.Run("settings exact one MiB and one byte above", func(t *testing.T) {
		process := strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\nsettings: {file: enrich.yaml, schema: schema.json}", 1)
		for _, test := range []struct {
			size    int
			invalid bool
		}{{maxSettingsBytes, false}, {maxSettingsBytes + 1, true}} {
			padding := test.size - len("value: x\n")
			content := "value: x\n" + strings.Repeat("#", padding)
			root := writeDefinitionFiles(t, map[string]string{
				"processes/enrich.yaml": process,
				"settings/enrich.yaml":  content,
				"settings/schema.json":  `true`,
			})
			loaded, err := LoadDefinitions(root, LoadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, disabled := loaded.Disabled["enrich"]; disabled != test.invalid {
				t.Fatalf("size %d invalid=%v", test.size, test.invalid)
			}
		}
	})
}

func TestDefinitionClosedSchemasAndTargets(t *testing.T) {
	t.Run("dynamic patterns and acknowledgement", func(t *testing.T) {
		process := strings.Replace(callableProcess("commands"), "targets: [youtrack.comment]", "targets: [youtrack.comment]\ndynamic_targets: [proc.*]\ndynamic_targets_ack: true", 1)
		def, err := ParseDefinition([]byte(process), "commands.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if !def.DynamicTargetsAck || !containsString(def.DynamicTargets, "proc.*") {
			t.Fatalf("dynamic declaration: %+v", def.DynamicTargets)
		}
	})

	t.Run("limits and placement rejection table", func(t *testing.T) {
		cases := map[string]string{
			"slots negative":    strings.Replace(rootProcess("enrich"), "max_slots: 8", "max_slots: -1", 1),
			"slots 65":          strings.Replace(rootProcess("enrich"), "max_slots: 8", "max_slots: 65", 1),
			"transitions 1001":  strings.Replace(rootProcess("enrich"), "max_transitions: 1000", "max_transitions: 1001", 1),
			"pure callable":     strings.Replace(callableProcess("module"), "targets: [youtrack.comment]", "targets: []", 1),
			"callable record":   callableProcess("module") + "record: {bucket: data, key: 'link.{key}'}\n",
			"depth unkeyed":     callableProcess("module") + "depth: transparent\n",
			"idle none":         rootProcess("enrich") + "lifetime: open\nidle_timeout: none\n",
			"bad cron":          rootProcess("enrich") + "schedules: [{name: nightly, cron: '* * * * * *', key: all}]\n",
			"schedule timezone": rootProcess("enrich") + "schedules: [{name: nightly, cron: '0 3 * * *', key: all, timezone: Europe/Berlin}]\n",
			"schedule data":     rootProcess("enrich") + "schedules: [{name: nightly, cron: '0 3 * * *', key: all, data: {x: 1}}]\n",
			"unknown dynamic":   strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\ndynamic_targets: [proc.*]", 1),
		}
		for name, content := range cases {
			t.Run(name, func(t *testing.T) {
				if _, err := ParseDefinition([]byte(content), "bad.yaml"); err == nil {
					t.Fatalf("invalid declaration was accepted")
				}
			})
		}
	})

	t.Run("zero and sixty-four slots are accepted within the cap", func(t *testing.T) {
		for _, slots := range []int{0, 64} {
			content := strings.Replace(rootProcess("enrich"), "max_slots: 8", fmt.Sprintf("max_slots: %d", slots), 1)
			def, err := ParseDefinition([]byte(content), "enrich.yaml")
			if err != nil {
				t.Fatalf("max_slots %d: %v", slots, err)
			}
			if got := def.MaxSlots; got != slots {
				t.Errorf("max_slots = %d, want %d", got, slots)
			}
		}
	})

	t.Run("dynamic pattern count acknowledgement boundary", func(t *testing.T) {
		patterns := []string{"a.*", "b.*", "c.*", "d.*", "e.*", "f.*", "g.*", "h.*", "i.*"}
		for _, test := range []struct {
			count int
			ack   bool
			valid bool
		}{{8, false, true}, {9, false, false}, {9, true, true}} {
			content := callableProcess("commands")
			content = strings.Replace(content, "targets: [youtrack.comment]", "targets: [youtrack.comment]\ndynamic_targets: ["+strings.Join(patterns[:test.count], ", ")+"]", 1)
			if test.ack {
				content += "dynamic_targets_ack: true\n"
			}
			_, err := ParseDefinition([]byte(content), "commands.yaml")
			if test.valid && err != nil {
				t.Errorf("count %d ack %v rejected: %v", test.count, test.ack, err)
			}
			if !test.valid && err == nil {
				t.Errorf("count %d without acknowledgement loaded: %v", test.count, err)
			}
		}
	})

	t.Run("lifetime and transition count boundaries", func(t *testing.T) {
		invalid := map[string]string{
			"zero lifetime":       strings.Replace(rootProcess("enrich"), "max_lifetime: 24h", "max_lifetime: 0s", 1),
			"lifetime above cap":  strings.Replace(rootProcess("enrich"), "max_lifetime: 24h", "max_lifetime: 24h0m0.000000001s", 1),
			"idle above six days": strings.Replace(rootProcess("enrich"), "max_lifetime: 24h\nmax_transitions: 1000", "lifetime: open\nidle_timeout: 144h1s", 1),
		}
		for name, content := range invalid {
			t.Run(name, func(t *testing.T) {
				if _, err := ParseDefinition([]byte(content), "bad.yaml"); err == nil {
					t.Fatalf("invalid lifetime declaration was accepted")
				}
			})
		}
		for _, idle := range []string{"1h", "144h"} {
			content := strings.Replace(rootProcess("enrich"), "max_lifetime: 24h\nmax_transitions: 1000", "lifetime: open\nidle_timeout: "+idle, 1)
			if _, err := ParseDefinition([]byte(content), "enrich.yaml"); err != nil {
				t.Errorf("idle_timeout %s rejected: %v", idle, err)
			}
		}
	})

	t.Run("waiting transitions compile for roots and callable modules", func(t *testing.T) {
		rootContent := rootProcess("enrich") + "on_waiting: '{\"state\":\"idle\"}'\n"
		def, err := ParseDefinition([]byte(rootContent), "enrich.yaml")
		if err != nil {
			t.Fatalf("root on_waiting rejected: %v", err)
		}
		if def.onWaitingProgram == nil {
			t.Fatal("root on_waiting was not compiled")
		}
		out, err := def.onWaitingProgram.Eval(nil)
		if err != nil {
			t.Fatal(err)
		}
		members, ok := out.AsMap()
		if !ok {
			t.Fatal("root on_waiting did not return a map")
		}
		if state, _ := members["state"].AsString(); state != "idle" {
			t.Errorf("root on_waiting state %q", state)
		}

		callableContent := callableProcess("module") + "on_waiting: '{\"state\":\"idle\",\"wait\":params.forward}'\n"
		if _, err := ParseDefinition([]byte(callableContent), "module.yaml"); err != nil {
			t.Fatalf("callable on_waiting with params rejected: %v", err)
		}
		rootContent = rootProcess("enrich") + "on_waiting: '{\"state\":\"idle\",\"wait\":params.forward}'\n"
		if _, err := ParseDefinition([]byte(rootContent), "enrich.yaml"); err == nil {
			t.Fatal("root on_waiting incorrectly exposed params")
		}
	})

	t.Run("open lifetime defaults and schedules", func(t *testing.T) {
		process := strings.Replace(rootProcess("enrich"), "max_lifetime: 24h\nmax_transitions: 1000\n", "lifetime: open\nclose_on: [aegis.ticket.repeat]\nschedules: [{name: nightly, cron: '17 */6 * * *', key: all}]\n", 1)
		def, err := ParseDefinition([]byte(process), "enrich.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if def.Lifetime.IdleTimeout == nil || *def.Lifetime.IdleTimeout != 6*24*time.Hour || len(def.Schedules) != 1 {
			t.Fatalf("open defaults: %+v", def.Lifetime)
		}
	})
}

func TestDefinitionOptionsAndDataPrefix(t *testing.T) {
	t.Run("custom data prefix and settings registration", func(t *testing.T) {
		process := strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\nsettings: {file: enrich.yaml, schema: schema.json}\nrecord: {bucket: data, key: 'foo.{key}', parts: []}", 1)
		root := writeDefinitionFiles(t, map[string]string{"processes/enrich.yaml": process, "settings/enrich.yaml": "ok: true\n", "settings/schema.json": `true`})
		called := 0
		loaded, err := LoadDefinitions(root, LoadOptions{
			AllowedRecordPrefixes: []string{"foo."},
			SettingsValidator: func(definition *Definition, settings any) error {
				called++
				if definition.Name != "enrich" || settings.(map[string]any)["ok"] != true {
					t.Fatalf("registration input: %+v %#v", definition, settings)
				}
				return fmt.Errorf("registration rejected")
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if called != 1 || !strings.Contains(loaded.Disabled["enrich"], "registration rejected") {
			t.Fatalf("registration called=%d reason=%q", called, loaded.Disabled["enrich"])
		}
		def := loaded.Definitions["enrich"]
		if key, err := RecordKey(def.Record, "K"); err != nil || key != "foo.K" {
			t.Fatalf("custom record prefix: %q, %v", key, err)
		}
	})
	t.Run("record prefix outside the allowlist is rejected", func(t *testing.T) {
		process := strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\nrecord: {bucket: data, key: 'foo.{key}'}", 1)
		root := writeDefinitionFiles(t, map[string]string{"processes/enrich.yaml": process})
		if _, err := LoadDefinitions(root, LoadOptions{}); err == nil {
			t.Fatal("record prefix outside the allowlist was accepted")
		}
	})
	t.Run("settings absent", func(t *testing.T) {
		root := writeDefinitionFiles(t, map[string]string{"processes/enrich.yaml": rootProcess("enrich")})
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		def := loaded.Definitions["enrich"]
		if def.Settings != nil || def.SettingsRevision != "" {
			t.Fatalf("absent settings: %#v %q", def.Settings, def.SettingsRevision)
		}
	})
}

func TestSemanticSettingsDefaultsAreRetained(t *testing.T) {
	process := strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\nsettings: {file: enrich.yaml, schema: schema.json}", 1)
	root := writeDefinitionFiles(t, map[string]string{
		"processes/enrich.yaml": process,
		"settings/enrich.yaml":  "{}\n",
		"settings/schema.json":  `true`,
	})
	loaded, err := LoadDefinitions(root, LoadOptions{SettingsValidator: func(definition *Definition, settings any) error {
		settings.(map[string]any)["answer"] = int64(42)
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	def := loaded.Definitions["enrich"]
	if def.Settings.(map[string]any)["answer"] != int64(42) {
		t.Fatalf("semantic defaults = %#v", def.Settings)
	}
	wantRevision, _ := canonicalRevision(def.Settings)
	if def.SettingsRevision != wantRevision {
		t.Fatalf("settings revision %q does not cover validated defaults, want %q", def.SettingsRevision, wantRevision)
	}
}

func TestOpenLifetimeKeyedCallable(t *testing.T) {
	process := strings.Replace(callableProcess("aggregate"), "max_lifetime: 24h\nmax_transitions: 1000", "keyed: true\ndepth: transparent\nlifetime: open\nidle_timeout: 1h", 1)
	def, err := ParseDefinition([]byte(process), "aggregate.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !def.Lifetime.Open || def.Lifetime.IdleTimeout == nil || *def.Lifetime.IdleTimeout != time.Hour || def.MaxLifetime != 0 {
		t.Fatalf("open keyed definition = %+v", def.Lifetime)
	}
	invalid := strings.Replace(callableProcess("ordinary"), "max_lifetime: 24h\nmax_transitions: 1000", "lifetime: open\nidle_timeout: 1h", 1)
	if _, err := ParseDefinition([]byte(invalid), "ordinary.yaml"); err == nil {
		t.Fatal("ordinary callable open lifetime was accepted")
	}
}

func TestLoaderAdditionalSchemaRejections(t *testing.T) {
	cases := map[string]string{
		"use not list":          strings.Replace(rootProcess("enrich"), "targets: []", "use: helpers\ntargets: []", 1),
		"start and callable":    strings.Replace(callableProcess("enrich"), "callable: true", "callable: true\nstart: [{subject: aegis.in.x, key: '\"x\"'}]", 1),
		"empty start":           strings.Replace(rootProcess("enrich"), "  - subject: aegis.ticket\n    key: event.data.issue", "  []", 1),
		"bad subject":           strings.Replace(rootProcess("enrich"), "aegis.ticket\n", "other.ticket\n", 1),
		"missing initial":       strings.Replace(rootProcess("enrich"), "initial: idle\n", "", 1),
		"terminal initial":      strings.Replace(rootProcess("enrich"), "  idle:\n", "  idle:\n    terminal: true\n", 1),
		"unknown state field":   strings.Replace(rootProcess("enrich"), "  idle:\n", "  idle:\n    unknown: true\n", 1),
		"bad state name":        strings.Replace(rootProcess("enrich"), "  idle:\n", "  Bad:\n", 1),
		"args on root":          strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\nargs_schema: args.json", 1),
		"record on callable":    callableProcess("enrich") + "record: {bucket: data, key: 'link.{key}'}\n",
		"schedule on callable":  callableProcess("enrich") + "schedules: [{name: nightly, cron: '* * * * *', key: all}]\n",
		"bad close subset":      strings.Replace(rootProcess("enrich"), "max_lifetime: 24h\nmax_transitions: 1000", "lifetime: open\nclose_on: [aegis.notASignal]", 1),
		"short idle":            strings.Replace(rootProcess("enrich"), "max_lifetime: 24h\nmax_transitions: 1000", "lifetime: open\nidle_timeout: 59m", 1),
		"long idle":             strings.Replace(rootProcess("enrich"), "max_lifetime: 24h\nmax_transitions: 1000", "lifetime: open\nidle_timeout: 7d", 1),
		"bad dynamic pattern":   strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\ndynamic_targets: ['bad..*']", 1),
		"ack without dynamic":   strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\ndynamic_targets_ack: true", 1),
		"bad static target":     strings.Replace(rootProcess("enrich"), "targets: []", "targets: [proc.operation]", 1),
		"bad schedule name":     rootProcess("enrich") + "schedules: [{name: Bad, cron: '* * * * *', key: all}]\n",
		"lifetime limits mixed": strings.Replace(rootProcess("enrich"), "max_lifetime: 24h", "lifetime: open\nmax_lifetime: 24h", 1),
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseDefinition([]byte(content), "bad.yaml"); err == nil {
				t.Fatalf("invalid declaration was accepted")
			}
		})
	}
	t.Run("settings traversal disables the type", func(t *testing.T) {
		process := strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\nsettings: {file: '../secret', schema: schema.json}", 1)
		root := writeDefinitionFiles(t, map[string]string{"processes/enrich.yaml": process})
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if reason, disabled := loaded.Disabled["enrich"]; !disabled || !strings.HasPrefix(reason, "settings:") {
			t.Fatalf("settings traversal reason %q disabled=%v", reason, disabled)
		}
	})
}

func TestSettingsFailureForms(t *testing.T) {
	process := strings.Replace(rootProcess("enrich"), "targets: []", "targets: []\nsettings: {file: enrich.yaml, schema: schema.json}", 1)
	for _, test := range []struct {
		name, settings, schema string
	}{
		{"malformed YAML", "value: [\n", `true`},
		{"multiple YAML documents", "value: 1\n---\nvalue: 2\n", `true`},
		{"missing schema", "value: 1\n", ""},
		{"malformed schema", "value: 1\n", `{"type":`},
		{"schema mismatch", "value: text\n", `{"type":"object","properties":{"value":{"type":"integer"}}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			files := map[string]string{"processes/enrich.yaml": process, "settings/enrich.yaml": test.settings}
			if test.schema != "" {
				files["settings/schema.json"] = test.schema
			}
			loaded, err := LoadDefinitions(writeDefinitionFiles(t, files), LoadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, disabled := loaded.Disabled["enrich"]; !disabled {
				t.Fatal("settings failure did not disable the type")
			}
		})
	}
}

func TestNormalizeScalarAndContainerForms(t *testing.T) {
	now := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	input := map[any]any{
		"int8": int8(-8), "int16": int16(-16), "int32": int32(-32), "int64": int64(-64), "int": int(-1),
		"uint": uint(1), "uint8": uint8(8), "uint16": uint16(16), "uint32": uint32(32), "uint64": uint64(64),
		"float32": float32(1.5), "float64": float64(2.5), "jsonNumber": json.Number("1.25"), "time": now,
		"list": []any{json.Number("2")},
	}
	value, err := normalize(input)
	if err != nil {
		t.Fatal(err)
	}
	object := value.(map[string]any)
	for _, key := range []string{"int8", "int16", "int32", "int64", "int", "uint8", "uint16", "uint32", "uint64"} {
		if _, ok := object[key].(int64); !ok {
			t.Errorf("%s became %T", key, object[key])
		}
	}
	if object["time"] != now.Format(time.RFC3339Nano) || object["jsonNumber"] != 1.25 || object["list"].([]any)[0] != int64(2) {
		t.Fatalf("normalized: %#v", object)
	}
	if _, err := canonicalRevision(object); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []any{math.NaN(), math.Inf(1), map[any]any{1: "non-string"}, make(chan int)} {
		if _, err := normalize(invalid); err == nil {
			t.Errorf("normalized invalid %T", invalid)
		}
	}
}

func TestSchemaRemainingVocabulary(t *testing.T) {
	schema, err := ParseSchema([]byte(`{
		"type":"array","prefixItems":[{"type":"string"}],"items":{"type":"integer","multipleOf":2},
		"contains":{"const":4},"minItems":2,"maxItems":3
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.Validate([]any{"x", int64(2), int64(4)}); err != nil {
		t.Fatal(err)
	}
	for _, value := range [][]any{{"x", int64(3)}, {"x", int64(2)}, {int64(1), int64(2)}, {"x", int64(2), int64(4), int64(6)}} {
		if err := schema.Validate(value); err == nil {
			t.Errorf("accepted %v", value)
		}
	}
	objectSchema, err := ParseSchema([]byte(`{"type":"object","minProperties":1,"maxProperties":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := objectSchema.Validate(map[string]any{"x": true}); err != nil {
		t.Fatal(err)
	}
	if err := objectSchema.Validate(map[string]any{}); err == nil {
		t.Error("minProperties was not enforced")
	}
	if err := objectSchema.Validate(map[string]any{"x": true, "y": true}); err == nil {
		t.Error("maxProperties was not enforced")
	}
}

// deepCopy isolates each schema rejection case from mutations made by the
// preceding cases without exposing a production-only test helper.
func deepCopy(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, entry := range v {
			out[key] = deepCopy(entry)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, entry := range v {
			out[i] = deepCopy(entry)
		}
		return out
	default:
		return value
	}
}

func TestProcessJSONSchemaValidation(t *testing.T) {
	schema, err := ParseSchema([]byte(`{
		"$defs": {"name": {"type":"string","minLength":1,"maxLength":8}},
		"type":"object",
		"required":["name","mode","items"],
		"properties":{
			"name":{"$ref":"#/$defs/name"},
			"mode":{"enum":["window","leading"]},
			"count":{"type":"integer","minimum":1,"maximum":20},
			"ratio":{"type":"number","exclusiveMinimum":0,"exclusiveMaximum":1},
			"items":{"type":"array","minItems":1,"maxItems":3,"uniqueItems":true,"items":{"type":["string","integer"]}},
			"labels":{"type":"object","patternProperties":{"^[a-z]+$":{"type":"string"}},"additionalProperties":false}
		},
		"additionalProperties":false
	}`))
	if err != nil {
		t.Fatal(err)
	}
	valid := map[string]any{"name": "enrich", "mode": "window", "count": int64(2), "ratio": 0.5, "items": []any{"x", int64(1)}, "labels": map[string]any{"team": "sre"}}
	if err := schema.Validate(valid); err != nil {
		t.Fatalf("valid settings rejected: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(map[string]any)
		path   string
	}{
		{"missing", func(v map[string]any) { delete(v, "name") }, "name"},
		{"additional", func(v map[string]any) { v["extra"] = true }, "extra"},
		{"reference", func(v map[string]any) { v["name"] = "" }, "name"},
		{"enum", func(v map[string]any) { v["mode"] = "coalesce" }, "enum"},
		{"minimum", func(v map[string]any) { v["count"] = int64(0) }, "minimum"},
		{"exclusive", func(v map[string]any) { v["ratio"] = 1.0 }, "exclusiveMaximum"},
		{"items", func(v map[string]any) { v["items"] = []any{} }, "fewer"},
		{"unique", func(v map[string]any) { v["items"] = []any{"x", "x"} }, "unique"},
		{"item type", func(v map[string]any) { v["items"] = []any{true} }, "type"},
		{"label", func(v map[string]any) { v["labels"] = map[string]any{"Bad": "x"} }, "additional"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			copyOfValid := deepCopy(valid).(map[string]any)
			test.mutate(copyOfValid)
			if err := schema.Validate(copyOfValid); err == nil || !strings.Contains(err.Error(), test.path) {
				t.Fatalf("got %v, want path %s", err, test.path)
			}
		})
	}
}

func TestProcessJSONSchemaCombinatorsAndShape(t *testing.T) {
	schema, err := ParseSchema([]byte(`{
		"allOf":[{"type":"integer"},{"minimum":2}],
		"anyOf":[{"const":2},{"const":3}],
		"not":{"const":4}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []int64{2, 3} {
		if err := schema.Validate(value); err != nil {
			t.Errorf("valid %d: %v", value, err)
		}
	}
	for _, value := range []any{int64(1), int64(4), "2"} {
		if err := schema.Validate(value); err == nil {
			t.Errorf("invalid %v accepted", value)
		}
	}
	oneOf, err := ParseSchema([]byte(`{"oneOf":[{"type":"number"},{"type":"integer"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := oneOf.Validate(1.5); err != nil {
		t.Errorf("single oneOf branch rejected: %v", err)
	}
	if err := oneOf.Validate(int64(1)); err == nil {
		t.Error("two oneOf branches accepted")
	}
	falseSchema, err := ParseSchema([]byte(`false`))
	if err != nil {
		t.Fatal(err)
	}
	if err := falseSchema.Validate(nil); err == nil {
		t.Error("false schema accepted a value")
	}
	for _, raw := range []string{`{"type":"unknown"}`, `{"$ref":"https://example.invalid/schema"}`, `{"required":[1]}`, `{"allOf":[]}`, `[]`, `{} {}`} {
		if _, err := ParseSchema([]byte(raw)); err == nil {
			t.Errorf("accepted malformed schema %s", raw)
		}
	}
}

func TestCallableArgsAndOutputSchemas(t *testing.T) {
	process := strings.Replace(callableProcess("module"), "targets: [youtrack.comment]", "targets: [youtrack.comment]\nargs_schema: args.json\noutput_schema: output.json", 1)
	root := writeDefinitionFiles(t, map[string]string{
		"processes/module.yaml": process,
		"settings/args.json":    `{"type":"object","required":["issue"],"properties":{"issue":{"type":"string"}},"additionalProperties":false}`,
		"settings/output.json":  `{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}},"additionalProperties":false}`,
	})
	loaded, err := LoadDefinitions(root, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	def := loaded.Definitions["module"]
	if def.ArgsSchema != "args.json" || def.OutputSchema != "output.json" {
		t.Fatalf("schema paths: %q %q", def.ArgsSchema, def.OutputSchema)
	}
	if err := def.ArgsValidator.Validate(map[string]any{"issue": "OPS-12"}); err != nil {
		t.Fatal(err)
	}
	if err := def.ArgsValidator.Validate(map[string]any{"issue": "OPS-12", "extra": true}); err == nil {
		t.Error("args additional property accepted")
	}
	if err := def.OutputValidator.Validate(map[string]any{"ok": true}); err != nil {
		t.Fatal(err)
	}
	if err := def.OutputValidator.Validate(map[string]any{"ok": "true"}); err == nil {
		t.Error("output wrong type accepted")
	}
}

// TestDeclarationMembersCoverPublishesAndTimers checks that the loader accepts
// and validates the publishes and timers members of the definition grammar
// (D-27 and the root_trace flag of OBS-3).
func TestDeclarationMembersCoverPublishesAndTimers(t *testing.T) {
	t.Run("valid members are retained", func(t *testing.T) {
		text := strings.Replace(rootProcess("publisher"), "signals:",
			"publishes: [aegis.in.youtrack.state]\ntimers:\n  - name: state_poll\n    root_trace: true\nsignals:", 1)
		def, err := ParseDefinition([]byte(text), "publisher.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if len(def.Publishes) != 1 || def.Publishes[0] != "aegis.in.youtrack.state" {
			t.Fatalf("publishes = %v", def.Publishes)
		}
		if len(def.Timers) != 1 || def.Timers[0].Name != "state_poll" || !def.Timers[0].RootTrace {
			t.Fatalf("timers = %+v", def.Timers)
		}
	})
	t.Run("invalid publishes subjects are rejected", func(t *testing.T) {
		for _, subject := range []string{
			"aegis.cmd.youtrack.comment", "aegis.res.link", "aegis.wait.link", "aegis.timer.link", "aegis.dlq.proc.link",
			"aegis.in.telegram.comment", "aegis.>", "alerts.ticket",
		} {
			text := strings.Replace(rootProcess("publisher"), "signals:", "publishes: ["+subject+"]\nsignals:", 1)
			_, err := ParseDefinition([]byte(text), "publisher.yaml")
			if err == nil || !strings.Contains(err.Error(), "publishes") {
				t.Errorf("publishes subject %q accepted: %v", subject, err)
			}
		}
	})
	t.Run("invalid timer declarations are rejected", func(t *testing.T) {
		for _, timers := range []string{
			"- name: sys:lifetime\n      root_trace: true",
			"- name: state_poll\n      root_trace: true\n  - name: state_poll",
			"- name: ''",
			"- root_trace: true",
		} {
			text := strings.Replace(rootProcess("publisher"), "signals:", "timers:\n    "+timers+"\nsignals:", 1)
			if _, err := ParseDefinition([]byte(text), "publisher.yaml"); err == nil {
				t.Errorf("timer declaration accepted: %q", timers)
			}
		}
	})
}

// TestE8MissingPartsLoadError checks that a process file with a composite
// record key and no parts declaration fails the load (E-8).
func TestE8MissingPartsLoadError(t *testing.T) {
	text := strings.Replace(rootProcess("first"), "max_slots: 8",
		"record: {bucket: data, key: 'tkr.{key.0}.{key.1}'}\nmax_slots: 8", 1)
	if _, err := ParseDefinition([]byte(text), "first.yaml"); err == nil || !strings.Contains(err.Error(), "parts") {
		t.Fatalf("composite record without parts accepted: %v", err)
	}
	text = strings.Replace(rootProcess("first"), "max_slots: 8",
		"record: {bucket: data, key: 'tkr.{key.0}.{key.1}', parts: [link]}\nmax_slots: 8", 1)
	if _, err := ParseDefinition([]byte(text), "first.yaml"); err == nil || !strings.Contains(err.Error(), "parts") {
		t.Fatalf("wrong part count accepted: %v", err)
	}
	text = strings.Replace(rootProcess("first"), "max_slots: 8",
		"record: {bucket: data, key: 'tkr.{key.0}.{key.1}', parts: [link, episode]}\nmax_slots: 8", 1)
	if _, err := ParseDefinition([]byte(text), "first.yaml"); err != nil {
		t.Fatalf("named parts rejected: %v", err)
	}
}

// TestE8CompositeRecordLocations checks the E-8 record-location grammar of the
// loader: the template table runs against validateRecordTemplate, expansion
// against RecordKey, and the reverse mapping against
// processKeyFromRecordLocation.
func TestE8CompositeRecordLocations(t *testing.T) {
	parse := func(template string, parts []string) error {
		return validateRecordTemplate(&RecordRef{Bucket: "data", Key: template, Parts: parts})
	}
	t.Run("single link key formats and parses without colon substitution", func(t *testing.T) {
		if err := parse("link.{key}", nil); err != nil {
			t.Fatal(err)
		}
		ref := &RecordRef{Bucket: "data", Key: "link.{key}"}
		key, err := RecordKey(ref, strings.Repeat("a", 64))
		if err != nil || key != "link."+strings.Repeat("a", 64) {
			t.Fatalf("expanded %q, %v", key, err)
		}
		processKey, err := processKeyFromRecordLocation(ref, key)
		if err != nil || processKey != strings.Repeat("a", 64) {
			t.Fatalf("parsed %q, %v", processKey, err)
		}
		if _, err := RecordKey(ref, "H:4868"); err != nil {
			t.Fatal("single key rejected a colon key")
		}
		if key, _ := RecordKey(ref, "H:4868"); !strings.Contains(key, "H:4868") {
			t.Fatal("single key substituted a composite colon key")
		}
	})

	t.Run("key hash uses forty lowercase hex characters", func(t *testing.T) {
		if err := parse("tkr.{key_hash}", nil); err != nil {
			t.Fatal(err)
		}
		ref := &RecordRef{Bucket: "data", Key: "tkr.{key_hash}"}
		key, err := RecordKey(ref, "H:4868")
		if err != nil || key != "tkr."+hashPrefix("H:4868", 40) {
			t.Fatalf("hash key %q, %v", key, err)
		}
		// The hashed form is one-way: no stored key reveals the process key.
		if _, err := processKeyFromRecordLocation(ref, key); err == nil {
			t.Fatal("a hashed record key was reversed to its process key")
		}
	})

	t.Run("composite ticket key names both parts and is replay stable", func(t *testing.T) {
		if err := parse("tkr.{key.0}.{key.1}", []string{"link", "episode"}); err != nil {
			t.Fatal(err)
		}
		for _, parts := range [][]string{nil, {}} {
			if err := parse("tkr.{key.0}.{key.1}", parts); err == nil {
				t.Fatalf("composite declaration without parts accepted: %v", parts)
			}
		}
		ref := &RecordRef{Bucket: "data", Key: "tkr.{key.0}.{key.1}", Parts: []string{"link", "episode"}}
		key, err := RecordKey(ref, "H:4868")
		if err != nil || key != "tkr.H.4868" {
			t.Fatalf("composite key %q, %v", key, err)
		}
		for i := 0; i < 3; i++ {
			replayed, err := RecordKey(ref, "H:4868")
			if err != nil || replayed != key {
				t.Fatalf("replay %d changed key: %q, %v", i, replayed, err)
			}
		}
		processKey, err := processKeyFromRecordLocation(ref, key)
		if err != nil || processKey != "H:4868" {
			t.Fatalf("parsed composite %q, %v", processKey, err)
		}
		for _, processKey := range []string{"H", "H:4868:extra"} {
			if _, err := RecordKey(ref, processKey); err == nil {
				t.Errorf("accepted zero, one or too many parts in %q", processKey)
			}
		}
		for _, recordKey := range []string{"other.H.4868", "tkr.H", "tkr.H.4868.extra", "tkr..4868"} {
			if _, err := processKeyFromRecordLocation(ref, recordKey); err == nil {
				t.Errorf("parsed invalid record key %q", recordKey)
			}
		}
	})

	t.Run("composite grammar accepts any arity", func(t *testing.T) {
		if err := parse("tkr.{key.0}.{key.1}.{key.2}", []string{"link", "episode", "retry"}); err != nil {
			t.Fatal(err)
		}
		three := &RecordRef{Bucket: "data", Key: "tkr.{key.0}.{key.1}.{key.2}", Parts: []string{"link", "episode", "retry"}}
		key, err := RecordKey(three, "H:4868:9")
		if err != nil || key != "tkr.H.4868.9" {
			t.Fatalf("three-part key %q, %v", key, err)
		}
		processKey, err := processKeyFromRecordLocation(three, key)
		if err != nil || processKey != "H:4868:9" {
			t.Fatalf("three-part parse %q, %v", processKey, err)
		}
		if _, err := RecordKey(three, "H:4868"); err == nil {
			t.Error("two-part process key accepted for a three-part template")
		}
		if err := parse("ticket.{key.0}.{key.1}", []string{"issue", "episode"}); err != nil {
			t.Fatalf("composite under the ticket prefix rejected: %v", err)
		}
	})

	t.Run("grammar rejection", func(t *testing.T) {
		cases := []struct {
			template string
			parts    []string
		}{
			{"tkr.{key.0}", []string{"link"}},
			{"tkr.{key.0}.{key.1}", []string{}},
			{"tkr.{key.0}.{key.1}", []string{"link"}},
			{"tkr.{key.0}.{key.1}.{key.2}", []string{"link", "episode"}},
			{"tkr.{key.00}.{key.1}", []string{"link", "episode"}},
			{"tkr.{key.0}.{key.01}", []string{"link", "episode"}},
			{"tkr.{key.1}.{key.0}", []string{"link", "episode"}},
			{"tkr.{key.0}.{key.0}", []string{"link", "episode"}},
			{"tkr.{key.0}:{key.1}", []string{"link", "episode"}},
			{"tkr.{key.0}.{key.1}.suffix", []string{"link", "episode"}},
			{"tkr.{key_hash.0}.{key.1}", []string{"link", "episode"}},
			{"tkr.{key.0}.{key.1}", []string{"link", "link"}},
			{"tkr.{key}", []string{"unexpected"}},
			{"tkr.{unknown}", nil},
			{"tkr.key", nil},
			{"link.{key}tail", nil},
		}
		for _, test := range cases {
			t.Run(test.template, func(t *testing.T) {
				if err := parse(test.template, test.parts); err == nil {
					t.Errorf("accepted %q with parts %v", test.template, test.parts)
				}
			})
		}
		if err := validateRecordTemplate(&RecordRef{Bucket: "aegis_proc", Key: "link.{key}"}); err == nil {
			t.Error("accepted a non-data bucket")
		}
	})

	t.Run("two loaded types cannot claim one prefix", func(t *testing.T) {
		first := strings.Replace(rootProcess("first"), "max_slots: 8", "record: {bucket: data, key: 'link.{key}'}\nmax_slots: 8", 1)
		second := strings.Replace(rootProcess("second"), "max_slots: 8", "record: {bucket: data, key: 'link.{key_hash}'}\nmax_slots: 8", 1)
		root := writeDefinitionFiles(t, map[string]string{"processes/first.yaml": first, "processes/second.yaml": second})
		_, err := LoadDefinitions(root, LoadOptions{})
		if err == nil || !strings.Contains(err.Error(), "first.yaml") || !strings.Contains(err.Error(), "link.") {
			t.Fatalf("duplicate prefix error: %v", err)
		}
	})

	t.Run("mirror cannot replace runtime members", func(t *testing.T) {
		for _, mirror := range [][]string{{"ticket", "episode"}, {"state"}, {"slots"}, {"params"}, {"terminal_result"}, {"groups"}, {"revision"}, {"ticket", "ticket"}, {"not-valid"}} {
			err := validateRecordTemplate(&RecordRef{Bucket: "data", Key: "link.{key}", Mirror: mirror})
			// The valid pair must pass; every other list must fail.
			if strings.Join(mirror, ",") == "ticket,episode" {
				if err != nil {
					t.Fatalf("valid mirror rejected: %v", err)
				}
				continue
			}
			if err == nil {
				t.Errorf("accepted mirror %v", mirror)
			}
		}
	})
}
