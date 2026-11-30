package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// scrapeMetrics reads the admin /metrics endpoint of a running role process.
func scrapeMetrics(t *testing.T, admin string) string {
	t.Helper()
	response := getEventually(t, "http://"+admin+"/metrics")
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// seriesValue returns the value of one exact series line such as
// aegis_x_total{a="1",b="2"}; labels are in the exposition's sorted order.
func seriesValue(body, series string) (float64, bool) {
	scanner := bufio.NewScanner(strings.NewReader(body))
	scanner.Buffer(make([]byte, 1<<20), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		rest, ok := strings.CutPrefix(line, series+" ")
		if !ok {
			continue
		}
		value, err := strconv.ParseFloat(strings.TrimSpace(rest), 64)
		return value, err == nil
	}
	return 0, false
}

type seriesCheck struct {
	series string
	check  func(float64) bool
	want   string
}

func equal(value float64) func(float64) bool { return func(got float64) bool { return got == value } }
func atLeast(value float64) func(float64) bool {
	return func(got float64) bool { return got >= value }
}

// waitSeries scrapes until every check holds, then returns the last body.
func waitSeries(t *testing.T, admin string, checks []seriesCheck) string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		body := scrapeMetrics(t, admin)
		failed := ""
		for _, check := range checks {
			value, ok := seriesValue(body, check.series)
			if !ok || !check.check(value) {
				failed = check.series + " (want " + check.want + ", present " + strconv.FormatBool(ok) + ", value " + strconv.FormatFloat(value, 'g', -1, 64) + ")"
				break
			}
		}
		if failed == "" {
			return body
		}
		if time.Now().After(deadline) {
			t.Fatalf("metric not reached: %s\n%s", failed, body)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestOBS_LiveCombinedRolesExportEveryRoleMetric(t *testing.T) {
	var created atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ytToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case r.URL.Path == "/api/admin/projects/SRE/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Aegis ID"}}]`)
		case r.URL.Path == "/api/admin/projects/SRE":
			_, _ = io.WriteString(w, `{"id":"project-1"}`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodGet:
			_, _ = io.WriteString(w, `[]`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodPost:
			created.Add(1)
			_, _ = io.WriteString(w, `{"id":"1","idReadable":"SRE-1"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	server := testnats.Start(t)
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	definition := `kind: process
name: writer
initial: creating
start:
  - subject: aegis.in.alertmanager.notification
    key: 'event.data.dedup_key'
targets: [youtrack.create_issue]
max_slots: 1
states:
  creating: {}
  done:
    terminal: true
transitions:
  start: '{"state":"creating","data":{},"calls":[{"slot":"create","target":"youtrack.create_issue","args":{"project":"SRE","summary":"combined","description":"combined","marker":"__MARKER__"},"timeout":duration("1m")}]}'
  result: 'slot == "create" && result.status == "ok" ? {"state":"done","data":{},"result":{"outcome":"accepted"}} : {"state":"done","data":{},"result":{"outcome":"failed"}}'
`
	definition = strings.Replace(definition, "__MARKER__", "aegis2i"+strings.Repeat("0", 64)+"e42", 1)
	if err := os.WriteFile(filepath.Join(dir, "processes", "writer.yaml"), []byte(definition), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := roleTestConfig(t, server.URL(), dir)
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"SRE"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	roles := []config.Role{config.RoleIngress, config.RoleHost, config.EffectorRole("youtrack")}
	go func() { result <- runV2Roles(ctx, cfg, roles, logger) }()
	hook := waitAdminAddress(t, &output, "ingress", result)
	admin := waitAdminAddress(t, &output, "admin", result)
	readyResponse := getEventually(t, "http://"+admin+"/readyz")
	readyResponse.Body.Close()
	response, err := http.Post("http://"+hook+"/v1/alertmanager", "application/json", strings.NewReader(`{"alerts":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("hook status = %d", response.StatusCode)
	}
	refused, err := http.Post("http://"+hook+"/v1/alertmanager", "application/json", strings.NewReader(`{`))
	if err != nil {
		t.Fatal(err)
	}
	refused.Body.Close()
	if refused.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid hook status = %d", refused.StatusCode)
	}
	positive := func(got float64) bool { return got > 0 }
	body := waitSeries(t, admin, []seriesCheck{
		// ingress (OBS-9, OBS-10, OBS-11)
		{`aegis_ingress_requests_total{code="200",source="alertmanager"}`, equal(1), "1"},
		{`aegis_ingress_requests_total{code="400",source="alertmanager"}`, equal(1), "1"},
		{`aegis_ingress_request_duration_seconds_count{code="200",source="alertmanager"}`, equal(1), "1"},
		{`aegis_ingress_rejections_total{reason="invalid",source="alertmanager"}`, equal(1), "1"},
		{`aegis_messages_published_total{family="aegis.in.alertmanager.notification",kind="ingress"}`, equal(1), "1"},
		// host stage and process (OBS-9, OBS-10, OBS-12)
		{`aegis_messages_consumed_total{consumer="stage-ingest",kind="host",outcome="ack"}`, equal(1), "1"},
		{`aegis_queue_wait_seconds_count{consumer="stage-ingest",kind="host"}`, equal(1), "1"},
		{`aegis_hook_age_seconds_count{kind="host",unit="ingest"}`, equal(1), "1"},
		{`aegis_transitions_total{entry="start",outcome="committed",type="writer"}`, equal(1), "1"},
		{`aegis_transitions_total{entry="result",outcome="committed",type="writer"}`, equal(1), "1"},
		{`aegis_transition_duration_seconds_count{entry="result",outcome="committed",type="writer"}`, equal(1), "1"},
		{`aegis_commands_sent_total{kind="host",op="create_issue",target="youtrack"}`, equal(1), "1"},
		{`aegis_messages_consumed_total{consumer="proc-writer",kind="host",outcome="ack"}`, equal(2), "2"},
		{`aegis_queue_wait_seconds_count{consumer="proc-writer",kind="host"}`, equal(2), "2"},
		{`aegis_hook_age_seconds_count{kind="host",unit="writer"}`, equal(2), "2 (start and the effector result)"},
		{`aegis_in_flight{kind="host",unit="writer"}`, equal(0), "0"},
		{`aegis_in_flight_limit{kind="host",unit="writer"}`, equal(32), "32"},
		{`aegis_module_halted{type="writer"}`, equal(0), "0"},
		// effector (OBS-9 to OBS-12)
		{`aegis_messages_consumed_total{consumer="eff-youtrack-create_issue",kind="effector",outcome="ack"}`, equal(1), "1"},
		{`aegis_queue_wait_seconds_count{consumer="eff-youtrack-create_issue",kind="effector"}`, equal(1), "1"},
		{`aegis_hook_age_seconds_count{kind="effector",unit="youtrack.create_issue"}`, equal(1), "1"},
		{`aegis_commands_executed_total{op="create_issue",target="youtrack"}`, equal(1), "1"},
		{`aegis_effector_op_duration_seconds_count{op="create_issue",outcome="ok",target="youtrack"}`, equal(1), "1"},
		{`aegis_results_total{kind="effector",op="create_issue",status="ok",target="youtrack"}`, equal(1), "1"},
		{`aegis_upstream_request_duration_seconds_count{op="create_issue",status_class="2xx",target="youtrack"}`, atLeast(1), ">=1"},
		{`aegis_in_flight{kind="effector",unit="youtrack.create_issue"}`, equal(0), "0"},
		{`aegis_in_flight_limit{kind="effector",unit="youtrack.create_issue"}`, positive, ">0"},
		{`aegis_limiter_tokens_granted_total{key="youtrack.write"}`, atLeast(1), ">=1"},
		{`aegis_limiter_bucket_fill_ratio{key="youtrack.write"}`, func(v float64) bool { return v >= 0 && v <= 1 }, "0..1"},
		// cached NATS information (OBS-8, OBS-12)
		{`aegis_consumer_pending{consumer="stage-ingest",kind="host"}`, equal(0), "0"},
		{`aegis_consumer_ack_pending{consumer="stage-ingest",kind="host"}`, equal(0), "0"},
		{`aegis_store_bytes{store="stream"}`, func(v float64) bool { return v >= 0 }, ">=0 (the cache is refreshed every 15 s)"},
		{`aegis_store_max_bytes{store="stream"}`, positive, ">0"},
		{`aegis_store_max_bytes{store="aegis_proc"}`, positive, ">0"},
		{`aegis_store_max_bytes{store="aegis_rate"}`, positive, ">0"},
		// D-24: the final event of each path end with the carried source, and
		// the waiting slots scanned from aegis_proc
		{`aegis_hook_final_seconds_count{source="alertmanager",unit="writer"}`, equal(1), "1 (the writer finished on the effector result)"},
		{`aegis_hook_final_seconds_count{source="alertmanager",unit="youtrack.create_issue"}`, equal(1), "1 (the effector published its one final result)"},
		{`aegis_waiting_slots{type="writer"}`, equal(0), "0"},
		{`aegis_metric_series_refused_total`, equal(0), "0"},
	})
	for _, forbidden := range []string{"SRE-1", ytToken, `consumer="other"`} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("metrics expose %q:\n%s", forbidden, body)
		}
	}
	if created.Load() != 1 {
		t.Fatalf("YouTrack create calls = %d", created.Load())
	}
	stream, err := checkConn.JetStream().Stream(context.Background(), "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	for _, subject := range []string{"aegis.in.alertmanager.notification", "aegis.cmd.youtrack.create_issue", "aegis.res.writer"} {
		message, err := stream.GetLastMsgForSubject(context.Background(), subject)
		if err != nil {
			t.Fatalf("%s: %v", subject, err)
		}
		if message.Header.Get(natsx.HookSourceHeader) != "alertmanager" || message.Header.Get(natsx.HookAtHeader) == "" {
			t.Fatalf("%s does not carry the hook headers (D-24): %v", subject, message.Header)
		}
	}
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func writeProcess(t *testing.T, dir, name, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "processes", name+".yaml"), []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestOBS_LiveHostTransitionErrorsHaltAndLoadRejections(t *testing.T) {
	server := testnats.Start(t)
	dir := writeRoleProcess(t)
	writeProcess(t, dir, "broken", `kind: process
name: broken
initial: ready
start:
  - subject: aegis.test.broken
    key: 'event.data.key'
targets: []
states:
  ready: {}
  done:
    terminal: true
transitions:
  start: '{"state": event.data.missing_member}'
`)
	writeProcess(t, dir, "blocked", `kind: process
name: blocked
initial: ready
start:
  - subject: aegis.test.blocked
    key: 'event.data.key'
targets: [grafana.render_panel]
states:
  ready: {}
  done:
    terminal: true
transitions:
  start: '{"state":"done","data":{},"result":{"outcome":"ok"}}'
`)
	cfg := roleTestConfig(t, server.URL(), dir)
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
	hookAt := strconv.FormatInt(time.Now().Add(-time.Second).UnixMilli(), 10)
	if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{
		Subject: "aegis.test.writer", MsgID: "writer-metrics", Data: []byte(`{"key":"one"}`), Headers: map[string]string{natsx.HookAtHeader: hookAt},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{
		Subject: "aegis.test.broken", MsgID: "broken-metrics", Data: []byte(`{"key":"one"}`),
	}); err != nil {
		t.Fatal(err)
	}
	waitSeries(t, admin, []seriesCheck{
		{`aegis_transitions_total{entry="start",outcome="committed",type="writer"}`, equal(1), "1"},
		{`aegis_hook_age_seconds_count{kind="host",unit="writer"}`, equal(1), "1"},
		{`aegis_transitions_total{entry="start",outcome="failed",type="broken"}`, equal(1), "1"},
		{`aegis_transition_errors_total{class="cel_error",type="broken"}`, equal(1), "1"},
		{`aegis_target_check_rejections_total{phase="load",target="grafana",type="blocked"}`, atLeast(1), ">=1"},
		{`aegis_module_halted{type="writer"}`, equal(0), "0"},
		{`aegis_consumer_pending{consumer="stage-ingest",kind="host"}`, equal(0), "0"},
		{`aegis_store_bytes{store="aegis_proc"}`, func(v float64) bool { return v >= 0 }, ">=0"},
		{`aegis_store_max_bytes{store="aegis_catalog"}`, func(v float64) bool { return v > 0 }, ">0"},
		{`aegis_in_flight_limit{kind="host",unit="store.get"}`, func(v float64) bool { return v > 0 }, ">0 (core target concurrency)"},
		{`aegis_in_flight{kind="host",unit="store.get"}`, equal(0), "0"},
	})
	catalog, err := checkConn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	halt, _ := json.Marshal(effectrt.HaltRecord{Failures: 3, Halted: true, Since: time.Now().UTC().Format(time.RFC3339), LastOp: "grp:x:y"})
	if _, err := catalog.Create(context.Background(), "halt.writer", halt); err != nil {
		t.Fatal(err)
	}
	waitSeries(t, admin, []seriesCheck{{`aegis_module_halted{type="writer"}`, equal(1), "1"}})
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

// commandEngineSettings is the shipped command settings with an allowlist
// that admits ivanov for every verb and a configured own login.
func commandEngineSettings(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile("../../procedures/settings/commands.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	document["self"].(map[string]any)["youtrack_login"] = "aegis-bot"
	for _, rawVerb := range document["verbs"].(map[string]any) {
		rawVerb.(map[string]any)["allow"] = []any{"ivanov"}
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func TestOBS10_OperatorCommandsFromTheCommandModule(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	dir := t.TempDir()
	for _, part := range []string{"processes", "settings"} {
		if err := os.MkdirAll(filepath.Join(dir, part), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	process, err := os.ReadFile("../../procedures/processes/command.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "processes", "command.yaml"), process, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "settings", "commands.yaml"), commandEngineSettings(t), 0o600); err != nil {
		t.Fatal(err)
	}
	available := ResolverFunc(func(context.Context, string) (effectrt.TargetResolution, error) {
		return effectrt.TargetResolution{Status: "available"}, nil
	})
	loaded, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{Resolver: available})
	if err != nil {
		t.Fatal(err)
	}
	definition := loaded.Definitions["command"]
	if definition == nil {
		t.Fatalf("command definition disabled: %v", loaded.Disabled)
	}
	registry, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "host", Version: buildVersion}}})
	if err != nil {
		t.Fatal(err)
	}
	mapper, err := host.NewSubjectMapper(host.NormalMode)
	if err != nil {
		t.Fatal(err)
	}
	allowHostLabels(registry, loaded, mapper)
	proc, err := conn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	timers, err := conn.Store(store.KindTimers)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	engine, err := effectrt.New(definition, effectrt.Dependencies{
		Proc: proc, Data: conn.Data(), Catalog: catalog,
		Publisher: effectrt.PublisherFunc(func(context.Context, effectrt.Publication) error { return nil }),
		Scheduler: timerScheduler{timers: timers, mapper: mapper}, Resolver: available, Modules: loaded.Definitions,
		Clock: func() time.Time { return now }, Logger: slog.New(slog.DiscardHandler),
		Metrics: hostRuntimeMetrics{Role: registry.Role("host")},
	})
	if err != nil {
		t.Fatal(err)
	}
	comment := func(id, author, text string, created time.Time) {
		t.Helper()
		data, _ := json.Marshal(map[string]any{
			"v": 1, "kind": "hook", "source": "youtrack", "type": "comment",
			"dedup_key": "ytc:" + id, "received_at": now.Format(time.RFC3339Nano),
			"ingress": "test-ingress", "principal": "youtrack-workflow",
			"body": map[string]any{"issue": "SRE-12", "comment_id": id, "author_login": author, "text": text, "created_ms": created.UnixMilli()},
		})
		if err := engine.Handle(context.Background(), effectrt.Delivery{Type: "command", Subject: "aegis.in.youtrack.comment", Data: data, MsgID: "in:ytc:" + id, StreamTime: now}); err != nil {
			t.Fatalf("comment %s: %v", id, err)
		}
	}
	comment("1", "ivanov", "/aegis check all", now)
	comment("2", "ivanov", "/aegis reopen", now)
	comment("3", "ivanov", "/aegis foo", now)
	comment("4", "ivanov", "/aegis snooze 30d", now)
	comment("5", "petrov", "/aegis close", now)
	comment("6", "ivanov", "please /aegis refresh", now)
	comment("7", "aegis-bot", "/aegis status", now)
	comment("8", "ivanov", "/aegis close", now.Add(-48*time.Hour))
	handler, err := metrics.NewAdminHandler(metrics.AdminOptions{Registry: registry, Ready: func() bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := recorder.Body.String()
	for series, want := range map[string]float64{
		`aegis_operator_commands_total{outcome="accepted",verb="check"}`:                1,
		`aegis_operator_commands_total{outcome="rejected_unknown_verb",verb="unknown"}`: 2,
		`aegis_operator_commands_total{outcome="rejected_bad_argument",verb="snooze"}`:  1,
		`aegis_operator_commands_total{outcome="denied",verb="close"}`:                  1,
		`aegis_operator_commands_total{outcome="declined",verb="unknown"}`:              1,
		`aegis_operator_commands_total{outcome="declined",verb="status"}`:               1,
		`aegis_operator_commands_total{outcome="declined",verb="close"}`:                1,
		`aegis_transitions_total{entry="start",outcome="declined",type="command"}`:      3,
		`aegis_transitions_total{entry="start",outcome="committed",type="command"}`:     5,
	} {
		if got, ok := seriesValue(body, series); !ok || got != want {
			t.Errorf("%s = %v (present %v), want %v", series, got, ok, want)
		}
	}
	for _, word := range []string{`verb="reopen"`, `verb="foo"`, "petrov", "ivanov", "SRE-12"} {
		if strings.Contains(body, word) {
			t.Errorf("metrics expose %s", word)
		}
	}
	if t.Failed() {
		t.Log(body)
	}
}

func TestOBS10_OperatorCommandOutcomeMapping(t *testing.T) {
	event := func(text string) map[string]any { return map[string]any{"body": map[string]any{"text": text}} }
	for name, tc := range map[string]struct {
		outcome effectrt.DomainOutcome
		verb    string
		result  string
		ok      bool
	}{
		"accepted":       {effectrt.DomainOutcome{Outcome: "command accepted", Data: map[string]any{"verb": "snooze"}}, "snooze", "accepted", true},
		"denied":         {effectrt.DomainOutcome{Outcome: "command denied", Note: "allowlist", Data: map[string]any{"verb": "close"}}, "close", "denied", true},
		"unknown verb":   {effectrt.DomainOutcome{Outcome: "command rejected", Note: "unknown_verb", Data: map[string]any{"verb": "reopen"}}, "unknown", "rejected_unknown_verb", true},
		"bad argument":   {effectrt.DomainOutcome{Outcome: "command rejected", Note: "bad_argument", Data: map[string]any{"verb": "snooze"}}, "snooze", "rejected_bad_argument", true},
		"missing verb":   {effectrt.DomainOutcome{Outcome: "command accepted"}, "unknown", "accepted", true},
		"declined stale": {effectrt.DomainOutcome{Decline: "stale", Event: event("/aegis refresh")}, "refresh", "declined", true},
		"declined self":  {effectrt.DomainOutcome{Decline: "self", Event: event("plain text")}, "unknown", "declined", true},
		"not a command":  {effectrt.DomainOutcome{Decline: "not_command", Event: event("/aegis close")}, "unknown", "declined", true},
		"no event body":  {effectrt.DomainOutcome{Decline: "stale"}, "unknown", "declined", true},
		"other outcome":  {effectrt.DomainOutcome{Outcome: "command read failed", Data: map[string]any{"verb": "status"}}, "", "", false},
	} {
		verb, result, ok := operatorCommandOutcome(tc.outcome)
		if verb != tc.verb || result != tc.result || ok != tc.ok {
			t.Errorf("%s: got %q %q %v, want %q %q %v", name, verb, result, ok, tc.verb, tc.result, tc.ok)
		}
	}
	registry, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "host", Version: buildVersion}}})
	if err != nil {
		t.Fatal(err)
	}
	adapter := hostRuntimeMetrics{Role: registry.Role("host")}
	adapter.DomainOutcome("ticket", effectrt.DomainOutcome{Outcome: "command accepted", Data: map[string]any{"verb": "close"}})
	adapter.DomainOutcome("command", effectrt.DomainOutcome{Outcome: "ticket created"})
	families, err := registry.Gatherer().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == metrics.OperatorCommands && len(family.GetMetric()) != 0 {
			t.Fatalf("outcomes of other modules were counted: %v", family.GetMetric())
		}
	}
	hostRuntimeMetrics{}.DomainOutcome("command", effectrt.DomainOutcome{Outcome: "command accepted"})
}

func TestOBS9_FinalResultObservation(t *testing.T) {
	registry, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "effector", Version: buildVersion}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.AllowOperation("youtrack", "comment"); err != nil {
		t.Fatal(err)
	}
	role := registry.Role("effector")
	start := time.Now().Add(-2 * time.Second)
	ctx := metrics.WithOperation(context.Background(), "youtrack", "comment", start)
	observeFinalResult(ctx, role, "aegis.res.link", []byte(`{"kind":"result","target":"youtrack","op":"comment","status":"failed","error":{"class":"transient","code":"http_5xx"}}`))
	observeFinalResult(ctx, role, "aegis.shadow.res.link", []byte(`{"kind":"result","target":"youtrack","op":"comment","status":"ok"}`))
	observeFinalResult(context.Background(), role, "aegis.res.link", []byte(`{"kind":"result","target":"youtrack","op":"comment","status":"ok"}`))
	observeFinalResult(ctx, role, "aegis.wait.link", []byte(`{"kind":"waiting","target":"youtrack","op":"comment"}`))
	observeFinalResult(ctx, role, "aegis.res.link", []byte(`not json`))
	observeFinalResult(ctx, role, "other.res.link", []byte(`{"target":"youtrack","op":"comment","status":"ok"}`))
	observeFinalResult(ctx, nil, "aegis.res.link", []byte(`{"target":"youtrack","op":"comment","status":"ok"}`))
	handler, err := metrics.NewAdminHandler(metrics.AdminOptions{Registry: registry, Ready: func() bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := recorder.Body.String()
	for series, want := range map[string]float64{
		`aegis_commands_executed_total{op="comment",target="youtrack"}`:                                 3,
		`aegis_effector_op_duration_seconds_count{op="comment",outcome="failed",target="youtrack"}`:     1,
		`aegis_effector_op_duration_seconds_count{op="comment",outcome="ok",target="youtrack"}`:         1,
		`aegis_effector_errors_total{class="transient",code="http_5xx",op="comment",target="youtrack"}`: 1,
	} {
		if got, ok := seriesValue(body, series); !ok || got != want {
			t.Errorf("%s = %v (present %v), want %v\n%s", series, got, ok, want, body)
		}
	}
}

func TestOBS9_HookAtContextAndEffectorPublisher(t *testing.T) {
	if hookAtFromContext(context.Background()) != "" {
		t.Fatal("an unmarked context carries no hook time")
	}
	if ctx := contextWithHookAt(context.Background(), ""); hookAtFromContext(ctx) != "" {
		t.Fatal("an empty hook time must not mark the context")
	}
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	publisher := busEffectorPublisher{publisher: conn.BusV2()}
	ctx := contextWithHookAt(context.Background(), "1800000000000")
	if _, err := publisher.Publish(ctx, "aegis.res.hookat", "res:hookat-1", []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	js := conn.JetStream()
	stream, err := js.Stream(context.Background(), "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	message, err := stream.GetLastMsgForSubject(context.Background(), "aegis.res.hookat")
	if err != nil {
		t.Fatal(err)
	}
	if got := message.Header.Get(natsx.HookAtHeader); got != "1800000000000" {
		t.Fatalf("published hook header = %q", got)
	}
	if _, err := publisher.Publish(context.Background(), "aegis.res.hookat", "res:hookat-2", []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	message, err = stream.GetLastMsgForSubject(context.Background(), "aegis.res.hookat")
	if err != nil {
		t.Fatal(err)
	}
	if got := message.Header.Get(natsx.HookAtHeader); got != "" {
		t.Fatalf("a publication outside a hook path carried %q", got)
	}
}

func TestOBS13_EffectorAndHostLabelAllowances(t *testing.T) {
	registry, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "effector", Version: buildVersion}}})
	if err != nil {
		t.Fatal(err)
	}
	manifest := effector.Manifest{Target: "grafana", Ops: map[string]effector.OperationManifest{"render_panel": {Class: effector.Read}}}
	allowEffectorLabels(registry, manifest)
	allowEffectorLabels(nil, manifest)
	allowHostLabels(nil, nil, host.SubjectMapper{})
	role := registry.Role("effector")
	role.Consumed("eff-grafana-render_panel", "ack")
	role.InFlight("grafana.render_panel", 1)
	handler, err := metrics.NewAdminHandler(metrics.AdminOptions{Registry: registry, Ready: func() bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := recorder.Body.String()
	for _, series := range []string{
		`aegis_messages_consumed_total{consumer="eff-grafana-render_panel",kind="effector",outcome="ack"}`,
		`aegis_in_flight{kind="effector",unit="grafana.render_panel"}`,
	} {
		if _, ok := seriesValue(body, series); !ok {
			t.Errorf("series %s missing:\n%s", series, body)
		}
	}
	if observer := upstreamObserver(nil); observer != nil {
		t.Fatal("a nil emitter needs no upstream observer")
	}
	upstreamObserver(role)(context.Background(), 200, nil, time.Second)
	if limiterMetrics(nil) == nil || limiterMetrics(registry) == nil {
		t.Fatal("limiter metrics must always exist")
	}
}

func TestOBS12_InfoProviderMergesRoles(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	provider := &infoProvider{}
	provider.add(infoSource{kind: "host", conn: conn, stream: "AEGIS", consumers: func() []string { return []string{"stage-ingest", "proc-absent"} }})
	provider.add(infoSource{kind: "effector", conn: conn, stream: "AEGIS"})
	provider.add(infoSource{kind: "ingress"})
	snapshot, err := provider.snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Consumers) != 1 || snapshot.Consumers[0].Consumer != "stage-ingest" || snapshot.Consumers[0].Kind != "host" {
		t.Fatalf("consumers = %+v", snapshot.Consumers)
	}
	seen := map[string]int{}
	for _, size := range snapshot.Stores {
		seen[size.Store]++
	}
	if seen["stream"] != 1 || seen["aegis_proc"] != 1 {
		t.Fatalf("stores reported by two roles must appear once: %+v", snapshot.Stores)
	}
	broken := &infoProvider{}
	broken.add(infoSource{kind: "host", conn: conn, stream: "NO_STREAM"})
	if _, err := broken.snapshot(context.Background()); err == nil {
		t.Fatal("a failing source must fail the refresh so the last good snapshot is kept")
	}
}
