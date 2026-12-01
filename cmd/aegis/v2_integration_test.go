package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/migrate"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type quietBridgeBackend struct{}

func (quietBridgeBackend) LoadCommand(context.Context, string, uint64) (scheduler.LoadedCommand, error) {
	return scheduler.LoadedCommand{}, errors.New("no advisory in test")
}
func (quietBridgeBackend) AckWait(context.Context, string, string) (time.Duration, error) {
	return time.Millisecond, nil
}

type quietAdvisorySource struct{}

func (quietAdvisorySource) Subscribe(ctx context.Context, _ string, _ func(context.Context, []byte) error) error {
	<-ctx.Done()
	return nil
}

func injectV2Integration(t *testing.T, url string) {
	t.Helper()
	nc, err := nats.Connect(url, nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	manager, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	originalManager, originalBridge := v2ConsumerManagerFactory, v2BridgeFactory
	t.Cleanup(func() { v2ConsumerManagerFactory, v2BridgeFactory = originalManager, originalBridge })
	v2ConsumerManagerFactory = func(context.Context, any) (effectrt.ConsumerManager, error) { return manager, nil }
	v2BridgeFactory = func(context.Context, any) (scheduler.BridgeBackend, scheduler.AdvisorySource, error) {
		return quietBridgeBackend{}, quietAdvisorySource{}, nil
	}
}

func roleTestConfig(t *testing.T, url string, proceduresDir string) config.V2Config {
	return config.V2Config{
		NATS:        config.NATSConfig{URL: url, User: testnats.User, Password: testnats.Password, Stream: "AEGIS", Replicas: 1, DuplicateWindow: 10 * time.Minute},
		Telemetry:   config.TelemetryConfig{Exporter: "none", Protocol: "grpc", SampleRatio: 1, ServiceName: "aegis"},
		AdminListen: "127.0.0.1:0",
		Registry:    &config.RegistryConfig{Heartbeat: 2 * time.Second, TTL: 6 * time.Second},
		Ingress: &config.IngressConfig{
			HTTPListen: "127.0.0.1:0", DedupWindow: 10 * time.Minute, Drain: 10 * time.Millisecond,
			SubjectPrefix: "aegis.", Sources: map[string]config.SourceConfig{"alertmanager": {AuthKind: "none", MaxBody: 1 << 20}},
		},
		Host: &config.HostConfig{
			KVBucket: "aegis", RecordsBucket: "aegis_records", ProceduresDir: proceduresDir,
			Enable: []string{"*"}, Drain: 100 * time.Millisecond, Mode: "normal", RegistryLoadGrace: 100 * time.Millisecond,
			ShadowBuckets: map[string]string{}, MaxBytes: config.DefaultMaxBytes(),
		},
		Effector: &config.EffectorConfig{Target: "dryrun", Operations: map[string]config.OperationConfig{}},
	}
}

func writeRoleProcess(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	yaml := `kind: process
name: writer
initial: ready
start:
  - subject: aegis.test.writer
    key: 'event.data.key'
targets: []
states:
  ready: {}
  done:
    terminal: true
transitions:
  start: '{"state":"done","data":{},"result":{"outcome":"ok"}}'
`
	if err := os.WriteFile(filepath.Join(dir, "processes", "writer.yaml"), []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func waitAdminAddress(t *testing.T, output *lockedBuf, role string, results ...chan error) string {
	t.Helper()
	return waitRoleAddress(t, output, role, adminAddressWait(t), results...)
}

func waitRoleAddress(t *testing.T, output *lockedBuf, role string, timeout time.Duration, results ...chan error) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, line := range logcheck.Find(output.String(), "listening") {
			if line.String("role") == role {
				return line.String("address")
			}
		}
		if len(results) > 0 {
			select {
			case err := <-results[0]:
				t.Fatalf("role process ended before listening: %v; output=%s", err, output.String())
			default:
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no listening address for %s: %s", role, output.String())
	return ""
}

// adminAddressWait bounds the wait for a role's "listening" record: 10 s, or
// 60 s under the race detector, where a loaded machine needs longer to start a
// role (F-878); never past the test deadline.
func adminAddressWait(t *testing.T) time.Duration {
	wait := 10 * time.Second
	if raceEnabled {
		wait = 60 * time.Second
	}
	if deadline, ok := t.Deadline(); ok {
		if left := time.Until(deadline) - 5*time.Second; left < wait {
			wait = left
		}
	}
	return wait
}

func getEventually(t *testing.T, url string) *http.Response {
	t.Helper()
	client := &http.Client{Timeout: 200 * time.Millisecond}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		response, err := client.Get(url)
		if err == nil {
			if response.StatusCode == http.StatusOK {
				return response
			}
			response.Body.Close()
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("GET %s did not succeed", url)
	return nil
}

func TestV2LiveHostRole(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), writeRoleProcess(t))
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
	response := getEventually(t, "http://"+admin+"/readyz")
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("readyz = %d", response.StatusCode)
	}
	if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.test.writer", MsgID: "writer-1", Data: []byte(`{"key":"all"}`)}); err != nil {
		t.Fatal(err)
	}
	proc, err := checkConn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	pid := effectrt.ProcessID("writer", "all")
	waitCondition(t, 5*time.Second, func() bool {
		_, err := proc.Get(context.Background(), "proc.writer."+pid)
		return err == nil
	}, "host process did not commit through live composition")
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestV2LiveIngressRole(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.RoleIngress}, logger) }()
	hook := waitAdminAddress(t, &output, "ingress", result)
	admin := waitAdminAddress(t, &output, "admin", result)
	request, _ := http.NewRequest(http.MethodPost, "http://"+hook+"/v1/alertmanager", bytes.NewReader([]byte(`{"alerts":[]}`)))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("hook status = %d", response.StatusCode)
	}
	metricsResponse := getEventually(t, "http://"+admin+"/metrics")
	body, _ := io.ReadAll(metricsResponse.Body)
	metricsResponse.Body.Close()
	if !strings.Contains(string(body), `aegis_build_info{kind="ingress"`) {
		t.Fatalf("metrics missing ingress build identity: %s", body)
	}
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestV2ProvisionAndInventory(t *testing.T) {
	server := testnats.Start(t)
	injectV2Integration(t, server.URL())
	cfg := roleTestConfig(t, server.URL(), writeRoleProcess(t))
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	if err := runV2Provision(context.Background(), cfg, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	manager, err := v2ConsumerManagerFactory(context.Background(), checkConn)
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := manager.Consumer(context.Background(), "AEGIS", "proc-writer")
	if err != nil {
		t.Fatal(err)
	}
	info, err := consumer.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.Durable != "proc-writer" || info.Config.MaxAckPending != 32 || len(info.Config.FilterSubjects) != 5 {
		t.Fatalf("provisioned consumer = %+v", info.Config)
	}
	if _, err := checkConn.Data().Create(context.Background(), "ticket.DEMO-9", []byte(`{"link":"link.missing"}`)); err != nil {
		t.Fatal(err)
	}
	before, err := checkConn.Data().Get(context.Background(), "ticket.DEMO-9")
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := runV2Inventory(context.Background(), cfg, &output, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	var report migrate.InventoryReport
	if err := json.Unmarshal(output.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if len(report.IndexWithoutLink) != 1 || report.IndexWithoutLink[0] != "DEMO-9" {
		t.Fatalf("inventory report = %+v", report)
	}
	after, err := checkConn.Data().Get(context.Background(), "ticket.DEMO-9")
	if err != nil {
		t.Fatal(err)
	}
	if after.Revision != before.Revision || !bytes.Equal(after.Value, before.Value) {
		t.Fatalf("inventory changed NATS value: before=%+v after=%+v", before, after)
	}
}

func TestV2LiveDryrunRole(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	results := make(chan []byte, 1)
	if err := checkConn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "dryrun-result-test", Subject: "aegis.shadow.res.ticket"}, func(_ context.Context, message bus.Message) error {
		results <- message.Data()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.EffectorRole("dryrun")}, logger) }()
	waitAdminAddress(t, &output, "admin", result)
	now := time.Now().UTC()
	command := effector.Command{
		V: 1, Kind: "command", CmdID: "dryrun-command", EffectKey: "effect-dryrun", Corr: "pid.create.1",
		Target: "youtrack", Op: "create_issue", Caller: effector.Caller{Type: "ticket", PID: "pid", Slot: "create", Gen: 1},
		ReplyTo: "aegis.res.ticket", Args: map[string]any{"project": "OPS"},
		IssuedAt: now, NotAfter: now.Add(time.Hour), Retry: effector.Retry{MaxAttempts: 1, Backoff: time.Millisecond, BackoffMax: time.Millisecond},
	}
	encoded, err := effector.EncodeCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	encoded = bytes.Replace(encoded, []byte("aegis.res.ticket"), []byte("aegis.shadow.res.ticket"), 1)
	if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.shadow.cmd.youtrack.create_issue", MsgID: "cmd:dryrun-command", Data: encoded}); err != nil {
		t.Fatal(err)
	}
	select {
	case data := <-results:
		var answer effector.Result
		if err := json.Unmarshal(data, &answer); err != nil {
			t.Fatal(err)
		}
		if answer.Status != effector.StatusOK || answer.Output["issue"] != "SHADOW-1" {
			t.Fatalf("dryrun result = %+v", answer)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no dryrun result")
	}
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestV2LiveYouTrackEffector(t *testing.T) {
	var created atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ytToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case r.URL.Path == "/api/admin/projects/OPS/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Aegis ID"}}]`)
		case r.URL.Path == "/api/admin/projects/OPS":
			_, _ = io.WriteString(w, `{"id":"project-1"}`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodGet:
			_, _ = io.WriteString(w, `[]`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodPost:
			created.Add(1)
			_, _ = io.WriteString(w, `{"id":"1","idReadable":"OPS-1"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	results := make(chan []byte, 1)
	if err := checkConn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "effector-live-results", Subject: "aegis.res.ticket"}, func(_ context.Context, message bus.Message) error {
		results <- message.Data()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.EffectorRole("youtrack")}, logger) }()
	waitAdminAddress(t, &output, "admin", result)
	now := time.Now().UTC()
	command := effector.Command{
		V: 1, Kind: "command", CmdID: "live-create", EffectKey: "effect-live", Corr: "pid.create.1",
		Target: "youtrack", Op: "create_issue", Caller: effector.Caller{Type: "ticket", PID: "pid", Slot: "create", Gen: 1},
		ReplyTo: "aegis.res.ticket", Args: map[string]any{
			"project": "OPS", "summary": "test", "description": "test", "marker": "aegis2i0000000000000000000000000000000000000000000000000000000000000001e42",
		},
		IssuedAt: now, NotAfter: now.Add(time.Hour), Retry: effector.Retry{MaxAttempts: 2, Backoff: time.Millisecond, BackoffMax: time.Millisecond},
	}
	encoded, err := effector.EncodeCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.cmd.youtrack.create_issue", MsgID: "cmd:live-create", Data: encoded}); err != nil {
		t.Fatal(err)
	}
	select {
	case data := <-results:
		var answer effector.Result
		if err := json.Unmarshal(data, &answer); err != nil {
			t.Fatal(err)
		}
		if answer.Status != effector.StatusOK || answer.Output["issue"] != "OPS-1" {
			t.Fatalf("create result = %+v", answer)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("no create result: %s", output.String())
	}
	if created.Load() != 1 {
		t.Fatalf("YouTrack create calls = %d, want one", created.Load())
	}
	registryStore, err := checkConn.Store(store.KindRegistry)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := store.List(context.Background(), registryStore, "eff.youtrack.")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || !strings.HasPrefix(entries[0].Key, "eff.youtrack.") {
		t.Fatalf("effector registry entries = %+v", entries)
	}
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func lastCmdStreamMessage(t *testing.T, server *testnats.Server) string {
	t.Helper()
	var info testnats.StreamInfo
	if err := server.JS("STREAM.INFO.AEGIS", nil, &info); err != nil {
		t.Fatal(err)
	}
	var response struct {
		Message struct {
			Subject string `json:"subject"`
			Data    string `json:"data"`
		} `json:"message"`
	}
	if err := server.JS("STREAM.MSG.GET.AEGIS", map[string]any{"seq": info.State.LastSeq}, &response); err != nil {
		t.Fatal(err)
	}
	data, err := base64.StdEncoding.DecodeString(response.Message.Data)
	if err != nil {
		t.Fatal(err)
	}
	return response.Message.Subject + ":" + string(data)
}

func dumpCmdStore(storage store.Store, prefix string) string {
	entries, err := store.List(context.Background(), storage, prefix)
	if err != nil {
		return err.Error()
	}
	var out strings.Builder
	for _, entry := range entries {
		fmt.Fprintf(&out, "%s=%s;", entry.Key, entry.Value)
	}
	return out.String()
}

func TestV2LiveCombinedRoles(t *testing.T) {
	var created atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ytToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case r.URL.Path == "/api/admin/projects/OPS/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Aegis ID"}}]`)
		case r.URL.Path == "/api/admin/projects/OPS":
			_, _ = io.WriteString(w, `{"id":"project-1"}`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodGet:
			_, _ = io.WriteString(w, `[]`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodPost:
			created.Add(1)
			_, _ = io.WriteString(w, `{"id":"1","idReadable":"OPS-1"}`)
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
  start: '{"state":"creating","data":{},"calls":[{"slot":"create","target":"youtrack.create_issue","args":{"project":"OPS","summary":"combined","description":"combined","marker":"__MARKER__"},"timeout":duration("1m")}]}'
  result: 'slot == "create" && result.status == "ok" ? {"state":"done","data":{},"result":{"outcome":"accepted"}} : {"state":"done","data":{},"result":{"outcome":"failed"}}'
`
	definition = strings.Replace(definition, "__MARKER__", "aegis2i"+strings.Repeat("0", 64)+"e42", 1)
	if err := os.WriteFile(filepath.Join(dir, "processes", "writer.yaml"), []byte(definition), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := roleTestConfig(t, server.URL(), dir)
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	results := make(chan bus.Message, 1)
	proc, err := checkConn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkConn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "combined-results", Subject: "aegis.res.writer"}, func(_ context.Context, message bus.Message) error {
		results <- message
		return nil
	}); err != nil {
		t.Fatal(err)
	}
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
	if readyResponse.StatusCode != http.StatusOK {
		t.Fatalf("combined readyz status = %d", readyResponse.StatusCode)
	}
	const traceID = "abcdef0123456789abcdef0123456789"
	request, err := http.NewRequest(http.MethodPost, "http://"+hook+"/v1/alertmanager", strings.NewReader(`{"alerts":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("traceparent", "00-"+traceID+"-0123456789abcdef-01")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("combined hook status = %d", response.StatusCode)
	}
	select {
	case message := <-results:
		var answer effector.Result
		if err := json.Unmarshal(message.Data(), &answer); err != nil {
			t.Fatal(err)
		}
		if answer.Status != effector.StatusOK || answer.Output["issue"] != "OPS-1" {
			t.Fatalf("combined result = %+v", answer)
		}
		if got := bus.TraceFromMessage(message).TraceID(); got != traceID {
			t.Fatalf("combined result trace = %s, want %s", got, traceID)
		}
	case <-time.After(10 * time.Second):
		consumer, consumerErr := checkConn.JetStream().Consumer(context.Background(), "AEGIS", "eff-youtrack-create_issue")
		if consumerErr != nil {
			t.Fatal(consumerErr)
		}
		info, infoErr := consumer.Info(context.Background())
		if infoErr != nil {
			t.Fatal(infoErr)
		}
		last := lastCmdStreamMessage(t, server)
		t.Fatalf("combined hook did not complete: %s; writer=%s; consumer=%+v pending=%d ack=%d; last=%s", output.String(), dumpCmdStore(proc, "proc.writer."), info.Config, info.NumPending, info.NumAckPending, last)
	}
	if created.Load() != 1 {
		t.Fatalf("combined YouTrack calls = %d, want one", created.Load())
	}
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}
