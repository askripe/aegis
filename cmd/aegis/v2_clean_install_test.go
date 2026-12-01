package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/testnats"
)

func startCleanInstallRole(t *testing.T, cfg config.V2Config, role config.Role) (string, func()) {
	t.Helper()
	ctx, cancel := context.WithCancelCause(context.Background())
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	result := make(chan error, 1)
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel(core.Stop{Signal: "SIGTERM"})
			select {
			case err := <-result:
				if err != nil {
					t.Errorf("stop %s: %v; output=%s", role, err, output.String())
				}
			case <-time.After(30 * time.Second):
				t.Errorf("%s did not stop; output=%s", role, output.String())
			}
		})
	}
	t.Cleanup(stop)
	if role == config.RoleHost {
		t.Cleanup(func() {
			if t.Failed() {
				for _, record := range logcheck.Find(output.String(), "process settings rejected") {
					t.Logf("host rejected %s: %s", record.String("type"), record.String("error"))
				}
			}
		})
	}
	done := make(chan error, 1)
	go func() {
		err := runV2Roles(ctx, cfg, []config.Role{role}, logger)
		result <- err
		done <- err
	}()
	address := "http://" + waitRoleAddress(t, &output, "admin", 60*time.Second, done)
	getEventually(t, address+"/readyz").Body.Close()
	if role == config.RoleIngress {
		address = "http://" + waitRoleAddress(t, &output, "ingress", time.Second, done)
	}
	return address, stop
}

func TestV2CleanInstallBootstrap(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case "/api/admin/projects/OPS/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Aegis ID"}}]`)
		case "/api/admin/projects/OPS":
			_, _ = io.WriteString(w, `{"id":"project-1"}`)
		default:
			t.Errorf("unexpected upstream call during bootstrap: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)
	server := testnats.Start(t)
	ctx := context.Background()
	cfg := roleTestConfig(t, server.URL(), filepath.Join("..", "..", "procedures"))
	cfg.Host.Enable = []string{"aggregate", "closure", "link", "ticket"}
	cfg.Host.GrafanaBaseURL = "https://grafana.example"
	cfg.Host.GrafanaDatasources = map[string]string{"vm": "metrics-test", "loki": "logs-test"}
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", YouTrack: &config.YouTrackConfig{
		BaseURL: upstream.URL, Token: ytToken, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1,
	}}
	logger := slog.New(slog.DiscardHandler)
	platform, err := openV2Host(ctx, cfg, false, logger)
	if err != nil {
		t.Fatal(err)
	}
	platform.Close()
	if err := server.DeleteConsumer("AEGIS", "stage-ingest"); err != nil {
		t.Fatal(err)
	}
	if names := provisionConsumerNames(t, server); len(names) != 0 {
		t.Fatalf("platform setup created consumers: %v", names)
	}
	initialStores := provisionStreamConfigs(t, server)
	provision := func() {
		t.Helper()
		if err := runV2Provision(ctx, cfg, logger); err != nil {
			t.Fatal(err)
		}
		if after := provisionStreamConfigs(t, server); !reflect.DeepEqual(initialStores, after) {
			t.Fatal("provision changed a store configuration")
		}
	}
	provision()
	provisioned := provisionConsumerNames(t, server)
	for _, name := range []string{"stage-ingest", "proc-aggregate", "proc-closure"} {
		if !server.ConsumerExists("AEGIS", name) {
			t.Errorf("provision did not create %s", name)
		}
	}
	for _, name := range []string{"proc-link", "proc-ticket"} {
		if server.ConsumerExists("AEGIS", name) {
			t.Errorf("provision unexpectedly created %s", name)
		}
	}
	provision()
	if names := provisionConsumerNames(t, server); !reflect.DeepEqual(provisioned, names) {
		t.Fatalf("repeat provision changed consumers: %v -> %v", provisioned, names)
	}
	t.Logf("provisioned before host startup: %v", provisioned)
	startCleanInstallRole(t, cfg, config.EffectorRole("youtrack"))
	checkHost := func(address string) map[string]time.Time {
		t.Helper()
		if server.ConsumerExists("AEGIS", "closure") {
			t.Fatal("fresh installation created the legacy closure consumer")
		}
		ready := make(map[string]time.Time)
		for _, name := range []string{"stage-ingest", "proc-aggregate", "proc-closure", "proc-link", "proc-ticket"} {
			var info struct {
				Created    time.Time `json:"created"`
				NumWaiting int       `json:"num_waiting"`
				Config     struct {
					Filters []string `json:"filter_subjects"`
				} `json:"config"`
			}
			if err := server.JS("CONSUMER.INFO.AEGIS."+name, nil, &info); err != nil || info.Created.IsZero() || info.NumWaiting < 1 {
				t.Fatalf("%s is not fetching: %+v, error=%v", name, info, err)
			}
			if name == "proc-closure" && (!slices.Contains(info.Config.Filters, "aegis.in.youtrack.state") || slices.Contains(info.Config.Filters, "aegis.youtrack")) {
				t.Fatalf("unexpected closure filters: %v", info.Config.Filters)
			}
			ready[name] = info.Created
		}
		response := getEventually(t, address+"/v1/registry")
		defer response.Body.Close()
		var snapshot registry.Inspection
		if err := json.NewDecoder(response.Body).Decode(&snapshot); err != nil {
			t.Fatal(err)
		}
		for _, operation := range []string{"create_issue", "get_issue", "comment"} {
			target := snapshot.Targets["youtrack."+operation]
			if target.State != registry.Available || target.LiveInstances != 1 {
				t.Fatalf("YouTrack operation %s is unavailable: %+v", operation, target)
			}
		}
		return ready
	}
	address, stop := startCleanInstallRole(t, cfg, config.RoleHost)
	beforeRestart := checkHost(address)
	stop()
	provision()
	address, _ = startCleanInstallRole(t, cfg, config.RoleHost)
	if after := checkHost(address); !reflect.DeepEqual(beforeRestart, after) {
		t.Fatalf("restart replaced durables: %v -> %v", beforeRestart, after)
	}
	startCleanInstallRole(t, cfg, config.RoleIngress)
}
