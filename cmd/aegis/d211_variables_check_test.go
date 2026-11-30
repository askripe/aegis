package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
)

const d211VariablesModule = `kind: variables
name: cbridge_prod
values:
  scope: {kubernetes_cluster_name: gk8seu52, namespace: prod}
  datasources:
    vm: {type: prometheus}
  windows:
    last_1h: {from: now-1h, to: now}
  explore:
    memory:
      title: Container memory
      datasource: vm
      window: last_1h
      template: 'sum(container_memory_working_set_bytes{ {{selector}} })'
      matchers: [namespace]
  dashboards:
    uproxy:
      uid: smzcvDuik
      title: uProxy
      path: Backend/uProxy
      window: last_1h
      panels:
        heap: {panel_id: 47, title: "Memory (heap)"}
        buffer: {panel_id: 76, title: "Percentage of buffer used"}
`

// Owner answer E-71 to blocker F-1057, option (a) of D-211, P-144: aegis
// variables check counts failed and not-checked entries apart and fails naming
// both numbers.
func TestD211VariablesCheckCountsNotChecked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var once sync.Once
	grafana := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/dashboards/uid/smzcvDuik":
			_, _ = w.Write([]byte(`{"dashboard":{"title":"uProxy"},"meta":{"folderTitle":"Backend"}}`))
		case "/render/d-solo/smzcvDuik/_":
			once.Do(cancel)
			<-r.Context().Done()
		default:
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
		}
	}))
	defer grafana.Close()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "variables"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "variables", "cbridge_prod.yaml"), []byte(d211VariablesModule), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.V2Config{Effector: &config.EffectorConfig{Target: "grafana", Grafana: &config.GrafanaConfig{
		BaseURL: grafana.URL, Datasources: map[string]string{"vm": "victoria-metrics"}}}}
	var output bytes.Buffer
	err := runV2VariablesCheck(ctx, cfg, dir, &output)
	if err == nil || err.Error() != "variables check: 1 of 4 entries failed, 2 not checked" {
		t.Fatalf("error = %v; output %s", err, output.String())
	}
	var report struct {
		Failed     int `json:"failed"`
		NotChecked int `json:"not_checked"`
		Results    []struct {
			Kind    string `json:"kind"`
			Name    string `json:"name"`
			OK      bool   `json:"ok"`
			Checked bool   `json:"checked"`
			Error   string `json:"error"`
		} `json:"results"`
	}
	if err := json.Unmarshal(output.Bytes(), &report); err != nil {
		t.Fatalf("report is not JSON: %v\n%s", err, output.String())
	}
	if report.Failed != 1 || report.NotChecked != 2 || len(report.Results) != 4 {
		t.Fatalf("report = %+v", report)
	}
	for _, r := range report.Results {
		if (r.Name == "uproxy.heap" || r.Name == "memory") && (r.Checked || r.Error != "not checked: deadline") {
			t.Fatalf("entry %s after the deadline = %+v", r.Name, r)
		}
	}
}
