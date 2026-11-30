package variables

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectors/primitive"
)

const d234Module = `
scope: {kubernetes_cluster_name: gk8seu52, namespace: prod}
datasources:
  vm: {type: prometheus}
  logs: {uid: loki_uid, type: loki}
explore:
  memory:
    title: Memory
    datasource: vm
    template: 'sum(container_memory_working_set_bytes{ {{selector}} })'
    matchers: [namespace]
  errors:
    title: Errors
    datasource: logs
    template: '{ {{selector}} }'
    matchers: [namespace]
dashboards:
  uproxy:
    uid: smzcvDuik
    title: uProxy
    path: Backend/uProxy
    panels:
      heap: {panel_id: 47, title: "Memory (heap)"}
`

// d234Grafana answers d234Module like a healthy Grafana; the Loki Explore query
// answers after lokiDelay, the Prometheus one after promDelay.
func d234Grafana(t *testing.T, lokiDelay, promDelay time.Duration) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/dashboards/uid/smzcvDuik":
			_, _ = w.Write([]byte(`{"dashboard":{"title":"uProxy"},"meta":{"folderTitle":"Backend"}}`))
		case "/render/d-solo/smzcvDuik/_":
			_, _ = w.Write([]byte("\x89PNG fake"))
		case "/api/datasources/proxy/uid/victoria-metrics/api/v1/query":
			select {
			case <-time.After(promDelay):
			case <-r.Context().Done():
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
		case "/api/datasources/proxy/uid/loki_uid/loki/api/v1/query_range":
			select {
			case <-time.After(lokiDelay):
			case <-r.Context().Done():
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// F-1153 / F-1154, owner answer E-71 (option a): every Grafana request of
// aegis variables check takes the effector's call bound (primitive.CallBudget)
// of the operation it mirrors; a Loki Explore query is bounded like
// logs.query_range (15 s), not like a dashboard read (10 s).
func TestD234VariablesCheckBoundsFromCallBudget(t *testing.T) {
	t.Run("each request asks CallBudget for the operation it mirrors", func(t *testing.T) {
		var mu sync.Mutex
		asked := map[string]time.Duration{}
		saved := callBound
		callBound = func(target, op string, lockHeld bool) time.Duration {
			bound := saved(target, op, lockHeld)
			mu.Lock()
			asked[target+"."+op] = bound
			mu.Unlock()
			return bound
		}
		t.Cleanup(func() { callBound = saved })
		grafana := d234Grafana(t, 0, 0)
		results := Check(context.Background(), Grafana{BaseURL: grafana.URL, Datasources: map[string]string{"vm": "victoria-metrics"}},
			map[string]map[string]any{"m": module(t, d234Module)})
		for _, r := range results {
			if !r.OK || !r.Checked {
				t.Fatalf("every entry must pass: %+v", results)
			}
		}
		want := map[string]time.Duration{
			"grafana.dashboard":    primitive.CallBudget("grafana", "dashboard", false),
			"grafana.render_panel": primitive.CallBudget("grafana", "render_panel", false),
			"metrics.query":        primitive.CallBudget("metrics", "query", false),
			"logs.query_range":     primitive.CallBudget("logs", "query_range", false),
		}
		if len(asked) != len(want) {
			t.Fatalf("operations asked = %v, want %v", asked, want)
		}
		for op, bound := range want {
			if asked[op] != bound {
				t.Fatalf("bound of %s = %v, want %v (all asked %v)", op, asked[op], bound, asked)
			}
		}
		if want["logs.query_range"] != 15*time.Second || want["grafana.dashboard"] != 10*time.Second ||
			want["grafana.render_panel"] != 25*time.Second || want["metrics.query"] != 10*time.Second {
			t.Fatalf("CallBudget table changed: %v", want)
		}
	})
	t.Run("a Loki query slower than a read bound but within its own passes", func(t *testing.T) {
		// Scaled CallBudget: 1 s becomes 10 ms, so a read is 100 ms and a Loki
		// query 150 ms; the Loki answer comes after 120 ms.
		saved := callBound
		callBound = func(target, op string, lockHeld bool) time.Duration {
			return saved(target, op, lockHeld) / 100
		}
		t.Cleanup(func() { callBound = saved })
		grafana := d234Grafana(t, 120*time.Millisecond, 0)
		results := Check(context.Background(), Grafana{BaseURL: grafana.URL, Datasources: map[string]string{"vm": "victoria-metrics"}},
			map[string]map[string]any{"m": module(t, d234Module)})
		got := d211Results(results)
		if r := got["explore:errors"]; !r.OK || !r.Checked {
			t.Fatalf("the Loki query within logs.query_range must pass: %+v", r)
		}
	})
	t.Run("a Prometheus query answering after the read bound fails", func(t *testing.T) {
		saved := callBound
		callBound = func(target, op string, lockHeld bool) time.Duration {
			return saved(target, op, lockHeld) / 100
		}
		t.Cleanup(func() { callBound = saved })
		grafana := d234Grafana(t, 0, 120*time.Millisecond)
		results := Check(context.Background(), Grafana{BaseURL: grafana.URL, Datasources: map[string]string{"vm": "victoria-metrics"}},
			map[string]map[string]any{"m": module(t, d234Module)})
		got := d211Results(results)
		if r := got["explore:memory"]; r.OK || !r.Checked || !strings.Contains(r.Error, "deadline exceeded") {
			t.Fatalf("the Prometheus query past metrics.query (100 ms) must fail: %+v", r)
		}
		if r := got["explore:errors"]; !r.OK {
			t.Fatalf("the Loki query must still pass: %+v", r)
		}
	})
	t.Run("a Loki query past its own bound fails", func(t *testing.T) {
		saved := callBound
		callBound = func(target, op string, lockHeld bool) time.Duration {
			return saved(target, op, lockHeld) / 100
		}
		t.Cleanup(func() { callBound = saved })
		grafana := d234Grafana(t, 2*time.Second, 0)
		results := Check(context.Background(), Grafana{BaseURL: grafana.URL, Datasources: map[string]string{"vm": "victoria-metrics"}},
			map[string]map[string]any{"m": module(t, d234Module)})
		got := d211Results(results)
		if r := got["explore:errors"]; r.OK || !r.Checked || !strings.Contains(r.Error, "deadline exceeded") {
			t.Fatalf("the Loki query past 150 ms must fail on its own bound: %+v", r)
		}
	})
}
