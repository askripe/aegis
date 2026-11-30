package variables

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// d211Grafana answers the example module like a healthy Grafana, except that
// the render of the panel named by hang waits until its request is cancelled.
// onHang, when not nil, is called once when that render arrives, before the
// wait.
func d211Grafana(t *testing.T, hang string, onHang func()) *httptest.Server {
	t.Helper()
	var once sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/dashboards/uid/smzcvDuik":
			_, _ = w.Write([]byte(`{"dashboard":{"title":"uProxy"},"meta":{"folderTitle":"Backend"}}`))
		case "/render/d-solo/smzcvDuik/_":
			if r.URL.Query().Get("panelId") == hang {
				if onHang != nil {
					once.Do(onHang)
				}
				<-r.Context().Done()
				return
			}
			_, _ = w.Write([]byte("\x89PNG fake"))
		case "/api/datasources/proxy/uid/victoria-metrics/api/v1/query":
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func d211Results(results []Result) map[string]Result {
	got := map[string]Result{}
	for _, r := range results {
		got[r.Kind+":"+r.Name] = r
	}
	return got
}

// Owner answer E-71 to blocker F-1057, option (a) of D-211, P-144: every
// Grafana request of the live check has its own bound, and entries reached
// after the command deadline are reported «not checked», not as Grafana
// failures.
func TestD211VariablesCheckDeadline(t *testing.T) {
	t.Run("a request past its own bound fails alone", func(t *testing.T) {
		saved := callBound
		callBound = func(target, op string, lockHeld bool) time.Duration {
			if op == "render_panel" {
				return 200 * time.Millisecond
			}
			return saved(target, op, lockHeld)
		}
		t.Cleanup(func() { callBound = saved })
		grafana := d211Grafana(t, "76", nil)
		results := Check(context.Background(), Grafana{BaseURL: grafana.URL, Datasources: map[string]string{"vm": "victoria-metrics"}},
			map[string]map[string]any{"cbridge_prod": module(t, exampleModule)})
		got := d211Results(results)
		if len(results) != 4 {
			t.Fatalf("results = %+v", results)
		}
		if buffer := got["panel:uproxy.buffer"]; buffer.OK || !buffer.Checked || !strings.Contains(buffer.Error, "deadline exceeded") {
			t.Fatalf("the bounded render must fail on its own bound: %+v", buffer)
		}
		for _, key := range []string{"dashboard:uproxy", "panel:uproxy.heap", "explore:memory"} {
			if r := got[key]; !r.OK || !r.Checked {
				t.Fatalf("%s must be checked and pass: %+v", key, r)
			}
		}
	})
	t.Run("entries after the command deadline are not checked", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		grafana := d211Grafana(t, "76", cancel)
		values := module(t, exampleModule)
		results := Check(ctx, Grafana{BaseURL: grafana.URL, Datasources: map[string]string{"vm": "victoria-metrics"}},
			map[string]map[string]any{"cbridge_prod": values, "cbridge_uat": values})
		got := map[string]Result{}
		for _, r := range results {
			got[r.Module+":"+r.Kind+":"+r.Name] = r
		}
		if len(results) != 8 {
			t.Fatalf("results = %+v", results)
		}
		if r := got["cbridge_prod:dashboard:uproxy"]; !r.OK || !r.Checked {
			t.Fatalf("the dashboard read before the deadline must pass: %+v", r)
		}
		if r := got["cbridge_prod:panel:uproxy.buffer"]; r.OK || !r.Checked || r.Error == NotCheckedDeadline {
			t.Fatalf("the render cut by the deadline is the one failure: %+v", r)
		}
		failed, notChecked := 0, 0
		for _, r := range results {
			switch {
			case !r.Checked:
				notChecked++
				if r.OK || r.Error != NotCheckedDeadline {
					t.Fatalf("an unchecked entry must say so: %+v", r)
				}
			case !r.OK:
				failed++
			}
		}
		if failed != 1 || notChecked != 6 {
			t.Fatalf("failed %d, not checked %d, want 1 and 6: %+v", failed, notChecked, results)
		}
	})
}
