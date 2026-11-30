package primitive

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPRIM_20_ExternalPreconditionsAndPreflight(t *testing.T) {
	t.Run("Renderer missing at startup", func(t *testing.T) {
		var renders atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/health":
				writeJSON(t, w, map[string]string{"status": "ok"})
			case "/api/dashboards/uid/dash":
				writeJSON(t, w, map[string]any{"dashboard": map[string]any{"uid": "dash", "version": 1, "title": "t", "panels": []any{}, "templating": map[string]any{"list": []any{}}}})
			case "/render/d-solo/dash/_":
				renders.Add(1)
				w.WriteHeader(404)
			default:
				t.Errorf("unexpected path %s", r.URL.Path)
				w.WriteHeader(404)
			}
		}))
		defer server.Close()
		gates := NewGateSet()
		grafana := testGrafana(t, server, map[string]string{}, newMemoryBlobs(), gates)
		preflight := &Preflight{Target: "grafana", Grafana: grafana, Gates: gates, DashboardUID: "dash", PanelID: 4, Now: func() time.Time { return testNow }}
		report := preflight.RunOnce(context.Background())
		if report["renderer"].State != CheckFailed || report["renderer"].Reason != CodeRendererUnavailable || gates.Snapshot()["render_panel"].State != "closed" {
			t.Fatalf("report=%#v gates=%#v", report, gates.Snapshot())
		}
		_, failure := grafana.Render(context.Background(), RenderArgs{UID: "dash", PanelID: 4, FromMS: 1, ToMS: 1000, Size: "s", Theme: "light"})
		requireFailure(t, failure, ClassPrecondition, CodeRendererUnavailable)
		if renders.Load() != 1 {
			t.Fatal("gated render sent another upstream request")
		}
	})

	t.Run("Renderer deployed later", func(t *testing.T) {
		var unavailable atomic.Bool
		unavailable.Store(true)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/health":
				writeJSON(t, w, map[string]string{"status": "ok"})
			case "/api/dashboards/uid/dash":
				writeJSON(t, w, map[string]any{"dashboard": map[string]any{"uid": "dash", "version": 1, "title": "t", "panels": []any{}, "templating": map[string]any{"list": []any{}}}})
			case "/render/d-solo/dash/_":
				if unavailable.Load() {
					w.Header().Set("Content-Type", "text/html; charset=utf-8")
					_, _ = w.Write([]byte("<html><body>Image renderer plugin not found</body></html>"))
					return
				}
				width, _ := strconv.Atoi(r.URL.Query().Get("width"))
				height, _ := strconv.Atoi(r.URL.Query().Get("height"))
				w.Header().Set("Content-Type", "image/png")
				_, _ = w.Write(makePNG(t, width, height))
			default:
				w.WriteHeader(404)
			}
		}))
		defer server.Close()
		gates := NewGateSet()
		grafana := testGrafana(t, server, nil, newMemoryBlobs(), gates)
		preflight := &Preflight{Target: "grafana", Grafana: grafana, Gates: gates, DashboardUID: "dash", PanelID: 4, Now: func() time.Time { return testNow }}
		preflight.RunOnce(context.Background())
		unavailable.Store(false)
		preflight.RunOnce(context.Background())
		if gates.Snapshot()["render_panel"].State != "open" {
			t.Fatalf("renderer gate did not clear: %#v", gates.Snapshot())
		}
		output, failure := grafana.Render(context.Background(), RenderArgs{UID: "dash", PanelID: 4, FromMS: 1, ToMS: 1000, Size: "s", Theme: "light"})
		if failure != nil || output["width"] != 800 {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
	})

	// F-576: a renderer probe answered 502, 503 or 504 is a check failure;
	// it neither closes an open gate nor clears a closed one, and a render is
	// still sent to Grafana while the gate is open.
	t.Run("Renderer 5xx gates nothing", func(t *testing.T) {
		for _, status := range []int{http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
			t.Run(strconv.Itoa(status), func(t *testing.T) {
				var answer atomic.Int32
				answer.Store(int32(status))
				var renders atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case "/api/health":
						writeJSON(t, w, map[string]string{"status": "ok"})
					case "/api/dashboards/uid/dash":
						writeJSON(t, w, map[string]any{"dashboard": map[string]any{"uid": "dash", "version": 1, "title": "t", "panels": []any{}, "templating": map[string]any{"list": []any{}}}})
					case "/render/d-solo/dash/_":
						renders.Add(1)
						w.WriteHeader(int(answer.Load()))
					default:
						w.WriteHeader(404)
					}
				}))
				defer server.Close()
				gates := NewGateSet()
				grafana := testGrafana(t, server, nil, newMemoryBlobs(), gates)
				preflight := &Preflight{Target: "grafana", Grafana: grafana, Gates: gates, DashboardUID: "dash", PanelID: 4, Now: func() time.Time { return testNow }}
				report := preflight.RunOnce(context.Background())
				if report["renderer"].State != CheckFailed || report["renderer"].Reason != CodeHTTP5xx {
					t.Fatalf("renderer report = %#v", report["renderer"])
				}
				if gate, published := gates.Snapshot()["render_panel"]; published || gate.State == "closed" {
					t.Fatalf("a %d renderer probe set the gate: %#v", status, gates.Snapshot())
				}
				before := renders.Load()
				_, failure := grafana.Render(context.Background(), RenderArgs{UID: "dash", PanelID: 4, FromMS: 1, ToMS: 1000, Size: "s", Theme: "light"})
				requireFailure(t, failure, ClassTransient, CodeHTTP5xx)
				if renders.Load() != before+1 {
					t.Fatal("render was not sent to Grafana while the gate was open")
				}

				answer.Store(http.StatusNotFound)
				preflight.RunOnce(context.Background())
				if gates.Snapshot()["render_panel"].State != "closed" {
					t.Fatalf("a 404 renderer probe did not close the gate: %#v", gates.Snapshot())
				}
				answer.Store(int32(status))
				report = preflight.RunOnce(context.Background())
				if report["renderer"].State != CheckFailed || gates.Snapshot()["render_panel"].State != "closed" {
					t.Fatalf("a %d renderer probe changed a closed gate: report=%#v gates=%#v", status, report["renderer"], gates.Snapshot())
				}
			})
		}
	})

	// F-301: a check whose preflight key is absent reports "not configured",
	// is skipped (no upstream request) and changes no gate, whether the
	// render_panel gate was never published or is already closed.
	t.Run("Absent preflight keys report not configured", func(t *testing.T) {
		for _, test := range []struct {
			name         string
			dashboardUID string
			panelID      int
			dashboard    CheckReport
		}{
			{name: "both keys absent", dashboard: CheckReport{State: CheckNotConfigured}},
			{name: "panel_id absent", dashboardUID: "dash", dashboard: CheckReport{State: CheckPassed}},
			{name: "dashboard_uid absent", panelID: 4, dashboard: CheckReport{State: CheckNotConfigured}},
		} {
			for _, closed := range []bool{false, true} {
				t.Run(test.name+" gate closed "+strconv.FormatBool(closed), func(t *testing.T) {
					var dashboards, renders atomic.Int32
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						switch {
						case r.URL.Path == "/api/health":
							writeJSON(t, w, map[string]string{"status": "ok"})
						case r.URL.Path == "/api/dashboards/uid/dash":
							dashboards.Add(1)
							writeJSON(t, w, map[string]any{"dashboard": map[string]any{"uid": "dash", "version": 1, "title": "t", "panels": []any{}, "templating": map[string]any{"list": []any{}}}})
						case strings.HasPrefix(r.URL.Path, "/render/"):
							renders.Add(1)
							w.WriteHeader(http.StatusNotFound)
						default:
							t.Errorf("unexpected path %s", r.URL.Path)
							w.WriteHeader(http.StatusNotFound)
						}
					}))
					defer server.Close()
					gates := NewGateSet()
					want := map[string]Gate{}
					if closed {
						gates.Set("render_panel", "closed", CodeRendererUnavailable)
						want["render_panel"] = Gate{State: "closed", Code: CodeRendererUnavailable}
					}
					grafana := testGrafana(t, server, nil, newMemoryBlobs(), gates)
					preflight := &Preflight{Target: "grafana", Grafana: grafana, Gates: gates, DashboardUID: test.dashboardUID, PanelID: test.panelID, Now: func() time.Time { return testNow }}
					report := preflight.RunOnce(context.Background())
					if report["renderer"] != (CheckReport{State: "not configured"}) {
						t.Fatalf("renderer report = %#v, want not configured", report["renderer"])
					}
					if report["dashboard"] != test.dashboard {
						t.Fatalf("dashboard report = %#v, want %#v", report["dashboard"], test.dashboard)
					}
					if report["health"] != (CheckReport{State: "passed"}) || len(report) != 4 {
						t.Fatalf("report = %#v, want health, token, dashboard and renderer only", report)
					}
					wantDashboards := int32(0)
					if test.dashboardUID != "" {
						wantDashboards = 1
					}
					if renders.Load() != 0 || dashboards.Load() != wantDashboards {
						t.Fatalf("renders = %d dashboards = %d, want 0 and %d", renders.Load(), dashboards.Load(), wantDashboards)
					}
					snapshot := gates.Snapshot()
					if len(snapshot) != len(want) || snapshot["render_panel"] != want["render_panel"] {
						t.Fatalf("gates = %#v, want %#v", snapshot, want)
					}
				})
			}
		}
	})

	t.Run("Grafana unreachable at preflight reachable at command time", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/health" {
				w.WriteHeader(500)
				return
			}
			writeJSON(t, w, []any{})
		}))
		defer server.Close()
		gates := NewGateSet()
		grafana := testGrafana(t, server, nil, newMemoryBlobs(), gates)
		preflight := &Preflight{Target: "grafana", Grafana: grafana, Gates: gates}
		report := preflight.RunOnce(context.Background())
		if report["health"].State != CheckFailed {
			t.Fatalf("health report = %#v", report["health"])
		}
		output, failure := grafana.Search(context.Background(), SearchArgs{})
		if failure != nil || output["outcome"] != "empty" {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
	})

	t.Run("Logs alias probed with an empty query", func(t *testing.T) {
		var vectorCalls atomic.Int32
		var paths sync.Map
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			paths.Store(r.URL.Path, true)
			if r.URL.Query().Get("query") == "vector(1)" {
				vectorCalls.Add(1)
			}
			if r.URL.Path == "/api/health" {
				writeJSON(t, w, map[string]string{"status": "ok"})
				return
			}
			if r.URL.Query().Get("query") != `{aegis_probe="none"}` && r.URL.Path != "/api/health" {
				t.Errorf("probe selector = %q", r.URL.Query().Get("query"))
			}
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{}}})
		}))
		defer server.Close()
		aliases := map[string]string{"logs": "loki_uid", "unused": "unused_uid"}
		templates := NewTemplateRegistry(aliases)
		if err := templates.Register(Template{ID: "enrich.lp.logs", Kind: "logs", Datasource: "logs", Text: `{service="api"}`}); err != nil {
			t.Fatal(err)
		}
		gates := NewGateSet()
		grafana := testGrafana(t, server, aliases, newMemoryBlobs(), gates)
		preflight := &Preflight{Target: "grafana", Grafana: grafana, Templates: templates, Gates: gates, Now: func() time.Time { return testNow }}
		report := preflight.RunOnce(context.Background())
		if report["datasource.logs.logs"].State != CheckPassed || vectorCalls.Load() != 0 || gates.Snapshot()["datasource_logs"].State != "open" {
			t.Fatalf("report=%#v vector=%d gates=%#v", report, vectorCalls.Load(), gates.Snapshot())
		}
		if _, probed := paths.Load("/api/datasources/proxy/uid/unused_uid/api/v1/query"); probed {
			t.Fatal("unused datasource alias was probed")
		}
	})

	t.Run("Alert usage derives metrics", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{}}})
		}))
		defer server.Close()
		aliases := map[string]string{"alerts": "prom_uid"}
		grafana := testGrafana(t, server, aliases, newMemoryBlobs(), NewGateSet())
		grafanaPreflight := &Preflight{Target: "grafana", Grafana: grafana, Gates: NewGateSet(), AlertDatasources: map[string]bool{"alerts": true}, Now: func() time.Time { return testNow }}
		report := grafanaPreflight.RunOnce(context.Background())
		if report["datasource.alerts.metrics"].State != CheckPassed {
			t.Fatalf("alerts-derived probe = %#v", report)
		}
	})

	t.Run("Datasource probes use instant and range budgets", func(t *testing.T) {
		for _, test := range []struct {
			kind   string
			budget time.Duration
		}{{kind: "metrics", budget: 10 * time.Second}, {kind: "logs", budget: 15 * time.Second}} {
			t.Run(test.kind, func(t *testing.T) {
				remaining := make(chan time.Duration, 1)
				transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
					if strings.HasPrefix(request.URL.Path, "/api/datasources/proxy/") {
						deadline, ok := request.Context().Deadline()
						if !ok {
							t.Error("datasource probe has no deadline")
						} else {
							remaining <- time.Until(deadline)
						}
					}
					return &http.Response{StatusCode: 200, Header: make(http.Header), Request: request,
						Body: io.NopCloser(strings.NewReader(`{"status":"success","data":{"result":[]}}`))}, nil
				})
				client, err := NewHTTPClient(HTTPConfig{BaseURL: "http://127.0.0.1", GrafanaOnly: true, Client: &http.Client{Transport: transport}})
				if err != nil {
					t.Fatal(err)
				}
				aliases := map[string]string{test.kind: "probe_uid"}
				templates := NewTemplateRegistry(aliases)
				if err := templates.Register(Template{ID: "enrich.lp.probe", Kind: test.kind, Datasource: test.kind, Text: "vector(1)"}); err != nil {
					t.Fatal(err)
				}
				gates := NewGateSet()
				grafana := &GrafanaService{HTTP: client, Datasources: aliases, Gates: gates, Now: func() time.Time { return testNow }}
				preflight := &Preflight{Target: "grafana", Grafana: grafana, Templates: templates, Gates: gates, Now: func() time.Time { return testNow }}
				preflight.RunOnce(context.Background())
				select {
				case got := <-remaining:
					if got > test.budget || got <= test.budget-time.Second {
						t.Fatalf("probe deadline = %v, want %v", got, test.budget)
					}
				default:
					t.Fatal("datasource was not probed")
				}
			})
		}
	})
}
