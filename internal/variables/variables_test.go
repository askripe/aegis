package variables

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const exampleModule = `
scope: {kubernetes_cluster_name: gk8seu52, namespace: prod}
datasources:
  vm: {type: prometheus}
  alerts: vm
gates:
  vm: datasource_vm
windows:
  last_1h: {from: now-1h, to: now}
explore:
  memory:
    title: Container memory usage of limit by container, last 1 h
    datasource: vm
    window: last_1h
    template: |-
      sum by (container) (
        container_memory_working_set_bytes{ {{selector}},container!="POD" }
      )
    matchers: [namespace]
dashboards:
  uproxy:
    uid: smzcvDuik
    title: uProxy
    path: Backend/uProxy
    window: last_1h
    vars: {proxyenv: [proxy-h1.example:10599], proxydb: ""}
    panels:
      heap: {panel_id: 47, title: "Memory (heap)"}
      buffer: {panel_id: 76, title: "Percentage of buffer used"}
`

func module(t *testing.T, text string) map[string]any {
	t.Helper()
	var values map[string]any
	if err := yaml.Unmarshal([]byte(text), &values); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(values)
	var normalized map[string]any
	if err := json.Unmarshal(encoded, &normalized); err != nil {
		t.Fatal(err)
	}
	return normalized
}

// TestE40VariablesValidatedAtLoad covers the load-time half of the owner's
// answer E-40: a variables module is checked for validity when loaded, and
// each error names the module and the entry.
func TestE40VariablesValidatedAtLoad(t *testing.T) {
	opts := Options{Datasources: map[string]string{"vm": "victoria-metrics"}}
	if err := Validate("cbridge_prod", module(t, exampleModule), opts); err != nil {
		t.Fatalf("the example module must be valid: %v", err)
	}
	cases := map[string]struct{ from, to, want string }{
		"unconfigured datasource":  {"  vm: {type: prometheus}", "  other: {type: prometheus}", "datasources.other"},
		"wrong gate name":          {"vm: datasource_vm", "vm: datasource.vm", "gates.vm"},
		"explore datasource":       {"    datasource: vm\n    window", "    datasource: nope\n    window", "explore.memory: datasource"},
		"explore window":           {"    window: last_1h\n    template", "    window: last_2h\n    template", "explore.memory: window"},
		"bad template placeholder": {"{{selector}},container", "{{selectr}},container", "explore.memory: template"},
		"value outside matchers":   {"{{selector}},container", "{{value:pod}},container", "explore.memory: template"},
		"bad uid":                  {"uid: smzcvDuik", "uid: 'bad uid'", "dashboards.uproxy: invalid uid"},
		"path without title":       {"path: Backend/uProxy", "path: Backend/Other", "dashboards.uproxy: uid, title and path"},
		"missing title":            {"    title: uProxy\n", "", "dashboards.uproxy: uid, title and path"},
		"bad panel id":             {"panel_id: 47", "panel_id: 0", "panels.heap"},
		"duplicate panel id":       {"panel_id: 76", "panel_id: 47", "panel_id 47"},
		"bad dashboard variable":   {"proxydb: \"\"", "proxydb: {a: 1}", "vars.proxydb"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			text := strings.Replace(exampleModule, c.from, c.to, 1)
			if text == exampleModule {
				t.Fatalf("case did not change the module: %q", c.from)
			}
			err := Validate("cbridge_prod", module(t, text), opts)
			if err == nil || !strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "cbridge_prod") {
				t.Fatalf("error %v, want %q naming the module", err, c.want)
			}
		})
	}
}

// TestE40VariablesCheckedAgainstGrafana covers the live half of E-40: Grafana
// answers something for every dashboard, panel and Explore query, and every
// failure carries Grafana's own answer as the error text.
func TestE40VariablesCheckedAgainstGrafana(t *testing.T) {
	var queries []string
	grafana := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer invented-test-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodGet {
			t.Errorf("Grafana received forbidden method %s for %s", r.Method, r.URL.Path)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case "/api/dashboards/uid/smzcvDuik":
			_, _ = w.Write([]byte(`{"dashboard":{"title":"uProxy"},"meta":{"folderTitle":"Backend"}}`))
		case "/render/d-solo/smzcvDuik/_":
			if r.URL.Query().Get("panelId") == "76" && len(r.URL.Query()["var-proxyenv"]) == 1 {
				_, _ = w.Write([]byte("\x89PNG fake"))
				return
			}
			http.Error(w, "Panel not found", http.StatusNotFound)
		case "/api/datasources/proxy/uid/victoria-metrics/api/v1/query":
			if r.URL.Query().Get("time") == "" {
				t.Error("an instant metrics query must carry its evaluation time")
			}
			expr := r.URL.Query().Get("query")
			queries = append(queries, expr)
			if strings.Contains(expr, `namespace="prod"`) {
				_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"error","error":"parse error"}`))
		default:
			t.Errorf("Grafana received unexpected request %s %s", r.Method, r.URL.RequestURI())
			http.NotFound(w, r)
		}
	}))
	defer grafana.Close()
	values := module(t, exampleModule)
	results := Check(context.Background(), Grafana{BaseURL: grafana.URL, Token: "invented-test-token",
		Datasources: map[string]string{"vm": "victoria-metrics"}}, map[string]map[string]any{"cbridge_prod": values})
	got := map[string]Result{}
	for _, r := range results {
		got[r.Kind+":"+r.Name] = r
	}
	if !got["dashboard:uproxy"].OK || !got["panel:uproxy.buffer"].OK || !got["explore:memory"].OK {
		t.Fatalf("expected passing entries: %+v", results)
	}
	if heap := got["panel:uproxy.heap"]; heap.OK || !strings.Contains(heap.Error, "Panel not found") {
		t.Fatalf("a failing render must carry Grafana's answer: %+v", heap)
	}
	if len(queries) != 1 || !strings.Contains(queries[0], "\n") || !strings.Contains(queries[0], `namespace="prod"`) {
		t.Fatalf("the multi-line template must reach Grafana with the scope matchers: %q", queries)
	}
	values["dashboards"].(map[string]any)["uproxy"].(map[string]any)["title"] = "Other"
	results = Check(context.Background(), Grafana{BaseURL: grafana.URL, Token: "invented-test-token",
		Datasources: map[string]string{"vm": "victoria-metrics"}}, map[string]map[string]any{"cbridge_prod": values})
	for _, r := range results {
		if r.Kind == "dashboard" && (r.OK || !strings.Contains(r.Error, `Grafana has title "uProxy"`)) {
			t.Fatalf("a title mismatch must be reported with Grafana's values: %+v", r)
		}
	}
}

// TestPRIM5VariablesCheckLogsProxyRoute verifies that a logs Explore entry uses
// the Loki read-only range route with encoded parameters.
func TestPRIM5VariablesCheckLogsProxyRoute(t *testing.T) {
	grafana := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("Grafana received forbidden method %s", r.Method)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != "/api/datasources/proxy/uid/loki_uid/loki/api/v1/query_range" {
			t.Errorf("Grafana received unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		query := r.URL.Query()
		start, startErr := strconv.ParseInt(query.Get("start"), 10, 64)
		end, endErr := strconv.ParseInt(query.Get("end"), 10, 64)
		if startErr != nil || endErr != nil || start >= end {
			t.Errorf("invalid Loki range start=%q end=%q", query.Get("start"), query.Get("end"))
		}
		if query.Get("limit") != "1" || !strings.Contains(query.Get("query"), `namespace="prod"`) {
			t.Errorf("unexpected Loki parameters %v", query)
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
	}))
	defer grafana.Close()
	values := module(t, `
scope: {namespace: prod}
datasources:
  logs: {uid: loki_uid, type: loki}
explore:
  errors:
    title: Errors
    datasource: logs
    template: '{ {{selector}} }'
    matchers: [namespace]
`)
	results := Check(context.Background(), Grafana{BaseURL: grafana.URL}, map[string]map[string]any{"m": values})
	if len(results) != 1 || !results[0].OK {
		t.Fatalf("the logs Explore query must pass through the proxy: %+v", results)
	}
}

// TestPRIM5VariablesCheckRejectsRedirects verifies that neither the default
// client nor a caller-provided ordinary client follows a Grafana redirect.
func TestPRIM5VariablesCheckRejectsRedirects(t *testing.T) {
	for name, client := range map[string]*http.Client{"default": nil, "provided": {}} {
		t.Run(name, func(t *testing.T) {
			redirected := 0
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				redirected++
				_, _ = w.Write([]byte(`{"dashboard":{"title":"Dashboard"},"meta":{}}`))
			}))
			defer target.Close()
			grafana := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", target.URL+r.URL.RequestURI())
				w.WriteHeader(http.StatusFound)
			}))
			defer grafana.Close()
			values := module(t, `
dashboards:
  main:
    uid: dashboard_uid
    title: Dashboard
    path: Dashboard
`)
			results := Check(context.Background(), Grafana{BaseURL: grafana.URL, Client: client}, map[string]map[string]any{"m": values})
			if redirected != 0 {
				t.Fatalf("the redirect target received %d requests", redirected)
			}
			if len(results) != 1 || results[0].OK || !strings.Contains(results[0].Error, "HTTP 302") {
				t.Fatalf("the redirect must be reported without following it: %+v", results)
			}
		})
	}
}

// TestE40UnknownAliasesRejectedWithoutGrafanaAliases covers string and map
// aliases when the host's copy of the configured aliases is empty.
func TestE40UnknownAliasesRejectedWithoutGrafanaAliases(t *testing.T) {
	cases := map[string]struct {
		values map[string]any
		want   string
	}{
		"string alias": {
			values: map[string]any{"datasources": map[string]any{"alerts": "vm"}},
			want:   "datasources.alerts",
		},
		"map alias without uid": {
			values: map[string]any{"datasources": map[string]any{"vm": map[string]any{"type": "prometheus"}}},
			want:   "datasources.vm",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := Validate("grafana", tc.values, Options{})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("an alias absent from an empty host copy must fail at %s: %v", tc.want, err)
			}
		})
	}
}

// TestE41AdditionalDatasourceInModule covers the module rule of E-41.
func TestE41AdditionalDatasourceInModule(t *testing.T) {
	opts := Options{Datasources: map[string]string{"vm": "victoria-metrics"}}
	ok := map[string]any{"datasources": map[string]any{"vm_extra": map[string]any{"uid": "extra-uid", "type": "prometheus"}}}
	if err := Validate("m", ok, opts); err != nil {
		t.Fatalf("an additional datasource must be valid: %v", err)
	}
	if err := Validate("m", ok, Options{}); err != nil {
		t.Fatalf("an additional datasource must remain valid with an empty host copy: %v", err)
	}
	if got := Additional(map[string]map[string]any{"m": ok}); got["vm_extra"] != "extra-uid" || len(got) != 1 {
		t.Fatalf("Additional = %v", got)
	}
	override := map[string]any{"datasources": map[string]any{"vm": map[string]any{"uid": "other"}}}
	if err := Validate("m", override, opts); err == nil || !strings.Contains(err.Error(), "must not override") {
		t.Fatalf("an override of a configured alias must fail: %v", err)
	}
}

// TestF885ExploreAnswersReported covers F-885 (E-40, F-605): an Explore query
// that Grafana answers without success is reported with Grafana's answer:
// the error text of a Prometheus or Loki error envelope, the missing success
// status, or a body that is not JSON.
func TestF885ExploreAnswersReported(t *testing.T) {
	answers := map[string]string{
		`namespace="parse"`:   `{"status":"error","error":"parse error"}`,
		`namespace="nostat"`:  `{"status":"error"}`,
		`namespace="notjson"`: `not json`,
		`namespace="loki"`:    `{"status":"error","error":"entry too long"}`,
		`namespace="ok"`:      `{"status":"success","data":{"result":[]}}`,
	}
	grafana := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/datasources/proxy/uid/victoria-metrics/api/v1/query", "/api/datasources/proxy/uid/loki_uid/loki/api/v1/query_range":
		default:
			t.Errorf("Grafana received unexpected request %s", r.URL.RequestURI())
			http.NotFound(w, r)
			return
		}
		expr := r.URL.Query().Get("query")
		for selector, body := range answers {
			if strings.Contains(expr, selector) {
				_, _ = w.Write([]byte(body))
				return
			}
		}
		t.Errorf("unexpected query %q", expr)
		http.NotFound(w, r)
	}))
	defer grafana.Close()
	entry := func(namespace, datasource string) map[string]any {
		return module(t, `
scope: {namespace: `+namespace+`}
datasources:
  vm: {type: prometheus}
  logs: {uid: loki_uid, type: loki}
explore:
  q:
    title: Query
    datasource: `+datasource+`
    template: 'up{ {{selector}} }'
    matchers: [namespace]
`)
	}
	for _, tc := range []struct {
		namespace, datasource, want string
	}{
		{"parse", "vm", "parse error"},
		{"nostat", "vm", "query answer does not have success status"},
		{"notjson", "vm", "query answer is not JSON"},
		{"loki", "logs", "entry too long"},
		{"ok", "vm", ""},
	} {
		t.Run(tc.namespace, func(t *testing.T) {
			results := Check(context.Background(), Grafana{BaseURL: grafana.URL, Datasources: map[string]string{"vm": "victoria-metrics"}},
				map[string]map[string]any{"m": entry(tc.namespace, tc.datasource)})
			if len(results) != 1 || results[0].Kind != "explore" {
				t.Fatalf("results = %+v", results)
			}
			if got := results[0]; got.OK != (tc.want == "") || got.Error != tc.want {
				t.Fatalf("explore result = %+v, want error %q", got, tc.want)
			}
		})
	}
}
