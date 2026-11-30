package primitive

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

func registeredQueries(t *testing.T, server *httptest.Server, kind string) *QueryService {
	t.Helper()
	alias := "metrics"
	uid := "prom_uid"
	text := "vector(1)"
	if kind == "logs" {
		alias, uid, text = "logs", "loki_uid", `{service="api"}`
	}
	aliases := map[string]string{alias: uid}
	templates := NewTemplateRegistry(aliases)
	id := "enrich.lp.item"
	if err := templates.Register(Template{ID: id, Kind: kind, Datasource: alias, Text: text}); err != nil {
		t.Fatal(err)
	}
	return &QueryService{Grafana: testGrafana(t, server, aliases, newMemoryBlobs(), NewGateSet()), Templates: templates}
}

type dataErrorReader struct{ data []byte }

func (r *dataErrorReader) Read(p []byte) (int, error) {
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, errors.New("read failed")
	}
	return n, nil
}

func instantSeries(name string) map[string]any {
	return map[string]any{"metric": map[string]string{"__name__": name, "alertname": name, "team": "cbridge", "kubernetes_cluster_name": "prod"}, "value": []any{1700000000, "1"}}
}

func TestPRIM_10_MetricsAndLogsQueries(t *testing.T) {
	t.Run("Too fine step", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		start := int64(1700000000000)
		_, failure := queries.Query(context.Background(), "metrics.query_range", QueryArgs{TemplateID: "enrich.lp.item", Datasource: "metrics",
			Window: QueryWindow{StartMS: &start, EndMS: int64Pointer(start + 7*24*time.Hour.Milliseconds()), StepS: float64Pointer(1)}})
		requireFailure(t, failure, ClassInvalid, CodeBadStep)
		if requests.Load() != 0 {
			t.Fatal("bad step sent a request")
		}
	})

	t.Run("Time conversion", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if got := r.URL.Query().Get("time"); got != "1700000000.123" {
				t.Errorf("time = %q", got)
			}
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{instantSeries("up")}}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		output, failure := queries.Query(context.Background(), "metrics.query", QueryArgs{TemplateID: "enrich.lp.item", Datasource: "metrics", Window: QueryWindow{TimeMS: int64Pointer(1700000000123)}})
		if failure != nil || output["outcome"] != "ok" {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
	})

	t.Run("Canceled query", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"status": "error", "errorType": "canceled", "error": "secret upstream body"})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		_, failure := queries.Query(context.Background(), "metrics.query", QueryArgs{TemplateID: "enrich.lp.item", Datasource: "metrics", Window: QueryWindow{TimeMS: int64Pointer(1)}})
		requireFailure(t, failure, ClassTransient, CodeBadAnswer)
		if strings.Contains(failure.Error(), "secret upstream body") {
			t.Fatal("upstream body leaked into error")
		}
	})

	t.Run("Proxy route not served for the datasource", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		gates := NewGateSet()
		gates.SetDatasource("metrics", false)
		queries := registeredQueries(t, server, "metrics")
		queries.Grafana.Gates = gates
		_, failure := queries.Query(context.Background(), "metrics.query", QueryArgs{TemplateID: "enrich.lp.item", Datasource: "metrics", Window: QueryWindow{TimeMS: int64Pointer(1)}})
		requireFailure(t, failure, ClassPrecondition, CodeUnsupportedDS)
		if requests.Load() != 0 {
			t.Fatal("gated datasource sent a request")
		}
	})

	t.Run("Loki nanoseconds limit direction and empty streams", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			query := r.URL.Query()
			if !strings.HasSuffix(r.URL.Path, "/loki/api/v1/query_range") || query.Get("start") != "1700000000123000000" || query.Get("end") != "1700000001123000000" || query.Get("limit") != "25" || query.Get("direction") != "forward" {
				t.Errorf("Loki request = %s", r.URL.String())
			}
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{}}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "logs")
		output, failure := queries.ExecuteLogs(context.Background(), LogsQueryArgs{QueryArgs: QueryArgs{TemplateID: "enrich.lp.item", Datasource: "logs",
			Window: QueryWindow{StartMS: int64Pointer(1700000000123), EndMS: int64Pointer(1700000001123)}}, Limit: 25, Direction: "forward"})
		if failure != nil || output["outcome"] != "empty" {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
	})

	t.Run("Loki non-JSON 400", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(400)
			_, _ = w.Write([]byte("bad query plain text"))
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "logs")
		_, failure := queries.ExecuteLogs(context.Background(), LogsQueryArgs{QueryArgs: QueryArgs{TemplateID: "enrich.lp.item", Datasource: "logs",
			Window: QueryWindow{StartMS: int64Pointer(0), EndMS: int64Pointer(1000)}}})
		requireFailure(t, failure, ClassPermanent, CodeBadQuery)
	})

	t.Run("Step boundary is inclusive", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{}}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		_, failure := queries.Query(context.Background(), "metrics.query_range", QueryArgs{TemplateID: "enrich.lp.item", Datasource: "metrics",
			Window: QueryWindow{StartMS: int64Pointer(0), EndMS: int64Pointer(10_999_000), StepS: float64Pointer(1)}})
		if failure != nil {
			t.Fatalf("11000 points rejected: %#v", failure)
		}
		_, failure = queries.Query(context.Background(), "metrics.query_range", QueryArgs{TemplateID: "enrich.lp.item", Datasource: "metrics",
			Window: QueryWindow{StartMS: int64Pointer(0), EndMS: int64Pointer(11_000_000), StepS: float64Pointer(1)}})
		requireFailure(t, failure, ClassInvalid, CodeBadStep)
	})

	t.Run("HTTP status outranks JSON error payload", func(t *testing.T) {
		for _, test := range []struct {
			status int
			class  Class
			code   string
		}{
			{status: http.StatusUnauthorized, class: ClassUnauthorized, code: CodeHTTP401},
			{status: http.StatusForbidden, class: ClassUnauthorized, code: CodeHTTP403},
			{status: http.StatusTooManyRequests, class: ClassTransient, code: CodeRateLimited},
			{status: http.StatusServiceUnavailable, class: ClassTransient, code: CodeHTTP5xx},
		} {
			t.Run(strconv.Itoa(test.status), func(t *testing.T) {
				var requests atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					requests.Add(1)
					w.WriteHeader(test.status)
					_, _ = w.Write([]byte(`{"status":"error","errorType":"internal"}`))
				}))
				defer server.Close()
				queries := registeredQueries(t, server, "metrics")
				_, failure := queries.Query(context.Background(), "metrics.query", QueryArgs{TemplateID: "enrich.lp.item", Datasource: "metrics", Window: QueryWindow{TimeMS: int64Pointer(1)}})
				requireFailure(t, failure, test.class, test.code)
				if requests.Load() != 1 {
					t.Fatalf("requests = %d, want one", requests.Load())
				}
			})
		}
	})
}

func TestPRIM_11_ActiveAlertsSnapshot(t *testing.T) {
	required := map[string]string{"team": "cbridge", "kubernetes_cluster_name": "prod"}

	t.Run("Missing team", func(t *testing.T) {
		queries := &QueryService{}
		_, failure := queries.Alerts(context.Background(), AlertsArgs{Matchers: map[string]string{"kubernetes_cluster_name": "prod"}, Window: AlertsWindow{TimeMS: int64Pointer(1)}})
		requireFailure(t, failure, ClassInvalid, CodeMissingMatcher)
	})

	t.Run("Missing cluster matcher", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		_, failure := queries.Alerts(context.Background(), AlertsArgs{Matchers: map[string]string{"team": "cbridge", "category": "router"}, Datasource: "metrics", Window: AlertsWindow{TimeMS: int64Pointer(1)}})
		requireFailure(t, failure, ClassInvalid, CodeMissingMatcher)
		if requests.Load() != 0 {
			t.Fatal("missing cluster matcher sent a request")
		}
	})

	t.Run("No for-state series", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			result := []any{}
			if strings.HasPrefix(r.URL.Query().Get("query"), "ALERTS{") {
				result = []any{instantSeries("HighLatency")}
			}
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": result}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		output, failure := queries.Alerts(context.Background(), AlertsArgs{Matchers: required, Datasource: "metrics", Window: AlertsWindow{TimeMS: int64Pointer(1700000000123)}})
		if failure != nil || output["outcome"] != "ok" {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
		alert := output["alerts"].([]any)[0].(map[string]any)
		if _, exists := alert["active_since_ms"]; exists {
			t.Fatalf("unexpected active_since_ms: %#v", alert)
		}
	})

	t.Run("Matching for-state series", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			series := instantSeries("HighLatency")
			query := r.URL.Query().Get("query")
			if strings.HasPrefix(query, "ALERTS_FOR_STATE{") {
				if strings.Contains(query, `alertstate=`) {
					writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{}}})
					return
				}
				if !strings.Contains(query, `team="cbridge"`) || !strings.Contains(query, `kubernetes_cluster_name="prod"`) {
					t.Errorf("for-state query lost mandatory matchers: %q", query)
				}
				series["value"] = []any{1700000000, "1699999900.125"}
			}
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{series}}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		output, failure := queries.Alerts(context.Background(), AlertsArgs{Matchers: required, Datasource: "metrics", Window: AlertsWindow{TimeMS: int64Pointer(1700000000123)}})
		if failure != nil {
			t.Fatal(failure)
		}
		alert := output["alerts"].([]any)[0].(map[string]any)
		if alert["active_since_ms"] != float64(1699999900125) {
			t.Fatalf("active_since_ms = %#v", alert["active_since_ms"])
		}
	})

	t.Run("Authentication outranks alert error payload", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"status":"error","errorType":"internal"}`))
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		_, failure := queries.Alerts(context.Background(), AlertsArgs{Matchers: required, Datasource: "metrics", Window: AlertsWindow{TimeMS: int64Pointer(1)}})
		requireFailure(t, failure, ClassUnauthorized, CodeHTTP401)
	})

	t.Run("Too many alerts", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			result := []any{}
			if strings.HasPrefix(r.URL.Query().Get("query"), "ALERTS{") {
				for i := 0; i < 250; i++ {
					result = append(result, instantSeries(fmt.Sprintf("Alert%03d", i)))
				}
			}
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": result}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		output, failure := queries.Alerts(context.Background(), AlertsArgs{Matchers: required, Datasource: "metrics", Window: AlertsWindow{TimeMS: int64Pointer(1)}})
		if failure != nil || len(output["alerts"].([]any)) != 200 || output["truncated"] != true {
			t.Fatalf("alerts=%d truncated=%#v failure=%#v", len(output["alerts"].([]any)), output["truncated"], failure)
		}
	})

	t.Run("Template arguments are forbidden and no firing alerts are empty", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{}}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		_, failure := queries.Execute(context.Background(), Command{Target: "alerts", Op: "snapshot", Args: []byte(`{"matchers":{},"datasource":"metrics","window":{"time_ms":1},"template_id":"enrich.lp.item"}`)})
		requireFailure(t, failure, ClassInvalid, CodeBadArgs)
		if requests.Load() != 0 {
			t.Fatal("forbidden alerts argument sent a request")
		}
		output, failure := queries.Alerts(context.Background(), AlertsArgs{Matchers: required, Datasource: "metrics", Window: AlertsWindow{TimeMS: int64Pointer(1)}})
		if failure != nil || output["outcome"] != "empty" {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
	})
}

func TestPRIM_12_ReadAndOutputCaps(t *testing.T) {
	t.Run("Huge answer", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[],"padding":"` + strings.Repeat("x", 3<<20) + `"}}`))
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		_, failure := queries.Query(context.Background(), "metrics.query", QueryArgs{TemplateID: "enrich.lp.item", Datasource: "metrics", Window: QueryWindow{TimeMS: int64Pointer(1)}})
		requireFailure(t, failure, ClassLimit, CodeTooLarge)
		if _, retry := retryDelay(failure, 1, grafanaRetry, time.Time{}); retry {
			t.Fatal("too_large was retried")
		}
	})

	t.Run("Series truncated", func(t *testing.T) {
		result := make([]any, 80)
		for i := range result {
			result[i] = map[string]any{"metric": map[string]string{"id": fmt.Sprint(i)}, "values": []any{[]any{0, "1"}}}
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": result}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		output, failure := queries.Query(context.Background(), "metrics.query_range", QueryArgs{TemplateID: "enrich.lp.item", Datasource: "metrics",
			Window: QueryWindow{StartMS: int64Pointer(0), EndMS: int64Pointer(1000), StepS: float64Pointer(1)}})
		if failure != nil || len(output["series"].([]any)) != 50 || output["truncated"] != true || output["outcome"] != "ok" {
			t.Fatalf("series=%d output=%#v failure=%#v", len(output["series"].([]any)), output, failure)
		}
	})

	t.Run("Output over the byte cap", func(t *testing.T) {
		series := make([]any, 40)
		for i := range series {
			points := make([]any, 11000)
			for j := range points {
				points[j] = []any{j, "1234567890"}
			}
			series[i] = map[string]any{"metric": map[string]string{"series": fmt.Sprint(i)}, "values": points}
		}
		output, failure := CapOutput(map[string]any{"outcome": "ok", "series": series}, "series", 50)
		if failure != nil {
			t.Fatal(failure)
		}
		if len(output["series"].([]any)) >= 40 || output["truncated"] != true || len(mustJSON(t, output)) > OutputCap {
			t.Fatalf("series=%d bytes=%d truncated=%#v", len(output["series"].([]any)), len(mustJSON(t, output)), output["truncated"])
		}
		// F-572: one series of 11 000 points exceeds 192 KiB on its own, so
		// the first series is kept with its trailing points cut, not dropped.
		kept := output["series"].([]any)
		if len(kept) != 1 || output["outcome"] != "ok" {
			t.Fatalf("series=%d outcome=%#v", len(kept), output["outcome"])
		}
		first := kept[0].(map[string]any)
		points := first["values"].([]any)
		if first["metric"].(map[string]any)["series"] != "0" || len(points) == 0 || len(points) >= 11000 {
			t.Fatalf("first series metric=%#v points=%d", first["metric"], len(points))
		}
		if last := points[len(points)-1].([]any); last[0] != float64(len(points)-1) {
			t.Fatalf("points are not a leading prefix: last=%#v of %d", last, len(points))
		}
	})

	// F-572: PRIM-12 truncates points; a single range series above the byte
	// cap keeps its leading points on the production query path.
	t.Run("Points of one series truncated", func(t *testing.T) {
		points := make([]any, 11000)
		for j := range points {
			points[j] = []any{j, "1234567890.123"}
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{
				map[string]any{"metric": map[string]string{"pod": "api-1"}, "values": points}}}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "metrics")
		output, failure := queries.Query(context.Background(), "metrics.query_range", QueryArgs{TemplateID: "enrich.lp.item", Datasource: "metrics",
			Window: QueryWindow{StartMS: int64Pointer(0), EndMS: int64Pointer(10_999_000), StepS: float64Pointer(1)}})
		if failure != nil {
			t.Fatal(failure)
		}
		encoded := mustJSON(t, output)
		series := output["series"].([]any)
		if len(series) != 1 || output["truncated"] != true || output["outcome"] != "ok" || len(encoded) > OutputCap {
			t.Fatalf("series=%d bytes=%d output truncated=%#v outcome=%#v", len(series), len(encoded), output["truncated"], output["outcome"])
		}
		item := series[0].(map[string]any)
		kept := item["values"].([]any)
		if item["metric"].(map[string]any)["pod"] != "api-1" || len(kept) == 0 || len(kept) >= len(points) {
			t.Fatalf("metric=%#v points=%d", item["metric"], len(kept))
		}
		if first := kept[0].([]any); first[0] != float64(0) {
			t.Fatalf("first point = %#v", first)
		}
		if last := kept[len(kept)-1].([]any); last[0] != float64(len(kept)-1) {
			t.Fatalf("points are not a leading prefix: last=%#v of %d", last, len(kept))
		}
		// The largest prefix is kept: one more point would exceed the cap.
		item["values"] = points[:len(kept)+1]
		if len(mustJSON(t, output)) <= OutputCap {
			t.Fatalf("a %d-point prefix also fits, kept only %d", len(kept)+1, len(kept))
		}
	})

	// F-572: entries of one log stream are truncated like points.
	t.Run("Entries of one stream truncated", func(t *testing.T) {
		line := strings.Repeat("e", 2<<10)
		entries := make([]any, 200)
		for i := range entries {
			entries[i] = []any{fmt.Sprintf("%d", 1700000000000000000+i), line}
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{
				map[string]any{"stream": map[string]string{"service": "api"}, "values": entries}}}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "logs")
		output, failure := queries.ExecuteLogs(context.Background(), LogsQueryArgs{QueryArgs: QueryArgs{TemplateID: "enrich.lp.item", Datasource: "logs",
			Window: QueryWindow{StartMS: int64Pointer(0), EndMS: int64Pointer(1000)}}, Limit: 200, Direction: "backward"})
		if failure != nil {
			t.Fatal(failure)
		}
		streams := output["streams"].([]any)
		if len(streams) != 1 || output["truncated"] != true || output["outcome"] != "ok" || len(mustJSON(t, output)) > OutputCap {
			t.Fatalf("streams=%d bytes=%d truncated=%#v", len(streams), len(mustJSON(t, output)), output["truncated"])
		}
		stream := streams[0].(map[string]any)
		kept := stream["values"].([]any)
		if stream["stream"].(map[string]any)["service"] != "api" || len(kept) == 0 || len(kept) >= len(entries) {
			t.Fatalf("stream=%#v entries=%d", stream["stream"], len(kept))
		}
		if last := kept[len(kept)-1].([]any); last[0] != fmt.Sprintf("%d", 1700000000000000000+len(kept)-1) {
			t.Fatalf("entries are not a leading prefix: last=%#v of %d", last[0], len(kept))
		}
	})

	// Whole trailing series are dropped first: when the first series fits as
	// a whole, its points are left intact and only later series go.
	t.Run("Whole series dropped before points", func(t *testing.T) {
		series := make([]any, 3)
		for i := range series {
			points := make([]any, 4000)
			for j := range points {
				points[j] = []any{j, "1234567890"}
			}
			series[i] = map[string]any{"metric": map[string]string{"series": fmt.Sprint(i)}, "values": points}
		}
		output, failure := CapOutput(map[string]any{"outcome": "ok", "series": series}, "series", 50)
		if failure != nil {
			t.Fatal(failure)
		}
		kept := output["series"].([]any)
		if len(kept) == 0 || len(kept) >= 3 || output["truncated"] != true || len(mustJSON(t, output)) > OutputCap {
			t.Fatalf("series=%d bytes=%d truncated=%#v", len(kept), len(mustJSON(t, output)), output["truncated"])
		}
		for _, raw := range kept {
			if points := raw.(map[string]any)["values"].([]any); len(points) != 4000 {
				t.Fatalf("a whole-fitting series lost points: %d", len(points))
			}
		}
	})

	t.Run("Read cap exact boundary", func(t *testing.T) {
		data, failure := ReadBounded(strings.NewReader(strings.Repeat("x", 1024)), 1024)
		if failure != nil || len(data) != 1024 {
			t.Fatalf("exact cap data=%d failure=%#v", len(data), failure)
		}
		_, failure = ReadBounded(strings.NewReader(strings.Repeat("x", 1025)), 1024)
		requireFailure(t, failure, ClassLimit, CodeTooLarge)
		_, failure = ReadBounded(&dataErrorReader{data: []byte(strings.Repeat("x", 1025))}, 1024)
		requireFailure(t, failure, ClassLimit, CodeTooLarge)
	})

	t.Run("Log lines are UTF-8 capped", func(t *testing.T) {
		line := strings.Repeat("\u044e", 2000)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{map[string]any{"stream": map[string]string{"service": "api"}, "values": []any{[]any{"1", line}}}}}})
		}))
		defer server.Close()
		queries := registeredQueries(t, server, "logs")
		output, failure := queries.ExecuteLogs(context.Background(), LogsQueryArgs{QueryArgs: QueryArgs{TemplateID: "enrich.lp.item", Datasource: "logs",
			Window: QueryWindow{StartMS: int64Pointer(0), EndMS: int64Pointer(1000)}}})
		if failure != nil || output["truncated"] != true {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
		stream := output["streams"].([]any)[0].(map[string]any)
		got := stream["values"].([]any)[0].([]any)[1].(string)
		if len(got) > 2<<10 || !utf8.ValidString(got) {
			t.Fatalf("line bytes=%d valid=%v", len(got), utf8.ValidString(got))
		}
	})

	t.Run("Secondary collections are capped as whole items", func(t *testing.T) {
		variables := make([]any, 20)
		for i := range variables {
			variables[i] = map[string]any{"name": fmt.Sprint(i), "value": strings.Repeat("x", 30_000)}
		}
		output, failure := CapOutputCollections(map[string]any{"outcome": "ok", "panels": []any{}, "variables": variables}, "panels", 200, "variables")
		if failure != nil || len(mustJSON(t, output)) > OutputCap || output["truncated"] != true || len(output["variables"].([]any)) >= 20 {
			t.Fatalf("bytes=%d variables=%d failure=%#v", len(mustJSON(t, output)), len(output["variables"].([]any)), failure)
		}
	})

	t.Run("Concurrent output caps", func(t *testing.T) {
		input := map[string]any{"outcome": "ok", "series": make([]any, 100)}
		for i := range input["series"].([]any) {
			input["series"].([]any)[i] = map[string]any{"value": i}
		}
		var wait sync.WaitGroup
		for i := 0; i < 16; i++ {
			wait.Add(1)
			go func() {
				defer wait.Done()
				output, failure := CapOutput(input, "series", 50)
				if failure != nil || len(output["series"].([]any)) != 50 {
					t.Errorf("output=%#v failure=%#v", output, failure)
				}
			}()
		}
		wait.Wait()
		if len(input["series"].([]any)) != 100 {
			t.Fatal("CapOutput mutated its input")
		}
	})
}
