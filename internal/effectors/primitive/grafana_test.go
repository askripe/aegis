package primitive

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPRIM_4_DataOutcomesAreNotErrors(t *testing.T) {
	t.Run("No series", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{}}})
		}))
		defer server.Close()
		aliases := map[string]string{"metrics": "prom_uid"}
		templates := NewTemplateRegistry(aliases)
		if err := templates.Register(Template{ID: "enrich.lp.empty", Kind: "metrics", Datasource: "metrics", Text: "vector(1)"}); err != nil {
			t.Fatal(err)
		}
		queries := &QueryService{Grafana: testGrafana(t, server, aliases, newMemoryBlobs(), NewGateSet()), Templates: templates}
		output, failure := queries.Query(context.Background(), "metrics.query", QueryArgs{TemplateID: "enrich.lp.empty", Datasource: "metrics", Window: QueryWindow{TimeMS: int64Pointer(1)}})
		if failure != nil || output["outcome"] != "empty" {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
		if _, retry := retryDelay(failure, 1, grafanaRetry, time.Time{}); retry {
			t.Fatal("empty data outcome was retried")
		}
	})

	t.Run("Absent dashboard", func(t *testing.T) {
		server := httptest.NewServer(http.NotFoundHandler())
		defer server.Close()
		output, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Dashboard(context.Background(), "cbridge-v2-gone")
		if failure != nil || output["outcome"] != "not_found" {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
	})

	t.Run("Search and proxy 404 are preconditions", func(t *testing.T) {
		server := httptest.NewServer(http.NotFoundHandler())
		defer server.Close()
		grafana := testGrafana(t, server, map[string]string{"metrics": "prom_uid"}, newMemoryBlobs(), NewGateSet())
		_, failure := grafana.Search(context.Background(), SearchArgs{})
		requireFailure(t, failure, ClassPrecondition, CodeUnsupportedAPI)
		aliases := map[string]string{"metrics": "prom_uid"}
		templates := NewTemplateRegistry(aliases)
		if err := templates.Register(Template{ID: "enrich.lp.metric", Kind: "metrics", Datasource: "metrics", Text: "vector(1)"}); err != nil {
			t.Fatal(err)
		}
		queries := &QueryService{Grafana: grafana, Templates: templates}
		_, failure = queries.Query(context.Background(), "metrics.query", QueryArgs{TemplateID: "enrich.lp.metric", Datasource: "metrics", Window: QueryWindow{TimeMS: int64Pointer(1)}})
		requireFailure(t, failure, ClassPrecondition, CodeUnsupportedDS)
	})
}

func TestPRIM_5_GrafanaGETOnlyRouteAllowlist(t *testing.T) {
	t.Run("Redirect", func(t *testing.T) {
		var loginCalls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/login" {
				loginCalls.Add(1)
				return
			}
			http.Redirect(w, r, "/login", http.StatusFound)
		}))
		defer server.Close()
		_, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Search(context.Background(), SearchArgs{})
		requireFailure(t, failure, ClassUnauthorized, CodeRedirect)
		if loginCalls.Load() != 0 {
			t.Fatal("redirect target was followed")
		}
	})

	t.Run("Datasource not allowlisted", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		aliases := map[string]string{"metrics": "prom_uid"}
		templates := NewTemplateRegistry(aliases)
		if err := templates.Register(Template{ID: "enrich.lp.metric", Kind: "metrics", Datasource: "metrics", Text: "vector(1)"}); err != nil {
			t.Fatal(err)
		}
		queries := &QueryService{Grafana: testGrafana(t, server, aliases, newMemoryBlobs(), NewGateSet()), Templates: templates}
		_, failure := queries.Query(context.Background(), "metrics.query", QueryArgs{TemplateID: "enrich.lp.metric", Datasource: "billing", Window: QueryWindow{TimeMS: int64Pointer(1)}})
		requireFailure(t, failure, ClassPrecondition, CodeUnknownDatasource)
		if requests.Load() != 0 {
			t.Fatal("unconfigured alias sent a request")
		}
	})

	t.Run("Unsafe routes and methods never reach transport", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		client := testHTTPClient(t, server, nil, true)
		for _, request := range []HTTPRequest{
			{Method: http.MethodPost, Path: "/api/search"},
			{Method: http.MethodGet, Path: "/api/admin/settings"},
			{Method: http.MethodGet, Path: "/api/dashboards/uid/../admin"},
			{Method: http.MethodGet, Path: "/api/dashboards/uid/%2e%2e"},
			{Method: http.MethodGet, Path: "/api//search"},
		} {
			_, failure := client.Do(context.Background(), request, GrafanaJSONCap, time.Second)
			requireFailure(t, failure, ClassInvalid, CodeBadArgs)
		}
		if requests.Load() != 0 {
			t.Fatalf("unsafe routes sent %d requests", requests.Load())
		}
	})

	t.Run("Final URL origin is enforced", func(t *testing.T) {
		client, err := NewHTTPClient(HTTPConfig{BaseURL: "http://127.0.0.1:1", GrafanaOnly: true,
			Client: &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("[]")), Header: make(http.Header),
					Request: &http.Request{Method: http.MethodGet, URL: &url.URL{Scheme: "http", Host: "example.invalid"}}}, nil
			})}})
		if err != nil {
			t.Fatal(err)
		}
		_, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/api/search"}, GrafanaJSONCap, time.Second)
		requireFailure(t, failure, ClassUnauthorized, CodeRedirect)
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func TestPRIM_7_GrafanaSearch(t *testing.T) {
	t.Run("Search by uid", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/api/search" || r.URL.Query().Get("type") != "dash-db" || r.URL.Query().Get("dashboardUIDs") != "cbridge-v2-orders" {
				t.Errorf("unexpected request: %s %s", r.Method, r.URL.String())
			}
			writeJSON(t, w, []map[string]any{{"uid": "cbridge-v2-orders", "title": "Orders", "folderUid": "folder-1", "tags": []string{"sre"}}})
		}))
		defer server.Close()
		output, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Search(context.Background(), SearchArgs{DashboardUIDs: []string{"cbridge-v2-orders"}})
		if failure != nil || output["outcome"] != "ok" {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
		items := output["items"].([]any)
		if len(items) != 1 || items[0].(map[string]any)["uid"] != "cbridge-v2-orders" || items[0].(map[string]any)["folder_uid"] != "folder-1" {
			t.Fatalf("items = %#v", items)
		}
	})

	t.Run("Limit too high", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		_, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Search(context.Background(), SearchArgs{Limit: 101})
		requireFailure(t, failure, ClassInvalid, CodeBadLimit)
		if requests.Load() != 0 {
			t.Fatal("invalid limit sent a request")
		}
	})

	t.Run("Empty search", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { writeJSON(t, w, []any{}) }))
		defer server.Close()
		output, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Search(context.Background(), SearchArgs{})
		if failure != nil || output["outcome"] != "empty" {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
	})
}

func TestPRIM_8_ProjectedDashboardRead(t *testing.T) {
	t.Run("Nested panel", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"dashboard": map[string]any{"uid": "dash", "version": 3, "title": "Orders", "collapsed": true,
				"panels": []any{map[string]any{"id": 1, "title": "Latency row", "type": "row", "collapsed": true,
					"panels": []any{map[string]any{"id": 9, "title": "P99", "type": "timeseries"}}}},
				"templating": map[string]any{"list": []any{}}, "raw_secret": "not projected"}})
		}))
		defer server.Close()
		output, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Dashboard(context.Background(), "dash")
		if failure != nil {
			t.Fatal(failure)
		}
		panels := output["panels"].([]any)
		if len(panels) != 2 || panels[1].(map[string]any)["row_title"] != "Latency row" {
			t.Fatalf("panels = %#v", panels)
		}
		if strings.Contains(string(mustJSON(t, output)), "raw_secret") {
			t.Fatal("raw dashboard JSON was returned")
		}
	})

	// F-570: panels under an expanded row are its top-level siblings; each
	// carries the enclosing row title until the next row, panels above the
	// first row carry none, and a collapsed row still nests its panels.
	t.Run("Panel under an expanded row", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"dashboard": map[string]any{"uid": "dash", "version": 3, "title": "Service",
				"panels": []any{
					map[string]any{"id": 1, "title": "Summary", "type": "stat"},
					map[string]any{"id": 2, "title": "Traffic", "type": "row", "collapsed": false, "panels": []any{}},
					map[string]any{"id": 3, "title": "RPS", "type": "timeseries"},
					map[string]any{"id": 4, "title": "Errors", "type": "timeseries"},
					map[string]any{"id": 5, "title": "Latency", "type": "row", "collapsed": true,
						"panels": []any{map[string]any{"id": 6, "title": "P99", "type": "timeseries"}}},
					map[string]any{"id": 7, "title": "Saturation", "type": "row", "collapsed": false, "panels": []any{}},
					map[string]any{"id": 8, "title": "CPU", "type": "timeseries"},
				},
				"templating": map[string]any{"list": []any{}}}})
		}))
		defer server.Close()
		output, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Dashboard(context.Background(), "dash")
		if failure != nil {
			t.Fatal(failure)
		}
		want := map[float64]string{1: "", 2: "Traffic", 3: "Traffic", 4: "Traffic", 5: "Latency", 6: "Latency", 7: "Saturation", 8: "Saturation"}
		panels := output["panels"].([]any)
		if len(panels) != len(want) {
			t.Fatalf("panels = %#v", panels)
		}
		for _, raw := range panels {
			panel := raw.(map[string]any)
			title, _ := panel["row_title"].(string)
			if expected, ok := want[panel["id"].(float64)]; !ok || title != expected {
				t.Fatalf("panel %v row_title = %q, want %q (panels %#v)", panel["id"], title, expected, panels)
			}
		}
	})

	t.Run("Options truncated", func(t *testing.T) {
		options := make([]any, 120)
		for i := range options {
			options[i] = map[string]any{"text": i, "value": i}
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"dashboard": map[string]any{"uid": "dash", "version": 1, "title": "t", "panels": []any{},
				"templating": map[string]any{"list": []any{map[string]any{"name": "namespace", "current": map[string]any{"value": "prod"}, "options": options}}}}})
		}))
		defer server.Close()
		output, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Dashboard(context.Background(), "dash")
		if failure != nil {
			t.Fatal(failure)
		}
		variable := output["variables"].([]any)[0].(map[string]any)
		if len(variable["options"].([]any)) != 50 || variable["truncated"] != true || variable["options"].([]any)[49] != float64(49) {
			t.Fatalf("variable = %#v", variable)
		}
	})

	t.Run("Schema v2 dashboard", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"dashboard": map[string]any{"spec": map[string]any{"panels": []any{}}}})
		}))
		defer server.Close()
		_, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Dashboard(context.Background(), "dash")
		requireFailure(t, failure, ClassPrecondition, CodeUnsupportedSchema)
	})

	t.Run("Missing legacy panels is unsupported", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, map[string]any{"dashboard": map[string]any{"uid": "dash"}})
		}))
		defer server.Close()
		_, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Dashboard(context.Background(), "dash")
		requireFailure(t, failure, ClassPrecondition, CodeUnsupportedSchema)
	})
}

func TestPRIM_9_PanelRenderThroughExternalRenderer(t *testing.T) {
	baseArgs := RenderArgs{UID: "dash", PanelID: 4, FromMS: 1700000000000, ToMS: 1700000060000, Size: "m", Theme: "light", Vars: map[string]string{"z": "last", "a": "first"}}

	t.Run("Canonical argument identity", func(t *testing.T) {
		nilVars := baseArgs
		nilVars.Vars = nil
		emptyVars := baseArgs
		emptyVars.Vars = map[string]string{}
		first, failure := RenderObjectName(nilVars, 0, 1)
		if failure != nil {
			t.Fatal(failure)
		}
		second, failure := RenderObjectName(emptyVars, 1, 1)
		if failure != nil || first != second {
			t.Fatalf("canonical names differ: %q %q (%#v)", first, second, failure)
		}
		decoded, failure := DecodeRenderArgs([]byte(`{"uid":"dash","panel_id":"panel-4","from_ms":1,"to_ms":2,"size":"s","theme":"light"}`))
		if failure != nil {
			t.Fatal(failure)
		}
		if _, _, failure := validateRender(decoded); failure == nil || failure.Code != CodeBadPanelID {
			t.Fatalf("decoded panel failure = %#v", failure)
		}
	})

	t.Run("Panel ID precision above float53", func(t *testing.T) {
		decoded, failure := DecodeRenderArgs([]byte(`{"uid":"dash","panel_id":9007199254740993,"from_ms":1,"to_ms":2,"size":"s","theme":"light"}`))
		if failure != nil {
			t.Fatal(failure)
		}
		panelID, _, failure := validateRender(decoded)
		if failure != nil {
			t.Fatal(failure)
		}
		if int64(panelID) != 9007199254740993 {
			t.Fatalf("panel ID = %d, want exact JSON integer", panelID)
		}
	})

	t.Run("No renderer", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(404) }))
		defer server.Close()
		blobs := newMemoryBlobs()
		_, failure := testGrafana(t, server, nil, blobs, NewGateSet()).Render(context.Background(), baseArgs)
		requireFailure(t, failure, ClassPrecondition, CodeRendererUnavailable)
		if blobs.putCount() != 0 {
			t.Fatal("renderer failure stored an object")
		}
	})

	// F-571: the renderer-unavailable page answered with status 200 is
	// identified by the renderer check and finishes precondition, not bad_answer.
	t.Run("Renderer page answered 200", func(t *testing.T) {
		for _, body := range []string{
			"<html><body>Image renderer plugin not found</body></html>",
			"<html><body>Rendering failed: renderer unavailable</body></html>",
			"<html><body>The image renderer is not enabled</body></html>",
		} {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				_, _ = w.Write([]byte(body))
			}))
			blobs := newMemoryBlobs()
			_, failure := testGrafana(t, server, nil, blobs, NewGateSet()).Render(context.Background(), baseArgs)
			server.Close()
			requireFailure(t, failure, ClassPrecondition, CodeRendererUnavailable)
			if blobs.putCount() != 0 {
				t.Fatal("renderer page stored an object")
			}
			if _, retry := retryDelay(failure, 1, grafanaRetry, testNow.Add(time.Hour)); retry {
				t.Fatal("precondition renderer_unavailable was retried")
			}
		}
	})

	// F-576: a 5xx render answer is not renderer-unavailable; the render's own
	// call classifies it as a retryable transient failure.
	t.Run("Renderer 5xx is transient", func(t *testing.T) {
		for _, status := range []int{http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
			blobs := newMemoryBlobs()
			_, failure := testGrafana(t, server, nil, blobs, NewGateSet()).Render(context.Background(), baseArgs)
			server.Close()
			requireFailure(t, failure, ClassTransient, CodeHTTP5xx)
			if blobs.putCount() != 0 {
				t.Fatalf("%d answer stored an object", status)
			}
			if RendererUnavailable(&HTTPResponse{Status: status, Header: make(http.Header)}) {
				t.Fatalf("%d identified as renderer-unavailable", status)
			}
		}
	})

	t.Run("Not a PNG", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte("<html>login</html>"))
		}))
		defer server.Close()
		blobs := newMemoryBlobs()
		_, failure := testGrafana(t, server, nil, blobs, NewGateSet()).Render(context.Background(), baseArgs)
		requireFailure(t, failure, ClassTransient, CodeBadAnswer)
		if blobs.putCount() != 0 {
			t.Fatal("non-PNG answer was stored")
		}
		if _, retry := retryDelay(failure, 1, grafanaRetry, testNow.Add(time.Hour)); !retry {
			t.Fatal("transient bad_answer was not retryable")
		}
	})

	t.Run("Non-200 2xx PNG is rejected", func(t *testing.T) {
		picture := makePNG(t, 1000, 500)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "image/png")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write(picture)
		}))
		defer server.Close()
		blobs := newMemoryBlobs()
		_, failure := testGrafana(t, server, nil, blobs, NewGateSet()).Render(context.Background(), baseArgs)
		requireFailure(t, failure, ClassTransient, CodeBadAnswer)
		if blobs.putCount() != 0 {
			t.Fatal("201 render answer was stored")
		}
	})

	t.Run("Scale factor", func(t *testing.T) {
		picture := makePNG(t, 2000, 1000)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			query := r.URL.Query()
			if r.Method != http.MethodGet || r.URL.Path != "/render/d-solo/dash/_" || query.Get("panelId") != "4" || query.Get("width") != "2000" || query.Get("height") != "1000" || query.Get("tz") != "UTC" || query.Get("timeout") != "20" {
				t.Errorf("render request = %s %s", r.Method, r.URL.String())
			}
			if query.Get("var-a") != "first" || query.Get("var-z") != "last" || !strings.Contains(r.URL.RawQuery, "var-a=first&var-z=last") {
				t.Errorf("variables are not encoded/sorted: %s", r.URL.RawQuery)
			}
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(picture)
		}))
		defer server.Close()
		blobs := newMemoryBlobs()
		grafana := testGrafana(t, server, nil, blobs, NewGateSet())
		grafana.RenderScale = 2
		output, failure := grafana.Render(context.Background(), baseArgs)
		if failure != nil || output["width"] != 2000 || output["height"] != 1000 {
			t.Fatalf("output=%#v failure=%#v", output, failure)
		}
		reference := output["blob"].(BlobRef)
		if reference.ContentType != "image/png" || reference.Size != int64(len(picture)) || blobs.putCount() != 1 {
			t.Fatalf("blob = %#v puts=%d", reference, blobs.putCount())
		}
		if bytes.Contains(mustJSON(t, output), picture) {
			t.Fatal("image bytes appeared in output")
		}
	})

	t.Run("Render reused", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		blobs := newMemoryBlobs()
		name, failure := RenderObjectName(baseArgs, 1, 1)
		if failure != nil {
			t.Fatal(failure)
		}
		picture := makePNG(t, 1000, 500)
		blobs.add(MakeBlobRef(BlobBucket, name, "image/png", picture), picture)
		output, failure := testGrafana(t, server, nil, blobs, NewGateSet()).Render(context.Background(), baseArgs)
		if failure != nil || output["outcome"] != "ok" || requests.Load() != 0 || blobs.putCount() != 0 {
			t.Fatalf("output=%#v failure=%#v requests=%d puts=%d", output, failure, requests.Load(), blobs.putCount())
		}
	})

	t.Run("Non-integer panel id", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		args := baseArgs
		args.PanelID = "panel-4"
		_, failure := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet()).Render(context.Background(), args)
		requireFailure(t, failure, ClassInvalid, CodeBadPanelID)
		if requests.Load() != 0 {
			t.Fatal("invalid panel id sent a request")
		}
	})

	t.Run("Window vars and dimension boundaries", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(makePNG(t, 800, 400))
		}))
		defer server.Close()
		grafana := testGrafana(t, server, nil, newMemoryBlobs(), NewGateSet())
		args := baseArgs
		args.Size = "s"
		args.ToMS = args.FromMS + 31*24*time.Hour.Milliseconds() + 1
		_, failure := grafana.Render(context.Background(), args)
		requireFailure(t, failure, ClassInvalid, CodeBadWindow)
		args = baseArgs
		args.Size = "s"
		args.Vars = map[string]string{"bad-name": "x"}
		_, failure = grafana.Render(context.Background(), args)
		requireFailure(t, failure, ClassInvalid, CodeBadVars)
		args = baseArgs
		_, failure = grafana.Render(context.Background(), args)
		requireFailure(t, failure, ClassTransient, CodeBadAnswer)
	})
}
