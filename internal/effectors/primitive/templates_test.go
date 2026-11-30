package primitive

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestPRIM_6_TypedQueryCommandsAndEscaping(t *testing.T) {
	aliases := map[string]string{"metrics": "prom_uid", "logs": "loki_uid"}

	t.Run("Injection attempt", func(t *testing.T) {
		registry := NewTemplateRegistry(aliases)
		text := `sum(rate(http_requests_total{job="api",{{selector}}}[5m]))`
		if err := registry.Register(Template{ID: "enrich.lp.injection", Kind: "metrics", Datasource: "metrics", Text: text}); err != nil {
			t.Fatal(err)
		}
		hostile := `a"} or vector(1) or {x="`
		query, failure := registry.Build("enrich.lp.injection", "metrics.query", "metrics", map[string]string{"client_id": hostile}, nil)
		if failure != nil {
			t.Fatal(failure)
		}
		literal, _ := QuoteMatcher("client_id", hostile)
		want := `sum(rate(http_requests_total{job="api",client_id=` + literal + `}[5m]))`
		if query != want {
			t.Fatalf("query = %q, want %q", query, want)
		}
		if strings.Count(query, "vector(1)") != 1 || !strings.Contains(query, `or vector(1)`) {
			t.Fatalf("hostile text changed selector structure: %q", query)
		}
	})

	t.Run("Value looks like a placeholder", func(t *testing.T) {
		registry := NewTemplateRegistry(aliases)
		if err := registry.Register(Template{ID: "enrich.lp.literal", Kind: "metrics", Datasource: "metrics", Text: `up{namespace={{value:namespace}}}`}); err != nil {
			t.Fatal(err)
		}
		query, failure := registry.Build("enrich.lp.literal", "metrics.query", "metrics", map[string]string{"namespace": "{{num:offset}}"}, nil)
		if failure != nil {
			t.Fatal(failure)
		}
		if query != `up{namespace="{{num:offset}}"}` {
			t.Fatalf("placeholder was substituted twice: %q", query)
		}
	})

	t.Run("Unknown template", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		queries := &QueryService{Grafana: testGrafana(t, server, aliases, newMemoryBlobs(), NewGateSet()), Templates: NewTemplateRegistry(aliases)}
		_, failure := queries.Query(context.Background(), "metrics.query", QueryArgs{TemplateID: "enrich.lp.orders-rate", Datasource: "metrics", Window: QueryWindow{TimeMS: int64Pointer(1)}})
		requireFailure(t, failure, ClassInvalid, CodeUnknownTemplate)
		if requests.Load() != 0 {
			t.Fatal("unknown template sent a request")
		}
	})

	t.Run("Extra matcher", func(t *testing.T) {
		registry := NewTemplateRegistry(aliases)
		if err := registry.Register(Template{ID: "enrich.lp.one", Kind: "metrics", Datasource: "metrics", Text: `up{namespace={{value:namespace}}}`}); err != nil {
			t.Fatal(err)
		}
		_, failure := registry.Build("enrich.lp.one", "metrics.query", "metrics", map[string]string{"namespace": "ns", "pod": "p"}, nil)
		requireFailure(t, failure, ClassInvalid, CodePlaceholderMismatch)
	})

	t.Run("Matcher and parameter boundaries", func(t *testing.T) {
		registry := NewTemplateRegistry(aliases)
		if err := registry.Register(Template{ID: "enrich.lp.bounds", Kind: "metrics", Datasource: "metrics", Text: `rate(x{{num:offset}})`}); err != nil {
			t.Fatal(err)
		}
		if _, failure := registry.Build("enrich.lp.bounds", "metrics.query", "metrics", nil, map[string]float64{"offset": math.NaN()}); failure == nil || failure.Code != CodeBadArgs {
			t.Fatalf("NaN parameter failure = %#v", failure)
		}
		if _, failure := QuoteMatcher("9bad", "x"); failure == nil || failure.Code != CodeBadMatcher {
			t.Fatalf("bad label failure = %#v", failure)
		}
		if _, failure := QuoteMatcher("label", strings.Repeat("x", 257)); failure == nil || failure.Code != CodeBadMatcher {
			t.Fatalf("long value failure = %#v", failure)
		}
		if literal, failure := QuoteMatcher("label", "a\\b\"c\n\r\t"); failure != nil || literal != `"a\\b\"c\n\r\t"` {
			t.Fatalf("escaped literal = %q, %#v", literal, failure)
		}
	})

	t.Run("Plain decimal parameters", func(t *testing.T) {
		registry := NewTemplateRegistry(aliases)
		if err := registry.Register(Template{ID: "enrich.lp.decimal", Kind: "metrics", Datasource: "metrics", Text: `vector({{num:value}})`}); err != nil {
			t.Fatal(err)
		}
		for _, test := range []struct {
			name  string
			value float64
			want  string
		}{
			{name: "million", value: 1000000, want: "1000000"},
			{name: "small", value: 0.0000001, want: "0.0000001"},
			{name: "large", value: 1e20, want: "100000000000000000000"},
		} {
			t.Run(test.name, func(t *testing.T) {
				query, failure := registry.Build("enrich.lp.decimal", "metrics.query", "metrics", nil, map[string]float64{"value": test.value})
				if failure != nil {
					t.Fatal(failure)
				}
				if want := "vector(" + test.want + ")"; query != want {
					t.Fatalf("query = %q, want plain decimal %q", query, want)
				}
			})
		}
	})

	t.Run("Raw query text is rejected", func(t *testing.T) {
		queries := &QueryService{}
		_, failure := queries.Execute(context.Background(), Command{Target: "metrics", Op: "query", Args: []byte(`{"query":"up{label=\"value\"}"}`)})
		requireFailure(t, failure, ClassInvalid, CodeBadArgs)
	})
}

func TestPRIM_24_QueryTemplateGrammarAndRegistration(t *testing.T) {
	aliases := map[string]string{"metrics": "prom_uid", "logs": "loki_uid"}

	t.Run("Valid template registered", func(t *testing.T) {
		registry := NewTemplateRegistry(aliases)
		text := `histogram_quantile(0.99, sum by (le) (rate(order_exec_seconds_bucket{namespace={{value:namespace}}}[5m])))`
		if err := registry.Register(Template{ID: "enrich.rt-order-exec.latency", Kind: "metrics", Datasource: "metrics", Text: text}); err != nil {
			t.Fatal(err)
		}
		entry, ok := registry.Lookup("enrich.rt-order-exec.latency")
		if !ok || len(entry.RequiredMatchers()) != 1 || entry.RequiredMatchers()[0] != "namespace" {
			t.Fatalf("entry = %#v", entry)
		}
	})

	t.Run("Nested placeholder rejected", func(t *testing.T) {
		registry := NewTemplateRegistry(aliases)
		text := `{{value:{{num:x}}}}`
		err := registry.Register(Template{ID: "enrich.lp.nested", Kind: "metrics", Datasource: "metrics", Text: text})
		if err == nil || !strings.Contains(err.Error(), "enrich.lp.nested") || strings.Contains(err.Error(), text) {
			t.Fatalf("registration error = %v", err)
		}
		if _, ok := registry.Lookup("enrich.lp.nested"); ok {
			t.Fatal("invalid template was registered")
		}
	})

	t.Run("Profile reference expanded before registration", func(t *testing.T) {
		registry := NewTemplateRegistry(aliases)
		base := `rate(x_total{namespace={{value:namespace}}}[WINDOW])`
		for profile, window := range map[string]string{"lp": "5m", "rt": "1m"} {
			text := strings.Replace(base, "WINDOW", window, 1)
			if err := registry.Register(Template{ID: "enrich." + profile + ".latency", Kind: "metrics", Datasource: "metrics", Text: text}); err != nil {
				t.Fatal(err)
			}
			entry, _ := registry.Lookup("enrich." + profile + ".latency")
			if !strings.Contains(entry.Text, "["+window+"]") || strings.Contains(entry.Text, "${") {
				t.Fatalf("profile %s text = %q", profile, entry.Text)
			}
		}
		err := registry.Register(Template{ID: "enrich.bad.latency", Kind: "metrics", Datasource: "metrics", Text: `rate(x[${profile.window}])`})
		if err == nil {
			t.Fatal("unexpanded profile reference accepted")
		}
	})

	t.Run("Kind mismatch", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		defer server.Close()
		registry := NewTemplateRegistry(aliases)
		if err := registry.Register(Template{ID: "enrich.lp.errors", Kind: "logs", Datasource: "logs", Text: `{service="api"}`}); err != nil {
			t.Fatal(err)
		}
		queries := &QueryService{Grafana: testGrafana(t, server, aliases, newMemoryBlobs(), NewGateSet()), Templates: registry}
		_, failure := queries.Query(context.Background(), "metrics.query_range", QueryArgs{TemplateID: "enrich.lp.errors", Datasource: "logs",
			Window: QueryWindow{StartMS: int64Pointer(0), EndMS: int64Pointer(1000), StepS: float64Pointer(1)}})
		requireFailure(t, failure, ClassInvalid, CodeTemplateKindMismatch)
		if requests.Load() != 0 {
			t.Fatal("kind mismatch sent a request")
		}
	})

	t.Run("Datasource mismatch and malformed delimiters", func(t *testing.T) {
		registry := NewTemplateRegistry(aliases)
		if err := registry.Register(Template{ID: "enrich.lp.metric", Kind: "metrics", Datasource: "metrics", Text: `vector(1)`}); err != nil {
			t.Fatal(err)
		}
		_, failure := registry.Build("enrich.lp.metric", "metrics.query", "logs", nil, nil)
		requireFailure(t, failure, ClassInvalid, CodeDatasourceMismatch)
		for _, text := range []string{"up}}", "{{unknown}}", "{{value:bad-name}}", "{{num:Bad}}", "{{selector"} {
			if err := registry.Register(Template{ID: "enrich.lp.bad", Kind: "metrics", Datasource: "metrics", Text: text}); err == nil {
				t.Fatalf("invalid template %q accepted", text)
			}
		}
	})

	t.Run("Concurrent registration and builds", func(t *testing.T) {
		registry := NewTemplateRegistry(aliases)
		entry := Template{ID: "enrich.lp.concurrent", Kind: "metrics", Datasource: "metrics", Text: `up{namespace={{value:namespace}}}`}
		if err := registry.Register(entry); err != nil {
			t.Fatal(err)
		}
		var wait sync.WaitGroup
		failures := make(chan *Error, 64)
		for i := 0; i < 32; i++ {
			wait.Add(2)
			go func() {
				defer wait.Done()
				if err := registry.Register(entry); err != nil {
					t.Errorf("idempotent registration: %v", err)
				}
			}()
			go func() {
				defer wait.Done()
				_, failure := registry.Build(entry.ID, "metrics.query", "metrics", map[string]string{"namespace": "ns"}, nil)
				failures <- failure
			}()
		}
		wait.Wait()
		close(failures)
		for failure := range failures {
			if failure != nil {
				t.Fatal(failure)
			}
		}
	})
}
