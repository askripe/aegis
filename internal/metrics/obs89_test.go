package metrics

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestOBS8MetricsEndpointPerProcess(t *testing.T) {
	registry := newTestRegistry(t, 0,
		Build{Kind: "ingress", Version: "2.0.0"},
		Build{Kind: "host", Version: "2.0.0"},
		Build{Kind: "effector", Version: "2.0.0"},
	)
	ready := true
	handler := adminHandler(t, registry, &ready, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"registry":"ok"}`))
	}))
	response := requestAdmin(t, handler, http.MethodGet, "/metrics")
	if response.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d: %s", response.Code, response.Body.String())
	}
	if contentType := response.Header().Get("Content-Type"); !strings.HasPrefix(contentType, "text/plain; version=0.0.4") {
		t.Fatalf("metrics Content-Type = %q", contentType)
	}
	body := response.Body.String()
	for _, fragment := range []string{
		`aegis_build_info{kind="ingress",version="2.0.0"} 1`,
		`aegis_build_info{kind="host",version="2.0.0"} 1`,
		`aegis_build_info{kind="effector",version="2.0.0"} 1`,
		"go_goroutines", "process_cpu_seconds_total",
	} {
		if !strings.Contains(body, fragment) {
			t.Errorf("metrics body lacks %q", fragment)
		}
	}

	t.Run("hook route does not expose metrics", func(t *testing.T) {
		hook := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.EscapedPath() != "/v1/alertmanager" || r.Method != http.MethodPost {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		if got := requestAdmin(t, hook, http.MethodGet, "/metrics"); got.Code != http.StatusNotFound {
			t.Fatalf("hook listener /metrics = %d, want 404", got.Code)
		}
		if got := requestAdmin(t, handler, http.MethodGet, "/metrics"); got.Code != http.StatusOK {
			t.Fatalf("admin listener /metrics = %d, want 200", got.Code)
		}
	})

	t.Run("health and host registry", func(t *testing.T) {
		ready = false
		if got := requestAdmin(t, handler, http.MethodGet, "/readyz"); got.Code != http.StatusServiceUnavailable {
			t.Fatalf("not-ready response = %d", got.Code)
		}
		ready = true
		if got := requestAdmin(t, handler, http.MethodGet, "/readyz"); got.Code != http.StatusOK {
			t.Fatalf("ready response = %d", got.Code)
		}
		if got := requestAdmin(t, handler, http.MethodGet, "/livez"); got.Code != http.StatusOK {
			t.Fatalf("live response = %d", got.Code)
		}
		if got := requestAdmin(t, handler, http.MethodGet, "/v1/registry"); got.Code != http.StatusOK || got.Body.String() != `{"registry":"ok"}` {
			t.Fatalf("host registry = %d %q", got.Code, got.Body.String())
		}
		effectorHandler := adminHandler(t, registry, &ready, nil)
		if got := requestAdmin(t, effectorHandler, http.MethodGet, "/v1/registry"); got.Code != http.StatusNotFound {
			t.Fatalf("effector registry = %d, want 404", got.Code)
		}
		if got := requestAdmin(t, effectorHandler, http.MethodPost, "/v1/alertmanager"); got.Code != http.StatusNotFound {
			t.Fatalf("host/effector hook route = %d, want 404", got.Code)
		}
	})

	t.Run("exact paths and methods", func(t *testing.T) {
		for _, path := range []string{"//metrics", "/metrics/", "/%6detrics", "/v1/registry/"} {
			if got := requestAdmin(t, handler, http.MethodGet, path); got.Code != http.StatusNotFound {
				t.Errorf("GET %s = %d, want 404", path, got.Code)
			}
		}
		response := requestAdmin(t, handler, http.MethodPost, "/metrics")
		if response.Code != http.StatusMethodNotAllowed || response.Header().Get("Allow") != http.MethodGet {
			t.Fatalf("POST /metrics = %d, Allow %q", response.Code, response.Header().Get("Allow"))
		}
	})
}

func TestOBS9LatencyMetrics(t *testing.T) {
	registry := newTestRegistry(t, 0)
	for _, name := range []string{IngressRequestDuration, HookAge, HookFinal, QueueWait, TransitionDuration, EffectorOpDuration, UpstreamRequestDuration} {
		if !recordSample(t, registry, name) {
			t.Errorf("could not record %s", name)
		}
	}
	handler := adminHandler(t, registry, nil, nil)
	for _, name := range []string{IngressRequestDuration, HookAge, HookFinal, QueueWait, TransitionDuration, EffectorOpDuration, UpstreamRequestDuration, LimiterWait} {
		if name == LimiterWait && !recordSample(t, registry, name) {
			t.Fatalf("could not record %s", name)
		}
		families := scrapeFamilies(t, handler)
		family := families[name]
		if family == nil || len(family.Metric) != 1 || family.Metric[0].Histogram == nil {
			t.Fatalf("%s is not a populated histogram", name)
		}
		buckets := family.Metric[0].Histogram.Bucket
		want := []float64{0.005, 0.025, 0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800}
		if len(buckets) != len(want)+1 || !math.IsInf(buckets[len(buckets)-1].GetUpperBound(), 1) {
			t.Fatalf("%s buckets = %v, want 14 finite boundaries followed by +Inf", name, buckets)
		}
		for i, upperBound := range want {
			if bucket := buckets[i]; bucket.GetUpperBound() != upperBound {
				t.Errorf("%s bucket %d = %g, want %g", name, i, bucket.GetUpperBound(), upperBound)
			}
		}
	}

	t.Run("four second upstream occupies five second bucket", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		if !registry.ObserveUpstream("youtrack", "comment", 201, nil, 4*time.Second) {
			t.Fatal("ObserveUpstream failed")
		}
		family := gatherFamilies(t, registry)[UpstreamRequestDuration]
		if family == nil || len(family.Metric) != 1 {
			t.Fatal("upstream histogram missing")
		}
		for _, bucket := range family.Metric[0].Histogram.Bucket {
			switch bucket.GetUpperBound() {
			case 2.5:
				if bucket.GetCumulativeCount() != 0 {
					t.Errorf("4s observation appeared at or below 2.5s")
				}
			case 5:
				if bucket.GetCumulativeCount() != 1 {
					t.Errorf("4s observation did not appear in 5s bucket")
				}
			}
		}
	})

	t.Run("hook and first-delivery timestamps", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		if !registry.ObserveHookAge("host", "link", 1000, 4500) || !registry.ObserveHookFinal("alertmanager", "link", 1000, 6500) {
			t.Fatal("hook observations failed")
		}
		published := time.Unix(100, 0)
		firstDelivery := published.Add(3500 * time.Millisecond)
		if !registry.ObserveQueueWait("host", "proc-link", published, firstDelivery) {
			t.Fatal("queue observation failed")
		}
		families := gatherFamilies(t, registry)
		if got := families[HookAge].Metric[0].Histogram.GetSampleSum(); got != 3.5 {
			t.Errorf("hook age sum = %g, want 3.5", got)
		}
		if got := families[HookFinal].Metric[0].Histogram.GetSampleSum(); got != 5.5 {
			t.Errorf("hook final sum = %g, want 5.5", got)
		}
		if got := families[QueueWait].Metric[0].Histogram.GetSampleSum(); got != 3.5 {
			t.Errorf("queue wait sum = %g, want 3.5", got)
		}
		if !registry.ObserveHookAge("host", "link", 5000, 1000) {
			t.Fatal("clock-skew observation was rejected")
		}
		families = gatherFamilies(t, registry)
		if got := families[HookAge].Metric[0].Histogram.GetSampleSum(); got != 3.5 {
			t.Errorf("negative age was not clamped: %g", got)
		}
		if got := families[HookAge].Metric[0].Histogram.GetSampleCount(); got != 2 {
			t.Errorf("clamped age sample count = %d, want 2", got)
		}
	})

	t.Run("upstream status classes", func(t *testing.T) {
		for _, tc := range []struct {
			status int
			err    error
			want   string
		}{
			{200, nil, "2xx"}, {302, nil, "3xx"}, {400, nil, "4xx"}, {429, nil, "429"},
			{500, nil, "5xx"}, {0, errors.New("connect"), "error"}, {0, context.DeadlineExceeded, "timeout"}, {99, nil, "error"},
		} {
			if got := UpstreamStatusClass(tc.status, tc.err); got != tc.want {
				t.Errorf("UpstreamStatusClass(%d, %v) = %q, want %q", tc.status, tc.err, got, tc.want)
			}
		}
	})
}
