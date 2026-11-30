package metrics

import (
	"net/http"
	"strings"
	"testing"
)

// TestIF19AdminRouting covers the admin router every role process serves on
// admin.listen (IF-19): exact escaped paths, GET only, 405 with Allow: GET for
// another method on an admin route, 404 for every other path, and
// /v1/registry only when a host passes its registry view.
func TestIF19AdminRouting(t *testing.T) {
	registry := newTestRegistry(t, 0, Build{Kind: "host", Version: "2.0.0"})
	ready := false
	view := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"youtrack.create_issue":{"state":"available"}}`))
	})
	hostAdmin := adminHandler(t, registry, &ready, view)

	t.Run("host_admin_endpoints_and_readiness", func(t *testing.T) {
		ready = false
		if got := requestAdmin(t, hostAdmin, http.MethodGet, "/readyz"); got.Code != http.StatusServiceUnavailable {
			t.Fatalf("not-ready GET /readyz = %d, want 503", got.Code)
		}
		ready = true
		if got := requestAdmin(t, hostAdmin, http.MethodGet, "/readyz"); got.Code != http.StatusOK {
			t.Fatalf("ready GET /readyz = %d, want 200", got.Code)
		}
		if got := requestAdmin(t, hostAdmin, http.MethodGet, "/livez"); got.Code != http.StatusOK {
			t.Fatalf("GET /livez = %d, want 200", got.Code)
		}
		metrics := requestAdmin(t, hostAdmin, http.MethodGet, "/metrics")
		if metrics.Code != http.StatusOK || !strings.Contains(metrics.Body.String(), `aegis_build_info{kind="host",version="2.0.0"} 1`) {
			t.Fatalf("GET /metrics = %d, body lacks the build gauge: %s", metrics.Code, metrics.Body.String())
		}
		view := requestAdmin(t, hostAdmin, http.MethodGet, "/v1/registry")
		if view.Code != http.StatusOK || view.Body.String() != `{"youtrack.create_issue":{"state":"available"}}` {
			t.Fatalf("GET /v1/registry = %d %q, want the host registry view", view.Code, view.Body.String())
		}
	})

	t.Run("hook_sent_to_a_host", func(t *testing.T) {
		for _, path := range []string{"/v1/alertmanager", "/v1/youtrack", "/v1/youtrack/comment"} {
			for _, method := range []string{http.MethodPost, http.MethodGet} {
				if got := requestAdmin(t, hostAdmin, method, path); got.Code != http.StatusNotFound {
					t.Errorf("%s %s = %d, want 404", method, path, got.Code)
				}
			}
		}
	})

	t.Run("unclean_paths_are_not_normalized", func(t *testing.T) {
		for _, path := range []string{"//readyz", "/readyz/", "/x/../readyz", "/%72eadyz", "/metrics/", "/METRICS", "/v1//registry", "/v1/%72egistry", "/v1/registry/", "/"} {
			if got := requestAdmin(t, hostAdmin, http.MethodGet, path); got.Code != http.StatusNotFound {
				t.Errorf("GET %s = %d, want 404", path, got.Code)
			}
		}
	})

	t.Run("only_get_is_served", func(t *testing.T) {
		for _, path := range []string{"/readyz", "/livez", "/metrics", "/v1/registry"} {
			for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodHead} {
				got := requestAdmin(t, hostAdmin, method, path)
				if got.Code != http.StatusMethodNotAllowed || got.Header().Get("Allow") != http.MethodGet {
					t.Errorf("%s %s = %d Allow %q, want 405 Allow GET", method, path, got.Code, got.Header().Get("Allow"))
				}
			}
		}
	})

	t.Run("ingress_and_effector_have_no_registry_route", func(t *testing.T) {
		plain := adminHandler(t, registry, &ready, nil)
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			if got := requestAdmin(t, plain, method, "/v1/registry"); got.Code != http.StatusNotFound {
				t.Errorf("%s /v1/registry without a host = %d, want 404", method, got.Code)
			}
		}
		if got := requestAdmin(t, plain, http.MethodGet, "/metrics"); got.Code != http.StatusOK {
			t.Fatalf("GET /metrics without a host = %d, want 200", got.Code)
		}
	})
}
