package metrics

import (
	"fmt"
	"net/http"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// AdminOptions configures the exact-path admin-only handler.
type AdminOptions struct {
	Registry *Registry
	Ready    func() bool
	Live     func() bool
	// RegistryHandler is installed only for hosts at GET /v1/registry. Ingress
	// and effectors leave it nil.
	RegistryHandler http.Handler
}

// NewAdminHandler serves only GET /readyz, /livez, /metrics and, when provided,
// /v1/registry. It never cleans or redirects request paths.
func NewAdminHandler(opts AdminOptions) (http.Handler, error) {
	if opts.Registry == nil || opts.Ready == nil {
		return nil, fmt.Errorf("metrics: admin registry and readiness are required")
	}
	if opts.Live == nil {
		opts.Live = func() bool { return true }
	}
	metricsHandler := promhttp.HandlerFor(opts.Registry.Gatherer(), promhttp.HandlerOpts{EnableOpenMetrics: false})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		known := path == "/readyz" || path == "/livez" || path == "/metrics" || (path == "/v1/registry" && opts.RegistryHandler != nil)
		if !known {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		switch path {
		case "/readyz":
			if !opts.Ready() {
				http.Error(w, "not ready", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		case "/livez":
			if !opts.Live() {
				http.Error(w, "not live", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		case "/metrics":
			metricsHandler.ServeHTTP(w, r)
		case "/v1/registry":
			opts.RegistryHandler.ServeHTTP(w, r)
		}
	}), nil
}
