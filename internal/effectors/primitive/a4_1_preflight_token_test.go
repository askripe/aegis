package primitive

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestPRIM_20_GrafanaTokenFromAuthenticatedProbe proves F-946: the token
// report of the Grafana preflight follows the first authenticated call of the
// run (dashboard, renderer, datasource), not the anonymous /api/health, and
// is not configured when the run makes no authenticated call.
func TestPRIM_20_GrafanaTokenFromAuthenticatedProbe(t *testing.T) {
	newServer := func(t *testing.T, status int) *httptest.Server {
		t.Helper()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/health" {
				writeJSON(t, w, map[string]string{"status": "ok"})
				return
			}
			w.WriteHeader(status)
		}))
		t.Cleanup(server.Close)
		return server
	}
	for _, test := range []struct {
		name      string
		status    int
		dashboard string
		alias     bool
		want      CheckReport
	}{
		{name: "Dashboard 401 fails the token", status: http.StatusUnauthorized, dashboard: "dash",
			want: CheckReport{State: CheckFailed, Reason: CodeHTTP401}},
		{name: "Dashboard 403 fails the token", status: http.StatusForbidden, dashboard: "dash",
			want: CheckReport{State: CheckFailed, Reason: CodeHTTP403}},
		{name: "Datasource 401 fails the token", status: http.StatusUnauthorized, alias: true,
			want: CheckReport{State: CheckFailed, Reason: CodeHTTP401}},
		{name: "Dashboard 404 passes the token", status: http.StatusNotFound, dashboard: "dash",
			want: CheckReport{State: CheckPassed}},
		{name: "No authenticated call is not configured", status: http.StatusUnauthorized,
			want: CheckReport{State: CheckNotConfigured}},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := newServer(t, test.status)
			gates := NewGateSet()
			aliases := map[string]string{}
			alertAliases := map[string]bool{}
			if test.alias {
				aliases["metrics"] = "prom_uid"
				alertAliases["metrics"] = true
			}
			grafana := testGrafana(t, server, aliases, newMemoryBlobs(), gates)
			preflight := &Preflight{Target: "alerts", Grafana: grafana, Gates: gates, DashboardUID: test.dashboard,
				AlertDatasources: alertAliases, Now: func() time.Time { return testNow }}
			reports := preflight.RunOnce(context.Background())
			if reports["health"].State != CheckPassed {
				t.Fatalf("health = %#v, want passed (anonymous route answers 200)", reports["health"])
			}
			if got := reports["token"]; got != test.want {
				t.Fatalf("token = %#v, want %#v (all reports %#v)", got, test.want, reports)
			}
		})
	}
}
